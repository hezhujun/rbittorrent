use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::Arc;
use std::time::{Duration, Instant};

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, mpsc};

use crate::tracker::response::PeerInfo;

pub const LSD_MAX_PACKET_LENGTH: usize = 1400;
pub const LSD_IPV4_HOST: &[u8] = b"239.192.152.143:6771";
pub const LSD_IPV6_HOST: &[u8] = b"[ff15::efc0:988f]:6771";

const REQUEST_LINE: &[u8] = b"BT-SEARCH * HTTP/1.1";
const LSD_PORT: u16 = 6771;
const LSD_IPV4_GROUP: Ipv4Addr = Ipv4Addr::new(239, 192, 152, 143);
const LSD_IPV6_GROUP: Ipv6Addr = Ipv6Addr::new(0xff15, 0, 0, 0, 0, 0, 0xefc0, 0x988f);
const LSD_MIN_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(60);
const LSD_FULL_CYCLE_INTERVAL: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum LsdMulticastGroup {
    Ipv4,
    Ipv6,
}

impl LsdMulticastGroup {
    fn host(self) -> &'static [u8] {
        match self {
            Self::Ipv4 => LSD_IPV4_HOST,
            Self::Ipv6 => LSD_IPV6_HOST,
        }
    }

    fn from_host(host: &[u8]) -> Result<Self, Box<dyn Error>> {
        match host {
            LSD_IPV4_HOST => Ok(Self::Ipv4),
            LSD_IPV6_HOST => Ok(Self::Ipv6),
            _ => Err(invalid_data("LSD Host must name a BEP 14 multicast group").into()),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct LsdAnnounce {
    pub group: LsdMulticastGroup,
    pub port: u16,
    pub info_hashes: Vec<[u8; 20]>,
    pub cookie: Option<Vec<u8>>,
}

impl LsdAnnounce {
    pub fn encode(&self) -> Result<Vec<u8>, Box<dyn Error>> {
        if self.port == 0 {
            return Err(invalid_data("LSD Port must be positive").into());
        }
        if self.info_hashes.is_empty() {
            return Err(invalid_data("LSD announce must contain an Infohash").into());
        }
        if self
            .cookie
            .as_deref()
            .is_some_and(|cookie| cookie.contains(&b'\r') || cookie.contains(&b'\n'))
        {
            return Err(invalid_data("LSD cookie must not contain CR or LF").into());
        }

        let mut encoded = Vec::new();
        encoded.extend_from_slice(REQUEST_LINE);
        encoded.extend_from_slice(b"\r\nHost: ");
        encoded.extend_from_slice(self.group.host());
        encoded.extend_from_slice(b"\r\nPort: ");
        encoded.extend_from_slice(self.port.to_string().as_bytes());
        encoded.extend_from_slice(b"\r\n");
        for info_hash in &self.info_hashes {
            encoded.extend_from_slice(b"Infohash: ");
            encoded.extend_from_slice(hex::encode(info_hash).as_bytes());
            encoded.extend_from_slice(b"\r\n");
        }
        if let Some(cookie) = &self.cookie {
            encoded.extend_from_slice(b"cookie: ");
            encoded.extend_from_slice(cookie);
            encoded.extend_from_slice(b"\r\n");
        }
        encoded.extend_from_slice(b"\r\n");

        if encoded.len() > LSD_MAX_PACKET_LENGTH {
            return Err(invalid_data("LSD announce exceeds 1400-byte packet budget").into());
        }
        Ok(encoded)
    }

    pub fn decode(encoded: &[u8]) -> Result<Self, Box<dyn Error>> {
        if encoded.len() > LSD_MAX_PACKET_LENGTH {
            return Err(invalid_data("LSD announce exceeds 1400-byte packet budget").into());
        }
        let lines = crlf_lines(encoded)?;
        if lines.first().copied() != Some(REQUEST_LINE) {
            return Err(invalid_data("LSD request line must be BT-SEARCH * HTTP/1.1").into());
        }

        let mut group = None;
        let mut port = None;
        let mut info_hashes = Vec::new();
        let mut cookie = None;
        for line in &lines[1..] {
            if line.is_empty() {
                continue;
            }
            let Some(colon) = line.iter().position(|byte| *byte == b':') else {
                return Err(invalid_data("LSD header must contain a colon").into());
            };
            let name = &line[..colon];
            let value = trim_ascii_whitespace(&line[colon + 1..]);
            if name.eq_ignore_ascii_case(b"host") {
                set_once(&mut group, LsdMulticastGroup::from_host(value)?, "Host")?;
            } else if name.eq_ignore_ascii_case(b"port") {
                let text = std::str::from_utf8(value)?;
                let parsed = text.parse::<u16>()?;
                if parsed == 0 {
                    return Err(invalid_data("LSD Port must be positive").into());
                }
                set_once(&mut port, parsed, "Port")?;
            } else if name.eq_ignore_ascii_case(b"infohash") {
                let decoded = hex::decode(value)?;
                let info_hash = <[u8; 20]>::try_from(decoded)
                    .map_err(|_| invalid_data("LSD Infohash must contain 40 hex characters"))?;
                info_hashes.push(info_hash);
            } else if name.eq_ignore_ascii_case(b"cookie") {
                set_once(&mut cookie, value.to_vec(), "cookie")?;
            }
        }

        if info_hashes.is_empty() {
            return Err(invalid_data("LSD announce must contain an Infohash").into());
        }
        Ok(Self {
            group: group.ok_or_else(|| invalid_data("LSD Host header is missing"))?,
            port: port.ok_or_else(|| invalid_data("LSD Port header is missing"))?,
            info_hashes,
            cookie,
        })
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct LsdPeerAnnouncement {
    pub address: SocketAddr,
    pub info_hashes: Vec<[u8; 20]>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ReceivedLsdAnnounce {
    pub source: SocketAddr,
    pub announce: LsdAnnounce,
}

impl ReceivedLsdAnnounce {
    pub fn peer_announcement(&self, local_cookie: Option<&[u8]>) -> Option<LsdPeerAnnouncement> {
        if local_cookie.is_some() && self.announce.cookie.as_deref() == local_cookie {
            return None;
        }
        let usable_source = match self.source.ip() {
            std::net::IpAddr::V4(address) => {
                !address.is_unspecified()
                    && !address.is_multicast()
                    && address != Ipv4Addr::BROADCAST
            }
            std::net::IpAddr::V6(address) => !address.is_unspecified() && !address.is_multicast(),
        };
        if !usable_source {
            return None;
        }
        Some(LsdPeerAnnouncement {
            address: SocketAddr::new(self.source.ip(), self.announce.port),
            info_hashes: self.announce.info_hashes.clone(),
        })
    }
}

pub struct LsdSocket4 {
    socket: UdpSocket,
    target: SocketAddrV4,
}

impl LsdSocket4 {
    pub async fn bind(interface: Ipv4Addr) -> Result<Self, Box<dyn Error>> {
        let bind_address = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, LSD_PORT);
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_reuse_address(true)?;
        #[cfg(unix)]
        socket.set_reuse_port(true)?;
        socket.set_nonblocking(true)?;
        socket.bind(&SocketAddr::V4(bind_address).into())?;
        socket.join_multicast_v4(&LSD_IPV4_GROUP, &interface)?;
        socket.set_multicast_if_v4(&interface)?;
        socket.set_multicast_loop_v4(true)?;
        let socket: std::net::UdpSocket = socket.into();
        Ok(Self {
            socket: UdpSocket::from_std(socket)?,
            target: SocketAddrV4::new(LSD_IPV4_GROUP, LSD_PORT),
        })
    }

    #[cfg(test)]
    pub(crate) async fn bind_for_test(
        bind_address: SocketAddrV4,
        target: SocketAddrV4,
    ) -> Result<Self, Box<dyn Error>> {
        Ok(Self {
            socket: UdpSocket::bind(bind_address).await?,
            target,
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddrV4, Box<dyn Error>> {
        match self.socket.local_addr()? {
            SocketAddr::V4(address) => Ok(address),
            SocketAddr::V6(_) => {
                Err(invalid_data("LSD IPv4 socket returned an IPv6 address").into())
            }
        }
    }

    pub async fn send(&self, announce: &LsdAnnounce) -> Result<(), Box<dyn Error>> {
        if announce.group != LsdMulticastGroup::Ipv4 {
            return Err(invalid_data("LSD IPv4 socket requires an IPv4 announce").into());
        }
        let encoded = announce.encode()?;
        self.socket.send_to(&encoded, self.target).await?;
        Ok(())
    }

    pub async fn receive(&self) -> Result<ReceivedLsdAnnounce, Box<dyn Error>> {
        let mut buffer = [0; LSD_MAX_PACKET_LENGTH + 1];
        let (length, source) = self.socket.recv_from(&mut buffer).await?;
        let SocketAddr::V4(source) = source else {
            return Err(invalid_data("LSD IPv4 socket received an IPv6 source").into());
        };
        let announce = LsdAnnounce::decode(&buffer[..length])?;
        if announce.group != LsdMulticastGroup::Ipv4 {
            return Err(invalid_data("LSD IPv4 socket received an IPv6 Host").into());
        }
        Ok(ReceivedLsdAnnounce {
            source: source.into(),
            announce,
        })
    }
}

pub struct LsdSocket6 {
    socket: UdpSocket,
    target: SocketAddrV6,
}

impl LsdSocket6 {
    pub async fn bind(interface_index: u32) -> Result<Self, Box<dyn Error>> {
        let bind_address = SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, LSD_PORT, 0, 0);
        let socket = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_only_v6(true)?;
        socket.set_reuse_address(true)?;
        #[cfg(unix)]
        socket.set_reuse_port(true)?;
        socket.set_nonblocking(true)?;
        socket.bind(&SocketAddr::V6(bind_address).into())?;
        socket.join_multicast_v6(&LSD_IPV6_GROUP, interface_index)?;
        socket.set_multicast_if_v6(interface_index)?;
        socket.set_multicast_loop_v6(true)?;
        let socket: std::net::UdpSocket = socket.into();
        Ok(Self {
            socket: UdpSocket::from_std(socket)?,
            target: SocketAddrV6::new(LSD_IPV6_GROUP, LSD_PORT, 0, interface_index),
        })
    }

    #[cfg(test)]
    async fn bind_for_test(
        bind_address: SocketAddrV6,
        target: SocketAddrV6,
    ) -> Result<Self, Box<dyn Error>> {
        Ok(Self {
            socket: UdpSocket::bind(bind_address).await?,
            target,
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddrV6, Box<dyn Error>> {
        match self.socket.local_addr()? {
            SocketAddr::V6(address) => Ok(address),
            SocketAddr::V4(_) => {
                Err(invalid_data("LSD IPv6 socket returned an IPv4 address").into())
            }
        }
    }

    pub async fn send(&self, announce: &LsdAnnounce) -> Result<(), Box<dyn Error>> {
        if announce.group != LsdMulticastGroup::Ipv6 {
            return Err(invalid_data("LSD IPv6 socket requires an IPv6 announce").into());
        }
        let encoded = announce.encode()?;
        self.socket.send_to(&encoded, self.target).await?;
        Ok(())
    }

    pub async fn receive(&self) -> Result<ReceivedLsdAnnounce, Box<dyn Error>> {
        let mut buffer = [0; LSD_MAX_PACKET_LENGTH + 1];
        let (length, source) = self.socket.recv_from(&mut buffer).await?;
        if !source.is_ipv6() {
            return Err(invalid_data("LSD IPv6 socket received an IPv4 source").into());
        }
        let announce = LsdAnnounce::decode(&buffer[..length])?;
        if announce.group != LsdMulticastGroup::Ipv6 {
            return Err(invalid_data("LSD IPv6 socket received an IPv4 Host").into());
        }
        Ok(ReceivedLsdAnnounce { source, announce })
    }
}

#[derive(Debug, Default)]
pub struct LsdAnnounceScheduler {
    cursor: usize,
    next_announce_at: Option<Instant>,
}

impl LsdAnnounceScheduler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn plan_at(
        &mut self,
        now: Instant,
        group: LsdMulticastGroup,
        port: u16,
        info_hashes: &[[u8; 20]],
        cookie: Option<&[u8]>,
    ) -> Result<Option<LsdAnnounce>, Box<dyn Error>> {
        if self.next_announce_at.is_some_and(|next| now < next) {
            return Ok(None);
        }

        let mut seen = HashSet::new();
        let unique: Vec<_> = info_hashes
            .iter()
            .copied()
            .filter(|info_hash| seen.insert(*info_hash))
            .collect();
        if unique.is_empty() {
            self.cursor = 0;
            return Ok(None);
        }
        if self.cursor >= unique.len() {
            self.cursor = 0;
        }

        let mut announce = LsdAnnounce {
            group,
            port,
            info_hashes: Vec::new(),
            cookie: cookie.map(ToOwned::to_owned),
        };
        for info_hash in &unique[self.cursor..] {
            announce.info_hashes.push(*info_hash);
            if announce.encode().is_err() {
                announce.info_hashes.pop();
                break;
            }
        }
        if announce.info_hashes.is_empty() {
            announce.info_hashes.push(unique[self.cursor]);
            announce.encode()?;
        }

        self.cursor += announce.info_hashes.len();
        let completed_cycle = self.cursor == unique.len();
        if completed_cycle {
            self.cursor = 0;
        }
        self.next_announce_at = Some(
            now + if completed_cycle {
                LSD_FULL_CYCLE_INTERVAL
            } else {
                LSD_MIN_ANNOUNCE_INTERVAL
            },
        );
        Ok(Some(announce))
    }
}

// A weak channel identity does not keep the data stream open.
#[derive(Clone)]
pub(crate) struct LsdRegistration {
    info_hash: [u8; 20],
    sender: mpsc::WeakSender<PeerInfo>,
}

#[derive(Clone, Default)]
pub struct LsdPeerRouter {
    routes: Arc<Mutex<HashMap<[u8; 20], mpsc::Sender<PeerInfo>>>>,
    changed: Arc<tokio::sync::Notify>,
}

impl LsdPeerRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(
        &self,
        info_hash: [u8; 20],
        capacity: usize,
    ) -> Result<mpsc::Receiver<PeerInfo>, String> {
        self.register_owned(info_hash, capacity)
            .await
            .map(|(receiver, _)| receiver)
    }

    pub(crate) async fn register_owned(
        &self,
        info_hash: [u8; 20],
        capacity: usize,
    ) -> Result<(mpsc::Receiver<PeerInfo>, LsdRegistration), String> {
        if capacity == 0 {
            return Err("LSD route capacity must be positive".to_string());
        }
        let mut routes = self.routes.lock().await;
        if routes.contains_key(&info_hash) {
            return Err("LSD route is already registered".to_string());
        }
        let (sender, receiver) = mpsc::channel(capacity);
        let registration = LsdRegistration {
            info_hash,
            sender: sender.downgrade(),
        };
        routes.insert(info_hash, sender);
        self.changed.notify_one();
        Ok((receiver, registration))
    }

    pub(crate) async fn unregister_owned(&self, registration: &LsdRegistration) -> bool {
        let mut routes = self.routes.lock().await;
        let owns = registration.sender.upgrade().is_some_and(|expected| {
            routes
                .get(&registration.info_hash)
                .is_some_and(|current| current.same_channel(&expected))
        });
        if !owns {
            return false;
        }
        routes.remove(&registration.info_hash);
        self.changed.notify_one();
        true
    }

    pub async fn unregister(&self, info_hash: &[u8; 20]) {
        if self.routes.lock().await.remove(info_hash).is_some() {
            self.changed.notify_one();
        }
    }

    pub async fn active_info_hashes(&self) -> Vec<[u8; 20]> {
        let mut info_hashes: Vec<_> = self.routes.lock().await.keys().copied().collect();
        info_hashes.sort_unstable();
        info_hashes
    }

    pub async fn route(&self, announcement: LsdPeerAnnouncement) -> usize {
        let mut seen = HashSet::new();
        let routes: Vec<_> = {
            let routes = self.routes.lock().await;
            announcement
                .info_hashes
                .into_iter()
                .filter(|info_hash| seen.insert(*info_hash))
                .filter_map(|info_hash| routes.get(&info_hash).cloned())
                .collect()
        };
        let peer = PeerInfo {
            peer_id: None,
            ip: announcement.address.ip().to_string(),
            port: announcement.address.port(),
        };
        routes
            .into_iter()
            .filter(|route| route.try_send(peer.clone()).is_ok())
            .count()
    }

    async fn routes_changed(&self) {
        self.changed.notified().await;
    }
}

#[derive(Clone)]
enum SharedLsdSocket {
    Ipv4(Arc<LsdSocket4>),
    Ipv6(Arc<LsdSocket6>),
}

impl SharedLsdSocket {
    fn group(&self) -> LsdMulticastGroup {
        match self {
            Self::Ipv4(_) => LsdMulticastGroup::Ipv4,
            Self::Ipv6(_) => LsdMulticastGroup::Ipv6,
        }
    }

    async fn send(&self, announce: &LsdAnnounce) -> Result<(), String> {
        match self {
            Self::Ipv4(socket) => socket
                .send(announce)
                .await
                .map_err(|error| error.to_string()),
            Self::Ipv6(socket) => socket
                .send(announce)
                .await
                .map_err(|error| error.to_string()),
        }
    }

    async fn receive(&self) -> Result<ReceivedLsdAnnounce, String> {
        match self {
            Self::Ipv4(socket) => socket.receive().await.map_err(|error| error.to_string()),
            Self::Ipv6(socket) => socket.receive().await.map_err(|error| error.to_string()),
        }
    }
}

#[derive(Clone)]
pub struct SharedLsdService {
    inner: Arc<LsdServiceInner>,
}
struct LsdServiceInner {
    router: LsdPeerRouter,
    cookie: Arc<[u8]>,
    listener_port: std::sync::atomic::AtomicU16,
    shutdown: tokio::sync::watch::Sender<bool>,
    observations: tokio::sync::broadcast::Sender<LsdPeerAnnouncement>,
}
#[derive(Clone)]
pub struct WeakLsdService(std::sync::Weak<LsdServiceInner>);
impl WeakLsdService {
    pub fn upgrade(&self) -> Option<SharedLsdService> {
        self.0.upgrade().map(|inner| SharedLsdService { inner })
    }
}

impl SharedLsdService {
    #[cfg(test)]
    pub(crate) fn from_test_socket(socket: LsdSocket4) -> Self {
        Self::start(SharedLsdSocket::Ipv4(Arc::new(socket)), 0, b"test".to_vec())
    }
    pub async fn bind(listener_address: SocketAddr) -> Result<Self, Box<dyn Error>> {
        if listener_address.port() == 0 {
            return Err(invalid_data("LSD requires a non-zero peer listener port").into());
        }
        Self::bind_shared(listener_address).await
    }
    pub async fn bind_shared(listener_address: SocketAddr) -> Result<Self, Box<dyn Error>> {
        let socket = match listener_address {
            SocketAddr::V4(address) => {
                SharedLsdSocket::Ipv4(Arc::new(LsdSocket4::bind(*address.ip()).await?))
            }
            SocketAddr::V6(_) => SharedLsdSocket::Ipv6(Arc::new(LsdSocket6::bind(0).await?)),
        };
        Ok(Self::start(
            socket,
            listener_address.port(),
            format!("{:016x}", rand::random::<u64>()).into_bytes(),
        ))
    }

    fn start(socket: SharedLsdSocket, listener_port: u16, cookie: Vec<u8>) -> Self {
        let router = LsdPeerRouter::new();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let (observations, _) = tokio::sync::broadcast::channel(128);
        let service = Self {
            inner: Arc::new(LsdServiceInner {
                router: router.clone(),
                cookie: Arc::from(cookie),
                listener_port: std::sync::atomic::AtomicU16::new(listener_port),
                shutdown: shutdown.clone(),
                observations: observations.clone(),
            }),
        };

        let announce_socket = socket.clone();
        let announce_router = router.clone();
        let announce_cookie = Arc::clone(&service.inner.cookie);
        let announce_owner = Arc::downgrade(&service.inner);
        let mut announce_shutdown = shutdown.subscribe();
        tokio::spawn(async move {
            let mut scheduler = LsdAnnounceScheduler::new();
            let mut interval = tokio::time::interval(LSD_MIN_ANNOUNCE_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                let should_announce = tokio::select! {
                    biased;
                    changed = announce_shutdown.changed() => {
                        if changed.is_err() || *announce_shutdown.borrow() {
                            break;
                        }
                        false
                    }
                    _ = interval.tick() => true,
                    _ = announce_router.routes_changed() => true,
                };
                if should_announce {
                    let Some(owner) = announce_owner.upgrade() else {
                        break;
                    };
                    let listener_port = owner
                        .listener_port
                        .load(std::sync::atomic::Ordering::Relaxed);
                    drop(owner);
                    if listener_port == 0 {
                        continue;
                    }
                    let hashes = announce_router.active_info_hashes().await;
                    let planned = scheduler
                        .plan_at(
                            Instant::now(),
                            announce_socket.group(),
                            listener_port,
                            &hashes,
                            Some(&announce_cookie),
                        )
                        .map_err(|error| error.to_string());
                    match planned {
                        Ok(Some(announce)) => {
                            if let Err(error) = announce_socket.send(&announce).await {
                                tracing::warn!(%error, "LSD announce send failed");
                            }
                        }
                        Ok(None) => {}
                        Err(error) => tracing::warn!(%error, "LSD announce planning failed"),
                    }
                }
            }
        });

        let receive_router = router;
        let receive_cookie = Arc::clone(&service.inner.cookie);
        let mut receive_shutdown = shutdown.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    changed = receive_shutdown.changed() => {
                        if changed.is_err() || *receive_shutdown.borrow() {
                            break;
                        }
                    }
                    received = socket.receive() => match received {
                        Ok(received) => {
                            if let Some(announcement) =
                                received.peer_announcement(Some(&receive_cookie))
                            {
                                let _ = observations.send(announcement.clone());
                                receive_router.route(announcement).await;
                            }
                        }
                        Err(error) => tracing::warn!(%error, "invalid LSD announce ignored"),
                    }
                }
            }
        });
        service
    }

    #[cfg(test)]
    pub(crate) fn without_socket(listener_port: u16) -> Self {
        let (shutdown, _) = tokio::sync::watch::channel(false);
        Self {
            inner: Arc::new(LsdServiceInner {
                router: LsdPeerRouter::new(),
                cookie: Arc::from(&b"test-cookie"[..]),
                listener_port: std::sync::atomic::AtomicU16::new(listener_port),
                shutdown,
                observations: tokio::sync::broadcast::channel(128).0,
            }),
        }
    }

    pub(crate) async fn register_owned(
        &self,
        info_hash: [u8; 20],
        capacity: usize,
    ) -> Result<(mpsc::Receiver<PeerInfo>, LsdRegistration), String> {
        self.inner.router.register_owned(info_hash, capacity).await
    }

    pub(crate) async fn unregister_owned(&self, registration: &LsdRegistration) -> bool {
        self.inner.router.unregister_owned(registration).await
    }

    pub async fn register(
        &self,
        info_hash: [u8; 20],
        capacity: usize,
    ) -> Result<mpsc::Receiver<PeerInfo>, String> {
        self.inner.router.register(info_hash, capacity).await
    }

    pub async fn unregister(&self, info_hash: &[u8; 20]) {
        self.inner.router.unregister(info_hash).await;
    }

    pub fn listener_port(&self) -> u16 {
        self.inner
            .listener_port
            .load(std::sync::atomic::Ordering::Relaxed)
    }
    pub fn set_listener_port(&self, port: u16) {
        self.inner
            .listener_port
            .store(port, std::sync::atomic::Ordering::Relaxed);
    }
    pub fn downgrade(&self) -> WeakLsdService {
        WeakLsdService(Arc::downgrade(&self.inner))
    }
    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<LsdPeerAnnouncement> {
        self.inner.observations.subscribe()
    }

    #[cfg(test)]
    pub(crate) async fn active_info_hashes(&self) -> Vec<[u8; 20]> {
        self.inner.router.active_info_hashes().await
    }
}

impl Drop for LsdServiceInner {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
    }
}

fn crlf_lines(encoded: &[u8]) -> Result<Vec<&[u8]>, Box<dyn Error>> {
    if !encoded.ends_with(b"\r\n\r\n") {
        return Err(invalid_data("LSD announce must end with an empty CRLF line").into());
    }
    let mut lines = Vec::new();
    let mut start = 0;
    while let Some(offset) = encoded[start..]
        .windows(2)
        .position(|window| window == b"\r\n")
    {
        let end = start + offset;
        lines.push(&encoded[start..end]);
        start = end + 2;
        if start == encoded.len() {
            break;
        }
    }
    Ok(lines)
}

fn trim_ascii_whitespace(mut value: &[u8]) -> &[u8] {
    while value.first().is_some_and(u8::is_ascii_whitespace) {
        value = &value[1..];
    }
    while value.last().is_some_and(u8::is_ascii_whitespace) {
        value = &value[..value.len() - 1];
    }
    value
}

fn set_once<T>(slot: &mut Option<T>, value: T, name: &str) -> Result<(), Box<dyn Error>> {
    if slot.replace(value).is_some() {
        return Err(invalid_data(format!("LSD {name} header must not be repeated")).into());
    }
    Ok(())
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
    use std::time::Duration;
    use std::time::Instant;

    #[test]
    fn announce_round_trips_multiple_raw_info_hashes() {
        let announce = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 6881,
            info_hashes: vec![[0x01; 20], [0xab; 20]],
            cookie: Some(b"local-client-1".to_vec()),
        };

        let encoded = announce.encode().unwrap();

        assert!(encoded.starts_with(b"BT-SEARCH * HTTP/1.1\r\n"));
        assert!(
            encoded
                .windows(b"Host: 239.192.152.143:6771".len())
                .any(|window| window == b"Host: 239.192.152.143:6771")
        );
        assert_eq!(LsdAnnounce::decode(&encoded).unwrap(), announce);
    }

    #[test]
    fn announce_parser_ignores_unknown_headers_and_header_name_case() {
        let packet = concat!(
            "BT-SEARCH * HTTP/1.1\r\n",
            "hOsT: [ff15::efc0:988f]:6771\r\n",
            "PORT: 51413\r\n",
            "X-Future: ignored\r\n",
            "INFOHASH: 000102030405060708090a0b0c0d0e0f10111213\r\n",
            "\r\n"
        );

        assert_eq!(
            LsdAnnounce::decode(packet.as_bytes()).unwrap(),
            LsdAnnounce {
                group: LsdMulticastGroup::Ipv6,
                port: 51413,
                info_hashes: vec![[
                    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c,
                    0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13,
                ]],
                cookie: None,
            }
        );
    }

    #[test]
    fn announce_rejects_invalid_required_headers() {
        let valid = concat!(
            "BT-SEARCH * HTTP/1.1\r\n",
            "Host: 239.192.152.143:6771\r\n",
            "Port: 6881\r\n",
            "Infohash: 000102030405060708090a0b0c0d0e0f10111213\r\n",
            "\r\n"
        );

        assert!(LsdAnnounce::decode(valid.replace("Port: 6881", "Port: 0").as_bytes()).is_err());
        assert!(
            LsdAnnounce::decode(valid.replace("Infohash: 0001", "Infohash: zz01").as_bytes())
                .is_err()
        );
        assert!(
            LsdAnnounce::decode(valid.replace("239.192.152.143", "239.1.1.1").as_bytes()).is_err()
        );
        assert!(LsdAnnounce::decode(valid.replace("BT-SEARCH", "GET").as_bytes()).is_err());
    }

    #[test]
    fn announce_rejects_header_injection_and_packets_above_mtu_budget() {
        let injected = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 6881,
            info_hashes: vec![[0; 20]],
            cookie: Some(b"self\r\nPort: 1".to_vec()),
        };
        assert!(injected.encode().is_err());

        let oversized = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 6881,
            info_hashes: vec![[0; 20]; 30],
            cookie: None,
        };
        assert!(oversized.encode().is_err());
    }

    #[tokio::test]
    async fn ipv4_socket_sends_and_receives_announce_with_udp_source_ip() {
        let receiver = LsdSocket4::bind_for_test(
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9),
        )
        .await
        .unwrap();
        let sender = LsdSocket4::bind_for_test(
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            receiver.local_addr().unwrap(),
        )
        .await
        .unwrap();
        let announce = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 6881,
            info_hashes: vec![[0x42; 20]],
            cookie: Some(b"remote".to_vec()),
        };

        sender.send(&announce).await.unwrap();
        let received = tokio::time::timeout(Duration::from_secs(1), receiver.receive())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(received.announce, announce);
        assert_eq!(received.source.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(
            received.peer_announcement(Some(b"local")),
            Some(LsdPeerAnnouncement {
                address: SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 6881),
                info_hashes: vec![[0x42; 20]],
            })
        );
    }

    #[test]
    fn received_announce_filters_own_cookie() {
        let received = ReceivedLsdAnnounce {
            source: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 49152).into(),
            announce: LsdAnnounce {
                group: LsdMulticastGroup::Ipv4,
                port: 6881,
                info_hashes: vec![[0x24; 20]],
                cookie: Some(b"self".to_vec()),
            },
        };

        assert_eq!(received.peer_announcement(Some(b"self")), None);
    }

    #[test]
    fn received_announce_rejects_non_unicast_source_address() {
        let announce = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 6881,
            info_hashes: vec![[0x24; 20]],
            cookie: None,
        };
        for source in [
            SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 49152),
            SocketAddr::new(Ipv4Addr::BROADCAST.into(), 49152),
            SocketAddr::new("239.1.1.1".parse::<Ipv4Addr>().unwrap().into(), 49152),
            SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), 49152),
            SocketAddr::new("ff02::1".parse::<Ipv6Addr>().unwrap().into(), 49152),
        ] {
            assert_eq!(
                ReceivedLsdAnnounce {
                    source,
                    announce: announce.clone(),
                }
                .peer_announcement(None),
                None
            );
        }
    }

    #[tokio::test]
    async fn ipv6_socket_sends_and_receives_announce_with_udp_source_ip() {
        let receiver = LsdSocket6::bind_for_test(
            SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0),
            SocketAddrV6::new(Ipv6Addr::LOCALHOST, 9, 0, 0),
        )
        .await
        .unwrap();
        let sender = LsdSocket6::bind_for_test(
            SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0),
            receiver.local_addr().unwrap(),
        )
        .await
        .unwrap();
        let announce = LsdAnnounce {
            group: LsdMulticastGroup::Ipv6,
            port: 6882,
            info_hashes: vec![[0x66; 20]],
            cookie: None,
        };

        sender.send(&announce).await.unwrap();
        let received = tokio::time::timeout(Duration::from_secs(1), receiver.receive())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(received.announce, announce);
        assert_eq!(received.source.ip(), IpAddr::V6(Ipv6Addr::LOCALHOST));
        assert_eq!(
            received.peer_announcement(None),
            Some(LsdPeerAnnouncement {
                address: SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 6882),
                info_hashes: vec![[0x66; 20]],
            })
        );
    }

    #[tokio::test]
    async fn socket_rejects_announce_for_the_other_address_family() {
        let receiver = LsdSocket4::bind_for_test(
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9),
        )
        .await
        .unwrap();
        let sender = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let wrong_family = LsdAnnounce {
            group: LsdMulticastGroup::Ipv6,
            port: 6881,
            info_hashes: vec![[9; 20]],
            cookie: None,
        }
        .encode()
        .unwrap();

        sender
            .send_to(&wrong_family, receiver.local_addr().unwrap())
            .await
            .unwrap();

        assert_eq!(
            receiver.receive().await.unwrap_err().to_string(),
            "LSD IPv4 socket received an IPv6 Host"
        );
    }

    #[tokio::test]
    async fn ipv4_multicast_sockets_share_port_and_exchange_announce() {
        let first = LsdSocket4::bind(Ipv4Addr::LOCALHOST).await.unwrap();
        let second = LsdSocket4::bind(Ipv4Addr::LOCALHOST).await.unwrap();
        let announce = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 51413,
            info_hashes: vec![[0x14; 20]],
            cookie: Some(b"multicast-lab".to_vec()),
        };

        first.send(&announce).await.unwrap();
        let received = tokio::time::timeout(Duration::from_secs(1), second.receive())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(received.announce, announce);
        assert_eq!(received.source.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    }

    #[test]
    fn scheduler_enforces_minute_limit_and_five_minute_full_cycle() {
        let start = Instant::now();
        let mut scheduler = LsdAnnounceScheduler::new();
        let hashes = vec![[1; 20], [2; 20], [1; 20]];

        let first = scheduler
            .plan_at(start, LsdMulticastGroup::Ipv4, 6881, &hashes, Some(b"self"))
            .unwrap()
            .unwrap();
        assert_eq!(first.info_hashes, vec![[1; 20], [2; 20]]);
        assert!(
            scheduler
                .plan_at(
                    start + Duration::from_secs(299),
                    LsdMulticastGroup::Ipv4,
                    6881,
                    &hashes,
                    Some(b"self"),
                )
                .unwrap()
                .is_none()
        );
        assert!(
            scheduler
                .plan_at(
                    start + Duration::from_secs(300),
                    LsdMulticastGroup::Ipv4,
                    6881,
                    &hashes,
                    Some(b"self"),
                )
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn scheduler_round_robins_oversized_active_set_once_per_minute() {
        let start = Instant::now();
        let mut scheduler = LsdAnnounceScheduler::new();
        let hashes: Vec<_> = (0_u8..30).map(|value| [value; 20]).collect();

        let first = scheduler
            .plan_at(start, LsdMulticastGroup::Ipv6, 6881, &hashes, None)
            .unwrap()
            .unwrap();
        assert!(first.encode().unwrap().len() <= LSD_MAX_PACKET_LENGTH);
        assert!(first.info_hashes.len() < hashes.len());
        assert!(
            scheduler
                .plan_at(
                    start + Duration::from_secs(59),
                    LsdMulticastGroup::Ipv6,
                    6881,
                    &hashes,
                    None,
                )
                .unwrap()
                .is_none()
        );

        let second = scheduler
            .plan_at(
                start + Duration::from_secs(60),
                LsdMulticastGroup::Ipv6,
                6881,
                &hashes,
                None,
            )
            .unwrap()
            .unwrap();
        assert_ne!(second.info_hashes[0], first.info_hashes[0]);
        assert!(second.encode().unwrap().len() <= LSD_MAX_PACKET_LENGTH);
    }

    #[tokio::test]
    async fn peer_router_delivers_only_to_matching_registered_swarms() {
        let router = LsdPeerRouter::new();
        let mut first = router.register([1; 20], 2).await.unwrap();
        let mut second = router.register([2; 20], 2).await.unwrap();
        let announcement = LsdPeerAnnouncement {
            address: SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 6881),
            info_hashes: vec![[1; 20], [99; 20], [2; 20], [1; 20]],
        };

        assert_eq!(router.route(announcement).await, 2);
        let expected = PeerInfo {
            peer_id: None,
            ip: Ipv4Addr::LOCALHOST.to_string(),
            port: 6881,
        };
        assert_eq!(first.recv().await, Some(expected.clone()));
        assert_eq!(second.recv().await, Some(expected));
        assert!(first.try_recv().is_err());

        router.unregister(&[1; 20]).await;
        assert_eq!(router.active_info_hashes().await, vec![[2; 20]]);
        assert_eq!(
            router
                .route(LsdPeerAnnouncement {
                    address: SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 6882),
                    info_hashes: vec![[1; 20]],
                })
                .await,
            0
        );
    }

    #[tokio::test]
    async fn peer_router_rejects_duplicate_registration() {
        let router = LsdPeerRouter::new();
        let _route = router.register([7; 20], 1).await.unwrap();

        assert_eq!(
            router.register([7; 20], 1).await.unwrap_err(),
            "LSD route is already registered"
        );
        assert_eq!(
            router.register([8; 20], 0).await.unwrap_err(),
            "LSD route capacity must be positive"
        );
    }

    #[tokio::test]
    async fn shared_service_routes_received_udp_announce_to_registered_torrent() {
        let service_socket = LsdSocket4::bind_for_test(
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9),
        )
        .await
        .unwrap();
        let service_address = service_socket.local_addr().unwrap();
        let service = SharedLsdService::start(
            SharedLsdSocket::Ipv4(Arc::new(service_socket)),
            6881,
            b"self".to_vec(),
        );
        let mut peers = service.register([3; 20], 1).await.unwrap();
        let remote = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let announce = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 51413,
            info_hashes: vec![[3; 20]],
            cookie: Some(b"remote".to_vec()),
        }
        .encode()
        .unwrap();

        remote.send_to(&announce, service_address).await.unwrap();

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), peers.recv())
                .await
                .unwrap(),
            Some(PeerInfo {
                peer_id: None,
                ip: Ipv4Addr::LOCALHOST.to_string(),
                port: 51413,
            })
        );
    }

    #[tokio::test]
    async fn download_and_collector_share_packets_without_announcing_observed_hashes() {
        let capture = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let SocketAddr::V4(target) = capture.local_addr().unwrap() else {
            unreachable!()
        };
        let socket = LsdSocket4::bind_for_test("127.0.0.1:0".parse().unwrap(), target)
            .await
            .unwrap();
        let address = socket.local_addr().unwrap();
        let service =
            SharedLsdService::start(SharedLsdSocket::Ipv4(Arc::new(socket)), 0, b"ours".to_vec());
        let collector = service.clone();
        let mut observations = collector.subscribe();
        assert!(service.active_info_hashes().await.is_empty());
        service.set_listener_port(6881);
        let mut download = service.register([1; 20], 2).await.unwrap();
        let packet = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 51413,
            info_hashes: vec![[1; 20], [2; 20]],
            cookie: Some(b"remote".to_vec()),
        }
        .encode()
        .unwrap();
        capture.send_to(&packet, address).await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(1), observations.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.info_hashes, vec![[1; 20], [2; 20]]);
        assert_eq!(download.recv().await.unwrap().port, 51413);
        assert_eq!(service.active_info_hashes().await, vec![[1; 20]]);
        let mut bytes = [0; 1400];
        let (length, _) =
            tokio::time::timeout(Duration::from_secs(1), capture.recv_from(&mut bytes))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            LsdAnnounce::decode(&bytes[..length]).unwrap().info_hashes,
            vec![[1; 20]]
        );
        drop(observations);
        drop(collector);
        capture.send_to(&packet, address).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), download.recv())
                .await
                .unwrap()
                .unwrap()
                .port,
            51413
        );
        drop(service);
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if UdpSocket::bind(address).await.is_ok() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn shared_service_announces_newly_registered_torrent_immediately() {
        let capture = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let capture_address = match capture.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let service_socket =
            LsdSocket4::bind_for_test(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0), capture_address)
                .await
                .unwrap();
        let service = SharedLsdService::start(
            SharedLsdSocket::Ipv4(Arc::new(service_socket)),
            6881,
            b"self".to_vec(),
        );

        let _peers = service.register([8; 20], 1).await.unwrap();
        let mut packet = [0; LSD_MAX_PACKET_LENGTH];
        let (length, _) =
            tokio::time::timeout(Duration::from_secs(1), capture.recv_from(&mut packet))
                .await
                .unwrap()
                .unwrap();

        assert_eq!(
            LsdAnnounce::decode(&packet[..length]).unwrap(),
            LsdAnnounce {
                group: LsdMulticastGroup::Ipv4,
                port: 6881,
                info_hashes: vec![[8; 20]],
                cookie: Some(b"self".to_vec()),
            }
        );
    }
    #[tokio::test]
    async fn owned_lsd_registration_cannot_remove_replacement_or_hold_channel_open() {
        let router = LsdPeerRouter::new();
        let hash = [9; 20];
        let (mut old, stale) = router.register_owned(hash, 1).await.unwrap();
        assert!(router.register_owned(hash, 1).await.is_err());
        let in_flight = router.routes.lock().await.get(&hash).cloned().unwrap();
        router.unregister(&hash).await;
        let (mut new, current) = router.register_owned(hash, 1).await.unwrap();
        router.routes_changed().await; // consume the real registration notification
        assert!(!router.unregister_owned(&stale).await);
        drop(in_flight);
        assert!(old.recv().await.is_none(), "weak token must not delay EOF");
        let mut changed = Box::pin(router.routes_changed());
        assert!(futures_util::poll!(changed.as_mut()).is_pending());
        drop(changed);
        assert_eq!(router.active_info_hashes().await, [hash]);
        assert!(router.unregister_owned(&current).await);
        assert!(new.recv().await.is_none());
    }
}
