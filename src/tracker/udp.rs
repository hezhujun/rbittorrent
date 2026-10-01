use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use crate::tracker::response::{
    CompactPeerInfo, PeerInfo, TrackerResponse, TrackerResponseSuccessInfo,
    parse_compact_ipv4_peers,
};
use futures_util::future::join_all;
use tokio::net::{UdpSocket, lookup_host};
use tokio::sync::Mutex as AsyncMutex;
use url::{Host, Url};

pub const UDP_TRACKER_PROTOCOL_ID: u64 = 0x0417_2710_1980;
const CONNECT_ACTION: u32 = 0;
const CONNECT_PACKET_LENGTH: usize = 16;
const ANNOUNCE_ACTION: u32 = 1;
const ANNOUNCE_REQUEST_LENGTH: usize = 98;
const ANNOUNCE_RESPONSE_HEADER_LENGTH: usize = 20;
const ERROR_ACTION: u32 = 3;
const ERROR_RESPONSE_HEADER_LENGTH: usize = 8;
const MAX_RETRY_EXPONENT: u32 = 8;
const CONNECTION_ID_LIFETIME: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct UdpConnectRequest {
    pub transaction_id: u32,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct UdpConnectResponse {
    pub connection_id: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct UdpAnnounceRequest {
    pub connection_id: u64,
    pub transaction_id: u32,
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
    pub downloaded: u64,
    pub left: u64,
    pub uploaded: u64,
    pub event: Option<TrackerAnnouncementEvent>,
    pub ip_address: u32,
    pub key: u32,
    pub num_want: i32,
    pub port: u16,
}

impl UdpAnnounceRequest {
    pub fn from_tracker_request(
        request: &TrackerRequestParam,
        connection_id: u64,
        transaction_id: u32,
        key: u32,
        num_want: i32,
    ) -> Result<Self, Box<dyn Error>> {
        if request.port == 0 {
            return Err("UDP announce port must be positive".into());
        }
        let ip_address = match request.ip.as_deref() {
            None => 0,
            Some(ip) => u32::from(
                ip.parse::<Ipv4Addr>()
                    .map_err(|_| "UDP announce IP must be an IPv4 address")?,
            ),
        };

        Ok(Self {
            connection_id,
            transaction_id,
            info_hash: request.info_hash,
            peer_id: request.peer_id,
            downloaded: request.downloaded,
            left: request.left,
            uploaded: request.uploaded,
            event: request.event,
            ip_address,
            key,
            num_want,
            port: request.port,
        })
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct UdpAnnounceResponse {
    pub interval: u32,
    pub leechers: u32,
    pub seeders: u32,
    pub peers: Vec<CompactPeerInfo>,
}

impl From<UdpAnnounceResponse> for TrackerResponse {
    fn from(response: UdpAnnounceResponse) -> Self {
        Self::Success(TrackerResponseSuccessInfo {
            interval: i64::from(response.interval),
            complete: Some(response.seeders),
            incomplete: Some(response.leechers),
            downloaded: None,
            external_ip: None,
            peers: response
                .peers
                .into_iter()
                .map(|peer| PeerInfo {
                    peer_id: None,
                    ip: peer.ip.to_string(),
                    port: peer.port,
                })
                .collect(),
        })
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct UdpErrorResponse {
    pub message: String,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct UdpConnectionId {
    value: u64,
    obtained_at: Instant,
}

#[derive(Debug, Default)]
pub struct UdpTrackerClient {
    connection_id: Option<UdpConnectionId>,
}

pub struct DefaultUdpTrackerClient {
    client: UdpTrackerClient,
    timeout: TokioUdpTrackerTimeout,
    clock: SystemUdpTrackerClock,
    resolver: TokioUdpTrackerResolver,
    id_generator: RandomUdpTrackerIdGenerator,
}

pub struct SourceBoundUdpTrackerClient {
    client: UdpTrackerClient,
    transport: SourceBoundTokioUdpTrackerTransport,
    timeout: TokioUdpTrackerTimeout,
    clock: SystemUdpTrackerClock,
    resolver: TokioUdpTrackerResolver,
    id_generator: RandomUdpTrackerIdGenerator,
}

pub struct SourceBoundUdpTrackerClients {
    key: u32,
    clients: HashMap<(String, IpAddr), Arc<AsyncMutex<SourceBoundUdpTrackerClient>>>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct SourceBoundUdpTrackerResult {
    pub source_ip: IpAddr,
    pub response: Result<TrackerResponse, String>,
}

impl Default for DefaultUdpTrackerClient {
    fn default() -> Self {
        Self {
            client: UdpTrackerClient::new(),
            timeout: TokioUdpTrackerTimeout,
            clock: SystemUdpTrackerClock,
            resolver: TokioUdpTrackerResolver,
            id_generator: RandomUdpTrackerIdGenerator::new(),
        }
    }
}

impl DefaultUdpTrackerClient {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn request(
        &mut self,
        tracker: &str,
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponse, Box<dyn Error>> {
        let _permit = crate::network_budget::tracker_permit(request).await?;
        let stage = crate::pipeline_timing::StageTimer::start(request.info_hash, "tracker_udp");
        let result = async {
            self.client = UdpTrackerClient::new();
            let transport = RequestUdpTrackerTransport::new(None);
            request_udp(
                &mut self.client,
                &transport,
                &self.timeout,
                &self.clock,
                &self.resolver,
                &self.id_generator,
                tracker,
                request,
            )
            .await
        }
        .await;
        stage.finish(result.is_ok());
        result
    }
}

impl SourceBoundUdpTrackerClient {
    pub fn new(source_ip: IpAddr) -> Self {
        Self::with_key(source_ip, rand::random())
    }

    pub fn with_key(source_ip: IpAddr, key: u32) -> Self {
        Self {
            client: UdpTrackerClient::new(),
            transport: SourceBoundTokioUdpTrackerTransport { source_ip },
            timeout: TokioUdpTrackerTimeout,
            clock: SystemUdpTrackerClock,
            resolver: TokioUdpTrackerResolver,
            id_generator: RandomUdpTrackerIdGenerator::with_key(key),
        }
    }

    pub async fn request(
        &mut self,
        tracker: &str,
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponse, Box<dyn Error>> {
        let _permit = crate::network_budget::tracker_permit(request).await?;
        let stage = crate::pipeline_timing::StageTimer::start(request.info_hash, "tracker_udp");
        let result = async {
            let tracker_address = resolve_udp_tracker_url_for_source(
                tracker,
                &self.resolver,
                self.transport.source_ip,
            )
            .await?;
            self.client = UdpTrackerClient::new();
            let transport = RequestUdpTrackerTransport::new(Some(self.transport.source_ip));
            request_udp_at_address(
                &mut self.client,
                &transport,
                &self.timeout,
                &self.clock,
                &self.id_generator,
                tracker_address,
                request,
            )
            .await
        }
        .await;
        stage.finish(result.is_ok());
        result
    }
}

impl SourceBoundUdpTrackerClients {
    pub fn new() -> Self {
        Self::with_key(rand::random())
    }

    pub fn with_key(key: u32) -> Self {
        Self {
            key,
            clients: HashMap::new(),
        }
    }

    pub fn client_for(
        &mut self,
        tracker: &str,
        source_ip: IpAddr,
    ) -> Arc<AsyncMutex<SourceBoundUdpTrackerClient>> {
        Arc::clone(
            self.clients
                .entry((tracker.to_string(), source_ip))
                .or_insert_with(|| {
                    Arc::new(AsyncMutex::new(SourceBoundUdpTrackerClient::with_key(
                        source_ip, self.key,
                    )))
                }),
        )
    }

    pub fn clients_for(
        &mut self,
        tracker: &str,
        source_ips: &[IpAddr],
    ) -> Vec<(IpAddr, Arc<AsyncMutex<SourceBoundUdpTrackerClient>>)> {
        let mut seen = HashSet::new();
        source_ips
            .iter()
            .copied()
            .filter(|source_ip| seen.insert(*source_ip))
            .map(|source_ip| (source_ip, self.client_for(tracker, source_ip)))
            .collect()
    }

    pub async fn request_clients(
        tracker: &str,
        clients: Vec<(IpAddr, Arc<AsyncMutex<SourceBoundUdpTrackerClient>>)>,
        request: &TrackerRequestParam,
    ) -> Vec<SourceBoundUdpTrackerResult> {
        join_all(clients.into_iter().map(|(source_ip, client)| async move {
            let mut wait = crate::network_budget::TrackerLocalWait::start();
            let mut client = client.lock().await;
            wait.completed();
            let response = client
                .request(tracker, request)
                .await
                .map_err(|error| error.to_string());
            SourceBoundUdpTrackerResult {
                source_ip,
                response,
            }
        }))
        .await
    }

    pub async fn request_all(
        &mut self,
        tracker: &str,
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
    ) -> Vec<SourceBoundUdpTrackerResult> {
        let clients = self.clients_for(tracker, source_ips);
        Self::request_clients(tracker, clients, request).await
    }
}

impl Default for SourceBoundUdpTrackerClients {
    fn default() -> Self {
        Self::new()
    }
}

impl UdpConnectionId {
    pub fn new(value: u64, obtained_at: Instant) -> Self {
        Self { value, obtained_at }
    }

    pub fn value_at(self, now: Instant) -> Option<u64> {
        let age = now.checked_duration_since(self.obtained_at)?;
        (age < CONNECTION_ID_LIFETIME).then_some(self.value)
    }

    pub fn value<C: UdpTrackerClock>(self, clock: &C) -> Option<u64> {
        self.value_at(clock.now())
    }
}

impl UdpTrackerClient {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn store_connection_id<C: UdpTrackerClock>(&mut self, value: u64, clock: &C) {
        self.connection_id = Some(UdpConnectionId::new(value, clock.now()));
    }

    pub fn connection_id_for_announce<C: UdpTrackerClock>(&mut self, clock: &C) -> Option<u64> {
        let value = self.connection_id.and_then(|id| id.value(clock));
        if value.is_none() {
            self.connection_id = None;
        }
        value
    }

    pub async fn ensure_connection_id<T, W, C>(
        &mut self,
        transport: &T,
        timeout: &W,
        clock: &C,
        tracker: SocketAddr,
        transaction_id: u32,
    ) -> Result<u64, Box<dyn Error>>
    where
        T: UdpTrackerTransport,
        W: UdpTrackerTimeout,
        C: UdpTrackerClock,
    {
        if let Some(connection_id) = self.connection_id_for_announce(clock) {
            return Ok(connection_id);
        }

        let connection_id =
            connect_udp_tracker_with_retries(transport, timeout, tracker, transaction_id).await?;
        self.store_connection_id(connection_id, clock);
        Ok(connection_id)
    }

    pub async fn announce<T, W, C>(
        &mut self,
        transport: &T,
        timeout: &W,
        clock: &C,
        tracker: SocketAddr,
        connect_transaction_id: u32,
        mut request: UdpAnnounceRequest,
    ) -> Result<UdpAnnounceResponse, Box<dyn Error>>
    where
        T: UdpTrackerTransport,
        W: UdpTrackerTimeout,
        C: UdpTrackerClock,
    {
        request.connection_id = self
            .ensure_connection_id(transport, timeout, clock, tracker, connect_transaction_id)
            .await?;
        announce_udp_tracker_with_retries(transport, timeout, tracker, request).await
    }
}

pub trait UdpTrackerTransport: Sync {
    fn exchange(
        &self,
        tracker: SocketAddr,
        request: &[u8],
    ) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send;
}

pub trait UdpTrackerTimeout {
    fn timeout<F>(
        &self,
        duration: Duration,
        future: F,
    ) -> impl Future<Output = Option<F::Output>> + Send
    where
        F: Future + Send;
}

pub trait UdpTrackerClock {
    fn now(&self) -> Instant;
}

pub trait UdpTrackerResolver: Sync {
    fn resolve(
        &self,
        host: &str,
        port: u16,
    ) -> impl Future<Output = Result<Vec<SocketAddr>, Box<dyn Error>>> + Send;
}

pub trait UdpTrackerIdGenerator {
    fn transaction_id(&self) -> u32;
    fn key(&self) -> u32;
}

pub struct TokioUdpTrackerTransport;
pub struct SourceBoundTokioUdpTrackerTransport {
    source_ip: IpAddr,
}
pub struct TokioUdpTrackerTimeout;
pub struct SystemUdpTrackerClock;
pub struct TokioUdpTrackerResolver;
#[derive(Debug, Clone, Copy)]
pub struct RandomUdpTrackerIdGenerator {
    key: u32,
}

pub fn retry_delay(exponent: u32) -> Result<Duration, Box<dyn Error>> {
    if exponent > MAX_RETRY_EXPONENT {
        return Err("UDP tracker retry exponent must be between 0 and 8".into());
    }
    Ok(Duration::from_secs(15 * (1_u64 << exponent)))
}

pub fn parse_udp_tracker_url(tracker: &str) -> Result<SocketAddr, Box<dyn Error>> {
    let (host, port) = parse_udp_tracker_host_and_port(tracker)?;
    let ip = host
        .parse::<IpAddr>()
        .map_err(|_| "UDP tracker domain names require DNS resolution")?;
    Ok(SocketAddr::from((ip, port)))
}

pub async fn resolve_udp_tracker_url<R: UdpTrackerResolver>(
    tracker: &str,
    resolver: &R,
) -> Result<SocketAddr, Box<dyn Error>> {
    let (host, port) = parse_udp_tracker_host_and_port(tracker)?;
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(SocketAddr::from((ip, port)));
    }

    let addresses = resolver.resolve(&host, port).await?;
    addresses
        .iter()
        .copied()
        .find(SocketAddr::is_ipv4)
        .or_else(|| addresses.into_iter().next())
        .ok_or_else(|| "UDP tracker domain did not resolve to an IP address".into())
}

pub async fn resolve_udp_tracker_url_for_source<R: UdpTrackerResolver>(
    tracker: &str,
    resolver: &R,
    source_ip: IpAddr,
) -> Result<SocketAddr, Box<dyn Error>> {
    let (host, port) = parse_udp_tracker_host_and_port(tracker)?;
    if let Ok(ip) = host.parse::<IpAddr>() {
        if ip.is_ipv4() != source_ip.is_ipv4() {
            return Err("UDP tracker source and destination address families must match".into());
        }
        return Ok(SocketAddr::from((ip, port)));
    }

    resolver
        .resolve(&host, port)
        .await?
        .into_iter()
        .find(|address| address.is_ipv4() == source_ip.is_ipv4())
        .ok_or_else(|| "UDP tracker domain did not resolve to the source address family".into())
}

// The flat dependency list keeps transport, timeout, clock, DNS, and ID generation
// independently replaceable in deterministic BEP 15 tests.
#[allow(clippy::too_many_arguments)]
pub async fn request_udp<T, W, C, R, G>(
    client: &mut UdpTrackerClient,
    transport: &T,
    timeout: &W,
    clock: &C,
    resolver: &R,
    id_generator: &G,
    tracker: &str,
    request: &TrackerRequestParam,
) -> Result<TrackerResponse, Box<dyn Error>>
where
    T: UdpTrackerTransport,
    W: UdpTrackerTimeout,
    C: UdpTrackerClock,
    R: UdpTrackerResolver,
    G: UdpTrackerIdGenerator,
{
    let tracker_address = resolve_udp_tracker_url(tracker, resolver).await?;
    request_udp_at_address(
        client,
        transport,
        timeout,
        clock,
        id_generator,
        tracker_address,
        request,
    )
    .await
}

async fn request_udp_at_address<T, W, C, G>(
    client: &mut UdpTrackerClient,
    transport: &T,
    timeout: &W,
    clock: &C,
    id_generator: &G,
    tracker_address: SocketAddr,
    request: &TrackerRequestParam,
) -> Result<TrackerResponse, Box<dyn Error>>
where
    T: UdpTrackerTransport,
    W: UdpTrackerTimeout,
    C: UdpTrackerClock,
    G: UdpTrackerIdGenerator,
{
    let connect_transaction_id = id_generator.transaction_id();
    let announce_transaction_id = id_generator.transaction_id();
    let key = id_generator.key();
    let announce_request =
        UdpAnnounceRequest::from_tracker_request(request, 0, announce_transaction_id, key, -1)?;

    Ok(client
        .announce(
            transport,
            timeout,
            clock,
            tracker_address,
            connect_transaction_id,
            announce_request,
        )
        .await?
        .into())
}

fn parse_udp_tracker_host_and_port(tracker: &str) -> Result<(String, u16), Box<dyn Error>> {
    let url = Url::parse(tracker)?;
    if url.scheme() != "udp" {
        return Err("UDP tracker URL scheme must be udp".into());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("UDP tracker URL must not contain user information".into());
    }
    let host = match url.host().ok_or("UDP tracker URL must contain a host")? {
        Host::Domain(domain) => domain.to_string(),
        Host::Ipv4(ip) => ip.to_string(),
        Host::Ipv6(ip) => ip.to_string(),
    };
    let port = url.port().ok_or("UDP tracker URL must contain a port")?;
    if port == 0 {
        return Err("UDP tracker port must be positive".into());
    }
    Ok((host, port))
}

impl UdpTrackerTimeout for TokioUdpTrackerTimeout {
    async fn timeout<F>(&self, duration: Duration, future: F) -> Option<F::Output>
    where
        F: Future + Send,
    {
        tokio::time::timeout(duration, future).await.ok()
    }
}

impl UdpTrackerClock for SystemUdpTrackerClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

impl UdpTrackerResolver for TokioUdpTrackerResolver {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, Box<dyn Error>> {
        Ok(lookup_host((host, port)).await?.collect())
    }
}

impl UdpTrackerIdGenerator for RandomUdpTrackerIdGenerator {
    fn transaction_id(&self) -> u32 {
        rand::random()
    }

    fn key(&self) -> u32 {
        self.key
    }
}

impl RandomUdpTrackerIdGenerator {
    pub fn new() -> Self {
        Self::with_key(rand::random())
    }

    pub fn with_key(key: u32) -> Self {
        Self { key }
    }
}

impl Default for RandomUdpTrackerIdGenerator {
    fn default() -> Self {
        Self::new()
    }
}

// One socket for Connect, Announce and retries, released on completion or
// cancellation. A fresh request gets a fresh cookie so port-bound trackers and
// DNS endpoint changes cannot reuse credentials from an unrelated UDP flow.
struct RequestUdpTrackerTransport {
    source_ip: Option<IpAddr>,
    socket: AsyncMutex<Option<UdpSocket>>,
}
impl RequestUdpTrackerTransport {
    fn new(source_ip: Option<IpAddr>) -> Self {
        Self {
            source_ip,
            socket: AsyncMutex::new(None),
        }
    }
}
impl UdpTrackerTransport for RequestUdpTrackerTransport {
    async fn exchange(
        &self,
        tracker: SocketAddr,
        request: &[u8],
    ) -> Result<Vec<u8>, Box<dyn Error>> {
        let mut slot = self.socket.lock().await;
        if slot.is_none() {
            let source = self.source_ip.unwrap_or_else(|| {
                if tracker.is_ipv4() {
                    IpAddr::V4(Ipv4Addr::UNSPECIFIED)
                } else {
                    IpAddr::V6(Ipv6Addr::UNSPECIFIED)
                }
            });
            let socket = UdpSocket::bind(SocketAddr::new(source, 0)).await?;
            socket.connect(tracker).await?;
            *slot = Some(socket);
        }
        let socket = slot.as_ref().expect("request socket initialized");
        if socket.peer_addr()? != tracker {
            return Err("UDP tracker endpoint changed within request".into());
        }
        let transaction = request
            .get(12..16)
            .ok_or("UDP tracker request is missing transaction ID")?;
        socket.send(request).await?;
        let mut response = vec![0; u16::MAX as usize];
        // Ignore late replies to earlier transactions on the same socket.
        for _ in 0..128 {
            let size = socket.recv(&mut response).await?;
            if size >= 8 && &response[4..8] == transaction {
                response.truncate(size);
                return Ok(response);
            }
        }
        Err("UDP tracker returned too many unrelated responses".into())
    }
}

impl TokioUdpTrackerTransport {
    pub async fn exchange_from(
        &self,
        tracker: SocketAddr,
        source_ip: IpAddr,
        request: &[u8],
    ) -> Result<Vec<u8>, Box<dyn Error>> {
        exchange_udp_tracker_datagram(tracker, source_ip, request).await
    }
}

async fn exchange_udp_tracker_datagram(
    tracker: SocketAddr,
    source_ip: IpAddr,
    request: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
    if source_ip.is_ipv4() != tracker.is_ipv4() {
        return Err("UDP tracker source and destination address families must match".into());
    }

    let socket = UdpSocket::bind(SocketAddr::new(source_ip, 0)).await?;
    socket.send_to(request, tracker).await?;

    let mut response = vec![0; u16::MAX as usize];
    let (length, source) = socket.recv_from(&mut response).await?;
    if source != tracker {
        return Err("UDP tracker response came from an unexpected address".into());
    }
    response.truncate(length);
    Ok(response)
}

impl UdpTrackerTransport for TokioUdpTrackerTransport {
    async fn exchange(
        &self,
        tracker: SocketAddr,
        request: &[u8],
    ) -> Result<Vec<u8>, Box<dyn Error>> {
        let source_ip = match tracker {
            SocketAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            SocketAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
        };
        exchange_udp_tracker_datagram(tracker, source_ip, request).await
    }
}

impl UdpTrackerTransport for SourceBoundTokioUdpTrackerTransport {
    fn exchange(
        &self,
        tracker: SocketAddr,
        request: &[u8],
    ) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
        TokioUdpTrackerTransport.exchange_from(tracker, self.source_ip, request)
    }
}

pub async fn connect_udp_tracker<T: UdpTrackerTransport>(
    transport: &T,
    tracker: SocketAddr,
    transaction_id: u32,
) -> Result<u64, Box<dyn Error>> {
    let request = UdpConnectRequest { transaction_id }.encode();
    let response = transport.exchange(tracker, &request).await?;
    if response.len() < 4 {
        return Err("UDP tracker response must contain an action".into());
    }

    match u32::from_be_bytes(response[0..4].try_into()?) {
        CONNECT_ACTION => Ok(UdpConnectResponse::decode(&response, transaction_id)?.connection_id),
        ERROR_ACTION => Err(UdpErrorResponse::decode(&response, transaction_id)?
            .message
            .into()),
        _ => Err("UDP tracker returned an unexpected action for connect".into()),
    }
}

pub async fn connect_udp_tracker_with_retries<T, W>(
    transport: &T,
    timeout: &W,
    tracker: SocketAddr,
    transaction_id: u32,
) -> Result<u64, Box<dyn Error>>
where
    T: UdpTrackerTransport,
    W: UdpTrackerTimeout,
{
    for exponent in 0..=MAX_RETRY_EXPONENT {
        let attempt = connect_udp_tracker(transport, tracker, transaction_id);
        let delay =
            retry_delay(exponent).map_err(|error| std::io::Error::other(error.to_string()))?;
        if let Some(result) = timeout.timeout(delay, attempt).await {
            return result;
        }
    }

    Err("UDP tracker connect timed out after 9 attempts".into())
}

pub async fn announce_udp_tracker<T: UdpTrackerTransport>(
    transport: &T,
    tracker: SocketAddr,
    request: UdpAnnounceRequest,
) -> Result<UdpAnnounceResponse, Box<dyn Error>> {
    let packet = request.encode();
    let response = transport.exchange(tracker, &packet).await?;
    if response.len() < 4 {
        return Err("UDP tracker response must contain an action".into());
    }

    match u32::from_be_bytes(response[0..4].try_into()?) {
        ANNOUNCE_ACTION => Ok(UdpAnnounceResponse::decode(
            &response,
            request.transaction_id,
        )?),
        ERROR_ACTION => Err(UdpErrorResponse::decode(&response, request.transaction_id)?
            .message
            .into()),
        _ => Err("UDP tracker returned an unexpected action for announce".into()),
    }
}

pub async fn announce_udp_tracker_with_retries<T, W>(
    transport: &T,
    timeout: &W,
    tracker: SocketAddr,
    request: UdpAnnounceRequest,
) -> Result<UdpAnnounceResponse, Box<dyn Error>>
where
    T: UdpTrackerTransport,
    W: UdpTrackerTimeout,
{
    for exponent in 0..=MAX_RETRY_EXPONENT {
        let attempt = announce_udp_tracker(transport, tracker, request);
        let delay =
            retry_delay(exponent).map_err(|error| std::io::Error::other(error.to_string()))?;
        if let Some(result) = timeout.timeout(delay, attempt).await {
            return result;
        }
    }

    Err("UDP tracker announce timed out after 9 attempts".into())
}

impl UdpConnectRequest {
    pub fn encode(self) -> [u8; CONNECT_PACKET_LENGTH] {
        let mut packet = [0; CONNECT_PACKET_LENGTH];
        packet[0..8].copy_from_slice(&UDP_TRACKER_PROTOCOL_ID.to_be_bytes());
        packet[8..12].copy_from_slice(&CONNECT_ACTION.to_be_bytes());
        packet[12..16].copy_from_slice(&self.transaction_id.to_be_bytes());
        packet
    }

    pub fn decode(packet: &[u8]) -> Result<Self, Box<dyn Error>> {
        if packet.len() < CONNECT_PACKET_LENGTH {
            return Err("UDP connect request must be at least 16 bytes".into());
        }
        let protocol_id = u64::from_be_bytes(packet[0..8].try_into()?);
        if protocol_id != UDP_TRACKER_PROTOCOL_ID {
            return Err("UDP connect request has invalid protocol ID".into());
        }
        let action = u32::from_be_bytes(packet[8..12].try_into()?);
        if action != CONNECT_ACTION {
            return Err("UDP connect request action must be connect".into());
        }
        Ok(Self {
            transaction_id: u32::from_be_bytes(packet[12..16].try_into()?),
        })
    }
}

impl UdpConnectResponse {
    pub fn decode(packet: &[u8], expected_transaction_id: u32) -> Result<Self, Box<dyn Error>> {
        if packet.len() < CONNECT_PACKET_LENGTH {
            return Err("UDP connect response must be at least 16 bytes".into());
        }
        let action = u32::from_be_bytes(packet[0..4].try_into()?);
        if action != CONNECT_ACTION {
            return Err("UDP connect response action must be connect".into());
        }
        let transaction_id = u32::from_be_bytes(packet[4..8].try_into()?);
        if transaction_id != expected_transaction_id {
            return Err("UDP connect response transaction ID does not match request".into());
        }
        Ok(Self {
            connection_id: u64::from_be_bytes(packet[8..16].try_into()?),
        })
    }
}

impl UdpAnnounceRequest {
    pub fn encode(self) -> [u8; ANNOUNCE_REQUEST_LENGTH] {
        let mut packet = [0; ANNOUNCE_REQUEST_LENGTH];
        packet[0..8].copy_from_slice(&self.connection_id.to_be_bytes());
        packet[8..12].copy_from_slice(&ANNOUNCE_ACTION.to_be_bytes());
        packet[12..16].copy_from_slice(&self.transaction_id.to_be_bytes());
        packet[16..36].copy_from_slice(&self.info_hash);
        packet[36..56].copy_from_slice(&self.peer_id);
        packet[56..64].copy_from_slice(&self.downloaded.to_be_bytes());
        packet[64..72].copy_from_slice(&self.left.to_be_bytes());
        packet[72..80].copy_from_slice(&self.uploaded.to_be_bytes());
        packet[80..84].copy_from_slice(&announce_event_code(self.event).to_be_bytes());
        packet[84..88].copy_from_slice(&self.ip_address.to_be_bytes());
        packet[88..92].copy_from_slice(&self.key.to_be_bytes());
        packet[92..96].copy_from_slice(&self.num_want.to_be_bytes());
        packet[96..98].copy_from_slice(&self.port.to_be_bytes());
        packet
    }
}

impl UdpAnnounceResponse {
    pub fn decode(packet: &[u8], expected_transaction_id: u32) -> Result<Self, Box<dyn Error>> {
        if packet.len() < ANNOUNCE_RESPONSE_HEADER_LENGTH {
            return Err("UDP announce response must be at least 20 bytes".into());
        }
        let action = u32::from_be_bytes(packet[0..4].try_into()?);
        if action != ANNOUNCE_ACTION {
            return Err("UDP announce response action must be announce".into());
        }
        let transaction_id = u32::from_be_bytes(packet[4..8].try_into()?);
        if transaction_id != expected_transaction_id {
            return Err("UDP announce response transaction ID does not match request".into());
        }

        Ok(Self {
            interval: u32::from_be_bytes(packet[8..12].try_into()?),
            leechers: u32::from_be_bytes(packet[12..16].try_into()?),
            seeders: u32::from_be_bytes(packet[16..20].try_into()?),
            peers: parse_compact_ipv4_peers(&packet[20..])?,
        })
    }
}

impl UdpErrorResponse {
    pub fn decode(packet: &[u8], expected_transaction_id: u32) -> Result<Self, Box<dyn Error>> {
        if packet.len() < ERROR_RESPONSE_HEADER_LENGTH {
            return Err("UDP error response must be at least 8 bytes".into());
        }
        let action = u32::from_be_bytes(packet[0..4].try_into()?);
        if action != ERROR_ACTION {
            return Err("UDP error response action must be error".into());
        }
        let transaction_id = u32::from_be_bytes(packet[4..8].try_into()?);
        if transaction_id != expected_transaction_id {
            return Err("UDP error response transaction ID does not match request".into());
        }

        Ok(Self {
            message: String::from_utf8(packet[8..].to_vec())?,
        })
    }
}

fn announce_event_code(event: Option<TrackerAnnouncementEvent>) -> u32 {
    match event {
        None => 0,
        Some(TrackerAnnouncementEvent::Completed) => 1,
        Some(TrackerAnnouncementEvent::Started) => 2,
        Some(TrackerAnnouncementEvent::Stopped) => 3,
        Some(TrackerAnnouncementEvent::Paused) => 0,
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn production_udp_announce_keeps_connect_port_and_ignores_stale_reply() {
        let tracker = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = tracker.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..4 {
                let mut bytes = [0; 2048];
                let (n, source) = tracker.recv_from(&mut bytes).await.unwrap();
                assert_eq!(n, 16);
                let mut connect = vec![];
                connect.extend_from_slice(&0u32.to_be_bytes());
                connect.extend_from_slice(&bytes[12..16]);
                connect.extend_from_slice(&123u64.to_be_bytes());
                tracker.send_to(&connect, source).await.unwrap();
                let (n, announce_source) = tracker.recv_from(&mut bytes).await.unwrap();
                assert_eq!(n, 98);
                assert_eq!(source, announce_source);
                assert_eq!(u64::from_be_bytes(bytes[..8].try_into().unwrap()), 123);
                // Force a foreign transaction ID, even in the extremely unlikely
                // case that the random connect and announce IDs match.
                connect[4..8].copy_from_slice(
                    &(u32::from_be_bytes(bytes[12..16].try_into().unwrap()) ^ 1).to_be_bytes(),
                );
                tracker.send_to(&connect, source).await.unwrap();
                let mut response = vec![];
                response.extend_from_slice(&1u32.to_be_bytes());
                response.extend_from_slice(&bytes[12..16]);
                for value in [60u32, 0, 0] {
                    response.extend_from_slice(&value.to_be_bytes());
                }
                tracker.send_to(&response, source).await.unwrap();
            }
        });
        let mut client = DefaultUdpTrackerClient::new();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        for _ in 0..2 {
            let result = tokio::time::timeout(
                Duration::from_secs(2),
                client.request(&format!("udp://{address}/announce"), &request),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(matches!(result, TrackerResponse::Success(_)));
        }
        let mut source_client = SourceBoundUdpTrackerClient::new(IpAddr::V4(Ipv4Addr::LOCALHOST));
        for _ in 0..2 {
            let response = tokio::time::timeout(
                Duration::from_secs(2),
                source_client.request(&format!("udp://{address}/announce"), &request),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(matches!(response, TrackerResponse::Success(_)));
        }
        server.await.unwrap();
    }

    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    struct MockUdpTrackerTransport {
        response: Vec<u8>,
        requests: Mutex<Vec<(SocketAddr, Vec<u8>)>>,
    }

    struct SequenceUdpTrackerTransport {
        responses: Mutex<VecDeque<Vec<u8>>>,
        requests: Mutex<Vec<(SocketAddr, Vec<u8>)>>,
    }

    struct MockUdpTrackerTimeout {
        should_timeout: bool,
        durations: Mutex<Vec<Duration>>,
    }

    struct SequenceUdpTrackerTimeout {
        should_timeout: Mutex<VecDeque<bool>>,
        durations: Mutex<Vec<Duration>>,
    }

    struct FixedUdpTrackerClock {
        now: Instant,
    }

    struct MockUdpTrackerResolver {
        addresses: Vec<SocketAddr>,
        queries: Mutex<Vec<(String, u16)>>,
    }

    struct FixedUdpTrackerIdGenerator {
        transaction_ids: Mutex<VecDeque<u32>>,
        key: u32,
    }

    impl MockUdpTrackerTransport {
        fn responding_with(response: Vec<u8>) -> Self {
            Self {
                response,
                requests: Mutex::new(Vec::new()),
            }
        }
    }

    impl UdpTrackerTransport for MockUdpTrackerTransport {
        fn exchange(
            &self,
            tracker: SocketAddr,
            request: &[u8],
        ) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            self.requests
                .lock()
                .unwrap()
                .push((tracker, request.to_vec()));
            async move { Ok(self.response.clone()) }
        }
    }

    impl UdpTrackerTransport for SequenceUdpTrackerTransport {
        fn exchange(
            &self,
            tracker: SocketAddr,
            request: &[u8],
        ) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            self.requests
                .lock()
                .unwrap()
                .push((tracker, request.to_vec()));
            let response = self.responses.lock().unwrap().pop_front().unwrap();
            async move { Ok(response) }
        }
    }

    impl UdpTrackerTimeout for MockUdpTrackerTimeout {
        fn timeout<F>(
            &self,
            duration: Duration,
            future: F,
        ) -> impl Future<Output = Option<F::Output>> + Send
        where
            F: Future + Send,
        {
            self.durations.lock().unwrap().push(duration);
            async move {
                if self.should_timeout {
                    None
                } else {
                    Some(future.await)
                }
            }
        }
    }

    impl UdpTrackerTimeout for SequenceUdpTrackerTimeout {
        fn timeout<F>(
            &self,
            duration: Duration,
            future: F,
        ) -> impl Future<Output = Option<F::Output>> + Send
        where
            F: Future + Send,
        {
            self.durations.lock().unwrap().push(duration);
            let should_timeout = self.should_timeout.lock().unwrap().pop_front().unwrap();
            async move {
                let output = future.await;
                if should_timeout { None } else { Some(output) }
            }
        }
    }

    impl UdpTrackerResolver for MockUdpTrackerResolver {
        fn resolve(
            &self,
            host: &str,
            port: u16,
        ) -> impl Future<Output = Result<Vec<SocketAddr>, Box<dyn Error>>> + Send {
            self.queries.lock().unwrap().push((host.to_string(), port));
            async move { Ok(self.addresses.clone()) }
        }
    }

    impl UdpTrackerIdGenerator for FixedUdpTrackerIdGenerator {
        fn transaction_id(&self) -> u32 {
            self.transaction_ids.lock().unwrap().pop_front().unwrap()
        }

        fn key(&self) -> u32 {
            self.key
        }
    }

    #[test]
    fn connect_request_encodes_fields_in_network_byte_order() {
        let packet = UdpConnectRequest {
            transaction_id: 0x1234_5678,
        }
        .encode();

        assert_eq!(
            packet,
            [
                0x00, 0x00, 0x04, 0x17, 0x27, 0x10, 0x19, 0x80, 0x00, 0x00, 0x00, 0x00, 0x12, 0x34,
                0x56, 0x78,
            ]
        );
        assert_eq!(
            UdpConnectRequest::decode(&packet).unwrap(),
            UdpConnectRequest {
                transaction_id: 0x1234_5678,
            }
        );
    }

    #[test]
    fn connect_request_accepts_extension_bytes_but_rejects_invalid_prefix() {
        let mut extended = UdpConnectRequest { transaction_id: 7 }.encode().to_vec();
        extended.extend_from_slice(&[0xaa, 0xbb]);
        assert_eq!(
            UdpConnectRequest::decode(&extended).unwrap().transaction_id,
            7
        );

        assert!(UdpConnectRequest::decode(&extended[..15]).is_err());
        let mut wrong_protocol = extended.clone();
        wrong_protocol[7] ^= 1;
        assert!(UdpConnectRequest::decode(&wrong_protocol).is_err());
        let mut wrong_action = extended;
        wrong_action[11] = 1;
        assert!(UdpConnectRequest::decode(&wrong_action).is_err());
    }

    #[test]
    fn connect_response_decodes_matching_transaction_and_connection_id() {
        let packet = [
            0x00, 0x00, 0x00, 0x00, 0x12, 0x34, 0x56, 0x78, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];

        assert_eq!(
            UdpConnectResponse::decode(&packet, 0x1234_5678).unwrap(),
            UdpConnectResponse {
                connection_id: 0x0123_4567_89ab_cdef,
            }
        );
    }

    #[test]
    fn connect_response_accepts_extensions_but_rejects_invalid_prefix() {
        let mut packet = vec![
            0x00, 0x00, 0x00, 0x00, 0x12, 0x34, 0x56, 0x78, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        packet.extend_from_slice(&[0xaa, 0xbb]);
        assert!(UdpConnectResponse::decode(&packet, 0x1234_5678).is_ok());

        assert!(UdpConnectResponse::decode(&packet[..15], 0x1234_5678).is_err());
        let mut wrong_action = packet.clone();
        wrong_action[3] = 1;
        assert!(UdpConnectResponse::decode(&wrong_action, 0x1234_5678).is_err());
        assert!(UdpConnectResponse::decode(&packet, 0x8765_4321).is_err());
    }

    #[test]
    fn announce_request_encodes_all_fields_in_network_byte_order() {
        let packet = UdpAnnounceRequest {
            connection_id: 0x0102_0304_0506_0708,
            transaction_id: 0x1112_1314,
            info_hash: [0x21; 20],
            peer_id: [0x31; 20],
            downloaded: 0x4142_4344_4546_4748,
            left: 0x5152_5354_5556_5758,
            uploaded: 0x6162_6364_6566_6768,
            event: Some(TrackerAnnouncementEvent::Started),
            ip_address: 0x7172_7374,
            key: 0x8182_8384,
            num_want: -1,
            port: 0x9192,
        }
        .encode();

        assert_eq!(packet.len(), 98);
        assert_eq!(&packet[0..8], &0x0102_0304_0506_0708_u64.to_be_bytes());
        assert_eq!(&packet[8..12], &1_u32.to_be_bytes());
        assert_eq!(&packet[12..16], &0x1112_1314_u32.to_be_bytes());
        assert_eq!(&packet[16..36], &[0x21; 20]);
        assert_eq!(&packet[36..56], &[0x31; 20]);
        assert_eq!(&packet[56..64], &0x4142_4344_4546_4748_u64.to_be_bytes());
        assert_eq!(&packet[64..72], &0x5152_5354_5556_5758_u64.to_be_bytes());
        assert_eq!(&packet[72..80], &0x6162_6364_6566_6768_u64.to_be_bytes());
        assert_eq!(&packet[80..84], &2_u32.to_be_bytes());
        assert_eq!(&packet[84..88], &0x7172_7374_u32.to_be_bytes());
        assert_eq!(&packet[88..92], &0x8182_8384_u32.to_be_bytes());
        assert_eq!(&packet[92..96], &[0xff; 4]);
        assert_eq!(&packet[96..98], &0x9192_u16.to_be_bytes());
    }

    #[test]
    fn announce_request_maps_every_event_to_bep15_code() {
        assert_eq!(announce_event_code(None), 0);
        assert_eq!(
            announce_event_code(Some(TrackerAnnouncementEvent::Completed)),
            1
        );
        assert_eq!(
            announce_event_code(Some(TrackerAnnouncementEvent::Started)),
            2
        );
        assert_eq!(
            announce_event_code(Some(TrackerAnnouncementEvent::Stopped)),
            3
        );
        assert_eq!(
            announce_event_code(Some(TrackerAnnouncementEvent::Paused)),
            0
        );
    }

    #[test]
    fn announce_request_builds_from_common_tracker_parameters() {
        let common = TrackerRequestParam {
            info_hash: [0x11; 20],
            peer_id: [0x22; 20],
            ip: Some("192.0.2.10".to_string()),
            port: 6881,
            uploaded: 300,
            downloaded: 100,
            left: 200,
            event: Some(TrackerAnnouncementEvent::Started),
        };

        let udp = UdpAnnounceRequest::from_tracker_request(
            &common,
            0x0102_0304_0506_0708,
            0x1112_1314,
            0x2122_2324,
            -1,
        )
        .unwrap();

        assert_eq!(udp.connection_id, 0x0102_0304_0506_0708);
        assert_eq!(udp.transaction_id, 0x1112_1314);
        assert_eq!(udp.info_hash, [0x11; 20]);
        assert_eq!(udp.peer_id, [0x22; 20]);
        assert_eq!(udp.downloaded, 100);
        assert_eq!(udp.left, 200);
        assert_eq!(udp.uploaded, 300);
        assert_eq!(udp.event, Some(TrackerAnnouncementEvent::Started));
        assert_eq!(udp.ip_address.to_be_bytes(), [192, 0, 2, 10]);
        assert_eq!(udp.key, 0x2122_2324);
        assert_eq!(udp.num_want, -1);
        assert_eq!(udp.port, 6881);
    }

    #[test]
    fn announce_request_defaults_ip_and_rejects_invalid_ip_or_port() {
        let mut common = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };

        assert_eq!(
            UdpAnnounceRequest::from_tracker_request(&common, 0, 1, 2, -1)
                .unwrap()
                .ip_address,
            0
        );
        common.ip = Some("::1".to_string());
        assert!(UdpAnnounceRequest::from_tracker_request(&common, 0, 1, 2, -1).is_err());
        common.ip = None;
        common.port = 0;
        assert!(UdpAnnounceRequest::from_tracker_request(&common, 0, 1, 2, -1).is_err());
    }

    #[test]
    fn announce_response_decodes_header_and_compact_ipv4_peers() {
        let packet = [
            0x00, 0x00, 0x00, 0x01, // action: announce
            0x12, 0x34, 0x56, 0x78, // transaction ID
            0x00, 0x00, 0x07, 0x08, // interval: 1800
            0x00, 0x00, 0x00, 0x02, // leechers
            0x00, 0x00, 0x00, 0x03, // seeders
            127, 0, 0, 1, 0x1a, 0xe1, // 127.0.0.1:6881
            192, 0, 2, 1, 0x13, 0x88, // 192.0.2.1:5000
        ];

        let response = UdpAnnounceResponse::decode(&packet, 0x1234_5678).unwrap();
        assert_eq!(response.interval, 1800);
        assert_eq!(response.leechers, 2);
        assert_eq!(response.seeders, 3);
        assert_eq!(response.peers.len(), 2);
        assert_eq!(response.peers[0].ip.to_string(), "127.0.0.1");
        assert_eq!(response.peers[0].port, 6881);
        assert_eq!(response.peers[1].ip.to_string(), "192.0.2.1");
        assert_eq!(response.peers[1].port, 5000);
    }

    #[test]
    fn announce_response_rejects_invalid_header_or_peer_records() {
        let packet = [
            0x00, 0x00, 0x00, 0x01, 0x12, 0x34, 0x56, 0x78, 0x00, 0x00, 0x07, 0x08, 0x00, 0x00,
            0x00, 0x02, 0x00, 0x00, 0x00, 0x03, 127, 0, 0, 1, 0x1a, 0xe1,
        ];

        assert!(UdpAnnounceResponse::decode(&packet[..19], 0x1234_5678).is_err());
        let mut wrong_action = packet;
        wrong_action[3] = 0;
        assert!(UdpAnnounceResponse::decode(&wrong_action, 0x1234_5678).is_err());
        assert!(UdpAnnounceResponse::decode(&packet, 0x8765_4321).is_err());
        assert!(UdpAnnounceResponse::decode(&packet[..25], 0x1234_5678).is_err());

        let mut zero_port = packet;
        zero_port[24] = 0;
        zero_port[25] = 0;
        assert!(UdpAnnounceResponse::decode(&zero_port, 0x1234_5678).is_err());
    }

    #[test]
    fn error_response_decodes_matching_transaction_and_utf8_message() {
        let mut packet = vec![
            0x00, 0x00, 0x00, 0x03, // action: error
            0x12, 0x34, 0x56, 0x78, // transaction ID
        ];
        packet.extend_from_slice("torrent not found".as_bytes());

        assert_eq!(
            UdpErrorResponse::decode(&packet, 0x1234_5678).unwrap(),
            UdpErrorResponse {
                message: "torrent not found".to_string(),
            }
        );
    }

    #[test]
    fn error_response_rejects_invalid_header_transaction_or_message() {
        let packet = [
            0x00, 0x00, 0x00, 0x03, 0x12, 0x34, 0x56, 0x78, b'e', b'r', b'r', b'o', b'r',
        ];

        assert!(UdpErrorResponse::decode(&packet[..7], 0x1234_5678).is_err());
        let mut wrong_action = packet;
        wrong_action[3] = 1;
        assert!(UdpErrorResponse::decode(&wrong_action, 0x1234_5678).is_err());
        assert!(UdpErrorResponse::decode(&packet, 0x8765_4321).is_err());

        let mut invalid_utf8 = packet.to_vec();
        invalid_utf8[8] = 0xff;
        assert!(UdpErrorResponse::decode(&invalid_utf8, 0x1234_5678).is_err());
    }

    #[tokio::test]
    async fn tokio_timeout_returns_output_or_none_at_deadline() {
        let timeout = TokioUdpTrackerTimeout;

        assert_eq!(
            timeout.timeout(Duration::from_secs(1), async { 7 }).await,
            Some(7)
        );
        assert_eq!(
            timeout
                .timeout(Duration::ZERO, std::future::pending::<u8>())
                .await,
            None
        );
    }

    #[tokio::test]
    async fn tokio_transport_exchanges_one_datagram_with_local_tracker() {
        let tracker = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let tracker_address = tracker.local_addr().unwrap();
        let mock_tracker = tokio::spawn(async move {
            let mut request = [0; 16];
            let (length, client) = tracker.recv_from(&mut request).await.unwrap();
            assert_eq!(&request[..length], b"connect request");
            tracker.send_to(b"connect response", client).await.unwrap();
        });

        let response = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            TokioUdpTrackerTransport.exchange(tracker_address, b"connect request"),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(response, b"connect response");
        mock_tracker.await.unwrap();
    }

    #[tokio::test]
    async fn tokio_transport_exchanges_one_datagram_with_local_ipv6_tracker() {
        let tracker = UdpSocket::bind((std::net::Ipv6Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let tracker_address = tracker.local_addr().unwrap();
        let mock_tracker = tokio::spawn(async move {
            let mut request = [0; 16];
            let (length, client) = tracker.recv_from(&mut request).await.unwrap();
            assert!(client.is_ipv6());
            assert_eq!(&request[..length], b"connect request");
            tracker.send_to(b"connect response", client).await.unwrap();
        });

        let response = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            TokioUdpTrackerTransport.exchange(tracker_address, b"connect request"),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(response, b"connect response");
        mock_tracker.await.unwrap();
    }

    #[tokio::test]
    async fn tokio_transport_binds_explicit_ipv6_source_address() {
        let tracker = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let tracker_address = tracker.local_addr().unwrap();
        let mock_tracker = tokio::spawn(async move {
            let mut request = [0; 32];
            let (length, client) = tracker.recv_from(&mut request).await.unwrap();
            assert_eq!(client.ip(), IpAddr::V6(Ipv6Addr::LOCALHOST));
            assert_eq!(&request[..length], b"source-bound request");
            tracker
                .send_to(b"source-bound response", client)
                .await
                .unwrap();
        });

        let response = TokioUdpTrackerTransport
            .exchange_from(
                tracker_address,
                IpAddr::V6(Ipv6Addr::LOCALHOST),
                b"source-bound request",
            )
            .await
            .unwrap();

        assert_eq!(response, b"source-bound response");
        mock_tracker.await.unwrap();
    }

    #[tokio::test]
    async fn tokio_transport_rejects_source_address_from_other_family() {
        assert!(
            TokioUdpTrackerTransport
                .exchange_from(
                    "[::1]:6969".parse().unwrap(),
                    IpAddr::V4(Ipv4Addr::LOCALHOST),
                    b"request",
                )
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn source_bound_pool_deduplicates_sources_and_preserves_partial_results() {
        const CONNECTION_ID: u64 = 0x0102_0304_0506_0708;

        let tracker = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let tracker_address = tracker.local_addr().unwrap();
        let mock_tracker = tokio::spawn(async move {
            let mut packet = [0; ANNOUNCE_REQUEST_LENGTH];
            let (length, connect_client) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(connect_client.ip(), IpAddr::V6(Ipv6Addr::LOCALHOST));
            let connect = UdpConnectRequest::decode(&packet[..length]).unwrap();
            let connect_response = [
                CONNECT_ACTION.to_be_bytes().as_slice(),
                connect.transaction_id.to_be_bytes().as_slice(),
                CONNECTION_ID.to_be_bytes().as_slice(),
            ]
            .concat();
            tracker
                .send_to(&connect_response, connect_client)
                .await
                .unwrap();

            let (length, announce_client) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(announce_client.ip(), connect_client.ip());
            assert_eq!(length, ANNOUNCE_REQUEST_LENGTH);
            assert_eq!(&packet[0..8], &CONNECTION_ID.to_be_bytes());
            assert_eq!(&packet[8..12], &ANNOUNCE_ACTION.to_be_bytes());
            assert_eq!(&packet[16..36], &[1; 20]);
            assert_eq!(&packet[36..56], &[2; 20]);
            assert_eq!(&packet[64..72], &5_u64.to_be_bytes());
            assert_eq!(&packet[80..84], &2_u32.to_be_bytes());
            assert_eq!(&packet[96..98], &6881_u16.to_be_bytes());
            let transaction_id = &packet[12..16];
            let announce_response = [
                ANNOUNCE_ACTION.to_be_bytes().as_slice(),
                transaction_id,
                1800_u32.to_be_bytes().as_slice(),
                2_u32.to_be_bytes().as_slice(),
                3_u32.to_be_bytes().as_slice(),
                &[192, 0, 2, 10, 0x1a, 0xe1],
            ]
            .concat();
            tracker
                .send_to(&announce_response, announce_client)
                .await
                .unwrap();
        });
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 3,
            downloaded: 4,
            left: 5,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let tracker_url = format!("udp://[::1]:{}/announce", tracker_address.port());

        let source6 = IpAddr::V6(Ipv6Addr::LOCALHOST);
        let source4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let mut clients = SourceBoundUdpTrackerClients::with_key(0x1234_5678);
        let results = clients
            .request_all(&tracker_url, &[source6, source6, source4], &request)
            .await;
        mock_tracker.await.unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].source_ip, source6);
        assert_eq!(
            results[0].response,
            Ok(TrackerResponse::Success(TrackerResponseSuccessInfo {
                interval: 1800,
                external_ip: None,
                peers: vec![PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.10".to_string(),
                    port: 6881,
                }],
                complete: Some(3),
                incomplete: Some(2),
                ..Default::default()
            }))
        );
        assert_eq!(results[1].source_ip, source4);
        assert!(results[1].response.is_err());
        assert_eq!(clients.clients.len(), 2);
    }

    #[tokio::test]
    async fn connect_flow_sends_request_and_returns_connection_id() {
        let response = vec![
            0x00, 0x00, 0x00, 0x00, // action: connect
            0x12, 0x34, 0x56, 0x78, // transaction ID
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, // connection ID
        ];
        let transport = MockUdpTrackerTransport::responding_with(response);
        let tracker = "127.0.0.1:6969".parse().unwrap();

        let connection_id = connect_udp_tracker(&transport, tracker, 0x1234_5678)
            .await
            .unwrap();

        assert_eq!(connection_id, 0x0123_4567_89ab_cdef);
        assert_eq!(
            transport.requests.lock().unwrap().as_slice(),
            &[(
                tracker,
                UdpConnectRequest {
                    transaction_id: 0x1234_5678,
                }
                .encode()
                .to_vec(),
            )]
        );
    }

    #[tokio::test]
    async fn connect_flow_returns_tracker_error_and_rejects_unexpected_action() {
        let mut error_response = vec![0x00, 0x00, 0x00, 0x03, 0x12, 0x34, 0x56, 0x78];
        error_response.extend_from_slice(b"connection denied");
        let tracker = "127.0.0.1:6969".parse().unwrap();
        let error_transport = MockUdpTrackerTransport::responding_with(error_response);

        let error = connect_udp_tracker(&error_transport, tracker, 0x1234_5678)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "connection denied");

        let unexpected = MockUdpTrackerTransport::responding_with(vec![0, 0, 0, 1]);
        assert!(
            connect_udp_tracker(&unexpected, tracker, 0x1234_5678)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn announce_flow_sends_request_and_returns_tracker_response() {
        let mut response = vec![
            0x00, 0x00, 0x00, 0x01, // action: announce
            0x12, 0x34, 0x56, 0x78, // transaction ID
            0x00, 0x00, 0x07, 0x08, // interval: 1800
            0x00, 0x00, 0x00, 0x02, // leechers
            0x00, 0x00, 0x00, 0x03, // seeders
        ];
        response.extend_from_slice(&[127, 0, 0, 1, 0x1a, 0xe1]);
        let transport = MockUdpTrackerTransport::responding_with(response);
        let tracker = "127.0.0.1:6969".parse().unwrap();
        let request = UdpAnnounceRequest {
            connection_id: 0x0102_0304_0506_0708,
            transaction_id: 0x1234_5678,
            info_hash: [0x21; 20],
            peer_id: [0x31; 20],
            downloaded: 100,
            left: 200,
            uploaded: 300,
            event: Some(TrackerAnnouncementEvent::Started),
            ip_address: 0,
            key: 0x4142_4344,
            num_want: -1,
            port: 6881,
        };

        let announce = announce_udp_tracker(&transport, tracker, request)
            .await
            .unwrap();

        assert_eq!(announce.interval, 1800);
        assert_eq!(announce.leechers, 2);
        assert_eq!(announce.seeders, 3);
        assert_eq!(announce.peers[0].ip.to_string(), "127.0.0.1");
        assert_eq!(announce.peers[0].port, 6881);
        assert_eq!(
            transport.requests.lock().unwrap().as_slice(),
            &[(tracker, request.encode().to_vec())]
        );
    }

    #[tokio::test]
    async fn announce_flow_returns_tracker_error_and_rejects_unexpected_action() {
        let request = UdpAnnounceRequest {
            connection_id: 1,
            transaction_id: 0x1234_5678,
            info_hash: [0; 20],
            peer_id: [0; 20],
            downloaded: 0,
            left: 1,
            uploaded: 0,
            event: None,
            ip_address: 0,
            key: 2,
            num_want: -1,
            port: 6881,
        };
        let tracker = "127.0.0.1:6969".parse().unwrap();
        let mut error_response = vec![0x00, 0x00, 0x00, 0x03, 0x12, 0x34, 0x56, 0x78];
        error_response.extend_from_slice(b"announce denied");
        let error_transport = MockUdpTrackerTransport::responding_with(error_response);

        let error = announce_udp_tracker(&error_transport, tracker, request)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "announce denied");

        let unexpected = MockUdpTrackerTransport::responding_with(vec![0, 0, 0, 0]);
        assert!(
            announce_udp_tracker(&unexpected, tracker, request)
                .await
                .is_err()
        );
    }

    #[test]
    fn retry_delay_follows_bep15_exponential_schedule() {
        let seconds = (0..=8)
            .map(|exponent| retry_delay(exponent).unwrap().as_secs())
            .collect::<Vec<_>>();

        assert_eq!(seconds, vec![15, 30, 60, 120, 240, 480, 960, 1920, 3840]);
    }

    #[test]
    fn retry_delay_rejects_exponent_above_bep15_limit() {
        assert!(retry_delay(9).is_err());
        assert!(retry_delay(u32::MAX).is_err());
    }

    #[test]
    fn udp_tracker_url_parses_ip_literals_and_ignores_path() {
        assert_eq!(
            parse_udp_tracker_url("udp://127.0.0.1:6969/announce").unwrap(),
            "127.0.0.1:6969".parse::<std::net::SocketAddr>().unwrap()
        );
        assert_eq!(
            parse_udp_tracker_url("udp://[2001:db8::1]:6969/announce").unwrap(),
            "[2001:db8::1]:6969"
                .parse::<std::net::SocketAddr>()
                .unwrap()
        );
    }

    #[test]
    fn udp_tracker_url_rejects_wrong_scheme_or_unsupported_address() {
        assert!(parse_udp_tracker_url("http://127.0.0.1:6969/announce").is_err());
        assert!(parse_udp_tracker_url("udp://127.0.0.1/announce").is_err());
        assert!(parse_udp_tracker_url("udp://127.0.0.1:0/announce").is_err());
        assert!(parse_udp_tracker_url("udp://tracker.example:6969/announce").is_err());
        assert!(parse_udp_tracker_url("udp://user@127.0.0.1:6969/announce").is_err());
    }

    #[tokio::test]
    async fn tokio_resolver_resolves_localhost_with_requested_port() {
        let addresses = TokioUdpTrackerResolver
            .resolve("localhost", 6969)
            .await
            .unwrap();

        assert!(!addresses.is_empty());
        assert!(addresses.iter().all(|address| address.port() == 6969));
    }

    #[tokio::test]
    async fn udp_tracker_url_resolves_domain_to_first_ipv4_address() {
        let resolver = MockUdpTrackerResolver {
            addresses: vec![
                "[::1]:6969".parse().unwrap(),
                "192.0.2.10:6969".parse().unwrap(),
                "192.0.2.11:6969".parse().unwrap(),
            ],
            queries: Mutex::new(Vec::new()),
        };

        let address = resolve_udp_tracker_url("udp://tracker.example:6969/announce", &resolver)
            .await
            .unwrap();

        assert_eq!(
            address,
            "192.0.2.10:6969".parse::<std::net::SocketAddr>().unwrap()
        );
        assert_eq!(
            resolver.queries.lock().unwrap().as_slice(),
            &[("tracker.example".to_string(), 6969)]
        );
    }

    #[tokio::test]
    async fn udp_tracker_url_bypasses_dns_for_literals_and_accepts_ipv6_only_result() {
        let resolver = MockUdpTrackerResolver {
            addresses: vec!["[::1]:6969".parse().unwrap()],
            queries: Mutex::new(Vec::new()),
        };

        assert_eq!(
            resolve_udp_tracker_url("udp://127.0.0.1:6969/announce", &resolver)
                .await
                .unwrap(),
            "127.0.0.1:6969".parse::<std::net::SocketAddr>().unwrap()
        );
        assert!(resolver.queries.lock().unwrap().is_empty());
        assert_eq!(
            resolve_udp_tracker_url("udp://[::1]:6969/announce", &resolver)
                .await
                .unwrap(),
            "[::1]:6969".parse::<std::net::SocketAddr>().unwrap()
        );
        assert!(resolver.queries.lock().unwrap().is_empty());
        assert_eq!(
            resolve_udp_tracker_url("udp://tracker.example:6969/announce", &resolver)
                .await
                .unwrap(),
            "[::1]:6969".parse::<std::net::SocketAddr>().unwrap()
        );

        let empty_resolver = MockUdpTrackerResolver {
            addresses: Vec::new(),
            queries: Mutex::new(Vec::new()),
        };
        assert!(
            resolve_udp_tracker_url("udp://empty-tracker.example:6969/announce", &empty_resolver,)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn source_bound_udp_tracker_resolution_selects_matching_address_family() {
        let resolver = MockUdpTrackerResolver {
            addresses: vec![
                "[2001:db8::1]:6969".parse().unwrap(),
                "192.0.2.10:6969".parse().unwrap(),
            ],
            queries: Mutex::new(Vec::new()),
        };

        assert_eq!(
            resolve_udp_tracker_url_for_source(
                "udp://tracker.example:6969/announce",
                &resolver,
                IpAddr::V4(Ipv4Addr::LOCALHOST),
            )
            .await
            .unwrap(),
            "192.0.2.10:6969".parse::<std::net::SocketAddr>().unwrap()
        );
        assert_eq!(
            resolve_udp_tracker_url_for_source(
                "udp://tracker.example:6969/announce",
                &resolver,
                IpAddr::V6(Ipv6Addr::LOCALHOST),
            )
            .await
            .unwrap(),
            "[2001:db8::1]:6969"
                .parse::<std::net::SocketAddr>()
                .unwrap()
        );
    }

    #[tokio::test]
    async fn source_bound_udp_tracker_resolution_rejects_missing_family() {
        let resolver = MockUdpTrackerResolver {
            addresses: vec!["192.0.2.10:6969".parse().unwrap()],
            queries: Mutex::new(Vec::new()),
        };

        assert!(
            resolve_udp_tracker_url_for_source(
                "udp://tracker.example:6969/announce",
                &resolver,
                IpAddr::V6(Ipv6Addr::LOCALHOST),
            )
            .await
            .is_err()
        );
    }

    #[test]
    fn udp_announce_response_converts_to_unified_tracker_response() {
        let udp_response = UdpAnnounceResponse {
            interval: 1800,
            leechers: 2,
            seeders: 3,
            peers: vec![CompactPeerInfo {
                ip: "192.0.2.10".parse().unwrap(),
                port: 6881,
            }],
        };

        assert_eq!(
            TrackerResponse::from(udp_response),
            TrackerResponse::Success(TrackerResponseSuccessInfo {
                interval: 1800,
                external_ip: None,
                peers: vec![PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.10".to_string(),
                    port: 6881,
                }],
                complete: Some(3),
                incomplete: Some(2),
                ..Default::default()
            })
        );
    }

    #[test]
    fn injected_id_generator_provides_distinct_transactions_and_key() {
        let generator = FixedUdpTrackerIdGenerator {
            transaction_ids: Mutex::new(VecDeque::from([0x1112_1314, 0x2122_2324])),
            key: 0x3132_3334,
        };

        assert_eq!(generator.transaction_id(), 0x1112_1314);
        assert_eq!(generator.transaction_id(), 0x2122_2324);
        assert_eq!(generator.key(), 0x3132_3334);
        assert!(generator.transaction_ids.lock().unwrap().is_empty());
    }

    #[test]
    fn random_id_generator_keeps_one_key_for_its_lifetime() {
        let generator = RandomUdpTrackerIdGenerator::new();

        let first = generator.key();
        assert_eq!(generator.key(), first);
        assert_eq!(generator.key(), first);
    }

    #[tokio::test]
    async fn source_bound_client_pool_shares_key_but_isolates_clients() {
        let mut clients = SourceBoundUdpTrackerClients::with_key(0x1234_5678);
        let source4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let source6 = IpAddr::V6(Ipv6Addr::LOCALHOST);
        let tracker_a = "udp://tracker-a.example:6969/announce";
        let tracker_b = "udp://tracker-b.example:6969/announce";

        let first4 = clients.client_for(tracker_a, source4);
        let second4 = clients.client_for(tracker_a, source4);
        let first6 = clients.client_for(tracker_a, source6);
        let other_tracker = clients.client_for(tracker_b, source4);

        assert!(Arc::ptr_eq(&first4, &second4));
        assert!(!Arc::ptr_eq(&first4, &first6));
        assert!(!Arc::ptr_eq(&first4, &other_tracker));
        assert_eq!(clients.clients.len(), 3);
        for client in clients.clients.values() {
            assert_eq!(client.lock().await.id_generator.key(), 0x1234_5678);
        }
    }

    #[tokio::test]
    async fn udp_request_adapter_builds_connect_and_announce_then_unifies_response() {
        let connect_response = vec![
            0x00, 0x00, 0x00, 0x00, 0x11, 0x12, 0x13, 0x14, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        let announce_response = vec![
            0x00, 0x00, 0x00, 0x01, 0x21, 0x22, 0x23, 0x24, 0x00, 0x00, 0x07, 0x08, 0x00, 0x00,
            0x00, 0x02, 0x00, 0x00, 0x00, 0x03, 192, 0, 2, 10, 0x1a, 0xe1,
        ];
        let transport = SequenceUdpTrackerTransport {
            responses: Mutex::new(VecDeque::from([connect_response, announce_response])),
            requests: Mutex::new(Vec::new()),
        };
        let timeout = SequenceUdpTrackerTimeout {
            should_timeout: Mutex::new(VecDeque::from([false, false])),
            durations: Mutex::new(Vec::new()),
        };
        let clock = FixedUdpTrackerClock {
            now: Instant::now(),
        };
        let resolver = MockUdpTrackerResolver {
            addresses: vec!["192.0.2.1:6969".parse().unwrap()],
            queries: Mutex::new(Vec::new()),
        };
        let ids = FixedUdpTrackerIdGenerator {
            transaction_ids: Mutex::new(VecDeque::from([0x1112_1314, 0x2122_2324])),
            key: 0x3132_3334,
        };
        let common = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 3,
            downloaded: 4,
            left: 5,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut client = UdpTrackerClient::new();

        let response = request_udp(
            &mut client,
            &transport,
            &timeout,
            &clock,
            &resolver,
            &ids,
            "udp://tracker.example:6969/announce",
            &common,
        )
        .await
        .unwrap();

        assert_eq!(
            response,
            TrackerResponse::Success(TrackerResponseSuccessInfo {
                interval: 1800,
                external_ip: None,
                peers: vec![PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.10".to_string(),
                    port: 6881,
                }],
                complete: Some(3),
                incomplete: Some(2),
                ..Default::default()
            })
        );
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(&requests[0].1[12..16], &0x1112_1314_u32.to_be_bytes());
        assert_eq!(&requests[1].1[12..16], &0x2122_2324_u32.to_be_bytes());
        assert_eq!(&requests[1].1[88..92], &0x3132_3334_u32.to_be_bytes());
        assert_eq!(&requests[1].1[92..96], &(-1_i32).to_be_bytes());
    }

    #[tokio::test]
    async fn udp_request_adapter_rejects_url_before_generating_ids_or_sending() {
        let transport = MockUdpTrackerTransport::responding_with(Vec::new());
        let timeout = SequenceUdpTrackerTimeout {
            should_timeout: Mutex::new(VecDeque::new()),
            durations: Mutex::new(Vec::new()),
        };
        let clock = FixedUdpTrackerClock {
            now: Instant::now(),
        };
        let resolver = MockUdpTrackerResolver {
            addresses: Vec::new(),
            queries: Mutex::new(Vec::new()),
        };
        let ids = FixedUdpTrackerIdGenerator {
            transaction_ids: Mutex::new(VecDeque::from([1, 2])),
            key: 3,
        };
        let common = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let mut client = UdpTrackerClient::new();

        assert!(
            request_udp(
                &mut client,
                &transport,
                &timeout,
                &clock,
                &resolver,
                &ids,
                "http://tracker.example/announce",
                &common,
            )
            .await
            .is_err()
        );
        assert!(transport.requests.lock().unwrap().is_empty());
        assert_eq!(ids.transaction_ids.lock().unwrap().len(), 2);
    }

    #[test]
    fn default_udp_client_starts_without_tracker_connection() {
        let client = DefaultUdpTrackerClient::new();
        assert_eq!(client.client.connection_id, None);
    }

    #[tokio::test]
    async fn default_udp_client_rejects_non_udp_url_before_network_request() {
        let common = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let mut client = DefaultUdpTrackerClient::new();

        assert!(
            client
                .request("http://tracker.example/announce", &common)
                .await
                .is_err()
        );
        assert_eq!(client.client.connection_id, None);
    }

    #[tokio::test]
    async fn injectable_timeout_can_complete_without_waiting_and_records_duration() {
        let timeout = MockUdpTrackerTimeout {
            should_timeout: false,
            durations: Mutex::new(Vec::new()),
        };

        let output = timeout.timeout(Duration::from_secs(15), async { 42 }).await;

        assert_eq!(output, Some(42));
        assert_eq!(
            timeout.durations.lock().unwrap().as_slice(),
            &[Duration::from_secs(15)]
        );
    }

    #[tokio::test]
    async fn injectable_timeout_can_expire_without_polling_future() {
        let timeout = MockUdpTrackerTimeout {
            should_timeout: true,
            durations: Mutex::new(Vec::new()),
        };

        let output = timeout
            .timeout(Duration::from_secs(30), std::future::pending::<u32>())
            .await;

        assert_eq!(output, None);
        assert_eq!(
            timeout.durations.lock().unwrap().as_slice(),
            &[Duration::from_secs(30)]
        );
    }

    #[tokio::test]
    async fn connect_retries_twice_then_returns_third_response() {
        let response = vec![
            0x00, 0x00, 0x00, 0x00, 0x12, 0x34, 0x56, 0x78, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        let transport = MockUdpTrackerTransport::responding_with(response);
        let timeout = SequenceUdpTrackerTimeout {
            should_timeout: Mutex::new(VecDeque::from([true, true, false])),
            durations: Mutex::new(Vec::new()),
        };
        let tracker = "127.0.0.1:6969".parse().unwrap();

        let connection_id =
            connect_udp_tracker_with_retries(&transport, &timeout, tracker, 0x1234_5678)
                .await
                .unwrap();

        assert_eq!(connection_id, 0x0123_4567_89ab_cdef);
        assert_eq!(
            timeout.durations.lock().unwrap().as_slice(),
            &[
                Duration::from_secs(15),
                Duration::from_secs(30),
                Duration::from_secs(60),
            ]
        );
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(requests.windows(2).all(|pair| pair[0] == pair[1]));
    }

    #[tokio::test]
    async fn connect_retries_all_nine_attempts_before_timing_out() {
        let transport = MockUdpTrackerTransport::responding_with(vec![0; 16]);
        let timeout = SequenceUdpTrackerTimeout {
            should_timeout: Mutex::new(VecDeque::from([true; 9])),
            durations: Mutex::new(Vec::new()),
        };
        let tracker = "127.0.0.1:6969".parse().unwrap();

        let error = connect_udp_tracker_with_retries(&transport, &timeout, tracker, 7)
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "UDP tracker connect timed out after 9 attempts"
        );
        assert_eq!(transport.requests.lock().unwrap().len(), 9);
        assert_eq!(
            timeout.durations.lock().unwrap().last(),
            Some(&Duration::from_secs(3840))
        );
    }

    #[tokio::test]
    async fn announce_retries_once_then_returns_second_response() {
        let response = vec![
            0x00, 0x00, 0x00, 0x01, // action: announce
            0x12, 0x34, 0x56, 0x78, // transaction ID
            0x00, 0x00, 0x07, 0x08, // interval: 1800
            0x00, 0x00, 0x00, 0x02, // leechers
            0x00, 0x00, 0x00, 0x03, // seeders
        ];
        let transport = MockUdpTrackerTransport::responding_with(response);
        let timeout = SequenceUdpTrackerTimeout {
            should_timeout: Mutex::new(VecDeque::from([true, false])),
            durations: Mutex::new(Vec::new()),
        };
        let tracker = "127.0.0.1:6969".parse().unwrap();
        let request = UdpAnnounceRequest {
            connection_id: 1,
            transaction_id: 0x1234_5678,
            info_hash: [2; 20],
            peer_id: [3; 20],
            downloaded: 4,
            left: 5,
            uploaded: 6,
            event: Some(TrackerAnnouncementEvent::Started),
            ip_address: 0,
            key: 7,
            num_want: -1,
            port: 6881,
        };

        let announce = announce_udp_tracker_with_retries(&transport, &timeout, tracker, request)
            .await
            .unwrap();

        assert_eq!(announce.interval, 1800);
        assert_eq!(
            timeout.durations.lock().unwrap().as_slice(),
            &[Duration::from_secs(15), Duration::from_secs(30)]
        );
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], requests[1]);
        assert_eq!(requests[0], (tracker, request.encode().to_vec()));
    }

    #[tokio::test]
    async fn announce_retries_all_nine_attempts_before_timing_out() {
        let transport = MockUdpTrackerTransport::responding_with(vec![0; 20]);
        let timeout = SequenceUdpTrackerTimeout {
            should_timeout: Mutex::new(VecDeque::from([true; 9])),
            durations: Mutex::new(Vec::new()),
        };
        let tracker = "127.0.0.1:6969".parse().unwrap();
        let request = UdpAnnounceRequest {
            connection_id: 1,
            transaction_id: 2,
            info_hash: [0; 20],
            peer_id: [0; 20],
            downloaded: 0,
            left: 1,
            uploaded: 0,
            event: None,
            ip_address: 0,
            key: 3,
            num_want: -1,
            port: 6881,
        };

        let error = announce_udp_tracker_with_retries(&transport, &timeout, tracker, request)
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "UDP tracker announce timed out after 9 attempts"
        );
        assert_eq!(transport.requests.lock().unwrap().len(), 9);
        assert_eq!(
            timeout.durations.lock().unwrap().last(),
            Some(&Duration::from_secs(3840))
        );
    }

    #[test]
    fn connection_id_is_available_for_less_than_one_minute() {
        let obtained_at = Instant::now();
        let connection_id = UdpConnectionId::new(0x0123_4567_89ab_cdef, obtained_at);

        assert_eq!(
            connection_id.value_at(obtained_at),
            Some(0x0123_4567_89ab_cdef)
        );
        assert_eq!(
            connection_id.value_at(obtained_at + Duration::from_secs(59)),
            Some(0x0123_4567_89ab_cdef)
        );
    }

    #[test]
    fn connection_id_expires_at_one_minute_and_rejects_earlier_clock() {
        let obtained_at = Instant::now();
        let connection_id = UdpConnectionId::new(7, obtained_at);

        assert_eq!(
            connection_id.value_at(obtained_at + Duration::from_secs(60)),
            None
        );
        assert_eq!(
            connection_id.value_at(obtained_at + Duration::from_secs(61)),
            None
        );
        assert_eq!(
            connection_id.value_at(obtained_at - Duration::from_secs(1)),
            None
        );
    }

    impl UdpTrackerClock for FixedUdpTrackerClock {
        fn now(&self) -> Instant {
            self.now
        }
    }

    #[test]
    fn connection_id_uses_injected_clock_for_expiration() {
        let obtained_at = Instant::now();
        let connection_id = UdpConnectionId::new(9, obtained_at);
        let valid_clock = FixedUdpTrackerClock {
            now: obtained_at + Duration::from_secs(59),
        };
        let expired_clock = FixedUdpTrackerClock {
            now: obtained_at + Duration::from_secs(60),
        };

        assert_eq!(connection_id.value(&valid_clock), Some(9));
        assert_eq!(connection_id.value(&expired_clock), None);
    }

    #[test]
    fn tracker_client_returns_stored_connection_id_before_expiration() {
        let obtained_at = Instant::now();
        let obtained_clock = FixedUdpTrackerClock { now: obtained_at };
        let valid_clock = FixedUdpTrackerClock {
            now: obtained_at + Duration::from_secs(59),
        };
        let mut client = UdpTrackerClient::new();

        assert_eq!(client.connection_id_for_announce(&obtained_clock), None);
        client.store_connection_id(11, &obtained_clock);
        assert_eq!(client.connection_id_for_announce(&valid_clock), Some(11));
    }

    #[test]
    fn tracker_client_clears_connection_id_at_expiration() {
        let obtained_at = Instant::now();
        let obtained_clock = FixedUdpTrackerClock { now: obtained_at };
        let expired_clock = FixedUdpTrackerClock {
            now: obtained_at + Duration::from_secs(60),
        };
        let mut client = UdpTrackerClient::new();
        client.store_connection_id(12, &obtained_clock);

        assert_eq!(client.connection_id_for_announce(&expired_clock), None);
        assert_eq!(client.connection_id, None);
    }

    #[tokio::test]
    async fn tracker_client_reuses_valid_connection_without_network_request() {
        let obtained_at = Instant::now();
        let obtained_clock = FixedUdpTrackerClock { now: obtained_at };
        let valid_clock = FixedUdpTrackerClock {
            now: obtained_at + Duration::from_secs(59),
        };
        let transport = MockUdpTrackerTransport::responding_with(Vec::new());
        let timeout = SequenceUdpTrackerTimeout {
            should_timeout: Mutex::new(VecDeque::new()),
            durations: Mutex::new(Vec::new()),
        };
        let mut client = UdpTrackerClient::new();
        client.store_connection_id(21, &obtained_clock);

        let connection_id = client
            .ensure_connection_id(
                &transport,
                &timeout,
                &valid_clock,
                "127.0.0.1:6969".parse().unwrap(),
                0x1234_5678,
            )
            .await
            .unwrap();

        assert_eq!(connection_id, 21);
        assert!(transport.requests.lock().unwrap().is_empty());
        assert!(timeout.durations.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn tracker_client_reconnects_and_replaces_expired_connection() {
        let obtained_at = Instant::now();
        let obtained_clock = FixedUdpTrackerClock { now: obtained_at };
        let expired_clock = FixedUdpTrackerClock {
            now: obtained_at + Duration::from_secs(60),
        };
        let response = vec![
            0x00, 0x00, 0x00, 0x00, 0x12, 0x34, 0x56, 0x78, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        let transport = MockUdpTrackerTransport::responding_with(response);
        let timeout = SequenceUdpTrackerTimeout {
            should_timeout: Mutex::new(VecDeque::from([false])),
            durations: Mutex::new(Vec::new()),
        };
        let mut client = UdpTrackerClient::new();
        client.store_connection_id(22, &obtained_clock);

        let connection_id = client
            .ensure_connection_id(
                &transport,
                &timeout,
                &expired_clock,
                "127.0.0.1:6969".parse().unwrap(),
                0x1234_5678,
            )
            .await
            .unwrap();

        assert_eq!(connection_id, 0x0123_4567_89ab_cdef);
        assert_eq!(transport.requests.lock().unwrap().len(), 1);
        assert_eq!(
            client.connection_id_for_announce(&expired_clock),
            Some(connection_id)
        );
    }

    #[tokio::test]
    async fn tracker_client_connects_then_announces_with_returned_connection_id() {
        let connect_response = vec![
            0x00, 0x00, 0x00, 0x00, 0x11, 0x12, 0x13, 0x14, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        let announce_response = vec![
            0x00, 0x00, 0x00, 0x01, 0x21, 0x22, 0x23, 0x24, 0x00, 0x00, 0x07, 0x08, 0x00, 0x00,
            0x00, 0x02, 0x00, 0x00, 0x00, 0x03,
        ];
        let transport = SequenceUdpTrackerTransport {
            responses: Mutex::new(VecDeque::from([connect_response, announce_response])),
            requests: Mutex::new(Vec::new()),
        };
        let timeout = SequenceUdpTrackerTimeout {
            should_timeout: Mutex::new(VecDeque::from([false, false])),
            durations: Mutex::new(Vec::new()),
        };
        let clock = FixedUdpTrackerClock {
            now: Instant::now(),
        };
        let tracker = "127.0.0.1:6969".parse().unwrap();
        let mut client = UdpTrackerClient::new();
        let request = UdpAnnounceRequest {
            connection_id: 0,
            transaction_id: 0x2122_2324,
            info_hash: [1; 20],
            peer_id: [2; 20],
            downloaded: 3,
            left: 4,
            uploaded: 5,
            event: Some(TrackerAnnouncementEvent::Started),
            ip_address: 0,
            key: 6,
            num_want: -1,
            port: 6881,
        };

        let response = client
            .announce(&transport, &timeout, &clock, tracker, 0x1112_1314, request)
            .await
            .unwrap();

        assert_eq!(response.interval, 1800);
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(&requests[0].1[8..12], &CONNECT_ACTION.to_be_bytes());
        assert_eq!(&requests[1].1[8..12], &ANNOUNCE_ACTION.to_be_bytes());
        assert_eq!(
            &requests[1].1[0..8],
            &0x0123_4567_89ab_cdef_u64.to_be_bytes()
        );
    }

    #[tokio::test]
    async fn tracker_client_announces_directly_with_valid_cached_connection() {
        let announce_response = vec![
            0x00, 0x00, 0x00, 0x01, 0x21, 0x22, 0x23, 0x24, 0x00, 0x00, 0x07, 0x08, 0x00, 0x00,
            0x00, 0x02, 0x00, 0x00, 0x00, 0x03,
        ];
        let transport = SequenceUdpTrackerTransport {
            responses: Mutex::new(VecDeque::from([announce_response])),
            requests: Mutex::new(Vec::new()),
        };
        let timeout = SequenceUdpTrackerTimeout {
            should_timeout: Mutex::new(VecDeque::from([false])),
            durations: Mutex::new(Vec::new()),
        };
        let clock = FixedUdpTrackerClock {
            now: Instant::now(),
        };
        let tracker = "127.0.0.1:6969".parse().unwrap();
        let mut client = UdpTrackerClient::new();
        client.store_connection_id(31, &clock);
        let request = UdpAnnounceRequest {
            connection_id: 999,
            transaction_id: 0x2122_2324,
            info_hash: [0; 20],
            peer_id: [0; 20],
            downloaded: 0,
            left: 1,
            uploaded: 0,
            event: None,
            ip_address: 0,
            key: 1,
            num_want: -1,
            port: 6881,
        };

        client
            .announce(&transport, &timeout, &clock, tracker, 7, request)
            .await
            .unwrap();

        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(&requests[0].1[8..12], &ANNOUNCE_ACTION.to_be_bytes());
        assert_eq!(&requests[0].1[0..8], &31_u64.to_be_bytes());
    }
}
