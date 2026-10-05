//! Shared peer listeners and routing of pre-read inbound handshakes.
use std::collections::HashMap;
use std::error::Error;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

use crate::encryption::accept_mse;
use crate::peer::handshake::{HANDSHAKE_LENGTH, Handshake, read_handshake_with_timeout};
use crate::peer::stream::PeerTransport;

pub struct RoutedInboundPeer {
    pub stream: PeerTransport,
    pub remote_address: SocketAddr,
    pub handshake: Handshake,
}

// A weak channel identity does not keep the data stream open.
#[derive(Clone)]
pub(crate) struct InboundRegistration {
    info_hash: [u8; 20],
    sender: tokio::sync::mpsc::WeakSender<RoutedInboundPeer>,
}

#[derive(Clone, Default)]
pub struct InboundPeerRouter {
    routes: std::sync::Arc<RwLock<HashMap<[u8; 20], tokio::sync::mpsc::Sender<RoutedInboundPeer>>>>,
}

impl InboundPeerRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(
        &self,
        info_hash: [u8; 20],
        capacity: usize,
    ) -> Result<tokio::sync::mpsc::Receiver<RoutedInboundPeer>, String> {
        self.register_owned(info_hash, capacity)
            .await
            .map(|(receiver, _)| receiver)
    }

    pub(crate) async fn register_owned(
        &self,
        info_hash: [u8; 20],
        capacity: usize,
    ) -> Result<
        (
            tokio::sync::mpsc::Receiver<RoutedInboundPeer>,
            InboundRegistration,
        ),
        String,
    > {
        if capacity == 0 {
            return Err("inbound peer route capacity must be positive".to_string());
        }
        let mut routes = self.routes.write().await;
        if routes.contains_key(&info_hash) {
            return Err("inbound peer route is already registered".to_string());
        }
        let (sender, receiver) = tokio::sync::mpsc::channel(capacity);
        let registration = InboundRegistration {
            info_hash,
            sender: sender.downgrade(),
        };
        routes.insert(info_hash, sender);
        Ok((receiver, registration))
    }

    pub(crate) async fn unregister_owned(&self, registration: &InboundRegistration) -> bool {
        let mut routes = self.routes.write().await;
        let owns = registration.sender.upgrade().is_some_and(|expected| {
            routes
                .get(&registration.info_hash)
                .is_some_and(|current| current.same_channel(&expected))
        });
        if !owns {
            return false;
        }
        routes.remove(&registration.info_hash);
        true
    }

    pub async fn unregister(&self, info_hash: &[u8; 20]) -> bool {
        self.routes.write().await.remove(info_hash).is_some()
    }

    pub async fn route(&self, peer: RoutedInboundPeer) -> Result<(), String> {
        let sender = self
            .routes
            .read()
            .await
            .get(&peer.handshake.info_hash)
            .cloned();
        let Some(sender) = sender else {
            return Err("peer handshake info hash has no active torrent route".to_string());
        };
        sender
            .send(peer)
            .await
            .map_err(|_| "inbound peer route receiver is closed".to_string())
    }

    pub async fn registered_info_hashes(&self) -> Vec<[u8; 20]> {
        self.routes.read().await.keys().copied().collect()
    }
}

pub async fn route_inbound_peer_by_handshake<S>(
    stream: S,
    remote_address: SocketAddr,
    router: &InboundPeerRouter,
    handshake_timeout: Duration,
) -> Result<(), Box<dyn Error>>
where
    S: Into<PeerTransport>,
{
    let mut stream = stream.into();
    let handshake = read_handshake_with_timeout(&mut stream, handshake_timeout).await?;
    router
        .route(RoutedInboundPeer {
            stream,
            remote_address,
            handshake,
        })
        .await
        .map_err(Into::into)
}

async fn route_inbound_tcp_peer(
    stream: TcpStream,
    remote_address: SocketAddr,
    router: &InboundPeerRouter,
    handshake_timeout: Duration,
) -> Result<(), Box<dyn Error>> {
    let plaintext = tokio::time::timeout(handshake_timeout, detect_plaintext_handshake(&stream))
        .await
        .map_err(|_| "inbound peer protocol detection timed out")??;
    if plaintext {
        return route_inbound_peer_by_handshake(stream, remote_address, router, handshake_timeout)
            .await;
    }
    let info_hashes = router.registered_info_hashes().await;
    let (matched_info_hash, mut stream) =
        tokio::time::timeout(handshake_timeout, accept_mse(stream, &info_hashes))
            .await
            .map_err(|_| "inbound MSE handshake timed out")??;
    let handshake = read_handshake_with_timeout(&mut stream, handshake_timeout).await?;
    if handshake.info_hash != matched_info_hash {
        return Err("MSE SKEY does not match the encrypted BitTorrent handshake".into());
    }
    router
        .route(RoutedInboundPeer {
            stream: PeerTransport::MseTcp(Box::new(stream)),
            remote_address,
            handshake,
        })
        .await
        .map_err(Into::into)
}

async fn detect_plaintext_handshake(stream: &TcpStream) -> Result<bool, Box<dyn Error>> {
    let mut encoded = [0; HANDSHAKE_LENGTH];
    loop {
        let length = stream.peek(&mut encoded).await?;
        if length == 0 {
            return Err("inbound peer closed before protocol detection".into());
        }
        if encoded[0] != crate::peer::handshake::PROTOCOL_NAME.len() as u8 {
            return Ok(false);
        }
        if length == HANDSHAKE_LENGTH {
            return Ok(Handshake::decode(&encoded).is_ok());
        }
        tokio::task::yield_now().await;
    }
}

struct SharedPeerListenerInner {
    listener: std::sync::Arc<TcpListener>,
    router: InboundPeerRouter,
    handshake_timeout: Duration,
    shutdown: tokio::sync::watch::Sender<bool>,
}

impl Drop for SharedPeerListenerInner {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
    }
}

#[derive(Clone)]
pub struct SharedPeerListener {
    inner: std::sync::Arc<SharedPeerListenerInner>,
}

impl SharedPeerListener {
    pub async fn bind(
        ip: IpAddr,
        candidate_ports: &[u16],
        handshake_timeout: Duration,
    ) -> std::io::Result<Self> {
        let listener = bind_peer_listener(ip, candidate_ports).await?;
        Ok(Self::from_listener(listener, handshake_timeout))
    }

    pub(crate) fn from_listener(listener: TcpListener, handshake_timeout: Duration) -> Self {
        let listener = std::sync::Arc::new(listener);
        let router = InboundPeerRouter::new();
        let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
        tokio::spawn(run_shared_peer_listener(
            std::sync::Arc::clone(&listener),
            router.clone(),
            handshake_timeout,
            shutdown_receiver,
        ));
        Self {
            inner: std::sync::Arc::new(SharedPeerListenerInner {
                listener,
                router,
                handshake_timeout,
                shutdown,
            }),
        }
    }

    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.inner.listener.local_addr()
    }

    pub fn listener(&self) -> &TcpListener {
        &self.inner.listener
    }

    pub fn router(&self) -> InboundPeerRouter {
        self.inner.router.clone()
    }

    pub fn handshake_timeout(&self) -> Duration {
        self.inner.handshake_timeout
    }

    pub(crate) async fn register_owned(
        &self,
        info_hash: [u8; 20],
        capacity: usize,
    ) -> Result<
        (
            tokio::sync::mpsc::Receiver<RoutedInboundPeer>,
            InboundRegistration,
        ),
        String,
    > {
        self.inner.router.register_owned(info_hash, capacity).await
    }

    pub(crate) async fn unregister_owned(&self, registration: &InboundRegistration) -> bool {
        self.inner.router.unregister_owned(registration).await
    }

    pub async fn register(
        &self,
        info_hash: [u8; 20],
        capacity: usize,
    ) -> Result<tokio::sync::mpsc::Receiver<RoutedInboundPeer>, String> {
        self.inner.router.register(info_hash, capacity).await
    }

    pub async fn unregister(&self, info_hash: &[u8; 20]) -> bool {
        self.inner.router.unregister(info_hash).await
    }
}

async fn run_shared_peer_listener(
    listener: std::sync::Arc<TcpListener>,
    router: InboundPeerRouter,
    handshake_timeout: Duration,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        let accepted = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
                continue;
            }
            accepted = listener.accept() => accepted,
        };
        let (stream, remote_address) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                tracing::warn!(target: "rbittorrent::peer::session", %error, "shared peer listener accept failed");
                continue;
            }
        };
        let router = router.clone();
        tokio::spawn(async move {
            if let Err(error) =
                route_inbound_tcp_peer(stream, remote_address, &router, handshake_timeout).await
            {
                tracing::warn!(target: "rbittorrent::peer::session", peer = %remote_address, %error, "shared inbound peer routing failed");
            }
        });
    }
}

pub async fn bind_peer_listener(
    ip: IpAddr,
    candidate_ports: &[u16],
) -> std::io::Result<TcpListener> {
    if candidate_ports.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "peer listener requires at least one candidate port",
        ));
    }

    let mut last_address_in_use = None;
    for port in candidate_ports {
        match TcpListener::bind(SocketAddr::new(ip, *port)).await {
            Ok(listener) => return Ok(listener),
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                last_address_in_use = Some(error);
            }
            Err(error) => return Err(error),
        }
    }
    match last_address_in_use {
        Some(error) => Err(error),
        None => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "peer listener requires at least one candidate port",
        )),
    }
}

#[cfg(test)]
mod tests;
