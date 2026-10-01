use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpStream, ToSocketAddrs, UdpSocket};

use crate::encryption::{MseEncryptedStream, initiate_mse};
use crate::peer::session::{InboundPeerRouter, route_inbound_peer_by_handshake};
use crate::utp::{
    UtpError, UtpListenerHandle, UtpStream, accept_incoming_syn_via_listener,
    connect_stream_via_listener, registered_session_into_stream, spawn_utp_listener,
};

/// Reserve matching TCP/UDP sockets before starting either listener actor.
/// Port zero gets a bounded retry because an ephemeral TCP port can be busy for UDP.
pub async fn bind_peer_services_on_same_port(
    ip: std::net::IpAddr,
    candidate_ports: &[u16],
    handshake_timeout: Duration,
    receive_window: u32,
) -> std::io::Result<(crate::peer::session::SharedPeerListener, SharedUtpService)> {
    let mut last_error = std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        "peer services require at least one candidate port",
    );
    for &port in candidate_ports {
        for _ in 0..if port == 0 { 8 } else { 1 } {
            let address = SocketAddr::new(ip, port);
            let tcp = match tokio::net::TcpListener::bind(address).await {
                Ok(socket) => socket,
                Err(error) => {
                    let error = std::io::Error::new(
                        error.kind(),
                        format!("failed to bind TCP {address}: {error}"),
                    );
                    if error.kind() != std::io::ErrorKind::AddrInUse {
                        return Err(error);
                    }
                    last_error = error;
                    continue;
                }
            };
            let address = tcp.local_addr()?;
            let udp = match UdpSocket::bind(address).await {
                Ok(socket) => socket,
                Err(error) => {
                    // No background actor owns TCP yet: release it synchronously.
                    drop(tcp);
                    let error = std::io::Error::new(
                        error.kind(),
                        format!("failed to bind UDP {address}: {error}"),
                    );
                    if error.kind() != std::io::ErrorKind::AddrInUse {
                        return Err(error);
                    }
                    last_error = error;
                    continue;
                }
            };
            let listener =
                crate::peer::session::SharedPeerListener::from_listener(tcp, handshake_timeout);
            let service = SharedUtpService::with_inbound_router(
                Arc::new(udp),
                None,
                listener.router(),
                handshake_timeout,
                receive_window,
            )?;
            return Ok((listener, service));
        }
    }
    Err(last_error)
}

const UTP_FALLBACK_PROBE_TIMEOUT: Duration = Duration::from_millis(500);
const UTP_FALLBACK_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

struct SharedUtpServiceInner {
    socket: Arc<UdpSocket>,
    listener: UtpListenerHandle,
}

#[derive(Clone)]
pub struct SharedUtpService {
    inner: Arc<SharedUtpServiceInner>,
}

impl SharedUtpService {
    pub async fn bind(address: impl ToSocketAddrs) -> std::io::Result<Self> {
        let socket = Arc::new(UdpSocket::bind(address).await?);
        Ok(Self::from_socket(socket))
    }

    pub fn from_socket(socket: Arc<UdpSocket>) -> Self {
        let (listener, incoming, listener_task) = spawn_utp_listener(Arc::clone(&socket));
        drop(incoming);
        drop(listener_task);
        Self {
            inner: Arc::new(SharedUtpServiceInner { socket, listener }),
        }
    }

    pub async fn bind_with_inbound_router(
        address: impl ToSocketAddrs,
        router: InboundPeerRouter,
        handshake_timeout: Duration,
        receive_window: u32,
    ) -> std::io::Result<Self> {
        let socket = Arc::new(UdpSocket::bind(address).await?);
        Self::with_inbound_router(socket, None, router, handshake_timeout, receive_window)
    }

    pub(crate) fn from_shared_udp_with_inbound_router(
        endpoint: Arc<crate::shared_udp::SharedUdp>,
        router: InboundPeerRouter,
        handshake_timeout: Duration,
        receive_window: u32,
    ) -> std::io::Result<Self> {
        let input = endpoint.subscribe(crate::shared_udp::Protocol::Utp)?;
        Self::with_inbound_router(
            endpoint.socket(),
            Some(input),
            router,
            handshake_timeout,
            receive_window,
        )
    }

    fn with_inbound_router(
        socket: Arc<UdpSocket>,
        input: Option<crate::shared_udp::DatagramReceiver>,
        router: InboundPeerRouter,
        handshake_timeout: Duration,
        receive_window: u32,
    ) -> std::io::Result<Self> {
        let (listener, mut incoming, listener_task) = match input {
            Some(input) => crate::utp::spawn_utp_listener_shared(input),
            None => spawn_utp_listener(Arc::clone(&socket)),
        };
        drop(listener_task);
        let service = Self {
            inner: Arc::new(SharedUtpServiceInner { socket, listener }),
        };
        let weak_service = Arc::downgrade(&service.inner);
        tokio::spawn(async move {
            while let Some(syn) = incoming.recv().await {
                let Some(service) = weak_service.upgrade() else {
                    return;
                };
                let socket = Arc::clone(&service.socket);
                let listener = service.listener.clone();
                let router = router.clone();
                tokio::spawn(async move {
                    let remote_address = syn.remote;
                    let result = async {
                        let registered = accept_incoming_syn_via_listener(
                            &socket,
                            &listener,
                            syn,
                            receive_window,
                        )
                        .await
                        .map_err(|error| error.to_string())?;
                        let stream = registered_session_into_stream(
                            socket,
                            listener,
                            registered,
                            receive_window,
                        );
                        route_inbound_peer_by_handshake(
                            stream,
                            remote_address,
                            &router,
                            handshake_timeout,
                        )
                        .await
                        .map_err(|error| error.to_string())
                    }
                    .await;
                    if let Err(error) = result {
                        tracing::warn!(peer = %remote_address, %error, "shared inbound uTP peer routing failed");
                    }
                });
            }
        });
        Ok(service)
    }

    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.inner.socket.local_addr()
    }

    async fn connect(
        &self,
        remote: SocketAddr,
        receive_window: u32,
    ) -> Result<UtpStream, UtpError> {
        connect_stream_via_listener(
            Arc::clone(&self.inner.socket),
            self.inner.listener.clone(),
            remote,
            receive_window,
        )
        .await
    }

    pub async fn shutdown(&self) -> Result<(), UtpError> {
        self.inner.listener.shutdown().await
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OutboundTransportPolicy {
    TcpOnly,
    UtpOnly,
    UtpThenTcp,
}

#[derive(Clone)]
pub struct OutboundPeerConnector {
    policy: OutboundTransportPolicy,
    utp: Option<SharedUtpService>,
    utp_receive_window: u32,
    mse_enabled: bool,
    diagnostics: Option<tokio::sync::mpsc::Sender<OutboundPeerConnectionEvent>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OutboundPeerConnectionStatus {
    Connecting,
    Connected,
    Failed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutboundPeerConnectionEvent {
    pub endpoint: String,
    pub status: OutboundPeerConnectionStatus,
    pub message: String,
}

struct ConnectionAttemptGuard<'a> {
    connector: &'a OutboundPeerConnector,
    remote: SocketAddr,
    finished: bool,
}

impl Drop for ConnectionAttemptGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.connector.report(
                self.remote,
                OutboundPeerConnectionStatus::Failed,
                "peer connection attempt cancelled or its deadline expired",
            );
        }
    }
}

impl OutboundPeerConnector {
    pub fn tcp_only() -> Self {
        Self {
            policy: OutboundTransportPolicy::TcpOnly,
            utp: None,
            utp_receive_window: 0,
            mse_enabled: false,
            diagnostics: None,
        }
    }

    pub fn utp_only(utp: SharedUtpService, receive_window: u32) -> Self {
        Self {
            policy: OutboundTransportPolicy::UtpOnly,
            utp: Some(utp),
            utp_receive_window: receive_window,
            mse_enabled: false,
            diagnostics: None,
        }
    }

    pub fn utp_then_tcp(utp: SharedUtpService, receive_window: u32) -> Self {
        Self {
            policy: OutboundTransportPolicy::UtpThenTcp,
            utp: Some(utp),
            utp_receive_window: receive_window,
            mse_enabled: false,
            diagnostics: None,
        }
    }

    pub fn with_mse(mut self, enabled: bool) -> Self {
        self.mse_enabled = enabled;
        self
    }

    pub fn with_diagnostics(
        mut self,
        diagnostics: tokio::sync::mpsc::Sender<OutboundPeerConnectionEvent>,
    ) -> Self {
        self.diagnostics = Some(diagnostics);
        self
    }

    fn report(
        &self,
        remote: SocketAddr,
        status: OutboundPeerConnectionStatus,
        message: impl Into<String>,
    ) {
        let Some(diagnostics) = &self.diagnostics else {
            return;
        };
        let _ = diagnostics.try_send(OutboundPeerConnectionEvent {
            endpoint: remote.to_string(),
            status,
            message: message.into(),
        });
    }

    pub fn mse_enabled(&self) -> bool {
        self.mse_enabled
    }

    pub fn policy(&self) -> OutboundTransportPolicy {
        self.policy
    }

    pub fn utp_local_addr(&self) -> Option<SocketAddr> {
        self.utp
            .as_ref()
            .and_then(|service| service.local_addr().ok())
    }

    pub async fn connect(
        &self,
        remote: SocketAddr,
        timeout: Duration,
    ) -> std::io::Result<PeerTransport> {
        match self.policy {
            OutboundTransportPolicy::TcpOnly => connect_tcp(remote, timeout).await,
            OutboundTransportPolicy::UtpOnly => self.connect_utp(remote, timeout).await,
            OutboundTransportPolicy::UtpThenTcp => tokio::time::timeout(
                timeout,
                connect_with_staggered_fallback(
                    self.connect_utp(remote, timeout.min(UTP_FALLBACK_CONNECT_TIMEOUT)),
                    connect_tcp(remote, timeout),
                    UTP_FALLBACK_PROBE_TIMEOUT.min(timeout / 2),
                ),
            )
            .await
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::TimedOut, "peer transports timed out")
            })?,
        }
    }

    pub async fn connect_for_torrent(
        &self,
        remote: SocketAddr,
        timeout: Duration,
        info_hash: [u8; 20],
    ) -> std::io::Result<PeerTransport> {
        self.report(
            remote,
            OutboundPeerConnectionStatus::Connecting,
            "opening peer transport",
        );
        let mut attempt = ConnectionAttemptGuard {
            connector: self,
            remote,
            finished: false,
        };
        let result = async {
            let wait = crate::pipeline_timing::StageTimer::start(info_hash, "connect_wait");
            let admission = tokio::time::timeout(timeout, crate::network_budget::process().connect.acquire(info_hash)).await;
            wait.finish(admission.is_ok());
            let _permit = admission.map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "peer connection admission timed out"))?;
            let stage = crate::pipeline_timing::StageTimer::start(info_hash, "connect");
            let result = if !self.mse_enabled || self.policy == OutboundTransportPolicy::UtpOnly {
                self.connect(remote, timeout).await
            } else {
                let encrypted: std::io::Result<PeerTransport> = async {
                    let stream = connect_tcp_stream(remote, timeout).await?;
                    let stream = tokio::time::timeout(timeout, initiate_mse(stream, info_hash))
                        .await
                        .map_err(|_| {
                            std::io::Error::new(std::io::ErrorKind::TimedOut, "MSE handshake timed out")
                        })??;
                    Ok(PeerTransport::MseTcp(Box::new(stream)))
                }
                .await;
                match encrypted {
                    Ok(stream) => Ok(stream),
                    Err(mse_error) => self.connect(remote, timeout).await.map_err(|fallback_error| {
                        std::io::Error::other(format!(
                            "MSE TCP connect failed: {mse_error}; plaintext fallback failed: {fallback_error}"
                        ))
                    }),
                }
            };
            stage.finish(result.is_ok());
            result
        }.await;
        attempt.finished = true;
        if let Ok(transport) = &result {
            tracing::debug!(
                peer = %remote,
                transport = %transport.kind(),
                "outbound peer transport connected"
            );
            self.report(
                remote,
                OutboundPeerConnectionStatus::Connected,
                format!("{} transport connected", transport.kind()),
            );
        } else if let Err(error) = &result {
            self.report(
                remote,
                OutboundPeerConnectionStatus::Failed,
                error.to_string(),
            );
        }
        result
    }

    pub async fn connect_host_for_torrent(
        &self,
        host: &str,
        port: u16,
        timeout: Duration,
        info_hash: [u8; 20],
    ) -> std::io::Result<(SocketAddr, PeerTransport)> {
        if host.is_empty() || host.contains('\0') || port == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "peer hostname must be non-empty without NUL and port must be non-zero",
            ));
        }
        tokio::time::timeout(timeout, async {
            let addresses = tokio::net::lookup_host((host, port)).await?;
            let mut seen = std::collections::HashSet::new();
            let mut last_error = None;
            for remote in addresses {
                if !seen.insert(remote) || !is_usable_outbound_ip(remote.ip()) {
                    continue;
                }
                match self.connect_for_torrent(remote, timeout, info_hash).await {
                    Ok(stream) => return Ok((remote, stream)),
                    Err(error) => last_error = Some(error),
                }
            }
            match last_error {
                Some(error) => Err(error),
                None => Err(std::io::Error::new(
                    std::io::ErrorKind::AddrNotAvailable,
                    "peer hostname resolved to no usable addresses",
                )),
            }
        })
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "peer hostname resolution or connection timed out",
            )
        })?
    }

    async fn connect_utp(
        &self,
        remote: SocketAddr,
        timeout: Duration,
    ) -> std::io::Result<PeerTransport> {
        let service = self
            .utp
            .as_ref()
            .ok_or_else(|| std::io::Error::other("uTP service is not configured"))?;
        let stream =
            tokio::time::timeout(timeout, service.connect(remote, self.utp_receive_window))
                .await
                .map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "uTP connection timed out")
                })?
                .map_err(std::io::Error::other)?;
        Ok(PeerTransport::Utp(stream))
    }
}

fn is_usable_outbound_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(ip) => {
            !ip.is_unspecified() && !ip.is_broadcast() && !ip.is_multicast()
        }
        std::net::IpAddr::V6(ip) => !ip.is_unspecified() && !ip.is_multicast(),
    }
}

async fn connect_tcp(remote: SocketAddr, timeout: Duration) -> std::io::Result<PeerTransport> {
    Ok(PeerTransport::Tcp(
        connect_tcp_stream(remote, timeout).await?,
    ))
}

async fn connect_tcp_stream(remote: SocketAddr, timeout: Duration) -> std::io::Result<TcpStream> {
    tokio::time::timeout(timeout, TcpStream::connect(remote))
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "peer connection timed out")
        })?
}

/// A connected byte stream that can carry the BitTorrent peer wire protocol.
#[derive(Debug)]
pub enum PeerTransport {
    Tcp(TcpStream),
    MseTcp(Box<MseEncryptedStream<TcpStream>>),
    Utp(UtpStream),
    WebTorrent(crate::peer::webtorrent_stream::WebTorrentStream),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PeerTransportKind {
    Tcp,
    MseTcp,
    Utp,
    WebTorrent,
}

impl std::fmt::Display for PeerTransportKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Tcp => "tcp",
            Self::MseTcp => "mse-tcp",
            Self::Utp => "utp",
            Self::WebTorrent => "webtorrent",
        })
    }
}

impl PeerTransport {
    pub fn kind(&self) -> PeerTransportKind {
        match self {
            Self::Tcp(_) => PeerTransportKind::Tcp,
            Self::MseTcp(_) => PeerTransportKind::MseTcp,
            Self::Utp(_) => PeerTransportKind::Utp,
            Self::WebTorrent(_) => PeerTransportKind::WebTorrent,
        }
    }
}

impl From<TcpStream> for PeerTransport {
    fn from(stream: TcpStream) -> Self {
        Self::Tcp(stream)
    }
}

impl From<UtpStream> for PeerTransport {
    fn from(stream: UtpStream) -> Self {
        Self::Utp(stream)
    }
}

impl AsyncRead for PeerTransport {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_read(context, buffer),
            Self::MseTcp(stream) => Pin::new(stream).poll_read(context, buffer),
            Self::Utp(stream) => Pin::new(stream).poll_read(context, buffer),
            Self::WebTorrent(stream) => Pin::new(stream).poll_read(context, buffer),
        }
    }
}

impl AsyncWrite for PeerTransport {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write(context, buffer),
            Self::MseTcp(stream) => Pin::new(stream).poll_write(context, buffer),
            Self::Utp(stream) => Pin::new(stream).poll_write(context, buffer),
            Self::WebTorrent(stream) => Pin::new(stream).poll_write(context, buffer),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(context),
            Self::MseTcp(stream) => Pin::new(stream).poll_flush(context),
            Self::Utp(stream) => Pin::new(stream).poll_flush(context),
            Self::WebTorrent(stream) => Pin::new(stream).poll_flush(context),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(context),
            Self::MseTcp(stream) => Pin::new(stream).poll_shutdown(context),
            Self::Utp(stream) => Pin::new(stream).poll_shutdown(context),
            Self::WebTorrent(stream) => Pin::new(stream).poll_shutdown(context),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write_vectored(context, buffers),
            Self::MseTcp(stream) => {
                if let Some(first) = buffers.iter().find(|buffer| !buffer.is_empty()) {
                    Pin::new(stream).poll_write(context, first)
                } else {
                    Poll::Ready(Ok(0))
                }
            }
            Self::Utp(stream) => Pin::new(stream).poll_write_vectored(context, buffers),
            Self::WebTorrent(stream) => Pin::new(stream).poll_write_vectored(context, buffers),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(stream) => stream.is_write_vectored(),
            Self::MseTcp(_) => false,
            Self::Utp(stream) => stream.is_write_vectored(),
            Self::WebTorrent(stream) => stream.is_write_vectored(),
        }
    }
}

// Start TCP after a short head start, without cancelling a slow uTP handshake.
// Dropping the losing future releases its pending route/socket as usual.
async fn connect_with_staggered_fallback<T>(
    utp: impl std::future::Future<Output = std::io::Result<T>>,
    tcp: impl std::future::Future<Output = std::io::Result<T>>,
    fallback_delay: Duration,
) -> std::io::Result<T> {
    tokio::pin!(utp);
    let early_error = tokio::select! {
        result = &mut utp => match result {
            Ok(stream) => return Ok(stream),
            Err(error) => Some(error),
        },
        _ = tokio::time::sleep(fallback_delay) => None,
    };
    let combine = |utp_error, tcp_error| {
        std::io::Error::other(format!(
            "uTP connect failed: {utp_error}; TCP connect failed: {tcp_error}"
        ))
    };
    if let Some(error) = early_error {
        return tcp.await.map_err(|tcp_error| combine(error, tcp_error));
    }
    tokio::pin!(tcp);
    tokio::select! {
        result = &mut utp => match result {
            Ok(stream) => Ok(stream),
            Err(error) => tcp.await.map_err(|tcp_error| combine(error, tcp_error)),
        },
        result = &mut tcp => match result {
            Ok(stream) => Ok(stream),
            Err(error) => utp.await.map_err(|utp_error| combine(utp_error, error)),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test(start_paused = true)]
    async fn delayed_utp_survives_tcp_fallback_and_first_success_wins() {
        let start = tokio::time::Instant::now();
        let result = connect_with_staggered_fallback(
            async {
                tokio::time::sleep(Duration::from_millis(800)).await;
                Ok::<_, std::io::Error>("utp")
            },
            async { Err(std::io::Error::other("tcp refused")) },
            UTP_FALLBACK_PROBE_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(result, "utp");
        assert_eq!(start.elapsed(), Duration::from_millis(800));

        let start = tokio::time::Instant::now();
        let result = connect_with_staggered_fallback(
            async {
                tokio::time::sleep(Duration::from_secs(3)).await;
                Ok::<_, std::io::Error>("utp")
            },
            async { Ok("tcp") },
            UTP_FALLBACK_PROBE_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(result, "tcp");
        assert_eq!(start.elapsed(), UTP_FALLBACK_PROBE_TIMEOUT);

        let result = connect_with_staggered_fallback(
            async { Ok::<_, std::io::Error>("utp") },
            async { panic!("TCP must not start when uTP succeeds immediately") },
            UTP_FALLBACK_PROBE_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(result, "utp");
    }

    #[tokio::test]
    async fn connector_reports_transport_event_without_blocking() {
        let address = "127.0.0.1:6881".parse().unwrap();
        let (diagnostics, mut events) = tokio::sync::mpsc::channel(4);
        let connector = OutboundPeerConnector::tcp_only().with_diagnostics(diagnostics);

        connector.report(
            address,
            OutboundPeerConnectionStatus::Connecting,
            "opening peer transport",
        );
        connector.report(
            address,
            OutboundPeerConnectionStatus::Failed,
            "connection refused",
        );

        let connecting = events.recv().await.unwrap();
        assert_eq!(connecting.endpoint, address.to_string());
        assert_eq!(connecting.status, OutboundPeerConnectionStatus::Connecting);
        let failed = events.recv().await.unwrap();
        assert_eq!(failed.endpoint, address.to_string());
        assert_eq!(failed.status, OutboundPeerConnectionStatus::Failed);
        assert_eq!(failed.message, "connection refused");
    }

    #[tokio::test]
    async fn mse_connector_wraps_real_tcp_stream_bidirectionally() {
        let info_hash = [0x41; 20];
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (_, mut stream) = crate::encryption::accept_mse(stream, &[info_hash])
                .await
                .unwrap();
            let mut request = [0; 5];
            stream.read_exact(&mut request).await.unwrap();
            assert_eq!(&request, b"hello");
            stream.write_all(b"world").await.unwrap();
        });

        let connector = OutboundPeerConnector::tcp_only().with_mse(true);
        let mut stream = connector
            .connect_for_torrent(address, Duration::from_secs(2), info_hash)
            .await
            .unwrap();
        assert_eq!(stream.kind(), PeerTransportKind::MseTcp);
        assert!(matches!(stream, PeerTransport::MseTcp(_)));
        stream.write_all(b"hello").await.unwrap();
        let mut response = [0; 5];
        stream.read_exact(&mut response).await.unwrap();
        assert_eq!(&response, b"world");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_connection_reports_terminal_diagnostic() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote = listener.local_addr().unwrap();
        let (sender, mut events) = tokio::sync::mpsc::channel(8);
        let connector = OutboundPeerConnector::tcp_only()
            .with_mse(true)
            .with_diagnostics(sender);
        let result = tokio::time::timeout(
            Duration::from_millis(30),
            connector.connect_for_torrent(remote, Duration::from_secs(10), [1; 20]),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(
            events.recv().await.unwrap().status,
            OutboundPeerConnectionStatus::Connecting
        );
        let terminal = events.recv().await.unwrap();
        assert_eq!(terminal.status, OutboundPeerConnectionStatus::Failed);
        assert!(terminal.message.contains("deadline"));
    }

    #[tokio::test]
    async fn mse_connector_reconnects_plaintext_after_encrypted_rejection() {
        let info_hash = [0x42; 20];
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut rejected, _) = listener.accept().await.unwrap();
            let mut first = [0; 1];
            rejected.read_exact(&mut first).await.unwrap();
            drop(rejected);
            let (mut plaintext, _) = listener.accept().await.unwrap();
            let mut request = [0; 5];
            plaintext.read_exact(&mut request).await.unwrap();
            assert_eq!(&request, b"plain");
        });

        let connector = OutboundPeerConnector::tcp_only().with_mse(true);
        let mut stream = connector
            .connect_for_torrent(address, Duration::from_secs(2), info_hash)
            .await
            .unwrap();
        assert_eq!(stream.kind(), PeerTransportKind::Tcp);
        assert!(matches!(stream, PeerTransport::Tcp(_)));
        stream.write_all(b"plain").await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn connector_resolves_hostname_within_connection_budget() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (_stream, remote) = listener.accept().await.unwrap();
            assert!(remote.ip().is_loopback());
        });

        let (remote, stream) = OutboundPeerConnector::tcp_only()
            .connect_host_for_torrent("localhost", port, Duration::from_secs(1), [0x43; 20])
            .await
            .unwrap();

        assert!(remote.ip().is_loopback());
        assert_eq!(stream.kind(), PeerTransportKind::Tcp);
        server.await.unwrap();
    }
}

#[cfg(test)]
#[path = "transport/budget_tests.rs"]
mod budget_tests;
