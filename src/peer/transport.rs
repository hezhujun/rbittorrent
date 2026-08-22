use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpStream, ToSocketAddrs, UdpSocket};

use crate::peer::session::{InboundPeerRouter, route_inbound_peer_by_handshake};
use crate::utp::{
    UtpError, UtpListenerHandle, UtpStream, accept_incoming_syn_via_listener,
    connect_stream_via_listener, registered_session_into_stream, spawn_utp_listener,
};

const UTP_FALLBACK_PROBE_TIMEOUT: Duration = Duration::from_millis(500);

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

    pub(crate) async fn bind_with_inbound_router(
        address: impl ToSocketAddrs,
        router: InboundPeerRouter,
        handshake_timeout: Duration,
        receive_window: u32,
    ) -> std::io::Result<Self> {
        let socket = Arc::new(UdpSocket::bind(address).await?);
        let (listener, mut incoming, listener_task) = spawn_utp_listener(Arc::clone(&socket));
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
}

impl OutboundPeerConnector {
    pub fn tcp_only() -> Self {
        Self {
            policy: OutboundTransportPolicy::TcpOnly,
            utp: None,
            utp_receive_window: 0,
        }
    }

    pub fn utp_only(utp: SharedUtpService, receive_window: u32) -> Self {
        Self {
            policy: OutboundTransportPolicy::UtpOnly,
            utp: Some(utp),
            utp_receive_window: receive_window,
        }
    }

    pub fn utp_then_tcp(utp: SharedUtpService, receive_window: u32) -> Self {
        Self {
            policy: OutboundTransportPolicy::UtpThenTcp,
            utp: Some(utp),
            utp_receive_window: receive_window,
        }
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
            OutboundTransportPolicy::UtpThenTcp => match self
                .connect_utp(remote, timeout.min(UTP_FALLBACK_PROBE_TIMEOUT))
                .await
            {
                Ok(stream) => Ok(stream),
                Err(utp_error) => match connect_tcp(remote, timeout).await {
                    Ok(stream) => Ok(stream),
                    Err(tcp_error) => Err(std::io::Error::other(format!(
                        "uTP connect failed: {utp_error}; TCP connect failed: {tcp_error}"
                    ))),
                },
            },
        }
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

async fn connect_tcp(remote: SocketAddr, timeout: Duration) -> std::io::Result<PeerTransport> {
    let stream = tokio::time::timeout(timeout, TcpStream::connect(remote))
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "peer connection timed out")
        })??;
    Ok(PeerTransport::Tcp(stream))
}

/// A connected byte stream that can carry the BitTorrent peer wire protocol.
#[derive(Debug)]
pub enum PeerTransport {
    Tcp(TcpStream),
    Utp(UtpStream),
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
            Self::Utp(stream) => Pin::new(stream).poll_read(context, buffer),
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
            Self::Utp(stream) => Pin::new(stream).poll_write(context, buffer),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(context),
            Self::Utp(stream) => Pin::new(stream).poll_flush(context),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(context),
            Self::Utp(stream) => Pin::new(stream).poll_shutdown(context),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write_vectored(context, buffers),
            Self::Utp(stream) => Pin::new(stream).poll_write_vectored(context, buffers),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(stream) => stream.is_write_vectored(),
            Self::Utp(stream) => stream.is_write_vectored(),
        }
    }
}
