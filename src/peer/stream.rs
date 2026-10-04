//! Connected peer byte streams, independent of routing and connection policy.
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

use crate::encryption::MseEncryptedStream;
use crate::utp::UtpStream;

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
