use bytes::BytesMut;
use std::{
    collections::VecDeque,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::mpsc,
};
use tokio_util::sync::PollSender;
use webrtc::data_channel::{DataChannel, DataChannelEvent};

pub struct WebTorrentStream {
    incoming: mpsc::Receiver<io::Result<BytesMut>>,
    outgoing: PollSender<BytesMut>,
    buffered: VecDeque<u8>,
    _connection: crate::tracker::webtorrent::WebRtcConnection,
    reader: tokio::task::JoinHandle<()>,
    writer: tokio::task::JoinHandle<()>,
}
impl std::fmt::Debug for WebTorrentStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebTorrentStream").finish_non_exhaustive()
    }
}
impl WebTorrentStream {
    pub(crate) fn new(
        channel: Arc<dyn DataChannel>,
        connection: crate::tracker::webtorrent::WebRtcConnection,
    ) -> Self {
        let (it, incoming) = mpsc::channel(64);
        let (ot, mut or) = mpsc::channel(64);
        let reader = channel.clone();
        let reader = tokio::spawn(async move {
            while let Some(event) = reader.poll().await {
                match event {
                    DataChannelEvent::OnMessage(m) => {
                        if it.send(Ok(m.data)).await.is_err() {
                            break;
                        }
                    }
                    DataChannelEvent::OnClose | DataChannelEvent::OnError => break,
                    _ => {}
                }
            }
        });
        let writer = tokio::spawn(async move {
            while let Some(data) = or.recv().await {
                if channel.send(data).await.is_err() {
                    break;
                }
            }
        });
        Self {
            incoming,
            outgoing: PollSender::new(ot),
            buffered: VecDeque::new(),
            _connection: connection,
            reader,
            writer,
        }
    }
}
impl Drop for WebTorrentStream {
    fn drop(&mut self) {
        self.reader.abort();
        self.writer.abort();
    }
}
impl AsyncRead for WebTorrentStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.buffered.is_empty() {
            match self.incoming.poll_recv(cx) {
                Poll::Ready(Some(Ok(v))) => self.buffered.extend(v),
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(e)),
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Pending => return Poll::Pending,
            }
        }
        let n = out.remaining().min(self.buffered.len());
        let b = self.buffered.make_contiguous();
        out.put_slice(&b[..n]);
        self.buffered.drain(..n);
        Poll::Ready(Ok(()))
    }
}
impl AsyncWrite for WebTorrentStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = buf.len().min(16 * 1024);
        match self.outgoing.poll_reserve(cx) {
            Poll::Ready(Ok(())) => self
                .outgoing
                .send_item(BytesMut::from(&buf[..n]))
                .map(|()| n)
                .map_or_else(
                    |_| Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
                    |n| Poll::Ready(Ok(n)),
                ),
            Poll::Ready(Err(_)) => Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
            Poll::Pending => Poll::Pending,
        }
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
