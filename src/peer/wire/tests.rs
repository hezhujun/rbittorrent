use super::*;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use tokio::io::{AsyncWriteExt, ReadBuf};

#[tokio::test(start_paused = true)]
async fn cancelled_partial_read_keeps_bytes_and_original_deadline() {
    let (stream, mut peer) = tokio::io::duplex(64);
    let mut wire = PeerWire::new(stream, 64, Duration::from_secs(1));
    peer.write_all(&[0, 0]).await.unwrap();
    let mut read = Box::pin(wire.read_frame());
    assert!(futures_util::poll!(read.as_mut()).is_pending());
    drop(read);
    let deadline = wire.receive_deadline.unwrap();
    assert_eq!(wire.buffered_bytes(), &[0, 0]);

    tokio::time::advance(Duration::from_millis(600)).await;
    let error = wire.read_frame().await.unwrap_err();
    assert_eq!(error.to_string(), "peer message timed out");
    assert_eq!(
        error.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::TimedOut
    );
    assert_eq!(tokio::time::Instant::now(), deadline);
    assert_eq!(wire.receive_deadline, Some(deadline));
    assert_eq!(wire.buffered_bytes(), &[0, 0]);
}

#[tokio::test]
async fn fragmented_frames_include_keepalive_and_preserve_order() {
    let (stream, mut peer) = tokio::io::duplex(8);
    let mut wire = PeerWire::new(stream, 64, Duration::from_secs(2));
    let messages = [
        PeerMessage::KeepAlive,
        PeerMessage::Have { piece_index: 7 },
        PeerMessage::Interested,
    ];
    let encoded: Vec<_> = messages.iter().flat_map(PeerMessage::encode).collect();
    let sender = async {
        for fragment in encoded.chunks(2) {
            peer.write_all(fragment).await.unwrap();
            tokio::task::yield_now().await;
        }
    };
    let receiver = async {
        for expected in messages {
            assert_eq!(wire.read_frame().await.unwrap(), expected);
            assert!(wire.receive_deadline.is_none());
        }
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(sender, receiver);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn excessive_length_is_rejected_without_waiting_for_body() {
    let (stream, mut peer) = tokio::io::duplex(8);
    let mut wire = PeerWire::new(stream, 64, Duration::from_secs(2));
    peer.write_all(&65_u32.to_be_bytes()).await.unwrap();
    let error = tokio::time::timeout(Duration::from_millis(100), wire.read_frame())
        .await
        .expect("declared length must be checked before waiting for body")
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "peer message exceeds configured maximum length"
    );
    assert_eq!(wire.buffered_bytes(), &65_u32.to_be_bytes());
}

#[tokio::test]
async fn eof_between_frames_differs_from_truncated_frame() {
    let (stream, peer) = tokio::io::duplex(64);
    let mut wire = PeerWire::new(stream, 64, Duration::from_secs(1));
    drop(peer);
    let error = wire.read_frame().await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<PeerMessageReadError>(),
        Some(&PeerMessageReadError::ConnectionClosed)
    );

    let (stream, mut peer) = tokio::io::duplex(64);
    let mut wire = PeerWire::new(stream, 64, Duration::from_secs(1));
    peer.write_all(&[0, 0, 0, 5, 4, 0]).await.unwrap();
    drop(peer);
    let error = wire.read_frame().await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
    assert_eq!(
        error.to_string(),
        "peer message frame ended before its declared length: buffered_bytes=6 declared_length=Some(5) message_id=Some(4)"
    );
}

#[tokio::test]
async fn bidirectional_write_retains_partial_frame_and_receive_deadline() {
    let (stream, mut peer) = tokio::io::duplex(64);
    let mut wire = PeerWire::new(stream, 65536, Duration::from_secs(2));
    let incoming = PeerMessage::Piece {
        piece_index: 3,
        begin: 0,
        block: vec![0x42; 16384],
    };
    let encoded = incoming.encode();
    peer.write_all(&encoded[..2]).await.unwrap();
    let mut read = Box::pin(wire.read_frame());
    assert!(futures_util::poll!(read.as_mut()).is_pending());
    drop(read);
    let original_deadline = wire.receive_deadline;
    let outgoing = PeerMessage::Piece {
        piece_index: 4,
        begin: 0,
        block: vec![0x41; 16384],
    };
    let receiver = async {
        wire.write_message(&outgoing).await.unwrap();
        assert_eq!(wire.receive_deadline, original_deadline);
        assert_eq!(wire.read_frame().await.unwrap(), incoming);
    };
    let sender = async {
        // Finish our write before reading, so one-direction-only I/O would stall.
        peer.write_all(&encoded[2..]).await.unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
            outgoing
        );
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(receiver, sender);
    })
    .await
    .unwrap();
}

struct FloodWhileWriteBlocked {
    read_bytes: Arc<AtomicUsize>,
}

impl AsyncRead for FloodWhileWriteBlocked {
    fn poll_read(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let count = buffer.remaining().min(1024);
        buffer.put_slice(&[0x55; 1024][..count]);
        self.read_bytes.fetch_add(count, Ordering::Relaxed);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for FloodWhileWriteBlocked {
    fn poll_write(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
        _buffer: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Poll::Pending
    }

    fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test(start_paused = true)]
async fn write_read_ahead_stops_at_four_mib_and_does_not_renew_read_deadline() {
    let read_bytes = Arc::new(AtomicUsize::new(0));
    let mut wire = PeerWire::new(
        FloodWhileWriteBlocked {
            read_bytes: Arc::clone(&read_bytes),
        },
        64,
        Duration::from_secs(1),
    );
    wire.restart_receive_timeout();
    let deadline = wire.receive_deadline;
    let error = wire
        .write_message(&PeerMessage::Interested)
        .await
        .unwrap_err();
    assert_eq!(read_bytes.load(Ordering::Relaxed), 4 * 1024 * 1024);
    assert_eq!(wire.buffered_bytes().len(), 4 * 1024 * 1024);
    assert_eq!(wire.receive_deadline, deadline);
    assert_eq!(
        error.to_string(),
        "peer wire write timed out: message_id=Some(2) frame_bytes=5 timeout_ms=1000"
    );
}
