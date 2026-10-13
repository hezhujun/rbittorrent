use super::*;
use crate::metainfo::{MetainfoContent, MetainfoFile, MetainfoFileInfo};
use crate::transfer_limits::{MAX_BURST_BYTES, TransferLimiter};
use futures_util::FutureExt;
use sha1::{Digest, Sha1};
use tokio::io::AsyncWriteExt;

fn plan(bytes: &[u8]) -> PieceDownloadPlan {
    PieceDownloadPlan::from_metainfo(
        &MetainfoContent {
            name: "limited.bin".into(),
            piece_length: bytes.len() as i64,
            pieces: vec![Sha1::digest(bytes).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(bytes.len() as u64)),
        },
        0,
    )
    .unwrap()
}
fn session(
    limits: &TransferLimiter,
    stream: tokio::io::DuplexStream,
) -> PeerSession<tokio::io::DuplexStream> {
    let mut session = PeerSession::new(
        stream,
        PeerState {
            peer_choking: false,
            am_choking: false,
            ..Default::default()
        },
        65536,
        Duration::from_secs(1),
    );
    session.transfer_limits = limits.clone();
    session.configure_piece_availability(1).unwrap();
    session
}

#[tokio::test(start_paused = true)]
async fn low_rate_wait_preserves_unsent_request_and_does_not_spend_network_deadlines() {
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    limits
        .download()
        .acquire(MAX_BURST_BYTES)
        .await
        .unwrap()
        .commit();
    let (stream, mut peer) = tokio::io::duplex(65536);
    let mut session = session(&limits, stream);
    session
        .start_piece_download(plan(&vec![7; 16384]))
        .await
        .unwrap();
    assert_eq!(session.requests.sent_count(), 0);
    assert!(session.requests.peek_next(false, &HashSet::new()).is_some());
    for _ in 0..3 {
        let mut reading = Box::pin(session.receive_with_downloads());
        assert!(reading.as_mut().now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(181)).await;
        assert!(
            reading.as_mut().now_or_never().is_none(),
            "empty-frame local wait must survive idle timeout"
        );
        drop(reading);
        assert!(!session.download_stalled_at(16384, tokio::time::Instant::now()));
        assert_eq!(
            limits.download().waiting_count(),
            1,
            "cancelled select retained FIFO owner"
        );
        assert_eq!(
            PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
            PeerMessage::KeepAlive
        );
    }
    limits.set_limits(0, 0).unwrap();
    let mut reading = Box::pin(session.receive_with_downloads());
    assert!(reading.as_mut().now_or_never().is_none());
    drop(reading);
    assert_eq!(
        PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
        PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 16384
        }
    );
    assert_eq!(session.requests.sent_count(), 1);
    assert!(!session.download_stalled_at(16384, tokio::time::Instant::now()));
    assert!(
        session.download_stalled_at(16384, tokio::time::Instant::now() + Duration::from_secs(60)),
        "real sent requests retain their timeout"
    );
}

#[tokio::test(start_paused = true)]
async fn local_throttle_never_extends_a_partial_frame_deadline() {
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    limits
        .download()
        .acquire(MAX_BURST_BYTES)
        .await
        .unwrap()
        .commit();
    let (stream, mut peer) = tokio::io::duplex(128);
    let mut session = session(&limits, stream);
    session
        .start_piece_download(plan(&vec![3; 16384]))
        .await
        .unwrap();
    peer.write_all(&[0, 0]).await.unwrap();
    let error = session.receive_next().await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::TimedOut
    );
    assert_eq!(session.requests.sent_count(), 0);
}

#[tokio::test]
async fn queued_upload_remains_cancellable_and_chokable_while_waiting_for_credit() {
    for fast in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        tokio::fs::write(directory.path().join("upload.bin"), b"hello")
            .await
            .unwrap();
        let mut file = super::tests::upload_file_item(directory.path(), true);
        let limits = TransferLimiter::default();
        limits.set_limits(1, 0).unwrap();
        limits
            .upload()
            .acquire(MAX_BURST_BYTES)
            .await
            .unwrap()
            .commit();
        let (stream, mut peer) = tokio::io::duplex(4096);
        let mut session = session(&limits, stream);
        if fast {
            session.enable_fast_extension();
            session.received_initial_availability = true;
        }
        let request = PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 5,
        };
        request.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        assert!(!session.send_next_upload(&mut file).await.unwrap());
        assert!(session.upload_credit.is_some());
        PeerMessage::Cancel {
            piece_index: 0,
            begin: 0,
            length: 5,
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(1), session.receive_next())
            .await
            .unwrap()
            .unwrap();
        assert!(session.upload_credit.is_none());
        assert_eq!(session.pending_upload_count(), 0);
        if fast {
            assert_eq!(
                PeerMessage::read_from(&mut peer, 4096).await.unwrap(),
                reject_for_request(&request).unwrap()
            );
        }
        request.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        assert!(!session.send_next_upload(&mut file).await.unwrap());
        session.send(&PeerMessage::Choke).await.unwrap();
        assert!(session.upload_credit.is_none());
        assert_eq!(session.pending_upload_count(), 0);
        assert_eq!(file.uploaded, 0);
    }
}

#[tokio::test]
async fn shared_shutdown_drains_queued_credit_without_holding_torrent_mutex() {
    let directory = tempfile::tempdir().unwrap();
    let mut file = super::tests::upload_file_item(directory.path(), false);
    file.left = file.total_size;
    let shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    limits
        .download()
        .acquire(MAX_BURST_BYTES)
        .await
        .unwrap()
        .commit();
    let (stream, _peer) = tokio::io::duplex(4096);
    let mut session = session(&limits, stream);
    session.start_piece_download(plan(b"hello")).await.unwrap();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let peer = async {
        tokio::time::timeout(Duration::from_secs(1), async {
            while limits.download().waiting_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let state = tokio::time::timeout(Duration::from_secs(1), shared.lock())
            .await
            .unwrap();
        drop(state);
        stop.send_replace(true);
    };
    let (result, ()) = tokio::join!(session.run_with_shared_state(&shared, None, shutdown), peer);
    assert!(result.is_ok());
    assert_eq!(limits.download().waiting_count(), 0);
    assert!(session.download_credit.is_none());
}

#[tokio::test]
async fn late_non_fast_response_cancels_throttled_resend_without_duplicate_request() {
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    let (stream, mut peer) = tokio::io::duplex(4096);
    let mut session = session(&limits, stream);
    session.start_piece_download(plan(b"hello")).await.unwrap();
    PeerMessage::read_from(&mut peer, 4096).await.unwrap();
    limits
        .download()
        .acquire(MAX_BURST_BYTES - 5)
        .await
        .unwrap()
        .commit();
    PeerMessage::Choke.write_to(&mut peer).await.unwrap();
    session.receive_next().await.unwrap();
    PeerMessage::Unchoke.write_to(&mut peer).await.unwrap();
    session.receive_next().await.unwrap();
    session.resume_active_download().await.unwrap();
    assert!(session.download_credit.is_some());
    assert!(!session.requests.has_network_requests());
    PeerMessage::Piece {
        piece_index: 0,
        begin: 0,
        block: b"hello".to_vec(),
    }
    .write_to(&mut peer)
    .await
    .unwrap();
    session.receive_next().await.unwrap();
    assert_eq!(session.take_completed_piece(), Some(b"hello".to_vec()));
    assert!(session.download_credit.is_none());
    assert_eq!(session.requests.sent_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn partial_upload_write_keeps_queue_but_does_not_refund_committed_credit() {
    let directory = tempfile::tempdir().unwrap();
    tokio::fs::write(directory.path().join("upload.bin"), b"hello")
        .await
        .unwrap();
    let mut file = super::tests::upload_file_item(directory.path(), true);
    let limits = TransferLimiter::default();
    limits.set_limits(1, 0).unwrap();
    limits
        .upload()
        .acquire(MAX_BURST_BYTES - 5)
        .await
        .unwrap()
        .commit();
    let (stream, _peer) = tokio::io::duplex(1);
    let mut session = session(&limits, stream);
    session
        .pending_uploads
        .requests
        .push_back(PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 5,
        });
    let error = session.send_next_upload(&mut file).await.unwrap_err();
    assert!(error.to_string().contains("timed out"));
    assert_eq!(file.uploaded, 0);
    assert_eq!(session.pending_upload_count(), 1);
    assert!(limits.upload().try_acquire(5).unwrap().is_none());
}

#[tokio::test]
async fn v2_upload_can_process_control_then_resume_after_dynamic_unlimited() {
    let directory = tempfile::tempdir().unwrap();
    let mut file = super::tests::v2_upload_fixture(directory.path()).await;
    let limits = TransferLimiter::default();
    limits.set_limits(1, 0).unwrap();
    limits
        .upload()
        .acquire(MAX_BURST_BYTES)
        .await
        .unwrap()
        .commit();
    let (stream, mut peer) = tokio::io::duplex(4096);
    let mut session = session(&limits, stream);
    session.configure_piece_availability(2).unwrap();
    session
        .pending_uploads
        .requests
        .push_back(PeerMessage::Request {
            piece_index: 1,
            begin: 1,
            length: 3,
        });
    assert!(!session.send_next_v2_upload(&mut file).await.unwrap());
    PeerMessage::Interested.write_to(&mut peer).await.unwrap();
    assert_eq!(
        session.receive_next().await.unwrap(),
        PeerMessage::Interested
    );
    let mut waiting = Box::pin(transfer::ready(transfer::waiter(&session.upload_credit)));
    assert!(waiting.as_mut().now_or_never().is_none());
    limits.set_limits(0, 0).unwrap();
    let permit = tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap();
    session.grant_upload_credit(permit);
    assert!(session.send_next_v2_upload(&mut file).await.unwrap());
    assert_eq!(
        PeerMessage::read_from(&mut peer, 4096).await.unwrap(),
        PeerMessage::Piece {
            piece_index: 1,
            begin: 1,
            block: b"eco".to_vec()
        }
    );
    assert_eq!(file.uploaded, 3);
    assert_eq!(limits.upload().waiting_count(), 0);
}

#[tokio::test]
async fn quota_wakeup_cannot_interrupt_a_partial_control_frame() {
    use tokio::io::AsyncReadExt;
    for fast_reject in [false, true] {
        let limits = TransferLimiter::default();
        limits.set_limits(0, 1).unwrap();
        limits
            .download()
            .acquire(MAX_BURST_BYTES)
            .await
            .unwrap()
            .commit();
        let (stream, mut peer) = tokio::io::duplex(1);
        let mut session = session(&limits, stream);
        session
            .start_piece_download(plan(&vec![3; 16384]))
            .await
            .unwrap();
        let cancel = PeerMessage::Cancel {
            piece_index: 0,
            begin: 0,
            length: 5,
        };
        if fast_reject {
            session.enable_fast_extension();
            session.received_initial_availability = true;
            session
                .pending_uploads
                .requests
                .push_back(PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: 5,
                });
        }
        let expected = if fast_reject {
            reject_for_request(&cancel).unwrap()
        } else {
            PeerMessage::KeepAlive
        };
        let remote = async {
            if fast_reject {
                cancel.write_to(&mut peer).await.unwrap();
            }
            let mut frame = vec![0; expected.encode().len()];
            peer.read_exact(&mut frame[..1]).await.unwrap();
            // Capacity one guarantees a partial control write here. Wake the
            // quota branch while the rest of this frame is still backpressured.
            limits.set_limits(0, 0).unwrap();
            tokio::task::yield_now().await;
            peer.read_exact(&mut frame[1..]).await.unwrap();
            assert_eq!(frame, expected.encode());
            if !fast_reject {
                assert!(matches!(
                    PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
                    PeerMessage::Request { length: 16384, .. }
                ));
                PeerMessage::Interested.write_to(&mut peer).await.unwrap();
            }
        };
        let (received, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(session.receive_with_downloads(), remote)
        })
        .await
        .unwrap();
        assert_eq!(
            received.unwrap(),
            if fast_reject {
                cancel
            } else {
                PeerMessage::Interested
            }
        );
    }
}

#[tokio::test]
async fn legacy_download_rejects_a_block_before_its_request_has_credit() {
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    limits
        .download()
        .acquire(MAX_BURST_BYTES)
        .await
        .unwrap()
        .commit();
    let (mut stream, mut peer) = tokio::io::duplex(4096);
    PeerMessage::Piece {
        piece_index: 0,
        begin: 0,
        block: b"hello".to_vec(),
    }
    .write_to(&mut peer)
    .await
    .unwrap();
    let mut download = plan(b"hello");
    let error = transfer::legacy_download(
        &mut stream,
        &mut download,
        65536,
        Duration::from_secs(1),
        limits.download().clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.to_string(), "peer sent an unrequested piece block");
    assert_eq!(download.received_bytes(), 0);
    assert_eq!(limits.download().waiting_count(), 0);
}
