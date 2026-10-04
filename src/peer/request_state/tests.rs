use super::*;

fn request(piece_index: u32, begin: u32) -> PeerMessage {
    PeerMessage::Request {
        piece_index,
        begin,
        length: 4,
    }
}

#[test]
fn dequeue_and_cancel_do_not_commit_unsuccessful_writes() {
    let mut state = DownloadRequestState::new(Duration::from_secs(60));
    state.replace_queued(vec![request(0, 0), request(1, 0), request(0, 4)]);
    assert_eq!(
        state.take_next(true, &HashSet::from([1])),
        Some(request(1, 0))
    );
    assert_eq!(state.sent_count(), 0);
    assert_eq!(state.outstanding_count(), 0);
    let now = Instant::now();
    state.request_written((1, 0, 4), true, now).unwrap();
    assert_eq!(state.cancel_piece(0), Vec::<RequestKey>::new());
    assert!(state.queued.is_empty());
    assert_eq!(state.cancel_piece(1), vec![(1, 0, 4)]);
    // A failed Cancel write must leave the outstanding request intact.
    assert_eq!(state.sent_count(), 1);
    assert_eq!(state.outstanding_count(), 1);
    state.cancel_written((1, 0, 4)).unwrap();
    assert_eq!(state.sent_count(), 0);
    assert_eq!(state.outstanding_count(), 0);
    assert_eq!(state.fast_outstanding_count(), 1);
}

#[test]
fn cancelled_fast_reply_is_accepted_once_without_payload_credit() {
    let mut state = DownloadRequestState::new(Duration::from_secs(60));
    state
        .request_written((0, 0, 4), true, Instant::now())
        .unwrap();
    state.cancel_written((0, 0, 4)).unwrap();
    let reply = PeerMessage::Piece {
        piece_index: 0,
        begin: 0,
        block: vec![1; 4],
    };
    assert!(!state.accept_response(&reply, true).unwrap());
    assert_eq!(state.outstanding_count(), 0);
    assert_eq!(state.fast_outstanding_count(), 0);
    assert_eq!(
        state.accept_response(&reply, true).unwrap_err().to_string(),
        "fast peer responded to a request that was not outstanding"
    );
}

#[test]
fn snub_failure_keeps_original_partial_commit_order() {
    let mut state = DownloadRequestState::new(Duration::from_secs(60));
    let now = Instant::now();
    state.request_written((0, 0, 4), true, now).unwrap();
    assert_eq!(
        state
            .request_written((0, 4, 4), true, now - Duration::from_secs(1))
            .unwrap_err()
            .to_string(),
        "peer snub clock moved backwards"
    );
    assert_eq!(state.sent_count(), 2);
    assert_eq!(state.outstanding_count(), 1);
    assert_eq!(state.fast_outstanding_count(), 1);
    assert!(!state.fast_outstanding.contains(&(0, 4, 4)));
}

#[tokio::test(start_paused = true)]
async fn reject_retry_and_resend_preserve_distinct_deadlines() {
    let mut state = DownloadRequestState::new(Duration::from_secs(60));
    let now = Instant::now();
    state.request_written((0, 0, 4), true, now).unwrap();
    let reject = PeerMessage::RejectRequest {
        piece_index: 0,
        begin: 0,
        length: 4,
    };
    assert!(state.accept_response(&reject, true).unwrap());
    state.requeue_rejected((0, 0, 4), now);
    assert!(!state.retry_ready());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(state.retry_ready());
    assert_eq!(state.take_next(false, &HashSet::new()), Some(request(0, 0)));
    state
        .request_written((0, 0, 4), false, Instant::now())
        .unwrap();
    tokio::time::advance(Duration::from_secs(59)).await;
    let resent = Instant::now();
    state.resend_written((0, 0, 4), resent);
    state.restart_resend_wait().unwrap();
    assert_eq!(state.outstanding_count(), 1);
    assert!(!state.has_expired_request(resent + Duration::from_secs(59)));
    assert!(state.has_expired_request(resent + Duration::from_secs(60)));
}
