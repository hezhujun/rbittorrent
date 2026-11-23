use super::*;
use std::sync::Arc;

// A small receive window and a large bitfield keep the handshake reply blocked
// after its 68-byte header. The peer stays alive without reading the bitfield.
async fn routed_test_peer(constrained: bool) -> (RoutedInboundPeer, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    if constrained {
        socket.set_recv_buffer_size(1024).unwrap();
    }
    let peer = socket
        .connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, remote_address) = listener.accept().await.unwrap();
    if constrained {
        socket2::SockRef::from(&stream)
            .set_send_buffer_size(1024)
            .unwrap();
    }
    (
        RoutedInboundPeer {
            stream: stream.into(),
            remote_address,
            handshake: Handshake {
                reserved: [0; 8],
                info_hash: [1; 20],
                peer_id: [2; 20],
            },
        },
        peer,
    )
}

#[tokio::test]
async fn routed_inbound_stop_interrupts_blocked_handshake_reply() {
    let (routed_peer, mut peer) = routed_test_peer(true).await;
    let (sender, mut routed) = tokio::sync::mpsc::channel(1);
    sender.send(routed_peer).await.unwrap();
    let (accepted, mut sessions) = tokio::sync::mpsc::channel(1);
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let inventory = vec![true; 8 * 1024 * 1024];
    let accept = accept_routed_peer_sessions_until_shutdown(
        &mut routed,
        [1; 20],
        [3; 20],
        None,
        6881,
        None,
        false,
        false,
        inventory.as_slice(),
        1024,
        Duration::from_secs(60),
        accepted,
        slots.clone(),
        None,
        shutdown,
    );
    tokio::pin!(accept);
    tokio::select! {
        result = &mut accept => panic!("accept returned before the peer header: {result:?}"),
        header = Handshake::read_from(&mut peer) => { header.unwrap(); }
    }
    assert_eq!(slots.available_permits(), 0);
    // A non-cancelling notification must keep the same handshake alive.
    stop.send_replace(false);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut accept)
            .await
            .is_err()
    );
    stop.send_replace(true);
    let count = tokio::time::timeout(Duration::from_secs(1), &mut accept)
        .await
        .expect("Stop must interrupt an unscheduled handshake write")
        .unwrap();
    assert_eq!(count, 0);
    assert_eq!(slots.available_permits(), 1);
    assert!(sessions.recv().await.is_none());
}

#[tokio::test]
async fn routed_inbound_handshake_deadline_releases_slot_for_next_peer() {
    let (blocked, mut blocked_peer) = routed_test_peer(true).await;
    let (next, mut next_peer) = routed_test_peer(false).await;
    let next_address = next.remote_address;
    let (sender, mut routed) = tokio::sync::mpsc::channel(2);
    sender.send(blocked).await.unwrap();
    sender.send(next).await.unwrap();
    let (accepted, mut sessions) = tokio::sync::mpsc::channel(1);
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let inventory = vec![true; 8 * 1024 * 1024];
    let accept = accept_routed_peer_sessions_until_shutdown(
        &mut routed,
        [1; 20],
        [3; 20],
        None,
        6881,
        None,
        false,
        false,
        inventory.as_slice(),
        2 * 1024 * 1024,
        Duration::from_millis(200),
        accepted,
        slots.clone(),
        None,
        shutdown,
    );
    let drive = async {
        Handshake::read_from(&mut blocked_peer).await.unwrap();
        // The first peer remains open and does not read its bitfield. The next
        // handshake can only start after the first one's deadline releases it.
        Handshake::read_from(&mut next_peer).await.unwrap();
        assert!(matches!(
            PeerMessage::read_from(&mut next_peer, 2 * 1024 * 1024)
                .await
                .unwrap(),
            PeerMessage::Bitfield { .. }
        ));
        let (address, _, session) = sessions.recv().await.unwrap();
        assert_eq!(address, next_address);
        drop(session);
        stop.send_replace(true);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(accept, drive)
    })
    .await
    .expect("a blocked handshake must not prevent later inbound peers");
    assert_eq!(result.unwrap(), 1);
    assert_eq!(slots.available_permits(), 1);
}
