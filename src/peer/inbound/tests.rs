use std::net::Ipv4Addr;

use tokio::io::AsyncWriteExt;

use super::*;

const INFO_HASH: [u8; 20] = [0x11; 20];
const LOCAL_PEER_ID: [u8; 20] = *b"-RB0001-LOCAL--PEER1";
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn protocol_detection_accepts_a_complete_plaintext_handshake() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream
                .write_all(
                    &Handshake {
                        reserved: [0; 8],
                        info_hash: INFO_HASH,
                        peer_id: LOCAL_PEER_ID,
                    }
                    .encode(),
                )
                .await
                .unwrap();
        });
        let (stream, _) = listener.accept().await.unwrap();

        assert!(detect_plaintext_handshake(&stream).await.unwrap());
        client.await.unwrap();
    })
    .await
    .expect("protocol detection must finish before the test deadline");
}

#[tokio::test]
async fn protocol_detection_does_not_trust_only_the_first_length_byte() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            let mut encrypted_prefix = [0x44; HANDSHAKE_LENGTH];
            encrypted_prefix[0] = crate::peer::handshake::PROTOCOL_NAME.len() as u8;
            stream.write_all(&encrypted_prefix).await.unwrap();
        });
        let (stream, _) = listener.accept().await.unwrap();

        assert!(!detect_plaintext_handshake(&stream).await.unwrap());
        client.await.unwrap();
    })
    .await
    .expect("protocol detection must finish before the test deadline");
}

async fn routed_tcp_peer(peer_id: [u8; 20]) -> (TcpStream, RoutedInboundPeer) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let (client, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
    let client = client.unwrap();
    let (stream, remote_address) = accepted.unwrap();
    (
        client,
        RoutedInboundPeer {
            stream: stream.into(),
            remote_address,
            handshake: Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id,
            },
        },
    )
}

#[tokio::test]
async fn inbound_peer_router_releases_route_lock_while_waiting_for_capacity() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let router = InboundPeerRouter::new();
        let mut original = router.register(INFO_HASH, 1).await.unwrap();
        let (_first_client, first) = routed_tcp_peer([1; 20]).await;
        router.route(first).await.unwrap();

        let (_waiting_client, waiting) = routed_tcp_peer([2; 20]).await;
        let mut waiting_route = Box::pin(router.route(waiting));
        // Poll with the queue full before touching the registry: this send has
        // acquired its destination and is waiting for channel capacity.
        assert!(futures_util::poll!(waiting_route.as_mut()).is_pending());

        let mut replacement = tokio::time::timeout(Duration::from_secs(1), async {
            assert!(router.unregister(&INFO_HASH).await);
            router.register(INFO_HASH, 1).await.unwrap()
        })
        .await
        .expect("a full destination queue must not retain the route-table lock");
        assert!(matches!(
            replacement.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));

        assert_eq!(original.recv().await.unwrap().handshake.peer_id, [1; 20]);
        waiting_route.await.unwrap();
        // Unregister affects new lookups; an already waiting send still belongs
        // to the old receiver, even if the same hash has been registered again.
        assert_eq!(original.recv().await.unwrap().handshake.peer_id, [2; 20]);
        assert!(matches!(
            replacement.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));

        let (_new_client, new_peer) = routed_tcp_peer([3; 20]).await;
        router.route(new_peer).await.unwrap();
        assert_eq!(replacement.recv().await.unwrap().handshake.peer_id, [3; 20]);
    })
    .await
    .expect("routing, registry updates and both queue generations must finish");
}

#[tokio::test]
async fn shared_peer_listener_clones_keep_accepting_until_last_owner_drops() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let listener =
            SharedPeerListener::bind(Ipv4Addr::LOCALHOST.into(), &[0], Duration::from_secs(1))
                .await
                .unwrap();
        let address = listener.local_addr().unwrap();
        let remaining = listener.clone();
        let mut incoming = remaining.register(INFO_HASH, 1).await.unwrap();
        drop(listener);

        // A complete real handshake after dropping one owner proves that the
        // surviving clone still owns a working accept loop, not just a socket.
        let mut client = TcpStream::connect(address).await.unwrap();
        let client_address = client.local_addr().unwrap();
        let handshake = Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: LOCAL_PEER_ID,
        };
        handshake.write_to(&mut client).await.unwrap();
        let routed = incoming.recv().await.unwrap();
        assert_eq!(routed.handshake, handshake);
        assert_eq!(routed.remote_address, client_address);
        drop(client);
        drop(routed);
        drop(incoming);
        drop(remaining);

        // Drop signals an asynchronous accept loop; await observable release
        // instead of assuming it is synchronous or sleeping a fixed duration.
        let rebound = loop {
            match TcpListener::bind(address).await {
                Ok(listener) => break listener,
                Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                    tokio::task::yield_now().await;
                }
                Err(error) => panic!("failed to rebind the released listener: {error}"),
            }
        };
        assert_eq!(rebound.local_addr().unwrap(), address);
    })
    .await
    .expect("the final listener owner must stop accepting and release its port");
}

#[tokio::test]
async fn owned_inbound_registration_preserves_replacement_and_does_not_delay_eof() {
    let router = InboundPeerRouter::new();
    let (mut old, stale) = router.register_owned(INFO_HASH, 1).await.unwrap();
    assert!(router.register_owned(INFO_HASH, 1).await.is_err());
    let in_flight = router.routes.read().await.get(&INFO_HASH).cloned().unwrap();
    assert!(router.unregister(&INFO_HASH).await);
    let (mut new, current) = router.register_owned(INFO_HASH, 1).await.unwrap();
    assert!(!router.unregister_owned(&stale).await);
    drop(in_flight);
    assert!(old.recv().await.is_none(), "weak token must not delay EOF");
    let (_client, peer) = routed_tcp_peer(LOCAL_PEER_ID).await;
    router.route(peer).await.unwrap();
    assert_eq!(new.recv().await.unwrap().handshake.peer_id, LOCAL_PEER_ID);
    assert!(router.unregister_owned(&current).await);
    assert!(new.recv().await.is_none());
}
