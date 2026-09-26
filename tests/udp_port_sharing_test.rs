//! Real-socket integration coverage for the manager's shared and separate UDP paths.
use std::{
    collections::BTreeMap,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use rbittorrent::{
    bencode::BencodeValue,
    dht::{krpc::KrpcMessage, runtime::spawn_dht_runtime_with_ipv6},
    peer::{
        handshake::Handshake,
        message::PeerMessage,
        session::SharedPeerListener,
        transport::{OutboundPeerConnector, PeerTransport, SharedUtpService},
    },
    task_manager::{TorrentTaskManager, TorrentTaskStatus, TorrentTaskStopError},
};
use sha2::{Digest, Sha256};
use tokio::{net::UdpSocket, time::timeout};

const DEADLINE: Duration = Duration::from_secs(15);

#[tokio::test]
async fn ipv4_dht_and_utp_share_one_udp_port() {
    timeout(DEADLINE, exercise_udp_ports(false, true, false))
        .await
        .unwrap();
}

#[tokio::test]
async fn ipv4_dht_and_utp_use_separate_udp_ports() {
    timeout(DEADLINE, exercise_udp_ports(false, false, false))
        .await
        .unwrap();
}

#[tokio::test]
async fn ipv6_dht_and_utp_share_one_udp_port() {
    timeout(DEADLINE, exercise_udp_ports(true, true, false))
        .await
        .unwrap();
}

#[tokio::test]
async fn ipv6_dht_and_utp_use_separate_udp_ports() {
    timeout(DEADLINE, exercise_udp_ports(true, false, false))
        .await
        .unwrap();
}

#[tokio::test]
async fn lazy_pool_default_peer_port_shares_dht_and_survives_collector_stop() {
    timeout(DEADLINE, exercise_udp_ports(false, true, true))
        .await
        .unwrap();
}

#[tokio::test]
async fn lazy_pool_ipv6_explicit_peer_port_shares_dht() {
    timeout(DEADLINE, exercise_udp_ports(true, true, true))
        .await
        .unwrap();
}

async fn ping(socket: &UdpSocket, address: SocketAddr, transaction: u8, node_id: [u8; 20]) {
    let query = KrpcMessage::PingQuery {
        transaction_id: vec![transaction],
        node_id: [8; 20],
    };
    socket
        .send_to(&query.encode().unwrap(), address)
        .await
        .unwrap();
    let mut buffer = [0; 2048];
    let (size, source) = timeout(Duration::from_secs(2), socket.recv_from(&mut buffer))
        .await
        .expect("DHT ping stalled while uTP was active")
        .unwrap();
    assert_eq!(
        source, address,
        "DHT must reply from its configured UDP endpoint"
    );
    let response = KrpcMessage::decode(&buffer[..size]).unwrap();
    assert_eq!(
        response,
        KrpcMessage::PingResponse {
            transaction_id: vec![transaction],
            node_id
        }
    );
}

async fn exercise_udp_ports(ipv6: bool, shared: bool, lazy: bool) {
    let ip: IpAddr = if ipv6 {
        Ipv6Addr::LOCALHOST.into()
    } else {
        Ipv4Addr::LOCALHOST.into()
    };
    let (manager, listener, dht, mut dht_task, pool, peer_address, dht_address) = if lazy {
        // Reserve an available fixed port, then exercise production's default
        // listener creation rather than injecting a prebuilt IPv4 listener.
        let reservation = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let SocketAddr::V4(address) = reservation.local_addr().unwrap() else {
            unreachable!()
        };
        let pool = rbittorrent::dht::shared::SharedDhtPool::new(address, vec![]);
        let dht = pool.acquire().await.unwrap();
        drop(reservation);
        let peer_address = SocketAddr::new(ip, address.port());
        let listener = if ipv6 {
            Some(
                SharedPeerListener::bind(ip, &[address.port()], Duration::from_secs(2))
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        let manager = listener
            .clone()
            .map(TorrentTaskManager::with_peer_listener)
            .unwrap_or_default();
        manager.configure_shared_dht(pool.clone()).await;
        (
            manager,
            listener,
            dht,
            None,
            Some(pool),
            peer_address,
            peer_address,
        )
    } else {
        // Reserve TCP first. In shared mode DHT binds that same numerical UDP port.
        let listener = SharedPeerListener::bind(ip, &[0], Duration::from_secs(2))
            .await
            .unwrap();
        let peer_address = listener.local_addr().unwrap();
        let peer_udp_reservation = if shared {
            None
        } else {
            Some(UdpSocket::bind(peer_address).await.unwrap())
        };
        let dht_port = if shared { peer_address.port() } else { 0 };
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, if ipv6 { 0 } else { dht_port }))
            .await
            .unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, if ipv6 { dht_port } else { 0 }))
            .await
            .unwrap();
        let dht_address = if ipv6 {
            socket6.local_addr().unwrap()
        } else {
            socket4.local_addr().unwrap()
        };
        assert_eq!(dht_address == peer_address, shared);
        drop(peer_udp_reservation);
        // A separate second bind cannot implement port sharing.
        assert_eq!(
            UdpSocket::bind(dht_address).await.unwrap_err().kind(),
            std::io::ErrorKind::AddrInUse
        );
        let (dht, dht_task) =
            spawn_dht_runtime_with_ipv6(socket4, socket6, [7; 20], vec![], Duration::from_secs(1));
        let mut dht_task = Some(dht_task);
        let manager =
            TorrentTaskManager::with_peer_listener(listener.clone()).using_dht_runtime(dht.clone());
        (
            manager,
            Some(listener),
            dht,
            dht_task.take(),
            None,
            peer_address,
            dht_address,
        )
    };
    let node_id = dht.local_node_id();
    let mut dht = Some(dht);
    let root = tempfile::tempdir().unwrap();
    let payload: Vec<u8> = (0..65536).map(|i| (i % 251) as u8).collect();
    let file_root = rbittorrent::metainfo::calculate_v2_file_root(&payload).unwrap();
    let info = BencodeValue::Dict(BTreeMap::from([
        (
            b"file tree".to_vec(),
            BencodeValue::Dict(BTreeMap::from([(
                b"udp.bin".to_vec(),
                BencodeValue::Dict(BTreeMap::from([(
                    Vec::new(),
                    BencodeValue::Dict(BTreeMap::from([
                        (
                            b"length".to_vec(),
                            BencodeValue::Integer(payload.len() as i64),
                        ),
                        (
                            b"pieces root".to_vec(),
                            BencodeValue::String(file_root.to_vec()),
                        ),
                    ])),
                )])),
            )])),
        ),
        (b"meta version".to_vec(), BencodeValue::Integer(2)),
        (b"name".to_vec(), BencodeValue::String(b"bundle".to_vec())),
        (
            b"piece length".to_vec(),
            BencodeValue::Integer(payload.len() as i64),
        ),
    ]));
    let info_hash: [u8; 20] = Sha256::digest(info.encode())[..20].try_into().unwrap();
    let source = root.path().join("test.torrent");
    tokio::fs::write(
        &source,
        BencodeValue::Dict(BTreeMap::from([
            (b"info".to_vec(), info),
            (
                b"piece layers".to_vec(),
                BencodeValue::Dict(BTreeMap::new()),
            ),
        ]))
        .encode(),
    )
    .await
    .unwrap();
    let destination = root.path().join("download");
    let id = manager
        .start_v2_torrent(source.to_string_lossy().into_owned(), destination.clone())
        .await
        .unwrap();
    assert_eq!(
        UdpSocket::bind(peer_address).await.unwrap_err().kind(),
        std::io::ErrorKind::AddrInUse
    );

    let probe = UdpSocket::bind((ip, 0)).await.unwrap();
    ping(&probe, dht_address, 1, node_id).await;
    if lazy {
        let mut tcp = tokio::net::TcpStream::connect(peer_address).await.unwrap();
        let mut handshake = Handshake {
            reserved: [0; 8],
            info_hash,
            peer_id: *b"-RB0001-TCP--TEST01X",
        };
        handshake.enable_v2();
        handshake.write_to(&mut tcp).await.unwrap();
        assert_eq!(
            Handshake::read_from(&mut tcp).await.unwrap().info_hash,
            info_hash
        );
    }
    let client = SharedUtpService::bind((ip, 0)).await.unwrap();
    let connector = OutboundPeerConnector::utp_only(client.clone(), 1024 * 1024);
    let mut stream = connector
        .connect_for_torrent(peer_address, Duration::from_secs(2), info_hash)
        .await
        .unwrap();
    assert!(
        matches!(stream, PeerTransport::Utp(_)),
        "TCP fallback must not hide a broken UDP path"
    );
    let mut handshake = Handshake {
        reserved: [0; 8],
        info_hash,
        peer_id: *b"-RB0001-UDP--TEST01X",
    };
    handshake.enable_v2();
    handshake.write_to(&mut stream).await.unwrap();
    let handshake = Handshake::read_from(&mut stream).await.unwrap();
    assert_eq!(handshake.info_hash, info_hash);
    PeerMessage::Bitfield { bytes: vec![0x80] }
        .write_to(&mut stream)
        .await
        .unwrap();
    PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();

    let mut served = 0;
    let mut requests = 0;
    while served < payload.len() {
        let message = PeerMessage::read_from(&mut stream, 1024 * 1024)
            .await
            .unwrap();
        if let PeerMessage::Request {
            piece_index,
            begin,
            length,
        } = message
        {
            assert_eq!(piece_index, 0);
            requests += 1;
            // Interleave real KRPC round trips with in-flight uTP piece requests.
            ping(&probe, dht_address, requests + 1, node_id).await;
            if served + length as usize == payload.len() {
                let collector = dht.take().unwrap();
                if lazy {
                    // Stopping the collector releases only its lease. Peer listeners
                    // must keep the pool generation alive and continue KRPC/uTP.
                    drop(collector);
                    ping(&probe, dht_address, 100, node_id).await;
                    let restarted = pool.as_ref().unwrap().acquire().await.unwrap();
                    assert_eq!(restarted.local_node_id(), node_id);
                } else {
                    collector.shutdown().await;
                    dht_task.take().unwrap().await.unwrap();
                }
                // Only the shared path must keep DHT's port bound for the active uTP consumer.
                if shared {
                    assert_eq!(
                        UdpSocket::bind(dht_address).await.unwrap_err().kind(),
                        std::io::ErrorKind::AddrInUse
                    );
                }
            }
            let begin = begin as usize;
            PeerMessage::Piece {
                piece_index,
                begin: begin as u32,
                block: payload[begin..begin + length as usize].to_vec(),
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            served += length as usize;
        }
    }
    assert!(
        requests >= 4,
        "exercise multiple uTP data frames and KRPC transactions"
    );
    assert!(dht_task.is_none());
    if !shared {
        drop(
            UdpSocket::bind(dht_address)
                .await
                .expect("separate DHT socket must release independently of uTP"),
        );
    }
    timeout(Duration::from_secs(3), async {
        loop {
            let state = manager.v2_shared_state(&id).await.unwrap();
            if state.lock().await.file_manager.file().verified_pieces == vec![true] {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("uTP must finish the piece after DHT shutdown");
    assert_eq!(
        tokio::fs::read(destination.join("udp.bin")).await.unwrap(),
        payload
    );
    // Completion may win the race after the verified-bit observation above.
    match manager.stop(&id).await {
        Ok(()) => (),
        Err(TorrentTaskStopError::NotRunning) => {
            assert_eq!(
                manager.get(&id).await.unwrap().status,
                TorrentTaskStatus::Completed
            );
        }
        Err(error) => panic!("failed to stop UDP fixture: {error}"),
    }
    manager.wait_for_all_terminal().await;
    drop(stream);
    client.shutdown().await.unwrap();
    drop(connector);
    drop(client);
    drop(manager);
    drop(listener);
    if let Some(pool) = pool {
        timeout(Duration::from_secs(3), pool.wait_if_idle())
            .await
            .unwrap();
    }
    timeout(Duration::from_secs(5), async {
        loop {
            match UdpSocket::bind(peer_address).await {
                Ok(_) => break,
                Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                    tokio::task::yield_now().await
                }
                Err(error) => panic!("failed to rebind uTP endpoint: {error}"),
            }
        }
    })
    .await
    .expect("last uTP consumer must release its UDP port");
}
