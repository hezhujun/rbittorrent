use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use rbittorrent::bencode::BencodeValue;
use rbittorrent::dht::compact::CompactNode;
use rbittorrent::dht::krpc::{KrpcMessage, NodeWant};
use rbittorrent::dht::runtime::spawn_dht_runtime;
use rbittorrent::file_manager::RuntimeDataManager;
use rbittorrent::task_manager::{TorrentTaskManager, TorrentTaskStatus};
use sha1::{Digest, Sha1};
use tokio::net::UdpSocket;

#[tokio::test]
async fn magnet_runner_uses_optional_dht_runtime_candidates() {
    let download_directory = tempfile::tempdir().unwrap();
    let raw_info = BencodeValue::Dict(BTreeMap::from([
        (b"length".to_vec(), BencodeValue::Integer(3)),
        (b"name".to_vec(), BencodeValue::String(b"dht.txt".to_vec())),
        (b"piece length".to_vec(), BencodeValue::Integer(3)),
        (b"pieces".to_vec(), BencodeValue::String(vec![7; 20])),
    ]))
    .encode();
    let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
    let cache = RuntimeDataManager::new(
        download_directory
            .path()
            .join(".rbittorrent/files.json")
            .to_string_lossy()
            .into_owned(),
    );
    cache.save_metadata(info_hash, &raw_info).await.unwrap();

    let dht_server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let server_address = ipv4_address(&dht_server);
    let server_id = [9; 20];
    let discovered_peer = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 7), 6881);
    let mock = tokio::spawn(async move {
        let mut buffer = [0; 2048];
        loop {
            let (size, source) = dht_server.recv_from(&mut buffer).await.unwrap();
            let query = KrpcMessage::decode(&buffer[..size]).unwrap();
            let response = match &query {
                KrpcMessage::FindNodeQuery { .. } => KrpcMessage::FindNodeResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: server_id,
                    families: NodeWant::IPV4,
                    nodes: Vec::new(),
                    nodes6: Vec::new(),
                },
                KrpcMessage::GetPeersQuery { .. } => KrpcMessage::GetPeersResponseValues {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: server_id,
                    token: b"token".to_vec(),
                    values: vec![discovered_peer],
                    values6: Vec::new(),
                },
                KrpcMessage::AnnouncePeerQuery {
                    port,
                    implied_port,
                    token,
                    ..
                } => {
                    assert!(*port > 0);
                    assert!(!implied_port);
                    assert_eq!(token, b"token");
                    KrpcMessage::announce_peer_response(query.transaction_id().to_vec(), server_id)
                }
                message => panic!("unexpected DHT query: {message:?}"),
            };
            let is_announce = matches!(query, KrpcMessage::AnnouncePeerQuery { .. });
            dht_server
                .send_to(&response.encode().unwrap(), source)
                .await
                .unwrap();
            if is_announce {
                break;
            }
        }
    });
    let dht_client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let (dht_handle, dht_runtime) = spawn_dht_runtime(
        dht_client,
        [1; 20],
        vec![CompactNode {
            id: server_id,
            address: server_address,
        }],
        Duration::from_secs(1),
    );
    let magnet = format!("magnet:?xt=urn:btih:{}", hex::encode(info_hash));
    let manager = TorrentTaskManager::with_dht_runtime(dht_handle.clone());

    let task_id = manager
        .start_torrent(magnet, download_directory.path().to_path_buf())
        .await
        .unwrap();

    mock.await.unwrap();
    assert!(manager.shared_state(&task_id).await.is_some());
    assert!(
        cache
            .load_peers(info_hash)
            .await
            .unwrap()
            .iter()
            .any(|cached| {
                cached.peer.ip == "198.51.100.7"
                    && cached.peer.port == 6881
                    && cached.source == rbittorrent::file_manager::PeerSource::Dht
            })
    );
    let _ = manager.stop(&task_id).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let status = manager.get(&task_id).await.unwrap().status;
            if !matches!(
                status,
                TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
            ) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("torrent task should stop and release its shared DHT handle");
    drop(manager);
    drop(dht_handle);
    let runtime_state = dht_runtime.await.unwrap();
    assert_eq!(runtime_state.transactions.pending_len(), 0);
}

fn ipv4_address(socket: &UdpSocket) -> SocketAddrV4 {
    match socket.local_addr().unwrap() {
        SocketAddr::V4(address) => address,
        SocketAddr::V6(_) => unreachable!(),
    }
}
