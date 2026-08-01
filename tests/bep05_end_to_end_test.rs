use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use rbittorrent::dht::compact::CompactNode;
use rbittorrent::dht::krpc::NodeId;
use rbittorrent::dht::runtime::spawn_dht_runtime;
use rbittorrent::dht::service::DhtService;
use rbittorrent::dht::udp::run_dht_server;
use tokio::net::UdpSocket;
use tokio::sync::watch;

const SERVER_ID: NodeId = [9; 20];
const FIRST_CLIENT_ID: NodeId = [1; 20];
const SECOND_CLIENT_ID: NodeId = [2; 20];
const INFO_HASH: NodeId = [7; 20];

#[tokio::test]
async fn announced_peer_is_returned_to_a_later_get_peers_client() {
    let server_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let server_address = ipv4_address(&server_socket);
    let seed = CompactNode {
        id: SERVER_ID,
        address: server_address,
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(run_dht_server(
        server_socket,
        DhtService::new(SERVER_ID, 0),
        shutdown_rx,
    ));

    let first_client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let (first_handle, first_runtime) = spawn_dht_runtime(
        first_client,
        FIRST_CLIENT_ID,
        vec![seed],
        Duration::from_secs(1),
    );
    let first = first_handle
        .discover_and_announce(INFO_HASH, 6881)
        .await
        .unwrap();
    assert!(first.discovery.peers.is_empty());
    assert_eq!(first.discovery.tokens.len(), 1);
    assert_eq!(first.announce.successful_nodes, [seed]);
    assert!(first.announce.failures.is_empty());
    drop(first_handle);
    assert_eq!(first_runtime.await.unwrap().transactions.pending_len(), 0);

    let second_client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let (second_handle, second_runtime) = spawn_dht_runtime(
        second_client,
        SECOND_CLIENT_ID,
        vec![seed],
        Duration::from_secs(1),
    );
    let second_lookup = second_handle.discover(INFO_HASH).await.unwrap();

    assert_eq!(
        second_lookup.peers,
        [SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881)]
    );
    drop(second_handle);
    assert_eq!(second_runtime.await.unwrap().transactions.pending_len(), 0);

    shutdown_tx.send(true).unwrap();
    let server_result = server_task.await.unwrap().unwrap();
    assert_eq!(server_result.processed_datagrams, 5);
    assert_eq!(
        server_result.service.peer_store().peers(INFO_HASH),
        &[SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881)]
    );
}

fn ipv4_address(socket: &UdpSocket) -> SocketAddrV4 {
    match socket.local_addr().unwrap() {
        SocketAddr::V4(address) => address,
        SocketAddr::V6(_) => unreachable!(),
    }
}
