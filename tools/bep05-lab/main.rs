use std::error::Error;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use rbittorrent::dht::compact::CompactNode;
use rbittorrent::dht::krpc::{KrpcErrorCode, KrpcMessage, NodeId};
use rbittorrent::dht::runtime::spawn_dht_runtime;
use rbittorrent::dht::service::DhtService;
use rbittorrent::dht::udp::run_dht_server;
use tokio::net::UdpSocket;
use tokio::sync::watch;

const SERVER_ID: NodeId = [9; 20];
const ANNOUNCING_NODE_ID: NodeId = [1; 20];
const DISCOVERING_NODE_ID: NodeId = [2; 20];
const INFO_HASH: NodeId = [7; 20];
const ANNOUNCED_PORT: u16 = 6881;
const REJECTED_PORT: u16 = 6999;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let server_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let server_address = ipv4_address(&server_socket);
    let seed = CompactNode {
        id: SERVER_ID,
        address: server_address,
    };
    let (shutdown, shutdown_receiver) = watch::channel(false);
    let server = tokio::spawn(run_dht_server(
        server_socket,
        DhtService::new(SERVER_ID, 0),
        shutdown_receiver,
    ));
    println!("local DHT server: {server_address}");
    println!("info_hash: {}", hex::encode(INFO_HASH));

    let announcing_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let (announcing, announcing_task) = spawn_dht_runtime(
        announcing_socket,
        ANNOUNCING_NODE_ID,
        vec![seed],
        Duration::from_secs(1),
    );
    let announced = announcing
        .discover_and_announce(INFO_HASH, ANNOUNCED_PORT)
        .await
        .map_err(std::io::Error::other)?;
    println!(
        "runtime A discovery: peers={:?}, queried_nodes={}, tokens={}",
        announced.discovery.peers,
        announced.discovery.queried_nodes,
        announced.discovery.tokens.len()
    );
    for token in &announced.discovery.tokens {
        println!(
            "  token issuer={} token={}",
            token.node.address,
            hex::encode(&token.token)
        );
    }
    println!(
        "runtime A announce: successful_nodes={:?}, failures={:?}",
        announced.announce.successful_nodes, announced.announce.failures
    );
    assert!(announced.discovery.peers.is_empty());
    assert_eq!(announced.discovery.tokens.len(), 1);
    assert_eq!(announced.announce.successful_nodes, [seed]);
    assert!(announced.announce.failures.is_empty());
    drop(announcing);
    let announcing_state = announcing_task.await?;
    assert_eq!(announcing_state.transactions.pending_len(), 0);

    let discovering_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let (discovering, discovering_task) = spawn_dht_runtime(
        discovering_socket,
        DISCOVERING_NODE_ID,
        vec![seed],
        Duration::from_secs(1),
    );
    let discovered = discovering
        .discover(INFO_HASH)
        .await
        .map_err(std::io::Error::other)?;
    println!(
        "runtime B discovery: peers={:?}, queried_nodes={}, tokens={}",
        discovered.peers,
        discovered.queried_nodes,
        discovered.tokens.len()
    );
    let expected_peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, ANNOUNCED_PORT);
    assert_eq!(discovered.peers, [expected_peer]);
    drop(discovering);
    let discovering_state = discovering_task.await?;
    assert_eq!(discovering_state.transactions.pending_len(), 0);

    let invalid_client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let invalid_transaction_id = b"bad-token".to_vec();
    let invalid_announce = KrpcMessage::AnnouncePeerQuery {
        transaction_id: invalid_transaction_id.clone(),
        node_id: ANNOUNCING_NODE_ID,
        info_hash: INFO_HASH,
        port: REJECTED_PORT,
        implied_port: false,
        token: b"not-issued-by-server".to_vec(),
    };
    invalid_client
        .send_to(&invalid_announce.encode()?, server_address)
        .await?;
    let mut response_buffer = [0; 2048];
    let (response_size, response_source) = tokio::time::timeout(
        Duration::from_secs(1),
        invalid_client.recv_from(&mut response_buffer),
    )
    .await??;
    assert_eq!(response_source, SocketAddr::V4(server_address));
    let invalid_response = KrpcMessage::decode(&response_buffer[..response_size])?;
    println!("invalid token response: {invalid_response:?}");
    assert_eq!(
        invalid_response,
        KrpcMessage::Error {
            transaction_id: invalid_transaction_id,
            code: KrpcErrorCode::Protocol,
            message: "invalid announce_peer token".to_owned(),
        }
    );

    shutdown.send(true)?;
    let server_result = server.await??;
    assert_eq!(server_result.processed_datagrams, 6);
    assert_eq!(
        server_result.service.peer_store().peers(INFO_HASH),
        &[expected_peer]
    );
    assert!(
        !server_result
            .service
            .peer_store()
            .peers(INFO_HASH)
            .contains(&SocketAddrV4::new(Ipv4Addr::LOCALHOST, REJECTED_PORT))
    );
    println!("PASS: runtime B discovered runtime A's announced peer {expected_peer}");
    println!("PASS: invalid token was rejected without storing port {REJECTED_PORT}");
    Ok(())
}

fn ipv4_address(socket: &UdpSocket) -> SocketAddrV4 {
    match socket
        .local_addr()
        .expect("bound UDP socket has an address")
    {
        SocketAddr::V4(address) => address,
        SocketAddr::V6(_) => unreachable!("probe binds an IPv4 loopback socket"),
    }
}
