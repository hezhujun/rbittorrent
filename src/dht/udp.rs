use std::io;
use std::net::{SocketAddr, SocketAddrV4, SocketAddrV6};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::net::UdpSocket;
use tokio::sync::watch;
use tokio::time::{Duration, Instant};

use super::krpc::{KrpcMessage, NodeId, NodeWant};
use super::lookup::{GetPeersResult, single_get_peers_result6};
use super::service::DhtService;
use super::transaction::{TransactionError, TransactionManager};

const MAX_KRPC_DATAGRAM_SIZE: usize = 2048;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DhtDatagramResult {
    pub source: SocketAddrV4,
    pub received_bytes: usize,
    pub sent_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct DhtServerResult {
    pub service: DhtService,
    pub processed_datagrams: u64,
}

pub async fn serve_one_datagram(
    socket: &UdpSocket,
    service: &mut DhtService,
    now_seconds: u64,
) -> io::Result<DhtDatagramResult> {
    let mut buffer = [0; MAX_KRPC_DATAGRAM_SIZE];
    let (received_bytes, source) = socket.recv_from(&mut buffer).await?;
    let SocketAddr::V4(source) = source else {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "BEP 5 service currently accepts only IPv4 datagrams",
        ));
    };
    let response = service
        .handle_query_datagram(&buffer[..received_bytes], source, now_seconds)
        .map_err(|error| io::Error::other(error.to_string()))?;
    let sent_bytes = socket.send_to(&response, source).await?;
    Ok(DhtDatagramResult {
        source,
        received_bytes,
        sent_bytes,
    })
}

pub async fn run_dht_server(
    socket: UdpSocket,
    mut service: DhtService,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<DhtServerResult> {
    let mut processed_datagrams = 0;
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            result = serve_one_datagram(&socket, &mut service, unix_time_seconds()) => {
                result?;
                processed_datagrams += 1;
            }
        }
    }
    Ok(DhtServerResult {
        service,
        processed_datagrams,
    })
}

pub async fn send_query(
    socket: &UdpSocket,
    transactions: &mut TransactionManager,
    remote: SocketAddrV4,
    query: KrpcMessage,
    timeout: Duration,
) -> io::Result<KrpcMessage> {
    let transaction_id =
        send_registered_query(socket, transactions, remote, query, timeout).await?;
    let deadline = Instant::now() + timeout;
    let mut buffer = [0; MAX_KRPC_DATAGRAM_SIZE];
    loop {
        let received = tokio::time::timeout_at(deadline, socket.recv_from(&mut buffer)).await;
        let (size, source) = match received {
            Ok(result) => result?,
            Err(_) => {
                transactions.cancel(remote, &transaction_id);
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "KRPC query timed out",
                ));
            }
        };
        let SocketAddr::V4(source) = source else {
            continue;
        };
        let Ok(message) = KrpcMessage::decode(&buffer[..size]) else {
            continue;
        };
        match transactions.complete(source, &message, unix_time_seconds()) {
            Ok(_) => return Ok(message),
            Err(TransactionError::Unknown | TransactionError::NotResponse) => continue,
            Err(TransactionError::TimedOut) => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "KRPC query timed out",
                ));
            }
            Err(TransactionError::CapacityExhausted) => unreachable!(),
        }
    }
}

pub async fn send_registered_query<A: Into<SocketAddr>>(
    socket: &UdpSocket,
    transactions: &mut TransactionManager,
    remote: A,
    mut query: KrpcMessage,
    timeout: Duration,
) -> io::Result<Vec<u8>> {
    let remote = remote.into();
    if !matches!(
        query,
        KrpcMessage::PingQuery { .. }
            | KrpcMessage::FindNodeQuery { .. }
            | KrpcMessage::GetPeersQuery { .. }
            | KrpcMessage::AnnouncePeerQuery { .. }
    ) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "outbound KRPC message must be a query",
        ));
    }
    let transaction_id = transactions
        .begin(remote, unix_time_seconds(), timeout.as_secs().max(1))
        .map_err(|error| io::Error::other(format!("cannot begin transaction: {error:?}")))?;
    query.set_transaction_id(transaction_id.clone());
    let encoded = query
        .encode()
        .map_err(|error| io::Error::other(error.to_string()))?;
    if let Err(error) = socket.send_to(&encoded, remote).await {
        transactions.cancel(remote, &transaction_id);
        return Err(error);
    }
    Ok(transaction_id)
}

pub async fn get_peers_once6(
    socket: &UdpSocket,
    remote: SocketAddrV6,
    local_node_id: NodeId,
    info_hash: NodeId,
    transaction_id: Vec<u8>,
    timeout: Duration,
) -> io::Result<GetPeersResult> {
    let query = KrpcMessage::GetPeersQuery {
        transaction_id: transaction_id.clone(),
        node_id: local_node_id,
        info_hash,
        want: Some(NodeWant::IPV6),
    };
    let encoded = query
        .encode()
        .map_err(|error| io::Error::other(error.to_string()))?;
    socket.send_to(&encoded, remote).await?;

    let mut buffer = [0; MAX_KRPC_DATAGRAM_SIZE];
    let (size, source) = tokio::time::timeout(timeout, socket.recv_from(&mut buffer))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPv6 KRPC query timed out"))??;
    if source != SocketAddr::V6(remote) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "IPv6 KRPC response source does not match query target",
        ));
    }
    let response = KrpcMessage::decode(&buffer[..size])
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    if response.transaction_id() != transaction_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "IPv6 KRPC response transaction id does not match query",
        ));
    }
    single_get_peers_result6(info_hash, remote, response)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn unix_time_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;
    use crate::dht::krpc::{KrpcMessage, NodeId};
    use crate::dht::runtime::{IncomingKrpc, classify_incoming_datagram};

    const LOCAL_ID: NodeId = [9; 20];
    const REMOTE_ID: NodeId = [1; 20];

    #[tokio::test]
    async fn ipv6_get_peers_sends_n6_and_preserves_the_responder_token() {
        let client = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let server = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(server_address) = server.local_addr().unwrap() else {
            unreachable!();
        };
        let peer = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0);
        let mock = tokio::spawn(async move {
            let mut request = [0; MAX_KRPC_DATAGRAM_SIZE];
            let (size, source) = server.recv_from(&mut request).await.unwrap();
            assert_eq!(
                KrpcMessage::decode(&request[..size]).unwrap(),
                KrpcMessage::GetPeersQuery {
                    transaction_id: b"g6".to_vec(),
                    node_id: LOCAL_ID,
                    info_hash: [2; 20],
                    want: Some(NodeWant::IPV6),
                }
            );
            server
                .send_to(
                    &KrpcMessage::GetPeersResponseValues {
                        transaction_id: b"g6".to_vec(),
                        node_id: REMOTE_ID,
                        token: b"token6".to_vec(),
                        values: Vec::new(),
                        values6: vec![peer],
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });

        let result = get_peers_once6(
            &client,
            server_address,
            LOCAL_ID,
            [2; 20],
            b"g6".to_vec(),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        mock.await.unwrap();
        assert_eq!(result.peers6, [peer]);
        assert_eq!(result.tokens6.len(), 1);
        assert_eq!(result.tokens6[0].node.id, REMOTE_ID);
        assert_eq!(result.tokens6[0].node.address, server_address);
        assert_eq!(result.tokens6[0].token, b"token6");
        assert_eq!(result.queried_nodes, 1);
    }

    #[tokio::test]
    async fn ipv6_get_peers_rejects_a_wrong_transaction_id() {
        let client = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let server = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(server_address) = server.local_addr().unwrap() else {
            unreachable!();
        };
        let mock = tokio::spawn(async move {
            let mut request = [0; MAX_KRPC_DATAGRAM_SIZE];
            let (_, source) = server.recv_from(&mut request).await.unwrap();
            server
                .send_to(
                    &KrpcMessage::GetPeersResponseValues {
                        transaction_id: b"wrong".to_vec(),
                        node_id: REMOTE_ID,
                        token: Vec::new(),
                        values: Vec::new(),
                        values6: Vec::new(),
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });

        let error = get_peers_once6(
            &client,
            server_address,
            LOCAL_ID,
            [2; 20],
            b"g6".to_vec(),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();

        mock.await.unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            error.to_string(),
            "IPv6 KRPC response transaction id does not match query"
        );
    }

    #[tokio::test]
    async fn one_datagram_is_dispatched_and_replied_to_its_source() {
        let server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server_address = server.local_addr().unwrap();
        let client_address = client.local_addr().unwrap();
        let query = KrpcMessage::PingQuery {
            transaction_id: vec![0, 0xff],
            node_id: REMOTE_ID,
        }
        .encode()
        .unwrap();
        client.send_to(&query, server_address).await.unwrap();
        let mut service = DhtService::new(LOCAL_ID, 0);

        let result = serve_one_datagram(&server, &mut service, 0).await.unwrap();
        let mut response = [0; MAX_KRPC_DATAGRAM_SIZE];
        let (received, response_source) = client.recv_from(&mut response).await.unwrap();

        assert_eq!(SocketAddr::V4(result.source), client_address);
        assert_eq!(result.received_bytes, query.len());
        assert_eq!(result.sent_bytes, received);
        assert_eq!(response_source, server_address);
        assert_eq!(
            KrpcMessage::decode(&response[..received]).unwrap(),
            KrpcMessage::PingResponse {
                transaction_id: vec![0, 0xff],
                node_id: LOCAL_ID,
            }
        );
    }

    #[tokio::test]
    async fn receive_loop_survives_malformed_datagram_and_stops_on_signal() {
        let server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server_address = server.local_addr().unwrap();
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server_task = tokio::spawn(run_dht_server(
            server,
            DhtService::new(LOCAL_ID, unix_time_seconds()),
            shutdown_rx,
        ));
        let mut response = [0; MAX_KRPC_DATAGRAM_SIZE];

        client
            .send_to(b"not bencode", server_address)
            .await
            .unwrap();
        let malformed_size = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            client.recv(&mut response),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(
            KrpcMessage::decode(&response[..malformed_size]).unwrap(),
            KrpcMessage::Error { .. }
        ));

        let ping = KrpcMessage::PingQuery {
            transaction_id: b"ok".to_vec(),
            node_id: REMOTE_ID,
        }
        .encode()
        .unwrap();
        client.send_to(&ping, server_address).await.unwrap();
        let ping_size = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            client.recv(&mut response),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            KrpcMessage::decode(&response[..ping_size]).unwrap(),
            KrpcMessage::PingResponse {
                transaction_id: b"ok".to_vec(),
                node_id: LOCAL_ID,
            }
        );

        shutdown_tx.send(true).unwrap();
        let result = server_task.await.unwrap().unwrap();
        assert_eq!(result.processed_datagrams, 2);
    }

    #[tokio::test]
    async fn outbound_query_ignores_wrong_source_and_id_before_matching_response() {
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let client_address = client.local_addr().unwrap();
        let server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server_address = server.local_addr().unwrap();
        let rogue = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let mock = tokio::spawn(async move {
            let mut request = [0; MAX_KRPC_DATAGRAM_SIZE];
            let (size, source) = server.recv_from(&mut request).await.unwrap();
            let query = KrpcMessage::decode(&request[..size]).unwrap();
            let transaction_id = query.transaction_id().to_vec();

            rogue
                .send_to(
                    &KrpcMessage::PingResponse {
                        transaction_id: transaction_id.clone(),
                        node_id: REMOTE_ID,
                    }
                    .encode()
                    .unwrap(),
                    client_address,
                )
                .await
                .unwrap();
            server
                .send_to(
                    &KrpcMessage::PingResponse {
                        transaction_id: b"wrong".to_vec(),
                        node_id: REMOTE_ID,
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
            server
                .send_to(
                    &KrpcMessage::PingResponse {
                        transaction_id,
                        node_id: REMOTE_ID,
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });
        let mut transactions = TransactionManager::default();

        let response = send_query(
            &client,
            &mut transactions,
            match server_address {
                SocketAddr::V4(address) => address,
                SocketAddr::V6(_) => unreachable!(),
            },
            KrpcMessage::PingQuery {
                transaction_id: Vec::new(),
                node_id: LOCAL_ID,
            },
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        mock.await.unwrap();
        assert!(matches!(
            response,
            KrpcMessage::PingResponse {
                node_id: REMOTE_ID,
                ..
            }
        ));
        assert_eq!(response.transaction_id(), [0, 0]);
        assert_eq!(transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn registered_query_is_completed_by_separate_receive_and_dispatch_stage() {
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V4(server_address) = server.local_addr().unwrap() else {
            unreachable!();
        };
        let mut transactions = TransactionManager::default();

        let transaction_id = send_registered_query(
            &client,
            &mut transactions,
            server_address,
            KrpcMessage::PingQuery {
                transaction_id: Vec::new(),
                node_id: LOCAL_ID,
            },
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert_eq!(transaction_id, [0, 0]);
        assert_eq!(transactions.pending_len(), 1);
        let mut request = [0; MAX_KRPC_DATAGRAM_SIZE];
        let (size, source) = server.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        assert_eq!(query.transaction_id(), transaction_id);
        server
            .send_to(
                &KrpcMessage::PingResponse {
                    transaction_id,
                    node_id: REMOTE_ID,
                }
                .encode()
                .unwrap(),
                source,
            )
            .await
            .unwrap();

        let mut response = [0; MAX_KRPC_DATAGRAM_SIZE];
        let (size, source) = client.recv_from(&mut response).await.unwrap();
        let SocketAddr::V4(source) = source else {
            unreachable!();
        };
        let incoming = classify_incoming_datagram(
            &response[..size],
            source,
            &mut transactions,
            unix_time_seconds(),
        );
        let (waiter, waiting) = tokio::sync::oneshot::channel();
        let IncomingKrpc::MatchedResponse(response) = incoming else {
            panic!("expected matched response");
        };
        waiter.send(response).unwrap();

        assert!(matches!(
            waiting.await.unwrap(),
            KrpcMessage::PingResponse {
                node_id: REMOTE_ID,
                ..
            }
        ));
        assert_eq!(transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn outbound_query_timeout_cancels_pending_transaction() {
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let silent = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V4(silent_address) = silent.local_addr().unwrap() else {
            unreachable!();
        };
        let mut transactions = TransactionManager::default();

        let error = send_query(
            &client,
            &mut transactions,
            silent_address,
            KrpcMessage::PingQuery {
                transaction_id: Vec::new(),
                node_id: LOCAL_ID,
            },
            Duration::from_millis(20),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(transactions.pending_len(), 0);
    }
}
