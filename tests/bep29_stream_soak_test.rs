use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use rbittorrent::peer::transport::{OutboundPeerConnector, SharedUtpService};
use rbittorrent::utp::{
    UtpPacket, UtpPacketType, accept_via_listener, registered_session_into_stream,
    spawn_utp_listener,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;

const RECEIVE_WINDOW: u32 = 1024 * 1024;
const PAYLOAD_LENGTH: usize = 1024 * 1024;
const LOSS_PAYLOAD_LENGTH: usize = 256 * 1024;

fn deterministic_payload(seed: u8) -> Vec<u8> {
    (0..PAYLOAD_LENGTH)
        .map(|index| seed.wrapping_add((index % 251) as u8))
        .collect()
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ProxyDirection {
    ClientToServer,
    ServerToClient,
}

#[derive(Clone, Copy)]
enum StreamCloseMode {
    Shutdown,
    ShutdownThenDrop,
    Drop,
}

struct ProxyLossReport {
    dropped_packet: bool,
    saw_retransmitted_data: bool,
    saw_retransmitted_fin: bool,
}

async fn spawn_single_packet_loss_proxy(
    client: SocketAddr,
    server: SocketAddr,
    drop_direction: ProxyDirection,
    drop_packet_type: UtpPacketType,
    drop_occurrence: usize,
    hold_first_data_ack_until_retransmit: bool,
    hold_first_fin_ack_until_retransmit: bool,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
    tokio::task::JoinHandle<ProxyLossReport>,
) {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = socket.local_addr().unwrap();
    let (shutdown, mut shutdown_receiver) = tokio::sync::oneshot::channel();
    let (fin_retransmitted, fin_retransmitted_receiver) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut buffer = [0_u8; u16::MAX as usize];
        let mut matching_packets = 0;
        let mut dropped_packet = false;
        let mut client_data_sequences = HashSet::new();
        let mut client_fin_sequences = HashSet::new();
        let mut first_client_data_sequence = None;
        let mut first_client_fin_sequence = None;
        let mut saw_retransmitted_data = false;
        let mut saw_retransmitted_fin = false;
        let mut fin_retransmitted = Some(fin_retransmitted);
        loop {
            let received = tokio::select! {
                _ = &mut shutdown_receiver => break,
                received = socket.recv_from(&mut buffer) => received.unwrap(),
            };
            let (length, source) = received;
            let (direction, destination) = if source == client {
                (ProxyDirection::ClientToServer, server)
            } else {
                assert_eq!(source, server);
                (ProxyDirection::ServerToClient, client)
            };
            let packet = UtpPacket::decode(&buffer[..length]).ok();
            if direction == ProxyDirection::ClientToServer
                && let Some(packet) = packet.as_ref()
            {
                match packet.header.packet_type {
                    UtpPacketType::Data => {
                        first_client_data_sequence.get_or_insert(packet.header.seq_nr);
                        if !client_data_sequences.insert(packet.header.seq_nr) {
                            saw_retransmitted_data = true;
                        }
                    }
                    UtpPacketType::Fin => {
                        first_client_fin_sequence.get_or_insert(packet.header.seq_nr);
                        if !client_fin_sequences.insert(packet.header.seq_nr) {
                            saw_retransmitted_fin = true;
                            if let Some(fin_retransmitted) = fin_retransmitted.take() {
                                let _ = fin_retransmitted.send(());
                            }
                        }
                    }
                    _ => {}
                }
            }
            if hold_first_data_ack_until_retransmit
                && !saw_retransmitted_data
                && direction == ProxyDirection::ServerToClient
                && packet.as_ref().is_some_and(|packet| {
                    packet.header.packet_type == UtpPacketType::State
                        && first_client_data_sequence == Some(packet.header.ack_nr)
                })
            {
                dropped_packet = true;
                continue;
            }
            if hold_first_fin_ack_until_retransmit
                && !saw_retransmitted_fin
                && direction == ProxyDirection::ServerToClient
                && packet.as_ref().is_some_and(|packet| {
                    packet.header.packet_type != UtpPacketType::Reset
                        && first_client_fin_sequence == Some(packet.header.ack_nr)
                })
            {
                dropped_packet = true;
                continue;
            }
            if direction == drop_direction
                && packet.is_some_and(|packet| packet.header.packet_type == drop_packet_type)
            {
                matching_packets += 1;
                if matching_packets == drop_occurrence {
                    dropped_packet = true;
                    continue;
                }
            }
            socket
                .send_to(&buffer[..length], destination)
                .await
                .unwrap();
        }
        ProxyLossReport {
            dropped_packet,
            saw_retransmitted_data,
            saw_retransmitted_fin,
        }
    });
    (address, shutdown, fin_retransmitted_receiver, task)
}

async fn upload_through_single_packet_loss(
    direction: ProxyDirection,
    packet_type: UtpPacketType,
    occurrence: usize,
    hold_first_data_ack_until_retransmit: bool,
    hold_first_fin_ack_until_retransmit: bool,
    close_mode: StreamCloseMode,
    seed: u8,
) {
    let expected = (0..LOSS_PAYLOAD_LENGTH)
        .map(|index| seed.wrapping_add((index % 251) as u8))
        .collect::<Vec<_>>();
    let server = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    let server_address = server.local_addr().unwrap();
    let (server_listener, mut incoming, server_listener_task) =
        spawn_utp_listener(Arc::clone(&server));
    let client_service = SharedUtpService::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let client_address = client_service.local_addr().unwrap();
    let (proxy_address, stop_proxy, fin_retransmitted, proxy_task) =
        spawn_single_packet_loss_proxy(
            client_address,
            server_address,
            direction,
            packet_type,
            occurrence,
            hold_first_data_ack_until_retransmit,
            hold_first_fin_ack_until_retransmit,
        )
        .await;

    let server_socket = Arc::clone(&server);
    let server_session_listener = server_listener.clone();
    let expected_payload = expected.clone();
    let server_task = tokio::spawn(async move {
        let registered = accept_via_listener(
            &server_socket,
            &server_session_listener,
            &mut incoming,
            RECEIVE_WINDOW,
        )
        .await
        .unwrap();
        let mut stream = registered_session_into_stream(
            server_socket,
            server_session_listener,
            registered,
            RECEIVE_WINDOW,
        );
        let mut received = Vec::new();
        stream.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, expected_payload);
    });

    let connector = OutboundPeerConnector::utp_only(client_service.clone(), RECEIVE_WINDOW);
    let mut stream = connector
        .connect(proxy_address, Duration::from_secs(2))
        .await
        .unwrap();
    stream.write_all(&expected).await.unwrap();
    match close_mode {
        StreamCloseMode::Shutdown => stream.shutdown().await.unwrap(),
        StreamCloseMode::ShutdownThenDrop => {
            stream.shutdown().await.unwrap();
            drop(stream);
        }
        StreamCloseMode::Drop => drop(stream),
    }

    server_task.await.unwrap();
    if hold_first_fin_ack_until_retransmit {
        tokio::time::timeout(Duration::from_secs(2), fin_retransmitted)
            .await
            .expect("FIN was not retransmitted after its acknowledgements were dropped")
            .unwrap();
    }
    client_service.shutdown().await.unwrap();
    server_listener.shutdown().await.unwrap();
    server_listener_task.await.unwrap();
    stop_proxy.send(()).unwrap();
    let report = proxy_task.await.unwrap();
    assert!(report.dropped_packet, "proxy did not drop target packet");
    match (packet_type, hold_first_fin_ack_until_retransmit) {
        (_, true) => assert!(
            report.saw_retransmitted_fin,
            "proxy did not observe a repeated FIN sequence"
        ),
        (UtpPacketType::Data | UtpPacketType::State, false) => assert!(
            report.saw_retransmitted_data,
            "proxy did not observe a repeated DATA sequence"
        ),
        (UtpPacketType::Fin, false) => assert!(
            report.saw_retransmitted_fin,
            "proxy did not observe a repeated FIN sequence"
        ),
        _ => panic!("loss helper only supports DATA, STATE, and FIN"),
    }
}

async fn exchange_bidirectionally<S>(
    stream: S,
    outbound: Vec<u8>,
    before_shutdown: Arc<tokio::sync::Barrier>,
) -> std::io::Result<Vec<u8>>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let send = async {
        writer.write_all(&outbound).await?;
        Ok::<(), std::io::Error>(())
    };
    let receive = async {
        let mut inbound = vec![0_u8; PAYLOAD_LENGTH];
        reader.read_exact(&mut inbound).await?;
        Ok(inbound)
    };
    let ((), inbound) = tokio::try_join!(send, receive)?;
    before_shutdown.wait().await;
    let mut stream = reader.unsplit(writer);
    stream.shutdown().await?;
    Ok(inbound)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_utp_streams_exchange_large_payloads_in_both_directions() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server_payload = deterministic_payload(0x31);
        let client_payload = deterministic_payload(0xa7);
        let server = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let (server_listener, mut incoming, server_listener_task) =
            spawn_utp_listener(Arc::clone(&server));
        let server_socket = Arc::clone(&server);
        let server_session_listener = server_listener.clone();
        let expected_client_payload = client_payload.clone();
        let before_shutdown = Arc::new(tokio::sync::Barrier::new(2));
        let server_before_shutdown = Arc::clone(&before_shutdown);
        let server_task = tokio::spawn(async move {
            let registered = accept_via_listener(
                &server_socket,
                &server_session_listener,
                &mut incoming,
                RECEIVE_WINDOW,
            )
            .await
            .unwrap();
            let stream = registered_session_into_stream(
                server_socket,
                server_session_listener,
                registered,
                RECEIVE_WINDOW,
            );
            let received = exchange_bidirectionally(stream, server_payload, server_before_shutdown)
                .await
                .unwrap();
            assert_eq!(received, expected_client_payload);
        });

        let client_service = SharedUtpService::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let connector = OutboundPeerConnector::utp_only(client_service.clone(), RECEIVE_WINDOW);
        let stream = connector
            .connect(server_address, Duration::from_secs(2))
            .await
            .unwrap();
        let received = exchange_bidirectionally(stream, client_payload, before_shutdown)
            .await
            .unwrap();
        assert_eq!(received, deterministic_payload(0x31));

        server_task.await.unwrap();
        client_service.shutdown().await.unwrap();
        server_listener.shutdown().await.unwrap();
        server_listener_task.await.unwrap();
    })
    .await
    .expect("bidirectional uTP stream soak timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_utp_stream_recovers_one_dropped_data_packet() {
    tokio::time::timeout(
        Duration::from_secs(30),
        upload_through_single_packet_loss(
            ProxyDirection::ClientToServer,
            UtpPacketType::Data,
            2,
            false,
            false,
            StreamCloseMode::Shutdown,
            0x5a,
        ),
    )
    .await
    .expect("lossy uTP stream test timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_utp_stream_recovers_dropped_first_data_ack_via_timeout() {
    tokio::time::timeout(
        Duration::from_secs(30),
        upload_through_single_packet_loss(
            ProxyDirection::ServerToClient,
            UtpPacketType::State,
            usize::MAX,
            true,
            false,
            StreamCloseMode::Shutdown,
            0xc3,
        ),
    )
    .await
    .expect("uTP stream ACK-loss recovery timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_utp_stream_recovers_one_dropped_fin_packet() {
    tokio::time::timeout(
        Duration::from_secs(30),
        upload_through_single_packet_loss(
            ProxyDirection::ClientToServer,
            UtpPacketType::Fin,
            1,
            false,
            false,
            StreamCloseMode::Shutdown,
            0x7e,
        ),
    )
    .await
    .expect("lossy uTP FIN recovery timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_utp_stream_recovers_dropped_fin_ack_via_timeout() {
    tokio::time::timeout(
        Duration::from_secs(30),
        upload_through_single_packet_loss(
            ProxyDirection::ServerToClient,
            UtpPacketType::State,
            usize::MAX,
            false,
            true,
            StreamCloseMode::ShutdownThenDrop,
            0x91,
        ),
    )
    .await
    .expect("uTP stream FIN-ACK loss recovery timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_utp_stream_reliably_closes_after_one_lost_fin() {
    tokio::time::timeout(
        Duration::from_secs(30),
        upload_through_single_packet_loss(
            ProxyDirection::ClientToServer,
            UtpPacketType::Fin,
            1,
            false,
            false,
            StreamCloseMode::Drop,
            0xb4,
        ),
    )
    .await
    .expect("dropped uTP stream FIN recovery timed out");
}
