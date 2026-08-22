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

async fn spawn_single_data_loss_proxy(
    client: SocketAddr,
    server: SocketAddr,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<bool>,
) {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = socket.local_addr().unwrap();
    let (shutdown, mut shutdown_receiver) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut buffer = [0_u8; u16::MAX as usize];
        let mut client_data_packets = 0;
        let mut dropped_data = false;
        loop {
            let received = tokio::select! {
                _ = &mut shutdown_receiver => break,
                received = socket.recv_from(&mut buffer) => received.unwrap(),
            };
            let (length, source) = received;
            let destination = if source == client {
                if UtpPacket::decode(&buffer[..length])
                    .is_ok_and(|packet| packet.header.packet_type == UtpPacketType::Data)
                {
                    client_data_packets += 1;
                    if client_data_packets == 2 {
                        dropped_data = true;
                        continue;
                    }
                }
                server
            } else {
                assert_eq!(source, server);
                client
            };
            socket
                .send_to(&buffer[..length], destination)
                .await
                .unwrap();
        }
        dropped_data
    });
    (address, shutdown, task)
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
    tokio::time::timeout(Duration::from_secs(30), async {
        let expected = (0..LOSS_PAYLOAD_LENGTH)
            .map(|index| 0x5a_u8.wrapping_add((index % 251) as u8))
            .collect::<Vec<_>>();
        let server = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let (server_listener, mut incoming, server_listener_task) =
            spawn_utp_listener(Arc::clone(&server));
        let client_service = SharedUtpService::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let client_address = client_service.local_addr().unwrap();
        let (proxy_address, stop_proxy, proxy_task) =
            spawn_single_data_loss_proxy(client_address, server_address).await;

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
        stream.shutdown().await.unwrap();

        server_task.await.unwrap();
        client_service.shutdown().await.unwrap();
        server_listener.shutdown().await.unwrap();
        server_listener_task.await.unwrap();
        stop_proxy.send(()).unwrap();
        assert!(
            proxy_task.await.unwrap(),
            "proxy did not drop a DATA packet"
        );
    })
    .await
    .expect("lossy uTP stream test timed out");
}
