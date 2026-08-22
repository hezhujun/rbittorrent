use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use rbittorrent::peer::transport::{OutboundPeerConnector, SharedUtpService};
use rbittorrent::utp::{accept_via_listener, registered_session_into_stream, spawn_utp_listener};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;

const RECEIVE_WINDOW: u32 = 1024 * 1024;
const PAYLOAD_LENGTH: usize = 1024 * 1024;

fn deterministic_payload(seed: u8) -> Vec<u8> {
    (0..PAYLOAD_LENGTH)
        .map(|index| seed.wrapping_add((index % 251) as u8))
        .collect()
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
