use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use rbittorrent::peer::message::PeerMessage;
use rbittorrent::peer::session::PeerSession;
use rbittorrent::peer::state::PeerState;
use rbittorrent::peer::transport::PeerTransport;
use rbittorrent::utp::{
    accept_via_listener, connect_stream_via_listener, registered_session_into_stream,
    spawn_utp_listener,
};
use tokio::io::AsyncReadExt;
use tokio::net::UdpSocket;

const UTP_RECEIVE_WINDOW: u32 = 4096;
const MAX_PEER_MESSAGE_LENGTH: usize = 64;

#[tokio::test]
async fn idle_peer_session_keepalive_round_trips_over_utp() {
    let server = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    let server_address = server.local_addr().unwrap();
    let client = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    let (server_listener, mut incoming, server_listener_task) =
        spawn_utp_listener(Arc::clone(&server));
    let (client_listener, _client_incoming, client_listener_task) =
        spawn_utp_listener(Arc::clone(&client));

    let server_socket = Arc::clone(&server);
    let server_session_listener = server_listener.clone();
    let server_task = tokio::spawn(async move {
        let registered = accept_via_listener(
            &server_socket,
            &server_session_listener,
            &mut incoming,
            UTP_RECEIVE_WINDOW,
        )
        .await
        .unwrap();
        let mut stream = registered_session_into_stream(
            server_socket,
            server_session_listener,
            registered,
            UTP_RECEIVE_WINDOW,
        );

        let mut keepalive = [0xff; 4];
        tokio::time::timeout(Duration::from_secs(1), stream.read_exact(&mut keepalive))
            .await
            .expect("peer session did not send its idle probe over uTP")
            .unwrap();
        assert_eq!(keepalive, [0, 0, 0, 0]);

        PeerMessage::KeepAlive.write_to(&mut stream).await.unwrap();
        PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
        stream
    });

    let stream = connect_stream_via_listener(
        Arc::clone(&client),
        client_listener.clone(),
        server_address,
        UTP_RECEIVE_WINDOW,
    )
    .await
    .unwrap();
    let mut session = PeerSession::new(
        PeerTransport::from(stream),
        PeerState::default(),
        MAX_PEER_MESSAGE_LENGTH,
        Duration::from_millis(20),
    );

    let message = tokio::time::timeout(Duration::from_secs(1), session.receive_next())
        .await
        .expect("peer session did not resume after the uTP keepalive response")
        .unwrap();
    assert_eq!(message, PeerMessage::Unchoke);

    drop(session.into_inner());
    drop(server_task.await.unwrap());
    tokio::task::yield_now().await;
    client_listener.shutdown().await.unwrap();
    server_listener.shutdown().await.unwrap();
    client_listener_task.await.unwrap();
    server_listener_task.await.unwrap();
}
