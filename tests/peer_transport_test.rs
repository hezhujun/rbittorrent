use std::time::Duration;
use std::{net::Ipv4Addr, net::Ipv6Addr, sync::Arc};

use rbittorrent::peer::message::PeerMessage;
use rbittorrent::peer::session::PeerSession;
use rbittorrent::peer::state::PeerState;
use rbittorrent::peer::transport::{OutboundPeerConnector, PeerTransport, SharedUtpService};
use rbittorrent::utp::{accept_via_listener, registered_session_into_stream, spawn_utp_listener};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};

fn assert_scheduler_transport<T>()
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
}

#[test]
fn peer_transport_satisfies_scheduler_bounds() {
    assert_scheduler_transport::<PeerTransport>();
}

#[tokio::test]
async fn tcp_peer_transport_runs_the_shared_peer_session() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
    });
    let stream = TcpStream::connect(address).await.unwrap();
    let mut session = PeerSession::new(
        PeerTransport::from(stream),
        PeerState::default(),
        64,
        Duration::from_secs(1),
    );

    assert_eq!(session.receive_next().await.unwrap(), PeerMessage::Unchoke);
    peer.await.unwrap();
}

#[tokio::test]
async fn utp_only_connector_returns_utp_peer_transport() {
    let server = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    let server_address = server.local_addr().unwrap();
    let (server_listener, mut incoming, server_listener_task) =
        spawn_utp_listener(Arc::clone(&server));
    let server_socket = Arc::clone(&server);
    let server_session_listener = server_listener.clone();
    let server_task = tokio::spawn(async move {
        let registered = accept_via_listener(
            &server_socket,
            &server_session_listener,
            &mut incoming,
            4096,
        )
        .await
        .unwrap();
        registered_session_into_stream(server_socket, server_session_listener, registered, 4096)
    });
    let client_service = SharedUtpService::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let connector = OutboundPeerConnector::utp_only(client_service.clone(), 4096);

    let transport = connector
        .connect(server_address, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(matches!(transport, PeerTransport::Utp(_)));

    drop(transport);
    drop(server_task.await.unwrap());
    tokio::task::yield_now().await;
    client_service.shutdown().await.unwrap();
    server_listener.shutdown().await.unwrap();
    server_listener_task.await.unwrap();
}

#[tokio::test]
async fn utp_only_connector_transfers_a_byte_stream_over_ipv6_loopback() {
    let server = Arc::new(UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap());
    let server_address = server.local_addr().unwrap();
    let (server_listener, mut incoming, server_listener_task) =
        spawn_utp_listener(Arc::clone(&server));
    let server_socket = Arc::clone(&server);
    let server_session_listener = server_listener.clone();
    let server_task = tokio::spawn(async move {
        let registered = accept_via_listener(
            &server_socket,
            &server_session_listener,
            &mut incoming,
            4096,
        )
        .await
        .unwrap();
        let mut stream = registered_session_into_stream(
            server_socket,
            server_session_listener,
            registered,
            4096,
        );
        let mut request = [0_u8; 4];
        stream.read_exact(&mut request).await.unwrap();
        assert_eq!(&request, b"ping");
        stream.write_all(b"pong").await.unwrap();
        stream.shutdown().await.unwrap();
    });
    let client_service = SharedUtpService::bind((Ipv6Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let connector = OutboundPeerConnector::utp_only(client_service.clone(), 4096);

    let mut transport = connector
        .connect(server_address, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(matches!(transport, PeerTransport::Utp(_)));
    transport.write_all(b"ping").await.unwrap();
    let mut response = [0_u8; 4];
    transport.read_exact(&mut response).await.unwrap();
    assert_eq!(&response, b"pong");
    transport.shutdown().await.unwrap();

    server_task.await.unwrap();
    client_service.shutdown().await.unwrap();
    server_listener.shutdown().await.unwrap();
    server_listener_task.await.unwrap();
}

#[tokio::test]
async fn utp_then_tcp_connector_falls_back_after_utp_timeout() {
    let tcp_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let remote = tcp_listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (mut stream, _) = tcp_listener.accept().await.unwrap();
        PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
    });
    let client_service = SharedUtpService::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let connector = OutboundPeerConnector::utp_then_tcp(client_service.clone(), 4096);

    let transport = connector
        .connect(remote, Duration::from_millis(20))
        .await
        .unwrap();
    assert!(matches!(transport, PeerTransport::Tcp(_)));
    let mut session = PeerSession::new(transport, PeerState::default(), 64, Duration::from_secs(1));
    assert_eq!(session.receive_next().await.unwrap(), PeerMessage::Unchoke);

    peer.await.unwrap();
    drop(session);
    client_service.shutdown().await.unwrap();
}

#[tokio::test]
async fn utp_then_tcp_does_not_spend_the_full_connection_timeout_on_utp_probe() {
    let tcp_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let remote = tcp_listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (stream, _) = tcp_listener.accept().await.unwrap();
        drop(stream);
    });
    let client_service = SharedUtpService::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let connector = OutboundPeerConnector::utp_then_tcp(client_service.clone(), 4096);

    let transport = tokio::time::timeout(
        Duration::from_secs(2),
        connector.connect(remote, Duration::from_secs(10)),
    )
    .await
    .expect("TCP fallback should not wait for the full uTP connection timeout")
    .unwrap();
    assert!(matches!(transport, PeerTransport::Tcp(_)));

    drop(transport);
    peer.await.unwrap();
    client_service.shutdown().await.unwrap();
}

#[tokio::test]
async fn one_shared_utp_service_connects_two_peers_concurrently() {
    let server_a = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    let server_b = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    let address_a = server_a.local_addr().unwrap();
    let address_b = server_b.local_addr().unwrap();
    let (listener_a, mut incoming_a, listener_task_a) = spawn_utp_listener(Arc::clone(&server_a));
    let (listener_b, mut incoming_b, listener_task_b) = spawn_utp_listener(Arc::clone(&server_b));
    let accept_a = {
        let socket = Arc::clone(&server_a);
        let listener = listener_a.clone();
        tokio::spawn(async move {
            let registered = accept_via_listener(&socket, &listener, &mut incoming_a, 4096)
                .await
                .unwrap();
            registered_session_into_stream(socket, listener, registered, 4096)
        })
    };
    let accept_b = {
        let socket = Arc::clone(&server_b);
        let listener = listener_b.clone();
        tokio::spawn(async move {
            let registered = accept_via_listener(&socket, &listener, &mut incoming_b, 4096)
                .await
                .unwrap();
            registered_session_into_stream(socket, listener, registered, 4096)
        })
    };
    let client_service = SharedUtpService::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let connector = OutboundPeerConnector::utp_only(client_service.clone(), 4096);

    let (transport_a, transport_b) = tokio::join!(
        connector.connect(address_a, Duration::from_secs(1)),
        connector.connect(address_b, Duration::from_secs(1)),
    );
    let transport_a = transport_a.unwrap();
    let transport_b = transport_b.unwrap();
    assert!(matches!(transport_a, PeerTransport::Utp(_)));
    assert!(matches!(transport_b, PeerTransport::Utp(_)));

    drop(transport_a);
    drop(transport_b);
    drop(accept_a.await.unwrap());
    drop(accept_b.await.unwrap());
    tokio::task::yield_now().await;
    client_service.shutdown().await.unwrap();
    listener_a.shutdown().await.unwrap();
    listener_b.shutdown().await.unwrap();
    listener_task_a.await.unwrap();
    listener_task_b.await.unwrap();
}
