use rbittorrent::peer::transport::bind_peer_services_on_same_port;
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};
use tokio::net::{TcpListener, UdpSocket};

#[tokio::test]
async fn udp_occupied_candidate_falls_back_and_releases_tcp_for_both_families() {
    for ip in [
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(Ipv6Addr::LOCALHOST),
    ] {
        let occupied = UdpSocket::bind((ip, 0)).await.unwrap();
        let port = occupied.local_addr().unwrap().port();
        let (tcp, udp) =
            bind_peer_services_on_same_port(ip, &[port, 0], Duration::from_secs(1), 1024)
                .await
                .unwrap();
        assert_ne!(tcp.local_addr().unwrap().port(), port);
        assert_eq!(tcp.local_addr().unwrap(), udp.local_addr().unwrap());
        let released = TcpListener::bind((ip, port)).await.unwrap();
        drop(released);
    }
}

#[tokio::test]
async fn fixed_udp_conflict_reports_protocol_address_and_leaves_no_tcp_listener() {
    let occupied = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = occupied.local_addr().unwrap();
    let error = match bind_peer_services_on_same_port(
        address.ip(),
        &[address.port()],
        Duration::from_secs(1),
        1024,
    )
    .await
    {
        Ok(_) => panic!("occupied fixed UDP port must fail"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
    assert!(error.to_string().contains("UDP"));
    assert!(error.to_string().contains(&address.to_string()));
    TcpListener::bind(address).await.unwrap();
}

#[tokio::test]
async fn concurrent_pairs_keep_matching_distinct_ports() {
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = occupied.local_addr().unwrap().port();
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..16 {
        tasks.spawn(async move {
            bind_peer_services_on_same_port(
                Ipv4Addr::LOCALHOST.into(),
                &[port, 0],
                Duration::from_secs(1),
                1024,
            )
            .await
            .unwrap()
        });
    }
    let mut services = Vec::new();
    let mut addresses = std::collections::HashSet::<SocketAddr>::new();
    while let Some(result) = tasks.join_next().await {
        let (tcp, udp) = result.unwrap();
        assert_eq!(tcp.local_addr().unwrap(), udp.local_addr().unwrap());
        assert!(addresses.insert(tcp.local_addr().unwrap()));
        services.push((tcp, udp));
    }
    assert_eq!(services.len(), 16);
}

#[tokio::test]
async fn preparation_preserves_explicitly_different_tcp_and_udp_ports() {
    use rbittorrent::{
        peer::{session::SharedPeerListener, transport::SharedUtpService},
        torrent_runner::prepare_torrent_with_dht_handle_and_services,
    };
    use sha1::{Digest, Sha1};
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("test.torrent");
    let mut bytes = b"d8:announce27:http://127.0.0.1:1/announce4:infod6:lengthi1e4:name4:test12:piece lengthi1e6:pieces20:".to_vec();
    bytes.extend_from_slice(&Sha1::digest(b"x"));
    bytes.extend_from_slice(b"ee");
    tokio::fs::write(&source, bytes).await.unwrap();
    let tcp = SharedPeerListener::bind(Ipv4Addr::LOCALHOST.into(), &[0], Duration::from_secs(1))
        .await
        .unwrap();
    let tcp_address = tcp.local_addr().unwrap();
    // Reserve the same numerical UDP port to ensure the independently selected port differs.
    let occupied = UdpSocket::bind(tcp_address).await.unwrap();
    let udp = SharedUtpService::bind("127.0.0.1:0").await.unwrap();
    let udp_address = udp.local_addr().unwrap();
    assert_ne!(tcp_address.port(), udp_address.port());
    let prepared = prepare_torrent_with_dht_handle_and_services(
        source.to_string_lossy().into_owned(),
        root.path().join("download"),
        None,
        tcp,
        None,
        Some(udp),
    )
    .await
    .unwrap();
    assert_eq!(prepared.listener_address, tcp_address);
    assert_eq!(
        prepared.input.outbound_connector.utp_local_addr(),
        Some(udp_address)
    );
    drop(occupied);
}
