use std::collections::BTreeMap;
use std::process::Stdio;
use std::time::Duration;

use rbittorrent::bencode::BencodeValue;
use rbittorrent::file_manager::{CachedPeer, FileItem, PeerSource, RuntimeDataManager};
use rbittorrent::peer::extension::ExtendedHandshake;
use rbittorrent::peer::handshake::Handshake;
use rbittorrent::peer::message::PeerMessage;
use rbittorrent::peer::metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID};
use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UdpSocket};
use tokio::process::Command;

// CLI instances share the default listener ports and LSD multicast domain.
// Serialize process fixtures so one test cannot discover another test's peers.
static CLI_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn read_task_state(path: &std::path::Path) -> Option<FileItem> {
    RuntimeDataManager::new(path.to_string_lossy().into_owned())
        .read_file_state(path)
        .await
        .ok()
}

const REMOTE_PEER_ID: [u8; 20] = *b"-RB0001-REMOTE-PEER1";

// Payload visibility and peer-cache persistence are independent async operations.
// Do not kill the CLI until both results required by the test are observable.
async fn wait_for_payload_and_peer_cache(
    output_path: &std::path::Path,
    piece: &[u8],
    cache_path: &std::path::Path,
    cache_matches: impl Fn(&[CachedPeer]) -> bool,
) {
    let mut payload_ready = false;
    let mut last_cache = None;
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            payload_ready = tokio::fs::read(output_path).await.ok().as_deref() == Some(piece);
            last_cache = Some(tokio::fs::read_to_string(cache_path).await);
            let cache_ready = last_cache
                .as_ref()
                .and_then(|result| result.as_ref().ok())
                .and_then(|text| serde_json::from_str::<Vec<CachedPeer>>(text).ok())
                .is_some_and(|cache| cache_matches(&cache));
            if payload_ready && cache_ready {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        result.is_ok(),
        "download/cache readiness timed out: payload_ready={payload_ready}, cache_path={}, last_cache={last_cache:?}",
        cache_path.display()
    );
}

#[tokio::test]
async fn cli_downloads_file_from_x_pe_magnet() {
    let _isolation = CLI_TEST_LOCK.lock().await;
    let piece = b"hello";
    let raw_info = BencodeValue::Dict(BTreeMap::from([
        (
            b"length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"name".to_vec(),
            BencodeValue::String(b"magnet.bin".to_vec()),
        ),
        (
            b"piece length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"pieces".to_vec(),
            BencodeValue::String(Sha1::digest(piece).to_vec()),
        ),
    ]))
    .encode();
    let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
    let peer_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let peer_address = peer_listener.local_addr().unwrap();
    let peer_task = tokio::spawn({
        let raw_info = raw_info.clone();
        async move {
            let (mut metadata_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut metadata_stream).await.unwrap();
            let mut metadata_handshake = Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            };
            metadata_handshake.enable_extension_protocol();
            metadata_handshake
                .write_to(&mut metadata_stream)
                .await
                .unwrap();
            PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                .await
                .unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(raw_info.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut metadata_stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                MetadataMessage::Request { piece: 0 }.encode(7)
            );
            MetadataMessage::Data {
                piece: 0,
                total_size: raw_info.len() as u64,
                block: raw_info,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut metadata_stream)
            .await
            .unwrap();

            let (mut file_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut file_stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut file_stream)
            .await
            .unwrap();
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut file_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut file_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Unchoke
                .write_to(&mut file_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut file_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: piece.len() as u32,
                }
            );
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: piece.to_vec(),
            }
            .write_to(&mut file_stream)
            .await
            .unwrap();
        }
    });
    let download_directory = tempfile::tempdir().unwrap();
    let magnet = format!(
        "magnet:?xt=urn:btih:{}&x.pe={}:{}",
        hex::encode(info_hash),
        peer_address.ip(),
        peer_address.port()
    );

    let mut child = Command::new(env!("CARGO_BIN_EXE_rbittorrent"))
        .kill_on_drop(true)
        .arg(magnet)
        .arg(download_directory.path())
        .arg("--no-dht-bootstrap")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let output_path = download_directory.path().join("magnet.bin");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if tokio::fs::read(&output_path).await.ok().as_deref() == Some(piece) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("CLI magnet download timed out");
    child.kill().await.unwrap();
    child.wait().await.unwrap();
    peer_task.await.unwrap();
    assert_eq!(tokio::fs::read(output_path).await.unwrap(), piece);
}

#[tokio::test]
async fn cli_downloads_magnet_file_from_ipv6_dht_peer() {
    let _isolation = CLI_TEST_LOCK.lock().await;
    use std::net::{Ipv6Addr, SocketAddr};

    use rbittorrent::dht::krpc::{KrpcMessage, NodeWant};

    let piece = b"ipv6";
    let raw_info = BencodeValue::Dict(BTreeMap::from([
        (
            b"length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"name".to_vec(),
            BencodeValue::String(b"ipv6-dht.bin".to_vec()),
        ),
        (
            b"piece length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"pieces".to_vec(),
            BencodeValue::String(Sha1::digest(piece).to_vec()),
        ),
    ]))
    .encode();
    let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();

    let peer_listener = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let SocketAddr::V6(peer_address) = peer_listener.local_addr().unwrap() else {
        unreachable!();
    };
    let peer_task = tokio::spawn({
        let raw_info = raw_info.clone();
        async move {
            let (mut metadata_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut metadata_stream).await.unwrap();
            let mut metadata_handshake = Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            };
            metadata_handshake.enable_extension_protocol();
            metadata_handshake
                .write_to(&mut metadata_stream)
                .await
                .unwrap();
            PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                .await
                .unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(raw_info.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut metadata_stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                MetadataMessage::Request { piece: 0 }.encode(7)
            );
            MetadataMessage::Data {
                piece: 0,
                total_size: raw_info.len() as u64,
                block: raw_info,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut metadata_stream)
            .await
            .unwrap();

            let (mut file_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut file_stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut file_stream)
            .await
            .unwrap();
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut file_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut file_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Unchoke
                .write_to(&mut file_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut file_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: piece.len() as u32,
                }
            );
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: piece.to_vec(),
            }
            .write_to(&mut file_stream)
            .await
            .unwrap();
        }
    });

    let dht_server = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let SocketAddr::V6(dht_address) = dht_server.local_addr().unwrap() else {
        unreachable!();
    };
    let dht_node_id = [9; 20];
    let dht_task = tokio::spawn(async move {
        let mut buffer = [0; 2048];
        let (size, source) = dht_server.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..size]).unwrap();
        assert!(matches!(
            &query,
            KrpcMessage::GetPeersQuery {
                info_hash: query_hash,
                want: Some(NodeWant::IPV6),
                ..
            } if *query_hash == info_hash
        ));
        dht_server
            .send_to(
                &KrpcMessage::GetPeersResponseValues {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: dht_node_id,
                    token: b"token6".to_vec(),
                    values: Vec::new(),
                    values6: vec![peer_address],
                }
                .encode()
                .unwrap(),
                source,
            )
            .await
            .unwrap();
        let (size, source) =
            tokio::time::timeout(Duration::from_secs(2), dht_server.recv_from(&mut buffer))
                .await
                .expect("direct IPv6 DHT runtime must announce after discovery")
                .unwrap();
        let announce = KrpcMessage::decode(&buffer[..size]).unwrap();
        assert!(matches!(
            &announce,
            KrpcMessage::AnnouncePeerQuery {
                info_hash: query_hash,
                port,
                implied_port: false,
                token,
                ..
            } if *query_hash == info_hash && *port > 0 && token == b"token6"
        ));
        dht_server
            .send_to(
                &KrpcMessage::announce_peer_response(
                    announce.transaction_id().to_vec(),
                    dht_node_id,
                )
                .encode()
                .unwrap(),
                source,
            )
            .await
            .unwrap();
    });

    let download_directory = tempfile::tempdir().unwrap();
    let magnet = format!("magnet:?xt=urn:btih:{}", hex::encode(info_hash));
    let seed6 = format!("{}@{}", hex::encode(dht_node_id), dht_address);
    let mut child = Command::new(env!("CARGO_BIN_EXE_rbittorrent"))
        .kill_on_drop(true)
        .arg(magnet)
        .arg(download_directory.path())
        .arg("--no-dht-bootstrap")
        .arg("--dht-seed6")
        .arg(seed6)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let output_path = download_directory.path().join("ipv6-dht.bin");
    let peer_cache_path = download_directory
        .path()
        .join(".rbittorrent")
        .join(format!("{}.peers.json", hex::encode(info_hash)));
    wait_for_payload_and_peer_cache(&output_path, piece, &peer_cache_path, |cached| {
        cached.iter().any(|cached| {
            cached.peer.ip == peer_address.ip().to_string()
                && cached.peer.port == peer_address.port()
                && cached.peer.peer_id == Some(REMOTE_PEER_ID)
                && cached.source == PeerSource::Dht
                && cached.last_successful_at.is_some()
        })
    })
    .await;

    child.kill().await.unwrap();
    child.wait().await.unwrap();
    dht_task.await.unwrap();
    peer_task.await.unwrap();
    assert_eq!(tokio::fs::read(output_path).await.unwrap(), piece);
    let cached: Vec<CachedPeer> =
        serde_json::from_slice(&tokio::fs::read(peer_cache_path).await.unwrap()).unwrap();
    assert!(cached.iter().any(|cached| {
        cached.peer.ip == Ipv6Addr::LOCALHOST.to_string()
            && cached.peer.port == peer_address.port()
            && cached.peer.peer_id == Some(REMOTE_PEER_ID)
            && cached.source == PeerSource::Dht
            && cached.last_successful_at.is_some()
    }));
}

#[tokio::test]
async fn cli_downloads_magnet_file_from_http_tracker_ipv6_peer() {
    let _isolation = CLI_TEST_LOCK.lock().await;
    use std::net::{Ipv6Addr, SocketAddr};

    let piece = b"world";
    let raw_info = BencodeValue::Dict(BTreeMap::from([
        (
            b"length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"name".to_vec(),
            BencodeValue::String(b"tracker-magnet.bin".to_vec()),
        ),
        (
            b"piece length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"pieces".to_vec(),
            BencodeValue::String(Sha1::digest(piece).to_vec()),
        ),
    ]))
    .encode();
    let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
    let peer_listener = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
    let SocketAddr::V6(peer_address) = peer_listener.local_addr().unwrap() else {
        unreachable!();
    };
    let tracker_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let tracker_address = tracker_listener.local_addr().unwrap();

    let tracker_task = tokio::spawn(async move {
        let (mut stream, _) = tracker_listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buffer = [0; 1024];
        loop {
            let length = stream.read(&mut buffer).await.unwrap();
            if length == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..length]);
            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        let request = String::from_utf8_lossy(&request);
        assert!(request.contains("event=started"));
        assert!(request.contains("left=1"));
        let body = [
            b"d8:intervali1800e5:peers0:6:peers618:".as_slice(),
            &peer_address.ip().octets(),
            &peer_address.port().to_be_bytes(),
            b"e",
        ]
        .concat();
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(headers.as_bytes()).await.unwrap();
        stream.write_all(&body).await.unwrap();
    });
    let peer_task = tokio::spawn({
        let raw_info = raw_info.clone();
        async move {
            let (mut metadata_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut metadata_stream).await.unwrap();
            let mut metadata_handshake = Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            };
            metadata_handshake.enable_extension_protocol();
            metadata_handshake
                .write_to(&mut metadata_stream)
                .await
                .unwrap();
            PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                .await
                .unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(raw_info.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut metadata_stream)
            .await
            .unwrap();
            PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                .await
                .unwrap();
            MetadataMessage::Data {
                piece: 0,
                total_size: raw_info.len() as u64,
                block: raw_info,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut metadata_stream)
            .await
            .unwrap();

            let (mut file_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut file_stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut file_stream)
            .await
            .unwrap();
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut file_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut file_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Unchoke
                .write_to(&mut file_stream)
                .await
                .unwrap();
            PeerMessage::read_from(&mut file_stream, 1024 * 1024)
                .await
                .unwrap();
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: piece.to_vec(),
            }
            .write_to(&mut file_stream)
            .await
            .unwrap();
        }
    });
    let download_directory = tempfile::tempdir().unwrap();
    let tracker_url = format!("http://{tracker_address}/announce");
    let magnet = format!(
        "magnet:?xt=urn:btih:{}&tr={}",
        hex::encode(info_hash),
        urlencoding::encode(&tracker_url)
    );
    let mut child = Command::new(env!("CARGO_BIN_EXE_rbittorrent"))
        .kill_on_drop(true)
        .arg(magnet)
        .arg(download_directory.path())
        .arg("--no-dht-bootstrap")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let output_path = download_directory.path().join("tracker-magnet.bin");

    let peer_cache_path = download_directory
        .path()
        .join(".rbittorrent")
        .join(format!("{}.peers.json", hex::encode(info_hash)));
    wait_for_payload_and_peer_cache(&output_path, piece, &peer_cache_path, |cached| {
        cached.len() == 1
            && cached.iter().any(|cached| {
                cached.peer.ip == peer_address.ip().to_string()
                    && cached.peer.port == peer_address.port()
                    && cached.peer.peer_id == Some(REMOTE_PEER_ID)
                    && cached.source == PeerSource::Tracker
                    && cached.last_successful_at.is_some()
            })
    })
    .await;

    child.kill().await.unwrap();
    child.wait().await.unwrap();
    tracker_task.await.unwrap();
    peer_task.await.unwrap();
    assert_eq!(tokio::fs::read(output_path).await.unwrap(), piece);
    let cached: Vec<CachedPeer> =
        serde_json::from_slice(&tokio::fs::read(peer_cache_path).await.unwrap()).unwrap();
    assert_eq!(cached.len(), 1);
    assert_eq!(cached[0].peer.ip, peer_address.ip().to_string());
    assert_eq!(cached[0].peer.port, peer_address.port());
    assert_eq!(cached[0].peer.peer_id, Some(REMOTE_PEER_ID));
    assert_eq!(cached[0].source, PeerSource::Tracker);
    assert!(cached[0].last_successful_at.is_some());
}

#[tokio::test]
async fn cli_resumes_magnet_download_on_second_start_from_cached_peer() {
    let _isolation = CLI_TEST_LOCK.lock().await;
    let pieces: [&[u8]; 2] = [b"hello", b"world"];
    let piece_hashes = pieces
        .iter()
        .flat_map(|piece| Sha1::digest(piece).to_vec())
        .collect();
    let raw_info = BencodeValue::Dict(BTreeMap::from([
        (
            b"length".to_vec(),
            BencodeValue::Integer(pieces.iter().map(|piece| piece.len()).sum::<usize>() as i64),
        ),
        (
            b"name".to_vec(),
            BencodeValue::String(b"resume-magnet.bin".to_vec()),
        ),
        (
            b"piece length".to_vec(),
            BencodeValue::Integer(pieces[0].len() as i64),
        ),
        (b"pieces".to_vec(), BencodeValue::String(piece_hashes)),
    ]))
    .encode();
    let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
    let peer_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let peer_address = peer_listener.local_addr().unwrap();
    let (first_piece_announced, first_piece_announced_rx) = tokio::sync::oneshot::channel::<()>();
    let peer_task = tokio::spawn({
        let raw_info = raw_info.clone();
        async move {
            let (mut metadata_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut metadata_stream).await.unwrap();
            let mut metadata_handshake = Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            };
            metadata_handshake.enable_extension_protocol();
            metadata_handshake
                .write_to(&mut metadata_stream)
                .await
                .unwrap();
            PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                .await
                .unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(raw_info.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut metadata_stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                MetadataMessage::Request { piece: 0 }.encode(7)
            );
            MetadataMessage::Data {
                piece: 0,
                total_size: raw_info.len() as u64,
                block: raw_info,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut metadata_stream)
            .await
            .unwrap();

            let (mut first_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut first_stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut first_stream)
            .await
            .unwrap();
            PeerMessage::Bitfield { bytes: vec![0xc0] }
                .write_to(&mut first_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut first_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Unchoke
                .write_to(&mut first_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut first_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: pieces[0].len() as u32,
                }
            );
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: pieces[0].to_vec(),
            }
            .write_to(&mut first_stream)
            .await
            .unwrap();
            let mut next = PeerMessage::read_from(&mut first_stream, 1024 * 1024)
                .await
                .unwrap();
            // Two-piece pipelining may request the next piece before Have.
            // Leave it unanswered to exercise partial-download restart.
            if next
                == (PeerMessage::Request {
                    piece_index: 1,
                    begin: 0,
                    length: pieces[1].len() as u32,
                })
            {
                next = PeerMessage::read_from(&mut first_stream, 1024 * 1024)
                    .await
                    .unwrap();
            }
            assert_eq!(next, PeerMessage::Have { piece_index: 0 });
            first_piece_announced.send(()).unwrap();
            drop(first_stream);

            let (mut second_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut second_stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut second_stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut second_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Bitfield { bytes: vec![0x80] }
            );
            PeerMessage::Bitfield { bytes: vec![0xc0] }
                .write_to(&mut second_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut second_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Unchoke
                .write_to(&mut second_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut second_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Request {
                    piece_index: 1,
                    begin: 0,
                    length: pieces[1].len() as u32,
                }
            );
            PeerMessage::Piece {
                piece_index: 1,
                begin: 0,
                block: pieces[1].to_vec(),
            }
            .write_to(&mut second_stream)
            .await
            .unwrap();
        }
    });
    let download_directory = tempfile::tempdir().unwrap();
    let first_magnet = format!(
        "magnet:?xt=urn:btih:{}&x.pe={}:{}",
        hex::encode(info_hash),
        peer_address.ip(),
        peer_address.port()
    );
    let mut first_child = Command::new(env!("CARGO_BIN_EXE_rbittorrent"))
        .kill_on_drop(true)
        .arg(first_magnet)
        .arg(download_directory.path())
        .arg("--no-dht-bootstrap")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let task_state_path = download_directory
        .path()
        .join("resume-magnet.bin.rbittorrent");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(file) = read_task_state(&task_state_path).await
                && file.verified_pieces == vec![true, false]
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("first CLI run did not persist its completed piece");
    tokio::time::timeout(Duration::from_secs(2), first_piece_announced_rx)
        .await
        .expect("first CLI run did not announce its persisted piece")
        .unwrap();
    first_child.kill().await.unwrap();
    first_child.wait().await.unwrap();

    let cached_only_magnet = format!("magnet:?xt=urn:btih:{}", hex::encode(info_hash));
    let mut second_child = Command::new(env!("CARGO_BIN_EXE_rbittorrent"))
        .kill_on_drop(true)
        .arg(cached_only_magnet)
        .arg(download_directory.path())
        .arg("--no-dht-bootstrap")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let output_path = download_directory.path().join("resume-magnet.bin");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let output_completed =
                tokio::fs::read(&output_path).await.ok().as_deref() == Some(b"helloworld");
            let state_completed = read_task_state(&task_state_path).await.is_some_and(|file| {
                file.verified_pieces == vec![true, true] && file.downloaded == 10 && file.left == 0
            });
            if output_completed && state_completed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("second CLI run did not finish the resumed download");
    second_child.kill().await.unwrap();
    second_child.wait().await.unwrap();
    peer_task.await.unwrap();

    let restored = read_task_state(&task_state_path).await.unwrap();
    assert_eq!(restored.verified_pieces, vec![true, true]);
    assert_eq!(restored.downloaded, 10);
    assert_eq!(restored.left, 0);
}

#[tokio::test]
async fn cli_selects_magnet_files_then_adds_selection_on_second_start() {
    let _isolation = CLI_TEST_LOCK.lock().await;
    let pieces: [&[u8]; 2] = [b"first", b"other"];
    let piece_hashes = pieces
        .iter()
        .flat_map(|piece| Sha1::digest(piece).to_vec())
        .collect();
    let files = BencodeValue::List(vec![
        BencodeValue::Dict(BTreeMap::from([
            (b"length".to_vec(), BencodeValue::Integer(5)),
            (
                b"path".to_vec(),
                BencodeValue::List(vec![BencodeValue::String(b"first.bin".to_vec())]),
            ),
        ])),
        BencodeValue::Dict(BTreeMap::from([
            (b"length".to_vec(), BencodeValue::Integer(5)),
            (
                b"path".to_vec(),
                BencodeValue::List(vec![BencodeValue::String(b"second.bin".to_vec())]),
            ),
        ])),
    ]);
    let raw_info = BencodeValue::Dict(BTreeMap::from([
        (b"files".to_vec(), files),
        (
            b"name".to_vec(),
            BencodeValue::String(b"bep53-bundle".to_vec()),
        ),
        (b"piece length".to_vec(), BencodeValue::Integer(5)),
        (b"pieces".to_vec(), BencodeValue::String(piece_hashes)),
    ]))
    .encode();
    let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
    let peer_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let peer_address = peer_listener.local_addr().unwrap();
    let (first_session_finished, first_session_finished_receiver) = tokio::sync::oneshot::channel();
    let peer_task = tokio::spawn({
        let raw_info = raw_info.clone();
        async move {
            let (mut metadata_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut metadata_stream).await.unwrap();
            let mut handshake = Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            };
            handshake.enable_extension_protocol();
            handshake.write_to(&mut metadata_stream).await.unwrap();
            PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                .await
                .unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(raw_info.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut metadata_stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                MetadataMessage::Request { piece: 0 }.encode(7)
            );
            MetadataMessage::Data {
                piece: 0,
                total_size: raw_info.len() as u64,
                block: raw_info,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut metadata_stream)
            .await
            .unwrap();

            let (mut first_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut first_stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut first_stream)
            .await
            .unwrap();
            PeerMessage::Bitfield { bytes: vec![0xc0] }
                .write_to(&mut first_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut first_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Unchoke
                .write_to(&mut first_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut first_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: 5,
                }
            );
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: pieces[0].to_vec(),
            }
            .write_to(&mut first_stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut first_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            drop(first_stream);
            first_session_finished.send(()).unwrap();

            let (mut second_stream, _) = peer_listener.accept().await.unwrap();
            Handshake::read_from(&mut second_stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut second_stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut second_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Bitfield { bytes: vec![0x80] }
            );
            PeerMessage::Bitfield { bytes: vec![0xc0] }
                .write_to(&mut second_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut second_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Unchoke
                .write_to(&mut second_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut second_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Request {
                    piece_index: 1,
                    begin: 0,
                    length: 5,
                }
            );
            PeerMessage::Piece {
                piece_index: 1,
                begin: 0,
                block: pieces[1].to_vec(),
            }
            .write_to(&mut second_stream)
            .await
            .unwrap();
        }
    });
    let download_directory = tempfile::tempdir().unwrap();
    let first_magnet = format!(
        "magnet:?xt=urn:btih:{}&x.pe={}:{}&so=0",
        hex::encode(info_hash),
        peer_address.ip(),
        peer_address.port()
    );
    let mut first_child = Command::new(env!("CARGO_BIN_EXE_rbittorrent"))
        .kill_on_drop(true)
        .arg(first_magnet)
        .arg(download_directory.path())
        .arg("--no-dht-bootstrap")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let task_state_path = download_directory.path().join("bep53-bundle.rbittorrent");
    let first_path = download_directory
        .path()
        .join("bep53-bundle")
        .join("first.bin");
    let second_path = download_directory
        .path()
        .join("bep53-bundle")
        .join("second.bin");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(file) = read_task_state(&task_state_path).await
                && file.selected_pieces == vec![true, false]
                && file.verified_pieces == vec![true, false]
                && file.left == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("first BEP 53 CLI run did not finish selected file");
    assert_eq!(tokio::fs::read(&first_path).await.unwrap(), pieces[0]);
    assert!(!second_path.exists());
    tokio::time::timeout(Duration::from_secs(2), first_session_finished_receiver)
        .await
        .expect("peer did not finish the first BEP 53 session")
        .unwrap();
    first_child.kill().await.unwrap();
    first_child.wait().await.unwrap();

    let second_magnet = format!("magnet:?xt=urn:btih:{}&so=1", hex::encode(info_hash));
    let mut second_child = Command::new(env!("CARGO_BIN_EXE_rbittorrent"))
        .kill_on_drop(true)
        .arg(second_magnet)
        .arg(download_directory.path())
        .arg("--no-dht-bootstrap")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let output_completed =
                tokio::fs::read(&second_path).await.ok().as_deref() == Some(pieces[1]);
            let state_completed = read_task_state(&task_state_path).await.is_some_and(|file| {
                file.selected_pieces == vec![true, true]
                    && file.verified_pieces == vec![true, true]
                    && file.left == 0
            });
            if output_completed && state_completed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("second BEP 53 CLI run did not finish added selection");
    second_child.kill().await.unwrap();
    second_child.wait().await.unwrap();
    peer_task.await.unwrap();

    let restored = read_task_state(&task_state_path).await.unwrap();
    assert_eq!(restored.selected_pieces, vec![true, true]);
    assert_eq!(restored.verified_pieces, vec![true, true]);
    assert_eq!(restored.left, 0);
    assert_eq!(tokio::fs::read(first_path).await.unwrap(), pieces[0]);
    assert_eq!(tokio::fs::read(second_path).await.unwrap(), pieces[1]);
}
