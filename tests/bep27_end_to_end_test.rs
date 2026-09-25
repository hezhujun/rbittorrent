use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::time::Duration;

use rbittorrent::bencode::BencodeValue;
use rbittorrent::peer::handshake::Handshake;
use rbittorrent::peer::message::PeerMessage;
use rbittorrent::peer::session::SharedPeerListener;
use rbittorrent::task_manager::{TorrentTaskManager, TorrentTaskStatus};
use sha1::{Digest, Sha1};
use tokio::net::{TcpListener, UdpSocket};

const REMOTE_PEER_ID: [u8; 20] = *b"-RB0001-REMOTE-PEER1";

async fn wait_for_file(path: &std::path::Path, expected: &[u8]) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if tokio::fs::read(path).await.ok().as_deref() == Some(expected) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("private torrent download timed out");
}

#[tokio::test]
async fn private_torrent_downloads_only_from_tracker_peer() {
    let piece = b"bep27 private tracker";
    let raw_info = BencodeValue::Dict(BTreeMap::from([
        (
            b"length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"name".to_vec(),
            BencodeValue::String(b"bep27.bin".to_vec()),
        ),
        (
            b"piece length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"pieces".to_vec(),
            BencodeValue::String(Sha1::digest(piece).to_vec()),
        ),
        (b"private".to_vec(), BencodeValue::Integer(1)),
    ]));
    let info_hash: [u8; 20] = Sha1::digest(raw_info.encode()).into();

    let peer_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let peer_port = peer_listener.local_addr().unwrap().port();
    let peer_task = tokio::spawn(async move {
        let (mut stream, _) = peer_listener.accept().await.unwrap();
        let handshake = Handshake::read_from(&mut stream).await.unwrap();
        assert_eq!(handshake.info_hash, info_hash);
        assert!(!handshake.supports_dht());
        Handshake {
            reserved: [0; 8],
            info_hash,
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut stream)
        .await
        .unwrap();
        PeerMessage::Bitfield { bytes: vec![0x80] }
            .write_to(&mut stream)
            .await
            .unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut stream, 1024).await.unwrap(),
            PeerMessage::Interested
        );
        PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut stream, 1024).await.unwrap(),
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
        .write_to(&mut stream)
        .await
        .unwrap();
    });

    let tracker = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let tracker_address = tracker.local_addr().unwrap();
    let (completed_announced, completed_seen) = tokio::sync::oneshot::channel();
    let tracker_task = tokio::spawn(async move {
        let mut completed_announced = Some(completed_announced);
        let connection_id = 0x0102_0304_0506_0708_u64;
        let mut packet = [0; 2048];
        for (expected_event, include_peer) in [(2_u32, true), (1, false), (3, false)] {
            let (length, connect_source) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(length, 16);
            let mut response = [0; 16];
            response[..4].copy_from_slice(&0_u32.to_be_bytes());
            response[4..8].copy_from_slice(&packet[12..16]);
            response[8..].copy_from_slice(&connection_id.to_be_bytes());
            tracker.send_to(&response, connect_source).await.unwrap();
            let (length, source) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(source, connect_source);
            assert_eq!(length, 98);
            assert_eq!(&packet[..8], &connection_id.to_be_bytes());
            assert_eq!(&packet[16..36], &info_hash);
            assert_eq!(&packet[80..84], &expected_event.to_be_bytes());
            let mut response = Vec::with_capacity(if include_peer { 26 } else { 20 });
            response.extend_from_slice(&1_u32.to_be_bytes());
            response.extend_from_slice(&packet[12..16]);
            response.extend_from_slice(&1800_u32.to_be_bytes());
            response.extend_from_slice(&1_u32.to_be_bytes());
            response.extend_from_slice(&0_u32.to_be_bytes());
            if include_peer {
                response.extend_from_slice(&[127, 0, 0, 1]);
                response.extend_from_slice(&peer_port.to_be_bytes());
            }
            tracker.send_to(&response, source).await.unwrap();
            if expected_event == 1 {
                completed_announced.take().unwrap().send(()).unwrap();
            }
        }
    });

    let temp_dir = tempfile::tempdir().unwrap();
    let torrent_path = temp_dir.path().join("bep27.torrent");
    let torrent = BencodeValue::Dict(BTreeMap::from([
        (
            b"announce".to_vec(),
            BencodeValue::String(format!("udp://{tracker_address}/announce").into_bytes()),
        ),
        (b"info".to_vec(), raw_info),
    ]));
    tokio::fs::write(&torrent_path, torrent.encode())
        .await
        .unwrap();
    let download_dir = temp_dir.path().join("downloads");
    let shared_listener =
        SharedPeerListener::bind(Ipv4Addr::LOCALHOST.into(), &[0], Duration::from_secs(1))
            .await
            .unwrap();
    let manager = TorrentTaskManager::with_peer_listener(shared_listener);
    let id = manager
        .start_torrent(
            torrent_path.to_string_lossy().into_owned(),
            download_dir.clone(),
        )
        .await
        .unwrap();

    wait_for_file(&download_dir.join("bep27.bin"), piece).await;
    peer_task.await.unwrap();
    // Payload can be visible before sync/verified/checkpoint and Completed.
    // Wait for the protocol event before explicitly asking for Stopped.
    tokio::time::timeout(Duration::from_secs(10), completed_seen)
        .await
        .expect("private torrent did not announce Completed")
        .unwrap();
    manager.stop(&id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if manager.get(&id).await.map(|task| task.status) == Some(TorrentTaskStatus::Stopped) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("private torrent did not stop");
    tracker_task.await.unwrap();

    let state = manager.shared_state(&id).await.unwrap();
    let state = state.lock().await;
    assert_eq!(state.file_manager.verified_pieces, vec![true]);
    assert_eq!(state.file_manager.left, 0);
}
