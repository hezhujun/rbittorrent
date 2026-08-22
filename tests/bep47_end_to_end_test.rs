#![cfg(unix)]

use std::time::Duration;

use once_cell::sync::OnceCell;
use rbittorrent::file_manager::{FileDownloadStatus, FileItem, FileManager};
use rbittorrent::metainfo::{
    Metainfo, MetainfoContent, MetainfoDirectoryFileInfo, MetainfoDirectoryInfo, MetainfoFile,
    MetainfoFileAttributes,
};
use rbittorrent::peer::download::PieceDownloadPlan;
use rbittorrent::peer::handshake::Handshake;
use rbittorrent::peer::message::PeerMessage;
use rbittorrent::peer::session::{connect_to_peer, download_piece, exchange_handshake_and_unchoke};
use rbittorrent::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use rbittorrent::tracker::response::TrackerResponse;
use rbittorrent::tracker::tracker_manager::TrackerManager;
use sha1::{Digest, Sha1};
use tokio::net::{TcpListener, UdpSocket};

const INFO_HASH: [u8; 20] = [0x47; 20];
const LOCAL_PEER_ID: [u8; 20] = *b"-RB0001-LOCAL--PEER1";
const REMOTE_PEER_ID: [u8; 20] = *b"-RB0001-REMOTE-PEER1";

#[tokio::test]
async fn bep47_download_skips_padding_and_materializes_attributes() {
    use std::os::unix::fs::PermissionsExt;

    let piece_length = 32 * 1024_u32;
    let mut first_piece = vec![b'x'];
    first_piece.resize(piece_length as usize, 0);
    let second_piece = b"y";
    let executable = MetainfoFileAttributes {
        executable: true,
        ..MetainfoFileAttributes::default()
    };
    let padding = MetainfoFileAttributes {
        padding: true,
        ..MetainfoFileAttributes::default()
    };
    let symlink = MetainfoFileAttributes {
        symlink: true,
        ..MetainfoFileAttributes::default()
    };

    let temp_dir = tempfile::tempdir().unwrap();
    let mut file = FileItem {
        id: "bep47-end-to-end".to_string(),
        metainfo: Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "bundle".to_string(),
                piece_length: i64::from(piece_length),
                pieces: vec![
                    Sha1::digest(&first_piece).into(),
                    Sha1::digest(second_piece).into(),
                ],
                file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                    files: vec![
                        MetainfoDirectoryFileInfo {
                            length: 1,
                            path: vec!["x.bin".to_string()],
                            attributes: executable,
                            sha1: Some(Sha1::digest(b"x").into()),
                            symlink_path: None,
                        },
                        MetainfoDirectoryFileInfo {
                            length: u64::from(piece_length - 1),
                            path: Vec::new(),
                            attributes: padding,
                            sha1: None,
                            symlink_path: None,
                        },
                        MetainfoDirectoryFileInfo {
                            length: 1,
                            path: vec!["y.bin".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
                        },
                        MetainfoDirectoryFileInfo {
                            length: 0,
                            path: vec!["links".to_string(), "x".to_string()],
                            attributes: symlink,
                            sha1: None,
                            symlink_path: Some(vec!["x.bin".to_string()]),
                        },
                    ],
                }),
            },
        },
        metainfo_file_path: None,
        dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size: u64::from(piece_length) + 1,
        downloaded: 0,
        uploaded: 0,
        left: u64::from(piece_length) + 1,
        selected_pieces: vec![true; 2],
        finished_pieces: vec![false; 2],
        verified_pieces: vec![false; 2],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    };

    let peer_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let peer_port = peer_listener.local_addr().unwrap().port();
    let tracker_socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
    file.metainfo.announce = format!("udp://{}/announce", tracker_socket.local_addr().unwrap());

    let tracker_task = tokio::spawn(async move {
        let mut packet = [0_u8; 98];
        let (_, client) = tracker_socket.recv_from(&mut packet).await.unwrap();
        let connection_id = 0x0102_0304_0506_0708_u64;
        let mut response = [0_u8; 16];
        response[4..8].copy_from_slice(&packet[12..16]);
        response[8..].copy_from_slice(&connection_id.to_be_bytes());
        tracker_socket.send_to(&response, client).await.unwrap();

        let (_, client) = tracker_socket.recv_from(&mut packet).await.unwrap();
        let mut response = Vec::with_capacity(26);
        response.extend_from_slice(&1_u32.to_be_bytes());
        response.extend_from_slice(&packet[12..16]);
        response.extend_from_slice(&1800_u32.to_be_bytes());
        response.extend_from_slice(&1_u32.to_be_bytes());
        response.extend_from_slice(&0_u32.to_be_bytes());
        response.extend_from_slice(&[127, 0, 0, 1]);
        response.extend_from_slice(&peer_port.to_be_bytes());
        tracker_socket.send_to(&response, client).await.unwrap();
    });

    let peer_task = tokio::spawn(async move {
        let (mut stream, _) = peer_listener.accept().await.unwrap();
        Handshake::read_from(&mut stream).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut stream)
        .await
        .unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut stream, 64).await.unwrap(),
            PeerMessage::Interested
        );
        PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();

        assert_eq!(
            PeerMessage::read_from(&mut stream, 64 * 1024)
                .await
                .unwrap(),
            PeerMessage::Request {
                piece_index: 0,
                begin: 0,
                length: 16 * 1024,
            }
        );
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: first_piece[..16 * 1024].to_vec(),
        }
        .write_to(&mut stream)
        .await
        .unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut stream, 64 * 1024)
                .await
                .unwrap(),
            PeerMessage::Request {
                piece_index: 1,
                begin: 0,
                length: 1,
            }
        );
        PeerMessage::Piece {
            piece_index: 1,
            begin: 0,
            block: second_piece.to_vec(),
        }
        .write_to(&mut stream)
        .await
        .unwrap();
    });

    let tracker_request = TrackerRequestParam {
        info_hash: INFO_HASH,
        peer_id: LOCAL_PEER_ID,
        ip: None,
        port: 6881,
        uploaded: 0,
        downloaded: 0,
        left: file.total_size,
        event: Some(TrackerAnnouncementEvent::Started),
    };
    let TrackerResponse::Success(response) = TrackerManager::new()
        .request(&file.metainfo.announce, &tracker_request)
        .await
        .unwrap()
    else {
        panic!("expected tracker success")
    };
    let mut stream = connect_to_peer(&response.peers[0], Duration::from_secs(1))
        .await
        .unwrap();
    exchange_handshake_and_unchoke(
        &mut stream,
        INFO_HASH,
        LOCAL_PEER_ID,
        64,
        Duration::from_secs(1),
        Duration::from_secs(1),
    )
    .await
    .unwrap();

    for piece_index in 0..2 {
        let mut plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, piece_index).unwrap();
        let piece = download_piece(&mut stream, &mut plan, 64 * 1024, Duration::from_secs(1))
            .await
            .unwrap();
        FileManager::verify_and_write_piece_with_downloaded_bytes(
            &mut file,
            u64::from(piece_index),
            &piece,
            plan.received_bytes(),
        )
        .await
        .unwrap();
    }

    tracker_task.await.unwrap();
    peer_task.await.unwrap();
    let root = temp_dir.path().join("bundle");
    assert_eq!(tokio::fs::read(root.join("x.bin")).await.unwrap(), b"x");
    assert_eq!(tokio::fs::read(root.join("y.bin")).await.unwrap(), b"y");
    assert!(!root.join(".pad").exists());
    assert_eq!(tokio::fs::read(root.join("links/x")).await.unwrap(), b"x");
    assert_eq!(
        tokio::fs::metadata(root.join("x.bin"))
            .await
            .unwrap()
            .permissions()
            .mode()
            & 0o111,
        0o111
    );
    assert_eq!(file.verified_pieces, vec![true, true]);
    assert_eq!(file.downloaded, 16 * 1024 + 1);
}
