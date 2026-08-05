use std::time::Duration;

use once_cell::sync::OnceCell;
use rbittorrent::file_manager::{FileDownloadStatus, FileItem, FileManager};
use rbittorrent::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
use rbittorrent::peer::download::PieceDownloadPlan;
use rbittorrent::peer::handshake::Handshake;
use rbittorrent::peer::message::PeerMessage;
use rbittorrent::peer::session::{connect_to_peer, download_piece, exchange_handshake_and_unchoke};
use rbittorrent::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use rbittorrent::tracker::response::TrackerResponse;
use rbittorrent::tracker::tracker_manager::TrackerManager;
use sha1::{Digest, Sha1};
use tokio::net::{TcpListener, UdpSocket};

const INFO_HASH: [u8; 20] = [0x11; 20];
const LOCAL_PEER_ID: [u8; 20] = *b"-RB0001-LOCAL--PEER1";
const REMOTE_PEER_ID: [u8; 20] = *b"-RB0001-REMOTE-PEER1";

#[tokio::test]
async fn torrent_udp_tracker_tcp_peer_and_file_form_one_download_flow() {
    let piece = b"hello";
    let temp_dir = tempfile::tempdir().unwrap();
    let metainfo = Metainfo {
        announce: String::new(),
        announce_list: None,
        nodes: None,
        private: false,
        info: MetainfoContent {
            name: "complete.bin".to_string(),
            piece_length: piece.len() as i64,
            pieces: vec![Sha1::digest(piece).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo {
                length: piece.len() as u64,
            }),
        },
    };
    let mut file = FileItem {
        id: "end-to-end".to_string(),
        metainfo,
        metainfo_file_path: None,
        dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size: piece.len() as u64,
        downloaded: 0,
        uploaded: 0,
        left: piece.len() as u64,
        selected_pieces: vec![true],
        finished_pieces: vec![false],
        verified_pieces: vec![false],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    };

    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let peer_port = listener.local_addr().unwrap().port();
    let tracker_socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
    file.metainfo.announce = format!("udp://{}/announce", tracker_socket.local_addr().unwrap());
    let mock_tracker = tokio::spawn(async move {
        let mut buffer = [0_u8; 98];

        let (connect_length, client) = tracker_socket.recv_from(&mut buffer).await.unwrap();
        assert_eq!(connect_length, 16);
        assert_eq!(&buffer[..8], &0x4172_7101_980_u64.to_be_bytes());
        assert_eq!(&buffer[8..12], &0_u32.to_be_bytes());
        let connect_transaction_id = &buffer[12..16];
        let connection_id = 0x0102_0304_0506_0708_u64;
        let mut connect_response = [0_u8; 16];
        connect_response[..4].copy_from_slice(&0_u32.to_be_bytes());
        connect_response[4..8].copy_from_slice(connect_transaction_id);
        connect_response[8..].copy_from_slice(&connection_id.to_be_bytes());
        tracker_socket
            .send_to(&connect_response, client)
            .await
            .unwrap();

        let (announce_length, announce_client) =
            tracker_socket.recv_from(&mut buffer).await.unwrap();
        assert_eq!(announce_length, 98);
        assert_eq!(&buffer[..8], &connection_id.to_be_bytes());
        assert_eq!(&buffer[8..12], &1_u32.to_be_bytes());
        assert_eq!(&buffer[16..36], &INFO_HASH);
        assert_eq!(&buffer[36..56], &LOCAL_PEER_ID);
        assert_eq!(&buffer[80..84], &2_u32.to_be_bytes());

        let announce_transaction_id = &buffer[12..16];
        let mut announce_response = Vec::with_capacity(26);
        announce_response.extend_from_slice(&1_u32.to_be_bytes());
        announce_response.extend_from_slice(announce_transaction_id);
        announce_response.extend_from_slice(&1800_u32.to_be_bytes());
        announce_response.extend_from_slice(&1_u32.to_be_bytes());
        announce_response.extend_from_slice(&0_u32.to_be_bytes());
        announce_response.extend_from_slice(&[127, 0, 0, 1]);
        announce_response.extend_from_slice(&peer_port.to_be_bytes());
        tracker_socket
            .send_to(&announce_response, announce_client)
            .await
            .unwrap();
    });
    let tracker = TrackerManager::new();

    let mock_peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let handshake = Handshake::read_from(&mut stream).await.unwrap();
        assert_eq!(handshake.info_hash, INFO_HASH);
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
            PeerMessage::read_from(&mut stream, 64).await.unwrap(),
            PeerMessage::Request {
                piece_index: 0,
                begin: 0,
                length: 5,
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

    let tracker_request = TrackerRequestParam {
        info_hash: INFO_HASH,
        peer_id: LOCAL_PEER_ID,
        ip: None,
        port: 6882,
        uploaded: 0,
        downloaded: 0,
        left: piece.len() as u64,
        event: Some(TrackerAnnouncementEvent::Started),
    };
    let TrackerResponse::Success(tracker_response) = tracker
        .request(&file.metainfo.announce, &tracker_request)
        .await
        .unwrap()
    else {
        panic!("expected successful tracker response");
    };
    let tracker_peer = &tracker_response.peers[0];
    let mut stream = connect_to_peer(tracker_peer, Duration::from_secs(1))
        .await
        .unwrap();
    let (remote_handshake, state, initial_bitfield) = exchange_handshake_and_unchoke(
        &mut stream,
        INFO_HASH,
        LOCAL_PEER_ID,
        64,
        Duration::from_secs(1),
        Duration::from_secs(1),
    )
    .await
    .unwrap();
    assert_eq!(tracker_peer.peer_id, None);
    assert_eq!(remote_handshake.peer_id, REMOTE_PEER_ID);
    assert_eq!(initial_bitfield, None);
    assert!(state.am_interested);
    assert!(!state.peer_choking);

    let mut plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
    let downloaded_piece = download_piece(&mut stream, &mut plan, 64, Duration::from_secs(1))
        .await
        .unwrap();
    FileManager::verify_and_write_piece(&mut file, 0, &downloaded_piece)
        .await
        .unwrap();

    mock_tracker.await.unwrap();
    mock_peer.await.unwrap();
    assert_eq!(
        tokio::fs::read(temp_dir.path().join("complete.bin"))
            .await
            .unwrap(),
        piece
    );
    assert_eq!(file.status, FileDownloadStatus::Completed);
    assert_eq!(file.downloaded, piece.len() as u64);
    assert_eq!(file.left, 0);
    assert_eq!(file.finished_pieces, vec![true]);
    assert_eq!(file.verified_pieces, vec![true]);
}
