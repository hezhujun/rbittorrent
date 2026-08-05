use once_cell::sync::OnceCell;
use rbittorrent::file_manager::{FileDownloadStatus, FileItem, FileManager};
use rbittorrent::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
use rbittorrent::peer::download::PieceDownloadPlan;
use rbittorrent::peer::handshake::Handshake;
use rbittorrent::peer::message::PeerMessage;
use rbittorrent::peer::session::{download_piece, exchange_handshake_and_unchoke};
use sha1::{Digest, Sha1};
use std::time::Duration;

const INFO_HASH: [u8; 20] = [0x11; 20];
const LOCAL_PEER_ID: [u8; 20] = *b"-RB0001-LOCAL--PEER1";
const REMOTE_PEER_ID: [u8; 20] = *b"-RB0001-REMOTE-PEER1";

#[tokio::test]
async fn mock_peer_downloads_verifies_and_writes_one_piece() {
    let temp_dir = tempfile::tempdir().unwrap();
    let piece = b"hello";
    let mut file = FileItem {
        id: "mock-download".to_string(),
        metainfo: Metainfo {
            announce: "http://tracker.example/announce".to_string(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "download.bin".to_string(),
                piece_length: piece.len() as i64,
                pieces: vec![Sha1::digest(piece).into()],
                file_info: MetainfoFile::File(MetainfoFileInfo {
                    length: piece.len() as u64,
                }),
            },
        },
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
    let mut plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
    let (mut client, mut mock_peer) = tokio::io::duplex(256);

    let mock = tokio::spawn(async move {
        Handshake::read_from(&mut mock_peer).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Interested
        );
        PeerMessage::Unchoke.write_to(&mut mock_peer).await.unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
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
        .write_to(&mut mock_peer)
        .await
        .unwrap();
    });

    exchange_handshake_and_unchoke(
        &mut client,
        INFO_HASH,
        LOCAL_PEER_ID,
        64,
        Duration::from_secs(1),
        Duration::from_secs(1),
    )
    .await
    .unwrap();
    let downloaded_piece = download_piece(&mut client, &mut plan, 64, Duration::from_secs(1))
        .await
        .unwrap();
    FileManager::verify_and_write_piece(&mut file, 0, &downloaded_piece)
        .await
        .unwrap();

    mock.await.unwrap();
    assert_eq!(
        tokio::fs::read(temp_dir.path().join("download.bin"))
            .await
            .unwrap(),
        piece
    );
    assert_eq!(file.finished_pieces, vec![true]);
    assert_eq!(file.verified_pieces, vec![true]);
    assert_eq!(file.downloaded, piece.len() as u64);
    assert_eq!(file.left, 0);
    assert_eq!(file.status, FileDownloadStatus::Completed);
}
