use super::*;
use crate::file_manager::{FileDownloadStatus, V2FileItem};
use crate::metainfo::{
    Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo, MetainfoV2Content, MetainfoV2File,
};
use crate::peer::message::PeerMessage;

fn metadata(hash: u8) -> MetainfoContent {
    MetainfoContent {
        name: "runtime.bin".into(),
        piece_length: 32768,
        pieces: vec![[hash; 20]],
        file_info: MetainfoFile::File(MetainfoFileInfo::new(32768)),
    }
}

fn v1_file() -> FileItem {
    FileItem {
        id: "runtime".into(),
        metainfo: Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: metadata(1),
        },
        metainfo_file_path: None,
        dir_path: None,
        status: FileDownloadStatus::Init,
        total_size: 32768,
        downloaded: 0,
        uploaded: 0,
        left: 32768,
        selected_pieces: vec![true],
        finished_pieces: vec![false],
        verified_pieces: vec![false],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: Default::default(),
    }
}

#[tokio::test]
async fn runtime_observers_remain_torrent_local_and_notifications_do_not_publish_progress() {
    let mut v1 = SharedDownloadState::new(v1_file());
    let v2_meta = MetainfoV2 {
        announce: String::new(),
        announce_list: None,
        nodes: None,
        private: false,
        info: MetainfoV2Content {
            name: "runtime-v2".into(),
            piece_length: 32768,
            files: vec![MetainfoV2File {
                path: vec!["payload.bin".into()],
                length: 32768,
                pieces_root: Some([2; 32]),
            }],
        },
        piece_layers: Default::default(),
    };
    let mut v2 = SharedV2DownloadState::new(V2FileManager::new(
        V2FileItem::new(v2_meta, [2; 32], "/unused".into()).unwrap(),
    ));
    let (v1_count, v1_receiver) = tokio::sync::watch::channel(0);
    let (v2_count, v2_receiver) = tokio::sync::watch::channel(0);
    v1.configure_active_sessions(v1_receiver);
    v2.configure_active_sessions(v2_receiver);
    let mut v1_events = v1.completed_pieces.subscribe();
    let mut v2_events = v2.subscribe_completed_pieces();
    v1_count.send_replace(2);
    v2_count.send_replace(3);
    assert_eq!((v1.active_peer_count(), v2.active_peer_count()), (2, 3));
    v2.publish_completed_piece(0);
    assert_eq!(v2_events.try_recv().unwrap(), 0);
    assert!(matches!(
        v1_events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    // A notification is not a payload publication or a checkpoint acknowledgement.
    assert!(!v1.file_manager.verified_pieces[0]);
    assert!(!v2.file_manager.verified_pieces[0]);
    assert_eq!((v1.file_manager.left, v2.file_manager.left), (32768, 32768));
    drop(v1_count);
    assert_eq!(v1.active_peer_count(), 2);
    v2_count.send_replace(1);
    assert_eq!(v2.active_peer_count(), 1);
}

#[test]
fn partial_resume_requires_matching_geometry_and_hash_without_cross_runtime_reuse() {
    let mut cached = PieceDownloadPlan::from_metainfo(&metadata(1), 0).unwrap();
    cached
        .apply_piece_message(&PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: vec![7; 16384],
        })
        .unwrap();
    let mut cache = PartialPieceCache::default();
    cache.insert(cached);
    let restored = cache.resume(PieceDownloadPlan::from_metainfo(&metadata(1), 0).unwrap());
    assert_eq!(restored.received_bytes(), 16384);
    cache.insert(restored);
    let replaced = cache.resume(PieceDownloadPlan::from_metainfo(&metadata(2), 0).unwrap());
    assert_eq!(replaced.received_bytes(), 0);
    assert!(cache.pieces.is_empty());
    let mut another = PartialPieceCache::default();
    assert_eq!(
        another
            .resume(PieceDownloadPlan::from_metainfo(&metadata(1), 0).unwrap())
            .received_bytes(),
        0
    );
}
