use super::super::checkpoint_codec::CheckpointCodec;
use super::*;
use crate::metainfo::{MetainfoContent, MetainfoFile, MetainfoFileInfo};

fn runtime_file() -> FileItem {
    FileItem {
        id: "snapshot".into(),
        metainfo: Metainfo {
            announce: "http://tracker.invalid/announce".into(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "payload.bin".into(),
                piece_length: 5,
                pieces: vec![[7; 20], [9; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(7)),
            },
        },
        metainfo_file_path: Some("original.torrent".into()),
        dir_path: Some("payload".into()),
        status: FileDownloadStatus::Downloading,
        total_size: 7,
        downloaded: 5,
        uploaded: 3,
        left: 2,
        selected_pieces: vec![true; 2],
        finished_pieces: vec![true, false],
        verified_pieces: vec![true, false],
        download_speed: 123,
        upload_speed: 456,
        piece_to_files_map: OnceCell::new(),
    }
}

#[tokio::test]
async fn checkpoint_model_snapshot_is_independent_and_restores_without_runtime_cache() {
    for split in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("snapshot.rbittorrent");
        let mut live = runtime_file();
        live.init_piece_to_files_map();
        assert!(live.piece_to_files_map.get().is_some());
        let original_bytes = serde_json::to_vec(&live).unwrap();
        let snapshot = V1Checkpoint::from(&live);
        assert_eq!(serde_json::to_vec(&snapshot).unwrap(), original_bytes);

        // The source can change or disappear while this owned durable value waits.
        live.metainfo.info.name = "new-name".into();
        live.dir_path = None;
        live.metainfo_file_path = None;
        live.status = FileDownloadStatus::Failed;
        live.downloaded = 900;
        live.uploaded = 800;
        live.left = 0;
        live.download_speed = 700;
        live.upload_speed = 600;
        live.selected_pieces.fill(false);
        live.finished_pieces.fill(false);
        live.verified_pieces.fill(false);
        drop(live);

        let codec = CheckpointCodec::default();
        if split {
            codec.enable();
        }
        let encoded = codec.encode_file(&path, &snapshot).await.unwrap();
        let restored = CheckpointCodec::default()
            .decode_file(&path, &encoded)
            .await
            .unwrap();
        assert_eq!(serde_json::to_vec(&restored).unwrap(), original_bytes);
        assert!(restored.piece_to_files_map.get().is_none());
        assert_eq!(restored.selected_verified_bytes(), 5);
        assert_eq!(restored.download_speed, 123);
        assert_eq!(restored.upload_speed, 456);
    }
}

#[test]
fn checkpoint_model_merge_preserves_selection_tail_geometry_and_failure_atomicity() {
    let mut older = runtime_file();
    older.selected_pieces = vec![false, true];
    older.finished_pieces.fill(false);
    older.verified_pieces.fill(false);
    older.status = FileDownloadStatus::Completed; // A stale derived status is repaired.
    let mut newer = older.clone();
    newer.finished_pieces[1] = true;
    newer.verified_pieces[1] = true;
    newer.downloaded = 9;
    newer.uploaded = 12;
    let mut snapshot = V1Checkpoint::from(&older);
    snapshot
        .merge_completed(&V1Checkpoint::from(&older))
        .unwrap();
    older.refresh_selection_progress();
    assert_eq!(snapshot.left, older.left);
    assert_eq!(snapshot.left, 2); // Only the selected, short final piece remains.
    assert_eq!(snapshot.status, FileDownloadStatus::Downloading);
    snapshot
        .merge_completed(&V1Checkpoint::from(&newer))
        .unwrap();
    assert_eq!(snapshot.left, 0);
    assert_eq!(snapshot.status, FileDownloadStatus::Completed);
    assert_eq!(snapshot.verified_pieces, [false, true]);
    assert_eq!((snapshot.downloaded, snapshot.uploaded), (9, 12));

    for invalid in 0..4 {
        let mut persisted = snapshot.clone();
        match invalid {
            0 => persisted.dir_path = Some("another-owner".into()),
            1 => persisted.selected_pieces[0] = true,
            2 => {
                persisted.verified_pieces.pop();
            }
            _ => persisted.finished_pieces[0] = true,
        }
        let before = snapshot.clone();
        assert!(snapshot.merge_completed(&persisted).is_err());
        assert_eq!(
            snapshot, before,
            "rejected merge must leave the snapshot intact"
        );
    }
}

#[test]
fn checkpoint_model_v2_snapshot_keeps_the_legacy_seven_field_format() {
    let metainfo = super::super::tests::single_v2_metainfo(&["payload.bin"], b"hello");
    let mut live = V2FileItem::new(metainfo, [0; 32], "payload".into()).unwrap();
    live.downloaded = 5;
    live.uploaded = 9;
    live.finished_pieces[0] = true;
    live.verified_pieces[0] = true;
    let snapshot = V2ResumeState::from(&live);
    live.info_hash = [1; 32];
    live.downloaded = 0;
    live.uploaded = 0;
    live.selected_pieces.fill(false);
    live.finished_pieces.fill(false);
    live.verified_pieces.fill(false);
    let golden = concat!(
        "{\"info_hash\":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],",
        "\"total_size\":5,\"downloaded\":5,\"uploaded\":9,\"selected_pieces\":[true],",
        "\"finished_pieces\":[true],\"verified_pieces\":[true]}"
    );
    assert_eq!(serde_json::to_string(&snapshot).unwrap(), golden);
    assert_eq!(
        serde_json::from_str::<V2ResumeState>(golden).unwrap(),
        snapshot
    );
    // The same record remains readable through the pretty representation used on disk.
    assert_eq!(
        serde_json::from_slice::<V2ResumeState>(&serde_json::to_vec_pretty(&snapshot).unwrap())
            .unwrap(),
        snapshot
    );
}
