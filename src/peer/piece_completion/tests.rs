use super::*;
use crate::file_manager::{FileDownloadStatus, V2FileItem};
use crate::metainfo::{
    Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo, MetainfoV2, MetainfoV2Content,
    MetainfoV2File, calculate_v2_file_root,
};
use crate::peer::piece_availability::PeerPieceAvailability;
use sha1::{Digest, Sha1};

#[derive(Default)]
struct CompletionOwner {
    completed: Option<(u32, Vec<u8>, u64)>,
    held: HashSet<u32>,
    committed: u64,
    payload_wait: u64,
    payload_io: u64,
    checkpoint_wait: u64,
    stage: &'static str,
}

impl CompletionOwner {
    fn coordinator(&mut self) -> PieceCompletion<'_> {
        PieceCompletion {
            completed_piece: &mut self.completed,
            held_claims: &mut self.held,
            committed_payload_bytes: &mut self.committed,
            payload_wait_us: &mut self.payload_wait,
            payload_io_us: &mut self.payload_io,
            checkpoint_wait_us: &mut self.checkpoint_wait,
            wait_stage: &mut self.stage,
            pipeline_hash: None,
        }
    }

    fn ready() -> Self {
        Self {
            completed: Some((0, b"hello".to_vec(), 5)),
            held: HashSet::from([0]),
            ..Self::default()
        }
    }
}

fn v1_file(path: &std::path::Path) -> FileItem {
    FileItem {
        id: "completion".into(),
        metainfo: Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "payload.bin".into(),
                piece_length: 5,
                pieces: vec![Sha1::digest(b"hello").into()],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
            },
        },
        metainfo_file_path: None,
        dir_path: Some(path.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Downloading,
        total_size: 5,
        downloaded: 0,
        uploaded: 0,
        left: 5,
        selected_pieces: vec![true],
        finished_pieces: vec![false],
        verified_pieces: vec![false],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: Default::default(),
    }
}

fn v2_file(path: &std::path::Path) -> V2FileManager {
    let metainfo = MetainfoV2 {
        announce: String::new(),
        announce_list: None,
        nodes: None,
        private: false,
        info: MetainfoV2Content {
            name: "completion".into(),
            piece_length: 16 * 1024,
            files: vec![MetainfoV2File {
                path: vec!["payload.bin".into()],
                length: 5,
                pieces_root: calculate_v2_file_root(b"hello"),
            }],
        },
        piece_layers: Default::default(),
    };
    V2FileManager::new(V2FileItem::new(metainfo, [0x76; 32], path.to_path_buf()).unwrap())
}

#[tokio::test]
async fn v1_checkpoint_failure_cannot_acknowledge_already_published_payload() {
    let root = tempfile::tempdir().unwrap();
    let mut state = SharedDownloadState::new(v1_file(root.path()));
    let mut availability = PeerPieceAvailability::new(1);
    availability.apply_have_all();
    state
        .claims
        .claim_next_selected(&availability, &[true])
        .unwrap();
    let shared = tokio::sync::Mutex::new(state);
    let mut events = shared.lock().await.completed_pieces.subscribe();
    let mut owner = CompletionOwner::ready();
    assert_eq!(
        owner.coordinator().persist_v1(&shared).await.unwrap(),
        Some(0)
    );
    assert_eq!(events.try_recv().unwrap(), 0);
    assert_eq!(
        tokio::fs::read(root.path().join("payload.bin"))
            .await
            .unwrap(),
        b"hello"
    );
    let checkpoint = shared.lock().await.file_manager.file().clone();
    let blocked = root.path().join("state");
    tokio::fs::write(&blocked, b"not a directory")
        .await
        .unwrap();
    let manifest = blocked.join("files.json");
    let manager = RuntimeDataManager::new(manifest.to_string_lossy().into_owned());
    assert!(
        owner
            .coordinator()
            .checkpoint(CompletionCheckpoint::V1(&manager, &checkpoint))
            .await
            .is_err()
    );
    assert_eq!(owner.stage, "checkpoint");
    assert_eq!(
        owner.checkpoint_wait, 0,
        "failed saves must not record successful ACK wait"
    );
    assert_eq!(owner.committed, 5);
    assert!(owner.completed.is_none());
    assert!(owner.held.is_empty());
    assert!(!manifest.exists());

    tokio::fs::remove_file(&blocked).await.unwrap();
    owner
        .coordinator()
        .checkpoint(CompletionCheckpoint::V1(&manager, &checkpoint))
        .await
        .unwrap();
    let saved: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(manifest).await.unwrap()).unwrap();
    assert_eq!(
        saved["completion"]["verified_pieces"],
        serde_json::json!([true])
    );
    assert_eq!(owner.committed, 5);
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn v2_checkpoint_failure_keeps_publication_and_duplicate_accounting_separate() {
    let root = tempfile::tempdir().unwrap();
    let blocked = root.path().join("state");
    let mut files = v2_file(root.path());
    files.enable_persistence(&blocked).await.unwrap();
    let checkpoint_path = blocked.join(format!("{}.v2.json", files.id));
    let mut state = SharedV2DownloadState::new(files);
    let mut availability = PeerPieceAvailability::new(1);
    availability.apply_have_all();
    state
        .claims
        .claim_next_selected(&availability, &[true])
        .unwrap();
    let shared = tokio::sync::Mutex::new(state);
    let mut events = shared.lock().await.subscribe_completed_pieces();
    let mut owner = CompletionOwner::ready();
    assert_eq!(
        owner.coordinator().persist_v2(&shared).await.unwrap(),
        Some(0)
    );
    assert_eq!(events.try_recv().unwrap(), 0);
    assert!(!checkpoint_path.exists());
    let checkpoint = shared.lock().await.file_manager.checkpoint_copy();
    tokio::fs::write(&blocked, b"not a directory")
        .await
        .unwrap();
    assert!(
        owner
            .coordinator()
            .checkpoint(CompletionCheckpoint::V2(&checkpoint))
            .await
            .is_err()
    );
    assert_eq!(owner.checkpoint_wait, 0);
    assert_eq!(owner.committed, 5);
    assert_eq!(
        tokio::fs::read(root.path().join("payload.bin"))
            .await
            .unwrap(),
        b"hello"
    );
    owner.completed = Some((0, b"hello".to_vec(), 5));
    assert_eq!(owner.coordinator().persist_v2(&shared).await.unwrap(), None);
    assert!(owner.completed.is_none());
    assert_eq!(owner.committed, 5);

    tokio::fs::remove_file(&blocked).await.unwrap();
    owner
        .coordinator()
        .checkpoint(CompletionCheckpoint::V2(&checkpoint))
        .await
        .unwrap();
    let saved: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(checkpoint_path).await.unwrap()).unwrap();
    assert_eq!(saved["verified_pieces"], serde_json::json!([true]));
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn cancelling_a_commit_lane_wait_leaves_session_bytes_and_claim_owned() {
    let root = tempfile::tempdir().unwrap();
    let mut state = SharedDownloadState::new(v1_file(root.path()));
    let mut availability = PeerPieceAvailability::new(1);
    availability.apply_have_all();
    assert_eq!(
        state
            .claims
            .claim_next_selected(&availability, &[true])
            .unwrap(),
        Some(0)
    );
    let lanes = state.piece_commit_lock.clone();
    let gate = lanes.lock(0).await;
    let shared = tokio::sync::Mutex::new(state);
    let mut owner = CompletionOwner::ready();
    {
        let mut coordinator = owner.coordinator();
        let waiting = coordinator.persist_v1(&shared);
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        assert!(shared.try_lock().is_ok());
    }
    assert_eq!(owner.completed, Some((0, b"hello".to_vec(), 5)));
    assert!(owner.held.contains(&0));
    assert_eq!(shared.lock().await.claims.claim_count(0), Some(1));
    assert!(!root.path().join("payload.bin").exists());
    drop(gate);
    assert_eq!(
        owner.coordinator().persist_v1(&shared).await.unwrap(),
        Some(0)
    );
    assert!(owner.held.is_empty());
    assert_eq!(owner.committed, 5);
}
