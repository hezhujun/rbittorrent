//! Process-crash checks of durable boundaries. Upload/removal pause inside their
//! real application use cases. Handoff cases reconstruct the documented sequence
//! with the real stores; they do not claim to interrupt a live metadata worker.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use once_cell::sync::OnceCell;
use rbittorrent::file_manager::{FileDownloadStatus, FileItem, RuntimeDataManager};
use rbittorrent::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
use rbittorrent::pending_task_store::{PendingTaskStore, SavedPendingTask, SavedPendingTaskStatus};
use rbittorrent::task_manager::{
    TorrentTaskManager, TorrentTaskRemoveError, TorrentTaskSourceType, TorrentTaskStatus,
};
use rbittorrent::task_stop_store::{TaskStopReasonStore, TorrentTaskStopReason};
use sha1::{Digest, Sha1};
use sha2::{Digest as _, Sha256};
use tokio::process::Command;

use crate::application::remove::RemoveTorrentError;
use crate::state::AppState;

const STAGE_ENV: &str = "RBITTORRENT_TEST_CRASH_STAGE";
const ROOT_ENV: &str = "RBITTORRENT_TEST_CRASH_ROOT";
const OTHER_ID: &str = "abababababababababababababababababababab";

pub(crate) async fn crash_point(stage: &str, directory: &Path) {
    if std::env::var(STAGE_ENV).ok().as_deref() != Some(stage) {
        return;
    }
    assert_eq!(
        std::env::var_os(ROOT_ENV).map(PathBuf::from).as_deref(),
        Some(directory)
    );
    let marker = directory.join("test-crash-reached");
    tokio::fs::write(&marker, stage.as_bytes()).await.unwrap();
    tokio::fs::File::open(marker)
        .await
        .unwrap()
        .sync_all()
        .await
        .unwrap();
    std::future::pending::<()>().await;
}

fn metainfo_bytes() -> Vec<u8> {
    let mut bytes = b"d8:announce27:http://127.0.0.1:1/announce4:infod6:lengthi1e4:name9:crash.bin12:piece lengthi16384e6:pieces20:".to_vec();
    bytes.extend_from_slice(&Sha1::digest(b"x"));
    bytes.extend_from_slice(b"ee");
    bytes
}

fn identity() -> String {
    rbittorrent::metainfo::MetainfoDocument::parse(&metainfo_bytes())
        .unwrap()
        .identity()
        .persistent_id()
}

fn source_path(directory: &Path) -> PathBuf {
    directory.join(".rbittorrent/uploads").join(format!(
        "{}.torrent",
        hex::encode(Sha256::digest(metainfo_bytes()))
    ))
}

fn state(directory: &Path) -> AppState {
    AppState::new(
        TorrentTaskManager::with_pending_task_store(directory),
        directory.to_path_buf(),
    )
}

fn file(directory: &Path, source: Option<String>) -> FileItem {
    FileItem {
        id: identity(),
        metainfo: Metainfo {
            announce: "http://127.0.0.1:1/announce".into(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "crash.bin".into(),
                piece_length: 16 * 1024,
                pieces: vec![Sha1::digest(b"x").into()],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
            },
        },
        metainfo_file_path: source,
        dir_path: Some(directory.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Downloading,
        total_size: 1,
        downloaded: 0,
        uploaded: 0,
        left: 1,
        selected_pieces: vec![true],
        finished_pieces: vec![false],
        verified_pieces: vec![false],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    }
}

async fn save_pending(directory: &Path, id: &str) {
    PendingTaskStore::new(directory)
        .upsert(SavedPendingTask {
            id: id.into(),
            name: "pending fixture".into(),
            source: format!("magnet:?xt=urn:btih:{id}&tr=http%3A%2F%2F127.0.0.1%3A1%2Fannounce"),
            source_type: TorrentTaskSourceType::Magnet,
            is_v2: None,
            created_at: 1,
            state: SavedPendingTaskStatus::ResolvingMetadata,
        })
        .await
        .unwrap();
}

async fn save_checkpoint(directory: &Path, source: Option<String>) {
    RuntimeDataManager::new(
        directory
            .join(".rbittorrent/files.json")
            .to_string_lossy()
            .into_owned(),
    )
    .with_split_checkpoints()
    .save_file_state(&file(directory, source))
    .await
    .unwrap();
}

async fn child_scenario(stage: &str, directory: &Path) {
    // Every transition must leave an unrelated user's manual pause intact.
    save_pending(directory, OTHER_ID).await;
    TaskStopReasonStore::new(directory)
        .set(OTHER_ID, TorrentTaskStopReason::UserStopped)
        .await
        .unwrap();
    let state = state(directory);
    if stage.starts_with("upload_") {
        state.upload_torrent(&metainfo_bytes()).await.unwrap();
    } else if stage.starts_with("handoff_") {
        let id = identity();
        save_pending(directory, &id).await;
        TaskStopReasonStore::new(directory)
            .set(&id, TorrentTaskStopReason::UserStopped)
            .await
            .unwrap();
        crash_point("handoff_pending", directory).await;
        save_checkpoint(directory, None).await;
        crash_point("handoff_checkpoint", directory).await;
        PendingTaskStore::new(directory).remove(&id).await.unwrap();
        crash_point("handoff_cleaned", directory).await;
    } else if stage.starts_with("remove_") {
        let path = source_path(directory);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&path, metainfo_bytes()).await.unwrap();
        tokio::fs::write(directory.join("crash.bin"), b"x")
            .await
            .unwrap();
        let relative = format!("uploads/{}", path.file_name().unwrap().to_str().unwrap());
        state
            .managed_sources
            .record(identity(), relative)
            .await
            .unwrap();
        save_checkpoint(directory, Some(path.to_string_lossy().into_owned())).await;
        TaskStopReasonStore::new(directory)
            .set(&identity(), TorrentTaskStopReason::UserStopped)
            .await
            .unwrap();
        state.restore_tasks().restore_inventory().await.unwrap();
        state.remove_torrent(&identity(), false).await.unwrap();
    } else {
        panic!("unknown crash stage {stage}");
    }
    panic!("scenario returned without reaching {stage}");
}

// Executed only in a filtered child invocation with private environment. In the
// normal suite this is a no-op, so no ignored test or production failpoint exists.
#[test]
fn crash_stage_child() {
    let Ok(stage) = std::env::var(STAGE_ENV) else {
        return;
    };
    let directory = PathBuf::from(std::env::var_os(ROOT_ENV).expect("child root"));
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(child_scenario(&stage, &directory));
}

async fn crash_at(stage: &str, directory: &Path) {
    let output_path = directory.join("test-crash-child.log");
    let output = std::fs::File::create(&output_path).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "recovery_tests::crash_stage_child",
            "--nocapture",
        ])
        .env(STAGE_ENV, stage)
        .env(ROOT_ENV, directory)
        .stdout(Stdio::from(output.try_clone().unwrap()))
        .stderr(Stdio::from(output))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let marker = directory.join("test-crash-reached");
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "child exited before {stage}: {}",
                std::fs::read_to_string(&output_path).unwrap()
            );
            if tokio::fs::read(&marker)
                .await
                .is_ok_and(|contents| contents == stage.as_bytes())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "child never reached {stage}: {}",
            std::fs::read_to_string(&output_path).unwrap()
        )
    });
    child.kill().await.unwrap();
    let status = child.wait().await.unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        status.signal(),
        Some(9),
        "must actually terminate at the boundary"
    );
}

async fn recover(directory: &Path) -> AppState {
    let state = state(directory);
    state.restore_tasks().restore_inventory().await.unwrap();
    state
        .restore_tasks()
        .cleanup_orphaned_uploads()
        .await
        .unwrap();
    let unrelated = state.torrent_manager.get(OTHER_ID).await.unwrap();
    assert_eq!(unrelated.status, TorrentTaskStatus::Stopped);
    assert_eq!(
        unrelated.stop_reason,
        Some(TorrentTaskStopReason::UserStopped)
    );
    state
}

#[tokio::test]
async fn upload_crash_boundaries_preserve_only_durably_registered_inventory() {
    for stage in ["upload_file", "upload_registry", "upload_accepted"] {
        let directory = tempfile::tempdir().unwrap();
        crash_at(stage, directory.path()).await;
        for _ in 0..2 {
            let state = recover(directory.path()).await;
            let registered = stage == "upload_accepted";
            assert_eq!(
                state.torrent_manager.get(&identity()).await.is_some(),
                registered,
                "{stage}"
            );
            assert_eq!(
                source_path(directory.path()).is_file(),
                stage != "upload_file",
                "{stage}"
            );
            assert_eq!(
                state.torrent_manager.list().await.len(),
                1 + usize::from(registered)
            );
        }
    }
}

#[tokio::test]
async fn handoff_crash_snapshots_restore_one_task_and_keep_manual_pause() {
    for stage in ["handoff_pending", "handoff_checkpoint", "handoff_cleaned"] {
        let directory = tempfile::tempdir().unwrap();
        crash_at(stage, directory.path()).await;
        for _ in 0..2 {
            let state = recover(directory.path()).await;
            let task = state.torrent_manager.get(&identity()).await.unwrap();
            assert_eq!(task.status, TorrentTaskStatus::Stopped);
            assert_eq!(task.stop_reason, Some(TorrentTaskStopReason::UserStopped));
            assert_eq!(state.torrent_manager.list().await.len(), 2);
            let pending = PendingTaskStore::new(directory.path())
                .load()
                .await
                .unwrap();
            assert_eq!(
                pending.contains_key(&identity()),
                stage == "handoff_pending"
            );
        }
    }
}

#[tokio::test]
async fn removal_crash_boundaries_allow_cleanup_retry_without_payload_loss() {
    for stage in [
        "remove_manager",
        "remove_sidecar",
        "remove_manifest",
        "remove_source",
    ] {
        let directory = tempfile::tempdir().unwrap();
        crash_at(stage, directory.path()).await;
        let restored = recover(directory.path()).await;
        assert_eq!(
            restored.torrent_manager.get(&identity()).await.is_some(),
            matches!(stage, "remove_manager" | "remove_sidecar"),
            "{stage}"
        );
        assert_eq!(
            tokio::fs::read(directory.path().join("crash.bin"))
                .await
                .unwrap(),
            b"x"
        );
        let retry = restored.remove_torrent(&identity(), false).await;
        if stage == "remove_source" {
            assert!(matches!(
                retry,
                Err(RemoveTorrentError::Task(TorrentTaskRemoveError::NotFound))
            ));
        } else {
            retry.unwrap();
        }
        let second = recover(directory.path()).await;
        assert!(second.torrent_manager.get(&identity()).await.is_none());
        assert!(!source_path(directory.path()).exists());
        assert!(!directory.path().join("crash.bin.rbittorrent").exists());
        assert_eq!(
            tokio::fs::read(directory.path().join("crash.bin"))
                .await
                .unwrap(),
            b"x"
        );
        assert_eq!(second.torrent_manager.list().await.len(), 1);
    }
}
