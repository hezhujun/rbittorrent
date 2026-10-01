//! Real checkpoint regressions for the v1/hybrid resource-set lock boundary.
use super::*;
use crate::metainfo::{MetainfoContent, MetainfoFileInfo};
use futures_util::poll;
use sha1::{Digest, Sha1};
use tracing::instrument::WithSubscriber;

fn file(root: &Path, id: &str, name: &str) -> FileItem {
    FileItem {
        id: id.to_owned(),
        metainfo: Metainfo {
            announce: "http://tracker.example/announce".to_owned(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: name.to_owned(),
                piece_length: 5,
                pieces: vec![Sha1::digest(b"hello").into(), Sha1::digest(b"world").into()],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(10)),
            },
        },
        metainfo_file_path: None,
        dir_path: Some(root.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size: 10,
        downloaded: 0,
        uploaded: 0,
        left: 10,
        selected_pieces: vec![true; 2],
        finished_pieces: vec![false; 2],
        verified_pieces: vec![false; 2],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    }
}

fn new_manager(path: &Path) -> RuntimeDataManager {
    RuntimeDataManager::new(path.to_string_lossy().into_owned()).with_split_checkpoints()
}

fn sidecar(file: &FileItem) -> PathBuf {
    Path::new(file.dir_path.as_ref().unwrap())
        .join(format!("{}.rbittorrent", file.metainfo.info.name))
}

fn complete(file: &mut FileItem, index: usize) {
    file.finished_pieces[index] = true;
    file.verified_pieces[index] = true;
    file.downloaded = file.verified_pieces.iter().filter(|done| **done).count() as u64 * 5;
    file.refresh_selection_progress();
}

#[cfg(unix)]
#[tokio::test]
async fn v1_resource_store_cold_split_falls_back_then_warm_completed_uses_resources() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("new-state/files.json");
    let manager = new_manager(&path);
    let mut file = file(root.path(), "cold", "cold.bin");
    let (subscriber, events) = checkpoint_timing::capture::subscriber();
    async {
        manager.save_file_state(&file).await.unwrap();
        complete(&mut file, 0);
        manager.save_file_state(&file).await.unwrap();
    }
    .with_subscriber(subscriber)
    .await;
    {
        let rows = events.lock().unwrap();
        let scopes: Vec<_> = rows
            .iter()
            .filter(|event| event["message"] == "checkpoint batch timing")
            .map(|event| event["lock_scope"].as_str())
            .collect();
        assert_eq!(scopes, ["global", "resource"]);
        let physical: Vec<_> = rows
            .iter()
            .filter(|event| event["message"] == "checkpoint storage timing")
            .collect();
        assert_eq!(physical.len(), 2);
        assert!(
            physical
                .iter()
                .all(|event| event["state_writes"] == "2" && event["success"] == "true")
        );
    }
    let saved = manager.read_file_state(&sidecar(&file)).await.unwrap();
    assert_eq!(saved.verified_pieces, vec![true, false]);
    let mut loaded = new_manager(&path);
    loaded.load_data().await.unwrap();
    assert_eq!(loaded.files["cold"].verified_pieces, saved.verified_pieces);
}

#[tokio::test]
async fn v1_resource_store_same_manifest_preserves_tasks_union_and_exact_clear() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("state/files.json");
    let first = new_manager(&path);
    let second = new_manager(&path);
    let base = file(root.path(), "first", "first.bin");
    let other = file(root.path(), "other", "other.bin");
    first.save_file_state_exact(&base).await.unwrap();
    second.save_file_state_exact(&other).await.unwrap();
    let mut older = base.clone();
    let mut newer = base.clone();
    complete(&mut older, 0);
    complete(&mut newer, 1);
    let (one, two) = tokio::join!(
        first.save_file_state(&older),
        second.save_file_state(&newer)
    );
    one.unwrap();
    two.unwrap();
    let mut loaded = new_manager(&path);
    loaded.load_data().await.unwrap();
    assert_eq!(loaded.files.len(), 2);
    assert_eq!(loaded.files["first"].verified_pieces, vec![true, true]);
    assert_eq!(loaded.files["other"].verified_pieces, vec![false, false]);
    let saved = first.read_file_state(&sidecar(&base)).await.unwrap();
    assert_eq!(saved.verified_pieces, vec![true, true]);
    first.save_file_state_exact(&base).await.unwrap();
    loaded.load_data().await.unwrap();
    assert_eq!(loaded.files["first"].verified_pieces, vec![false, false]);
    assert_eq!(loaded.files.len(), 2);
    assert_eq!(
        first
            .read_file_state(&sidecar(&base))
            .await
            .unwrap()
            .verified_pieces,
        vec![false, false]
    );
}

#[tokio::test]
async fn v1_resource_store_cancelled_queue_does_not_resurrect_removed_task() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("state/files.json");
    let writer = new_manager(&path);
    let mut remover = new_manager(&path);
    let mut removed = file(root.path(), "removed", "removed.bin");
    let mut survivor = file(root.path(), "survivor", "survivor.bin");
    writer.save_file_state_exact(&removed).await.unwrap();
    writer.save_file_state_exact(&survivor).await.unwrap();
    complete(&mut removed, 0);
    complete(&mut survivor, 1);
    let held = writer.checkpoints.checkpoint_writer.lock().await;
    let disk = TASK_STATE_WRITE_LOCK.lock().await;
    let mut surviving = Box::pin(writer.save_file_state(&survivor));
    let mut cancelled = Box::pin(writer.save_file_state(&removed));
    assert!(poll!(&mut surviving).is_pending());
    assert!(poll!(&mut cancelled).is_pending());
    drop(held);
    // Queue removal before the leader's disk admission. A cancelled follower
    // must not be kept alive while that leader is waiting behind Remove.
    let mut removal = Box::pin(remover.remove_file("removed"));
    assert!(poll!(&mut removal).is_pending());
    assert!(poll!(&mut surviving).is_pending());
    drop(cancelled);
    drop(disk);
    tokio::time::timeout(std::time::Duration::from_secs(5), removal)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), surviving)
        .await
        .unwrap()
        .unwrap();
    remover.load_data().await.unwrap();
    assert!(!remover.files.contains_key("removed"));
    assert_eq!(remover.files["survivor"].verified_pieces, vec![false, true]);
    assert_eq!(
        writer.checkpoints.checkpoint_slots.available_permits(),
        MAX_PENDING_CHECKPOINTS
    );
}

#[cfg(unix)]
#[tokio::test]
async fn v1_resource_store_legacy_write_search_only_directories_remain_supported() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let payload = root.path().join("payload");
    let state = root.path().join("state");
    std::fs::create_dir(&payload).unwrap();
    let path = state.join("files.json");
    let manager = RuntimeDataManager::new(path.to_string_lossy().into_owned());
    let mut file = file(&payload, "legacy", "legacy.bin");
    manager.save_file_state_exact(&file).await.unwrap();
    struct RestorePermissions(Vec<PathBuf>);
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            for path in &self.0 {
                let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
            }
        }
    }
    let _restore = RestorePermissions(vec![state.clone(), payload.clone()]);
    for parent in [&state, &payload] {
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o300)).unwrap();
    }
    complete(&mut file, 0);
    let (subscriber, events) = checkpoint_timing::capture::subscriber();
    manager
        .save_file_state(&file)
        .with_subscriber(subscriber)
        .await
        .unwrap();
    {
        let rows = events.lock().unwrap();
        let batches: Vec<_> = rows
            .iter()
            .filter(|event| event["message"] == "checkpoint batch timing")
            .collect();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0]["lock_scope"], "global");
    }
    let manifest: HashMap<String, FileItem> =
        serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
    assert_eq!(manifest["legacy"].verified_pieces, vec![true, false]);
    let saved: FileItem =
        serde_json::from_slice(&tokio::fs::read(sidecar(&file)).await.unwrap()).unwrap();
    assert_eq!(saved.verified_pieces, vec![true, false]);
    assert!(!state.join(".checkpoint-meta").exists());
    file.finished_pieces.fill(false);
    file.verified_pieces.fill(false);
    manager.save_file_state_exact(&file).await.unwrap();
    let manifest: HashMap<String, FileItem> =
        serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
    assert_eq!(manifest["legacy"].verified_pieces, vec![false, false]);
}

#[cfg(unix)]
async fn assert_shared_checkpoint_resource_blocks_but_independent_storage_commits(
    nested_metadata: bool,
) {
    let root = tempfile::tempdir().unwrap();
    let first_payload = root.path().join("first-payload");
    let second_payload = root.path().join("second-payload");
    let third_payload = root.path().join("independent-payload");
    for directory in [&first_payload, &second_payload, &third_payload] {
        tokio::fs::create_dir(directory).await.unwrap();
    }
    let first_path = root.path().join("first-state/files.json");
    let second_path = if nested_metadata {
        first_path
            .parent()
            .unwrap()
            .join(".checkpoint-meta/other-manifest.json")
    } else {
        root.path().join("second-state/files.json")
    };
    let third_path = root.path().join("independent-state/files.json");
    let first = new_manager(&first_path);
    let second = new_manager(&second_path);
    let independent = new_manager(&third_path);
    let first_file = file(&first_payload, "first", "same.bin");
    let mut second_file = if nested_metadata {
        file(&second_payload, "second", "second.bin")
    } else {
        first_file.clone()
    };
    let mut independent_file = file(&third_payload, "independent", "independent.bin");
    // Populate split blobs before the resource-only test admission. Production
    // intentionally uses its global fallback for absent metadata directories.
    first.save_file_state_exact(&first_file).await.unwrap();
    second.save_file_state_exact(&second_file).await.unwrap();
    independent
        .save_file_state_exact(&independent_file)
        .await
        .unwrap();
    complete(&mut second_file, 0);
    complete(&mut independent_file, 1);

    let admission = checkpoint_store::test_admission().await;
    let held = admission
        .lock(&[first_path.clone(), sidecar(&first_file)])
        .await
        .unwrap();
    assert_eq!(held.scope(), "resource");
    let baseline_owners = held.other_resource_owners();
    let second_access = second.checkpoints.at(&second.data_path);
    let independent_access = independent.checkpoints.at(&independent.data_path);
    let mut blocked =
        Box::pin(second_access.write_completed_with_test_admission(&second_file, &admission));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::select! {
            result = &mut blocked => panic!("shared resource escaped held lock: {result:?}"),
            () = async {
                while held.other_resource_owners() <= baseline_owners {
                    tokio::task::yield_now().await;
                }
            } => (),
        }
    })
    .await
    .expect("the second manifest must reach a shared resource");
    // Both writes borrow one already-granted gate admission. Unrelated tests
    // waiting for the fair global writer cannot create an artificial read cycle.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::select! {
            result = &mut blocked => panic!("shared checkpoint committed before release: {result:?}"),
            result = independent_access.write_completed_with_test_admission(&independent_file, &admission) => result.unwrap(),
        }
    }).await.expect("a disjoint resource set must commit while the first set is held");
    let independent_state: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(sidecar(&independent_file)).await.unwrap())
            .unwrap();
    assert_eq!(
        independent_state["verified_pieces"],
        serde_json::json!([false, true])
    );
    let blocked_state: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(sidecar(&second_file)).await.unwrap()).unwrap();
    assert_eq!(
        blocked_state["verified_pieces"],
        serde_json::json!([false, false])
    );
    drop(held);
    tokio::time::timeout(std::time::Duration::from_secs(5), blocked)
        .await
        .unwrap()
        .unwrap();
    drop(admission);
    let mut loaded = new_manager(&second_path);
    loaded.load_data().await.unwrap();
    assert_eq!(
        loaded.files[&second_file.id].verified_pieces,
        vec![true, false]
    );
    assert_eq!(
        loaded
            .read_file_state(&sidecar(&second_file))
            .await
            .unwrap()
            .verified_pieces,
        vec![true, false]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn v1_resource_store_different_manifests_sharing_sidecar_serialize() {
    assert_shared_checkpoint_resource_blocks_but_independent_storage_commits(false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn v1_resource_store_nested_metadata_manifest_is_in_the_resource_set() {
    assert_shared_checkpoint_resource_blocks_but_independent_storage_commits(true).await;
}

#[tokio::test]
async fn v1_checkpoint_completed_sidecar_failure_never_acks_and_retry_releases_gate() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("state/files.json");
    let manager = new_manager(&path);
    let mut file = file(root.path(), "retry", "retry.bin");
    manager.save_file_state_exact(&file).await.unwrap();
    complete(&mut file, 0);
    let sidecar = sidecar(&file);
    tokio::fs::remove_file(&sidecar).await.unwrap();
    tokio::fs::create_dir(&sidecar).await.unwrap();
    let (subscriber, events) = checkpoint_timing::capture::subscriber();
    async {
        assert!(manager.save_file_state(&file).await.is_err());
        // Manifest success cannot turn a sidecar failure into reliable ACK.
        let manifest: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
        assert_eq!(
            manifest[&file.id]["verified_pieces"],
            serde_json::json!([true, false])
        );
        tokio::fs::remove_dir(&sidecar).await.unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            manager.save_file_state(&file),
        )
        .await
        .unwrap()
        .unwrap();
    }
    .with_subscriber(subscriber)
    .await;
    {
        let rows = events.lock().unwrap();
        let callers: Vec<_> = rows
            .iter()
            .filter(|event| event["message"] == "checkpoint caller timing")
            .collect();
        assert_eq!(callers.len(), 2);
        assert_eq!(callers[0]["success"], "false");
        assert_eq!(callers[1]["success"], "true");
        assert!(callers.iter().all(|event| event["completed"] == "true"));
        let writes: Vec<_> = rows
            .iter()
            .filter(|event| event["message"] == "checkpoint storage timing")
            .collect();
        assert_eq!(writes.len(), 2);
        assert_eq!(writes[0]["state_writes"], "1");
        assert_eq!(writes[1]["state_writes"], "2");
    }
    assert_eq!(
        manager
            .read_file_state(&sidecar)
            .await
            .unwrap()
            .verified_pieces,
        file.verified_pieces
    );
    file.finished_pieces.fill(false);
    file.verified_pieces.fill(false);
    file.downloaded = 0;
    file.refresh_selection_progress();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        manager.save_file_state_exact(&file),
    )
    .await
    .unwrap()
    .unwrap();
    let mut restored = new_manager(&path);
    restored.load_data().await.unwrap();
    assert_eq!(restored.files[&file.id].verified_pieces, vec![false, false]);
}
