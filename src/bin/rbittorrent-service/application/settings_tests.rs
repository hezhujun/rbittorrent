use std::path::Path;
use std::time::Duration;

use once_cell::sync::OnceCell;
use rbittorrent::file_manager::{FileDownloadStatus, FileItem, FileManager};
use rbittorrent::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
use rbittorrent::task_manager::{TorrentTaskManager, TorrentTaskStatus};
use tokio::sync::oneshot;

use super::AppState;

fn file(id: &str, directory: &Path) -> FileManager {
    FileManager::new(FileItem {
        id: id.to_owned(),
        metainfo: Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: format!("{id}.bin"),
                piece_length: 1,
                pieces: vec![[0; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
            },
        },
        metainfo_file_path: None,
        dir_path: Some(directory.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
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
    })
}

async fn controlled_task(
    state: &AppState,
    id: &str,
) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (stopped, stop_seen) = oneshot::channel();
    let (release, released) = oneshot::channel();
    state
        .torrent_manager
        .start(
            id.into(),
            file(id, &state.download_directory),
            |_, shutdown| async move {
                let mut shutdown = shutdown.subscribe();
                shutdown
                    .wait_for(|value| *value)
                    .await
                    .map_err(|e| e.to_string())?;
                let _ = stopped.send(());
                let _ = released.await;
                Ok(())
            },
        )
        .await
        .unwrap();
    (stop_seen, release)
}

#[tokio::test]
async fn settings_cancelled_request_finishes_accepted_save() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let (stop_seen, release) = controlled_task(&state, "active").await;
    let trackers = vec!["https://tracker.example/announce".to_owned()];
    let mut request = Box::pin(state.save_settings(trackers.clone(), 7, false, None, None));
    tokio::select! {
        result = &mut request => panic!("update finished before runner was released: {result:?}"),
        result = stop_seen => result.unwrap(),
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("task was not stopped"),
    }
    drop(request);
    release.send(()).unwrap();
    state.torrent_manager.wait_for_terminal("active").await;
    // Accepted updates own this transaction lock until publication/restart attempts finish.
    let _finished = state.managed_task_lock.lock().await;
    let persisted = state.public_trackers.load().await.unwrap();
    assert_eq!(persisted.trackers, trackers);
    assert_eq!(persisted.max_working_trackers, 7);
    assert!(!persisted.auto_resume_interrupted);
    assert_eq!(
        state.torrent_manager.public_trackers().await,
        persisted.trackers
    );
}

#[tokio::test]
async fn settings_save_failure_preserves_original_error_and_old_settings() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let old = state
        .save_settings(
            vec!["https://old.example/announce".into()],
            4,
            true,
            None,
            None,
        )
        .await
        .unwrap();
    let (stop_seen, release) = controlled_task(&state, "active").await;
    let release_runner = async {
        stop_seen.await.unwrap();
        release.send(()).unwrap();
    };
    let update = state.save_settings(vec!["not a tracker".into()], 9, false, None, None);
    let (result, ()) = tokio::join!(update, release_runner);
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("invalid public tracker URL"),
        "save cause was lost: {error}"
    );
    assert!(
        error.contains("failed to restart task active"),
        "rollback failure was lost: {error}"
    );
    assert_eq!(state.public_trackers.load().await.unwrap(), old);
    assert_eq!(state.torrent_manager.public_trackers().await, old.trackers);
    assert_eq!(
        state.torrent_manager.max_working_trackers().await,
        old.max_working_trackers
    );
    assert!(*state.auto_resume_interrupted.read().await);
}

#[tokio::test]
async fn settings_waits_for_service_task_control_before_stopping() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let (mut stop_seen, release) = controlled_task(&state, "active").await;
    let user_control = state.managed_task_lock.lock().await;
    let mut request = Box::pin(state.save_settings(vec![], 4, true, None, None));
    tokio::select! {
        result = &mut request => panic!("settings passed the user control lock: {result:?}"),
        _ = tokio::time::sleep(Duration::from_millis(30)) => {},
    }
    let stopped_while_locked = stop_seen.try_recv().is_ok();
    drop(user_control);
    release.send(()).unwrap();
    let _ = request.await;
    assert!(
        !stopped_while_locked,
        "settings bypassed the service task control transaction"
    );
}

#[tokio::test]
async fn settings_keeps_already_paused_task_stopped() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(
        TorrentTaskManager::with_pending_task_store(root.path()),
        root.path().into(),
    );
    let (stop_seen, release) = controlled_task(&state, "paused").await;
    state.torrent_manager.stop("paused").await.unwrap();
    stop_seen.await.unwrap();
    release.send(()).unwrap();
    state.torrent_manager.wait_for_terminal("paused").await;
    state
        .save_settings(vec![], 5, false, None, None)
        .await
        .unwrap();
    let snapshot = state.torrent_manager.get("paused").await.unwrap();
    assert_eq!(snapshot.status, TorrentTaskStatus::Stopped);
    assert_eq!(
        snapshot.stop_reason,
        Some(rbittorrent::task_stop_store::TorrentTaskStopReason::UserStopped)
    );
    assert_eq!(
        rbittorrent::task_stop_store::TaskStopReasonStore::new(root.path())
            .get("paused")
            .await
            .unwrap(),
        Some(rbittorrent::task_stop_store::TorrentTaskStopReason::UserStopped)
    );
}

#[tokio::test]
async fn settings_partial_restart_failure_attempts_every_stopped_task() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let (first_stopped, first_release) = controlled_task(&state, "a-first").await;
    let (last_stopped, last_release) = controlled_task(&state, "z-last").await;
    let runners = async {
        first_stopped.await.unwrap();
        first_release.send(()).unwrap();
        last_stopped.await.unwrap();
        last_release.send(()).unwrap();
    };
    let update = state.save_settings(vec![], 6, false, None, None);
    let (result, ()) = tokio::join!(update, runners);
    let error = result.unwrap_err().to_string();
    assert!(error.contains("failed to restart task a-first"), "{error}");
    assert!(error.contains("failed to restart task z-last"), "{error}");
    assert_eq!(
        state
            .public_trackers
            .load()
            .await
            .unwrap()
            .max_working_trackers,
        6
    );
    assert_eq!(state.torrent_manager.max_working_trackers().await, 6);
}

#[tokio::test]
async fn settings_concurrent_updates_finish_in_admission_order_after_waiter_cancellation() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let held = state.managed_task_lock.lock().await;
    let mut first = Box::pin(state.save_settings(
        vec!["https://first.example/announce".into()],
        3,
        true,
        None,
        None,
    ));
    let mut second = Box::pin(state.save_settings(
        vec!["https://last.example/announce".into()],
        8,
        false,
        None,
        None,
    ));
    assert!(futures_util::poll!(first.as_mut()).is_pending());
    assert!(futures_util::poll!(second.as_mut()).is_pending());
    drop(first);
    drop(held);
    let final_settings = second.await.unwrap();
    assert_eq!(final_settings.max_working_trackers, 8);
    assert_eq!(state.public_trackers.load().await.unwrap(), final_settings);
    assert_eq!(
        state.torrent_manager.public_trackers().await,
        final_settings.trackers
    );
    assert!(!*state.auto_resume_interrupted.read().await);
    assert!(state.drain_settings_updates().await.is_empty());
}

#[tokio::test]
async fn settings_shutdown_closes_admission_and_drains_without_late_restart() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(
        TorrentTaskManager::with_pending_task_store(root.path()),
        root.path().into(),
    );
    let (stop_seen, release) = controlled_task(&state, "active").await;
    let mut request = Box::pin(state.save_settings(vec![], 9, false, None, None));
    tokio::select! {
        result = &mut request => panic!("update ended before shutdown boundary: {result:?}"),
        result = stop_seen => result.unwrap(),
    }
    state.close_settings_updates();
    let late = state
        .save_settings(vec![], 20, true, None, None)
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(late, "service is shutting down");
    let mut first_drain = Box::pin(state.drain_settings_updates());
    assert!(futures_util::poll!(first_drain.as_mut()).is_pending());
    drop(first_drain); // Cancelling a drain must not cancel the accepted worker either.
    let mut manager_shutdown = Box::pin(state.torrent_manager.stop_all_for_service_shutdown());
    let _ = futures_util::poll!(manager_shutdown.as_mut());
    release.send(()).unwrap();
    let (saved, drained, stopped) =
        tokio::join!(request, state.drain_settings_updates(), manager_shutdown);
    assert_eq!(saved.unwrap().max_working_trackers, 9);
    assert!(drained.is_empty(), "{drained:?}");
    assert!(stopped.is_empty(), "{stopped:?}");
    state.torrent_manager.wait_for_all_terminal().await;
    assert!(state.torrent_manager.active_task_ids().await.is_empty());
    assert_eq!(
        state.torrent_manager.stop_reason("active").await,
        Some(rbittorrent::task_stop_store::TorrentTaskStopReason::ServiceShutdown)
    );
    assert_eq!(
        rbittorrent::task_stop_store::TaskStopReasonStore::new(root.path())
            .get("active")
            .await
            .unwrap(),
        Some(rbittorrent::task_stop_store::TorrentTaskStopReason::ServiceShutdown)
    );
    assert_eq!(
        state
            .public_trackers
            .load()
            .await
            .unwrap()
            .max_working_trackers,
        9
    );
}

#[tokio::test]
async fn settings_bounded_admission_wakes_unaccepted_waiters_on_shutdown() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let held = state.managed_task_lock.lock().await;
    let mut accepted = Vec::new();
    for _ in 0..crate::application::settings::MAX_ACCEPTED_UPDATES {
        let mut request = Box::pin(state.save_settings(vec![], 4, true, None, None));
        assert!(futures_util::poll!(request.as_mut()).is_pending());
        accepted.push(request);
    }
    let mut waiting = Box::pin(state.save_settings(vec![], 8, false, None, None));
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
    state.close_settings_updates();
    assert_eq!(
        waiting.await.unwrap_err().to_string(),
        "service is shutting down"
    );
    drop(accepted);
    drop(held);
    assert_eq!(
        state.drain_settings_updates().await.len(),
        crate::application::settings::MAX_ACCEPTED_UPDATES
    );
    assert!(
        !root
            .path()
            .join(".rbittorrent/public-trackers.json")
            .exists()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn settings_rename_then_directory_sync_failure_restores_verified_disk_value() {
    use std::os::unix::fs::PermissionsExt;
    struct RestorePermissions(std::path::PathBuf);
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
    }
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let old = state
        .save_settings(
            vec!["https://old.example/announce".into()],
            4,
            true,
            Some(1024),
            Some(2048),
        )
        .await
        .unwrap();
    let parent = root.path().join(".rbittorrent");
    let (stop_seen, release) = controlled_task(&state, "active").await;
    let mut request = Box::pin(state.save_settings(
        vec!["https://new.example/announce".into()],
        9,
        false,
        Some(8192),
        Some(4096),
    ));
    tokio::select! {
        result = &mut request => panic!("update ended before fault injection: {result:?}"),
        result = stop_seen => result.unwrap(),
    }
    let permissions = RestorePermissions(parent.clone());
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o300)).unwrap();
    // Opening the directory for sync must be denied, while known-child IO remains possible.
    // The test is meaningful under the ordinary service user, not a root test process.
    if std::fs::File::open(&parent).is_ok() {
        eprintln!(
            "settings post-rename fault test skipped: this process can open a mode-0300 directory"
        );
        drop(permissions);
        release.send(()).unwrap();
        let _ = request.await;
        return;
    }
    release.send(()).unwrap();
    let error = request.await.unwrap_err().to_string();
    drop(permissions);
    assert!(
        error.contains("failed to restore previous settings on disk"),
        "{error}"
    );
    assert!(error.contains("failed to restart task active"), "{error}");
    assert_eq!(state.transfer_limiter.limits(), (1024, 2048));
    assert_eq!(state.public_trackers.load().await.unwrap(), old);
    assert_eq!(state.torrent_manager.public_trackers().await, old.trackers);
    assert_eq!(
        state.torrent_manager.max_working_trackers().await,
        old.max_working_trackers
    );
}

#[tokio::test]
async fn settings_invalid_disk_snapshot_does_not_stop_tasks() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let parent = root.path().join(".rbittorrent");
    tokio::fs::create_dir_all(&parent).await.unwrap();
    let bytes = br#"{"trackers":[],"max_working_trackers":0,"auto_resume_interrupted":true}"#;
    tokio::fs::write(parent.join("public-trackers.json"), bytes)
        .await
        .unwrap();
    let (mut stopped, release) = controlled_task(&state, "active").await;
    let error = state
        .save_settings(vec![], 5, false, None, None)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("max working trackers must be greater than zero"),
        "{error}"
    );
    assert!(matches!(
        stopped.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert_eq!(
        tokio::fs::read(parent.join("public-trackers.json"))
            .await
            .unwrap(),
        bytes
    );
    state.torrent_manager.stop("active").await.unwrap();
    release.send(()).unwrap();
    state.torrent_manager.wait_for_terminal("active").await;
}

#[tokio::test]
async fn settings_checkpoint_stop_failure_recovers_the_current_stopped_task() {
    use rbittorrent::file_manager::{V2FileItem, V2FileManager};
    use rbittorrent::metainfo::{MetainfoV2, MetainfoV2Content, MetainfoV2File};
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let old = state
        .save_settings(vec![], 4, true, None, None)
        .await
        .unwrap();
    let item = V2FileItem::new(
        MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "bundle".into(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["payload.bin".into()],
                    length: 1,
                    pieces_root: Some([0x55; 32]),
                }],
            },
            piece_layers: Default::default(),
        },
        [0x44; 32],
        root.path().into(),
    )
    .unwrap();
    let id = item.id.clone();
    let checkpoints = root.path().join("checkpoints");
    let mut file_manager = V2FileManager::new(item);
    file_manager.enable_persistence(&checkpoints).await.unwrap();
    tokio::fs::create_dir_all(checkpoints.join(format!("{id}.v2.json")))
        .await
        .unwrap();
    let (stopped, stop_seen) = oneshot::channel();
    let (release, released) = oneshot::channel();
    state
        .torrent_manager
        .start_v2(id.clone(), file_manager, |_, shutdown| async move {
            let mut shutdown = shutdown.subscribe();
            shutdown
                .wait_for(|stop| *stop)
                .await
                .map_err(|error| error.to_string())?;
            stopped.send(()).unwrap();
            let _ = released.await;
            Ok(())
        })
        .await
        .unwrap();
    let release_runner = async {
        stop_seen.await.unwrap();
        release.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(
        state.save_settings(vec![], 8, false, None, None),
        release_runner
    );
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("failed to checkpoint torrent state"),
        "{error}"
    );
    assert!(
        error.contains(&format!("failed to restart task {id}")),
        "current stopped task was omitted: {error}"
    );
    assert!(!matches!(
        state.torrent_manager.get(&id).await.unwrap().status,
        TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
    ));
    assert_eq!(state.public_trackers.load().await.unwrap(), old);
}

#[tokio::test]
async fn settings_pre_stop_failure_does_not_wait_for_or_restart_running_task() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(
        TorrentTaskManager::with_pending_task_store(root.path()),
        root.path().into(),
    );
    let (mut stop_seen, release) = controlled_task(&state, "active").await;
    let obstacle = root.path().join(".rbittorrent/task-stop-reasons.json");
    tokio::fs::create_dir_all(&obstacle).await.unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        state.save_settings(vec![], 8, false, None, None),
    )
    .await
    .expect("a stop that failed before cancellation must not wait for the live runner");
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("failed to persist torrent stop reason"),
        "{error}"
    );
    assert!(
        !error.contains("failed to restart"),
        "running task must not enter rollback: {error}"
    );
    assert_eq!(
        state.torrent_manager.get("active").await.unwrap().status,
        TorrentTaskStatus::Running
    );
    assert!(matches!(
        stop_seen.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    tokio::fs::remove_dir(&obstacle).await.unwrap();
    state.torrent_manager.stop("active").await.unwrap();
    release.send(()).unwrap();
    state.torrent_manager.wait_for_terminal("active").await;
}

#[tokio::test]
async fn transfer_limit_only_update_keeps_running_tasks_and_invalid_update_keeps_quota() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let (mut stopped, release) = controlled_task(&state, "active").await;
    let runtime_trackers = vec!["https://runtime.example/announce".to_owned()];
    state
        .torrent_manager
        .set_public_trackers(runtime_trackers.clone())
        .await;
    let maximum = rbittorrent::task_manager::DEFAULT_MAX_WORKING_TRACKERS;
    let saved = tokio::time::timeout(
        Duration::from_secs(3),
        state.save_settings(vec![], maximum, true, Some(65_536), Some(262_144)),
    )
    .await
    .expect("quota update must not wait for a running task")
    .unwrap();
    assert_eq!(state.transfer_limiter.limits(), (65_536, 262_144));
    assert_eq!(state.public_trackers.load().await.unwrap(), saved);
    assert_eq!(
        state.torrent_manager.public_trackers().await,
        runtime_trackers
    );
    assert_eq!(
        state.torrent_manager.get("active").await.unwrap().status,
        TorrentTaskStatus::Running
    );
    assert!(matches!(
        stopped.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let invalid = rbittorrent::transfer_limits::MAX_RATE_BYTES_PER_SECOND + 1;
    assert!(
        state
            .save_settings(vec![], maximum, true, Some(invalid), Some(0))
            .await
            .is_err()
    );
    assert_eq!(state.transfer_limiter.limits(), (65_536, 262_144));
    assert_eq!(state.public_trackers.load().await.unwrap(), saved);
    assert!(matches!(
        stopped.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    state.torrent_manager.stop("active").await.unwrap();
    stopped.await.unwrap();
    release.send(()).unwrap();
    state.torrent_manager.wait_for_terminal("active").await;
}

#[tokio::test]
async fn queued_legacy_update_preserves_cancelled_waiters_durable_transfer_limits() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    let held = state.managed_task_lock.lock().await;
    let mut first = Box::pin(state.save_settings(vec![], 32, true, Some(65_536), Some(262_144)));
    let mut legacy = Box::pin(state.save_settings(vec![], 8, false, None, None));
    assert!(futures_util::poll!(first.as_mut()).is_pending());
    assert!(futures_util::poll!(legacy.as_mut()).is_pending());
    drop(first);
    drop(held);
    let saved = tokio::time::timeout(Duration::from_secs(3), legacy)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (saved.upload_limit_bytes, saved.download_limit_bytes),
        (65_536, 262_144)
    );
    assert_eq!(state.transfer_limiter.limits(), (65_536, 262_144));
    assert_eq!(state.public_trackers.load().await.unwrap(), saved);
    let restarted = AppState::new(TorrentTaskManager::new(), root.path().into());
    assert_eq!(restarted.transfer_limiter.limits(), (0, 0));
    assert_eq!(restarted.load_settings().await.unwrap(), saved);
    assert_eq!(restarted.transfer_limiter.limits(), (65_536, 262_144));
    assert!(state.drain_settings_updates().await.is_empty());
}

#[tokio::test]
async fn settings_rename_failure_keeps_both_active_transfer_limits() {
    let root = tempfile::tempdir().unwrap();
    let state = AppState::new(TorrentTaskManager::new(), root.path().into());
    state
        .save_settings(vec![], 4, true, Some(1024), Some(2048))
        .await
        .unwrap();
    let (stopped, release) = controlled_task(&state, "active").await;
    let mut update = Box::pin(state.save_settings(vec![], 8, true, Some(8192), Some(4096)));
    tokio::select! {
        result = &mut update => panic!("save ended before fault injection: {result:?}"),
        result = stopped => result.unwrap(),
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("update did not reach stop boundary"),
    }
    let path = root.path().join(".rbittorrent/public-trackers.json");
    let backup = path.with_extension("before.json");
    tokio::fs::rename(&path, &backup).await.unwrap();
    tokio::fs::create_dir(&path).await.unwrap();
    release.send(()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(3), update)
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(state.transfer_limiter.limits(), (1024, 2048));
    assert!(
        path.is_dir(),
        "failed rename must not replace the injected target"
    );
    tokio::fs::remove_dir(&path).await.unwrap();
    tokio::fs::rename(&backup, &path).await.unwrap();
    let saved = state.public_trackers.load().await.unwrap();
    assert_eq!(
        (saved.upload_limit_bytes, saved.download_limit_bytes),
        (1024, 2048)
    );
}
