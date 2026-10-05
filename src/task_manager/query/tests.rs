use super::*;
use crate::task_manager::tests::{file_manager, v2_file_manager};

fn header(id: &str) -> TaskQueryHeader {
    TaskQueryHeader {
        id: id.into(),
        status: TorrentTaskStatus::Stopped,
        started_at: 17,
        source_type: TorrentTaskSourceType::Unknown,
        stop_reason: None,
        peer_diagnostics: Vec::new(),
    }
}

#[tokio::test]
async fn captured_query_is_owned_and_assembly_does_not_relock_runtime() {
    let mut files = file_manager("captured");
    files.dir_path = Some("/downloads".into());
    files.verified_pieces[0] = true;
    files.metainfo.announce = "https://tracker.example/announce".into();
    let shared = Arc::new(Mutex::new(SharedDownloadState::from_file_manager(files)));
    let state = TorrentTaskState::V1(Arc::clone(&shared));
    let captured = state.query_snapshot().await;

    // Keep the real runtime locked while assembling the already-owned read model.
    let mut live = shared.lock().await;
    live.file_manager.metainfo.info.name = "later.bin".into();
    live.file_manager.verified_pieces[0] = false;
    let snapshot = assemble_snapshot(header("captured"), captured, None);
    assert_eq!(snapshot.name, "captured.bin");
    assert_eq!(
        snapshot.download_path.as_deref(),
        Some("/downloads/captured.bin")
    );
    assert_eq!((snapshot.selected_pieces, snapshot.verified_pieces), (1, 1));
    assert_eq!(snapshot.file_count, 1);
    assert_eq!(snapshot.files[0].path, "captured.bin");
    assert_eq!(snapshot.files[0].size, 1);
    assert_eq!(snapshot.protocol, "v1");
    drop(live);

    let next = assemble_snapshot(header("captured"), state.query_snapshot().await, None);
    assert_eq!(next.name, "later.bin");
    assert_eq!(next.verified_pieces, 0);
}

#[tokio::test]
async fn blocked_get_and_list_keep_bound_instance_after_replacement() {
    for use_list in [false, true] {
        let manager = TorrentTaskManager::new();
        manager
            .restore_checkpoint_stopped("same".into(), file_manager("same"), None)
            .await
            .unwrap();
        let old_telemetry = TrackerTelemetry::default();
        old_telemetry.configure_discovery(true, false, false, false);
        manager
            .tracker_telemetry
            .write()
            .await
            .insert("same".into(), old_telemetry);
        let old_shared = manager.shared_state("same").await.unwrap();
        let old_guard = old_shared.lock().await;
        let query = async {
            if use_list {
                let mut snapshots = manager.list().await;
                assert_eq!(snapshots.len(), 1);
                snapshots.pop().unwrap()
            } else {
                manager
                    .get("same")
                    .await
                    .expect("registered task remains visible")
            }
        };
        tokio::pin!(query);
        assert!(futures_util::poll!(&mut query).is_pending());

        let mut replacement = file_manager("same");
        replacement.metainfo.info.name = "replacement.bin".into();
        {
            let mut tasks = manager.tasks.lock().await;
            let entry = tasks.get_mut("same").unwrap();
            let (generation, held) = watch::channel(false);
            entry.shutdown = generation;
            entry._shutdown_receiver = held;
            entry.state = TorrentTaskState::V1(Arc::new(Mutex::new(
                SharedDownloadState::from_file_manager(replacement),
            )));
            entry.execution.publish_status(TorrentTaskStatus::Failed {
                error: "replacement failure".into(),
            });
        }
        manager
            .tracker_telemetry
            .write()
            .await
            .insert("same".into(), TrackerTelemetry::default());
        drop(old_guard);

        let bound = query.await;
        assert_eq!(bound.name, "same.bin");
        assert_eq!(bound.status, TorrentTaskStatus::Stopped);
        assert_eq!(
            bound
                .trackers
                .iter()
                .find(|row| row.url == "DHT")
                .unwrap()
                .status,
            "enabled"
        );
        let next = manager.get("same").await.unwrap();
        assert_eq!(next.name, "replacement.bin");
        assert_eq!(
            next.status,
            TorrentTaskStatus::Failed {
                error: "replacement failure".into()
            }
        );
        assert_eq!(
            next.trackers
                .iter()
                .find(|row| row.url == "DHT")
                .unwrap()
                .status,
            "disabled"
        );
    }
}

#[tokio::test]
async fn v2_query_counts_selected_verified_intersection_and_keeps_file_layout() {
    let mut files = v2_file_manager(PathBuf::from("/downloads"));
    files.selected_pieces[0] = false;
    files.verified_pieces[0] = true;
    let shared = Arc::new(Mutex::new(SharedV2DownloadState::new(files)));
    let state = TorrentTaskState::V2(Arc::clone(&shared));
    let snapshot = assemble_snapshot(header("v2"), state.query_snapshot().await, None);
    assert_eq!((snapshot.selected_pieces, snapshot.verified_pieces), (0, 0));
    assert_eq!(snapshot.protocol, "v2");
    assert_eq!(snapshot.piece_size, 16 * 1024);
    assert_eq!(
        snapshot.download_path.as_deref(),
        Some("/downloads/v2-bundle")
    );
    assert_eq!(snapshot.file_count, 1);
    assert_eq!(snapshot.files[0].path, "payload.bin");
    assert_eq!(snapshot.files[0].size, 1);

    shared.lock().await.file_manager.selected_pieces[0] = true;
    let next = state.query_snapshot().await;
    assert_eq!((next.selected_pieces, next.verified_pieces), (1, 1));
}
