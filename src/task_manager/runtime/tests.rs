use super::*;
use crate::task_manager::tests::file_manager;

#[tokio::test]
async fn runtime_reads_follow_current_state_instead_of_a_query_copy() {
    let shared = Arc::new(Mutex::new(SharedDownloadState::from_file_manager(
        file_manager("live"),
    )));
    let state = TorrentTaskState::V1(Arc::clone(&shared));
    {
        let mut shared = shared.lock().await;
        shared.file_manager.metainfo.announce = "https://configured.example/announce".into();
        shared.configure_tex_trackers(false, ["https://tex.example/announce"]);
    }
    assert_eq!(state.public_tracker_urls().await.len(), 2);
    assert_eq!(state.discovery_identity().await, Some((false, true, 1)));
    shared.lock().await.file_manager.metainfo.private = true;
    assert!(state.public_tracker_urls().await.is_empty());
    assert_eq!(state.discovery_identity().await, Some((true, true, 1)));
    assert!(state.checkpoint().unwrap().save().await.is_ok());
}

#[tokio::test]
async fn blocked_manual_failure_does_not_publish_into_a_replacement_generation() {
    let manager = TorrentTaskManager::new();
    manager
        .restore_checkpoint_stopped("manual".into(), file_manager("manual"), None)
        .await
        .unwrap();
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    sender.try_send(Vec::new()).unwrap();
    {
        let mut tasks = manager.tasks.lock().await;
        let entry = tasks.get_mut("manual").unwrap();
        entry.execution.publish_status(TorrentTaskStatus::Running);
        entry.manual_peer_sender = Some(sender);
    }
    let delivery = manager.add_manual_peer("manual", "127.0.0.1:6881");
    tokio::pin!(delivery);
    assert!(futures_util::poll!(&mut delivery).is_pending());
    {
        let mut tasks = manager.tasks.lock().await;
        let entry = tasks.get_mut("manual").unwrap();
        assert_eq!(entry.peer_diagnostics.snapshot().len(), 1);
        let (generation, held) = watch::channel(false);
        entry.shutdown = generation;
        entry._shutdown_receiver = held;
        entry.peer_diagnostics = PeerDiagnostics::default();
        entry.manual_peer_sender = None;
    }
    drop(receiver);
    assert_eq!(delivery.await, Err(TorrentTaskPeerError::PeerQueueClosed));
    assert!(
        manager.tasks.lock().await["manual"]
            .peer_diagnostics
            .snapshot()
            .is_empty()
    );
}
