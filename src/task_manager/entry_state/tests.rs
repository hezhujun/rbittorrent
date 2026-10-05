use super::*;
use crate::task_manager::{TorrentTaskManager, TorrentTaskStopReason, tests::file_manager};
use futures_util::poll;
use std::time::Duration;

const DEADLINE: Duration = Duration::from_secs(3);

#[tokio::test]
async fn accepted_user_stop_and_service_checkpoint_coexist_after_waiter_cancel() {
    let directory = tempfile::tempdir().unwrap();
    let manager = TorrentTaskManager::with_pending_task_store(directory.path());
    let (release, released) = tokio::sync::oneshot::channel();
    manager
        .start(
            "parallel-stop".into(),
            file_manager("parallel-stop"),
            move |_, shutdown| async move {
                let mut cancelled = shutdown.subscribe();
                cancelled.wait_for(|cancelled| *cancelled).await.unwrap();
                released.await.unwrap();
                Ok(())
            },
        )
        .await
        .unwrap();
    let (generation, owner) = {
        let tasks = manager.tasks.lock().await;
        let entry = &tasks["parallel-stop"];
        (entry.shutdown.clone(), entry.execution.running().unwrap())
    };
    let disk = manager
        .stop_reason_store
        .as_ref()
        .unwrap()
        .hold_write_lock()
        .await;
    let mut user = Box::pin(manager.stop("parallel-stop"));
    assert!(poll!(user.as_mut()).is_pending());
    assert!(
        !*generation.borrow(),
        "user Stop must persist before cancellation"
    );
    drop(user); // The accepted control worker still owns its durable intent.

    let mut service = Box::pin(manager.stop_all_for_service_shutdown());
    assert!(poll!(service.as_mut()).is_pending());
    {
        let tasks = manager.tasks.lock().await;
        let entry = &tasks["parallel-stop"];
        assert!(
            *generation.borrow(),
            "service must cancel before waiting on user intent"
        );
        assert_eq!(entry.phase().status, TorrentTaskStatus::Stopping);
        assert!(entry.operations.control().is_some());
        assert!(entry.operations.stop_checkpoint().is_some());
        assert!(Arc::ptr_eq(&entry.execution.running().unwrap(), &owner));
    }
    assert!(manager.tasks.try_lock().is_ok());
    drop(disk);
    release.send(()).unwrap();
    assert!(
        tokio::time::timeout(DEADLINE, service)
            .await
            .unwrap()
            .is_empty()
    );
    {
        let tasks = manager.tasks.lock().await;
        let entry = &tasks["parallel-stop"];
        assert_eq!(entry.phase().status, TorrentTaskStatus::Stopped);
        assert_eq!(entry.stop_reason, Some(TorrentTaskStopReason::UserStopped));
        assert!(entry.operations.control().is_none());
        assert!(entry.operations.stop_checkpoint().is_none());
        // Terminal publication and joining do not silently replace the retained owner.
        assert!(Arc::ptr_eq(&entry.execution.running().unwrap(), &owner));
    }
    assert_eq!(
        manager
            .stop_reason_store
            .as_ref()
            .unwrap()
            .get("parallel-stop")
            .await
            .unwrap(),
        Some(TorrentTaskStopReason::UserStopped)
    );
}

#[tokio::test]
async fn failed_worker_owner_survives_queued_recovery_until_explicit_stop() {
    let manager = TorrentTaskManager::new();
    manager
        .start(
            "recoverable".into(),
            file_manager("recoverable"),
            |_, _| async { Err("previous attempt failed".into()) },
        )
        .await
        .unwrap();
    tokio::time::timeout(DEADLINE, manager.wait_for_terminal("recoverable"))
        .await
        .unwrap();
    let (generation, owner) = {
        let tasks = manager.tasks.lock().await;
        let entry = &tasks["recoverable"];
        assert!(matches!(
            entry.phase().status,
            TorrentTaskStatus::Failed { .. }
        ));
        (entry.shutdown.clone(), entry.execution.running().unwrap())
    };
    assert_eq!(manager.admit_interrupted_recovery().await, ["recoverable"]);
    {
        let tasks = manager.tasks.lock().await;
        let entry = &tasks["recoverable"];
        assert!(matches!(
            entry.phase().status,
            TorrentTaskStatus::Failed { .. }
        ));
        assert_eq!(
            entry.phase().recovery,
            Some(TorrentTaskRecoveryPhase::Queued)
        );
        assert!(!entry.shutdown.same_channel(&generation));
        assert!(Arc::ptr_eq(&entry.execution.running().unwrap(), &owner));
    }
    let mut waiting = Box::pin(manager.wait_for_terminal("recoverable"));
    assert!(
        poll!(waiting.as_mut()).is_pending(),
        "visible Failed cannot hide an admitted recovery owner"
    );
    tokio::time::timeout(DEADLINE, manager.stop("recoverable"))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(DEADLINE, waiting).await.unwrap();
    let tasks = manager.tasks.lock().await;
    let entry = &tasks["recoverable"];
    assert_eq!(entry.phase().status, TorrentTaskStatus::Stopped);
    assert_eq!(entry.phase().recovery, None);
    assert!(entry.operations.control().is_none());
    assert!(entry.operations.stop_checkpoint().is_none());
    assert!(Arc::ptr_eq(&entry.execution.running().unwrap(), &owner));
}
