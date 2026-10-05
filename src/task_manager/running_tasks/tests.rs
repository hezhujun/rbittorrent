use std::time::Duration;

use tokio::sync::oneshot;

use super::*;
use crate::task_manager::tests::{file_manager, v2_file_manager};
use crate::task_manager::{TorrentTaskRestartError, TorrentTaskStopReason};

const DEADLINE: Duration = Duration::from_secs(5);

async fn panic_while_running() -> Result<(), String> {
    panic!("download panic fixture");
}

#[tokio::test]
async fn cancelled_owner_wait_keeps_handles_for_concurrent_and_later_waiters() {
    let owner = RunningTasks::default();
    let (release, finish) = oneshot::channel();
    owner.spawn("first".into(), async move {
        finish.await.unwrap();
    });
    let mut cancelled = Box::pin(owner.wait());
    assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
    drop(cancelled);

    let mut first = Box::pin(owner.wait());
    let mut second = Box::pin(owner.wait());
    assert!(futures_util::poll!(first.as_mut()).is_pending());
    assert!(futures_util::poll!(second.as_mut()).is_pending());
    release.send(()).unwrap();
    tokio::time::timeout(DEADLINE, async { tokio::join!(first, second) })
        .await
        .expect("all observers must join the retained worker");

    let (release, finish) = oneshot::channel();
    owner.spawn("later".into(), async move {
        finish.await.unwrap();
    });
    let mut later = Box::pin(owner.wait());
    assert!(futures_util::poll!(later.as_mut()).is_pending());
    release.send(()).unwrap();
    tokio::time::timeout(DEADLINE, later)
        .await
        .expect("waiting must not permanently seal new running work");
}

#[tokio::test(start_paused = true)]
async fn single_and_all_terminal_waiters_observe_completion_without_polling_time() {
    let manager = TorrentTaskManager::new();
    let (release, finish) = oneshot::channel();
    manager
        .start(
            "task".into(),
            file_manager("task"),
            move |_, _| async move {
                finish.await.unwrap();
                Ok(())
            },
        )
        .await
        .unwrap();
    let mut cancelled = Box::pin(manager.wait_for_terminal("task"));
    let mut one = Box::pin(manager.wait_for_terminal("task"));
    let mut all = Box::pin(manager.wait_for_all_terminal());
    assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
    assert!(futures_util::poll!(one.as_mut()).is_pending());
    assert!(futures_util::poll!(all.as_mut()).is_pending());
    drop(cancelled);
    let started = tokio::time::Instant::now();
    release.send(()).unwrap();
    tokio::time::timeout(DEADLINE, async { tokio::join!(one, all) })
        .await
        .expect("terminal publication must wake every waiter");
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(
        manager.get("task").await.unwrap().status,
        TorrentTaskStatus::Completed
    );
}

#[tokio::test]
async fn v1_task_factory_panic_is_published_as_failed() {
    let manager = TorrentTaskManager::new();
    manager
        .start(
            "panic".into(),
            file_manager("panic"),
            |_, _| -> std::future::Ready<Result<(), String>> { panic!("factory panic fixture") },
        )
        .await
        .unwrap();
    tokio::time::timeout(DEADLINE, manager.wait_for_terminal("panic"))
        .await
        .expect("factory panic must not leave the task Running");
    assert_eq!(
        manager.get("panic").await.unwrap().status,
        TorrentTaskStatus::Failed {
            error: "download worker panicked".into()
        }
    );
}

#[tokio::test]
async fn v2_task_future_panic_uses_the_same_failed_completion() {
    let root = tempfile::tempdir().unwrap();
    let file = v2_file_manager(root.path().to_path_buf());
    let id = file.file().id.clone();
    let manager = TorrentTaskManager::new();
    manager
        .start_v2(id.clone(), file, |_, _| panic_while_running())
        .await
        .unwrap();
    tokio::time::timeout(DEADLINE, manager.wait_for_terminal(&id))
        .await
        .expect("v2 panic must not leave the task Running");
    assert_eq!(
        manager.get(&id).await.unwrap().status,
        TorrentTaskStatus::Failed {
            error: "download worker panicked".into()
        }
    );
}

#[tokio::test]
async fn old_generation_panic_cannot_publish_over_its_replacement() {
    let manager = TorrentTaskManager::new();
    let (release, finish) = oneshot::channel();
    manager
        .start(
            "same".into(),
            file_manager("same"),
            move |_, _| async move {
                finish.await.unwrap();
                panic_while_running().await
            },
        )
        .await
        .unwrap();
    let old_owner = {
        let mut tasks = manager.tasks.lock().await;
        let entry = tasks.get_mut("same").unwrap();
        let old = entry.execution.take_running_for_test().unwrap();
        let (generation, receiver) = watch::channel(false);
        entry.shutdown = generation;
        entry._shutdown_receiver = receiver;
        entry.execution.publish_status(TorrentTaskStatus::Failed {
            error: "replacement state".into(),
        });
        old
    };
    release.send(()).unwrap();
    tokio::time::timeout(DEADLINE, old_owner.wait())
        .await
        .unwrap();
    assert_eq!(
        manager.get("same").await.unwrap().status,
        TorrentTaskStatus::Failed {
            error: "replacement state".into()
        }
    );
}

#[tokio::test]
async fn stopped_worker_panic_waits_for_checkpoint_and_keeps_its_failure_priority() {
    let manager = TorrentTaskManager::new();
    let (release, finish) = oneshot::channel();
    let (entered, observed) = oneshot::channel();
    manager
        .start(
            "task".into(),
            file_manager("task"),
            move |_, _| async move {
                finish.await.unwrap();
                entered.send(()).unwrap();
                panic_while_running().await
            },
        )
        .await
        .unwrap();
    let (checkpoint, pending) = watch::channel(None);
    {
        let mut tasks = manager.tasks.lock().await;
        let entry = tasks.get_mut("task").unwrap();
        entry.execution.publish_status(TorrentTaskStatus::Stopping);
        entry.shutdown.send_replace(true);
        entry.operations.install_stop_checkpoint(pending);
    }
    let mut terminal = Box::pin(manager.wait_for_terminal("task"));
    assert!(futures_util::poll!(terminal.as_mut()).is_pending());
    release.send(()).unwrap();
    tokio::time::timeout(DEADLINE, observed)
        .await
        .unwrap()
        .unwrap();
    assert!(futures_util::poll!(terminal.as_mut()).is_pending());
    assert_eq!(
        manager.get("task").await.unwrap().status,
        TorrentTaskStatus::Stopping
    );
    checkpoint.send_replace(Some(Err("checkpoint fixture failed".into())));
    tokio::time::timeout(DEADLINE, terminal).await.unwrap();
    assert_eq!(
        manager.get("task").await.unwrap().status,
        TorrentTaskStatus::Failed {
            error: "checkpoint fixture failed".into()
        }
    );
}

#[tokio::test]
async fn cancelled_service_shutdown_waiter_keeps_the_running_owner() {
    let manager = TorrentTaskManager::new();
    let (cancelled, observed) = oneshot::channel();
    let (release, finish) = oneshot::channel();
    manager
        .start(
            "task".into(),
            file_manager("task"),
            move |_, shutdown| async move {
                let mut shutdown = shutdown.subscribe();
                shutdown.wait_for(|value| *value).await.unwrap();
                cancelled.send(()).unwrap();
                finish.await.unwrap();
                Ok(())
            },
        )
        .await
        .unwrap();
    let mut first = Box::pin(manager.stop_all_for_service_shutdown());
    assert!(futures_util::poll!(first.as_mut()).is_pending());
    drop(first);
    tokio::time::timeout(DEADLINE, observed)
        .await
        .unwrap()
        .unwrap();
    let mut second = Box::pin(manager.stop_all_for_service_shutdown());
    assert!(futures_util::poll!(second.as_mut()).is_pending());
    release.send(()).unwrap();
    assert!(
        tokio::time::timeout(DEADLINE, second)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        manager.get("task").await.unwrap().status,
        TorrentTaskStatus::Stopped
    );
    assert_eq!(
        manager.stop_reason("task").await,
        Some(TorrentTaskStopReason::ServiceShutdown)
    );
    assert!(
        manager
            .start("late".into(), file_manager("late"), |_, _| async { Ok(()) })
            .await
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn queued_recovery_without_a_source_wakes_terminal_waiters() {
    let manager = TorrentTaskManager::new();
    manager
        .restore_checkpoint_stopped("queued".into(), file_manager("queued"), None)
        .await
        .unwrap();
    assert_eq!(manager.admit_interrupted_recovery().await, ["queued"]);
    let mut terminal = Box::pin(manager.wait_for_terminal("queued"));
    assert!(futures_util::poll!(terminal.as_mut()).is_pending());
    let started = tokio::time::Instant::now();
    assert_eq!(
        manager
            .resume_recovery_task("queued", std::path::PathBuf::new())
            .await,
        Err(TorrentTaskRestartError::SourceUnavailable)
    );
    tokio::time::timeout(DEADLINE, terminal).await.unwrap();
    assert_eq!(started.elapsed(), Duration::ZERO);
}
