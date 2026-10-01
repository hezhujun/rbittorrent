//! Recovery admission is visible before preparation and outlives its requester.
use super::control::TaskControl;
use super::{
    TorrentTaskManager, TorrentTaskRestartError, TorrentTaskState, TorrentTaskStatus,
    TorrentTaskStopError, TorrentTaskStopReason,
};
use crate::torrent_runner::{PrepareOutcome, TrackerPreparationCleanup, create_peer_id};
use crate::tracker::tracker_manager::TrackerManager;
use futures_util::FutureExt;
use serde::Serialize;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentTaskRecoveryPhase {
    Queued,
    Preparing,
}

impl TorrentTaskManager {
    /// Enroll the whole startup batch before its first expensive preparation.
    /// Explicit user pauses are never enrolled. Existing snapshots remain readable.
    pub async fn admit_interrupted_recovery(&self) -> Vec<String> {
        let mut tasks = self.tasks.lock().await;
        if self.shutting_down.load(Ordering::Acquire) {
            return Vec::new();
        }
        let mut ids = Vec::new();
        for (id, entry) in tasks.iter_mut() {
            if entry.recovery.is_none()
                && entry.control.is_none()
                && matches!(
                    entry.status,
                    TorrentTaskStatus::Stopped | TorrentTaskStatus::Failed { .. }
                )
                && entry.stop_reason != Some(TorrentTaskStopReason::UserStopped)
            {
                let (shutdown, receiver) = watch::channel(false);
                entry.shutdown = shutdown;
                entry._shutdown_receiver = receiver;
                entry.recovery = Some(TorrentTaskRecoveryPhase::Queued);
                ids.push(id.clone());
            }
        }
        ids.sort();
        ids
    }

    pub async fn recovery_phase(&self, id: &str) -> Option<TorrentTaskRecoveryPhase> {
        self.tasks
            .lock()
            .await
            .get(id)
            .and_then(|entry| entry.recovery)
    }

    pub(super) async fn refresh_recovery_snapshot(
        &self,
        id: &str,
        generation: &watch::Sender<bool>,
        state: TorrentTaskState,
    ) {
        let mut tasks = self.tasks.lock().await;
        if let Some(entry) = tasks.get_mut(id)
            && entry.recovery == Some(TorrentTaskRecoveryPhase::Preparing)
            && entry.shutdown.same_channel(generation)
            && !matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
        {
            entry.state = state;
        }
    }

    /// Resume one admitted item. Dropping this waiter does not cancel ownership.
    /// `false` denotes a queued item cancelled/skipped before running publication.
    pub async fn resume_recovery_task(
        &self,
        id: &str,
        download_directory: PathBuf,
    ) -> Result<bool, TorrentTaskRestartError> {
        self.resume_recovery_with(
            id,
            move |manager, id, source, state, generation| async move {
                match state {
                    TorrentTaskState::PendingMetadata { name, is_v2 } => {
                        let source_type = super::classify_source(&source);
                        let cleanup = if source_type == super::TorrentTaskSourceType::Magnet {
                            TrackerPreparationCleanup::for_source(
                                &source,
                                Arc::new(TrackerManager::new()),
                                create_peer_id(),
                            )
                            .map_err(|error| error.to_string())?
                        } else {
                            None
                        };
                        let worker_cleanup = cleanup.clone();
                        manager
                            .add_pending_for_generation(
                                id,
                                name,
                                source_type,
                                is_v2,
                                source,
                                cleanup,
                                Some(generation),
                                move |manager, source, generation| {
                                    let directory = download_directory.clone();
                                    let cleanup = worker_cleanup.clone();
                                    async move {
                                        if source_type == super::TorrentTaskSourceType::TorrentFile
                                            && is_v2 == Some(true)
                                        {
                                            manager
                                                .start_v2_torrent_with_shutdown(
                                                    source, directory, generation,
                                                )
                                                .await
                                                .map(PrepareOutcome::Ready)
                                        } else {
                                            let (tracker, peer_id) = cleanup.map_or_else(
                                                || {
                                                    (
                                                        Arc::new(TrackerManager::new()),
                                                        create_peer_id(),
                                                    )
                                                },
                                                |cleanup| (cleanup.tracker(), cleanup.peer_id()),
                                            );
                                            manager
                                                .start_torrent_with_tracker_and_shutdown_outcome(
                                                    source, directory, tracker, peer_id, generation,
                                                )
                                                .await
                                        }
                                    }
                                },
                            )
                            .await
                            .map(|_| ())
                    }
                    TorrentTaskState::V1(_) => manager
                        .start_torrent_with_tracker_and_shutdown(
                            source,
                            download_directory,
                            Arc::new(TrackerManager::new()),
                            create_peer_id(),
                            generation,
                        )
                        .await
                        .map(|_| ()),
                    TorrentTaskState::V2(_) => manager
                        .start_v2_torrent_with_shutdown(source, download_directory, generation)
                        .await
                        .map(|_| ()),
                }
            },
        )
        .await
    }

    async fn resume_recovery_with<F, Fut>(
        &self,
        id: &str,
        prepare: F,
    ) -> Result<bool, TorrentTaskRestartError>
    where
        F: FnOnce(Self, String, String, TorrentTaskState, watch::Sender<bool>) -> Fut
            + Send
            + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        let registration = self.registration.lock().await;
        let (source, state, generation, control) = {
            let mut tasks = Self::lock_after_pending_source_write(&self.tasks, id).await;
            if self.shutting_down.load(Ordering::Acquire) {
                return Ok(false);
            }
            let Some(entry) = tasks.get_mut(id) else {
                return Ok(false);
            };
            if entry.recovery != Some(TorrentTaskRecoveryPhase::Queued) || *entry.shutdown.borrow()
            {
                return Ok(false);
            }
            let Some(source) = entry.source.clone() else {
                entry.recovery = None;
                return Err(TorrentTaskRestartError::SourceUnavailable);
            };
            entry.recovery = Some(TorrentTaskRecoveryPhase::Preparing);
            (
                source,
                entry.state.clone(),
                entry.shutdown.clone(),
                TaskControl::admit(entry),
            )
        };
        let manager = self.clone();
        let id = id.to_owned();
        let worker_id = id.clone();
        let (finished, mut completion) = watch::channel(None);
        let worker = tokio::spawn(async move {
            // Clearing running intent is serialized with accepted Stop before any
            // preparation. The publication path must not clear that marker again.
            let intent = if let Some(store) = &manager.stop_reason_store {
                store
                    .remove(&worker_id)
                    .await
                    .map_err(|error| error.to_string())
            } else {
                Ok(())
            };
            {
                let mut tasks = manager.tasks.lock().await;
                if intent.is_ok()
                    && let Some(entry) = tasks.get_mut(&worker_id)
                    && entry.shutdown.same_channel(&generation)
                    && !*generation.borrow()
                {
                    entry.stop_reason = None;
                }
                control.finish(
                    tasks.get_mut(&worker_id),
                    intent
                        .clone()
                        .map_err(TorrentTaskStopError::StopReasonPersistenceFailed),
                );
            }
            let mut ran_prepare = false;
            let result = match intent {
                Err(error) => Err(error),
                Ok(()) if *generation.borrow() => Ok(()),
                Ok(()) => {
                    ran_prepare = true;
                    std::panic::AssertUnwindSafe(prepare(
                        manager.clone(),
                        worker_id.clone(),
                        source,
                        state,
                        generation.clone(),
                    ))
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|_| Err("recovery preparation worker panicked".into()))
                }
            };
            // An accepted Stop owns the durable pause. Wait for it before publishing
            // terminal status; otherwise Remove could race its final writes.
            let mut tasks = Self::lock_after_pending_source_write(&manager.tasks, &worker_id).await;
            let cancelled = *generation.borrow();
            if let Some(entry) = tasks.get_mut(&worker_id)
                && entry.shutdown.same_channel(&generation)
                && entry.recovery == Some(TorrentTaskRecoveryPhase::Preparing)
                && !(ran_prepare
                    && result.is_ok()
                    && matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
                    && matches!(
                        entry.status,
                        TorrentTaskStatus::ResolvingMetadata
                            | TorrentTaskStatus::WaitingForRetry { .. }
                            | TorrentTaskStatus::Stopping
                    ))
            {
                entry.recovery = None;
                entry.status = if cancelled {
                    TorrentTaskStatus::Stopped
                } else {
                    match &result {
                        Err(error) => TorrentTaskStatus::Failed {
                            error: error.clone(),
                        },
                        // A successful production preparation replaces the entry;
                        // this path also supports a no-runtime test preparation.
                        Ok(()) => TorrentTaskStatus::Stopped,
                    }
                };
            }
            finished.send_replace(Some(if cancelled {
                Ok(false)
            } else {
                result
                    .map(|()| true)
                    .map_err(TorrentTaskRestartError::StartFailed)
            }));
        });
        self.recovery_workers.register(id, worker).await;
        drop(registration);
        completion
            .wait_for(Option::is_some)
            .await
            .map_err(|_| {
                TorrentTaskRestartError::StartFailed(
                    "recovery owner closed without completion".into(),
                )
            })?
            .as_ref()
            .expect("recovery completion present")
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::super::TorrentTaskRemoveError;
    use super::super::tests::{file_manager, v2_file_manager};
    use super::*;
    use std::time::Duration;
    use tempfile::tempdir;
    use tokio::sync::oneshot;

    async fn restore(manager: &TorrentTaskManager, id: &str) {
        manager
            .restore_stopped(id.into(), file_manager(id), "missing.torrent".into())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn recovery_queued_stop_persists_pause_and_never_prepares() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        restore(&manager, "queued").await;
        restore(&manager, "paused").await;
        manager
            .tasks
            .lock()
            .await
            .get_mut("paused")
            .unwrap()
            .stop_reason = Some(TorrentTaskStopReason::UserStopped);
        assert_eq!(manager.admit_interrupted_recovery().await, vec!["queued"]);
        assert_eq!(
            manager.recovery_phase("queued").await,
            Some(TorrentTaskRecoveryPhase::Queued)
        );
        assert_eq!(
            manager.remove("queued").await,
            Err(TorrentTaskRemoveError::Active)
        );
        manager.stop("queued").await.unwrap();
        assert_eq!(
            manager
                .stop_reason_store
                .as_ref()
                .unwrap()
                .get("queued")
                .await
                .unwrap(),
            Some(TorrentTaskStopReason::UserStopped)
        );
        assert!(
            !manager
                .resume_recovery_with("queued", |_, _, _, _, _| async {
                    panic!("cancelled queue must not prepare")
                })
                .await
                .unwrap()
        );
        assert!(manager.admit_interrupted_recovery().await.is_empty());
        manager.remove("queued").await.unwrap();
    }

    #[tokio::test]
    async fn recovery_cancelled_waiter_keeps_owner_and_blocks_remove_until_io_finishes() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        restore(&manager, "preparing").await;
        manager.admit_interrupted_recovery().await;
        let (started, observed) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let waiter_manager = manager.clone();
        let waiter = tokio::spawn(async move {
            waiter_manager
                .resume_recovery_with("preparing", move |_, _, _, _, generation| async move {
                    started.send(generation.clone()).unwrap();
                    released.await.unwrap(); // models the currently awaited real I/O
                    assert!(*generation.borrow());
                    Err("cooperative preparation cancelled".into())
                })
                .await
        });
        let generation = observed.await.unwrap();
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        manager.stop("preparing").await.unwrap();
        assert!(*generation.borrow());
        assert_eq!(
            manager.get("preparing").await.unwrap().status,
            TorrentTaskStatus::Stopping
        );
        assert_eq!(
            manager.remove("preparing").await,
            Err(TorrentTaskRemoveError::Active)
        );
        assert!(
            tokio::time::timeout(
                Duration::from_millis(20),
                manager.wait_for_terminal("preparing")
            )
            .await
            .is_err()
        );
        release.send(()).unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            manager.wait_for_terminal("preparing"),
        )
        .await
        .unwrap();
        assert_eq!(
            manager.get("preparing").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        manager.remove("preparing").await.unwrap();
        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
        assert!(manager.get("preparing").await.is_none());
    }

    #[tokio::test]
    async fn recovery_shutdown_cancels_entire_queue_before_joining_preparation() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        restore(&manager, "active").await;
        restore(&manager, "queued").await;
        manager.admit_interrupted_recovery().await;
        let (started, observed) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let waiter_manager = manager.clone();
        let waiter = tokio::spawn(async move {
            waiter_manager
                .resume_recovery_with("active", move |_, _, _, _, generation| async move {
                    started.send(generation).unwrap();
                    released.await.unwrap();
                    Ok(())
                })
                .await
        });
        let mut generation = observed.await.unwrap().subscribe();
        let shutdown_manager = manager.clone();
        let shutdown =
            tokio::spawn(async move { shutdown_manager.stop_all_for_service_shutdown().await });
        generation.wait_for(|cancelled| *cancelled).await.unwrap();
        assert_eq!(manager.recovery_phase("queued").await, None);
        assert!(!shutdown.is_finished());
        assert!(
            !manager
                .resume_recovery_task("queued", directory.path().to_path_buf())
                .await
                .unwrap()
        );
        release.send(()).unwrap();
        assert!(!waiter.await.unwrap().unwrap());
        assert!(shutdown.await.unwrap().is_empty());
        for id in ["active", "queued"] {
            assert_eq!(
                manager.get(id).await.unwrap().status,
                TorrentTaskStatus::Stopped
            );
            assert_eq!(
                manager
                    .stop_reason_store
                    .as_ref()
                    .unwrap()
                    .get(id)
                    .await
                    .unwrap(),
                Some(TorrentTaskStopReason::ServiceShutdown)
            );
        }
    }

    #[tokio::test]
    async fn recovery_stop_all_includes_v2_queued_and_retains_original_progress() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let files = v2_file_manager(directory.path().to_path_buf());
        let id = files.file().id.clone();
        manager
            .restore_v2_stopped(id.clone(), files, "v2.torrent".into())
            .await
            .unwrap();
        let before = manager.get(&id).await.unwrap();
        assert_eq!(manager.admit_interrupted_recovery().await, vec![id.clone()]);
        assert!(manager.stop_all().await.is_empty());
        let after = manager.get(&id).await.unwrap();
        assert_eq!(before.downloaded_bytes, after.downloaded_bytes);
        assert_eq!(before.left_bytes, after.left_bytes);
        assert_eq!(manager.recovery_phase(&id).await, None);
        assert!(
            !manager
                .resume_recovery_task(&id, directory.path().to_path_buf())
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn recovery_failure_preserves_entry_source_and_checkpoint_snapshot() {
        let manager = TorrentTaskManager::new();
        restore(&manager, "failed").await;
        let before = manager.get("failed").await.unwrap();
        manager.admit_interrupted_recovery().await;
        assert_eq!(
            manager
                .resume_recovery_with("failed", |_, _, _, _, _| async {
                    Err("rehash failed".into())
                })
                .await,
            Err(TorrentTaskRestartError::StartFailed("rehash failed".into()))
        );
        let after = manager.get("failed").await.unwrap();
        assert_eq!(
            after.status,
            TorrentTaskStatus::Failed {
                error: "rehash failed".into()
            }
        );
        assert_eq!(before.downloaded_bytes, after.downloaded_bytes);
        assert_eq!(before.left_bytes, after.left_bytes);
        assert_eq!(
            manager
                .tasks
                .lock()
                .await
                .get("failed")
                .unwrap()
                .source
                .as_deref(),
            Some("missing.torrent")
        );
    }

    #[tokio::test]
    async fn recovery_stop_fences_late_running_publication() {
        let manager = TorrentTaskManager::new();
        restore(&manager, "late").await;
        manager.admit_interrupted_recovery().await;
        let (started, observed) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let worker_manager = manager.clone();
        let waiter = tokio::spawn(async move {
            worker_manager
                .resume_recovery_with("late", move |manager, id, _, _, generation| async move {
                    started.send(()).unwrap();
                    released.await.unwrap();
                    let result = manager
                        .lock_for_running_registration(&id, &generation)
                        .await;
                    assert!(
                        result.is_err(),
                        "cancelled recovery must not publish a runner"
                    );
                    Err(result.err().unwrap())
                })
                .await
        });
        observed.await.unwrap();
        manager.stop("late").await.unwrap();
        release.send(()).unwrap();
        assert!(!waiter.await.unwrap().unwrap());
        manager.remove("late").await.unwrap();
        assert!(manager.get("late").await.is_none());
    }
    #[tokio::test]
    async fn recovery_pending_stop_waits_for_real_preparation_owner() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let saved = crate::pending_task_store::SavedPendingTask {
            id: "pending".into(),
            name: "pending file".into(),
            source: "pending.torrent".into(),
            source_type: super::super::TorrentTaskSourceType::TorrentFile,
            is_v2: Some(false),
            created_at: 1,
            state: crate::pending_task_store::SavedPendingTaskStatus::Stopped,
        };
        manager
            .pending_store
            .as_ref()
            .unwrap()
            .upsert(saved)
            .await
            .unwrap();
        manager.restore_pending_tasks().await.unwrap();
        manager.admit_interrupted_recovery().await;
        let (started, mut observed) = watch::channel(false);
        let release = Arc::new(tokio::sync::Notify::new());
        let worker_release = Arc::clone(&release);
        assert!(
            manager
                .resume_recovery_with(
                    "pending",
                    move |manager, id, source, _, generation| async move {
                        manager
                            .add_pending_for_generation(
                                id,
                                "pending file".into(),
                                super::super::TorrentTaskSourceType::TorrentFile,
                                Some(false),
                                source,
                                None,
                                Some(generation),
                                move |_, _, _| {
                                    let release = Arc::clone(&worker_release);
                                    let started = started.clone();
                                    async move {
                                        started.send_replace(true);
                                        release.notified().await;
                                        Err("cancelled at an I/O boundary".into())
                                    }
                                },
                            )
                            .await
                            .map(|_| ())
                    }
                )
                .await
                .unwrap()
        );
        observed.wait_for(|started| *started).await.unwrap();
        manager.stop("pending").await.unwrap();
        assert_eq!(
            manager.get("pending").await.unwrap().status,
            TorrentTaskStatus::Stopping
        );
        assert_eq!(
            manager.remove("pending").await,
            Err(TorrentTaskRemoveError::Active)
        );
        let shutdown_manager = manager.clone();
        let shutdown =
            tokio::spawn(async move { shutdown_manager.stop_all_for_service_shutdown().await });
        tokio::task::yield_now().await;
        assert!(!shutdown.is_finished());
        release.notify_one();
        assert!(
            tokio::time::timeout(Duration::from_secs(2), shutdown)
                .await
                .unwrap()
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            manager.get("pending").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        assert_eq!(
            manager
                .stop_reason_store
                .as_ref()
                .unwrap()
                .get("pending")
                .await
                .unwrap(),
            Some(TorrentTaskStopReason::UserStopped)
        );
        assert_eq!(manager.recovery_phase("pending").await, None);
    }
    #[tokio::test]
    async fn recovery_alternate_id_handoff_waits_for_source_stop_control() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        restore(&manager, "source-id").await;
        manager
            .tasks
            .lock()
            .await
            .get_mut("source-id")
            .unwrap()
            .state = TorrentTaskState::PendingMetadata {
            name: "pending".into(),
            is_v2: Some(false),
        };
        manager.admit_interrupted_recovery().await;
        let (started, observed) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let worker_manager = manager.clone();
        let waiter = tokio::spawn(async move {
            worker_manager
                .resume_recovery_with("source-id", move |_, _, _, _, generation| async move {
                    started.send(generation).unwrap();
                    released.await.unwrap();
                    Err("cancelled".into())
                })
                .await
        });
        let generation = observed.await.unwrap();
        let store = manager.stop_reason_store.as_ref().unwrap().clone();
        let held = store.hold_write_lock().await;
        let stop_manager = manager.clone();
        let stop = tokio::spawn(async move { stop_manager.stop("source-id").await });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if manager
                    .tasks
                    .lock()
                    .await
                    .get("source-id")
                    .unwrap()
                    .control
                    .is_some()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut handoff = Box::pin(manager.lock_for_running_registration("actual-id", &generation));
        assert!(futures_util::poll!(&mut handoff).is_pending());
        drop(held);
        stop.await.unwrap().unwrap();
        assert!(handoff.await.is_err());
        release.send(()).unwrap();
        assert!(!waiter.await.unwrap().unwrap());
        assert!(manager.get("actual-id").await.is_none());
        assert_eq!(
            manager.stop_reason("source-id").await,
            Some(TorrentTaskStopReason::UserStopped)
        );
    }
    #[tokio::test]
    async fn recovery_shutdown_during_pending_intent_does_not_invent_a_handoff_owner() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        restore(&manager, "pending-intent").await;
        manager
            .tasks
            .lock()
            .await
            .get_mut("pending-intent")
            .unwrap()
            .state = TorrentTaskState::PendingMetadata {
            name: "pending".into(),
            is_v2: Some(false),
        };
        manager.admit_interrupted_recovery().await;
        let store = manager.stop_reason_store.as_ref().unwrap().clone();
        let held = store.hold_write_lock().await;
        let worker_manager = manager.clone();
        let waiter = tokio::spawn(async move {
            worker_manager
                .resume_recovery_with("pending-intent", |_, _, _, _, _| async {
                    panic!("shutdown before intent commit must not begin preparation")
                })
                .await
        });
        let mut generation = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let tasks = manager.tasks.lock().await;
                let entry = tasks.get("pending-intent").unwrap();
                if entry.recovery == Some(TorrentTaskRecoveryPhase::Preparing)
                    && entry.control.is_some()
                {
                    break entry.shutdown.subscribe();
                }
                drop(tasks);
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let shutdown_manager = manager.clone();
        let shutdown =
            tokio::spawn(async move { shutdown_manager.stop_all_for_service_shutdown().await });
        generation.wait_for(|cancelled| *cancelled).await.unwrap();
        assert!(!shutdown.is_finished());
        drop(held);
        assert!(
            !tokio::time::timeout(Duration::from_secs(2), waiter)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(2), shutdown)
                .await
                .unwrap()
                .unwrap()
                .is_empty()
        );
        tokio::time::timeout(Duration::from_secs(2), manager.wait_for_all_terminal())
            .await
            .unwrap();
        assert_eq!(manager.recovery_phase("pending-intent").await, None);
        assert_eq!(
            manager.get("pending-intent").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        assert_eq!(
            store.get("pending-intent").await.unwrap(),
            Some(TorrentTaskStopReason::ServiceShutdown)
        );
    }
}
