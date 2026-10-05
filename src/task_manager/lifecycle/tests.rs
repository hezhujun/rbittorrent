use super::*;
use crate::peer::download_runtime::{SharedDownloadState, SharedV2DownloadState};
use crate::task_manager::entry_state::{TaskExecution, TaskOperations};
use crate::task_manager::tests::{file_manager, v2_file_manager};
use crate::task_manager::{PeerDiagnostics, TorrentTaskSourceType};
use tokio::sync::Mutex;

fn entry(state: TorrentTaskState, status: TorrentTaskStatus) -> TorrentTaskEntry {
    let (shutdown, receiver) = watch::channel(false);
    TorrentTaskEntry {
        execution: TaskExecution::registered(status),
        terminal_failure_after_shutdown: None,
        operations: TaskOperations::default(),
        shutdown,
        _shutdown_receiver: receiver,
        state,
        started_at: 0,
        source_type: TorrentTaskSourceType::Unknown,
        source: None,
        stop_reason: None,
        manual_peer_sender: None,
        peer_diagnostics: PeerDiagnostics::default(),
    }
}

fn pending() -> TorrentTaskState {
    TorrentTaskState::PendingMetadata {
        name: "pending".into(),
        is_v2: None,
    }
}

fn downloads() -> [TorrentTaskState; 2] {
    [
        TorrentTaskState::V1(Arc::new(Mutex::new(
            SharedDownloadState::from_file_manager(file_manager("lifecycle")),
        ))),
        TorrentTaskState::V2(Arc::new(Mutex::new(SharedV2DownloadState::new(
            v2_file_manager(std::env::temp_dir().join("lifecycle-unused-payload")),
        )))),
    ]
}

fn failed(message: &str) -> TorrentTaskStatus {
    TorrentTaskStatus::Failed {
        error: message.into(),
    }
}

#[test]
fn stop_admission_distinguishes_downloads_pending_metadata_and_terminal_tasks() {
    for state in downloads() {
        let running = entry(state.clone(), TorrentTaskStatus::Running);
        assert!(running.is_stop_candidate());
        let plan = running.plan_user_stop().unwrap();
        assert!(!plan.pending_metadata);
        match (&state, plan.checkpoint.unwrap()) {
            (TorrentTaskState::V1(expected), TorrentTaskCheckpoint::V1(actual)) => {
                assert!(Arc::ptr_eq(expected, &actual));
            }
            (TorrentTaskState::V2(expected), TorrentTaskCheckpoint::V2(actual)) => {
                assert!(Arc::ptr_eq(expected, &actual));
            }
            _ => panic!("checkpoint must retain the correct download state"),
        }
        for status in [
            TorrentTaskStatus::Stopping,
            TorrentTaskStatus::Stopped,
            TorrentTaskStatus::Completed,
            failed("previous failure"),
        ] {
            let terminal = entry(state.clone(), status);
            assert!(!terminal.is_stop_candidate());
            assert!(matches!(
                terminal.plan_user_stop(),
                Err(TorrentTaskStopError::NotRunning)
            ));
        }
    }
    for status in [
        TorrentTaskStatus::ResolvingMetadata,
        TorrentTaskStatus::WaitingForRetry {
            attempt: 1,
            next_retry_at: 100,
            last_error: "retry".into(),
        },
    ] {
        let metadata = entry(pending(), status);
        assert!(metadata.is_stop_candidate());
        let plan = metadata.plan_user_stop().unwrap();
        assert!(plan.pending_metadata);
        assert!(plan.checkpoint.is_none());
    }
    // Preserve user Stop's rejection when a claimed Running entry has no payload
    // state; shutdown can still cancel it without inventing a checkpoint.
    let mut missing_runtime = entry(pending(), TorrentTaskStatus::Running);
    assert!(matches!(
        missing_runtime.plan_user_stop(),
        Err(TorrentTaskStopError::NotRunning)
    ));
    assert!(missing_runtime.is_stop_candidate());
    assert!(missing_runtime.publish_service_stop().is_none());
    assert_eq!(missing_runtime.phase().status, TorrentTaskStatus::Stopped);
}

#[test]
fn stop_keeps_preparing_owned_but_clears_queued_recovery_in_both_paths() {
    for state in downloads().into_iter().chain([pending()]) {
        for phase in [
            TorrentTaskRecoveryPhase::Queued,
            TorrentTaskRecoveryPhase::Preparing,
        ] {
            for service in [false, true] {
                let mut task = entry(state.clone(), failed("previous failure"));
                match phase {
                    TorrentTaskRecoveryPhase::Queued => task.execution.queue_recovery(),
                    TorrentTaskRecoveryPhase::Preparing => task.execution.begin_recovery(),
                };
                assert!(task.is_stop_candidate());
                if service {
                    assert!(task.publish_service_stop().is_none());
                } else {
                    let plan = task.plan_user_stop().unwrap();
                    assert!(plan.checkpoint.is_none());
                    let publication =
                        task.publish_user_stop(TorrentTaskStopReason::UserStopped, plan.checkpoint);
                    assert!(publication.checkpoint.is_none());
                    assert!(publication.pending.is_none());
                }
                if phase == TorrentTaskRecoveryPhase::Preparing {
                    assert_eq!(task.phase().status, TorrentTaskStatus::Stopping);
                    assert_eq!(task.phase().recovery, Some(phase));
                } else {
                    assert_eq!(task.phase().status, TorrentTaskStatus::Stopped);
                    assert_eq!(task.phase().recovery, None);
                }
                // The caller owns sending cancellation after the required durable work.
                assert!(!*task.shutdown.borrow());
            }
        }
    }
}

#[test]
fn admitted_user_stop_reuses_shutdown_checkpoint_and_preserves_reason_boundaries() {
    for state in downloads() {
        let mut task = entry(state.clone(), TorrentTaskStatus::Running);
        let plan = task.plan_user_stop().unwrap();
        task.stop_reason = Some(TorrentTaskStopReason::UserStopped);
        let checkpoint = task.publish_service_stop().unwrap();
        let observed = task.operations.stop_checkpoint().unwrap();
        assert_eq!(task.stop_reason, Some(TorrentTaskStopReason::UserStopped));
        let publication =
            task.publish_user_stop(TorrentTaskStopReason::UserStopped, plan.checkpoint);
        assert!(publication.checkpoint.is_none());
        assert!(publication.pending.unwrap().same_channel(&observed));
        assert_eq!(task.phase().status, TorrentTaskStatus::Stopping);
        // A stale checkpoint cannot clear the current channel or supply its error.
        let (_old, old) = watch::channel(None);
        assert!(!task.finish_stop_checkpoint(&old, Err("stale".into())));
        assert!(
            task.operations
                .stop_checkpoint()
                .as_ref()
                .unwrap()
                .same_channel(&observed)
        );
        checkpoint
            .finished
            .send_replace(Some(Err("disk failure".into())));
        assert!(task.finish_stop_checkpoint(&observed, Err("disk failure".into())));
        let generation = task.shutdown.clone();
        task.publish_running_completion(&generation, RunningOutcome::Panicked, None);
        assert_eq!(task.phase().status, failed("disk failure"));

        // Settings reload uses individual control semantics, not batch-shutdown
        // reason merging. Do not broaden UserStopped priority into that API.
        let mut settings = entry(state, TorrentTaskStatus::Running);
        settings.stop_reason = Some(TorrentTaskStopReason::UserStopped);
        let plan = settings.plan_user_stop().unwrap();
        settings.publish_user_stop(TorrentTaskStopReason::ServiceShutdown, plan.checkpoint);
        assert_eq!(
            settings.stop_reason,
            Some(TorrentTaskStopReason::ServiceShutdown)
        );
    }
}

#[test]
fn runtime_completion_preserves_cooperative_cancel_and_durable_failure_priority() {
    for (cancelled, outcome, checkpoint, partial, expected) in [
        (
            false,
            RunningOutcome::Finished(Ok(())),
            None,
            None,
            TorrentTaskStatus::Completed,
        ),
        (
            false,
            RunningOutcome::Finished(Err("runtime error".into())),
            None,
            None,
            failed("runtime error"),
        ),
        (
            true,
            RunningOutcome::Finished(Err("cooperative cancellation".into())),
            None,
            None,
            TorrentTaskStatus::Stopped,
        ),
        (
            true,
            RunningOutcome::Panicked,
            None,
            None,
            failed("download worker panicked"),
        ),
        (
            true,
            RunningOutcome::Panicked,
            Some("checkpoint failure"),
            None,
            failed("checkpoint failure"),
        ),
        (
            true,
            RunningOutcome::Panicked,
            Some("checkpoint failure"),
            Some("partial failure"),
            failed("partial failure"),
        ),
    ] {
        let mut task = entry(pending(), TorrentTaskStatus::Running);
        task.terminal_failure_after_shutdown = checkpoint.map(str::to_owned);
        task.shutdown.send_replace(cancelled);
        let generation = task.shutdown.clone();
        task.publish_running_completion(&generation, outcome, partial.map(str::to_owned));
        assert_eq!(task.phase().status, expected);
    }
}

#[test]
fn recovery_handoff_retains_metadata_owner_and_keeps_distinct_panic_rules() {
    for status in [
        TorrentTaskStatus::ResolvingMetadata,
        TorrentTaskStatus::Stopping,
    ] {
        let mut task = entry(pending(), status.clone());
        task.execution.begin_recovery();
        task.shutdown
            .send_replace(status == TorrentTaskStatus::Stopping);
        let generation = task.shutdown.clone();
        task.publish_recovery_completion(&generation, true, &Ok(()), *generation.borrow());
        assert_eq!(task.phase().status, status);
        assert_eq!(
            task.phase().recovery,
            Some(TorrentTaskRecoveryPhase::Preparing)
        );
        // The metadata owner, rather than the preparation handoff, completes this
        // recovery. Its panic must remain Failed even after cancellation.
        task.publish_metadata_recovery_completion(&generation, true);
        assert_eq!(
            task.phase().status,
            failed("recovery metadata worker panicked")
        );
        assert_eq!(task.phase().recovery, None);
    }
    for cancelled in [false, true] {
        let mut task = entry(downloads()[0].clone(), TorrentTaskStatus::Stopping);
        task.execution.begin_recovery();
        task.shutdown.send_replace(cancelled);
        let generation = task.shutdown.clone();
        let cancellation_snapshot = *generation.borrow();
        // The manager uses this same snapshot for its completion reply. A later
        // signal must not let status and reply describe different outcomes.
        task.shutdown.send_replace(true);
        task.publish_recovery_completion(
            &generation,
            true,
            &Err("prepare panic".into()),
            cancellation_snapshot,
        );
        assert_eq!(task.phase().recovery, None);
        assert_eq!(
            task.phase().status,
            if cancelled {
                TorrentTaskStatus::Stopped
            } else {
                failed("prepare panic")
            }
        );
    }
}

#[test]
fn old_generation_cannot_publish_any_worker_completion() {
    let mut task = entry(pending(), TorrentTaskStatus::ResolvingMetadata);
    task.execution.begin_recovery();
    task.terminal_failure_after_shutdown = Some("current failure".into());
    let (old, _receiver) = watch::channel(true);
    task.publish_running_completion(&old, RunningOutcome::Panicked, Some("stale partial".into()));
    task.publish_recovery_completion(&old, true, &Err("stale preparation".into()), true);
    task.publish_metadata_recovery_completion(&old, true);
    assert_eq!(task.phase().status, TorrentTaskStatus::ResolvingMetadata);
    assert_eq!(
        task.phase().recovery,
        Some(TorrentTaskRecoveryPhase::Preparing)
    );
    assert_eq!(
        task.terminal_failure_after_shutdown.as_deref(),
        Some("current failure")
    );
}
