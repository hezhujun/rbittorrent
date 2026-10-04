//! Synchronous task lifecycle rules. Callers retain admission, I/O and worker ownership.
//!
//! User Stop publishes only after durable intent succeeds; service shutdown must
//! publish cancellation to the entire batch before waiting for any I/O. Separate
//! publication methods preserve that ordering and their different checkpoint rules.
use super::{
    PendingStopCheckpoint, StopCheckpointResult, TorrentTaskCheckpoint, TorrentTaskEntry,
    TorrentTaskRecoveryPhase, TorrentTaskState, TorrentTaskStatus, TorrentTaskStopError,
    TorrentTaskStopReason,
};
use std::sync::Arc;
use tokio::sync::watch;

pub(super) struct UserStopPlan {
    pub(super) pending_metadata: bool,
    pub(super) checkpoint: Option<TorrentTaskCheckpoint>,
}

pub(super) struct UserStopPublication {
    pub(super) pending: Option<watch::Receiver<StopCheckpointResult>>,
    pub(super) checkpoint: Option<PendingStopCheckpoint>,
}

pub(super) enum RunningOutcome {
    Finished(Result<(), String>),
    Panicked,
}

impl TorrentTaskEntry {
    // This is Stop admission, not the predicate for waiting on all runtimes.
    pub(super) fn is_stop_candidate(&self) -> bool {
        self.recovery.is_some()
            || matches!(
                self.status,
                TorrentTaskStatus::Running
                    | TorrentTaskStatus::ResolvingMetadata
                    | TorrentTaskStatus::WaitingForRetry { .. }
            )
    }

    pub(super) fn plan_user_stop(&self) -> Result<UserStopPlan, TorrentTaskStopError> {
        if !self.is_stop_candidate() {
            return Err(TorrentTaskStopError::NotRunning);
        }
        let pending_metadata = matches!(
            self.status,
            TorrentTaskStatus::ResolvingMetadata | TorrentTaskStatus::WaitingForRetry { .. }
        );
        let checkpoint = if pending_metadata || self.recovery.is_some() {
            None
        } else {
            Some(
                self.checkpoint_state()
                    .ok_or(TorrentTaskStopError::NotRunning)?,
            )
        };
        Ok(UserStopPlan {
            pending_metadata,
            checkpoint,
        })
    }

    // The admitted control must still own both its generation and operation.
    // Its durable intent has completed before this method is called.
    pub(super) fn publish_user_stop(
        &mut self,
        reason: TorrentTaskStopReason,
        checkpoint: Option<TorrentTaskCheckpoint>,
    ) -> UserStopPublication {
        self.stop_reason = Some(reason);
        // Shutdown may have installed a checkpoint while this control persisted.
        // Keep the channel already observed by the finishing worker.
        if let Some(pending) = self.stop_checkpoint.clone() {
            return UserStopPublication {
                pending: Some(pending),
                checkpoint: None,
            };
        }
        let checkpoint = checkpoint.map(|state| {
            if self.status == TorrentTaskStatus::Running {
                self.status = TorrentTaskStatus::Stopping;
            }
            self.install_stop_checkpoint(state)
        });
        if checkpoint.is_none() {
            self.stop_without_checkpoint();
        }
        UserStopPublication {
            pending: self.stop_checkpoint.clone(),
            checkpoint,
        }
    }

    // Called for a candidate under the shutdown admission barrier. No I/O or
    // per-task waits may occur before the caller signals every candidate.
    pub(super) fn publish_service_stop(&mut self) -> Option<PendingStopCheckpoint> {
        let checkpoint = if self.recovery.is_some() {
            None
        } else {
            self.checkpoint_state()
        };
        // Explicit pauses win only when merging service shutdown into a task.
        // A separately admitted user/settings control retains its original intent.
        if self.stop_reason != Some(TorrentTaskStopReason::UserStopped) {
            self.stop_reason = Some(TorrentTaskStopReason::ServiceShutdown);
        }
        match checkpoint {
            Some(state) => {
                self.status = TorrentTaskStatus::Stopping;
                Some(self.install_stop_checkpoint(state))
            }
            None => {
                self.stop_without_checkpoint();
                None
            }
        }
    }

    fn checkpoint_state(&self) -> Option<TorrentTaskCheckpoint> {
        match &self.state {
            TorrentTaskState::PendingMetadata { .. } => None,
            TorrentTaskState::V1(shared) => Some(TorrentTaskCheckpoint::V1(Arc::clone(shared))),
            TorrentTaskState::V2(shared) => Some(TorrentTaskCheckpoint::V2(Arc::clone(shared))),
        }
    }

    fn install_stop_checkpoint(&mut self, state: TorrentTaskCheckpoint) -> PendingStopCheckpoint {
        let (finished, pending) = watch::channel(None);
        self.stop_checkpoint = Some(pending);
        PendingStopCheckpoint { state, finished }
    }

    fn stop_without_checkpoint(&mut self) {
        // Preparing still owns resources: terminal/remove must wait for its owner.
        if self.recovery == Some(TorrentTaskRecoveryPhase::Preparing) {
            self.status = TorrentTaskStatus::Stopping;
        } else {
            self.recovery = None;
            self.status = TorrentTaskStatus::Stopped;
        }
    }

    pub(super) fn finish_stop_checkpoint(
        &mut self,
        checkpoint: &watch::Receiver<StopCheckpointResult>,
        result: Result<(), String>,
    ) -> bool {
        if !self
            .stop_checkpoint
            .as_ref()
            .is_some_and(|current| current.same_channel(checkpoint))
        {
            return false;
        }
        if let Err(error) = result {
            self.terminal_failure_after_shutdown = Some(error);
        }
        self.stop_checkpoint = None;
        true
    }

    // The owner has already waited for accepted controls and the stop checkpoint.
    pub(super) fn publish_running_completion(
        &mut self,
        generation: &watch::Sender<bool>,
        outcome: RunningOutcome,
        partial_failure: Option<String>,
    ) {
        if !self.shutdown.same_channel(generation) {
            return;
        }
        let cancelled = self.status == TorrentTaskStatus::Stopping || *generation.borrow();
        if let Some(error) = partial_failure {
            self.terminal_failure_after_shutdown = Some(error);
        }
        let panicked = matches!(outcome, RunningOutcome::Panicked);
        let result = match outcome {
            RunningOutcome::Finished(result) => result,
            RunningOutcome::Panicked => Err("download worker panicked".into()),
        };
        self.status = if cancelled {
            // Durable failures take priority; ordinary errors during cooperative
            // cancellation remain Stopped, but a panic must remain observable.
            self.terminal_failure_after_shutdown
                .take()
                .or_else(|| panicked.then(|| "download worker panicked".to_owned()))
                .map_or(TorrentTaskStatus::Stopped, |error| {
                    TorrentTaskStatus::Failed { error }
                })
        } else {
            match result {
                Ok(()) => TorrentTaskStatus::Completed,
                Err(error) => TorrentTaskStatus::Failed { error },
            }
        };
    }

    pub(super) fn publish_recovery_completion(
        &mut self,
        generation: &watch::Sender<bool>,
        ran_prepare: bool,
        result: &Result<(), String>,
        cancelled: bool,
    ) {
        if !self.shutdown.same_channel(generation)
            || self.recovery != Some(TorrentTaskRecoveryPhase::Preparing)
        {
            return;
        }
        // A successful pending-metadata handoff retains its recovery owner until
        // that metadata worker completes, including when Stop arrived meanwhile.
        if ran_prepare
            && result.is_ok()
            && matches!(self.state, TorrentTaskState::PendingMetadata { .. })
            && matches!(
                self.status,
                TorrentTaskStatus::ResolvingMetadata
                    | TorrentTaskStatus::WaitingForRetry { .. }
                    | TorrentTaskStatus::Stopping
            )
        {
            return;
        }
        self.recovery = None;
        self.status = if cancelled {
            // Preparation cancellation is a skipped recovery, unlike a runtime panic.
            TorrentTaskStatus::Stopped
        } else {
            match result {
                Err(error) => TorrentTaskStatus::Failed {
                    error: error.clone(),
                },
                // Production success replaces the entry; no-runtime preparation
                // (also used by tests) can finish without publishing a runner.
                Ok(()) => TorrentTaskStatus::Stopped,
            }
        };
    }

    pub(super) fn publish_metadata_recovery_completion(
        &mut self,
        generation: &watch::Sender<bool>,
        panicked: bool,
    ) {
        if !self.shutdown.same_channel(generation) || self.recovery.is_none() {
            return;
        }
        self.recovery = None;
        if panicked {
            self.status = TorrentTaskStatus::Failed {
                error: "recovery metadata worker panicked".into(),
            };
        } else if *generation.borrow() {
            self.status = TorrentTaskStatus::Stopped;
        }
    }
}

#[cfg(test)]
mod tests;
