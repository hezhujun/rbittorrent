//! Orthogonal execution publication and in-flight durable operations.
//!
//! A visible terminal status does not release the running owner. Recovery also
//! retains the previous status (including Failed) until its owner publishes.
//! Control, source writes and stop checkpoints have independent identities: a
//! service stop can install a checkpoint while an accepted user control persists.
use super::{
    PendingSourceWriteResult, StopCheckpointResult, TaskControlResult, TorrentTaskEntry,
    TorrentTaskRecoveryPhase, TorrentTaskStatus, running_tasks::RunningTask,
};
use std::sync::Arc;
use tokio::sync::watch;

// Exposed only through a shared reference; callers cannot write either field.
pub(super) struct TaskPhase {
    pub(super) status: TorrentTaskStatus,
    pub(super) recovery: Option<TorrentTaskRecoveryPhase>,
}

pub(super) struct TaskExecution {
    phase: TaskPhase,
    running: Option<Arc<RunningTask>>,
}

impl TaskExecution {
    pub(super) fn registered(status: TorrentTaskStatus) -> Self {
        Self {
            phase: TaskPhase {
                status,
                recovery: None,
            },
            running: None,
        }
    }

    pub(super) fn download(status: TorrentTaskStatus, running: Arc<RunningTask>) -> Self {
        Self {
            phase: TaskPhase {
                status,
                recovery: None,
            },
            running: Some(running),
        }
    }

    pub(super) fn metadata(status: TorrentTaskStatus, recovering: bool) -> Self {
        Self {
            phase: TaskPhase {
                status,
                recovery: recovering.then_some(TorrentTaskRecoveryPhase::Preparing),
            },
            running: None,
        }
    }

    pub(super) fn running(&self) -> Option<Arc<RunningTask>> {
        self.running.clone()
    }

    // Publishing metadata progress or a download result must not drop a recovery
    // owner or its join handle. Those have separate completion boundaries.
    pub(super) fn publish_status(&mut self, status: TorrentTaskStatus) {
        self.phase.status = status;
    }

    pub(super) fn queue_recovery(&mut self) {
        self.phase.recovery = Some(TorrentTaskRecoveryPhase::Queued);
    }

    pub(super) fn begin_recovery(&mut self) {
        self.phase.recovery = Some(TorrentTaskRecoveryPhase::Preparing);
    }

    pub(super) fn clear_recovery(&mut self) {
        self.phase.recovery = None;
    }

    pub(super) fn finish_recovery(&mut self, status: TorrentTaskStatus) {
        self.phase.recovery = None;
        self.phase.status = status;
    }

    pub(super) fn stop_without_checkpoint(&mut self) {
        if self.phase.recovery == Some(TorrentTaskRecoveryPhase::Preparing) {
            self.phase.status = TorrentTaskStatus::Stopping;
        } else {
            self.finish_recovery(TorrentTaskStatus::Stopped);
        }
    }

    #[cfg(test)]
    pub(super) fn take_running_for_test(&mut self) -> Option<Arc<RunningTask>> {
        self.running.take()
    }
}

impl TorrentTaskEntry {
    pub(super) fn phase(&self) -> &TaskPhase {
        &self.execution.phase
    }

    // Recovery admission replaces its cancellation identity together with the
    // queued phase; the previous running handle still belongs to its old owner.
    pub(super) fn queue_recovery(&mut self) {
        let (shutdown, receiver) = watch::channel(false);
        self.shutdown = shutdown;
        self._shutdown_receiver = receiver;
        self.execution.queue_recovery();
    }
}

// Each slot owns the observed operation identity, not the worker. Completion may
// clear only that identity, even after a waiter was cancelled or the slot replaced.
struct OperationSlot<T> {
    pending: Option<watch::Receiver<T>>,
}

impl<T> Default for OperationSlot<T> {
    fn default() -> Self {
        Self { pending: None }
    }
}

impl<T> OperationSlot<T> {
    fn current(&self) -> Option<watch::Receiver<T>> {
        self.pending.clone()
    }
    fn install(&mut self, pending: watch::Receiver<T>) {
        self.pending = Some(pending);
    }
    fn owns(&self, pending: &watch::Receiver<T>) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|current| current.same_channel(pending))
    }
    fn clear(&mut self, pending: &watch::Receiver<T>) -> bool {
        if !self.owns(pending) {
            return false;
        }
        self.pending = None;
        true
    }
}

#[derive(Default)]
pub(super) struct TaskOperations {
    control: OperationSlot<TaskControlResult>,
    source_write: OperationSlot<PendingSourceWriteResult>,
    checkpoint: OperationSlot<StopCheckpointResult>,
}

impl TaskOperations {
    pub(super) fn control(&self) -> Option<watch::Receiver<TaskControlResult>> {
        self.control.current()
    }
    pub(super) fn install_control(&mut self, pending: watch::Receiver<TaskControlResult>) {
        self.control.install(pending);
    }
    pub(super) fn owns_control(&self, pending: &watch::Receiver<TaskControlResult>) -> bool {
        self.control.owns(pending)
    }
    pub(super) fn clear_control(&mut self, pending: &watch::Receiver<TaskControlResult>) -> bool {
        self.control.clear(pending)
    }
    pub(super) fn pending_source_write(&self) -> Option<watch::Receiver<PendingSourceWriteResult>> {
        self.source_write.current()
    }
    pub(super) fn install_pending_source_write(
        &mut self,
        pending: watch::Receiver<PendingSourceWriteResult>,
    ) {
        self.source_write.install(pending);
    }
    pub(super) fn owns_pending_source_write(
        &self,
        pending: &watch::Receiver<PendingSourceWriteResult>,
    ) -> bool {
        self.source_write.owns(pending)
    }
    pub(super) fn clear_pending_source_write(
        &mut self,
        pending: &watch::Receiver<PendingSourceWriteResult>,
    ) -> bool {
        self.source_write.clear(pending)
    }
    pub(super) fn stop_checkpoint(&self) -> Option<watch::Receiver<StopCheckpointResult>> {
        self.checkpoint.current()
    }
    pub(super) fn install_stop_checkpoint(
        &mut self,
        pending: watch::Receiver<StopCheckpointResult>,
    ) {
        self.checkpoint.install(pending);
    }
    pub(super) fn owns_stop_checkpoint(
        &self,
        pending: &watch::Receiver<StopCheckpointResult>,
    ) -> bool {
        self.checkpoint.owns(pending)
    }
    pub(super) fn clear_stop_checkpoint(
        &mut self,
        pending: &watch::Receiver<StopCheckpointResult>,
    ) -> bool {
        self.checkpoint.clear(pending)
    }
}

#[cfg(test)]
mod tests;
