//! Per-task admission and completion for durable control operations.
//!
//! The registry protects admission/publication only. A control worker owns slow
//! work after admission, so dropping an HTTP request cannot abandon a disk write.
use super::*;

pub(super) type TaskControlResult = Option<Result<(), TorrentTaskStopError>>;

pub(super) struct TaskControl {
    generation: watch::Sender<bool>,
    finished: watch::Sender<TaskControlResult>,
    pending: watch::Receiver<TaskControlResult>,
}

impl TaskControl {
    pub(super) fn admit(entry: &mut TorrentTaskEntry) -> Self {
        let (finished, pending) = watch::channel(None);
        entry.control = Some(pending.clone());
        Self {
            generation: entry.shutdown.clone(),
            finished,
            pending,
        }
    }

    fn owns(&self, entry: &TorrentTaskEntry) -> bool {
        entry.shutdown.same_channel(&self.generation)
            && entry
                .control
                .as_ref()
                .is_some_and(|current| current.same_channel(&self.pending))
    }

    pub(super) fn finish(
        self,
        entry: Option<&mut TorrentTaskEntry>,
        result: Result<(), TorrentTaskStopError>,
    ) {
        if let Some(entry) = entry
            && self.owns(entry)
        {
            entry.control = None;
        }
        if let Err(error) = &result {
            tracing::error!(%error, "durable task control failed");
        }
        self.finished.send_replace(Some(result));
    }
}

impl TorrentTaskManager {
    pub(super) async fn wait_for_task_control(
        pending: &mut watch::Receiver<TaskControlResult>,
    ) -> Result<(), TorrentTaskStopError> {
        pending
            .wait_for(Option::is_some)
            .await
            .map_err(|_| {
                TorrentTaskStopError::PendingStatePersistenceFailed(
                    "task control worker closed without a result".into(),
                )
            })?
            .as_ref()
            .expect("control completion is present")
            .clone()
    }

    pub(super) async fn wait_for_stop_checkpoint(
        mut pending: watch::Receiver<StopCheckpointResult>,
    ) -> Result<(), TorrentTaskStopError> {
        pending
            .wait_for(Option::is_some)
            .await
            .map_err(|_| {
                TorrentTaskStopError::CheckpointFailed("stop checkpoint was cancelled".into())
            })?
            .as_ref()
            .expect("checkpoint completion is present")
            .clone()
            .map_err(TorrentTaskStopError::CheckpointFailed)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn transition_pending(
        &self,
        id: &str,
        generation: &watch::Sender<bool>,
        expected: TorrentTaskStatus,
        next: TorrentTaskStatus,
        saved_status: SavedPendingTaskStatus,
        failure_context: &str,
    ) -> bool {
        let (control, saved) = {
            let mut entries = Self::lock_after_pending_source_write(&self.tasks, id).await;
            let Some(entry) = entries.get_mut(id) else {
                return false;
            };
            if *generation.borrow()
                || !entry.shutdown.same_channel(generation)
                || entry.status != expected
            {
                return false;
            }
            let saved = saved_pending_task(entry, id, saved_status);
            (TaskControl::admit(entry), saved)
        };
        let result = if let Some(store) = &self.pending_store {
            match saved {
                Some(saved) => store.upsert(saved).await.map_err(|error| error.to_string()),
                None => Err("pending task source is unavailable".into()),
            }
        } else {
            Ok(())
        };
        let mut entries = self.tasks.lock().await;
        let mut advanced = false;
        if let Some(entry) = entries.get_mut(id)
            && control.owns(entry)
            && !*generation.borrow()
            && entry.status == expected
        {
            match &result {
                Ok(()) => {
                    entry.status = next;
                    advanced = true;
                }
                Err(error) => {
                    entry.status = TorrentTaskStatus::Failed {
                        error: format!("{failure_context}: {error}"),
                    }
                }
            }
        }
        control.finish(
            entries.get_mut(id),
            result.map_err(TorrentTaskStopError::PendingStatePersistenceFailed),
        );
        advanced
    }

    // Admission is short; the worker owns persistence and the checkpoint even if
    // the requesting future is dropped. Bulk stop can notify all before waiting.
    pub(super) async fn begin_stop(
        &self,
        id: &str,
        reason: TorrentTaskStopReason,
    ) -> Result<Option<watch::Receiver<StopCheckpointResult>>, TorrentTaskStopError> {
        let (control, saved, checkpoint) = {
            let mut entries = Self::lock_after_pending_source_write(&self.tasks, id).await;
            let entry = entries.get_mut(id).ok_or(TorrentTaskStopError::NotFound)?;
            let pending = matches!(
                entry.status,
                TorrentTaskStatus::ResolvingMetadata | TorrentTaskStatus::WaitingForRetry { .. }
            );
            if entry.recovery.is_none() && !pending && entry.status != TorrentTaskStatus::Running {
                return Err(TorrentTaskStopError::NotRunning);
            }
            let saved = if pending && self.pending_store.is_some() {
                Some(
                    saved_pending_task(entry, id, SavedPendingTaskStatus::Stopped).ok_or_else(
                        || {
                            TorrentTaskStopError::PendingStatePersistenceFailed(
                                "pending task source is unavailable".into(),
                            )
                        },
                    )?,
                )
            } else {
                None
            };
            let checkpoint = if pending || entry.recovery.is_some() {
                None
            } else {
                Some(match &entry.state {
                    TorrentTaskState::V1(shared) => TorrentTaskCheckpoint::V1(Arc::clone(shared)),
                    TorrentTaskState::V2(shared) => TorrentTaskCheckpoint::V2(Arc::clone(shared)),
                    TorrentTaskState::PendingMetadata { .. } => {
                        return Err(TorrentTaskStopError::NotRunning);
                    }
                })
            };
            (TaskControl::admit(entry), saved, checkpoint)
        };
        let manager = self.clone();
        let id = id.to_owned();
        tokio::spawn(async move {
            let result = async {
                if let (Some(store), Some(saved)) = (&manager.pending_store, saved) {
                    store.upsert(saved).await.map_err(|error| {
                        TorrentTaskStopError::PendingStatePersistenceFailed(error.to_string())
                    })?;
                }
                if let Some(store) = &manager.stop_reason_store {
                    store.set(&id, reason).await.map_err(|error| {
                        TorrentTaskStopError::StopReasonPersistenceFailed(error.to_string())
                    })?;
                }
                let mut entries = manager.tasks.lock().await;
                let entry = entries.get_mut(&id).ok_or(TorrentTaskStopError::NotFound)?;
                if !control.owns(entry) {
                    return Err(TorrentTaskStopError::NotFound);
                }
                entry.stop_reason = Some(reason);
                // Service shutdown may already own a checkpoint. Reuse it rather
                // than replacing the receiver observed by the finishing worker.
                let pending = if let Some(existing) = entry.stop_checkpoint.clone() {
                    Some(existing)
                } else if let Some(state) = checkpoint {
                    let (finished, pending) = watch::channel(None);
                    entry.stop_checkpoint = Some(pending.clone());
                    if entry.status == TorrentTaskStatus::Running {
                        entry.status = TorrentTaskStatus::Stopping;
                    }
                    tokio::spawn(Self::persist_stop_checkpoint(PendingStopCheckpoint {
                        state,
                        finished,
                    }));
                    Some(pending)
                } else {
                    entry.status = if entry.recovery == Some(TorrentTaskRecoveryPhase::Preparing) {
                        TorrentTaskStatus::Stopping
                    } else {
                        entry.recovery = None;
                        TorrentTaskStatus::Stopped
                    };
                    None
                };
                entry
                    .shutdown
                    .send(true)
                    .map_err(|_| TorrentTaskStopError::ShutdownReceiverDropped)?;
                Ok(pending)
            }
            .await;
            let mut entries = manager.tasks.lock().await;
            control.finish(
                entries.get_mut(&id),
                result.as_ref().map(|_| ()).map_err(Clone::clone),
            );
            result
        })
        .await
        .map_err(|error| {
            TorrentTaskStopError::PendingStatePersistenceFailed(format!(
                "task stop worker failed: {error}"
            ))
        })?
    }

    pub async fn remove_with_files(
        &self,
        id: &str,
        delete_files: bool,
    ) -> Result<(), TorrentTaskRemoveError> {
        let (control, state) = {
            let mut entries = Self::lock_after_pending_source_write(&self.tasks, id).await;
            if self.shutting_down.load(Ordering::Acquire) {
                return Err(TorrentTaskRemoveError::Active);
            }
            let entry = entries
                .get_mut(id)
                .ok_or(TorrentTaskRemoveError::NotFound)?;
            if entry.recovery.is_some()
                || matches!(
                    entry.status,
                    TorrentTaskStatus::ResolvingMetadata
                        | TorrentTaskStatus::WaitingForRetry { .. }
                        | TorrentTaskStatus::Running
                        | TorrentTaskStatus::Stopping
                )
            {
                return Err(TorrentTaskRemoveError::Active);
            }
            let state = entry.state.clone();
            (TaskControl::admit(entry), state)
        };
        let manager = self.clone();
        let id = id.to_owned();
        tokio::spawn(async move {
            let result = async {
                if delete_files {
                    let result = match &state {
                        TorrentTaskState::V1(shared) => {
                            let file = shared.lock().await.file_manager.file().clone();
                            crate::file_manager::payload_delete::delete_v1(&file).await
                        }
                        TorrentTaskState::V2(shared) => {
                            let file = shared.lock().await.file_manager.file().clone();
                            crate::file_manager::payload_delete::delete_v2(&file).await
                        }
                        TorrentTaskState::PendingMetadata { .. } => Ok(()),
                    };
                    result.map_err(|error| {
                        TorrentTaskRemoveError::PayloadDeletionFailed(error.to_string())
                    })?;
                }
                if let Some(store) = &manager.pending_store {
                    store.remove(&id).await.map_err(|error| {
                        TorrentTaskRemoveError::PendingStatePersistenceFailed(error.to_string())
                    })?;
                }
                if let Some(store) = &manager.stop_reason_store {
                    store.remove(&id).await.map_err(|error| {
                        TorrentTaskRemoveError::StopReasonPersistenceFailed(error.to_string())
                    })?;
                }
                if let TorrentTaskState::V2(shared) = &state {
                    let checkpoint = shared.lock().await.file_manager.checkpoint_copy();
                    checkpoint
                        .release_payload_reservations()
                        .await
                        .map_err(|error| {
                            TorrentTaskRemoveError::PayloadReservationReleaseFailed(
                                error.to_string(),
                            )
                        })?;
                }
                Ok(())
            }
            .await;
            // Keep the task's admission marker while telemetry is removed so a
            // new same-ID registration cannot lose its fresh telemetry entry.
            if result.is_ok() {
                manager.tracker_telemetry.write().await.remove(&id);
            }
            let mut entries = manager.tasks.lock().await;
            let owned = entries.get(&id).is_some_and(|entry| control.owns(entry));
            let result = if owned {
                result
            } else {
                Err(TorrentTaskRemoveError::NotFound)
            };
            control.finish(
                entries.get_mut(&id),
                result.as_ref().map(|_| ()).map_err(|error| {
                    TorrentTaskStopError::PendingStatePersistenceFailed(error.to_string())
                }),
            );
            if result.is_ok() {
                entries.remove(&id);
            }
            result
        })
        .await
        .map_err(|error| {
            TorrentTaskRemoveError::PendingStatePersistenceFailed(format!(
                "task remove worker failed: {error}"
            ))
        })?
    }
}
