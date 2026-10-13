//! Own accepted settings transactions independently of their HTTP waiters.
use std::path::PathBuf;
use std::sync::{Arc, Mutex as AdmissionMutex};

use futures_util::FutureExt;
use rbittorrent::task_manager::{TorrentTaskManager, TorrentTaskStatus};
use tokio::sync::{Mutex, RwLock, Semaphore, watch};

use crate::public_trackers::{PublicTrackerSettings, ServiceSettings};

type UpdateResult = Result<ServiceSettings, String>;
type Completion = watch::Receiver<Option<UpdateResult>>;

#[derive(Default)]
struct Admission {
    closing: bool,
    pending: Vec<Completion>,
}

pub(crate) const MAX_ACCEPTED_UPDATES: usize = 16;

#[derive(Clone)]
pub(crate) struct SettingsUpdates {
    admission: Arc<AdmissionMutex<Admission>>,
    capacity: Arc<Semaphore>,
}

impl Default for SettingsUpdates {
    fn default() -> Self {
        Self {
            admission: Arc::default(),
            capacity: Arc::new(Semaphore::new(MAX_ACCEPTED_UPDATES)),
        }
    }
}

impl SettingsUpdates {
    pub(crate) fn close(&self) {
        self.admission.lock().unwrap().closing = true;
        self.capacity.close();
    }

    fn is_closing(&self) -> bool {
        self.admission.lock().unwrap().closing
    }

    pub(crate) async fn execute(&self, update: UpdateSettings) -> UpdateResult {
        // Waiting for capacity is not acceptance and may be cancelled by HTTP.
        let capacity = self
            .capacity
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| "service is shutting down".to_owned())?;
        let mut completion = {
            let mut admission = self.admission.lock().unwrap();
            if admission.closing {
                return Err("service is shutting down".into());
            }
            admission
                .pending
                .retain(|pending| pending.borrow().is_none());
            let previous = admission.pending.last().cloned();
            let (finished, completion) = watch::channel(None);
            admission.pending.push(completion.clone());
            let lifecycle = self.clone();
            // Admission, registration and transferring ownership have no await gap.
            // The client owns only a receiver; cancelling it cannot abort the job.
            tokio::spawn(async move {
                let _capacity = capacity;
                if let Some(mut previous) = previous {
                    let _ = wait_for_completion(&mut previous).await;
                }
                let result = std::panic::AssertUnwindSafe(update.execute(&lifecycle))
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|_| Err("settings update worker panicked".into()));
                if result.is_err() {
                    tracing::warn!("settings update failed");
                }
                finished.send_replace(Some(result));
            });
            completion
        };
        wait_for_completion(&mut completion).await
    }

    /// Close admission and join every accepted transaction, including cancelled requests.
    /// Download shutdown must run alongside this drain to fence late registrations.
    pub(crate) async fn drain(&self) -> Vec<String> {
        self.close();
        let pending = {
            let mut admission = self.admission.lock().unwrap();
            admission.closing = true;
            admission.pending.clone()
        };
        let mut errors = Vec::new();
        for mut completion in pending {
            if let Err(error) = wait_for_completion(&mut completion).await {
                errors.push(error);
            }
        }
        errors
    }
}

async fn wait_for_completion(completion: &mut Completion) -> UpdateResult {
    completion
        .wait_for(Option::is_some)
        .await
        .map_err(|_| "settings update worker ended without a result".to_owned())?
        .as_ref()
        .expect("wait_for checked the result")
        .clone()
}

pub(crate) struct UpdateSettings {
    pub(crate) torrent_manager: TorrentTaskManager,
    pub(crate) public_trackers: PublicTrackerSettings,
    pub(crate) auto_resume_interrupted: Arc<RwLock<bool>>,
    pub(crate) managed_task_lock: Arc<Mutex<()>>,
    pub(crate) settings_reload_lock: Arc<Mutex<()>>,
    pub(crate) download_directory: PathBuf,
    pub(crate) trackers: Vec<String>,
    pub(crate) max_working_trackers: usize,
    pub(crate) auto_resume: bool,
    pub(crate) transfer_limiter: rbittorrent::transfer_limits::TransferLimiter,
    pub(crate) upload_limit_bytes: Option<u64>,
    pub(crate) download_limit_bytes: Option<u64>,
}

impl UpdateSettings {
    async fn execute(self, lifecycle: &SettingsUpdates) -> UpdateResult {
        // Same order as Remove -> tracker harvest. HTTP Stop/Restart/Add/Upload
        // share the outer lock, so their user intent linearizes with this update.
        let _managed_guard = self.managed_task_lock.lock().await;
        let _reload_guard = self.settings_reload_lock.lock().await;
        if lifecycle.is_closing() {
            return Err("service is shutting down".into());
        }
        // Read and validate the actual disk value before changing any task.
        // In-memory trackers may contain other runtime state and are not a disk rollback source.
        let old_disk = self
            .public_trackers
            .load()
            .await
            .map_err(|error| error.to_string())?;
        if old_disk.max_working_trackers == 0 {
            return Err("max working trackers must be greater than zero".into());
        }
        // Merge omissions only after acquiring the serial transaction locks. An
        // old client queued behind a newer limit update must preserve that update.
        let upload_limit = self
            .upload_limit_bytes
            .unwrap_or(old_disk.upload_limit_bytes);
        let download_limit = self
            .download_limit_bytes
            .unwrap_or(old_disk.download_limit_bytes);
        crate::public_trackers::validate_transfer_limits(upload_limit, download_limit)
            .map_err(|error| error.to_string())?;
        let limits_only = (self.upload_limit_bytes.is_some()
            || self.download_limit_bytes.is_some())
            && self.trackers == old_disk.trackers
            && self.max_working_trackers == old_disk.max_working_trackers
            && self.auto_resume == old_disk.auto_resume_interrupted;
        // Quota updates wake active transfers in place; tracker changes retain
        // their existing checkpoint/Stopped/restart transaction.
        let active_ids = if limits_only {
            Vec::new()
        } else {
            self.torrent_manager.active_task_ids().await
        };
        let old_trackers = self.torrent_manager.public_trackers().await;
        let old_maximum = self.torrent_manager.max_working_trackers().await;
        let old_auto_resume = *self.auto_resume_interrupted.read().await;
        let mut stopped_ids: Vec<String> = Vec::new();
        for id in &active_ids {
            if let Err(error) = self.torrent_manager.stop_for_settings_reload(id).await {
                // A checkpoint error follows cancellation; a reason-store error
                // can precede it. Recover only tasks already stopping or terminal,
                // without waiting indefinitely for a still-running task.
                if self.torrent_manager.get(id).await.is_some_and(|task| {
                    matches!(
                        task.status,
                        TorrentTaskStatus::Stopping
                            | TorrentTaskStatus::Stopped
                            | TorrentTaskStatus::Failed { .. }
                    )
                }) {
                    stopped_ids.push(id.clone());
                }
                let error = format!("failed to stop task {id} for tracker reload: {error}");
                for stopped_id in &stopped_ids {
                    self.torrent_manager.wait_for_terminal(stopped_id).await;
                }
                let restart = self.restart_tasks(&stopped_ids, lifecycle).await;
                return Err(with_recovery_error(error, restart));
            }
            stopped_ids.push(id.clone());
        }
        for id in &stopped_ids {
            self.torrent_manager.wait_for_terminal(id).await;
        }
        let settings = match self
            .public_trackers
            .save(
                self.trackers.clone(),
                self.max_working_trackers,
                self.auto_resume,
                upload_limit,
                download_limit,
            )
            .await
            .map_err(|error| error.to_string())
        {
            Ok(settings) => settings,
            Err(error) => {
                let disk_recovery = self.restore_disk_if_changed(&old_disk).await;
                if limits_only {
                    return Err(with_recovery_error(error, disk_recovery));
                }
                self.torrent_manager.set_public_trackers(old_trackers).await;
                // These values were already accepted by the manager. Keep the
                // original save error if recovery itself nevertheless fails.
                let publish = self
                    .torrent_manager
                    .set_max_working_trackers(old_maximum)
                    .await
                    .map_err(|error| error.to_string());
                *self.auto_resume_interrupted.write().await = old_auto_resume;
                let restart = self.restart_tasks(&stopped_ids, lifecycle).await;
                return Err(with_recovery_error(
                    with_recovery_error(with_recovery_error(error, disk_recovery), publish),
                    restart,
                ));
            }
        };
        // Persistence (including directory sync) succeeded. No await separates
        // the durable acknowledgement from publishing both validated quotas.
        self.transfer_limiter
            .set_limits(settings.upload_limit_bytes, settings.download_limit_bytes)?;
        if limits_only {
            return Ok(settings);
        }
        self.torrent_manager
            .set_public_trackers(settings.trackers.clone())
            .await;
        self.torrent_manager
            .set_max_working_trackers(settings.max_working_trackers)
            .await
            .map_err(|error| error.to_string())?;
        *self.auto_resume_interrupted.write().await = settings.auto_resume_interrupted;
        self.restart_tasks(&stopped_ids, lifecycle).await?;
        Ok(settings)
    }

    async fn restore_disk_if_changed(&self, old: &ServiceSettings) -> Result<(), String> {
        let observed = self.public_trackers.load().await.map_err(|error| {
            format!("cannot verify settings on disk after save failure: {error}")
        })?;
        if observed == *old {
            return Ok(());
        }
        self.public_trackers
            .save(
                old.trackers.clone(),
                old.max_working_trackers,
                old.auto_resume_interrupted,
                old.upload_limit_bytes,
                old.download_limit_bytes,
            )
            .await
            .map(|_| ())
            .map_err(|error| format!("failed to restore previous settings on disk: {error}"))
    }

    async fn restart_tasks(
        &self,
        ids: &[String],
        lifecycle: &SettingsUpdates,
    ) -> Result<(), String> {
        let mut errors = Vec::new();
        for id in ids {
            if lifecycle.is_closing() {
                break;
            }
            if let Err(error) = self
                .torrent_manager
                .restart(id, self.download_directory.clone())
                .await
            {
                errors.push(format!(
                    "failed to restart task {id} after tracker reload: {error}"
                ));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

fn with_recovery_error(error: String, recovery: Result<(), String>) -> String {
    match recovery {
        Ok(()) => error,
        Err(recovery) => format!("{error}; recovery failed: {recovery}"),
    }
}
