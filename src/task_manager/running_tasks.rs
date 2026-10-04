//! Owners of ordinary download workers, independent of terminal-state waiters.
use std::future::Future;
use std::sync::{Arc, Mutex};

use futures_util::FutureExt;
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio::task::JoinHandle;

use super::{TorrentTaskManager, TorrentTaskStatus};

enum JoinState {
    Running(JoinHandle<()>),
    Finished,
}

pub(super) struct RunningTask {
    id: String,
    join: AsyncMutex<JoinState>,
}

impl RunningTask {
    pub(super) async fn wait(&self) {
        let mut state = self.join.lock().await;
        if let JoinState::Running(handle) = &mut *state {
            // The handle remains in its owner across this await. Cancelling a
            // waiter only releases the mutex; another waiter can still join it.
            if let Err(error) = handle.await {
                tracing::error!(task_id = %self.id, %error, "download runtime owner failed");
            }
            *state = JoinState::Finished;
        }
    }

    fn reap_if_finished(&self) -> bool {
        let Ok(mut state) = self.join.try_lock() else {
            return false;
        };
        if let JoinState::Running(handle) = &mut *state {
            let Some(result) = handle.now_or_never() else {
                return false;
            };
            if let Err(error) = result {
                tracing::error!(task_id = %self.id, %error, "download runtime owner failed");
            }
            *state = JoinState::Finished;
        }
        true
    }
}

#[derive(Default)]
pub(super) struct RunningTasks {
    active: Mutex<Vec<Arc<RunningTask>>>,
}

impl RunningTasks {
    pub(super) fn spawn(
        &self,
        id: String,
        worker: impl Future<Output = ()> + Send + 'static,
    ) -> Arc<RunningTask> {
        let mut active = self.active.lock().expect("running task ownership poisoned");
        active.retain(|task| !task.reap_if_finished());
        let task = Arc::new(RunningTask {
            id,
            join: AsyncMutex::new(JoinState::Running(tokio::spawn(worker))),
        });
        active.push(Arc::clone(&task));
        task
    }

    pub(super) async fn wait(&self) {
        let tasks = self
            .active
            .lock()
            .expect("running task ownership poisoned")
            .clone();
        for task in tasks {
            task.wait().await;
        }
        // Waiting is not shutdown admission: later starts may register new work.
        // The service's existing registration barrier fences its final drain.
    }
}

impl TorrentTaskManager {
    pub(super) fn spawn_running_task(
        &self,
        id: String,
        shutdown: watch::Sender<bool>,
        run: impl Future<Output = Result<(), String>> + Send + 'static,
        partial_failure: impl Future<Output = Option<String>> + Send + 'static,
    ) -> Arc<RunningTask> {
        let tasks = Arc::clone(&self.tasks);
        self.running_tasks.spawn(id.clone(), async move {
            // Include invoking the user's task factory in `run`, so both factory
            // panics and panics while polling its future become a terminal error.
            let outcome = std::panic::AssertUnwindSafe(run).catch_unwind().await;
            let partial_failure = partial_failure.await;
            let mut entries = Self::lock_after_stop_checkpoint(&tasks, &id).await;
            let Some(entry) = entries.get_mut(&id) else {
                return;
            };
            if !entry.shutdown.same_channel(&shutdown) {
                return;
            }
            let cancelled = entry.status == TorrentTaskStatus::Stopping || *shutdown.borrow();
            if let Some(error) = partial_failure {
                entry.terminal_failure_after_shutdown = Some(error);
            }
            let panicked = outcome.is_err();
            let result = outcome.unwrap_or_else(|_| Err("download worker panicked".into()));
            entry.status = if cancelled {
                // Preserve durable checkpoint/partial failure priority. A panic
                // must not masquerade as a successful user or service stop.
                entry
                    .terminal_failure_after_shutdown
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
        })
    }
}

#[cfg(test)]
mod tests;
