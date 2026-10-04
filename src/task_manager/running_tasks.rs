//! Owners of ordinary download workers, independent of terminal-state waiters.
use std::future::Future;
use std::sync::{Arc, Mutex};

use futures_util::FutureExt;
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio::task::JoinHandle;

use super::TorrentTaskManager;
#[cfg(test)]
use super::TorrentTaskStatus;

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
            let outcome = match outcome {
                Ok(result) => super::lifecycle::RunningOutcome::Finished(result),
                Err(_) => super::lifecycle::RunningOutcome::Panicked,
            };
            entry.publish_running_completion(&shutdown, outcome, partial_failure);
        })
    }
}

#[cfg(test)]
mod tests;
