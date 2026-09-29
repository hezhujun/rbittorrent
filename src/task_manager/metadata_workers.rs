//! Metadata worker ownership outlives the task entry and its control operation.
use super::*;
use futures_util::FutureExt;

type WorkerFailures = Vec<(String, TorrentTaskStopError)>;
type DrainResult = Option<WorkerFailures>;

#[derive(Default)]
struct Workers {
    active: Vec<(String, tokio::task::JoinHandle<()>)>,
    failures: WorkerFailures,
    draining: Option<watch::Receiver<DrainResult>>,
}

#[derive(Default)]
pub(super) struct MetadataWorkers(Mutex<Workers>);

impl MetadataWorkers {
    pub(super) async fn register(&self, id: String, worker: tokio::task::JoinHandle<()>) {
        let mut state = self.0.lock().await;
        let Workers {
            active, failures, ..
        } = &mut *state;
        active.retain_mut(|(id, handle)| match (&mut *handle).now_or_never() {
            None => true,
            Some(result) => {
                if let Err(error) = result {
                    tracing::error!(task_id = %id, %error, "metadata worker failed");
                    failures.push((
                        id.clone(),
                        TorrentTaskStopError::WorkerFailed(error.to_string()),
                    ));
                }
                false
            }
        });
        active.push((id, worker));
    }

    // Registration has been fenced and joined by the caller. The owner is a
    // detached drainer, not a shutdown request: cancelling any waiter cannot
    // discard handles, and concurrent/repeated callers observe the same result.
    pub(super) async fn drain(&self) -> WorkerFailures {
        let mut pending = {
            let mut state = self.0.lock().await;
            if let Some(pending) = &state.draining {
                pending.clone()
            } else {
                let active = std::mem::take(&mut state.active);
                let mut failures = std::mem::take(&mut state.failures);
                let (finished, pending) = watch::channel(None);
                state.draining = Some(pending.clone());
                // Admission, ownership transfer and spawn are one uninterrupted
                // critical section. The registry lock never crosses worker joins.
                tokio::spawn(async move {
                    for (id, worker) in active {
                        if let Err(error) = worker.await {
                            tracing::error!(task_id = %id, %error, "metadata worker failed");
                            failures
                                .push((id, TorrentTaskStopError::WorkerFailed(error.to_string())));
                        }
                    }
                    finished.send_replace(Some(failures));
                });
                pending
            }
        };
        match pending.wait_for(Option::is_some).await {
            Ok(result) => result.as_ref().expect("metadata drain completed").clone(),
            Err(_) => vec![(
                "metadata-workers".into(),
                TorrentTaskStopError::WorkerFailed(
                    "metadata drainer exited without publishing completion".into(),
                ),
            )],
        }
    }
}
