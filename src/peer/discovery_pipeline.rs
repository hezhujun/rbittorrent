//! Ownership of discovery handoff tasks, not tracker rounds or persistent writes.
//!
//! Explicit shutdown reaps workers within a bounded grace. Dropping an owner only
//! requests abort; it does not assert that the workers have already been joined.
use std::future::Future;
use std::time::Duration;

use tokio::task::JoinHandle;

// A new safety bound for channel handoff workers only: one grace for the whole
// group's cooperative exit, then at most one more grace for aborted workers.
// Tracker Stopped announcements and peer-cache writes keep their own budgets.
const FORWARDER_JOIN_GRACE: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy)]
pub(crate) enum FinishPolicy {
    /// The caller has signalled the forwarder's existing shutdown receiver.
    Cooperative,
    /// No pending handoff is required once this owner shuts down.
    Abort,
}

struct Worker {
    order: usize,
    name: &'static str,
    policy: FinishPolicy,
    handle: JoinHandle<Result<(), String>>,
    timed_out: bool,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum WorkerExit {
    Completed,
    Cancelled,
    Failed(String),
    TimedOut,
}

#[derive(Debug, Default)]
pub(crate) struct PipelineExit {
    pub(crate) workers: Vec<(&'static str, FinishPolicy, WorkerExit)>,
}

impl PipelineExit {
    /// Keep spawn order for the old forwarders' error precedence. Abort-only
    /// workers historically did not fail the lifecycle; report their failures.
    pub(crate) fn into_result(self) -> Result<(), String> {
        let mut first_error = None;
        for (name, policy, exit) in self.workers {
            if matches!(policy, FinishPolicy::Abort) {
                log_failure(name, exit);
                continue;
            }
            let error = match exit {
                WorkerExit::Failed(error) => Some(error),
                WorkerExit::TimedOut => {
                    Some(format!("discovery worker {name} exceeded shutdown grace"))
                }
                WorkerExit::Completed | WorkerExit::Cancelled => None,
            };
            if first_error.is_none() {
                first_error = error;
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    pub(crate) fn log_failures(self) {
        for (worker, _, exit) in self.workers {
            log_failure(worker, exit);
        }
    }
}

fn log_failure(worker: &'static str, exit: WorkerExit) {
    match exit {
        WorkerExit::Failed(error) => {
            tracing::warn!(worker, %error, "discovery worker failed");
        }
        WorkerExit::TimedOut => {
            tracing::warn!(worker, "discovery worker exceeded shutdown grace");
        }
        WorkerExit::Completed | WorkerExit::Cancelled => {}
    }
}

#[derive(Default)]
pub(crate) struct DiscoveryPipeline {
    workers: Vec<Worker>,
    completed: Vec<(usize, &'static str, FinishPolicy, WorkerExit)>,
    next_order: usize,
}

impl DiscoveryPipeline {
    pub(crate) fn spawn(
        &mut self,
        name: &'static str,
        policy: FinishPolicy,
        task: impl Future<Output = Result<(), String>> + Send + 'static,
    ) {
        self.workers.push(Worker {
            order: self.next_order,
            name,
            policy,
            handle: tokio::spawn(task),
            timed_out: false,
        });
        self.next_order += 1;
    }

    /// Called after the existing service shutdown signal. Cancelling a waiter
    /// retains both unjoined handles and previously observed results in self.
    pub(crate) async fn shutdown(&mut self) -> PipelineExit {
        self.shutdown_with_grace(FORWARDER_JOIN_GRACE).await
    }

    async fn shutdown_with_grace(&mut self, grace: Duration) -> PipelineExit {
        for worker in &self.workers {
            if matches!(worker.policy, FinishPolicy::Abort) {
                worker.handle.abort();
            }
        }
        let deadline = tokio::time::Instant::now() + grace;
        while !self.workers.is_empty() {
            if tokio::time::timeout_at(deadline, self.reap_next())
                .await
                .is_err()
            {
                for worker in &mut self.workers {
                    worker.timed_out = true;
                    worker.handle.abort();
                }
                let reap_deadline = tokio::time::Instant::now() + grace;
                while !self.workers.is_empty() {
                    if tokio::time::timeout_at(reap_deadline, self.reap_next())
                        .await
                        .is_err()
                    {
                        // These handles remain owned for Drop or another waiter.
                        // A timed-out report is not proof that abort has finished.
                        break;
                    }
                }
                break;
            }
        }
        self.take_report()
    }

    /// Borrow handles while waiting. Completion is recorded before the next
    /// suspension point, so cancelling either kind of waiter cannot lose it.
    async fn reap_next(&mut self) {
        let (result, index, _) = futures_util::future::select_all(
            self.workers.iter_mut().map(|worker| &mut worker.handle),
        )
        .await;
        let worker = self.workers.remove(index);
        let exit = if worker.timed_out {
            WorkerExit::TimedOut
        } else {
            classify(result, matches!(worker.policy, FinishPolicy::Abort))
        };
        self.completed
            .push((worker.order, worker.name, worker.policy, exit));
    }

    fn take_report(&mut self) -> PipelineExit {
        let mut completed = std::mem::take(&mut self.completed);
        for worker in &self.workers {
            // Only bounded shutdown returns while some handles remain owned.
            debug_assert!(worker.timed_out);
            completed.push((
                worker.order,
                worker.name,
                worker.policy,
                WorkerExit::TimedOut,
            ));
        }
        completed.sort_by_key(|(order, ..)| *order);
        PipelineExit {
            workers: completed
                .into_iter()
                .map(|(_, name, policy, exit)| (name, policy, exit))
                .collect(),
        }
    }

    /// Legacy receiver-only APIs cannot expose a join handle. Their one
    /// supervisor owns every child until its original source/receiver closure
    /// rule ends it. An idle batch source deliberately still waits upstream.
    pub(crate) fn supervise_receiver_compatibility(mut self) {
        if self.workers.is_empty() {
            return;
        }
        tokio::spawn(async move {
            while !self.workers.is_empty() {
                self.reap_next().await;
                // A later worker's failure is reported even if an earlier source
                // remains open. This does not close unrelated input sources.
                for (_, name, _, exit) in std::mem::take(&mut self.completed) {
                    log_failure(name, exit);
                }
            }
        });
    }
}

fn classify(
    result: Result<Result<(), String>, tokio::task::JoinError>,
    expected_abort: bool,
) -> WorkerExit {
    match result {
        Ok(Ok(())) => WorkerExit::Completed,
        Ok(Err(error)) => WorkerExit::Failed(error),
        Err(error) if expected_abort && error.is_cancelled() => WorkerExit::Cancelled,
        Err(error) => WorkerExit::Failed(error.to_string()),
    }
}

impl Drop for DiscoveryPipeline {
    fn drop(&mut self) {
        for worker in &self.workers {
            worker.handle.abort();
        }
        // A cancelled explicit waiter may have already observed failures.
        for (_, name, _, exit) in std::mem::take(&mut self.completed) {
            log_failure(name, exit);
        }
    }
}

#[cfg(test)]
mod tests;
