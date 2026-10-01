//! Optional observation of the existing Tokio filesystem awaits. No I/O is replaced.
use std::{
    future::Future,
    sync::atomic::{AtomicU64, Ordering},
};
use tracing::Instrument;

static NEXT_WRITE_ID: AtomicU64 = AtomicU64::new(1);

pub(super) struct WriteContext<'a> {
    backend: &'static str,
    task_id: &'a str,
    role: &'static str,
    write_id: u64,
}

impl<'a> WriteContext<'a> {
    pub(super) fn new(backend: &'static str, task_id: &'a str, role: &'static str) -> Option<Self> {
        tracing::enabled!(target: "rbittorrent::checkpoint_diagnostic", tracing::Level::TRACE).then(
            || Self {
                backend,
                task_id,
                role,
                write_id: NEXT_WRITE_ID.fetch_add(1, Ordering::Relaxed),
            },
        )
    }
}

pub(super) async fn phase<T, E>(
    context: Option<&WriteContext<'_>>,
    phase: &'static str,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let Some(context) = context else {
        return future.await;
    };
    let span = tracing::trace_span!(
        target: "rbittorrent::checkpoint_diagnostic",
        "checkpoint.atomic.phase",
        write_id = context.write_id,
        backend = context.backend,
        task_id = context.task_id,
        role = context.role,
        phase,
        completed = false,
        success = false,
    );
    let completion = span.clone();
    async move {
        let result = future.await;
        // Span close may be delayed by children and does not mean await resumed.
        completion.record("success", result.is_ok());
        completion.record("completed", true);
        result
    }
    .instrument(span)
    .await
}
