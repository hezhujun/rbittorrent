//! DEBUG-filtered stage events. No global history is retained; peer endpoints and URLs are not logged.
use std::sync::{
    OnceLock,
    atomic::{AtomicU64, Ordering},
};
use std::time::Instant;

const TARGET: &str = "rbittorrent::pipeline_timing";
static ORIGIN: OnceLock<Instant> = OnceLock::new();
static NEXT: AtomicU64 = AtomicU64::new(1);

fn tick() -> u64 {
    ORIGIN
        .get_or_init(Instant::now)
        .elapsed()
        .as_micros()
        .min(u64::MAX as u128) as u64
}

pub(crate) struct StageTimer(Option<Stage>);
struct Stage {
    hash: [u8; 20],
    name: &'static str,
    id: u64,
    start: Instant,
}
impl StageTimer {
    pub(crate) fn start(hash: [u8; 20], name: &'static str) -> Self {
        if !tracing::enabled!(target: TARGET, tracing::Level::DEBUG) {
            return Self(None);
        }
        let stage = Stage {
            hash,
            name,
            id: NEXT.fetch_add(1, Ordering::Relaxed),
            start: Instant::now(),
        };
        tracing::debug!(target: TARGET, pipeline_schema = 1u64, info_hash = %hex::encode(hash), stage = name, stage_id = stage.id, phase = "start", at_us = tick(), "pipeline stage");
        Self(Some(stage))
    }
    pub(crate) fn finish(mut self, success: bool) {
        self.record(if success { "success" } else { "error" });
    }
    fn record(&mut self, outcome: &'static str) {
        if let Some(stage) = self.0.take() {
            tracing::debug!(target: TARGET, pipeline_schema = 1u64, info_hash = %hex::encode(stage.hash), stage = stage.name, stage_id = stage.id, phase = "end", outcome, elapsed_us = stage.start.elapsed().as_micros().min(u64::MAX as u128) as u64, at_us = tick(), "pipeline stage");
        }
    }
}
impl Drop for StageTimer {
    fn drop(&mut self) {
        self.record("abandoned");
    }
}

pub(crate) fn event(hash: [u8; 20], stage: &'static str, session_id: Option<u64>, units: u64) {
    if tracing::enabled!(target: TARGET, tracing::Level::DEBUG) {
        tracing::debug!(target: TARGET, pipeline_schema = 1u64, info_hash = %hex::encode(hash), stage, phase = "event", session_id, units, at_us = tick(), "pipeline milestone");
    }
}
