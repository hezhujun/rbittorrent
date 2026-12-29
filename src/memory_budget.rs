//! Optional process-wide budgets. Never wait for capacity while holding torrent locks.
use std::sync::{
    Arc, LazyLock, OnceLock,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(crate) const MIB: usize = 1024 * 1024;
pub(crate) fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("RBITTORRENT_LOW_MEMORY").as_deref() == Ok("1"))
}
pub(crate) struct Pool {
    slots: Arc<Semaphore>,
    limit: usize,
}
impl Pool {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(limit)),
            limit,
        }
    }
    pub(crate) fn take(&self, amount: u32) -> Option<OwnedSemaphorePermit> {
        self.slots.clone().try_acquire_many_owned(amount).ok()
    }
    fn used(&self) -> usize {
        self.limit - self.slots.available_permits()
    }
}
pub(crate) static SESSIONS: LazyLock<Pool> = LazyLock::new(|| Pool::new(64));
pub(crate) static PARTIALS: LazyLock<Pool> = LazyLock::new(|| Pool::new(32 * MIB));
static PIECES: LazyLock<Pool> = LazyLock::new(|| Pool::new(128 * MIB));
static PAUSED: AtomicBool = AtomicBool::new(false);
pub(crate) static BATCHES: AtomicU64 = AtomicU64::new(0);
pub(crate) static OBSERVED: AtomicU64 = AtomicU64::new(0);
pub(crate) static ROWS: AtomicU64 = AtomicU64::new(0);
pub(crate) fn metadata_jobs() -> usize {
    if !enabled() {
        4
    } else if PAUSED.load(Ordering::Relaxed) {
        0
    } else {
        1
    }
}
#[derive(Debug)]
pub(crate) struct Busy;
impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("piece buffer budget temporarily full")
    }
}
impl std::error::Error for Busy {}
pub(crate) fn reserve_piece(
    len: u32,
) -> Result<Option<OwnedSemaphorePermit>, Box<dyn std::error::Error>> {
    if !enabled() {
        return Ok(None);
    }
    // Even with a full partial cache there must be space to reclaim a cached plan.
    if len as usize > PIECES.limit - PARTIALS.limit {
        return Err("piece exceeds low-memory maximum of 96 MiB".into());
    }
    Ok(Some(PIECES.take(len).ok_or(Busy)?))
}

fn kib(input: &str, field: &str) -> Option<u64> {
    input.lines().find_map(|line| {
        line.strip_prefix(field)?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    })
}
fn pressure(previous: bool, available: Option<u64>, rss: Option<u64>) -> bool {
    if available.is_some_and(|n| n <= 128 * 1024) || rss.is_some_and(|n| n >= 420 * 1024) {
        return true;
    }
    previous
        && !(available.is_some_and(|n| n >= 224 * 1024) && rss.is_some_and(|n| n <= 352 * 1024))
}
/// Owned by the service, sampled independently of collector activity.
pub async fn monitor(mut stop: tokio::sync::watch::Receiver<bool>) {
    if !enabled() {
        return;
    }
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut iteration = 0u64;
    while !*stop.borrow() {
        tokio::select! {biased; _=stop.changed()=>break, _=tick.tick()=>{}}
        let status = tokio::fs::read_to_string("/proc/self/status")
            .await
            .unwrap_or_default();
        let mem = tokio::fs::read_to_string("/proc/meminfo")
            .await
            .unwrap_or_default();
        let rss = kib(&status, "VmRSS:");
        let available = kib(&mem, "MemAvailable:");
        let old = PAUSED.load(Ordering::Relaxed);
        let paused = pressure(old, available, rss);
        PAUSED.store(paused, Ordering::Relaxed);
        if iteration.is_multiple_of(12) || old != paused {
            tracing::info!(
                rss_kib = ?rss, available_kib = ?available,
                swap_kib = ?kib(&status, "VmSwap:"), peak_kib = ?kib(&status, "VmHWM:"),
                sessions = SESSIONS.used(), piece_bytes = PIECES.used(),
                partial_bytes = PARTIALS.used(), metadata_paused = paused,
                observation_batches = BATCHES.load(Ordering::Relaxed),
                observations = OBSERVED.load(Ordering::Relaxed),
                observation_rows = ROWS.load(Ordering::Relaxed),
                "low-memory service sample"
            );
        }
        iteration += 1;
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_returns_capacity_on_drop_and_rejects_overcommit() {
        let pool = Pool::new(64);
        let leases: Vec<_> = (0..64).map(|_| pool.take(1).unwrap()).collect();
        assert!(pool.take(1).is_none());
        drop(leases);
        assert_eq!(pool.used(), 0);
        let half = pool.take(32).unwrap();
        assert!(pool.take(33).is_none());
        drop(half);
        assert_eq!(pool.take(64).unwrap().num_permits(), 64);
    }

    #[test]
    fn pressure_has_hysteresis_and_missing_fields_do_not_force_recovery() {
        let mut paused = false;
        for (avail, rss, want) in [
            (128, 200, true),
            (170, 200, true),
            (230, 200, false),
            (400, 440, true),
            (400, 390, true),
            (400, 300, false),
        ] {
            paused = pressure(paused, Some(avail * 1024), Some(rss * 1024));
            assert_eq!(paused, want);
        }
        assert!(pressure(true, None, None));
        assert_eq!(kib("VmRSS:  456 kB\nVmSwap: 88 kB", "VmRSS:"), Some(456));
        assert_eq!(kib("VmSize: 900 kB", "VmRSS:"), None);
    }
}

#[cfg(test)]
#[test]
fn low_memory_process_reserves_before_allocation_and_releases_on_cancel() {
    // Exercise real process globals in an isolated child without mutating other tests' env.
    if std::env::var_os("RB_BUDGET_FIXTURE").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env("RB_BUDGET_FIXTURE", "1").env("RBITTORRENT_LOW_MEMORY", "1")
            .args(["--exact","memory_budget::low_memory_process_reserves_before_allocation_and_releases_on_cancel"])
            .status().unwrap();
        assert!(status.success());
        return;
    }
    assert_eq!(metadata_jobs(), 1);
    PAUSED.store(true, Ordering::Relaxed);
    assert_eq!(metadata_jobs(), 0);
    let reserved = PIECES.take(128 * MIB as u32).unwrap();
    assert!(reserve_piece(1).unwrap_err().is::<Busy>());
    drop(reserved);
    let slot = reserve_piece(1024).unwrap();
    assert_eq!(PIECES.used(), 1024);
    drop(slot);
    assert_eq!(PIECES.used(), 0);
    assert!(reserve_piece(97 * MIB as u32).is_err());
}
