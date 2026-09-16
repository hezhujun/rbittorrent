//! Payload transferred during this process lifetime; never restored from checkpoints.
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
struct Counters {
    downloaded: AtomicU64,
    uploaded: AtomicU64,
}

static TOTALS: Counters = Counters {
    downloaded: AtomicU64::new(0),
    uploaded: AtomicU64::new(0),
};

impl Counters {
    fn record(&self, downloaded: u64, uploaded: u64) {
        for (counter, amount) in [(&self.downloaded, downloaded), (&self.uploaded, uploaded)] {
            let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                Some(value.saturating_add(amount))
            });
        }
    }

    fn snapshot(&self) -> (u64, u64) {
        (
            self.downloaded.load(Ordering::Relaxed),
            self.uploaded.load(Ordering::Relaxed),
        )
    }
}

pub(crate) fn record(downloaded: u64, uploaded: u64) {
    TOTALS.record(downloaded, uploaded);
}

pub fn process_totals() -> (u64, u64) {
    TOTALS.snapshot()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn totals_accumulate_without_reset_and_saturate() {
        let totals = Counters::default();
        assert_eq!(totals.snapshot(), (0, 0));
        totals.record(16, 8);
        totals.record(32, 4);
        assert_eq!(totals.snapshot(), (48, 12));
        totals.record(u64::MAX, 0);
        assert_eq!(totals.snapshot(), (u64::MAX, 12));
        assert_eq!(Counters::default().snapshot(), (0, 0));
    }
}
