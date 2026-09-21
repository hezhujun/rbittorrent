//! A bounded payload-rate sampler for the outgoing block request queue.
//! Separate from UI speed smoothing: three complete seconds target three seconds
//! of work, with at most three seconds of initial window growth.
use tokio::time::Instant;

pub(super) struct DownloadRequestWindow {
    started: Option<Instant>,
    second: u64,
    bytes: [u64; 4],
    startup: usize,
}

impl Default for DownloadRequestWindow {
    fn default() -> Self {
        Self {
            started: None,
            second: 0,
            bytes: [0; 4],
            startup: 16,
        }
    }
}

impl DownloadRequestWindow {
    pub(super) fn request_sent(&mut self, now: Instant) {
        self.started.get_or_insert(now);
    }

    fn advance(&mut self, now: Instant) {
        let Some(started) = self.started else { return };
        let second = now.saturating_duration_since(started).as_secs();
        if second <= self.second {
            return;
        }
        if second - self.second >= 4 {
            self.bytes.fill(0);
        } else {
            for tick in self.second + 1..=second {
                self.bytes[(tick % 4) as usize] = 0;
            }
        }
        self.second = second;
    }

    pub(super) fn accepted_block(&mut self, bytes: u64, now: Instant) {
        self.advance(now);
        if self.second < 3 {
            self.startup = (self.startup + 1).min(128);
        }
        let bucket = &mut self.bytes[(self.second % 4) as usize];
        *bucket = bucket.saturating_add(bytes);
    }

    pub(super) fn target(&mut self, now: Instant) -> usize {
        self.advance(now);
        if self.started.is_none() || self.second < 3 {
            return self.startup;
        }
        let current = (self.second % 4) as usize;
        let bytes = self
            .bytes
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != current)
            .fold(0u64, |sum, (_, bytes)| sum.saturating_add(*bytes));
        // Three seconds of observed bytes / three seconds * three-second target.
        bytes.div_ceil(16 * 1024).clamp(2, 128) as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn idle_time_before_first_request_does_not_consume_startup() {
        let mut window = DownloadRequestWindow::default();
        let now = Instant::now();
        assert_eq!(window.target(now + Duration::from_secs(600)), 16);
        window.request_sent(now + Duration::from_secs(600));
        window.accepted_block(16384, now + Duration::from_secs(600));
        assert_eq!(window.target(now + Duration::from_secs(601)), 17);
    }

    #[test]
    fn fast_history_expires_after_idle_without_restarting_growth() {
        let mut window = DownloadRequestWindow::default();
        let now = Instant::now();
        window.request_sent(now);
        for second in 0..3 {
            window.accepted_block(2 * 1024 * 1024, now + Duration::from_secs(second));
        }
        assert_eq!(window.target(now + Duration::from_secs(3)), 128);
        assert_eq!(window.target(now + Duration::from_secs(7)), 2);
        window.accepted_block(16384, now + Duration::from_secs(7));
        assert_eq!(window.target(now + Duration::from_secs(8)), 2);
    }
}
