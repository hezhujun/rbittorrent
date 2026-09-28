//! Shared display-rate sampling for torrent state and individual peer telemetry.

use std::collections::VecDeque;

const RATE_WINDOW_COUNT: u64 = 5;

pub(super) struct TransferRateSampler {
    started_at: tokio::time::Instant,
    downloaded: u64,
    uploaded: u64,
    initial_rates: (u64, u64),
    wire_downloads: bool,
    wire_uploads: bool,
    buckets: VecDeque<(u64, u64, u64)>,
}

impl TransferRateSampler {
    pub(super) fn new(
        downloaded: u64,
        uploaded: u64,
        download_rate: u64,
        upload_rate: u64,
    ) -> Self {
        Self {
            started_at: tokio::time::Instant::now(),
            downloaded,
            uploaded,
            initial_rates: (download_rate, upload_rate),
            wire_downloads: false,
            wire_uploads: false,
            buckets: VecDeque::new(),
        }
    }

    pub(super) fn record_payload(&mut self, downloaded: u64, uploaded: u64) {
        self.wire_downloads |= downloaded > 0;
        self.wire_uploads |= uploaded > 0;
        self.record_at(downloaded, uploaded, tokio::time::Instant::now());
    }

    fn record_at(&mut self, downloaded: u64, uploaded: u64, now: tokio::time::Instant) {
        self.expire(now);
        if downloaded == 0 && uploaded == 0 {
            return;
        }
        let second = now.duration_since(self.started_at).as_secs();
        if let Some((at, down, up)) = self.buckets.back_mut()
            && *at == second
        {
            *down = down.saturating_add(downloaded);
            *up = up.saturating_add(uploaded);
        } else {
            self.buckets.push_back((second, downloaded, uploaded));
        }
    }

    fn expire(&mut self, now: tokio::time::Instant) {
        while self.buckets.front().is_some_and(|(at, _, _)| {
            now.duration_since(self.started_at)
                .as_secs()
                .saturating_sub(*at)
                > RATE_WINDOW_COUNT
        }) {
            self.buckets.pop_front();
        }
    }

    pub(super) fn sample(&mut self, downloaded: u64, uploaded: u64) -> (u64, u64) {
        self.sample_at(downloaded, uploaded, tokio::time::Instant::now())
    }

    fn sample_at(
        &mut self,
        downloaded: u64,
        uploaded: u64,
        now: tokio::time::Instant,
    ) -> (u64, u64) {
        // Non-wire callers retain a cumulative-counter fallback. Peer sessions record payload
        // immediately, so a later piece commit must not count those bytes a second time.
        let down = if self.wire_downloads {
            0
        } else {
            downloaded.saturating_sub(self.downloaded)
        };
        let up = if self.wire_uploads {
            0
        } else {
            uploaded.saturating_sub(self.uploaded)
        };
        self.downloaded = downloaded;
        self.uploaded = uploaded;
        self.record_at(down, up, now);
        let second = now.duration_since(self.started_at).as_secs();
        if second == 0 {
            return self.initial_rates;
        }
        // Only completed one-second buckets participate. Missing seconds are zero;
        // polling never advances the clock or changes the fixed 1+2+3+4+5 divisor.
        let (down, up) = self
            .buckets
            .iter()
            .fold((0u128, 0u128), |(d, u), (at, x, y)| {
                let age = second.saturating_sub(*at);
                let weight = if (1..=RATE_WINDOW_COUNT).contains(&age) {
                    u128::from(RATE_WINDOW_COUNT + 1 - age)
                } else {
                    0
                };
                (d + u128::from(*x) * weight, u + u128::from(*y) * weight)
            });
        let rate = |weighted: u128| u64::try_from(weighted / 15).unwrap_or(u64::MAX);
        (rate(down), rate(up))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn transfer_rate_sampler_uses_rolling_window_and_does_not_double_count_reads() {
        let started_at = tokio::time::Instant::now();
        let mut sampler = TransferRateSampler::new(100, 20, 0, 0);
        sampler.started_at = started_at;

        assert_eq!(
            sampler.sample_at(200, 30, started_at + Duration::from_millis(250)),
            (0, 0)
        );
        assert_eq!(
            sampler.sample_at(1_100, 220, started_at + Duration::from_secs(2)),
            (26, 2)
        );
        assert_eq!(
            sampler.sample_at(1_350, 270, started_at + Duration::from_millis(2_250)),
            (26, 2)
        );
    }

    #[test]
    fn payload_rate_burst_fades_instead_of_dropping_at_two_seconds() {
        let mut sampler = TransferRateSampler::new(0, 0, 0, 0);
        let at = sampler.started_at + Duration::from_secs(10);
        sampler.wire_downloads = true;
        sampler.wire_uploads = true;
        sampler.record_at(90_000, 45_000, at);
        assert_eq!(sampler.sample_at(0, 0, at), (0, 0));
        for seconds in 1..6 {
            let now = at + Duration::from_secs(seconds);
            let current = sampler.sample_at(0, 0, now);
            assert_eq!(current, (6_000 * (6 - seconds), 3_000 * (6 - seconds)));
            assert_eq!(current, sampler.sample_at(90_000, 45_000, now));
        }
        assert_eq!(
            sampler.sample_at(90_000, 45_000, at + Duration::from_secs(6)),
            (0, 0)
        );
    }

    #[test]
    fn payload_rate_uses_five_completed_seconds_with_increasing_weights() {
        let mut sampler = TransferRateSampler::new(0, 0, 0, 0);
        let start = sampler.started_at;
        sampler.wire_downloads = true;
        sampler.wire_uploads = true;
        for second in 0..5 {
            sampler.record_at(
                1_500 * (second + 1),
                3_000 * (second + 1),
                start + Duration::from_secs(second),
            );
        }
        let now = start + Duration::from_secs(5);
        assert_eq!(sampler.sample_at(0, 0, now), (5_500, 11_000));
        sampler.record_at(100_000, 200_000, now);
        assert_eq!(
            sampler.sample_at(0, 0, now + Duration::from_millis(999)),
            (5_500, 11_000)
        );
        assert_eq!(
            sampler.sample_at(0, 0, start + Duration::from_secs(20)),
            (0, 0)
        );
        assert!(sampler.buckets.is_empty());
    }

    #[test]
    fn payload_rate_steady_stream_preserves_scale_and_bounded_storage() {
        let mut sampler = TransferRateSampler::new(0, 0, 0, 0);
        let start = sampler.started_at;
        sampler.wire_downloads = true;
        sampler.wire_uploads = true;
        for tick in 1..=240 {
            let now = start + Duration::from_millis(tick * 250);
            sampler.record_at(25_000, 12_500, now);
            let (down, up) = sampler.sample_at(0, 0, now);
            if tick >= 24 {
                assert_eq!(down, 100_000);
                assert_eq!(up, 50_000);
            }
            assert!(sampler.buckets.len() <= 6);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn payload_rates_update_before_commit_and_decay_without_polling() {
        let mut rates = TransferRateSampler::new(0, 0, 0, 0);
        tokio::time::advance(Duration::from_millis(500)).await;
        rates.record_payload(16384, 8192);
        assert_eq!(rates.sample(0, 0), (0, 0));
        tokio::time::advance(Duration::from_millis(500)).await;
        let initial = rates.sample(0, 0);
        assert!(initial.0 > 0 && initial.1 > 0);
        // Completing the piece must not add those same bytes again.
        assert_eq!(rates.sample(16384, 8192), initial);
        tokio::time::advance(Duration::from_secs(3)).await;
        let fading = rates.sample(16384, 8192);
        assert!(fading.0 > 0 && fading.0 < initial.0);
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(rates.sample(16384, 8192), (0, 0));
        rates.record_payload(8192, 4096);
        assert_eq!(rates.sample(16384, 8192), (0, 0));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(rates.sample(16384, 8192), (2730, 1365));
        assert!(rates.buckets.len() <= 6);
    }
}
