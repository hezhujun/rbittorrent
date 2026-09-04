use std::error::Error;
use std::time::Duration;

use tokio::time::Instant;

#[derive(Debug)]
pub struct PeerSnubTracker {
    timeout: Duration,
    outstanding_requests: u32,
    last_progress_at: Option<Instant>,
}

impl PeerSnubTracker {
    pub fn try_new(timeout: Duration) -> Result<Self, Box<dyn Error>> {
        if timeout.is_zero() {
            return Err("peer snub timeout must be positive".into());
        }
        Ok(Self {
            timeout,
            outstanding_requests: 0,
            last_progress_at: None,
        })
    }

    pub fn new(timeout: Duration) -> Self {
        Self::try_new(timeout).expect("peer snub timeout must be positive")
    }

    pub fn request_sent_at(&mut self, now: Instant) -> Result<(), Box<dyn Error>> {
        if self
            .last_progress_at
            .is_some_and(|last_progress| now < last_progress)
        {
            return Err("peer snub clock moved backwards".into());
        }
        let next = self
            .outstanding_requests
            .checked_add(1)
            .ok_or("peer snub outstanding request count overflow")?;
        if self.outstanding_requests == 0 {
            self.last_progress_at = Some(now);
        }
        self.outstanding_requests = next;
        Ok(())
    }

    pub fn block_received_at(&mut self, now: Instant) -> Result<(), Box<dyn Error>> {
        if self.outstanding_requests == 0 {
            return Err("peer snub tracker received a block without an outstanding request".into());
        }
        if self
            .last_progress_at
            .is_some_and(|last_progress| now < last_progress)
        {
            return Err("peer snub clock moved backwards".into());
        }
        self.outstanding_requests -= 1;
        self.last_progress_at = (self.outstanding_requests > 0).then_some(now);
        Ok(())
    }

    pub fn cancelled_request(&mut self) -> Result<(), Box<dyn Error>> {
        if self.outstanding_requests == 0 {
            return Err("peer snub tracker cancelled a request that is not outstanding".into());
        }
        self.outstanding_requests -= 1;
        if self.outstanding_requests == 0 {
            self.last_progress_at = None;
        }
        Ok(())
    }

    pub fn restart_wait_at(&mut self, now: Instant) -> Result<(), Box<dyn Error>> {
        if self.outstanding_requests == 0 {
            return Err("peer snub tracker cannot restart without an outstanding request".into());
        }
        if self
            .last_progress_at
            .is_some_and(|last_progress| now < last_progress)
        {
            return Err("peer snub clock moved backwards".into());
        }
        self.last_progress_at = Some(now);
        Ok(())
    }

    pub fn outstanding_requests(&self) -> u32 {
        self.outstanding_requests
    }

    pub fn is_snubbed_at(&self, now: Instant) -> bool {
        self.outstanding_requests > 0
            && self.last_progress_at.is_some_and(|last_progress| {
                now.checked_duration_since(last_progress)
                    .is_some_and(|elapsed| elapsed >= self.timeout)
            })
    }

    #[cfg(test)]
    fn set_outstanding_requests_for_test(&mut self, outstanding_requests: u32) {
        self.outstanding_requests = outstanding_requests;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::Instant;

    use super::PeerSnubTracker;

    #[test]
    fn peer_is_snubbed_only_after_outstanding_request_has_no_progress_for_sixty_seconds() {
        let start = Instant::now();
        let mut tracker = PeerSnubTracker::new(Duration::from_secs(60));

        assert!(!tracker.is_snubbed_at(start + Duration::from_secs(120)));
        tracker.request_sent_at(start).unwrap();
        assert!(!tracker.is_snubbed_at(start + Duration::from_secs(59)));
        assert!(tracker.is_snubbed_at(start + Duration::from_secs(60)));
    }

    #[test]
    fn received_block_resets_deadline_and_finishes_one_request() {
        let start = Instant::now();
        let mut tracker = PeerSnubTracker::new(Duration::from_secs(60));
        tracker.request_sent_at(start).unwrap();
        tracker.request_sent_at(start).unwrap();

        tracker
            .block_received_at(start + Duration::from_secs(50))
            .unwrap();
        assert_eq!(tracker.outstanding_requests(), 1);
        assert!(!tracker.is_snubbed_at(start + Duration::from_secs(109)));
        assert!(tracker.is_snubbed_at(start + Duration::from_secs(110)));
        tracker
            .block_received_at(start + Duration::from_secs(110))
            .unwrap();
        assert!(!tracker.is_snubbed_at(start + Duration::from_secs(500)));
    }

    #[test]
    fn cancellation_removes_request_without_counting_as_progress() {
        let start = Instant::now();
        let mut tracker = PeerSnubTracker::new(Duration::from_secs(60));
        tracker.request_sent_at(start).unwrap();
        tracker.cancelled_request().unwrap();

        assert_eq!(tracker.outstanding_requests(), 0);
        assert!(!tracker.is_snubbed_at(start + Duration::from_secs(60)));
    }

    #[test]
    fn retransmitting_after_unchoke_restarts_wait_without_counting_requests_twice() {
        let start = Instant::now();
        let mut tracker = PeerSnubTracker::new(Duration::from_secs(60));
        tracker.request_sent_at(start).unwrap();

        tracker
            .restart_wait_at(start + Duration::from_secs(50))
            .unwrap();

        assert_eq!(tracker.outstanding_requests(), 1);
        assert!(!tracker.is_snubbed_at(start + Duration::from_secs(109)));
        assert!(tracker.is_snubbed_at(start + Duration::from_secs(110)));
    }

    #[test]
    fn invalid_timeout_overflow_and_underflow_leave_state_unchanged() {
        assert!(PeerSnubTracker::try_new(Duration::ZERO).is_err());
        let start = Instant::now();
        let mut tracker = PeerSnubTracker::new(Duration::from_secs(60));
        assert!(tracker.block_received_at(start).is_err());
        assert!(tracker.cancelled_request().is_err());
        assert!(tracker.restart_wait_at(start).is_err());
        assert_eq!(tracker.outstanding_requests(), 0);

        tracker.set_outstanding_requests_for_test(u32::MAX);
        assert!(tracker.request_sent_at(start).is_err());
        assert_eq!(tracker.outstanding_requests(), u32::MAX);
    }
}
