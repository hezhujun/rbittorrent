use crate::tracker::response::PeerInfo;
use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};
use std::time::Duration;
use tokio::time::Instant;

pub(crate) const MAX_PEER_CANDIDATES: usize = 4096;

/// The pool keeps one reference; connection/session ownership keeps the endpoint busy.
/// Pending or locally cancelled attempts do not count as remote failures.
#[derive(Default)]
pub(crate) struct PeerAttempt(AtomicU8);

impl PeerAttempt {
    const PENDING: u8 = 0;
    const NO_PAYLOAD: u8 = 1;
    const SUPPLIED: u8 = 2;
    const NEUTRAL: u8 = 3;

    pub(crate) fn handshake_completed(&self) {
        let _ = self.0.compare_exchange(
            Self::PENDING,
            Self::NO_PAYLOAD,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    pub(crate) fn finish(&self, supplied_payload: bool, neutral: bool) {
        self.0.store(
            if supplied_payload {
                Self::SUPPLIED
            } else if neutral {
                Self::NEUTRAL
            } else {
                Self::NO_PAYLOAD
            },
            Ordering::Release,
        );
    }
}

fn failure_delay(failures: u8) -> Duration {
    Duration::from_secs((30u64 << failures.saturating_sub(1).min(5)).min(600))
}

fn key(peer: &PeerInfo) -> (String, u16) {
    (peer.ip.clone(), peer.port)
}

struct Candidate {
    peer: PeerInfo,
    failures: u8,
    due: Instant,
    lease: Option<Arc<PeerAttempt>>,
    sequence: u64,
    reconnect_delay: Duration,
    retired: bool,
    attempted: bool,
}

/// A lease moves from the connecting task into the delivered session. Its
/// lifetime, not a cached status flag, prevents duplicate outbound connections.
pub(crate) struct PeerCandidatePool {
    entries: BTreeMap<(String, u16), Candidate>,
    capacity: usize,
    sequence: u64,
}

impl PeerCandidatePool {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            capacity: capacity.clamp(1, MAX_PEER_CANDIDATES),
            sequence: 0,
        }
    }

    pub(crate) fn insert(&mut self, peer: PeerInfo, now: Instant) {
        let endpoint = key(&peer);
        if let Some(entry) = self.entries.get_mut(&endpoint) {
            entry.retired = false;
            return;
        }
        if peer.ip.is_empty()
            || peer.ip.contains('\0')
            || !crate::magnet::is_usable_magnet_peer(&peer)
        {
            return;
        }
        if self.entries.len() == self.capacity {
            // Keep live leases. Prefer replacing failed candidates, then the
            // oldest untried entry so fresh discovery always has a foothold.
            let victim = self
                .entries
                .iter()
                .filter(|(_, e)| e.lease.is_none())
                .min_by_key(|(_, e)| (std::cmp::Reverse(e.failures), e.sequence))
                .map(|(k, _)| k.clone());
            let Some(victim) = victim else {
                return;
            };
            self.entries.remove(&victim);
        }
        self.sequence = self.sequence.saturating_add(1);
        self.entries.insert(
            endpoint,
            Candidate {
                peer,
                failures: 0,
                due: now,
                lease: None,
                sequence: self.sequence,
                reconnect_delay: Duration::from_secs(30),
                retired: false,
                attempted: false,
            },
        );
    }

    pub(crate) fn hold_existing(&mut self, peer: PeerInfo, lease: Arc<PeerAttempt>, now: Instant) {
        self.insert(peer.clone(), now);
        if let Some(entry) = self.entries.get_mut(&key(&peer)) {
            entry.lease = Some(lease);
            entry.attempted = true;
        }
    }

    pub(crate) fn reap(&mut self, now: Instant) {
        self.entries.retain(|_, e| {
            !e.retired
                || e.lease
                    .as_ref()
                    .is_some_and(|lease| Arc::strong_count(lease) > 1)
        });
        for entry in self.entries.values_mut() {
            if entry
                .lease
                .as_ref()
                .is_some_and(|lease| Arc::strong_count(lease) == 1)
            {
                let outcome = entry.lease.take().unwrap().0.load(Ordering::Acquire);
                let delay = match outcome {
                    PeerAttempt::NO_PAYLOAD => {
                        entry.failures = entry.failures.saturating_add(1);
                        if entry.reconnect_delay.is_zero() {
                            Duration::ZERO
                        } else {
                            failure_delay(entry.failures)
                        }
                    }
                    PeerAttempt::SUPPLIED => {
                        entry.failures = 0;
                        entry.reconnect_delay
                    }
                    _ => entry.reconnect_delay,
                };
                entry.due = now + delay;
                tracing::debug!(peer_ip = %entry.peer.ip, peer_port = entry.peer.port,
                    supplied_payload = outcome == PeerAttempt::SUPPLIED,
                    neutral = outcome == PeerAttempt::NEUTRAL || outcome == PeerAttempt::PENDING,
                    failures = entry.failures, retry_after_seconds = delay.as_secs(),
                    "peer session released candidate");
            }
        }
    }

    pub(crate) fn has_ready(&self, now: Instant) -> bool {
        self.entries
            .values()
            .any(|e| !e.retired && e.lease.is_none() && e.due <= now)
    }

    pub(crate) fn take_ready(&mut self, now: Instant) -> Option<(PeerInfo, Arc<PeerAttempt>)> {
        self.reap(now);
        let endpoint = self
            .entries
            .iter()
            .filter(|(_, e)| !e.retired && e.lease.is_none() && e.due <= now)
            .min_by_key(|(_, e)| (e.attempted, e.due, e.sequence))
            .map(|(k, _)| k.clone())?;
        let entry = self.entries.get_mut(&endpoint)?;
        let lease = Arc::new(PeerAttempt::default());
        entry.attempted = true;
        entry.lease = Some(Arc::clone(&lease));
        tracing::debug!(peer_ip = %entry.peer.ip, peer_port = entry.peer.port, failures = entry.failures, "dispatching peer candidate");
        Some((entry.peer.clone(), lease))
    }

    pub(crate) fn failed(&mut self, peer: &PeerInfo, now: Instant) {
        if let Some(entry) = self.entries.get_mut(&key(peer)) {
            entry.failures = entry.failures.saturating_add(1);
            let seconds = failure_delay(entry.failures).as_secs();
            entry.lease = None;
            entry.due = now + Duration::from_secs(seconds);
            tracing::debug!(peer_ip = %peer.ip, peer_port = peer.port, failures = entry.failures, retry_after_seconds = seconds, "peer entered backoff");
        }
    }

    pub(crate) fn set_reconnect_delay(&mut self, peer: &PeerInfo, delay: Duration) {
        if let Some(entry) = self.entries.get_mut(&key(peer)) {
            entry.reconnect_delay = delay;
        }
    }

    pub(crate) fn retry_after(&mut self, peer: &PeerInfo, now: Instant, delay: Duration) {
        if let Some(entry) = self.entries.get_mut(&key(peer)) {
            entry.due = now + delay;
        }
    }

    pub(crate) fn retain(&mut self, mut allowed: impl FnMut(&PeerInfo) -> bool) {
        self.entries.retain(|_, entry| {
            entry.retired = !allowed(&entry.peer);
            !entry.retired
                || entry
                    .lease
                    .as_ref()
                    .is_some_and(|lease| Arc::strong_count(lease) > 1)
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(port: u16) -> PeerInfo {
        PeerInfo {
            ip: "127.0.0.1".into(),
            port,
            peer_id: None,
        }
    }

    #[test]
    fn handshake_only_sessions_accumulate_backoff() {
        let mut pool = PeerCandidatePool::new(1);
        let mut now = Instant::now();
        pool.insert(peer(1), now);
        for delay in [30, 60, 120, 240, 480, 600] {
            let (_, lease) = pool.take_ready(now).unwrap();
            lease.handshake_completed();
            drop(lease);
            pool.reap(now);
            assert!(
                pool.take_ready(now + Duration::from_secs(delay - 1))
                    .is_none()
            );
            now += Duration::from_secs(delay);
        }
    }

    #[test]
    fn new_peer_precedes_due_retry_and_rediscovery_cannot_bypass_backoff() {
        let now = Instant::now();
        let mut pool = PeerCandidatePool::new(4);
        pool.insert(peer(1), now);
        let (_, lease) = pool.take_ready(now).unwrap();
        pool.failed(&peer(1), now);
        drop(lease);
        pool.insert(peer(1), now);
        assert!(pool.take_ready(now + Duration::from_secs(29)).is_none());
        pool.insert(peer(2), now + Duration::from_secs(30));
        assert_eq!(
            pool.take_ready(now + Duration::from_secs(30))
                .unwrap()
                .0
                .port,
            2
        );
        assert_eq!(
            pool.take_ready(now + Duration::from_secs(30))
                .unwrap()
                .0
                .port,
            1
        );
    }

    #[test]
    fn success_holds_endpoint_until_session_drop_then_retries_with_reset_history() {
        let mut pool = PeerCandidatePool::new(4);
        let mut now = Instant::now();
        pool.insert(peer(1), now);
        for seconds in [30, 60, 120, 240, 480, 600, 600] {
            let (_, lease) = pool.take_ready(now).unwrap();
            pool.failed(&peer(1), now);
            drop(lease);
            assert!(
                pool.take_ready(now + Duration::from_secs(seconds - 1))
                    .is_none()
            );
            now += Duration::from_secs(seconds);
        }
        let (_, lease) = pool.take_ready(now).unwrap();
        lease.handshake_completed();
        lease.finish(true, false);
        pool.insert(peer(1), now);
        assert!(pool.take_ready(now + Duration::from_secs(3600)).is_none());
        drop(lease);
        pool.reap(now);
        assert!(pool.take_ready(now + Duration::from_secs(29)).is_none());
        assert!(pool.take_ready(now + Duration::from_secs(30)).is_some());
    }

    #[test]
    fn cancellation_preserves_history_and_static_sessions_keep_fast_retry() {
        let mut pool = PeerCandidatePool::new(1);
        let now = Instant::now();
        pool.insert(peer(1), now);
        let (_, lease) = pool.take_ready(now).unwrap();
        pool.failed(&peer(1), now);
        drop(lease);
        let now = now + Duration::from_secs(30);
        let (_, lease) = pool.take_ready(now).unwrap();
        lease.handshake_completed();
        lease.finish(false, true);
        drop(lease);
        pool.reap(now);
        assert_eq!(pool.entries[&key(&peer(1))].failures, 1);
        let now = now + Duration::from_secs(30);
        let (_, lease) = pool.take_ready(now).unwrap();
        pool.set_reconnect_delay(&peer(1), Duration::ZERO);
        lease.finish(false, false);
        drop(lease);
        assert!(pool.take_ready(now).is_some());
    }

    #[test]
    fn bounded_pool_never_evicts_a_live_endpoint_and_scope_removal_does_not_revive_it() {
        let now = Instant::now();
        let mut pool = PeerCandidatePool::new(2);
        pool.insert(peer(1), now);
        let (_, lease) = pool.take_ready(now).unwrap();
        lease.handshake_completed();
        for port in 2..100 {
            pool.insert(peer(port), now);
            assert!(pool.entries.len() <= 2);
        }
        assert!(pool.entries.contains_key(&key(&peer(1))));
        pool.retain(|p| p.port == 99);
        drop(lease);
        pool.reap(now + Duration::from_secs(900));
        assert_eq!(
            pool.take_ready(now + Duration::from_secs(900))
                .unwrap()
                .0
                .port,
            99
        );
        assert!(pool.take_ready(now + Duration::from_secs(900)).is_none());
    }
}
