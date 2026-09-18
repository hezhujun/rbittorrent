use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

pub(crate) const MAX_PEER_CANDIDATES: usize = 4096;

/// The pool keeps one reference; connection/session ownership keeps the endpoint busy.
/// Pending or locally cancelled attempts do not count as remote failures.
#[derive(Default)]
pub(crate) struct PeerAttempt(
    pub(super) AtomicU8,
    std::sync::Mutex<Option<super::durable_candidates::Completion>>,
);

impl PeerAttempt {
    pub(super) const PENDING: u8 = 0;
    pub(super) const NO_PAYLOAD: u8 = 1;
    pub(super) const SUPPLIED: u8 = 2;
    pub(super) const NEUTRAL: u8 = 3;

    pub(super) fn attach(&self, completion: super::durable_candidates::Completion) {
        *self.1.lock().expect("peer completion lock poisoned") = Some(completion);
    }

    pub(crate) async fn persist(&self) -> Result<(), String> {
        let completion = self
            .1
            .lock()
            .map_err(|_| "peer completion lock poisoned")?
            .clone();
        if let Some(completion) = completion {
            completion.save(self.0.load(Ordering::Acquire)).await?;
        }
        Ok(())
    }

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

pub(super) fn failure_delay(failures: u8) -> Duration {
    Duration::from_secs((30u64 << failures.saturating_sub(1).min(5)).min(600))
}
