//! Session-owned connection capacity and endpoint lease.
//! Queuing a session transfers both resources; dropping it releases both.
use std::sync::Arc;

use tokio::sync::OwnedSemaphorePermit;

use super::candidates::PeerAttempt;

#[derive(Default)]
pub(crate) struct SessionAdmission {
    permit: Option<OwnedSemaphorePermit>,
    endpoint_lease: Option<Arc<PeerAttempt>>,
}

impl SessionAdmission {
    pub(crate) fn set_permit(&mut self, permit: OwnedSemaphorePermit) {
        self.permit = Some(permit);
    }

    pub(crate) fn set_endpoint_lease(&mut self, lease: Arc<PeerAttempt>) {
        lease.handshake_completed();
        self.endpoint_lease = Some(lease);
    }

    pub(crate) fn set_outbound(&mut self, permit: OwnedSemaphorePermit, lease: Arc<PeerAttempt>) {
        self.set_permit(permit);
        self.set_endpoint_lease(lease);
    }

    pub(crate) async fn finish(&self, supplied_payload: bool, neutral: bool) -> Result<(), String> {
        if let Some(attempt) = &self.endpoint_lease {
            attempt.finish(supplied_payload, neutral);
            attempt.persist().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer::delivery::{self, DeliveryOutcome};
    use crate::peer::session::PeerSession;
    use crate::peer::state::PeerState;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use tokio::sync::{Semaphore, mpsc};

    #[tokio::test]
    async fn queued_session_owns_capacity_and_endpoint_until_drop() {
        let slots = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&slots).acquire_owned().await.unwrap();
        let lease = Arc::new(PeerAttempt::default());
        let retained = Arc::downgrade(&lease);
        assert_eq!(lease.0.load(Ordering::Acquire), PeerAttempt::PENDING);
        let (stream, _remote) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(1));
        session.set_outbound_admission(permit, lease);
        assert_eq!(
            retained.upgrade().unwrap().0.load(Ordering::Acquire),
            PeerAttempt::NO_PAYLOAD
        );
        let (sender, mut receiver) = mpsc::channel(1);
        assert_eq!(
            delivery::send(&sender, session).await,
            DeliveryOutcome::Sent
        );
        assert_eq!(slots.available_permits(), 0);
        assert!(retained.upgrade().is_some());
        let session = receiver.recv().await.unwrap();
        assert_eq!(slots.available_permits(), 0);
        drop(session);
        assert_eq!(slots.available_permits(), 1);
        assert!(retained.upgrade().is_none());
    }

    #[tokio::test]
    async fn failed_session_delivery_releases_capacity_and_endpoint() {
        let slots = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&slots).acquire_owned().await.unwrap();
        let lease = Arc::new(PeerAttempt::default());
        let retained = Arc::downgrade(&lease);
        let (stream, _remote) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(1));
        session.set_outbound_admission(permit, lease);
        let (sender, receiver) = mpsc::channel(1);
        drop(receiver);
        assert_eq!(
            delivery::send(&sender, session).await,
            DeliveryOutcome::Closed
        );
        assert_eq!(slots.available_permits(), 1);
        assert!(retained.upgrade().is_none());
    }
}
