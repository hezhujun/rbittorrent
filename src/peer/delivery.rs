//! Bounded handoff policies shared by discovery producers and peer sessions.
//! Sent means accepted by the channel, not persisted by its consumer.
use tokio::sync::{mpsc, watch};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum DeliveryOutcome {
    Sent,
    Shutdown,
    Full,
    Closed,
}

/// Wait for capacity while giving cooperative shutdown priority over delivery.
pub(crate) async fn send_with_shutdown<T>(
    sender: &mpsc::Sender<T>,
    value: T,
    shutdown: &mut watch::Receiver<bool>,
) -> DeliveryOutcome {
    loop {
        if *shutdown.borrow() {
            return DeliveryOutcome::Shutdown;
        }
        let permit = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return DeliveryOutcome::Shutdown;
                }
                continue;
            }
            permit = sender.reserve() => permit,
        };
        match permit {
            Ok(permit) => {
                if *shutdown.borrow() {
                    return DeliveryOutcome::Shutdown;
                }
                permit.send(value);
                return DeliveryOutcome::Sent;
            }
            Err(_) if *shutdown.borrow() => return DeliveryOutcome::Shutdown,
            Err(_) => return DeliveryOutcome::Closed,
        }
    }
}

/// The caller owns cancellation of this wait (for example, a discovery round).
pub(crate) async fn send<T>(sender: &mpsc::Sender<T>, value: T) -> DeliveryOutcome {
    match sender.send(value).await {
        Ok(()) => DeliveryOutcome::Sent,
        Err(_) => DeliveryOutcome::Closed,
    }
}

/// Congestion-sensitive producers can discard a batch without suspending.
pub(crate) fn try_send<T>(sender: &mpsc::Sender<T>, value: T) -> DeliveryOutcome {
    match sender.try_send(value) {
        Ok(()) => DeliveryOutcome::Sent,
        Err(mpsc::error::TrySendError::Full(_)) => DeliveryOutcome::Full,
        Err(mpsc::error::TrySendError::Closed(_)) => DeliveryOutcome::Closed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_delivery_waits_for_capacity_and_preserves_order() {
        let (sender, mut receiver) = mpsc::channel(1);
        sender.send(1).await.unwrap();
        let (_stop, mut shutdown) = watch::channel(false);
        let mut delivery = Box::pin(send_with_shutdown(&sender, 2, &mut shutdown));
        assert!(futures_util::poll!(delivery.as_mut()).is_pending());
        assert_eq!(receiver.recv().await, Some(1));
        assert_eq!(delivery.await, DeliveryOutcome::Sent);
        assert_eq!(receiver.recv().await, Some(2));
    }

    #[tokio::test]
    async fn shutdown_wins_when_full_queue_becomes_ready() {
        let (sender, mut receiver) = mpsc::channel(1);
        sender.send(1).await.unwrap();
        let (stop, mut shutdown) = watch::channel(false);
        let mut delivery = Box::pin(send_with_shutdown(&sender, 2, &mut shutdown));
        assert!(futures_util::poll!(delivery.as_mut()).is_pending());
        assert_eq!(receiver.recv().await, Some(1));
        stop.send_replace(true);
        assert_eq!(delivery.await, DeliveryOutcome::Shutdown);
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn false_notification_keeps_waiting_but_closed_shutdown_stops() {
        let (sender, mut receiver) = mpsc::channel(1);
        sender.send(1).await.unwrap();
        let (stop, mut shutdown) = watch::channel(false);
        let mut delivery = Box::pin(send_with_shutdown(&sender, 2, &mut shutdown));
        assert!(futures_util::poll!(delivery.as_mut()).is_pending());
        stop.send_replace(false);
        assert!(futures_util::poll!(delivery.as_mut()).is_pending());
        drop(stop);
        assert_eq!(delivery.await, DeliveryOutcome::Shutdown);
        assert_eq!(receiver.recv().await, Some(1));
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn cancelled_capacity_wait_leaves_no_late_delivery() {
        let (sender, mut receiver) = mpsc::channel(1);
        sender.send(1).await.unwrap();
        let mut delivery = Box::pin(send(&sender, 2));
        assert!(futures_util::poll!(delivery.as_mut()).is_pending());
        drop(delivery);
        assert_eq!(receiver.recv().await, Some(1));
        assert_eq!(send(&sender, 3).await, DeliveryOutcome::Sent);
        assert_eq!(receiver.recv().await, Some(3));
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn closed_receiver_and_shutdown_are_distinct() {
        let (sender, receiver) = mpsc::channel(1);
        drop(receiver);
        let (stop, mut shutdown) = watch::channel(false);
        assert_eq!(
            send_with_shutdown(&sender, 1, &mut shutdown).await,
            DeliveryOutcome::Closed
        );
        assert_eq!(send(&sender, 1).await, DeliveryOutcome::Closed);
        assert_eq!(try_send(&sender, 1), DeliveryOutcome::Closed);
        stop.send_replace(true);
        assert_eq!(
            send_with_shutdown(&sender, 1, &mut shutdown).await,
            DeliveryOutcome::Shutdown
        );
    }

    #[tokio::test]
    async fn best_effort_delivery_reports_full_without_waiting() {
        let (sender, mut receiver) = mpsc::channel(1);
        assert_eq!(try_send(&sender, 1), DeliveryOutcome::Sent);
        assert_eq!(try_send(&sender, 2), DeliveryOutcome::Full);
        assert_eq!(receiver.recv().await, Some(1));
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}
