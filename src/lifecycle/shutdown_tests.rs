use super::*;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::{mpsc, oneshot, watch};

// Ready futures may retain captured senders until their owner drops them.
struct HoldsSender<F> {
    inner: F,
    _sender: mpsc::Sender<u8>,
}

impl<F: Future + Unpin> Future for HoldsSender<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().inner).poll(cx)
    }
}

#[tokio::test]
async fn completed_workers_release_candidate_senders_before_connector_drain() {
    for tracker_first in [true, false] {
        let (sender, mut receiver) = mpsc::channel(1);
        sender.send(1_u8).await.unwrap();
        let reserver = sender.clone();
        let mut reservation = Box::pin(reserver.reserve());
        assert!(futures_util::poll!(reservation.as_mut()).is_pending());
        // Capacity has been assigned to the unpolled reserve future, so close
        // cannot yet finish the receiver. Cancelling that acquisition returns
        // capacity without waking this receiver in Tokio 1.52.3.
        assert_eq!(receiver.recv().await, Some(1));
        receiver.close();
        let (entered, waiting) = oneshot::channel();
        let mut connector = tokio::task::JoinSet::new();
        connector.spawn(async move {
            let mut entered = Some(entered);
            std::future::poll_fn(|cx| {
                let result = receiver.poll_recv(cx);
                if result.is_pending()
                    && let Some(entered) = entered.take()
                {
                    entered.send(()).unwrap();
                }
                result
            })
            .await
        });
        waiting.await.unwrap();
        drop(reservation);
        drop(reserver);
        tokio::task::yield_now().await;
        assert!(connector.try_join_next().is_none());

        let (shutdown, mut tracker_stop) = watch::channel(false);
        let mut peer_stop = shutdown.subscribe();
        let tracker = HoldsSender {
            inner: Box::pin(async move {
                if !tracker_first {
                    tracker_stop.wait_for(|stop| *stop).await.unwrap();
                }
                Ok::<_, &str>(1)
            }),
            _sender: sender.clone(),
        };
        let peers = HoldsSender {
            inner: Box::pin(async move {
                if tracker_first {
                    peer_stop.wait_for(|stop| *stop).await.unwrap();
                }
                Err::<u8, _>("peer fixture failed")
            }),
            _sender: sender,
        };
        let finish = finish_lifecycle_workers(
            tracker,
            peers,
            async { connector.join_next().await.unwrap().unwrap() },
            &shutdown,
        );
        let result = tokio::time::timeout(Duration::from_secs(1), finish)
            .await
            .expect("completed producers must be dropped before joining the drain");
        assert_eq!(result, (Ok(1), Err("peer fixture failed"), None));
        assert!(*shutdown.borrow());
    }
}
