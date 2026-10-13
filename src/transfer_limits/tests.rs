use super::*;
use futures_util::FutureExt;

#[tokio::test(start_paused = true)]
async fn aggregate_fifo_budget_is_shared_across_clones() {
    let limits = TransferLimiter::default();
    limits.set_limits(0, 16_384).unwrap();
    let rate = limits.download();
    rate.acquire(MAX_BURST_BYTES).await.unwrap().commit();
    let mut first = Box::pin(rate.acquire(8192));
    let clone = rate.clone();
    let mut second = Box::pin(clone.acquire(8192));
    assert!(first.as_mut().now_or_never().is_none());
    assert!(second.as_mut().now_or_never().is_none());
    tokio::time::advance(Duration::from_millis(500)).await;
    assert!(
        second.as_mut().now_or_never().is_none(),
        "FIFO cannot bypass the oldest waiter"
    );
    first.await.unwrap().commit();
    assert!(second.as_mut().now_or_never().is_none());
    tokio::time::advance(Duration::from_millis(500)).await;
    second.await.unwrap().commit();
    assert!(rate.try_acquire(1).unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn cancelling_waiter_and_uncommitted_grant_returns_only_its_credit() {
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    let rate = limits.download();
    let grant = rate.acquire(MAX_BURST_BYTES).await.unwrap();
    let mut cancelled = Box::pin(rate.acquire(MAX_BURST_BYTES));
    let mut next = Box::pin(rate.acquire(1));
    assert!(cancelled.as_mut().now_or_never().is_none());
    assert!(next.as_mut().now_or_never().is_none());
    drop(cancelled);
    tokio::time::advance(Duration::from_secs(1)).await;
    next.await.unwrap().commit();
    drop(grant);
    rate.acquire(MAX_BURST_BYTES).await.unwrap().commit();
    assert!(
        rate.try_acquire(1).unwrap().is_none(),
        "refund must not grow burst capacity"
    );
}

#[tokio::test(start_paused = true)]
async fn dynamic_limits_wake_existing_waiters_without_resetting_low_rate_debt() {
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    let rate = limits.download();
    rate.acquire(MAX_BURST_BYTES).await.unwrap().commit();
    let mut pending = Box::pin(rate.acquire(16));
    assert!(pending.as_mut().now_or_never().is_none());
    limits.set_limits(0, 8).unwrap();
    assert!(pending.as_mut().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(2)).await;
    pending.await.unwrap().commit();
    let mut blocked = Box::pin(rate.acquire(MAX_BURST_BYTES));
    assert!(blocked.as_mut().now_or_never().is_none());
    limits.set_limits(0, 0).unwrap();
    blocked.await.unwrap().commit();
    limits.set_limits(0, 1).unwrap();
    rate.acquire(MAX_BURST_BYTES).await.unwrap().commit();
    assert!(rate.try_acquire(1).unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn bounds_and_directions_do_not_partially_update_or_share_credit() {
    let limits = TransferLimiter::default();
    limits.set_limits(10, 20).unwrap();
    assert!(
        limits
            .set_limits(30, MAX_RATE_BYTES_PER_SECOND + 1)
            .is_err()
    );
    assert_eq!(limits.limits(), (10, 20));
    assert!(limits.download().reserve(MAX_BURST_BYTES + 1).is_err());
    limits
        .download()
        .acquire(MAX_BURST_BYTES)
        .await
        .unwrap()
        .commit();
    limits
        .upload()
        .acquire(MAX_BURST_BYTES)
        .await
        .unwrap()
        .commit();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(limits.upload().try_acquire(11).unwrap().is_none());
    limits.download().try_acquire(20).unwrap().unwrap().commit();
}

#[tokio::test(start_paused = true)]
async fn an_already_elapsed_deadline_schedules_a_new_poll() {
    struct Counter(std::sync::atomic::AtomicUsize);
    impl std::task::Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let count = Arc::new(Counter(std::sync::atomic::AtomicUsize::new(0)));
    let waker = std::task::Waker::from(Arc::clone(&count));
    let mut context = Context::from_waker(&waker);
    let mut sleep = Box::pin(tokio::time::sleep_until(Instant::now()));
    // Let Tokio's timer driver expire the entry before exercising this branch.
    let _ = sleep.as_mut().now_or_never();
    tokio::time::advance(Duration::from_millis(1)).await;
    poll_deadline(sleep.as_mut(), &mut context);
    assert!(
        count.0.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "Ready timer must not return Pending without scheduling another poll"
    );
}
