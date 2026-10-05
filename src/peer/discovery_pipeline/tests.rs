use super::*;
use crate::peer::discovery_ingress::{
    forward_peer_batches, merge_discovered_peer_receivers_owned, merge_peer_batch_receivers_owned,
};
use crate::tracker::response::PeerInfo;
use tokio::sync::{mpsc, oneshot, watch};

fn peer(port: u16) -> PeerInfo {
    PeerInfo {
        peer_id: None,
        ip: "127.0.0.2".into(),
        port,
    }
}

#[tokio::test]
async fn producer_completion_closes_merged_output_and_reaps_workers() {
    let mut owner = DiscoveryPipeline::default();
    let (a, ar) = mpsc::channel(1);
    let (b, br) = mpsc::channel(1);
    let mut output =
        merge_discovered_peer_receivers_owned([Some(ar), Some(br)], &mut owner).unwrap();
    a.send(peer(1)).await.unwrap();
    b.send(peer(2)).await.unwrap();
    drop((a, b));
    let mut ports = Vec::new();
    while let Some(peer) = output.recv().await {
        ports.push(peer.port);
    }
    ports.sort();
    assert_eq!(ports, [1, 2]);
    let report = owner.shutdown().await;
    assert_eq!(report.workers.len(), 2);
    assert!(
        report
            .workers
            .iter()
            .all(|(_, _, exit)| *exit == WorkerExit::Completed)
    );
    assert!(owner.workers.is_empty());
}

#[tokio::test]
async fn cancellation_reaps_full_batch_merge_without_delivering_pending_batch() {
    let mut owner = DiscoveryPipeline::default();
    let (a, ar) = mpsc::channel(1);
    let (b, br) = mpsc::channel(1);
    let mut output = merge_peer_batch_receivers_owned(ar, Some(br), &mut owner);
    a.send(vec![peer(1)]).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while output.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    b.send(vec![peer(2)]).await.unwrap();
    let report = owner.shutdown().await;
    assert_eq!(report.workers.len(), 2);
    assert!(
        report
            .workers
            .iter()
            .all(|(_, _, exit)| *exit == WorkerExit::Cancelled)
    );
    assert!(a.is_closed() && b.is_closed());
    assert_eq!(output.recv().await.unwrap()[0].port, 1);
    assert!(output.recv().await.is_none());
}

#[tokio::test]
async fn forwarder_shutdown_preserves_queued_batch_and_stops_blocked_send() {
    let mut owner = DiscoveryPipeline::default();
    let (input, receiver) = mpsc::channel(1);
    let (sender, mut output) = mpsc::channel(1);
    sender.send(vec![peer(1)]).await.unwrap();
    input.send(vec![peer(2)]).await.unwrap();
    let (stop, shutdown) = watch::channel(false);
    owner.spawn(
        "forward",
        FinishPolicy::Cooperative,
        forward_peer_batches(receiver, sender, shutdown),
    );
    stop.send_replace(true);
    owner.shutdown().await.into_result().unwrap();
    assert!(input.is_closed());
    assert_eq!(output.recv().await.unwrap()[0].port, 1);
    assert!(output.recv().await.is_none());
}

#[tokio::test]
async fn closed_consumer_remains_an_error_without_shutdown() {
    let mut owner = DiscoveryPipeline::default();
    let (input, receiver) = mpsc::channel(1);
    let (sender, output) = mpsc::channel(1);
    drop(output);
    input.send(vec![peer(1)]).await.unwrap();
    let (_stop, shutdown) = watch::channel(false);
    owner.spawn(
        "forward",
        FinishPolicy::Cooperative,
        forward_peer_batches(receiver, sender, shutdown),
    );
    assert_eq!(
        owner.shutdown().await.into_result(),
        Err("peer batch receiver was dropped".into())
    );
}

#[tokio::test]
async fn cancelled_waiter_retains_prior_error_and_remaining_handle() {
    let mut owner = DiscoveryPipeline::default();
    let (failed, failure_ready) = oneshot::channel();
    owner.spawn("first", FinishPolicy::Cooperative, async move {
        failed.send(()).unwrap();
        Err("first failure".into())
    });
    let (release, wait) = oneshot::channel();
    owner.spawn("second", FinishPolicy::Cooperative, async move {
        wait.await.unwrap();
        Ok(())
    });
    // The first handle is ready before polling shutdown. That waiter observes
    // its failure, then suspends on the second worker before being cancelled.
    failure_ready.await.unwrap();
    let mut finishing = Box::pin(owner.shutdown());
    assert!(futures_util::poll!(finishing.as_mut()).is_pending());
    drop(finishing);
    assert_eq!(owner.workers.len(), 1);
    assert_eq!(owner.completed.len(), 1);
    release.send(()).unwrap();
    let report = owner.shutdown().await;
    assert_eq!(report.workers.len(), 2);
    assert_eq!(report.into_result(), Err("first failure".into()));
    assert!(owner.workers.is_empty() && owner.completed.is_empty());
}

#[tokio::test]
async fn later_failure_is_reaped_while_earlier_source_is_still_live() {
    let mut owner = DiscoveryPipeline::default();
    let (release, wait) = oneshot::channel();
    owner.spawn("first", FinishPolicy::Cooperative, async move {
        wait.await.unwrap();
        Ok(())
    });
    owner.spawn("second", FinishPolicy::Cooperative, async {
        Err("second failure".into())
    });
    owner.reap_next().await;
    assert_eq!(owner.completed[0].1, "second");
    release.send(()).unwrap();
    let report = owner.shutdown().await;
    assert_eq!(report.workers[0].0, "first");
    assert_eq!(report.into_result(), Err("second failure".into()));
}

#[tokio::test(start_paused = true)]
async fn stalled_cooperative_worker_is_timed_out_and_reaped() {
    let mut owner = DiscoveryPipeline::default();
    let (_release, wait) = oneshot::channel::<()>();
    owner.spawn("stalled", FinishPolicy::Cooperative, async move {
        let _ = wait.await;
        Ok(())
    });
    let started = tokio::time::Instant::now();
    let report = owner.shutdown().await;
    assert_eq!(report.workers[0].2, WorkerExit::TimedOut);
    assert!(started.elapsed() <= FORWARDER_JOIN_GRACE * 2);
    assert!(report.into_result().is_err());
    assert!(owner.workers.is_empty());
}

#[tokio::test]
async fn panic_is_reported_and_owner_drop_aborts_live_workers() {
    let mut owner = DiscoveryPipeline::default();
    owner.spawn("panic", FinishPolicy::Cooperative, async {
        panic!("worker panic");
    });
    let report = owner.shutdown().await;
    assert!(
        matches!(&report.workers[0].2, WorkerExit::Failed(error) if error.contains("worker panic"))
    );
    let (sender, mut receiver) = mpsc::channel::<()>(1);
    owner.spawn("idle", FinishPolicy::Cooperative, async move {
        let _ = receiver.recv().await;
        Ok(())
    });
    drop(owner);
    tokio::time::timeout(Duration::from_secs(1), sender.closed())
        .await
        .unwrap();
}
