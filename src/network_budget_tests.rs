use super::FairBudget;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
};

#[tokio::test]
async fn loopback_hot_and_cold_tasks_share_admission_without_head_of_line_blocking() {
    let budget = FairBudget::new(8, 4);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (accepted, mut observations) = mpsc::channel(40);
    let (release, shutdown) = watch::channel(false);
    let server = tokio::spawn(async move {
        let mut sessions = tokio::task::JoinSet::new();
        for _ in 0..40 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let accepted = accepted.clone();
            let mut shutdown = shutdown.clone();
            sessions.spawn(async move {
                let key = stream.read_u8().await.unwrap();
                accepted.send(key).await.unwrap();
                while !*shutdown.borrow_and_update() {
                    shutdown.changed().await.unwrap();
                }
                stream.write_u8(key).await.unwrap();
            });
        }
        while let Some(result) = sessions.join_next().await {
            result.unwrap();
        }
    });
    let active = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let peak = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let mut clients = Vec::new();
    let start = |key: u8| {
        let budget = budget.clone();
        let active = active.clone();
        let peak = peak.clone();
        tokio::spawn(async move {
            let permit = budget.acquire([key; 20]).await;
            let index = usize::from(key - 1);
            let count = active[index].fetch_add(1, Ordering::SeqCst) + 1;
            peak[index].fetch_max(count, Ordering::SeqCst);
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream.write_u8(key).await.unwrap();
            assert_eq!(stream.read_u8().await.unwrap(), key);
            active[index].fetch_sub(1, Ordering::SeqCst);
            drop(permit);
        })
    };
    for _ in 0..32 {
        clients.push(start(1));
    }
    for _ in 0..4 {
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(3), observations.recv())
                .await
                .unwrap(),
            Some(1)
        );
    }
    for _ in 0..8 {
        clients.push(start(2));
    }
    // All four hot slots are still held. Cold tasks must use the spare global
    // capacity even though many hot requests arrived before them.
    for _ in 0..4 {
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(3), observations.recv())
                .await
                .unwrap(),
            Some(2)
        );
    }
    assert_eq!(active[0].load(Ordering::SeqCst), 4);
    assert_eq!(active[1].load(Ordering::SeqCst), 4);
    release.send_replace(true);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for client in clients {
            client.await.unwrap();
        }
        server.await.unwrap();
    })
    .await
    .expect("all queued clients should drain after releasing the first group");
    assert_eq!(peak[0].load(Ordering::SeqCst), 4);
    assert_eq!(peak[1].load(Ordering::SeqCst), 4);
    assert_eq!(active[0].load(Ordering::SeqCst), 0);
    assert_eq!(active[1].load(Ordering::SeqCst), 0);
    let state = budget.0.state.lock().unwrap();
    assert_eq!(state.active, 0);
    assert!(state.requests.is_empty() && state.queues.is_empty() && state.ready.is_empty());
}

#[tokio::test]
async fn default_control_budget_sends_loopback_stopped_while_discovery_is_saturated() {
    use futures_util::poll;
    // Copy only the configured limits into independent instances: filling the
    // process singleton would interfere with unrelated parallel network tests.
    let configured = super::process();
    let regular = FairBudget::new(configured.tracker.0.limit, configured.tracker.0.per_key);
    let control = FairBudget::new(
        configured.tracker_control.0.limit,
        configured.tracker_control.0.per_key,
    );
    assert!(
        control.0.per_key >= 16,
        "ordinary 16-endpoint control rounds retain capacity"
    );
    let mut occupied = Vec::new();
    for index in 0..regular.0.limit {
        occupied.push(
            regular
                .acquire([(index / regular.0.per_key) as u8; 20])
                .await,
        );
    }
    let mut waiting = Box::pin(regular.acquire([255; 20]));
    assert!(poll!(waiting.as_mut()).is_pending());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut event = [0; 7];
        stream.read_exact(&mut event).await.unwrap();
        assert_eq!(&event, b"stopped");
        stream.write_all(b"ok").await.unwrap();
    });
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let _permit = control.acquire([255; 20]).await;
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(b"stopped").await.unwrap();
        let mut reply = [0; 2];
        stream.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"ok");
        server.await.unwrap();
    })
    .await
    .expect("Stopped must not wait for discovery's independent budget");
    assert!(poll!(waiting.as_mut()).is_pending());
    drop(waiting);
    drop(occupied);
    for budget in [&regular, &control] {
        let state = budget.0.state.lock().unwrap();
        assert_eq!(state.active, 0);
        assert!(state.requests.is_empty() && state.queues.is_empty() && state.ready.is_empty());
    }
}

#[test]
fn low_memory_network_limits_keep_stopped_control_independent() {
    for (low, connect, tracker) in [(true, 32, 16), (false, 128, 64)] {
        let b = super::network_limits(low);
        assert_eq!(
            (
                b.connect.0.limit,
                b.handshake.0.limit,
                b.tracker.0.limit,
                b.tracker_control.0.limit
            ),
            (connect, connect, tracker, 16)
        );
    }
}
