use super::{FairBudget, process, tracker_permit};
use crate::tracker::{
    request_param::{TrackerAnnouncementEvent, TrackerRequestParam},
    response::TrackerResponse,
    tracker_manager::{TrackerHttpClient, TrackerManager},
};
use std::{
    error::Error,
    sync::{Arc, Mutex},
    time::Duration,
};
use url::Url;

#[tokio::test]
async fn http_lifecycle_control_bypasses_saturated_discovery_in_isolated_process() {
    const MARKER: &str = "RBITTORRENT_BUDGET_ROUTING_CHILD";
    let full_name = concat!(
        module_path!(),
        "::http_lifecycle_control_bypasses_saturated_discovery_in_isolated_process"
    );
    let (_, test_name) = full_name.split_once("::").unwrap();
    if std::env::var(MARKER).ok().as_deref() == Some(test_name) {
        tokio::time::timeout(Duration::from_secs(5), exercise_production_routing())
            .await
            .expect(
                "isolated production routing should finish without waiting for ordinary admission",
            );
        return;
    }
    // The parent never acquires a process-wide permit, so this regression remains
    // safe when the surrounding library suite runs tests in parallel.
    use tokio::io::AsyncReadExt;
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
        .env(MARKER, test_name)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let stdout = tokio::spawn(async move {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).await.unwrap();
        bytes
    });
    let stderr = tokio::spawn(async move {
        let mut bytes = Vec::new();
        stderr.read_to_end(&mut bytes).await.unwrap();
        bytes
    });
    let waited = tokio::time::timeout(Duration::from_secs(20), child.wait()).await;
    if waited.is_err() {
        child
            .kill()
            .await
            .expect("kill timed-out isolated regression");
    }
    let stdout = stdout.await.unwrap();
    let stderr = stderr.await.unwrap();
    let stdout = String::from_utf8_lossy(&stdout);
    let stderr = String::from_utf8_lossy(&stderr);
    let status = waited
        .unwrap_or_else(|_| {
            panic!("isolated budget regression exceeded its process deadline: {stdout}\n{stderr}")
        })
        .unwrap();
    assert!(status.success(), "child failed: {stdout}\n{stderr}");
    assert!(
        stdout.contains("1 passed"),
        "exact child filter did not run its regression: {stdout}\n{stderr}"
    );
}

struct RecordingHttp(Arc<Mutex<Vec<String>>>);
impl TrackerHttpClient for RecordingHttp {
    async fn get(&self, url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
        let event = url
            .query_pairs()
            .find(|(key, _)| key == "event")
            .map(|(_, value)| value.into_owned())
            .unwrap_or_default();
        self.0.lock().unwrap().push(event);
        Ok(b"d8:intervali30e5:peers0:e".to_vec())
    }
}

fn request(hash: u8, event: TrackerAnnouncementEvent) -> TrackerRequestParam {
    TrackerRequestParam {
        info_hash: [hash; 20],
        peer_id: [8; 20],
        ip: None,
        port: 6881,
        uploaded: 0,
        downloaded: 0,
        left: 1,
        event: Some(event),
    }
}

fn assert_empty(budget: &FairBudget) {
    let state = budget.0.state.lock().unwrap();
    assert_eq!(state.active, 0);
    assert!(
        state.active_by_key.is_empty()
            && state.requests.is_empty()
            && state.queues.is_empty()
            && state.ready.is_empty()
    );
}

async fn exercise_production_routing() {
    use futures_util::poll;
    let budgets = process();
    assert_eq!(budgets.tracker.0.limit, 64);
    assert_eq!(budgets.tracker.0.per_key, 16);
    let mut held = Vec::new();
    for hash in 1..=4 {
        let request = request(hash, TrackerAnnouncementEvent::Started);
        for _ in 0..16 {
            held.push(tracker_permit(&request).await.unwrap());
        }
    }
    assert_eq!(budgets.tracker.0.state.lock().unwrap().active, 64);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let manager = TrackerManager::with_client(RecordingHttp(calls.clone()));
    for event in [
        TrackerAnnouncementEvent::Stopped,
        TrackerAnnouncementEvent::Completed,
    ] {
        let response = manager
            .request_http("http://routing.example/announce", &request(9, event))
            .await
            .unwrap();
        assert!(matches!(response, TrackerResponse::Success(_)));
        assert_eq!(budgets.tracker.0.state.lock().unwrap().active, 64);
    }
    assert_eq!(*calls.lock().unwrap(), vec!["stopped", "completed"]);
    assert_empty(&budgets.tracker_control);
    let ordinary = request(9, TrackerAnnouncementEvent::Started);
    let mut blocked = Box::pin(manager.request_http("http://routing.example/announce", &ordinary));
    assert!(poll!(blocked.as_mut()).is_pending());
    assert_eq!(
        calls.lock().unwrap().len(),
        2,
        "queued ordinary request must not reach HTTP"
    );
    assert_eq!(budgets.tracker.0.state.lock().unwrap().requests.len(), 65);
    drop(blocked);
    {
        let state = budgets.tracker.0.state.lock().unwrap();
        assert_eq!(state.active, 64);
        assert_eq!(state.requests.len(), 64);
        assert!(state.queues.is_empty() && state.ready.is_empty());
    }
    drop(held);
    assert_empty(&budgets.tracker);
    assert!(matches!(
        manager
            .request_http("http://routing.example/announce", &ordinary)
            .await
            .unwrap(),
        TrackerResponse::Success(_)
    ));
    assert_eq!(
        *calls.lock().unwrap(),
        vec!["stopped", "completed", "started"]
    );
    assert_empty(&budgets.tracker);
    assert_empty(&budgets.tracker_control);
}

#[tokio::test]
async fn admission_timeout_does_not_cool_healthy_trackers_in_isolated_process() {
    const MARKER: &str = "RBITTORRENT_ADMISSION_HEALTH_CHILD";
    let full_name = concat!(
        module_path!(),
        "::admission_timeout_does_not_cool_healthy_trackers_in_isolated_process"
    );
    let (_, test_name) = full_name.split_once("::").unwrap();
    if std::env::var(MARKER).ok().as_deref() == Some(test_name) {
        tokio::time::timeout(
            Duration::from_secs(15),
            Box::pin(exercise_admission_health()),
        )
        .await
        .expect("health regression must complete within its fixture deadline");
        return;
    }
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
        .env(MARKER, test_name)
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(25), command.output())
        .await
        .expect("isolated health regression exceeded process deadline")
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "child failed: {stdout}\n{stderr}");
    assert!(
        stdout.contains("1 passed"),
        "child filter missed test: {stdout}\n{stderr}"
    );
}

async fn health_route(manager: &TrackerManager, url: &str, route: u8) -> Result<(), String> {
    use crate::tracker::request_param::TrackerTransferStats;
    let mut tiers = [vec![url.to_owned()]];
    let mut started = std::collections::HashSet::new();
    let request = request(20 + route, TrackerAnnouncementEvent::Started);
    match route {
        0 => Box::pin(manager.request_public_tiers_for_peers(&mut tiers, &request, &mut started))
            .await
            .map(|_| ())
            .map_err(|e| e.to_string()),
        1 => Box::pin(manager.request_public_tiers_for_peers_from_sources(
            &mut tiers,
            &[std::net::Ipv4Addr::LOCALHOST.into()],
            &request,
            &mut started,
        ))
        .await
        .map(|_| ())
        .map_err(|e| e.to_string()),
        2 => Box::pin(manager.request_tiers(&mut tiers, &request, &mut started))
            .await
            .map(|_| ())
            .map_err(|e| e.to_string()),
        3 => {
            started.insert(url.to_owned());
            Box::pin(manager.request_completed(
                &mut tiers,
                &mut started,
                &request,
                TrackerTransferStats {
                    downloaded: 1,
                    uploaded: 0,
                    left: 0,
                },
            ))
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
        }
        _ => unreachable!(),
    }
}

async fn exercise_admission_health() {
    use crate::tracker::registry::TrackerRegistry;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    struct AbortServer(tokio::task::JoinHandle<()>);
    impl Drop for AbortServer {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let _server = AbortServer(tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut header = Vec::new();
            while !header.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                if stream.read_exact(&mut byte).await.is_err() {
                    break;
                }
                header.push(byte[0]);
                assert!(header.len() < 8192);
            }
            seen.fetch_add(1, Ordering::SeqCst);
            if String::from_utf8_lossy(&header).contains("/network-failure?") {
                // A real admitted request reaches the socket, then loses the response.
                continue;
            }
            let body = b"d8:intervali30e5:peers0:e";
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        }
    }));
    let directory = tempfile::tempdir().unwrap();
    let registry = Arc::new(TrackerRegistry::new(directory.path().join("health.json")));
    let urls = (0..4)
        .map(|route| format!("{base}/route-{route}"))
        .collect::<Vec<_>>();
    for url in &urls {
        registry.record_success(url, 1).await.unwrap();
    }
    let initial_health = registry.load().await.unwrap();
    let manager = TrackerManager::new();
    manager
        .attach_successful_tracker_registry(registry.clone())
        .unwrap();
    let mut held = Vec::new();
    for hash in 1..=4 {
        for _ in 0..16 {
            held.push(
                tracker_permit(&request(hash, TrackerAnnouncementEvent::Started))
                    .await
                    .unwrap(),
            );
        }
    }
    for _ in 0..16 {
        held.push(
            tracker_permit(&request(5, TrackerAnnouncementEvent::Completed))
                .await
                .unwrap(),
        );
    }
    assert_eq!(process().tracker.0.state.lock().unwrap().active, 64);
    assert_eq!(process().tracker_control.0.state.lock().unwrap().active, 16);
    let results = futures_util::future::join_all(
        urls.iter()
            .enumerate()
            .map(|(route, url)| health_route(&manager, url, route as u8)),
    )
    .await;
    for (route, result) in results.into_iter().enumerate() {
        assert!(
            result.is_err(),
            "route {route} must time out on local capacity"
        );
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "no request reached the healthy HTTP listener"
    );
    assert_eq!(
        registry.load().await.unwrap(),
        initial_health,
        "local waits must not mutate persisted endpoint health"
    );
    assert_eq!(process().tracker.0.state.lock().unwrap().requests.len(), 64);
    assert_eq!(
        process()
            .tracker_control
            .0
            .state
            .lock()
            .unwrap()
            .requests
            .len(),
        16
    );
    drop(held);
    assert_empty(&process().tracker);
    assert_empty(&process().tracker_control);
    for (route, url) in urls.iter().enumerate() {
        health_route(&manager, url, route as u8).await.unwrap();
        // Completed itself does not consult cooldown; BEP12 retry proves the
        // lifecycle timeout also left no in-memory health penalty.
        if route == 3 {
            health_route(&manager, url, 2).await.unwrap();
        }
    }
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    let broken = format!("{base}/network-failure");
    registry.record_success(&broken, 1).await.unwrap();
    assert!(health_route(&manager, &broken, 0).await.is_err());
    let after_failure = calls.load(Ordering::SeqCst);
    assert!(
        after_failure > 5,
        "network failure must have reached the listener"
    );
    let saved = registry.load().await.unwrap();
    let failed = saved.iter().find(|entry| entry.url == broken).unwrap();
    assert_eq!(failed.consecutive_failures, 1);
    assert!(failed.retry_after > 0);
    assert!(health_route(&manager, &broken, 2).await.is_err());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        after_failure,
        "admitted failure still cools the endpoint"
    );
    assert_empty(&process().tracker);
    assert_empty(&process().tracker_control);
    Box::pin(exercise_mixed_source_health()).await;
}

// Retain an unpolled-but-granted ticket: this uses the real fair queue and
// deterministically consumes the first source's released slot before source two.
type QueuedHealthTicket =
    std::pin::Pin<Box<dyn std::future::Future<Output = super::Permit> + Send>>;
struct MixedSourceHttp {
    calls: Arc<std::sync::atomic::AtomicUsize>,
    queued: Arc<Mutex<Option<QueuedHealthTicket>>>,
}
impl TrackerHttpClient for MixedSourceHttp {
    async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(b"d8:intervali30e5:peers0:e".to_vec())
    }

    async fn get_from(
        &self,
        _url: Url,
        _source: std::net::IpAddr,
    ) -> Result<Vec<u8>, Box<dyn Error>> {
        let previous = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            previous, 0,
            "second source must never reach HTTP before capacity is released"
        );
        // Separate the outer endpoint deadline from source two's admission
        // deadline: otherwise equal timers may legitimately preserve source one's
        // success when the inner timeout wins during the outer future's poll.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut queued: QueuedHealthTicket = Box::pin(process().tracker.acquire([7; 20]));
        let mut context = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
        assert!(queued.as_mut().poll(&mut context).is_pending());
        *self.queued.lock().unwrap() = Some(queued);
        Ok(b"d8:intervali30e5:peers0:e".to_vec())
    }
}

async fn exercise_mixed_source_health() {
    use crate::tracker::registry::TrackerRegistry;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let directory = tempfile::tempdir().unwrap();
    let registry = Arc::new(TrackerRegistry::new(
        directory.path().join("mixed-health.json"),
    ));
    let url = "http://mixed-source.example/announce".to_owned();
    registry.record_success(&url, 1).await.unwrap();
    let initial = registry.load().await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let queued = Arc::new(Mutex::new(None));
    let manager = TrackerManager::with_client(MixedSourceHttp {
        calls: calls.clone(),
        queued: queued.clone(),
    });
    manager
        .attach_successful_tracker_registry(registry.clone())
        .unwrap();
    let mut held = Vec::new();
    for hash in 1..=4 {
        for _ in 0..if hash == 4 { 15 } else { 16 } {
            held.push(
                tracker_permit(&request(hash, TrackerAnnouncementEvent::Started))
                    .await
                    .unwrap(),
            );
        }
    }
    assert_eq!(process().tracker.0.state.lock().unwrap().active, 63);
    let mut tiers = [vec![url.clone()]];
    let mut started = std::collections::HashSet::new();
    let request = request(25, TrackerAnnouncementEvent::Started);
    let error = Box::pin(manager.request_public_tiers_for_peers_from_sources(
        &mut tiers,
        &[
            std::net::Ipv4Addr::LOCALHOST.into(),
            std::net::Ipv4Addr::new(127, 0, 0, 2).into(),
        ],
        &request,
        &mut started,
    ))
    .await
    .unwrap_err()
    .to_string();
    assert!(error.contains("timed out"), "{error}");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "first source succeeded, second only waited locally"
    );
    assert_eq!(process().tracker.0.state.lock().unwrap().active, 64);
    assert_eq!(process().tracker.0.state.lock().unwrap().requests.len(), 64);
    assert_eq!(
        registry.load().await.unwrap(),
        initial,
        "another admitted source must not hide a cancelled local wait"
    );
    drop(queued.lock().unwrap().take());
    drop(held);
    assert_empty(&process().tracker);
    Box::pin(manager.request_tiers(&mut tiers, &request, &mut started))
        .await
        .unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "endpoint remains immediately retryable"
    );
    assert_empty(&process().tracker);
}
