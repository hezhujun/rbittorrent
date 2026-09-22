#![cfg(unix)]

use std::process::Stdio;
use std::time::Duration;

use reqwest::Client;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::{Child, Command};

struct ServiceProcess {
    child: Child,
    base_url: String,
}

impl ServiceProcess {
    async fn start(download_directory: &std::path::Path) -> Self {
        let port_probe = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = port_probe.local_addr().unwrap();
        drop(port_probe);
        let startup_log = tempfile::NamedTempFile::new().unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_rbittorrent-service"));
        command
            .arg("--listen")
            .arg(address.to_string())
            .arg("--download-directory")
            .arg(download_directory)
            .stdout(Stdio::null())
            .stderr(Stdio::from(startup_log.reopen().unwrap()))
            .kill_on_drop(true);
        let child = command.spawn().unwrap();
        let mut service = Self {
            child,
            base_url: format!("http://{address}"),
        };
        let client = http_client();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(status) = service.child.try_wait().unwrap() {
                    panic!(
                        "service exited during startup: {status}; {}",
                        std::fs::read_to_string(startup_log.path()).unwrap()
                    );
                }
                if client
                    .get(format!("{}/api/v1/health", service.base_url))
                    .send()
                    .await
                    .is_ok_and(|response| response.status().is_success())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|error| {
            panic!(
                "service should become ready: {error}; {}",
                std::fs::read_to_string(startup_log.path()).unwrap()
            )
        });
        service
    }

    async fn stop(self) {
        self.stop_with_signal("-INT").await;
    }

    async fn stop_with_signal(mut self, signal: &str) {
        let started = std::time::Instant::now();
        let status = std::process::Command::new("kill")
            .arg(signal)
            .arg(self.child.id().unwrap().to_string())
            .status()
            .unwrap();
        assert!(status.success());
        let status = tokio::time::timeout(Duration::from_secs(20), self.child.wait())
            .await
            .expect("service should stop within its graceful shutdown budget")
            .unwrap();
        assert!(status.success());
        eprintln!("service {signal} shutdown elapsed: {:?}", started.elapsed());
    }
}

fn http_client() -> Client {
    Client::builder()
        .timeout(Duration::from_secs(2))
        .no_proxy()
        .build()
        .unwrap()
}

#[tokio::test]
async fn incomplete_http_body_cannot_hold_service_shutdown_open() {
    let directory = tempfile::tempdir().unwrap();
    let service = ServiceProcess::start(directory.path()).await;
    let mut socket =
        tokio::net::TcpStream::connect(service.base_url.strip_prefix("http://").unwrap())
            .await
            .unwrap();
    socket.write_all(b"POST /api/v1/torrents HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 1024\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    // Wait for proof that the server accepted the request and is waiting for its body.
    let mut interim = [0; 25];
    tokio::time::timeout(Duration::from_secs(2), socket.read_exact(&mut interim))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    socket.write_all(b"{").await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), service.stop_with_signal("-TERM"))
        .await
        .expect("HTTP drain must finish despite the open body");
    // Keep the offending connection alive until after process exit.
    drop(socket);
}

#[tokio::test]
async fn accepted_upload_pending_source_survives_startup_cleanup() {
    // State left by an upload accepted durably just as shutdown seals registration.
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join(".rbittorrent");
    tokio::fs::create_dir_all(root.join("uploads"))
        .await
        .unwrap();
    let metainfo = b"d8:announce27:http://127.0.0.1:1/announce4:infod6:lengthi0e4:name9:empty.bin12:piece lengthi16384e6:pieces0:ee";
    let document = rbittorrent::metainfo::MetainfoDocument::parse(metainfo).unwrap();
    let id = document.identity().persistent_id();
    let relative = format!("uploads/{}.torrent", hex::encode(Sha256::digest(metainfo)));
    let source = root.join(&relative);
    tokio::fs::write(&source, metainfo).await.unwrap();
    tokio::fs::write(
        root.join("managed-sources.json"),
        serde_json::to_vec(&json!({&id: relative})).unwrap(),
    )
    .await
    .unwrap();
    tokio::fs::write(
        root.join("public-trackers.json"),
        serde_json::to_vec(&json!({
            "trackers": [], "max_working_trackers": 10, "auto_resume_interrupted": false
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    let pending = rbittorrent::pending_task_store::PendingTaskStore::new(directory.path());
    pending
        .upsert(rbittorrent::pending_task_store::SavedPendingTask {
            id: id.clone(),
            name: "empty.bin".into(),
            source: source.to_string_lossy().into_owned(),
            source_type: rbittorrent::task_manager::TorrentTaskSourceType::TorrentFile,
            is_v2: Some(false),
            created_at: 1,
            state: rbittorrent::pending_task_store::SavedPendingTaskStatus::ResolvingMetadata,
        })
        .await
        .unwrap();
    let service = ServiceProcess::start(directory.path()).await;
    wait_for_task(&service, &id, "stopped").await;
    assert!(
        source.is_file(),
        "accepted upload must retain its managed source"
    );
    let response = http_client()
        .post(format!("{}/api/v1/torrents/{id}/restart", service.base_url))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let body = http_client()
                .get(format!("{}/api/v1/torrents/{id}", service.base_url))
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let task: Value = serde_json::from_slice(&body).unwrap();
            assert_ne!(task["status"], "failed", "{task}");
            if task["status"] == "running" || task["status"] == "completed" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("retained source should be restartable");
    service.stop().await;
}

#[tokio::test]
async fn failed_upload_running_intent_does_not_leave_a_recoverable_task() {
    let directory = tempfile::tempdir().unwrap();
    let service = ServiceProcess::start(directory.path()).await;
    let root = directory.path().join(".rbittorrent");
    tokio::fs::create_dir_all(&root).await.unwrap();
    tokio::fs::write(root.join("task-stop-reasons.json"), b"invalid json")
        .await
        .unwrap();
    let metainfo = b"d8:announce27:http://127.0.0.1:1/announce4:infod6:lengthi0e4:name9:empty.bin12:piece lengthi16384e6:pieces0:ee";
    let id = rbittorrent::metainfo::MetainfoDocument::parse(metainfo)
        .unwrap()
        .identity()
        .persistent_id();
    let response = http_client()
        .post(format!("{}/api/v1/torrents/upload", service.base_url))
        .header(reqwest::header::CONTENT_TYPE, "application/x-bittorrent")
        .body(metainfo.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);
    let error: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("failed to persist task running intent")
    );
    let pending = rbittorrent::pending_task_store::PendingTaskStore::new(directory.path());
    assert!(!pending.load().await.unwrap().contains_key(&id));
    let sources: Value = serde_json::from_slice(
        &tokio::fs::read(root.join("managed-sources.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(sources.get(&id).is_none());
    tokio::fs::write(root.join("task-stop-reasons.json"), b"{}")
        .await
        .unwrap();
    service.stop().await;
    let restarted = ServiceProcess::start(directory.path()).await;
    let response = http_client()
        .get(format!("{}/api/v1/torrents", restarted.base_url))
        .send()
        .await
        .unwrap();
    let tasks: Vec<Value> = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert!(
        tasks.is_empty(),
        "rejected upload must not reappear on restart"
    );
    restarted.stop().await;
}

async fn start_silent_tracker() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let _stream = stream;
                std::future::pending::<()>().await;
            });
        }
    });
    (format!("http://{address}/announce"), task)
}

async fn add_resolving_magnet(service: &ServiceProcess, tracker: &str) -> String {
    add_resolving_magnet_with_hash(service, tracker, "000102030405060708090a0b0c0d0e0f10111213")
        .await
}

async fn add_resolving_magnet_with_hash(
    service: &ServiceProcess,
    tracker: &str,
    hash: &str,
) -> String {
    let source = format!(
        "magnet:?xt=urn:btih:{hash}&tr={}",
        urlencoding::encode(tracker)
    );
    let response = http_client()
        .post(format!("{}/api/v1/torrents", service.base_url))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(serde_json::to_vec(&json!({ "source": source })).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::CREATED);
    serde_json::from_slice::<Value>(&response.bytes().await.unwrap()).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn wait_for_task(service: &ServiceProcess, id: &str, status: &str) -> Value {
    let client = http_client();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let response = client
                .get(format!("{}/api/v1/torrents", service.base_url))
                .send()
                .await
                .unwrap();
            let tasks =
                serde_json::from_slice::<Vec<Value>>(&response.bytes().await.unwrap()).unwrap();
            if let Some(task) = tasks
                .into_iter()
                .find(|task| task["id"] == id && task["status"] == status)
            {
                return task;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("task should reach the expected state")
}

#[tokio::test]
async fn service_restart_resumes_a_shutdown_interrupted_task() {
    let directory = tempfile::tempdir().unwrap();
    let (tracker, tracker_task) = start_silent_tracker().await;
    let first = ServiceProcess::start(directory.path()).await;
    let id = add_resolving_magnet(&first, &tracker).await;
    wait_for_task(&first, &id, "resolving_metadata").await;
    first.stop_with_signal("-TERM").await;

    let second = ServiceProcess::start(directory.path()).await;
    let task = wait_for_task(&second, &id, "resolving_metadata").await;
    assert!(task.get("stopReason").is_none());
    let reasons: Value = serde_json::from_slice(
        &tokio::fs::read(directory.path().join(".rbittorrent/task-stop-reasons.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reasons, json!({}));

    second.stop().await;
    tracker_task.abort();
}

#[tokio::test]
async fn disabled_auto_resume_keeps_an_interrupted_task_stopped() {
    let directory = tempfile::tempdir().unwrap();
    let (tracker, tracker_task) = start_silent_tracker().await;
    let first = ServiceProcess::start(directory.path()).await;
    let response = http_client()
        .put(format!("{}/api/v1/settings", first.base_url))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(
            serde_json::to_vec(&json!({ "publicTrackers": [], "autoResumeInterrupted": false }))
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let id = add_resolving_magnet(&first, &tracker).await;
    wait_for_task(&first, &id, "resolving_metadata").await;
    first.stop().await;

    let second = ServiceProcess::start(directory.path()).await;
    let task = wait_for_task(&second, &id, "stopped").await;
    assert_eq!(task["stopReason"], "service_shutdown");

    second.stop().await;
    tracker_task.abort();
}

#[tokio::test]
async fn sigkill_restart_resumes_unmarked_task_and_preserves_manual_pause() {
    let directory = tempfile::tempdir().unwrap();
    let (tracker, tracker_task) = start_silent_tracker().await;
    let mut first = ServiceProcess::start(directory.path()).await;
    let running = add_resolving_magnet(&first, &tracker).await;
    let paused = add_resolving_magnet_with_hash(
        &first,
        &tracker,
        "101102030405060708090a0b0c0d0e0f10111213",
    )
    .await;
    let response = http_client()
        .post(format!("{}/api/v1/torrents/{paused}/stop", first.base_url))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    wait_for_task(&first, &running, "resolving_metadata").await;
    assert_eq!(
        wait_for_task(&first, &paused, "stopped").await["stopReason"],
        "user_stopped"
    );
    first.child.kill().await.unwrap();
    first.child.wait().await.unwrap();
    let reasons: Value = serde_json::from_slice(
        &tokio::fs::read(directory.path().join(".rbittorrent/task-stop-reasons.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(
        reasons.get(&running).is_none(),
        "SIGKILL cannot write a service shutdown marker"
    );
    assert_eq!(reasons[&paused], "user_stopped");

    let second = ServiceProcess::start(directory.path()).await;
    wait_for_task(&second, &running, "resolving_metadata").await;
    assert_eq!(
        wait_for_task(&second, &paused, "stopped").await["stopReason"],
        "user_stopped"
    );
    // Explicitly resuming the paused task must clear its pause before another crash.
    let response = http_client()
        .post(format!(
            "{}/api/v1/torrents/{paused}/restart",
            second.base_url
        ))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    wait_for_task(&second, &paused, "resolving_metadata").await;
    let mut second = second;
    second.child.kill().await.unwrap();
    second.child.wait().await.unwrap();
    let third = ServiceProcess::start(directory.path()).await;
    wait_for_task(&third, &running, "resolving_metadata").await;
    wait_for_task(&third, &paused, "resolving_metadata").await;
    third.stop().await;
    tracker_task.abort();
}
