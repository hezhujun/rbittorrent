#![cfg(unix)]

use std::process::Stdio;
use std::time::Duration;

use reqwest::Client;
use serde_json::{Value, json};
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
        let mut command = Command::new(env!("CARGO_BIN_EXE_rbittorrent-service"));
        command
            .arg("--listen")
            .arg(address.to_string())
            .arg("--download-directory")
            .arg(download_directory)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let child = command.spawn().unwrap();
        let service = Self {
            child,
            base_url: format!("http://{address}"),
        };
        let client = http_client();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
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
        .expect("service should become ready");
        service
    }

    async fn stop(self) {
        self.stop_with_signal("-INT").await;
    }

    async fn stop_with_signal(mut self, signal: &str) {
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
    }
}

fn http_client() -> Client {
    Client::builder()
        .timeout(Duration::from_secs(2))
        .no_proxy()
        .build()
        .unwrap()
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
    let source = format!(
        "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213&tr={}",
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
