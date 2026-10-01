#![cfg(unix)]

use once_cell::sync::OnceCell;
use rbittorrent::{
    bencode::BencodeValue,
    file_manager::{FileDownloadStatus, FileItem, RuntimeDataManager},
    metainfo::MetainfoDocument,
};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use std::{collections::BTreeMap, path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    process::{Child, Command},
    sync::{Semaphore, mpsc},
};

struct Fixture {
    root: tempfile::TempDir,
    entered: mpsc::UnboundedReceiver<String>,
    server: tokio::task::JoinHandle<()>,
    ids: Vec<String>,
    paused: String,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn new() -> Self {
        let root =
            tempfile::tempdir_in(std::fs::canonicalize(std::env::temp_dir()).unwrap()).unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = root.path().join(".rbittorrent");
        tokio::fs::create_dir_all(&state).await.unwrap();
        let manager =
            RuntimeDataManager::new(state.join("files.json").to_string_lossy().into_owned());
        let mut sources = BTreeMap::new();
        let mut ids = Vec::new();
        for name in ["first.bin", "second.bin", "paused.bin"] {
            let payload = vec![0x71_u8; 16384];
            let missing_piece = vec![0x72_u8; 16384];
            let hashes = [
                Sha1::digest(&payload).to_vec(),
                Sha1::digest(&missing_piece).to_vec(),
            ]
            .concat();
            let encoded = BencodeValue::Dict(BTreeMap::from([
                (b"announce".to_vec(), BencodeValue::String(Vec::new())),
                (
                    b"httpseeds".to_vec(),
                    BencodeValue::List(vec![BencodeValue::String(
                        format!("http://{address}/{name}").into_bytes(),
                    )]),
                ),
                (
                    b"info".to_vec(),
                    BencodeValue::Dict(BTreeMap::from([
                        (
                            b"length".to_vec(),
                            BencodeValue::Integer((2 * payload.len()) as i64),
                        ),
                        (
                            b"name".to_vec(),
                            BencodeValue::String(name.as_bytes().to_vec()),
                        ),
                        (b"piece length".to_vec(), BencodeValue::Integer(16384)),
                        (b"pieces".to_vec(), BencodeValue::String(hashes)),
                        (b"private".to_vec(), BencodeValue::Integer(1)),
                    ])),
                ),
            ]))
            .encode();
            let MetainfoDocument::V1 {
                metainfo,
                info_hash,
            } = MetainfoDocument::parse(&encoded).unwrap()
            else {
                unreachable!()
            };
            let id = hex::encode(info_hash);
            let torrent_path = root.path().join(format!("{id}.torrent"));
            tokio::fs::write(&torrent_path, &encoded).await.unwrap();
            let mut file = FileItem {
                id: id.clone(),
                metainfo,
                metainfo_file_path: Some(torrent_path.to_string_lossy().into_owned()),
                dir_path: Some(root.path().to_string_lossy().into_owned()),
                status: FileDownloadStatus::Downloading,
                total_size: (2 * payload.len()) as u64,
                downloaded: 99,
                uploaded: 17,
                left: payload.len() as u64,
                selected_pieces: vec![true; 2],
                finished_pieces: vec![true, false],
                verified_pieces: vec![true, false],
                download_speed: 0,
                upload_speed: 0,
                piece_to_files_map: OnceCell::new(),
            };
            file.refresh_selection_progress();
            tokio::fs::write(root.path().join(name), payload)
                .await
                .unwrap();
            manager.save_file_state(&file).await.unwrap();
            sources.insert(format!("/{name}"), missing_piece);
            ids.push(id);
        }
        let paused = ids.pop().unwrap();
        ids.sort();
        tokio::fs::write(state.join("task-stop-reasons.json"), serde_json::to_vec(&json!({&ids[0]:"service_shutdown",&ids[1]:"service_shutdown",&paused:"user_stopped"})).unwrap()).await.unwrap();
        tokio::fs::write(
            state.join("public-trackers.json"),
            br#"{"trackers":[],"max_working_trackers":20,"auto_resume_interrupted":true}"#,
        )
        .await
        .unwrap();
        let gate = Arc::new(Semaphore::new(0));
        let (entered, received) = mpsc::unbounded_channel();
        let worker_gate = gate.clone();
        let server = tokio::spawn(async move {
            // Each connection is observed independently, including forbidden queued work.
            let sources = Arc::new(sources);
            let mut requests = tokio::task::JoinSet::new();
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let sources = sources.clone();
                let entered = entered.clone();
                let worker_gate = worker_gate.clone();
                requests.spawn(async move {
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        let mut byte = [0];
                        if stream.read_exact(&mut byte).await.is_err() {
                            return;
                        }
                        request.push(byte[0]);
                        assert!(request.len() < 8192);
                    }
                    let path = std::str::from_utf8(&request)
                        .unwrap()
                        .split_whitespace()
                        .nth(1)
                        .unwrap()
                        .to_owned();
                    entered.send(path.clone()).unwrap();
                    let permit = worker_gate.acquire().await.unwrap();
                    permit.forget();
                    let body = &sources[path.split('?').next().unwrap()];
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(body).await;
                });
            }
        });
        Self {
            root,
            entered: received,
            server,
            ids,
            paused,
        }
    }
}

struct Service {
    child: Child,
    base: String,
    token: String,
    log: tempfile::NamedTempFile,
}
impl Service {
    async fn start(root: &Path) -> Self {
        let probe = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = probe.local_addr().unwrap();
        drop(probe);
        let log = tempfile::NamedTempFile::new().unwrap();
        let binary = std::env::var_os("RBITTORRENT_TEST_SERVICE_BINARY")
            .unwrap_or_else(|| env!("CARGO_BIN_EXE_rbittorrent-service").into());
        let child = Command::new(binary)
            .env_clear()
            .env(
                "RBITTORRENT_SERVICE_PASSWORD",
                "isolated-startup-fixture-only",
            )
            .env("RUST_LOG", "rbittorrent=info")
            .args([
                "--listen",
                &address.to_string(),
                "--download-directory",
                root.to_str().unwrap(),
                "--dht-listen",
                "127.0.0.1:0",
                "--dht-bootstrap",
                "127.0.0.1:9",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::from(log.reopen().unwrap()))
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut service = Self {
            child,
            base: format!("http://{address}"),
            token: String::new(),
            log,
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                assert!(
                    service.child.try_wait().unwrap().is_none(),
                    "{}",
                    service.logs()
                );
                if client()
                    .get(format!("{}/api/v1/health", service.base))
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "HTTP must be available while recovery is gated: {}",
                service.logs()
            )
        });
        let response = client()
            .post(format!("{}/api/v1/auth/login", service.base))
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&json!({"password":"isolated-startup-fixture-only"})).unwrap())
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        service.token = body["token"].as_str().unwrap().into();
        service
    }
    fn logs(&self) -> String {
        std::fs::read_to_string(self.log.path()).unwrap()
    }
    async fn get(&self, path: &str) -> Value {
        let response = client()
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await
            .unwrap();
        assert!(
            response.status().is_success(),
            "{path}: {}",
            response.status()
        );
        serde_json::from_slice(&response.bytes().await.unwrap()).unwrap()
    }
    async fn post(&self, path: &str) -> reqwest::StatusCode {
        client()
            .post(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .unwrap()
            .status()
    }
    fn signal(&self) {
        assert!(
            std::process::Command::new("kill")
                .arg("-TERM")
                .arg(self.child.id().unwrap().to_string())
                .status()
                .unwrap()
                .success()
        );
    }
    async fn join(mut self) {
        let status = tokio::time::timeout(Duration::from_secs(12), self.child.wait())
            .await
            .unwrap_or_else(|_| panic!("shutdown must drain: {}", self.logs()))
            .unwrap();
        assert!(status.success(), "{}", self.logs());
    }
}
fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(700))
        .build()
        .unwrap()
}
async fn ready(service: &Service) {
    let mut last = Value::Null;
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            last = service.get("/api/v1/startup").await;
            if last["phase"] == "ready" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("startup did not drain; last={last}; {}", service.logs()));
}

#[tokio::test]
async fn startup_reads_and_auth_work_while_stop_cancels_current_and_queued_recovery() {
    let mut fixture = Fixture::new().await;
    let service = Service::start(fixture.root.path()).await;
    let request = tokio::time::timeout(Duration::from_secs(3), fixture.entered.recv())
        .await
        .unwrap_or_else(|_| panic!("seed request was not observed: {}", service.logs()))
        .unwrap();
    assert!(request.starts_with("/first.bin?") || request.starts_with("/second.bin?"));
    let startup = service.get("/api/v1/startup").await;
    assert_eq!(startup["phase"], "recovering");
    assert_eq!(startup["total"], 2);
    assert_eq!(startup["currentTaskId"], fixture.ids[0]);
    assert_eq!(startup["queuedTaskIds"], json!([fixture.ids[1]]));
    let anonymous = client()
        .get(format!("{}/api/v1/torrents", service.base))
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 401);
    let tasks = service.get("/api/v1/torrents").await;
    assert_eq!(tasks.as_array().unwrap().len(), 3);
    assert_eq!(service.post("/api/v1/torrents/restart").await, 409);
    // Cancel the queued entry first so stopping the current task cannot admit it.
    assert_eq!(
        service
            .post(&format!("/api/v1/torrents/{}/stop", fixture.ids[1]))
            .await,
        204
    );
    assert_eq!(
        service
            .post(&format!("/api/v1/torrents/{}/stop", fixture.ids[0]))
            .await,
        204
    );
    assert_eq!(service.post("/api/v1/torrents/stop").await, 204);
    // Stop must cancel the network read without needing an origin response.
    ready(&service).await;
    let tasks = service.get("/api/v1/torrents").await;
    for task in tasks.as_array().unwrap() {
        assert_eq!(task["status"], "stopped");
        assert_eq!(task["stopReason"], "user_stopped");
        assert_eq!(task["downloadedBytes"], 99);
        assert_eq!(task["verifiedPieces"], 1);
    }
    assert!(
        fixture.entered.try_recv().is_err(),
        "queued or manually paused task must not start"
    );
    let reasons: Value = serde_json::from_slice(
        &tokio::fs::read(
            fixture
                .root
                .path()
                .join(".rbittorrent/task-stop-reasons.json"),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    for id in fixture.ids.iter().chain([&fixture.paused]) {
        assert_eq!(reasons[id], "user_stopped");
    }
    service.signal();
    service.join().await;
}

#[tokio::test]
async fn sigterm_during_recovery_joins_owner_and_preserves_manual_pause_and_progress() {
    let mut fixture = Fixture::new().await;
    let service = Service::start(fixture.root.path()).await;
    tokio::time::timeout(Duration::from_secs(3), fixture.entered.recv())
        .await
        .unwrap()
        .unwrap();
    service.signal();
    // A stalled HTTP source must not retain the preparation owner on shutdown.
    service.join().await;
    let reasons: Value = serde_json::from_slice(
        &tokio::fs::read(
            fixture
                .root
                .path()
                .join(".rbittorrent/task-stop-reasons.json"),
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(reasons[&fixture.paused], "user_stopped");
    for id in &fixture.ids {
        assert_eq!(reasons[id], "service_shutdown");
    }
    let mut state = RuntimeDataManager::new(
        fixture
            .root
            .path()
            .join(".rbittorrent/files.json")
            .to_string_lossy()
            .into_owned(),
    );
    state.load_data().await.unwrap();
    assert_eq!(state.files.len(), 3);
    for file in state.files.values() {
        assert_eq!(file.verified_pieces, vec![true, false]);
        assert_eq!(file.downloaded, 99);
        assert_eq!(file.uploaded, 17);
    }
    assert!(
        fixture.entered.try_recv().is_err(),
        "shutdown must cancel the rest of the queue"
    );
}
