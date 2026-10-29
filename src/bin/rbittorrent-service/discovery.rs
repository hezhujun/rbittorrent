use crate::{error::ApiError, state::AppState};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
#[cfg(test)]
use rbittorrent::dht::{
    bootstrap::{DhtBootstrapHost, TokioDhtBootstrapResolver, bootstrap_ipv4_diagnosed},
    runtime::spawn_maintained_dht_runtime,
};
use rbittorrent::{
    dht::{
        bootstrap::BootstrapDiagnostics,
        runtime::{DhtRuntimeHandle, DhtRuntimeState},
    },
    discovery::{
        store::{DiscoveryDetail, DiscoveryPage, DiscoveryStore},
        worker::{self, DiscoveryControl},
    },
    network_services::NetworkServices,
    peer::transport::{OutboundPeerConnector, SharedUtpService},
    task_manager::DiscoveryPolicy,
};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use std::net::SocketAddrV4;
use std::{sync::atomic::Ordering, time::Duration};
use tokio::{sync::watch, task::JoinHandle};

pub(crate) mod tracker_stats;

#[cfg(test)]
fn bind_ipv6(loopback: bool, port: u16) -> std::io::Result<tokio::net::UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV6,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    socket.set_only_v6(true)?;
    socket.set_nonblocking(true)?;
    let ip = if loopback {
        std::net::Ipv6Addr::LOCALHOST
    } else {
        std::net::Ipv6Addr::UNSPECIFIED
    };
    socket.bind(&std::net::SocketAddr::from((ip, port)).into())?;
    tokio::net::UdpSocket::from_std(socket.into())
}

#[derive(Clone)]
pub(crate) struct DiscoveryState {
    pub store: DiscoveryStore,
    pub control: DiscoveryControl,
    pub runtime: DhtRuntimeHandle,
    bootstrap: watch::Receiver<BootstrapDiagnostics>,
}
pub(crate) struct RunningDht {
    pub state: DiscoveryState,
    runtime_task: Option<JoinHandle<DhtRuntimeState>>,
    bootstrap_task: Option<JoinHandle<()>>,
    workers: Vec<JoinHandle<()>>,
    shutdown: watch::Sender<bool>,
}
impl RunningDht {
    pub async fn start_shared(
        store: DiscoveryStore,
        pool: &rbittorrent::dht::shared::SharedDhtPool,
    ) -> Result<Self, String> {
        let runtime = pool.acquire().await?;
        let bootstrap = runtime
            .shared_bootstrap()
            .ok_or("shared bootstrap unavailable")?;
        Ok(Self {
            state: DiscoveryState {
                store,
                control: DiscoveryControl::default(),
                runtime,
                bootstrap,
            },
            runtime_task: None,
            bootstrap_task: None,
            workers: vec![],
            shutdown: watch::channel(false).0,
        })
    }
    #[cfg(test)]
    pub async fn start(
        root: &std::path::Path,
        listen: SocketAddrV4,
        hosts: Vec<DhtBootstrapHost>,
    ) -> Result<Self, String> {
        let store = DiscoveryStore::open(root).await?;
        let socket = tokio::net::UdpSocket::bind(listen)
            .await
            .map_err(|e| e.to_string())?;
        let port = socket.local_addr().map_err(|e| e.to_string())?.port();
        let socket6 = bind_ipv6(listen.ip().is_loopback(), port).ok();
        let (runtime, runtime_task) =
            spawn_maintained_dht_runtime(socket, socket6, rand::random(), Duration::from_secs(3));
        let control = DiscoveryControl::default();
        let handle = runtime.clone();
        let (bootstrap_progress, bootstrap) = watch::channel(BootstrapDiagnostics::default());
        let bootstrap_task = tokio::spawn(async move {
            loop {
                if !hosts.is_empty() {
                    bootstrap_ipv4_diagnosed(
                        &handle,
                        &hosts,
                        &TokioDhtBootstrapResolver,
                        Duration::from_secs(20),
                        &bootstrap_progress,
                    )
                    .await;
                }
                let _ = tokio::time::timeout(Duration::from_secs(10), handle.maintain()).await;
                tokio::time::sleep(Duration::from_secs(300)).await;
            }
        });
        let (shutdown, _) = watch::channel(false);
        Ok(Self {
            state: DiscoveryState {
                store,
                control,
                runtime,
                bootstrap,
            },
            runtime_task: Some(runtime_task),
            bootstrap_task: Some(bootstrap_task),
            workers: vec![],
            shutdown,
        })
    }
    pub async fn start_workers(
        &mut self,
        network: NetworkServices,
        policy: DiscoveryPolicy,
    ) -> Result<(), String> {
        self.shutdown.send_replace(false);
        *self.state.control.error.write().await = None;
        self.state.sync_policy(&policy).await;
        let options = self.state.store.options().await?;
        let connector = if options.metadata_fetch {
            let utp = SharedUtpService::bind("0.0.0.0:0")
                .await
                .map_err(|e| e.to_string())?;
            OutboundPeerConnector::utp_then_tcp(utp, 1024 * 1024)
        } else {
            OutboundPeerConnector::tcp_only()
        };
        let lsd = if options.lsd {
            Some(network.acquire_lsd("0.0.0.0:0".parse().unwrap()).await?)
        } else {
            None
        };
        self.workers.push(tokio::spawn(worker::run_with_shared_lsd(
            self.state.store.clone(),
            self.state.runtime.clone(),
            connector,
            self.state.control.clone(),
            self.shutdown.subscribe(),
            options,
            lsd,
        )));
        let state = self.state.clone();
        let mut shutdown = self.shutdown.subscribe();
        self.workers.push(tokio::spawn(async move {
            loop {tokio::select! {biased; _=shutdown.changed()=>break, _=tokio::time::sleep(Duration::from_secs(1))=>state.sync_policy(&policy).await}}
        }));
        Ok(())
    }
    pub async fn stop(&mut self) {
        self.stop_workers().await;
        if let Some(mut task) = self.bootstrap_task.take() {
            task.abort();
            let _ = (&mut task).await;
        }
        if let Some(mut task) = self.runtime_task.take() {
            self.state.runtime.shutdown().await;
            if tokio::time::timeout(Duration::from_secs(5), &mut task)
                .await
                .is_err()
            {
                task.abort();
                let _ = task.await;
            }
        }
    }
    pub async fn stop_workers(&mut self) {
        self.shutdown.send_replace(true);
        stop_worker_tasks(&mut self.workers).await;
    }
}

async fn stop_worker_tasks(workers: &mut Vec<JoinHandle<()>>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    for mut task in workers.drain(..) {
        if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
            task.abort();
            let _ = task.await;
        }
    }
}
impl Drop for RunningDht {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
        if let Some(task) = &self.bootstrap_task {
            task.abort();
        }
        for task in &self.workers {
            task.abort();
        }
        if let Some(task) = &self.runtime_task {
            task.abort();
        }
    }
}
impl DiscoveryState {
    async fn sync_policy(&self, policy: &DiscoveryPolicy) {
        let snapshot = policy.snapshot().await;
        let hashes = snapshot.private_hashes;
        for hash in &hashes {
            if let Err(error) = self.store.exclude(hash.clone()).await {
                *self.control.error.write().await = Some(error);
            }
        }
        *self.control.private_hashes.write().await = hashes;
        *self.control.public_hashes.write().await = snapshot.public_hashes;
        *self.control.public_trackers.write().await = snapshot.public_trackers;
    }
}
async fn discovery(state: &AppState) -> Result<DiscoveryState, ApiError> {
    if let Some(collector) = &state.collector {
        return collector
            .state()
            .await
            .ok_or_else(|| ApiError::discovery_failed("Collector is stopped".into()));
    }
    state
        .discovery
        .as_ref()
        .cloned()
        .ok_or_else(|| ApiError::discovery_failed("DHT discovery is unavailable".into()))
}
async fn catalogue(state: &AppState) -> Result<DiscoveryStore, ApiError> {
    if let Some(collector) = &state.collector {
        return Ok(collector.store.clone());
    }
    Ok(discovery(state).await?.store)
}
fn valid_id(id: &str) -> Result<(), ApiError> {
    if matches!(id.len(), 40 | 64)
        && id
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        Ok(())
    } else {
        Err(ApiError::invalid_source())
    }
}
#[derive(Default, Deserialize)]
pub(crate) struct PageQuery {
    #[serde(default)]
    q: String,
    #[serde(default)]
    offset: u64,
    #[serde(default)]
    file_offset: usize,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Status {
    enabled: bool,
    udp_address: String,
    good_nodes: usize,
    last_routing_response_at: Option<u64>,
    bootstrap: BootstrapDiagnostics,
    active: u64,
    dropped: u64,
    error: Option<String>,
}
#[derive(Deserialize)]
pub(crate) struct Update {
    enabled: bool,
}
pub(crate) async fn status(State(state): State<AppState>) -> Result<Json<Status>, ApiError> {
    if let Some(collector) = &state.collector
        && collector.state().await.is_none()
    {
        return Ok(Json(Status {
            enabled: false,
            udp_address: String::new(),
            good_nodes: 0,
            last_routing_response_at: None,
            bootstrap: BootstrapDiagnostics::default(),
            active: 0,
            dropped: 0,
            error: None,
        }));
    }
    let d = discovery(&state).await?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let health = d
        .runtime
        .routing_health_at(now)
        .await
        .map_err(ApiError::discovery_failed)?;
    let bootstrap = d.bootstrap.borrow().clone();
    Ok(Json(Status {
        good_nodes: health.good_nodes,
        last_routing_response_at: health.last_response_at,
        bootstrap,
        enabled: d
            .store
            .enabled()
            .await
            .map_err(ApiError::discovery_failed)?,
        udp_address: format!(
            "{}{}",
            d.runtime.local_address(),
            d.runtime
                .local_address6()
                .map(|addr| format!(" / {addr}"))
                .unwrap_or_default()
        ),
        active: d.control.active.load(Ordering::Relaxed),
        dropped: d.control.dropped.load(Ordering::Relaxed),
        error: d.control.error.read().await.clone(),
    }))
}
pub(crate) async fn update(
    State(state): State<AppState>,
    Json(update): Json<Update>,
) -> Result<StatusCode, ApiError> {
    if let Some(collector) = &state.collector {
        collector
            .set_running(update.enabled)
            .await
            .map_err(ApiError::discovery_failed)?;
        return Ok(StatusCode::NO_CONTENT);
    }
    catalogue(&state)
        .await?
        .set_enabled(update.enabled)
        .await
        .map_err(ApiError::discovery_failed)?;
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) async fn options(
    State(state): State<AppState>,
) -> Result<Json<rbittorrent::discovery::options::CollectorOptions>, ApiError> {
    catalogue(&state)
        .await?
        .options()
        .await
        .map(Json)
        .map_err(ApiError::discovery_failed)
}
pub(crate) async fn update_options(
    State(state): State<AppState>,
    Json(options): Json<rbittorrent::discovery::options::CollectorOptions>,
) -> Result<StatusCode, ApiError> {
    options.validate().map_err(ApiError::invalid_settings)?;
    state
        .collector
        .as_ref()
        .ok_or_else(|| ApiError::discovery_failed("collector manager unavailable".into()))?
        .set_options(options)
        .await
        .map_err(ApiError::discovery_failed)?;
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) async fn start(
    State(state): State<AppState>,
    _json: Json<serde_json::Value>,
) -> Result<StatusCode, ApiError> {
    update(State(state), Json(Update { enabled: true })).await
}
pub(crate) async fn stop(
    State(state): State<AppState>,
    _json: Json<serde_json::Value>,
) -> Result<StatusCode, ApiError> {
    update(State(state), Json(Update { enabled: false })).await
}
pub(crate) async fn list(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Result<Json<DiscoveryPage>, ApiError> {
    if query.q.len() > 256 || query.offset > 10_000 {
        return Err(ApiError::invalid_source());
    }
    Ok(Json(
        catalogue(&state)
            .await?
            .list(query.q, query.offset, 50)
            .await
            .map_err(ApiError::discovery_failed)?,
    ))
}
pub(crate) async fn detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<PageQuery>,
) -> Result<Json<DiscoveryDetail>, ApiError> {
    valid_id(&id)?;
    Ok(Json(
        catalogue(&state)
            .await?
            .detail(id, query.file_offset)
            .await
            .map_err(ApiError::discovery_failed)?
            .ok_or_else(ApiError::task_not_found)?,
    ))
}
pub(crate) async fn tracker_stats(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<tracker_stats::TrackerStats>, ApiError> {
    valid_id(&id)?;
    let store = catalogue(&state).await?;
    let detail = store
        .detail(id, 0)
        .await
        .map_err(ApiError::discovery_failed)?
        .ok_or_else(ApiError::task_not_found)?;
    let id = detail.torrent.id;
    if !store
        .options()
        .await
        .map_err(ApiError::discovery_failed)?
        .public_tracker
    {
        return Ok(Json(tracker_stats::TrackerStats::unknown("disabled")));
    }
    let raw = store
        .raw_info(id.clone())
        .await
        .map_err(ApiError::discovery_failed)?;
    let Some(raw) = raw else {
        return Ok(Json(tracker_stats::TrackerStats::unknown(
            "metadata_unavailable",
        )));
    };
    let metadata = tokio::task::spawn_blocking(move || {
        rbittorrent::discovery::validate_metadata_with_limit(&id, &raw, raw.len())
    })
    .await
    .map_err(|_| ApiError::discovery_failed("metadata validation failed".into()))?
    .map_err(ApiError::discovery_failed)?;
    let policy = state.torrent_manager.discovery_policy().snapshot().await;
    if metadata.private
        || policy.private_hashes.contains(&metadata.id)
        || metadata
            .v1_hash
            .as_ref()
            .is_some_and(|hash| policy.private_hashes.contains(hash))
        || metadata
            .v2_hash
            .as_ref()
            .is_some_and(|hash| policy.private_hashes.contains(hash))
    {
        return Ok(Json(tracker_stats::TrackerStats::unknown("private")));
    }
    let trackers = policy.public_trackers;
    // BEP 52 uses the first 20 bytes of the v2 hash for Tracker requests.
    let hash = metadata
        .v1_hash
        .as_ref()
        .or(metadata.v2_hash.as_ref())
        .unwrap();
    let bytes = hex::decode(&hash[..40]).map_err(|_| ApiError::invalid_source())?;
    let hash = bytes.try_into().map_err(|_| ApiError::invalid_source())?;
    Ok(Json(
        state
            .discovery_tracker_stats
            .query(metadata.id, hash, trackers)
            .await,
    ))
}
pub(crate) async fn download(
    State(state): State<AppState>,
    Path(id): Path<String>,
    _json: Json<serde_json::Value>,
) -> Result<(StatusCode, Json<crate::torrents::AddTorrentResponse>), ApiError> {
    valid_id(&id)?;
    let store = catalogue(&state).await?;
    let raw = store
        .raw_info(id.clone())
        .await
        .map_err(ApiError::discovery_failed)?
        .ok_or_else(ApiError::task_not_found)?;
    let metadata = rbittorrent::discovery::validate_metadata_with_limit(&id, &raw, raw.len())
        .map_err(ApiError::discovery_failed)?;
    if let Some(v2) = metadata.v2_hash {
        // ut_metadata has no piece layers. The normal magnet lifecycle retrieves and verifies them.
        let mut source = format!("magnet:?xt=urn:btmh:1220{v2}");
        if let Some(v1) = metadata.v1_hash {
            source.push_str(&format!("&xt=urn:btih:{v1}"));
        }
        return crate::torrents::add_torrent(
            State(state),
            Json(crate::torrents::AddTorrentRequest { source }),
        )
        .await;
    }
    let body = rbittorrent::discovery::torrent_bytes(&raw);
    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/x-bittorrent".parse().unwrap());
    crate::torrents::upload_torrent(State(state), headers, body.into()).await
}

#[cfg(test)]
pub(crate) fn contract_fixture_statuses() -> Vec<serde_json::Value> {
    use rbittorrent::dht::bootstrap::{BootstrapOutcome, BootstrapStage, BootstrapStep};
    [
        BootstrapOutcome::NotStarted,
        BootstrapOutcome::Running,
        BootstrapOutcome::Succeeded,
        BootstrapOutcome::Failed,
        BootstrapOutcome::TimedOut,
    ]
    .into_iter()
    .flat_map(|outcome| {
        [false, true].map(move |full| {
            serde_json::to_value(Status {
                enabled: full,
                udp_address: if full {
                    "127.0.0.1:6881".into()
                } else {
                    String::new()
                },
                good_nodes: if full { 3 } else { 0 },
                last_routing_response_at: full.then_some(1700000000),
                bootstrap: BootstrapDiagnostics {
                    outcome,
                    steps: if full {
                        [
                            BootstrapStage::Dns,
                            BootstrapStage::EntryQuery,
                            BootstrapStage::Lookup,
                        ]
                        .into_iter()
                        .map(|stage| BootstrapStep {
                            stage,
                            endpoint: Some("127.0.0.1:6881".into()),
                            outcome,
                            elapsed_ms: 12,
                            error: Some("fixture diagnostic".into()),
                        })
                        .collect()
                    } else {
                        vec![BootstrapStep {
                            stage: BootstrapStage::Dns,
                            endpoint: None,
                            outcome,
                            elapsed_ms: 0,
                            error: None,
                        }]
                    },
                },
                active: if full { 2 } else { 0 },
                dropped: if full { 4 } else { 0 },
                error: full.then(|| "fixture collector error".into()),
            })
            .unwrap()
        })
    })
    .collect()
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn tracker_stats_require_enabled_public_source_and_verified_metadata() {
        let root = tempfile::tempdir().unwrap();
        let tasks = TorrentTaskManager::new();
        let collector = crate::collector::CollectorManager::new(
            root.path().into(),
            "127.0.0.1:0".parse().unwrap(),
            vec![],
            tasks.clone(),
        )
        .await
        .unwrap();
        let store = collector.store.clone();
        let mut state = AppState::new(tasks, root.path().into());
        state.collector = Some(collector);
        store
            .observe(rbittorrent::dht::observation::DhtObservation {
                key: [7; 20],
                peer: None,
                seen_at: worker::now(),
            })
            .await
            .unwrap();
        let router = crate::app::router(state);
        let uri = format!("/api/v1/discovery/{}/tracker-stats", hex::encode([7; 20]));
        for (enabled, expected) in [(false, "disabled"), (true, "metadata_unavailable")] {
            store
                .set_options(rbittorrent::discovery::options::CollectorOptions {
                    public_tracker: enabled,
                    ..Default::default()
                })
                .await
                .unwrap();
            let response = router
                .clone()
                .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body: serde_json::Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap())
                    .unwrap();
            assert_eq!(body["status"], expected);
            assert!(body["seeders"].is_null());
        }
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/api/v1/discovery/invalid/tracker-stats")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn tracker_stats_resolve_v2_alias_use_truncated_hash_and_preserve_detail_contract() {
        use sha2::{Digest as _, Sha256};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let root = tempfile::tempdir().unwrap();
        let tasks = TorrentTaskManager::new();
        let collector = crate::collector::CollectorManager::new(
            root.path().into(),
            "127.0.0.1:0".parse().unwrap(),
            vec![],
            tasks.clone(),
        )
        .await
        .unwrap();
        let raw = b"d9:file treed4:testd0:d6:lengthi0eeee12:meta versioni2e4:name4:demo12:piece lengthi16384ee".to_vec();
        let hash = Sha256::digest(&raw);
        let key: [u8; 20] = hash[..20].try_into().unwrap();
        let alias = hex::encode(key);
        let store = collector.store.clone();
        store
            .observe(rbittorrent::dht::observation::DhtObservation {
                key,
                peer: None,
                seen_at: worker::now(),
            })
            .await
            .unwrap();
        store.save_metadata(alias.clone(), raw).await.unwrap();
        store
            .set_options(rbittorrent::discovery::options::CollectorOptions {
                public_tracker: true,
                ..Default::default()
            })
            .await
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        tasks
            .set_public_trackers(vec![format!(
                "http://{}/announce?secret=hidden",
                listener.local_addr().unwrap()
            )])
            .await;
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let n = socket.read(&mut request).await.unwrap();
            let encoded: String = key.iter().map(|v| format!("%{v:02X}")).collect();
            assert!(
                String::from_utf8_lossy(&request[..n]).contains(&format!("info_hash={encoded}"))
            );
            let mut body = b"d5:filesd20:".to_vec();
            body.extend_from_slice(&key);
            body.extend_from_slice(b"d8:completei12eeee");
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.write_all(&body).await.unwrap();
        });
        let mut state = AppState::new(tasks, root.path().into());
        state.collector = Some(collector);
        let router = crate::app::router(state);
        for id in [&alias, &hex::encode(hash)] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("/api/v1/discovery/{id}/tracker-stats"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body: serde_json::Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap())
                    .unwrap();
            assert_eq!(body["seeders"], 12);
            assert!(!body["source"].as_str().unwrap().contains("hidden"));
        }
        server.await.unwrap();
        let response = router
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/discovery/{alias}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert!(body.get("files").is_some());
        assert_eq!(body["torrent"]["version"], "v2");
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_workers_share_one_shutdown_deadline() {
        let mut workers: Vec<_> = (0..4)
            .map(|_| tokio::spawn(std::future::pending::<()>()))
            .collect();
        let handles: Vec<_> = workers
            .iter()
            .map(tokio::task::JoinHandle::abort_handle)
            .collect();
        let started = tokio::time::Instant::now();
        super::stop_worker_tasks(&mut workers).await;
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(5));
        assert!(workers.is_empty());
        assert!(handles.iter().all(tokio::task::AbortHandle::is_finished));
    }

    #[tokio::test(start_paused = true)]
    async fn cooperative_workers_do_not_wait_for_shutdown_deadline() {
        let mut workers = vec![tokio::spawn(async {})];
        let started = tokio::time::Instant::now();
        super::stop_worker_tasks(&mut workers).await;
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
    }
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use rbittorrent::{
        dht::krpc::KrpcMessage,
        peer::{
            extension::ExtendedHandshake,
            handshake::Handshake,
            message::PeerMessage,
            metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID},
        },
        task_manager::TorrentTaskManager,
    };
    use sha1::{Digest, Sha1};
    use std::collections::BTreeMap;
    use tower::ServiceExt;

    #[tokio::test]
    async fn manual_node_works_without_collector_and_survives_collector_stop() {
        let root = tempfile::tempdir().unwrap();
        let tasks = TorrentTaskManager::new();
        let pool =
            rbittorrent::dht::shared::SharedDhtPool::new("127.0.0.1:0".parse().unwrap(), vec![]);
        tasks.configure_shared_dht(pool.clone()).await;
        let collector = crate::collector::CollectorManager::with_pool(
            root.path().into(),
            pool.clone(),
            tasks.network_services(),
            tasks.discovery_policy(),
        )
        .await
        .unwrap();
        let mut state = AppState::new(tasks, root.path().into());
        state.dht = Some(crate::dht::ServiceDht::new(pool.clone()));
        // No collector installed: DHT must work independently of the catalogue.
        let router = crate::app::router(state.clone());
        let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = peer.local_addr().unwrap();
        let responder = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = peer.recv_from(&mut buffer).await.unwrap();
            let KrpcMessage::FindNodeQuery { transaction_id, .. } =
                KrpcMessage::decode(&buffer[..size]).unwrap()
            else {
                panic!("find_node")
            };
            peer.send_to(
                &KrpcMessage::FindNodeResponse {
                    transaction_id,
                    node_id: [42; 20],
                    families: rbittorrent::dht::krpc::NodeWant::IPV4,
                    nodes: vec![],
                    nodes6: vec![],
                }
                .encode()
                .unwrap(),
                source,
            )
            .await
            .unwrap();
        });
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/dht/nodes")
                    .header("content-type", "application/json")
                    .body(Body::from(format!("{{\"address\":\"{address}\"}}")))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        responder.await.unwrap();
        assert!(collector.state().await.is_none());
        assert!(!collector.store.enabled().await.unwrap());
        let runtime = pool.acquire().await.unwrap();
        assert!(
            runtime
                .routing_seeds(runtime.local_node_id())
                .await
                .unwrap()
                .iter()
                .any(|node| node.id == [42; 20])
        );
        let identity = runtime.local_node_id();
        drop(runtime);
        collector.set_running(true).await.unwrap();
        assert_eq!(
            collector.state().await.unwrap().runtime.local_node_id(),
            identity
        );
        collector.set_running(false).await.unwrap();
        let runtime = pool.acquire().await.unwrap();
        assert_eq!(runtime.local_node_id(), identity);
        assert!(
            runtime
                .routing_seeds(identity)
                .await
                .unwrap()
                .iter()
                .any(|node| node.id == [42; 20])
        );
        drop(runtime);
        state.collector = Some(collector.clone());
        let response = crate::app::router(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/discovery/nodes")
                    .header("content-type", "application/json")
                    .body(Body::from("{\"address\":\"0.0.0.0:0\"}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        // The compatibility endpoint reaches node validation even with a stopped collector.
        assert_eq!(response.status(), 400);
        state.dht.as_ref().unwrap().shutdown().await;
        let response = crate::app::router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/dht/nodes")
                    .header("content-type", "application/json")
                    .body(Body::from("{\"address\":\"127.0.0.1:1\"}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 503);
        collector.shutdown().await;
    }

    #[tokio::test]
    async fn bootstrap_status_does_not_overwrite_worker_errors() {
        let root = tempfile::tempdir().unwrap();
        let mut dht = RunningDht::start(root.path(), "127.0.0.1:0".parse().unwrap(), vec![])
            .await
            .unwrap();
        *dht.state.control.error.write().await = Some("worker failure".into());
        let (progress, receiver) = watch::channel(BootstrapDiagnostics::default());
        dht.state.bootstrap = receiver;
        bootstrap_ipv4_diagnosed(
            &dht.state.runtime,
            &[],
            &TokioDhtBootstrapResolver,
            Duration::from_secs(1),
            &progress,
        )
        .await;
        let mut state = AppState::new(TorrentTaskManager::new(), root.path().into());
        state.discovery = Some(dht.state.clone());
        let response = crate::app::router(state)
            .oneshot(
                Request::builder()
                    .uri("/api/v1/discovery/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(body["error"], "worker failure");
        assert_eq!(body["bootstrap"]["outcome"], "failed");
        assert_eq!(body["goodNodes"], 0);
        assert!(body["lastRoutingResponseAt"].is_null());
        dht.stop().await;
    }

    #[tokio::test]
    async fn manual_node_api_verifies_admission_and_guards_writes() {
        let root = tempfile::tempdir().unwrap();
        let pool =
            rbittorrent::dht::shared::SharedDhtPool::new("127.0.0.1:0".parse().unwrap(), vec![]);
        let dht = crate::dht::ServiceDht::new(pool);
        let mut state = AppState::new(TorrentTaskManager::new(), root.path().into());
        state.dht = Some(dht.clone());
        let router = crate::app::router(state);
        let request = |body: &str, json: bool| {
            let request = Request::builder()
                .method("POST")
                .uri("/api/v1/discovery/nodes");
            let request = if json {
                request.header("content-type", "application/json")
            } else {
                request
            };
            request.body(Body::from(body.to_owned())).unwrap()
        };
        assert_eq!(
            router
                .clone()
                .oneshot(request("{}", false))
                .await
                .unwrap()
                .status(),
            415
        );
        let response = router
            .clone()
            .oneshot(request("{\"address\":\"0.0.0.0:0\"}", true))
            .await
            .unwrap();
        assert_eq!(response.status(), 400);
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(body["error"]["code"], "invalid_dht_node");
        let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = peer.local_addr().unwrap();
        let responder = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = peer.recv_from(&mut buffer).await.unwrap();
            let KrpcMessage::FindNodeQuery { transaction_id, .. } =
                KrpcMessage::decode(&buffer[..size]).unwrap()
            else {
                panic!("expected find_node")
            };
            peer.send_to(
                &KrpcMessage::FindNodeResponse {
                    transaction_id,
                    node_id: [42; 20],
                    families: rbittorrent::dht::krpc::NodeWant::IPV4,
                    nodes: vec![],
                    nodes6: vec![],
                }
                .encode()
                .unwrap(),
                source,
            )
            .await
            .unwrap();
        });
        let response = router
            .clone()
            .oneshot(request(&format!("{{\"address\":\"{address}\"}}"), true))
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(body["nodeId"], hex::encode([42; 20]));
        responder.await.unwrap();
        let permits = dht.additions.acquire_many(4).await.unwrap();
        assert_eq!(
            router
                .oneshot(request("{\"address\":\"127.0.0.1:1\"}", true))
                .await
                .unwrap()
                .status(),
            429
        );
        drop(permits);
        dht.shutdown().await;
    }

    #[tokio::test]
    async fn udp_announce_to_metadata_catalogue_api_and_download_without_payload_side_effects() {
        let root = tempfile::tempdir().unwrap();
        let mut dht = RunningDht::start(root.path(), "127.0.0.1:0".parse().unwrap(), vec![])
            .await
            .unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(root.path())
            .using_dht_runtime(dht.state.runtime.clone());
        dht.state.store.set_enabled(true).await.unwrap();
        dht.state
            .store
            .set_options(rbittorrent::discovery::options::CollectorOptions {
                dht_sniff: true,
                metadata_fetch: true,
                ..Default::default()
            })
            .await
            .unwrap();
        dht.start_workers(manager.network_services(), manager.discovery_policy())
            .await
            .unwrap();
        let mut state = AppState::new(manager.clone(), root.path().into());
        state.discovery = Some(dht.state.clone());
        let router = crate::app::router(state);
        let mut raw = b"d6:lengthi1e4:name4:test12:piece lengthi1e6:pieces20:".to_vec();
        raw.extend_from_slice(&Sha1::digest(b"x"));
        raw.push(b'e');
        let key = Sha1::digest(&raw).into();
        let id = hex::encode(key);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_port = listener.local_addr().unwrap().port();
        let expected = raw.clone();
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let hello = Handshake::read_from(&mut socket).await.unwrap();
            assert_eq!(hello.info_hash, key);
            let mut handshake = Handshake {
                reserved: [0; 8],
                info_hash: key,
                peer_id: [7; 20],
            };
            handshake.enable_extension_protocol();
            handshake.write_to(&mut socket).await.unwrap();
            PeerMessage::read_from(&mut socket, 1024).await.unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 5)]),
                metadata_size: Some(raw.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut socket)
            .await
            .unwrap();
            PeerMessage::read_from(&mut socket, 1024).await.unwrap();
            MetadataMessage::Data {
                piece: 0,
                total_size: raw.len() as u64,
                block: raw,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut socket)
            .await
            .unwrap();
        });
        let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = dht.state.runtime.local_address();
        let mut buffer = [0; 2048];
        let query = KrpcMessage::GetPeersQuery {
            transaction_id: vec![1],
            node_id: [3; 20],
            info_hash: [9; 20],
            want: None,
        };
        udp.send_to(&query.encode().unwrap(), address)
            .await
            .unwrap();
        let (size, _) = udp.recv_from(&mut buffer).await.unwrap();
        let KrpcMessage::GetPeersResponseNodes { token, .. } =
            KrpcMessage::decode(&buffer[..size]).unwrap()
        else {
            panic!("get peers response")
        };
        let mut observed = dht.state.runtime.subscribe_observations();
        let invalid = KrpcMessage::AnnouncePeerQuery {
            transaction_id: vec![3],
            node_id: [3; 20],
            info_hash: [4; 20],
            port: peer_port,
            implied_port: false,
            token: vec![0; 20],
        };
        udp.send_to(&invalid.encode().unwrap(), address)
            .await
            .unwrap();
        udp.recv_from(&mut buffer).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), observed.recv())
                .await
                .is_err()
        );
        if let Some(address6) = dht.state.runtime.local_address6() {
            let udp6 = tokio::net::UdpSocket::bind("[::1]:0").await.unwrap();
            udp6.send_to(&query.encode().unwrap(), address6)
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(1), udp6.recv_from(&mut buffer))
                .await
                .unwrap()
                .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_secs(1), observed.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .peer
                    .is_none()
            );
        }
        let announce = KrpcMessage::AnnouncePeerQuery {
            transaction_id: vec![2],
            node_id: [3; 20],
            info_hash: key,
            port: peer_port,
            implied_port: false,
            token,
        };
        udp.send_to(&announce.encode().unwrap(), address)
            .await
            .unwrap();
        udp.recv_from(&mut buffer).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if dht
                    .state
                    .store
                    .raw_info(id.clone())
                    .await
                    .unwrap()
                    .is_some()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap();
        peer.await.unwrap();
        assert_eq!(
            dht.state.store.raw_info(id.clone()).await.unwrap(),
            Some(expected)
        );
        assert!(manager.list().await.is_empty());
        assert!(!root.path().join("test").exists());
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/discovery/{id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let json: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(json["torrent"]["name"], "test");
        assert_eq!(json["files"][0]["length"], 1);
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/discovery/{id}/download"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 415);
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/discovery/{id}/download"))
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 201);
        let response = router
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/discovery/status")
                    .header("content-type", "application/json")
                    .body(Body::from("{\"enabled\":false}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 204);
        assert!(!dht.state.store.enabled().await.unwrap());
        tokio::time::sleep(Duration::from_millis(1100)).await;
        udp.send_to(
            &KrpcMessage::GetPeersQuery {
                transaction_id: vec![5],
                node_id: [3; 20],
                info_hash: [5; 20],
                want: None,
            }
            .encode()
            .unwrap(),
            address,
        )
        .await
        .unwrap();
        udp.recv_from(&mut buffer).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            dht.state
                .store
                .detail(hex::encode([5; 20]), 0)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(dht.state.control.active.load(Ordering::Relaxed), 0);
        let _ = manager.stop_all_for_service_shutdown().await;
        dht.stop().await;
        assert!(dht.runtime_task.is_none());
        // DHT has stopped, but the manager still owns the shared uTP listener.
        assert!(tokio::net::UdpSocket::bind(address).await.is_err());
        tokio::time::timeout(Duration::from_secs(5), manager.wait_for_all_terminal())
            .await
            .unwrap();
        drop(manager);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match tokio::net::UdpSocket::bind(address).await {
                    Ok(_) => break,
                    Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => panic!("failed to rebind shared UDP port: {error}"),
                }
            }
        })
        .await
        .expect("last UDP consumer did not release its port");
    }
}
