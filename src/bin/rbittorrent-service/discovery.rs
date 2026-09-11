use crate::{error::ApiError, state::AppState};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use rbittorrent::{
    dht::{
        bootstrap::{
            BootstrapDiagnostics, DhtBootstrapHost, TokioDhtBootstrapResolver,
            bootstrap_ipv4_diagnosed,
        },
        runtime::{DhtRuntimeHandle, DhtRuntimeState, spawn_maintained_dht_runtime},
    },
    discovery::{
        store::{DiscoveryDetail, DiscoveryPage, DiscoveryStore},
        worker::{self, DiscoveryControl},
    },
    peer::transport::{OutboundPeerConnector, SharedUtpService},
};
use serde::{Deserialize, Serialize};
use std::{net::SocketAddrV4, sync::atomic::Ordering, time::Duration};
use tokio::{sync::watch, task::JoinHandle};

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
    node_additions: std::sync::Arc<tokio::sync::Semaphore>,
}
pub(crate) struct RunningDht {
    pub state: DiscoveryState,
    runtime_task: JoinHandle<DhtRuntimeState>,
    bootstrap_task: JoinHandle<()>,
    workers: Vec<JoinHandle<()>>,
    shutdown: watch::Sender<bool>,
}
impl RunningDht {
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
                node_additions: std::sync::Arc::new(tokio::sync::Semaphore::new(4)),
            },
            runtime_task,
            bootstrap_task,
            workers: vec![],
            shutdown,
        })
    }
    pub async fn start_workers(
        &mut self,
        manager: rbittorrent::task_manager::TorrentTaskManager,
    ) -> Result<(), String> {
        self.state.sync_private(&manager).await;
        let utp = SharedUtpService::bind("0.0.0.0:0")
            .await
            .map_err(|e| e.to_string())?;
        let connector = OutboundPeerConnector::utp_then_tcp(utp, 1024 * 1024);
        self.workers.push(tokio::spawn(worker::run(
            self.state.store.clone(),
            self.state.runtime.clone(),
            connector,
            self.state.control.clone(),
            self.shutdown.subscribe(),
        )));
        let state = self.state.clone();
        let mut shutdown = self.shutdown.subscribe();
        self.workers.push(tokio::spawn(async move {
            loop {tokio::select! {biased; _=shutdown.changed()=>break, _=tokio::time::sleep(Duration::from_secs(1))=>state.sync_private(&manager).await}}
        }));
        Ok(())
    }
    pub fn shutdown_handle(&self) -> watch::Sender<bool> {
        self.shutdown.clone()
    }

    pub async fn stop(&mut self) {
        self.shutdown.send_replace(true);
        self.bootstrap_task.abort();
        for task in &mut self.workers {
            if tokio::time::timeout(Duration::from_secs(5), &mut *task)
                .await
                .is_err()
            {
                task.abort();
            }
        }
        self.state.runtime.shutdown().await;
        if tokio::time::timeout(Duration::from_secs(5), &mut self.runtime_task)
            .await
            .is_err()
        {
            self.runtime_task.abort();
        }
    }
}
impl Drop for RunningDht {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
        self.bootstrap_task.abort();
        for task in &self.workers {
            task.abort();
        }
        self.runtime_task.abort();
    }
}
impl DiscoveryState {
    async fn sync_private(&self, manager: &rbittorrent::task_manager::TorrentTaskManager) {
        let mut hashes = std::collections::HashSet::new();
        for task in manager.list().await.into_iter().filter(|task| task.private) {
            // Hybrid persistent identities contain both hashes; v2 wire keys use their first 20 bytes.
            for hash in task.id.split('-') {
                if hash.len() >= 40 {
                    hashes.insert(hash[..40].to_owned());
                }
            }
        }
        for hash in &hashes {
            if let Err(error) = self.store.exclude(hash.clone()).await {
                *self.control.error.write().await = Some(error);
            }
        }
        *self.control.private_hashes.write().await = hashes;
    }
}
fn discovery(state: &AppState) -> Result<&DiscoveryState, ApiError> {
    state
        .discovery
        .as_ref()
        .ok_or_else(|| ApiError::discovery_failed("DHT discovery is unavailable".into()))
}
fn valid_id(id: &str) -> Result<(), ApiError> {
    if id.len() == 40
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
    let d = discovery(&state)?;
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
    discovery(&state)?
        .store
        .set_enabled(update.enabled)
        .await
        .map_err(ApiError::discovery_failed)?;
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) async fn list(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Result<Json<DiscoveryPage>, ApiError> {
    if query.q.len() > 256 || query.offset > 10_000 {
        return Err(ApiError::invalid_source());
    }
    Ok(Json(
        discovery(&state)?
            .store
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
        discovery(&state)?
            .store
            .detail(id, query.file_offset)
            .await
            .map_err(ApiError::discovery_failed)?
            .ok_or_else(ApiError::task_not_found)?,
    ))
}
pub(crate) async fn download(
    State(state): State<AppState>,
    Path(id): Path<String>,
    _json: Json<serde_json::Value>,
) -> Result<(StatusCode, Json<crate::torrents::AddTorrentResponse>), ApiError> {
    valid_id(&id)?;
    let raw = discovery(&state)?
        .store
        .raw_info(id)
        .await
        .map_err(ApiError::discovery_failed)?
        .ok_or_else(ApiError::task_not_found)?;
    let body = rbittorrent::discovery::torrent_bytes(&raw);
    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/x-bittorrent".parse().unwrap());
    crate::torrents::upload_torrent(State(state), headers, body.into()).await
}

#[derive(Deserialize)]
pub(crate) struct AddNodeRequest {
    address: String,
}

pub(crate) async fn add_node(
    State(state): State<AppState>,
    Json(request): Json<AddNodeRequest>,
) -> Result<Json<rbittorrent::dht::manual_node::AddedNode>, ApiError> {
    let discovery = discovery(&state)?;
    let _permit = discovery
        .node_additions
        .try_acquire()
        .map_err(|_| ApiError::dht_node_busy())?;
    rbittorrent::dht::manual_node::add_node(&discovery.runtime, &request.address)
        .await
        .map(Json)
        .map_err(ApiError::from_add_node_error)
}

#[cfg(test)]
mod tests {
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
        let mut dht = RunningDht::start(root.path(), "127.0.0.1:0".parse().unwrap(), vec![])
            .await
            .unwrap();
        let mut state = AppState::new(TorrentTaskManager::new(), root.path().into());
        state.discovery = Some(dht.state.clone());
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
        let permits = dht.state.node_additions.acquire_many(4).await.unwrap();
        assert_eq!(
            router
                .oneshot(request("{\"address\":\"127.0.0.1:1\"}", true))
                .await
                .unwrap()
                .status(),
            429
        );
        drop(permits);
        dht.stop().await;
    }

    #[tokio::test]
    async fn udp_announce_to_metadata_catalogue_api_and_download_without_payload_side_effects() {
        let root = tempfile::tempdir().unwrap();
        let mut dht = RunningDht::start(root.path(), "127.0.0.1:0".parse().unwrap(), vec![])
            .await
            .unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(root.path())
            .using_dht_runtime(dht.state.runtime.clone());
        dht.start_workers(manager.clone()).await.unwrap();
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
        assert!(dht.runtime_task.is_finished());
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
