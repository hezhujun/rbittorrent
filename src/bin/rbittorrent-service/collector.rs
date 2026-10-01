use crate::discovery::{DiscoveryState, RunningDht};
#[cfg(test)]
use rbittorrent::task_manager::TorrentTaskManager;
use rbittorrent::{
    discovery::store::DiscoveryStore, network_services::NetworkServices,
    task_manager::DiscoveryPolicy,
};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::Mutex;
#[cfg(test)]
use {rbittorrent::dht::bootstrap::DhtBootstrapHost, std::net::SocketAddrV4};

#[derive(Clone)]
pub(crate) struct CollectorManager {
    pub store: DiscoveryStore,
    inner: Arc<Mutex<Inner>>,
    initial_start_cancelled: Arc<AtomicBool>,
}

struct Inner {
    pool: rbittorrent::dht::shared::SharedDhtPool,
    network: NetworkServices,
    policy: DiscoveryPolicy,
    running: Option<RunningDht>,
    closed: bool,
}
impl CollectorManager {
    #[cfg(test)]
    pub async fn new(
        root: PathBuf,
        listen: SocketAddrV4,
        hosts: Vec<DhtBootstrapHost>,
        manager: TorrentTaskManager,
    ) -> Result<Self, String> {
        let pool = rbittorrent::dht::shared::SharedDhtPool::new(listen, hosts).with_routing_cache(
            root.join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        manager.configure_shared_dht(pool.clone()).await;
        Self::with_pool(
            root,
            pool,
            manager.network_services(),
            manager.discovery_policy(),
        )
        .await
    }
    pub async fn with_pool(
        root: PathBuf,
        pool: rbittorrent::dht::shared::SharedDhtPool,
        network: NetworkServices,
        policy: DiscoveryPolicy,
    ) -> Result<Self, String> {
        let store = DiscoveryStore::open(&root).await?;
        Ok(Self {
            store,
            initial_start_cancelled: Arc::default(),
            inner: Arc::new(Mutex::new(Inner {
                pool,
                network,
                policy,
                running: None,
                closed: false,
            })),
        })
    }
    pub async fn state(&self) -> Option<DiscoveryState> {
        self.inner
            .lock()
            .await
            .running
            .as_ref()
            .map(|running| running.state.clone())
    }
    pub async fn set_running(&self, enabled: bool) -> Result<(), String> {
        self.initial_start_cancelled.store(true, Ordering::Release);
        self.set_running_inner(enabled, false).await
    }
    pub(crate) fn close_initial_start(&self) {
        self.initial_start_cancelled.store(true, Ordering::Release);
    }
    pub(crate) async fn start_initially(&self, enabled: bool) -> Result<(), String> {
        self.set_running_inner(enabled, true).await
    }
    async fn set_running_inner(&self, enabled: bool, initial: bool) -> Result<(), String> {
        let mut inner = self.inner.lock().await;
        if initial && self.initial_start_cancelled.load(Ordering::Acquire) {
            return Ok(());
        }
        if enabled && inner.closed {
            return Err("collector is shutting down".into());
        }
        if enabled && inner.running.is_none() {
            let mut running = RunningDht::start_shared(self.store.clone(), &inner.pool).await?;
            self.store.set_enabled(true).await?;
            running
                .start_workers(inner.network.clone(), inner.policy.clone())
                .await?;
            inner.running = Some(running);
        } else if !enabled && let Some(mut running) = inner.running.take() {
            running.stop().await;
        }
        self.store.set_enabled(enabled).await?;
        if !enabled {
            inner.pool.wait_if_idle().await;
        }
        Ok(())
    }
    pub async fn shutdown(&self) {
        self.initial_start_cancelled.store(true, Ordering::Release);
        let mut inner = self.inner.lock().await;
        inner.closed = true;
        if let Some(mut running) = inner.running.take() {
            running.stop().await;
        }
        inner.pool.wait_if_idle().await;
    }
    pub async fn set_options(
        &self,
        options: rbittorrent::discovery::options::CollectorOptions,
    ) -> Result<(), String> {
        options.validate()?;
        let mut inner = self.inner.lock().await;
        if inner.closed {
            return Err("collector is shutting down".into());
        }
        let network = inner.network.clone();
        let policy = inner.policy.clone();
        if let Some(running) = inner.running.as_mut() {
            running.stop_workers().await;
        }
        if let Err(error) = self.store.set_options(options).await {
            if let Some(running) = inner.running.as_mut() {
                let _ = running.start_workers(network, policy).await;
            }
            return Err(error);
        }
        if let Some(running) = inner.running.as_mut() {
            running.start_workers(network, policy).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {

    #[tokio::test]
    async fn explicit_stop_suppresses_a_late_initial_collector_start() {
        let root = tempfile::tempdir().unwrap();
        let manager = super::CollectorManager::new(
            root.path().into(),
            "127.0.0.1:0".parse().unwrap(),
            vec![],
            rbittorrent::task_manager::TorrentTaskManager::new(),
        )
        .await
        .unwrap();
        manager.set_running(false).await.unwrap();
        manager.start_initially(true).await.unwrap();
        assert!(manager.state().await.is_none());
        assert!(!manager.store.enabled().await.unwrap());
        manager.shutdown().await;
    }
    use super::*;
    #[tokio::test]
    async fn api_roundtrips_limits_without_starting_and_serves_full_v2_identity() {
        use axum::{
            body::{Body, to_bytes},
            http::Request,
        };
        use sha2::{Digest, Sha256};
        use tower::ServiceExt;
        let root = tempfile::tempdir().unwrap();
        let tasks = TorrentTaskManager::new();
        let collector = CollectorManager::new(
            root.path().into(),
            "127.0.0.1:0".parse().unwrap(),
            vec![],
            tasks.clone(),
        )
        .await
        .unwrap();
        let mut state = crate::state::AppState::new(tasks.clone(), root.path().into());
        state.collector = Some(collector.clone());
        let router = crate::app::router(state);
        let options = rbittorrent::discovery::options::CollectorOptions {
            max_metadata_bytes: 8 * 1024 * 1024,
            metadata_storage_bytes: Some(1024 * 1024 * 1024),
            failed_retention_days: Some(2),
            ..Default::default()
        };
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/settings/collector")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&options).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 204);
        assert!(collector.state().await.is_none());
        assert_eq!(collector.store.options().await.unwrap(), options);
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/settings/collector")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"maxMetadataBytes":0}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 400);
        assert_eq!(collector.store.options().await.unwrap(), options);
        let raw=b"d9:file treed4:testd0:d6:lengthi0eeee12:meta versioni2e4:name4:demo12:piece lengthi16384ee".to_vec();
        let full = hex::encode(Sha256::digest(&raw));
        let key = hex::decode(&full[..40]).unwrap().try_into().unwrap();
        collector
            .store
            .observe(rbittorrent::dht::observation::DhtObservation {
                key,
                peer: None,
                seen_at: 1,
            })
            .await
            .unwrap();
        collector
            .store
            .save_metadata(hex::encode(key), raw)
            .await
            .unwrap();
        for id in [&full, &full[..40]] {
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
            let value: serde_json::Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap())
                    .unwrap();
            assert_eq!(value["torrent"]["id"], full);
            assert_eq!(value["torrent"]["version"], "v2");
        }
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/discovery/{full}/download"))
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 201);
        let value: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert!(value["id"].as_str().is_some_and(|id| !id.is_empty()));
        assert!(tasks.stop_all().await.is_empty());
        collector.shutdown().await;
    }
    #[tokio::test]
    async fn stopping_collection_preserves_another_node_user() {
        let root = tempfile::tempdir().unwrap();
        let manager = CollectorManager::new(
            root.path().into(),
            "127.0.0.1:0".parse().unwrap(),
            vec![],
            TorrentTaskManager::new(),
        )
        .await
        .unwrap();
        let pool = manager.inner.lock().await.pool.clone();
        let download = pool.acquire().await.unwrap();
        let address = download.local_address();
        manager.set_running(true).await.unwrap();
        assert_eq!(
            manager.state().await.unwrap().runtime.local_node_id(),
            download.local_node_id()
        );
        manager.set_running(false).await.unwrap();
        assert!(manager.state().await.is_none());
        assert!(download.routing_health_at(1).await.is_ok());
        manager.set_running(true).await.unwrap();
        assert_eq!(
            manager.state().await.unwrap().runtime.local_address(),
            address
        );
        manager.shutdown().await;
        assert!(download.routing_health_at(1).await.is_ok());
        drop(download);
        pool.wait_if_idle().await;
        let _socket = tokio::net::UdpSocket::bind(address).await.unwrap();
    }
    #[tokio::test]
    async fn api_keeps_catalogue_available_and_requires_json_for_lifecycle() {
        use axum::{
            body::{Body, to_bytes},
            http::Request,
        };
        use tower::ServiceExt;
        let root = tempfile::tempdir().unwrap();
        let tasks = TorrentTaskManager::new();
        let manager = CollectorManager::new(
            root.path().into(),
            "127.0.0.1:0".parse().unwrap(),
            vec![],
            tasks.clone(),
        )
        .await
        .unwrap();
        let mut state = crate::state::AppState::new(tasks, root.path().into());
        state.collector = Some(manager.clone());
        let router = crate::app::router(state);
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/collector/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let value: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(value["enabled"], false);
        assert_eq!(value["udpAddress"], "");
        for action in ["start", "stop"] {
            let uri = format!("/api/v1/collector/{action}");
            let rejected = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(&uri)
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(rejected.status(), 415);
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(&uri)
                        .header("content-type", "application/json")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), 204);
            assert_eq!(manager.state().await.is_some(), action == "start");
        }
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/api/v1/discovery")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        manager.shutdown().await;
    }
    #[tokio::test]
    async fn disabled_start_stop_restart_and_shutdown_release_port() {
        let root = tempfile::tempdir().unwrap();
        let reservation = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = match reservation.local_addr().unwrap() {
            std::net::SocketAddr::V4(address) => address,
            _ => unreachable!(),
        };
        let manager = CollectorManager::new(
            root.path().into(),
            address,
            vec![],
            TorrentTaskManager::new(),
        )
        .await
        .unwrap();
        assert!(manager.state().await.is_none());
        assert!(!manager.store.enabled().await.unwrap());
        assert_eq!(manager.store.options().await.unwrap(), Default::default());
        assert!(manager.set_running(true).await.is_err());
        assert!(manager.state().await.is_none());
        drop(reservation);
        manager.set_running(true).await.unwrap();
        manager.set_running(true).await.unwrap();
        assert!(manager.state().await.is_some());
        manager.set_running(false).await.unwrap();
        let reservation = tokio::net::UdpSocket::bind(address).await.unwrap();
        drop(reservation);
        manager.set_running(true).await.unwrap();
        manager.shutdown().await;
        assert!(manager.set_running(true).await.is_err());
        let _reservation = tokio::net::UdpSocket::bind(address).await.unwrap();
        let reopened = CollectorManager::new(
            root.path().into(),
            address,
            vec![],
            TorrentTaskManager::new(),
        )
        .await
        .unwrap();
        assert!(
            reopened.state().await.is_none(),
            "saved enabled state must never auto-start sniffing"
        );
    }
    #[tokio::test]
    async fn source_settings_persist_without_starting_and_metadata_stays_disabled() {
        use rbittorrent::{dht::krpc::KrpcMessage, discovery::options::CollectorOptions};
        let root = tempfile::tempdir().unwrap();
        let manager = CollectorManager::new(
            root.path().into(),
            "127.0.0.1:0".parse().unwrap(),
            vec![],
            TorrentTaskManager::new(),
        )
        .await
        .unwrap();
        let options = CollectorOptions {
            dht_sniff: true,
            ..Default::default()
        };
        manager.set_options(options.clone()).await.unwrap();
        assert!(manager.state().await.is_none());
        assert_eq!(manager.store.options().await.unwrap(), options);
        manager.set_running(true).await.unwrap();
        let state = manager.state().await.unwrap();
        let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let query = KrpcMessage::GetPeersQuery {
            transaction_id: vec![1],
            node_id: [3; 20],
            info_hash: [9; 20],
            want: None,
        }
        .encode()
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                udp.send_to(&query, state.runtime.local_address())
                    .await
                    .unwrap();
                if manager
                    .store
                    .detail(hex::encode([9; 20]), 0)
                    .await
                    .unwrap()
                    .is_some()
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let item = manager
            .store
            .detail(hex::encode([9; 20]), 0)
            .await
            .unwrap()
            .unwrap()
            .torrent;
        assert_eq!(item.attempts, 0);
        assert_eq!(item.status, "pending");
        let node_id = state.runtime.local_node_id();
        drop(state);
        manager
            .set_options(CollectorOptions::default())
            .await
            .unwrap();
        let state = manager.state().await.unwrap();
        assert_eq!(state.runtime.local_node_id(), node_id);
        let query = KrpcMessage::GetPeersQuery {
            transaction_id: vec![2],
            node_id: [3; 20],
            info_hash: [8; 20],
            want: None,
        }
        .encode()
        .unwrap();
        udp.send_to(&query, state.runtime.local_address())
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(
            manager
                .store
                .list(String::new(), 0, 50)
                .await
                .unwrap()
                .total,
            0
        );
        assert!(
            manager
                .store
                .detail(hex::encode([8; 20]), 0)
                .await
                .unwrap()
                .is_none()
        );
        manager.shutdown().await;
    }
}
