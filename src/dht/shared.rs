//! Lazy node ownership shared by download sessions and observation subscribers.
use super::{
    bootstrap::{
        BootstrapDiagnostics, DhtBootstrapHost, TokioDhtBootstrapResolver, bootstrap_ipv4_diagnosed,
    },
    runtime::{DhtRuntimeHandle, DhtRuntimeState, spawn_maintained_dht_runtime},
};
use std::{
    net::SocketAddrV4,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    sync::{Mutex, watch},
    task::JoinHandle,
};

#[derive(Debug)]
pub(crate) struct DhtLeaseOwner {
    runtime: DhtRuntimeHandle,
    pub bootstrap: watch::Receiver<BootstrapDiagnostics>,
    pub routing_ready: watch::Receiver<bool>,
    abort: Vec<tokio::task::AbortHandle>,
}
impl Drop for DhtLeaseOwner {
    fn drop(&mut self) {
        for task in &self.abort {
            task.abort();
        }
    }
}
#[derive(Clone)]
pub struct SharedDhtPool {
    listen: SocketAddrV4,
    hosts: Arc<Vec<DhtBootstrapHost>>,
    routing_cache: Option<String>,
    state: Arc<Mutex<PoolState>>,
}
#[derive(Default)]
struct PoolState {
    owner: Weak<DhtLeaseOwner>,
    runtime: Option<JoinHandle<DhtRuntimeState>>,
    bootstrap: Option<JoinHandle<()>>,
    cache: Option<JoinHandle<()>>,
}
impl SharedDhtPool {
    pub fn listen_address(&self) -> SocketAddrV4 {
        self.listen
    }
    pub fn new(listen: SocketAddrV4, hosts: Vec<DhtBootstrapHost>) -> Self {
        Self {
            listen,
            hosts: Arc::new(hosts),
            routing_cache: None,
            state: Arc::default(),
        }
    }
    pub fn with_routing_cache(mut self, data_path: String) -> Self {
        self.routing_cache = Some(data_path);
        self
    }
    pub async fn acquire(&self) -> Result<DhtRuntimeHandle, String> {
        let mut state = self.state.lock().await;
        if let Some(owner) = state.owner.upgrade() {
            return Ok(owner.runtime.clone().with_shared_owner(owner));
        }
        // The previous owner's drop aborts its workers; await socket release before rebinding.
        if let Some(task) = state.bootstrap.take() {
            let _ = task.await;
        }
        if let Some(task) = state.cache.take() {
            let _ = task.await;
        }
        if let Some(task) = state.runtime.take() {
            let _ = task.await;
        }
        let socket = tokio::net::UdpSocket::bind(self.listen)
            .await
            .map_err(|e| e.to_string())?;
        let port = socket.local_addr().map_err(|e| e.to_string())?.port();
        let socket6 = bind_ipv6(self.listen.ip().is_loopback(), port).ok();
        let (runtime, runtime_task) =
            spawn_maintained_dht_runtime(socket, socket6, rand::random(), Duration::from_secs(3));
        let handle = runtime.clone();
        let hosts = self.hosts.clone();
        let (progress, bootstrap) = watch::channel(BootstrapDiagnostics::default());
        let (ready, routing_ready) = watch::channel(false);
        let cache_task = self.routing_cache.as_ref().map(|path| {
            tokio::spawn(super::shared_cache::run(
                runtime.clone(),
                path.clone(),
                ready.clone(),
            ))
        });
        let bootstrap_task = tokio::spawn(async move {
            loop {
                if !hosts.is_empty() {
                    bootstrap_ipv4_diagnosed(
                        &handle,
                        &hosts,
                        &TokioDhtBootstrapResolver,
                        Duration::from_secs(20),
                        &progress,
                    )
                    .await;
                }
                if handle
                    .routing_seeds(handle.local_node_id())
                    .await
                    .is_ok_and(|nodes| !nodes.is_empty())
                {
                    ready.send_replace(true);
                }
                let _ = tokio::time::timeout(Duration::from_secs(10), handle.maintain()).await;
                tokio::time::sleep(Duration::from_secs(300)).await;
            }
        });
        let mut abort = vec![runtime_task.abort_handle(), bootstrap_task.abort_handle()];
        if let Some(task) = &cache_task {
            abort.push(task.abort_handle());
        }
        let owner = Arc::new(DhtLeaseOwner {
            runtime: runtime.clone(),
            bootstrap,
            routing_ready,
            abort,
        });
        state.owner = Arc::downgrade(&owner);
        state.runtime = Some(runtime_task);
        state.bootstrap = Some(bootstrap_task);
        state.cache = cache_task;
        Ok(runtime.with_shared_owner(owner))
    }
    pub async fn wait_if_idle(&self) {
        let mut state = self.state.lock().await;
        if state.owner.upgrade().is_none() {
            if let Some(task) = state.bootstrap.take() {
                let _ = task.await;
            }
            if let Some(task) = state.cache.take() {
                let _ = task.await;
            }
            if let Some(task) = state.runtime.take() {
                let _ = task.await;
            }
        }
    }
}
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

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cached_routes_are_revalidated_and_pool_stays_lazy() {
        use crate::{
            dht::runtime::{RoutingNodeSnapshot, spawn_dht_runtime},
            file_manager::RuntimeDataManager,
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory
            .path()
            .join("files.json")
            .to_string_lossy()
            .into_owned();
        let manager = RuntimeDataManager::new(path.clone());
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let std::net::SocketAddr::V4(address) = socket.local_addr().unwrap() else {
            unreachable!()
        };
        let (remote, remote_task) =
            spawn_dht_runtime(socket, [8; 20], Vec::new(), Duration::from_secs(1));
        // A cached ID is not trusted; the responder's current ID must win.
        manager
            .save_dht_routing_snapshot(&[RoutingNodeSnapshot {
                id: [7; 20],
                address,
            }])
            .await
            .unwrap();
        let pool =
            SharedDhtPool::new("127.0.0.1:0".parse().unwrap(), vec![]).with_routing_cache(path);
        assert!(pool.state.lock().await.runtime.is_none());
        let handle = pool.acquire().await.unwrap();
        let mut ready = handle.shared_routing_ready().unwrap();
        tokio::time::timeout(Duration::from_secs(2), ready.wait_for(|ready| *ready))
            .await
            .unwrap()
            .unwrap();
        let routes = handle.routing_seeds([0; 20]).await.unwrap();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].id, [8; 20]);
        let another = pool.acquire().await.unwrap();
        assert_eq!(another.local_node_id(), handle.local_node_id());
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if manager.load_dht_routing_snapshot().await.unwrap()[0].id == [8; 20] {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(another);
        drop(handle);
        tokio::time::timeout(Duration::from_secs(2), pool.wait_if_idle())
            .await
            .unwrap();
        let restarted = pool.acquire().await.unwrap();
        let mut ready = restarted.shared_routing_ready().unwrap();
        tokio::time::timeout(Duration::from_secs(2), ready.wait_for(|ready| *ready))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            restarted.routing_seeds([0; 20]).await.unwrap()[0].id,
            [8; 20]
        );
        drop(restarted);
        pool.wait_if_idle().await;
        drop(remote);
        remote_task.await.unwrap();
    }

    #[tokio::test]
    async fn last_lease_cancels_pending_cache_validation() {
        use crate::{dht::runtime::RoutingNodeSnapshot, file_manager::RuntimeDataManager};
        let directory = tempfile::tempdir().unwrap();
        let path = directory
            .path()
            .join("files.json")
            .to_string_lossy()
            .into_owned();
        let manager = RuntimeDataManager::new(path.clone());
        let silent = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let std::net::SocketAddr::V4(address) = silent.local_addr().unwrap() else {
            unreachable!()
        };
        manager
            .save_dht_routing_snapshot(&[RoutingNodeSnapshot {
                id: [7; 20],
                address,
            }])
            .await
            .unwrap();
        let pool =
            SharedDhtPool::new("127.0.0.1:0".parse().unwrap(), vec![]).with_routing_cache(path);
        let handle = pool.acquire().await.unwrap();
        let local = handle.local_address();
        tokio::time::timeout(Duration::from_secs(1), silent.recv_from(&mut [0; 2048]))
            .await
            .unwrap()
            .unwrap();
        drop(handle);
        tokio::time::timeout(Duration::from_millis(200), pool.wait_if_idle())
            .await
            .expect("Stop must not wait for cache query timeout");
        let _socket = tokio::net::UdpSocket::bind(local).await.unwrap();
    }

    #[tokio::test]
    async fn consumers_share_node_and_last_lease_releases_socket() {
        let pool = SharedDhtPool::new("127.0.0.1:0".parse().unwrap(), vec![]);
        let (download, collector) = tokio::join!(pool.acquire(), pool.acquire());
        let download = download.unwrap();
        let collector = collector.unwrap();
        let address = download.local_address();
        assert_eq!(collector.local_address(), address);
        assert_eq!(collector.local_node_id(), download.local_node_id());
        drop(collector);
        pool.wait_if_idle().await;
        assert!(download.routing_health_at(1).await.is_ok());
        assert!(tokio::net::UdpSocket::bind(address).await.is_err());
        drop(download);
        pool.wait_if_idle().await;
        let _socket = tokio::net::UdpSocket::bind(address).await.unwrap();
    }
}
