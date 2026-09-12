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
    state: Arc<Mutex<PoolState>>,
}
#[derive(Default)]
struct PoolState {
    owner: Weak<DhtLeaseOwner>,
    runtime: Option<JoinHandle<DhtRuntimeState>>,
    bootstrap: Option<JoinHandle<()>>,
}
impl SharedDhtPool {
    pub fn listen_address(&self) -> SocketAddrV4 {
        self.listen
    }
    pub fn new(listen: SocketAddrV4, hosts: Vec<DhtBootstrapHost>) -> Self {
        Self {
            listen,
            hosts: Arc::new(hosts),
            state: Arc::default(),
        }
    }
    pub async fn acquire(&self) -> Result<DhtRuntimeHandle, String> {
        let mut state = self.state.lock().await;
        if let Some(owner) = state.owner.upgrade() {
            return Ok(owner.runtime.clone().with_shared_owner(owner));
        }
        // The previous owner's drop aborts both tasks; await socket release before rebinding.
        if let Some(task) = state.bootstrap.take() {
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
                let _ = tokio::time::timeout(Duration::from_secs(10), handle.maintain()).await;
                tokio::time::sleep(Duration::from_secs(300)).await;
            }
        });
        let owner = Arc::new(DhtLeaseOwner {
            runtime: runtime.clone(),
            bootstrap,
            abort: vec![runtime_task.abort_handle(), bootstrap_task.abort_handle()],
        });
        state.owner = Arc::downgrade(&owner);
        state.runtime = Some(runtime_task);
        state.bootstrap = Some(bootstrap_task);
        Ok(runtime.with_shared_owner(owner))
    }
    pub async fn wait_if_idle(&self) {
        let mut state = self.state.lock().await;
        if state.owner.upgrade().is_none() {
            if let Some(task) = state.bootstrap.take() {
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
