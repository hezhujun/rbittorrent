//! Persist verified routes; cached endpoints are only hints until they respond again.
use super::routing_cache::DhtRoutingCache;
use super::{krpc::KrpcMessage, runtime::DhtRuntimeHandle};
use futures_util::{StreamExt, stream};
use std::{
    net::SocketAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

const MAX_CACHED_ROUTES: usize = 512;
const MAX_CACHE_BYTES: u64 = 1024 * 1024;

async fn readable(path: std::path::PathBuf) -> bool {
    tokio::fs::symlink_metadata(path)
        .await
        .is_ok_and(|metadata| metadata.is_file() && metadata.len() <= MAX_CACHE_BYTES)
}

async fn restore(runtime: &DhtRuntimeHandle, cache: &DhtRoutingCache, ready: &watch::Sender<bool>) {
    let mut addresses = Vec::new();
    if readable(cache.dht_routing_path()).await {
        match cache.load_dht_routing_snapshot().await {
            Ok(nodes) => addresses.extend(
                nodes
                    .into_iter()
                    .take(MAX_CACHED_ROUTES)
                    .map(|node| SocketAddr::V4(node.address)),
            ),
            Err(_) => tracing::warn!("ignoring unreadable shared DHT IPv4 cache"),
        }
    }
    if readable(cache.dht_routing6_path()).await {
        match cache.load_dht_routing_snapshot6().await {
            Ok(nodes) => addresses.extend(
                nodes
                    .into_iter()
                    .take(MAX_CACHED_ROUTES)
                    .map(|node| SocketAddr::V6(node.address)),
            ),
            Err(_) => tracing::warn!("ignoring unreadable shared DHT IPv6 cache"),
        }
    }
    addresses.retain(|address| {
        address.port() != 0
            && !address.ip().is_unspecified()
            && !address.ip().is_multicast()
            && !matches!(address, SocketAddr::V4(a) if a.ip().is_broadcast())
    });
    let (ipv4, ipv6): (Vec<_>, Vec<_>) = addresses.into_iter().partition(SocketAddr::is_ipv4);
    let queries = stream::select(stream::iter(ipv4), stream::iter(ipv6))
        .map(|address| async move {
            match address {
                SocketAddr::V4(address) => {
                    runtime
                        .find_node_from(address, runtime.local_node_id())
                        .await
                }
                SocketAddr::V6(address) => {
                    runtime
                        .find_node_from6(address, runtime.local_node_id())
                        .await
                }
            }
        })
        .buffer_unordered(3);
    tokio::pin!(queries);
    while let Some(result) = queries.next().await {
        if matches!(result, Ok(KrpcMessage::FindNodeResponse { node_id, .. }) if node_id != runtime.local_node_id())
        {
            ready.send_replace(true);
        }
    }
}

async fn persist(runtime: &DhtRuntimeHandle, cache: &DhtRoutingCache) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    if let Ok(mut nodes) = runtime.routing_snapshot_at(now).await {
        nodes.truncate(MAX_CACHED_ROUTES);
        // A cold/failed bootstrap must not overwrite the previous warm-start hints.
        if !nodes.is_empty()
            && let Err(error) = cache.save_dht_routing_snapshot(&nodes).await
        {
            tracing::warn!(%error, nodes = nodes.len(), "failed to save shared DHT IPv4 cache");
        }
    }
    if let Ok(mut nodes) = runtime.routing_snapshot6_at(now).await {
        nodes.truncate(MAX_CACHED_ROUTES);
        if !nodes.is_empty()
            && let Err(error) = cache.save_dht_routing_snapshot6(&nodes).await
        {
            tracing::warn!(%error, nodes = nodes.len(), "failed to save shared DHT IPv6 cache");
        }
    }
}

pub(super) async fn run(runtime: DhtRuntimeHandle, path: String, ready: watch::Sender<bool>) {
    let cache = DhtRoutingCache::new(path);
    let _ = tokio::time::timeout(Duration::from_secs(10), restore(&runtime, &cache, &ready)).await;
    let mut readiness = ready.subscribe();
    loop {
        readiness.borrow_and_update();
        persist(&runtime, &cache).await;
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(60)) => {}
            _ = readiness.changed() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dht::runtime::{RoutingNodeSnapshot, spawn_dht_runtime};

    #[tokio::test]
    async fn empty_live_table_does_not_erase_warm_cache() {
        let directory = tempfile::tempdir().unwrap();
        let cache = DhtRoutingCache::new(
            directory
                .path()
                .join("files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let saved = vec![RoutingNodeSnapshot {
            id: [2; 20],
            address: "192.0.2.1:6881".parse().unwrap(),
        }];
        cache.save_dht_routing_snapshot(&saved).await.unwrap();
        let saved6 = vec![super::super::snapshot::RoutingNodeSnapshot6 {
            id: [3; 20],
            address: "[2001:db8::1]:6881".parse().unwrap(),
        }];
        cache.save_dht_routing_snapshot6(&saved6).await.unwrap();
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (runtime, task) = spawn_dht_runtime(socket, [1; 20], vec![], Duration::from_secs(1));
        persist(&runtime, &cache).await;
        assert_eq!(cache.load_dht_routing_snapshot().await.unwrap(), saved);
        assert_eq!(cache.load_dht_routing_snapshot6().await.unwrap(), saved6);
        drop(runtime);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn silent_ipv4_cache_does_not_block_ipv6_restore() {
        use crate::dht::runtime::{RoutingNodeSnapshot6, spawn_dht_runtime_with_ipv6};
        let directory = tempfile::tempdir().unwrap();
        let cache = DhtRoutingCache::new(
            directory
                .path()
                .join("files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let mut silent = Vec::new();
        let mut nodes = Vec::new();
        for id in 2..=4 {
            let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let SocketAddr::V4(address) = socket.local_addr().unwrap() else {
                unreachable!()
            };
            nodes.push(RoutingNodeSnapshot {
                id: [id; 20],
                address,
            });
            silent.push(socket);
        }
        cache.save_dht_routing_snapshot(&nodes).await.unwrap();
        let remote4 = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let remote6 = tokio::net::UdpSocket::bind("[::1]:0").await.unwrap();
        let SocketAddr::V6(address) = remote6.local_addr().unwrap() else {
            unreachable!()
        };
        let (remote, remote_task) =
            spawn_dht_runtime_with_ipv6(remote4, remote6, [8; 20], vec![], Duration::from_secs(1));
        cache
            .save_dht_routing_snapshot6(&[RoutingNodeSnapshot6 {
                id: [8; 20],
                address,
            }])
            .await
            .unwrap();
        let socket4 = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let socket6 = tokio::net::UdpSocket::bind("[::1]:0").await.unwrap();
        let (runtime, task) =
            spawn_dht_runtime_with_ipv6(socket4, socket6, [1; 20], vec![], Duration::from_secs(2));
        let (sender, mut ready) = watch::channel(false);
        let handle = runtime.clone();
        let restore_task = tokio::spawn(async move { restore(&handle, &cache, &sender).await });
        tokio::time::timeout(Duration::from_millis(200), ready.wait_for(|ready| *ready))
            .await
            .expect("IPv6 must not wait behind silent IPv4 routes")
            .unwrap();
        assert_eq!(
            runtime.routing_seeds6([0; 20]).await.unwrap()[0].id,
            [8; 20]
        );
        restore_task.abort();
        let _ = restore_task.await;
        drop(runtime);
        drop(remote);
        task.await.unwrap();
        remote_task.await.unwrap();
    }

    #[tokio::test]
    async fn malformed_cache_degrades_to_cold_start() {
        let directory = tempfile::tempdir().unwrap();
        let cache = DhtRoutingCache::new(
            directory
                .path()
                .join("files.json")
                .to_string_lossy()
                .into_owned(),
        );
        tokio::fs::write(cache.dht_routing_path(), b"not json")
            .await
            .unwrap();
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (runtime, task) = spawn_dht_runtime(socket, [1; 20], vec![], Duration::from_secs(1));
        let (sender, receiver) = watch::channel(false);
        restore(&runtime, &cache, &sender).await;
        assert!(!*receiver.borrow());
        assert!(runtime.routing_seeds([0; 20]).await.unwrap().is_empty());
        drop(runtime);
        task.await.unwrap();
    }
}
