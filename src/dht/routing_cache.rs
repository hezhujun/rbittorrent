//! Persistent DHT hints, independent of payload inventory and checkpoints.
use super::snapshot::{RoutingNodeSnapshot, RoutingNodeSnapshot6};
use crate::atomic_file::{cleanup_legacy_temporary, write_owner_only_atomic};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

// One lock serializes both address families and every compatibility-facade caller.
static DHT_ROUTING_WRITE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub(crate) struct DhtRoutingCache {
    directory: PathBuf,
}

impl DhtRoutingCache {
    // Preserve the historical files.json-relative cache location.
    pub(crate) fn new(data_path: impl AsRef<Path>) -> Self {
        Self {
            directory: data_path
                .as_ref()
                .parent()
                .unwrap_or_else(|| Path::new(""))
                .to_owned(),
        }
    }

    pub(crate) fn dht_routing_path(&self) -> PathBuf {
        let state_directory = &self.directory;
        state_directory.join("dht-routing.json")
    }

    pub(crate) fn dht_routing6_path(&self) -> PathBuf {
        let state_directory = &self.directory;
        state_directory.join("dht-routing6.json")
    }

    pub(crate) async fn save_dht_routing_snapshot(
        &self,
        snapshot: &[RoutingNodeSnapshot],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let _write_guard = DHT_ROUTING_WRITE_LOCK.lock().await;
        let snapshot = Self::normalize_dht_routing_snapshot(snapshot.to_vec())?;
        let path = self.dht_routing_path();
        let state_directory = path
            .parent()
            .ok_or("DHT routing snapshot path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;

        write_owner_only_atomic(&path, &serde_json::to_vec_pretty(&snapshot)?).await?;
        Ok(path)
    }

    pub(crate) async fn load_dht_routing_snapshot(
        &self,
    ) -> Result<Vec<RoutingNodeSnapshot>, Box<dyn std::error::Error>> {
        let path = self.dht_routing_path();
        cleanup_legacy_temporary(&path.with_extension("routing.tmp")).await?;
        let encoded = match tokio::fs::read(path).await {
            Ok(encoded) => encoded,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let snapshot: Vec<RoutingNodeSnapshot> = serde_json::from_slice(&encoded)?;
        Self::normalize_dht_routing_snapshot(snapshot)
    }

    fn normalize_dht_routing_snapshot(
        mut snapshot: Vec<RoutingNodeSnapshot>,
    ) -> Result<Vec<RoutingNodeSnapshot>, Box<dyn std::error::Error>> {
        let mut node_ids = HashSet::new();
        let mut addresses = HashSet::new();
        for node in &snapshot {
            if node.address.port() == 0 {
                return Err("DHT routing node port must be positive".into());
            }
            if !node_ids.insert(node.id) {
                return Err("DHT routing snapshot contains duplicate node ID".into());
            }
            if !addresses.insert(node.address) {
                return Err("DHT routing snapshot contains duplicate node address".into());
            }
        }
        snapshot.sort_by_key(|node| (node.id, node.address));
        Ok(snapshot)
    }

    pub(crate) async fn save_dht_routing_snapshot6(
        &self,
        snapshot: &[RoutingNodeSnapshot6],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let _write_guard = DHT_ROUTING_WRITE_LOCK.lock().await;
        let snapshot = Self::normalize_dht_routing_snapshot6(snapshot.to_vec())?;
        let path = self.dht_routing6_path();
        let state_directory = path
            .parent()
            .ok_or("IPv6 DHT routing snapshot path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;
        write_owner_only_atomic(&path, &serde_json::to_vec_pretty(&snapshot)?).await?;
        Ok(path)
    }

    pub(crate) async fn load_dht_routing_snapshot6(
        &self,
    ) -> Result<Vec<RoutingNodeSnapshot6>, Box<dyn std::error::Error>> {
        let path = self.dht_routing6_path();
        cleanup_legacy_temporary(&path.with_extension("routing.tmp")).await?;
        let encoded = match tokio::fs::read(path).await {
            Ok(encoded) => encoded,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let snapshot: Vec<RoutingNodeSnapshot6> = serde_json::from_slice(&encoded)?;
        Self::normalize_dht_routing_snapshot6(snapshot)
    }

    fn normalize_dht_routing_snapshot6(
        mut snapshot: Vec<RoutingNodeSnapshot6>,
    ) -> Result<Vec<RoutingNodeSnapshot6>, Box<dyn std::error::Error>> {
        let mut node_ids = HashSet::new();
        let mut addresses = HashSet::new();
        for node in &snapshot {
            if node.address.port() == 0 {
                return Err("IPv6 DHT routing node port must be positive".into());
            }
            if !node_ids.insert(node.id) {
                return Err("IPv6 DHT routing snapshot contains duplicate node ID".into());
            }
            if !addresses.insert(node.address) {
                return Err("IPv6 DHT routing snapshot contains duplicate node address".into());
            }
        }
        snapshot.sort_by_key(|node| (node.id, node.address));
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn invalid_routes_do_not_replace_either_family_cache() {
        let directory = tempfile::tempdir().unwrap();
        let cache = DhtRoutingCache::new(directory.path().join("files.json"));
        let ipv4 = RoutingNodeSnapshot {
            id: [1; 20],
            address: "192.0.2.1:6881".parse().unwrap(),
        };
        let ipv6 = RoutingNodeSnapshot6 {
            id: [2; 20],
            address: "[2001:db8::1]:6881".parse().unwrap(),
        };
        cache.save_dht_routing_snapshot(&[ipv4]).await.unwrap();
        cache.save_dht_routing_snapshot6(&[ipv6]).await.unwrap();
        let original4 = tokio::fs::read(cache.dht_routing_path()).await.unwrap();
        let original6 = tokio::fs::read(cache.dht_routing6_path()).await.unwrap();
        // ID collision, endpoint collision and zero port must all fail before replacement.
        let mut duplicate_id4 = ipv4;
        duplicate_id4.address.set_port(6882);
        let mut duplicate_address4 = ipv4;
        duplicate_address4.id = [3; 20];
        let mut zero_port4 = ipv4;
        zero_port4.address.set_port(0);
        for invalid in [
            vec![ipv4, duplicate_id4],
            vec![ipv4, duplicate_address4],
            vec![zero_port4],
        ] {
            assert!(cache.save_dht_routing_snapshot(&invalid).await.is_err());
            assert_eq!(
                tokio::fs::read(cache.dht_routing_path()).await.unwrap(),
                original4
            );
        }
        let mut duplicate_id6 = ipv6;
        duplicate_id6.address.set_port(6882);
        let mut duplicate_address6 = ipv6;
        duplicate_address6.id = [4; 20];
        let mut zero_port6 = ipv6;
        zero_port6.address.set_port(0);
        for invalid in [
            vec![ipv6, duplicate_id6],
            vec![ipv6, duplicate_address6],
            vec![zero_port6],
        ] {
            assert!(cache.save_dht_routing_snapshot6(&invalid).await.is_err());
            assert_eq!(
                tokio::fs::read(cache.dht_routing6_path()).await.unwrap(),
                original6
            );
        }
        assert!(!directory.path().join("files.json").exists());
    }

    #[tokio::test]
    async fn both_families_obey_the_same_global_write_lock() {
        let directory = tempfile::tempdir().unwrap();
        let cache = DhtRoutingCache::new(directory.path().join("files.json"));
        let guard = DHT_ROUTING_WRITE_LOCK.lock().await;
        let ipv4 = [RoutingNodeSnapshot {
            id: [1; 20],
            address: "192.0.2.1:6881".parse().unwrap(),
        }];
        let ipv6 = [RoutingNodeSnapshot6 {
            id: [2; 20],
            address: "[2001:db8::1]:6881".parse().unwrap(),
        }];
        let first = cache.save_dht_routing_snapshot(&ipv4);
        let second = cache.save_dht_routing_snapshot6(&ipv6);
        tokio::pin!(first, second);
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(second.as_mut()).is_pending());
        assert!(!cache.dht_routing_path().exists());
        assert!(!cache.dht_routing6_path().exists());
        drop(guard);
        first.await.unwrap();
        second.await.unwrap();
        assert_eq!(cache.load_dht_routing_snapshot().await.unwrap(), ipv4);
        assert_eq!(cache.load_dht_routing_snapshot6().await.unwrap(), ipv6);
    }
}
