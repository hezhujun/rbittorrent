use super::{CachedPeer, PeerSource, cleanup_legacy_temporary, write_owner_only_atomic};
use crate::dht::runtime::{RoutingNodeSnapshot, RoutingNodeSnapshot6};
use crate::tracker::response::PeerInfo;
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use tokio::io::AsyncReadExt;
static DHT_ROUTING_WRITE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
type PeerCacheLocks = HashMap<[u8; 20], std::sync::Weak<tokio::sync::Mutex<()>>>;
static PEER_CACHE_WRITE_LOCKS: std::sync::LazyLock<std::sync::Mutex<PeerCacheLocks>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

pub(super) fn peer_cache_write_lock(info_hash: [u8; 20]) -> std::sync::Arc<tokio::sync::Mutex<()>> {
    let mut locks = PEER_CACHE_WRITE_LOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(lock) = locks.get(&info_hash).and_then(std::sync::Weak::upgrade) {
        return lock;
    }
    locks.retain(|_, lock| lock.strong_count() > 0);
    let lock = std::sync::Arc::new(tokio::sync::Mutex::new(()));
    locks.insert(info_hash, std::sync::Arc::downgrade(&lock));
    lock
}
pub(super) struct CacheStore<'a> {
    data_path: &'a str,
}
impl<'a> CacheStore<'a> {
    pub(super) fn new(data_path: &'a str) -> Self {
        Self { data_path }
    }
    pub(super) fn metadata_path(&self, info_hash: [u8; 20]) -> PathBuf {
        let state_directory = Path::new(self.data_path)
            .parent()
            .unwrap_or_else(|| Path::new(""));
        state_directory.join(format!("{}.metadata", hex::encode(info_hash)))
    }

    pub(super) fn peers_path(&self, info_hash: [u8; 20]) -> PathBuf {
        let state_directory = Path::new(self.data_path)
            .parent()
            .unwrap_or_else(|| Path::new(""));
        state_directory.join(format!("{}.peers.json", hex::encode(info_hash)))
    }

    pub(super) fn dht_routing_path(&self) -> PathBuf {
        let state_directory = Path::new(self.data_path)
            .parent()
            .unwrap_or_else(|| Path::new(""));
        state_directory.join("dht-routing.json")
    }

    pub(super) fn dht_routing6_path(&self) -> PathBuf {
        let state_directory = Path::new(self.data_path)
            .parent()
            .unwrap_or_else(|| Path::new(""));
        state_directory.join("dht-routing6.json")
    }

    pub(super) async fn save_dht_routing_snapshot(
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

    pub(super) async fn load_dht_routing_snapshot(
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

    pub(super) async fn save_dht_routing_snapshot6(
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

    pub(super) async fn load_dht_routing_snapshot6(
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

    pub(super) async fn load_peers(
        &self,
        info_hash: [u8; 20],
    ) -> Result<Vec<CachedPeer>, Box<dyn std::error::Error>> {
        self.load_peers_unlocked(info_hash).await
    }

    async fn load_peers_unlocked(
        &self,
        info_hash: [u8; 20],
    ) -> Result<Vec<CachedPeer>, Box<dyn std::error::Error>> {
        let path = self.peers_path(info_hash);
        cleanup_legacy_temporary(&path.with_extension("peers.tmp")).await?;
        // Bound both the encoded legacy file and the decoded in-memory cache.
        // New files are normalized to 4096 endpoints before serialization.
        const MAX_PEER_CACHE_BYTES: u64 = 8 * 1024 * 1024;
        let file = match tokio::fs::File::open(path).await {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let mut encoded = Vec::new();
        file.take(MAX_PEER_CACHE_BYTES + 1)
            .read_to_end(&mut encoded)
            .await?;
        if encoded.len() as u64 > MAX_PEER_CACHE_BYTES {
            return Err("peer cache exceeds 8 MiB read limit".into());
        }
        let peers: Vec<CachedPeer> = serde_json::from_slice(&encoded)?;
        Self::normalize_cached_peers(peers)
    }

    pub(super) async fn save_peers(
        &self,
        info_hash: [u8; 20],
        peers: &[CachedPeer],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let _write_guard = peer_cache_write_lock(info_hash).lock_owned().await;
        self.save_peers_unlocked(info_hash, peers).await
    }

    async fn save_peers_unlocked(
        &self,
        info_hash: [u8; 20],
        peers: &[CachedPeer],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let peers = Self::normalize_cached_peers(peers.to_vec())?;
        let path = self.peers_path(info_hash);
        let state_directory = path
            .parent()
            .ok_or("peer cache path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;

        let encoded = serde_json::to_vec_pretty(&peers)?;
        write_owner_only_atomic(&path, &encoded).await?;
        Ok(path)
    }

    pub(super) async fn merge_peers(
        &self,
        info_hash: [u8; 20],
        peers: impl IntoIterator<Item = CachedPeer>,
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let peers = peers.into_iter().collect::<Vec<_>>();
        let _write_guard = peer_cache_write_lock(info_hash).lock_owned().await;
        let mut merged = self.load_peers_unlocked(info_hash).await?;
        merged.extend(peers);
        self.save_peers_unlocked(info_hash, &merged).await
    }

    /// Retain a public metadata supplier even when the bounded peer cache is full.
    /// The caller must validate metadata identity and privacy before calling this.
    pub(super) async fn save_metadata_supplier(
        &self,
        info_hash: [u8; 20],
        supplier: CachedPeer,
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let _write_guard = peer_cache_write_lock(info_hash).lock_owned().await;
        let mut peers = self.load_peers_unlocked(info_hash).await?;
        if !peers
            .iter()
            .any(|p| p.peer.ip == supplier.peer.ip && p.peer.port == supplier.peer.port)
        {
            peers.truncate(crate::peer::candidates::MAX_PEER_CANDIDATES - 1);
            peers.insert(0, supplier);
        }
        self.save_peers_unlocked(info_hash, &peers).await
    }

    pub(super) async fn record_successful_peer(
        &self,
        info_hash: [u8; 20],
        peer: PeerInfo,
        successful_at: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.record_peer_evidence(info_hash, peer, successful_at, false)
            .await
    }

    pub(super) async fn record_verified_peer(
        &self,
        info_hash: [u8; 20],
        peer: PeerInfo,
        verified_at: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.record_peer_evidence(info_hash, peer, verified_at, true)
            .await
    }

    async fn record_peer_evidence(
        &self,
        info_hash: [u8; 20],
        peer: PeerInfo,
        observed_at: u64,
        verified: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut writing = false;
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            // Waiting for this lock is cancellable. Once held, a separate task keeps
            // it through rename even if the save operation's deadline expires.
            // Otherwise a late filesystem rename could overwrite a newer merge.
            let guard = peer_cache_write_lock(info_hash).lock_owned().await;
            writing = true;
            let data_path = self.data_path.to_owned();
            tokio::spawn(async move {
                let manager = CacheStore::new(&data_path);
                let _guard = guard;
                let mut peers = manager
                    .load_peers_unlocked(info_hash)
                    .await
                    .map_err(|error| error.to_string())?;
                peers.push(CachedPeer {
                    peer,
                    source: PeerSource::SuccessfulConnection,
                    last_successful_at: (!verified).then_some(observed_at),
                    last_verified_at: verified.then_some(observed_at),
                });
                manager
                    .save_peers_unlocked(info_hash, &peers)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok::<(), String>(())
            })
            .await?
            .map_err(std::io::Error::other)?;
            Ok::<(), Box<dyn std::error::Error>>(())
        })
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "successful peer cache save exceeded one second (stage={})",
                    if writing { "write" } else { "lock_wait" }
                ),
            )
        })?
    }

    pub(super) fn normalize_cached_peers(
        peers: Vec<CachedPeer>,
    ) -> Result<Vec<CachedPeer>, Box<dyn std::error::Error>> {
        let mut unique = Vec::<CachedPeer>::new();
        let mut indices = HashMap::<(IpAddr, u16), usize>::new();
        for cached in peers {
            if cached.peer.port == 0 {
                return Err("cached peer port must be positive".into());
            }
            let ip: IpAddr = cached
                .peer
                .ip
                .parse()
                .map_err(|_| "cached peer IP address is invalid")?;
            let key = (ip, cached.peer.port);
            if let Some(index) = indices.get(&key).copied() {
                let existing = &mut unique[index];
                if existing.peer.peer_id.is_none() {
                    existing.peer.peer_id = cached.peer.peer_id;
                }
                existing.last_successful_at =
                    existing.last_successful_at.max(cached.last_successful_at);
                existing.last_verified_at = existing.last_verified_at.max(cached.last_verified_at);
            } else {
                indices.insert(key, unique.len());
                unique.push(cached);
            }
        }
        let capacity = crate::peer::candidates::MAX_PEER_CANDIDATES;
        unique.sort_by_key(|p| std::cmp::Reverse(p.last_verified_at));
        unique.truncate(capacity);
        Ok(unique)
    }

    pub(super) async fn load_metadata(
        &self,
        info_hash: [u8; 20],
    ) -> Result<Option<Vec<u8>>, Box<dyn std::error::Error>> {
        let path = self.metadata_path(info_hash);
        cleanup_legacy_temporary(&path.with_extension("metadata.tmp")).await?;
        let metadata = match tokio::fs::read(path).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        Self::verify_metadata(&metadata, info_hash)?;
        Ok(Some(metadata))
    }

    pub(super) async fn save_metadata(
        &self,
        info_hash: [u8; 20],
        metadata: &[u8],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        Self::verify_metadata(metadata, info_hash)?;
        let path = self.metadata_path(info_hash);
        let state_directory = path
            .parent()
            .ok_or("metadata cache path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;

        write_owner_only_atomic(&path, metadata).await?;
        Ok(path)
    }

    fn verify_metadata(
        metadata: &[u8],
        expected_info_hash: [u8; 20],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let actual_info_hash: [u8; 20] = Sha1::digest(metadata).into();
        if actual_info_hash != expected_info_hash {
            return Err("cached metadata does not match the expected info hash".into());
        }
        Ok(())
    }
}
