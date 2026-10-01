mod sweep;
use std::error::Error;
use std::time::Duration;

use crate::dht::lookup::GetPeersResult;
use crate::dht::runtime::DhtRuntimeHandle;
use crate::file_manager::{CachedPeer, PeerSource, RuntimeDataManager};
use crate::magnet::{MagnetLink, MagnetTrackerAnnounce, is_usable_magnet_peer};
use crate::metainfo::Metainfo;
use crate::peer::session::{
    download_hybrid_metadata_from_candidates_with_connector,
    download_metadata_from_candidates_with_connector,
};
use crate::peer::transport::OutboundPeerConnector;
use crate::tracker::response::{PeerInfo, TrackerResponse};
use crate::tracker::tracker_manager::{TrackerHttpClient, TrackerManager};

/// A bounded traversal slice ended while its durable sweep still has work.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum MetadataContinuation {
    UnfinishedCandidates,
    ActivePeers,
    ActiveTracker,
}

impl std::fmt::Display for MetadataContinuation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::UnfinishedCandidates => {
                "metadata traversal round expired; unfinished candidates retained"
            }
            Self::ActivePeers => "metadata traversal round expired; active peers retained",
            Self::ActiveTracker => "metadata traversal round expired; active tracker retained",
        })
    }
}
impl Error for MetadataContinuation {}

#[derive(Debug)]
pub struct MagnetBootstrapResult {
    pub metainfo: Metainfo,
    /// 已通过 magnet info hash 校验的原始 bencode `info` 字典。
    ///
    /// 不能用解析后的 `MetainfoContent` 重新编码来替代这些字节，否则历史
    /// torrent 的非规范 key 顺序可能导致不同的 SHA-1。
    pub raw_info: Vec<u8>,
    pub peer_candidates: Vec<PeerInfo>,
    pub tracker_announce: Option<MagnetTrackerAnnounce>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MagnetDhtDiscovery {
    pub peer_candidates: Vec<PeerInfo>,
    pub lookup: GetPeersResult,
}

fn retain_unique_usable_metadata_peers(peers: &mut Vec<PeerInfo>) {
    let candidate_count_before_filter = peers.len();
    peers.retain(is_usable_magnet_peer);
    let rejected_candidate_count = candidate_count_before_filter - peers.len();
    if rejected_candidate_count > 0 {
        tracing::debug!(
            rejected_candidate_count,
            "ignored non-connectable magnet metadata peer endpoints"
        );
    }
    let mut seen = std::collections::HashSet::new();
    peers.retain(|peer| seen.insert((peer.ip.clone(), peer.port)));
}

async fn load_cached_peer_state(
    magnet: &MagnetLink,
    file_manager: &RuntimeDataManager,
) -> Result<(Vec<CachedPeer>, Vec<PeerInfo>), Box<dyn Error>> {
    let mut cached_peers = file_manager.load_peers(magnet.info_hash).await?;
    let original_cached_count = cached_peers.len();
    cached_peers.retain(|cached| is_usable_magnet_peer(&cached.peer));
    let mut persisted_endpoints = std::collections::HashSet::new();
    cached_peers
        .retain(|cached| persisted_endpoints.insert((cached.peer.ip.clone(), cached.peer.port)));
    if cached_peers.len() != original_cached_count {
        file_manager
            .save_peers(magnet.info_hash, &cached_peers)
            .await?;
    }
    let mut cached_candidates = cached_peers
        .iter()
        .map(|cached| {
            let mut candidate = cached.peer.clone();
            // A peer ID observed by an earlier connection is useful history, but it is
            // not an identity promise for a future process at the same endpoint.
            candidate.peer_id = None;
            candidate
        })
        .collect::<Vec<_>>();
    retain_unique_usable_metadata_peers(&mut cached_candidates);
    Ok((cached_peers, cached_candidates))
}

/// DHT-derived cache entries are continuation hints, not a new private source.
pub(crate) fn metadata_allows_public_discovery(magnet: &MagnetLink, cached: &[CachedPeer]) -> bool {
    magnet.trackers.is_empty()
        && magnet.peers.is_empty()
        && cached
            .iter()
            .filter(|p| is_usable_magnet_peer(&p.peer))
            .all(|p| p.source == PeerSource::Dht)
}

fn tracker_failure_has_fallback(
    magnet: &MagnetLink,
    cached_candidates: &[PeerInfo],
    dht_discovery: Option<&MagnetDhtDiscovery>,
    dht_candidates_are_privacy_safe: bool,
) -> bool {
    !magnet.peers.is_empty()
        || !cached_candidates.is_empty()
        || (dht_candidates_are_privacy_safe
            && dht_discovery.is_some_and(|discovery| {
                discovery.peer_candidates.iter().any(is_usable_magnet_peer)
            }))
}

pub async fn load_cached_magnet_bootstrap(
    magnet: &MagnetLink,
    file_manager: &RuntimeDataManager,
) -> Result<Option<MagnetBootstrapResult>, Box<dyn Error>> {
    let Some(raw_info) = file_manager
        .load_metadata(magnet.info_hash)
        .await
        .map_err(|error| std::io::Error::other(error.to_string()))?
    else {
        return Ok(None);
    };
    let metainfo = magnet.metainfo_from_metadata(&raw_info)?;
    let (_, mut peer_candidates) = load_cached_peer_state(magnet, file_manager).await?;
    peer_candidates.extend(magnet.peer_candidates(&[]));
    retain_unique_usable_metadata_peers(&mut peer_candidates);
    tracing::info!(
        info_hash = %hex::encode(magnet.info_hash),
        "using cached magnet metadata before network discovery"
    );
    Ok(Some(MagnetBootstrapResult {
        metainfo,
        raw_info,
        peer_candidates,
        tracker_announce: None,
    }))
}

/// Compatibility helper for callers that may only bypass tracker gating after
/// proving cached metadata is public.
pub async fn bootstrap_cached_public_magnet(
    magnet: &MagnetLink,
    file_manager: &RuntimeDataManager,
) -> Result<Option<MagnetBootstrapResult>, Box<dyn Error>> {
    Ok(load_cached_magnet_bootstrap(magnet, file_manager)
        .await?
        .filter(|bootstrap| !bootstrap.metainfo.private))
}

impl MagnetDhtDiscovery {
    pub fn from_lookup(lookup: GetPeersResult) -> Self {
        let peer_candidates = lookup
            .peers
            .iter()
            .map(|peer| PeerInfo {
                peer_id: None,
                ip: peer.ip().to_string(),
                port: peer.port(),
            })
            .chain(lookup.peers6.iter().map(|peer| PeerInfo {
                peer_id: None,
                ip: peer.ip().to_string(),
                port: peer.port(),
            }))
            .collect();
        Self {
            peer_candidates,
            lookup,
        }
    }
}

pub async fn discover_magnet_peers_from_dht(
    magnet: &MagnetLink,
    runtime: &DhtRuntimeHandle,
) -> Result<MagnetDhtDiscovery, String> {
    let (lookup4, lookup6) = tokio::join!(
        runtime.discover(magnet.info_hash),
        runtime.discover6(magnet.info_hash)
    );
    let lookup =
        crate::dht::lookup::merge_get_peers_results(magnet.info_hash, [lookup4?, lookup6?]);
    Ok(MagnetDhtDiscovery::from_lookup(lookup))
}

#[allow(clippy::too_many_arguments)]
pub async fn bootstrap_magnet<C: TrackerHttpClient>(
    magnet: &MagnetLink,
    tracker_manager: &TrackerManager<C>,
    file_manager: &RuntimeDataManager,
    local_peer_id: [u8; 20],
    listener_port: u16,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<MagnetBootstrapResult, Box<dyn Error>> {
    let connector = OutboundPeerConnector::tcp_only();
    bootstrap_magnet_with_connector(
        magnet,
        tracker_manager,
        file_manager,
        &connector,
        local_peer_id,
        listener_port,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn bootstrap_magnet_with_connector<C: TrackerHttpClient>(
    magnet: &MagnetLink,
    tracker_manager: &TrackerManager<C>,
    file_manager: &RuntimeDataManager,
    connector: &OutboundPeerConnector,
    local_peer_id: [u8; 20],
    listener_port: u16,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<MagnetBootstrapResult, Box<dyn Error>> {
    bootstrap_magnet_with_dht_and_connector(
        magnet,
        tracker_manager,
        file_manager,
        connector,
        None,
        None,
        local_peer_id,
        listener_port,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn bootstrap_magnet_with_dht<C: TrackerHttpClient>(
    magnet: &MagnetLink,
    tracker_manager: &TrackerManager<C>,
    file_manager: &RuntimeDataManager,
    dht_discovery: Option<&MagnetDhtDiscovery>,
    hybrid_v2_wire_info_hash: Option<[u8; 20]>,
    local_peer_id: [u8; 20],
    listener_port: u16,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<MagnetBootstrapResult, Box<dyn Error>> {
    let connector = OutboundPeerConnector::tcp_only();
    bootstrap_magnet_with_dht_and_connector(
        magnet,
        tracker_manager,
        file_manager,
        &connector,
        dht_discovery,
        hybrid_v2_wire_info_hash,
        local_peer_id,
        listener_port,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn bootstrap_magnet_with_dht_and_connector<C: TrackerHttpClient>(
    magnet: &MagnetLink,
    tracker_manager: &TrackerManager<C>,
    file_manager: &RuntimeDataManager,
    connector: &OutboundPeerConnector,
    dht_discovery: Option<&MagnetDhtDiscovery>,
    hybrid_v2_wire_info_hash: Option<[u8; 20]>,
    local_peer_id: [u8; 20],
    listener_port: u16,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<MagnetBootstrapResult, Box<dyn Error>> {
    bootstrap_magnet_with_public_trackers(
        magnet,
        tracker_manager,
        file_manager,
        connector,
        dht_discovery,
        hybrid_v2_wire_info_hash,
        local_peer_id,
        listener_port,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        &[],
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn bootstrap_magnet_with_public_trackers<C: TrackerHttpClient>(
    magnet: &MagnetLink,
    tracker_manager: &TrackerManager<C>,
    file_manager: &RuntimeDataManager,
    connector: &OutboundPeerConnector,
    dht_discovery: Option<&MagnetDhtDiscovery>,
    hybrid_v2_wire_info_hash: Option<[u8; 20]>,
    local_peer_id: [u8; 20],
    listener_port: u16,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    public_trackers: &[String],
) -> Result<MagnetBootstrapResult, Box<dyn Error>> {
    // Check metadata before any tracker request. The torrent runner also uses the
    // public-cache helper before starting DHT, while private metadata deliberately
    // stays on the tracker-gated path below.
    let cached_metadata = file_manager
        .load_metadata(magnet.info_hash)
        .await
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    let (mut cached_peers, cached_candidates) =
        load_cached_peer_state(magnet, file_manager).await?;
    let cached_metainfo = cached_metadata
        .as_deref()
        .map(|raw_info| magnet.metainfo_from_metadata(raw_info))
        .transpose()?;
    if cached_metainfo.as_ref().is_some_and(|m| m.private)
        && magnet.trackers.is_empty()
        && !public_trackers.is_empty()
    {
        return Err(
            "private metadata requires an explicit tracker; public discovery stopped".into(),
        );
    }
    let dht_can_supply_candidates = match cached_metainfo.as_ref() {
        Some(metainfo) => !metainfo.private,
        None => metadata_allows_public_discovery(magnet, &cached_peers),
    };
    // Before the signed metadata reveals BEP 27's `private` flag, DHT is safe
    // when no non-DHT source was supplied; DHT cache keeps that provenance. Callers may
    // pass an already-computed DHT result, so enforce the boundary here too.
    let dht_discovery = dht_discovery.filter(|_| dht_can_supply_candidates);
    if cached_metadata.is_none() {
        let mut initial = magnet.peer_candidates(&[]);
        initial.extend(cached_candidates.clone());
        if let Some(discovery) = dht_discovery {
            initial.extend(discovery.peer_candidates.clone());
        }
        retain_unique_usable_metadata_peers(&mut initial);
        let mut discovery_magnet = magnet.clone();
        let using_public_trackers =
            metadata_allows_public_discovery(magnet, &cached_peers) && !public_trackers.is_empty();
        if using_public_trackers {
            discovery_magnet.trackers = public_trackers.to_vec();
        }
        tracker_manager.telemetry().configure(
            &discovery_magnet.tracker_tiers(),
            &if using_public_trackers {
                public_trackers.iter().cloned().collect()
            } else {
                Default::default()
            },
        );
        tracing::info!(info_hash = %hex::encode(magnet.info_hash),
            public_tracker_count = if using_public_trackers { public_trackers.len() } else { 0 },
            cached_peer_count = cached_candidates.len(),
            dht_peer_count = dht_discovery.map_or(0, |d| d.peer_candidates.len()),
            "metadata discovery sources prepared");
        return bootstrap_metadata_sweep(
            &discovery_magnet,
            tracker_manager,
            file_manager,
            connector,
            initial,
            hybrid_v2_wire_info_hash,
            local_peer_id,
            listener_port,
            max_message_length,
            connection_timeout,
            handshake_timeout,
            message_timeout,
            using_public_trackers,
        )
        .await;
    }
    let mut tracker_announce = if magnet.tracker_tiers().is_empty() {
        None
    } else {
        match magnet
            .announce_trackers(tracker_manager, local_peer_id, listener_port)
            .await
        {
            Ok(announce) => Some(announce),
            Err(error)
                if tracker_failure_has_fallback(
                    magnet,
                    &cached_candidates,
                    dht_discovery,
                    dht_can_supply_candidates,
                ) =>
            {
                tracing::warn!(%error, "magnet tracker announce failed; trying cached or explicit peers");
                None
            }
            Err(error) => return Err(error),
        }
    };
    let mut tracker_peers = match tracker_announce.as_ref().map(|announce| &announce.response) {
        Some(TrackerResponse::Success(success)) => success.peers.clone(),
        _ => Vec::new(),
    };
    retain_unique_usable_metadata_peers(&mut tracker_peers);
    let mut peer_candidates = cached_candidates;
    peer_candidates.extend(magnet.peer_candidates(&tracker_peers));
    if let Some(discovery) = dht_discovery {
        peer_candidates.extend(discovery.peer_candidates.iter().cloned());
    }
    retain_unique_usable_metadata_peers(&mut peer_candidates);
    cached_peers.extend(
        tracker_peers
            .iter()
            .filter(|peer| peer.ip.parse::<std::net::IpAddr>().is_ok())
            .cloned()
            .map(|peer| CachedPeer {
                peer,
                source: PeerSource::Tracker,
                last_successful_at: None,
                last_verified_at: None,
            }),
    );
    if let Some(discovery) = dht_discovery {
        cached_peers.extend(
            discovery
                .peer_candidates
                .iter()
                .cloned()
                .map(|peer| CachedPeer {
                    peer,
                    source: PeerSource::Dht,
                    last_successful_at: None,
                    last_verified_at: None,
                }),
        );
    }
    cached_peers.extend(
        magnet
            .peers
            .iter()
            .filter(|peer| peer.host.parse::<std::net::IpAddr>().is_ok())
            .map(|peer| CachedPeer {
                peer: PeerInfo {
                    peer_id: None,
                    ip: peer.host.clone(),
                    port: peer.port,
                },
                source: PeerSource::Explicit,
                last_successful_at: None,
                last_verified_at: None,
            }),
    );
    cached_peers.retain(|cached| is_usable_magnet_peer(&cached.peer));
    file_manager
        .save_peers(magnet.info_hash, &cached_peers)
        .await?;
    let raw_info = match cached_metadata {
        Some(raw_info) => {
            tracing::info!(
                info_hash = %hex::encode(magnet.info_hash),
                "using cached magnet metadata"
            );
            raw_info
        }
        None => unreachable!("uncached metadata is handled by persistent traversal"),
    };
    let metainfo = match cached_metainfo {
        Some(metainfo) => metainfo,
        None => magnet.metainfo_from_metadata(&raw_info)?,
    };
    if metainfo.private {
        peer_candidates.clone_from(&tracker_peers);
        cached_peers = tracker_peers
            .iter()
            .filter(|peer| peer.ip.parse::<std::net::IpAddr>().is_ok())
            .cloned()
            .map(|peer| CachedPeer {
                peer,
                source: PeerSource::Tracker,
                last_successful_at: None,
                last_verified_at: None,
            })
            .collect();
        file_manager
            .save_peers(magnet.info_hash, &cached_peers)
            .await?;
    }
    if !metainfo.private {
        // Keep newly discovered fallback endpoints for a subsequent restart too.
        cached_peers.extend(
            tracker_peers
                .iter()
                .filter(|p| p.ip.parse::<std::net::IpAddr>().is_ok())
                .cloned()
                .map(|peer| CachedPeer {
                    peer,
                    source: PeerSource::Tracker,
                    last_successful_at: None,
                    last_verified_at: None,
                }),
        );
        let mut seen = std::collections::HashSet::new();
        cached_peers.retain(|cached| seen.insert((cached.peer.ip.clone(), cached.peer.port)));
        cached_peers.truncate(4096);
        file_manager
            .save_peers(magnet.info_hash, &cached_peers)
            .await?;
    }
    if let Some(TrackerResponse::Success(success)) = tracker_announce
        .as_mut()
        .map(|announce| &mut announce.response)
    {
        success.peers = if metainfo.private {
            tracker_peers
        } else {
            peer_candidates.clone()
        };
    }

    Ok(MagnetBootstrapResult {
        metainfo,
        raw_info,
        peer_candidates,
        tracker_announce,
    })
}

#[allow(clippy::too_many_arguments)]
async fn bootstrap_metadata_sweep<C: TrackerHttpClient>(
    magnet: &MagnetLink,
    manager: &TrackerManager<C>,
    files: &RuntimeDataManager,
    connector: &OutboundPeerConnector,
    initial: Vec<PeerInfo>,
    hybrid: Option<[u8; 20]>,
    peer_id: [u8; 20],
    port: u16,
    max_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    using_public_trackers: bool,
) -> Result<MagnetBootstrapResult, Box<dyn Error>> {
    let trackers = magnet.tracker_tiers().into_iter().flatten().collect();
    let store = sweep::Sweep::open(
        files
            .metadata_path(magnet.info_hash)
            .with_extension("metadata-sweep.sqlite"),
        trackers,
        initial,
        serde_json::to_string(&(
            magnet.trackers.clone(),
            magnet
                .peers
                .iter()
                .map(|p| format!("{}:{}", p.host, p.port))
                .collect::<Vec<_>>(),
        ))?,
    )
    .await?;
    let priority_cache = files.load_peers(magnet.info_hash).await?;
    let suppliers = priority_cache
        .into_iter()
        .filter(|p| p.last_verified_at.is_some())
        .map(|p| (p.peer.ip, p.peer.port))
        .collect();
    store
        .configure_priorities(
            magnet
                .peers
                .iter()
                .map(|p| (p.host.clone(), p.port))
                .collect(),
            suppliers,
        )
        .await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut announce: Option<MagnetTrackerAnnounce> = None;
    use futures_util::{StreamExt, stream::FuturesUnordered};
    let mut jobs = FuturesUnordered::new();
    let mut tracker_jobs = FuturesUnordered::new();
    let mut in_flight = std::collections::HashSet::new();
    let mut priority_turn = 0;
    loop {
        if tokio::time::Instant::now() >= deadline {
            return Err(MetadataContinuation::UnfinishedCandidates.into());
        }
        // Claims are local to this invocation. Dropping any unfinished future leaves
        // its durable cursor pending, including a peer newly discovered by a Tracker.
        let batch = store
            .available_peers(
                in_flight.iter().copied().collect(),
                8 - jobs.len(),
                priority_turn,
            )
            .await?;
        if !batch.is_empty() {
            crate::pipeline_timing::event(
                magnet.info_hash,
                "candidates_ready",
                None,
                batch.len() as u64,
            );
        }
        for (id, peer, origin) in batch {
            in_flight.insert(id);
            priority_turn = 1 - priority_turn;
            jobs.push(async move {
                let timing =
                    crate::pipeline_timing::StageTimer::start(magnet.info_hash, "metadata_fetch");
                let attempt = async {
                    match hybrid {
                        Some(v2) => {
                            download_hybrid_metadata_from_candidates_with_connector(
                                connector,
                                std::slice::from_ref(&peer),
                                magnet.info_hash,
                                v2,
                                peer_id,
                                max_length,
                                connection_timeout,
                                handshake_timeout,
                                message_timeout,
                            )
                            .await
                        }
                        None => {
                            download_metadata_from_candidates_with_connector(
                                connector,
                                std::slice::from_ref(&peer),
                                magnet.info_hash,
                                peer_id,
                                max_length,
                                connection_timeout,
                                handshake_timeout,
                                message_timeout,
                            )
                            .await
                        }
                    }
                    .map_err(|e| e.to_string())
                };
                let result = tokio::time::timeout(Duration::from_secs(20), attempt)
                    .await
                    .unwrap_or_else(|_| Err("metadata peer attempt exceeded 20 seconds".into()));
                timing.finish(result.is_ok());
                (id, peer, origin, result)
            });
        }
        if tracker_jobs.is_empty()
            && let Some((id, url)) = store.tracker().await?
        {
            let mut one = magnet.clone();
            one.trackers = vec![url.clone()];
            tracker_jobs.push(async move {
                let result = one
                    .announce_trackers(manager, peer_id, port)
                    .await
                    .map_err(|e| e.to_string());
                (id, url, result)
            });
        }
        if jobs.is_empty() && tracker_jobs.is_empty() {
            store.complete().await?;
            return Err(
                "all metadata trackers and peers exhausted; next retry starts a new traversal"
                    .into(),
            );
        }
        let expired = if jobs.is_empty() {
            MetadataContinuation::ActiveTracker
        } else {
            MetadataContinuation::ActivePeers
        };
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => {
                return Err(expired.into());
            }
            Some((id, url, result)) = tracker_jobs.next(), if !tracker_jobs.is_empty() => {
                // Keep the work branches fair, but never advance a cursor after
                // the overall deadline even when a local timeout is also ready.
                if tokio::time::Instant::now() >= deadline {
                    return Err(expired.into());
                }
                match result {
                    Ok(next) => {
                        let mut peers = match &next.response {
                            TrackerResponse::Success(s) => s.peers.clone(),
                            _ => vec![],
                        };
                        retain_unique_usable_metadata_peers(&mut peers);
                        let selected = next.selected_tracker.clone();
                        // The manager registry already owns Started cleanup. Keep the
                        // successful handoff inventory before awaiting the durable cursor.
                        merge_sweep_announce(&mut announce, next, magnet);
                        store.finish_tracker(id, selected, peers).await?;
                    }
                    Err(error) => {
                        store.finish_tracker(id, url, vec![]).await?;
                        tracing::debug!(%error,"metadata traversal tracker failed");
                    }
                }
            }
            Some((id, peer, origin, result)) = jobs.next(), if !jobs.is_empty() => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(expired.into());
                }
                in_flight.remove(&id);
                match result {
                    Err(error) => {
                        store.finish_peer(id).await?;
                        tracing::debug!(info_hash=%hex::encode(magnet.info_hash),peer_ip=%peer.ip,peer_port=peer.port,%error,"metadata traversal peer failed");
                    }
                    Ok(raw_info) => {
                        let metainfo = magnet.metainfo_from_metadata(&raw_info)?;
                        if metainfo.private && using_public_trackers {
                            // Preserve the verified private flag so retries cannot announce
                            // to the public fallback again. An explicit tracker is required.
                            let timing = crate::pipeline_timing::StageTimer::start(magnet.info_hash, "metadata_persist");
                            let saved = files.save_metadata(magnet.info_hash, &raw_info).await;
                            timing.finish(saved.is_ok());
                            saved?;
                            return Err("private metadata requires an explicit tracker; public discovery stopped".into());
                        }
                        let source = if origin.is_some() || metainfo.private {
                            PeerSource::Tracker
                        } else if magnet
                            .peers
                            .iter()
                            .any(|p| p.host == peer.ip && p.port == peer.port)
                        {
                            PeerSource::Explicit
                        } else if magnet.trackers.is_empty() {
                            PeerSource::Dht
                        } else {
                            PeerSource::SuccessfulConnection
                        };
                        // Publish the public supplier before metadata: a cancelled or
                        // failed Tracker handoff must not leave a metadata-only cache.
                        // Metadata supply is not evidence of verified payload supply.
                        {
                        let timing = crate::pipeline_timing::StageTimer::start(magnet.info_hash, "metadata_persist");
                        let saved = async {
                        if !metainfo.private && peer.ip.parse::<std::net::IpAddr>().is_ok() {
                            files
                                .save_metadata_supplier(
                                    magnet.info_hash,
                                    CachedPeer {
                                        peer: peer.clone(),
                                        source,
                                        last_successful_at: None,
                                        last_verified_at: None,
                                    },
                                )
                                .await?;
                        }
                        files.save_metadata(magnet.info_hash, &raw_info).await
                        }.await;
                        timing.finish(saved.is_ok());
                        saved?;
                        }
                        store.supplied(id).await?;
                        // A resumed peer may refer to a tracker announced by an earlier invocation.
                        // Re-establish this invocation's lifecycle before handing off.
                        if let Some(origin) = origin {
                            if announce
                                .as_ref()
                                .is_none_or(|a| a.selected_tracker != origin)
                            {
                                let mut one = magnet.clone();
                                one.trackers = vec![origin];
                                let next = tokio::time::timeout_at(
                                    deadline,
                                    one.announce_trackers(manager, peer_id, port),
                                )
                                .await
                                .map_err(|_| "metadata traversal tracker handoff expired")??;
                                merge_sweep_announce(&mut announce, next, magnet);
                            }
                        } else if metainfo.private && !magnet.trackers.is_empty() {
                            let next = tokio::time::timeout_at(
                                deadline,
                                magnet.announce_trackers(manager, peer_id, port),
                            )
                            .await
                            .map_err(|_| "private metadata tracker handoff expired")??;
                            merge_sweep_announce(&mut announce, next, magnet);
                        }
                        let candidates = if metainfo.private {
                            match announce.as_ref().map(|a| &a.response) {
                                Some(TrackerResponse::Success(s)) => s.peers.clone(),
                                _ => Vec::new(),
                            }
                        } else {
                            vec![peer.clone()]
                        };
                        if metainfo.private {
                            let mut cached = Vec::<CachedPeer>::new();
                            for p in &candidates {
                                if p.ip.parse::<std::net::IpAddr>().is_ok()
                                    && !cached
                                        .iter()
                                        .any(|c| c.peer.ip == p.ip && c.peer.port == p.port)
                                {
                                    cached.insert(
                                        0,
                                        CachedPeer {
                                            peer: p.clone(),
                                            source,
                                            last_successful_at: None,
                                            last_verified_at: None,
                                        },
                                    );
                                }
                            }
                            cached.truncate(4096);
                            files.save_peers(magnet.info_hash, &cached).await?;
                        }
                        return Ok(MagnetBootstrapResult {
                            metainfo,
                            raw_info,
                            peer_candidates: candidates,
                            tracker_announce: announce,
                        });
                    }
                }
            }
        }
    }
}

fn merge_sweep_announce(
    current: &mut Option<MagnetTrackerAnnounce>,
    mut next: MagnetTrackerAnnounce,
    magnet: &MagnetLink,
) {
    if let Some(previous) = current.take() {
        next.started_trackers.extend(previous.started_trackers);
    }
    next.tracker_tiers = magnet.tracker_tiers();
    for tier in &mut next.tracker_tiers {
        if let Some(index) = tier.iter().position(|t| t == &next.selected_tracker) {
            let url = tier.remove(index);
            tier.insert(0, url);
            break;
        }
    }
    *current = Some(next);
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

    use sha1::{Digest, Sha1};
    use tokio::net::{TcpListener, UdpSocket};
    use url::Url;

    use super::*;
    #[tokio::test]
    async fn public_supplier_survives_failed_tracker_handoff() {
        supplier_handoff_fixture(false, false, false).await;
    }

    #[tokio::test]
    async fn public_supplier_survives_cancelled_tracker_handoff() {
        supplier_handoff_fixture(false, true, false).await;
    }

    #[tokio::test]
    async fn private_supplier_is_not_cached_before_tracker_handoff() {
        supplier_handoff_fixture(true, true, false).await;
    }

    #[tokio::test]
    async fn supplier_cache_failure_does_not_publish_metadata() {
        supplier_handoff_fixture(false, false, true).await;
    }

    async fn supplier_handoff_fixture(private: bool, cancel: bool, cache_error: bool) {
        use crate::peer::{
            extension::ExtendedHandshake, handshake::Handshake, message::PeerMessage,
            metadata::MetadataMessage,
        };
        use std::{collections::BTreeMap, sync::Arc};
        struct HandoffClient {
            entered: Arc<tokio::sync::Notify>,
            cancel: bool,
        }
        impl TrackerHttpClient for HandoffClient {
            async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
                self.entered.notify_one();
                if self.cancel {
                    std::future::pending::<()>().await;
                }
                Err("fixture handoff failed".into())
            }
        }
        let raw = if private {
            b"d6:lengthi3e4:name5:hello12:piece lengthi3e6:pieces20:123456789012345678907:privatei1ee".to_vec()
        } else {
            b"d6:lengthi3e4:name5:hello12:piece lengthi3e6:pieces20:12345678901234567890e".to_vec()
        };
        let hash = Sha1::digest(&raw).into();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = PeerInfo {
            ip: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
            peer_id: None,
        };
        let temp = tempfile::tempdir().unwrap();
        let files = RuntimeDataManager::new(
            temp.path()
                .join("files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let cache_failure_path = files.peers_path(hash);
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            Handshake::read_from(&mut stream).await.unwrap();
            let mut h = Handshake {
                reserved: [0; 8],
                info_hash: hash,
                peer_id: [8; 20],
            };
            h.enable_extension_protocol();
            h.write_to(&mut stream).await.unwrap();
            PeerMessage::read_from(&mut stream, 4096).await.unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(raw.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 4096).await.unwrap(),
                MetadataMessage::Request { piece: 0 }.encode(7)
            );
            if cache_error {
                std::fs::create_dir(cache_failure_path).unwrap();
            }
            MetadataMessage::Data {
                piece: 0,
                total_size: raw.len() as u64,
                block: raw,
            }
            .encode(1)
            .write_to(&mut stream)
            .await
            .unwrap();
        });
        if !private && !cache_error {
            let old = (1..=4096)
                .map(|port| CachedPeer {
                    peer: PeerInfo {
                        ip: "127.0.0.2".into(),
                        port,
                        peer_id: None,
                    },
                    source: PeerSource::Dht,
                    last_successful_at: None,
                    last_verified_at: (port == 1).then_some(9),
                })
                .collect::<Vec<_>>();
            files.save_peers(hash, &old).await.unwrap();
        }
        let mut magnet =
            MagnetLink::parse(&format!("magnet:?xt=urn:btih:{}", hex::encode(hash))).unwrap();
        let origin = "http://handoff.example/announce".to_string();
        magnet.trackers = vec![origin.clone()];
        // Simulate a peer obtained from a Tracker in a previous invocation.
        let scope =
            serde_json::to_string(&(magnet.trackers.clone(), Vec::<String>::new())).unwrap();
        let store = sweep::Sweep::open(
            files
                .metadata_path(hash)
                .with_extension("metadata-sweep.sqlite"),
            vec![origin.clone()],
            vec![],
            scope,
        )
        .await
        .unwrap();
        let (id, _) = store.tracker().await.unwrap().unwrap();
        store
            .finish_tracker(id, origin, vec![peer.clone()])
            .await
            .unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let manager = TrackerManager::with_client(HandoffClient {
            entered: entered.clone(),
            cancel,
        });
        let connector = OutboundPeerConnector::tcp_only();
        let mut run = Box::pin(bootstrap_metadata_sweep(
            &magnet,
            &manager,
            &files,
            &connector,
            vec![],
            None,
            [3; 20],
            6881,
            4096,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            false,
        ));
        if cache_error {
            assert!(run.await.is_err());
            server.await.unwrap();
            assert!(files.load_metadata(hash).await.unwrap().is_none());
            return;
        }
        if cancel {
            tokio::select! {
                _ = entered.notified() => {},
                result = &mut run => panic!("handoff should still be pending: {:?}",result.err()),
                _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("fixture did not reach handoff"),
            }
            drop(run);
        } else {
            assert!(run.await.is_err());
        }
        server.await.unwrap();
        assert!(files.load_metadata(hash).await.unwrap().is_some());
        let cached = files.load_peers(hash).await.unwrap();
        if private {
            assert!(cached.is_empty());
        } else {
            assert!(
                cached
                    .iter()
                    .any(|p| p.peer.ip == peer.ip && p.peer.port == peer.port),
                "verified public supplier lost at Tracker handoff"
            );
            assert!(
                cached
                    .iter()
                    .filter(|p| p.peer.ip == peer.ip && p.peer.port == peer.port)
                    .all(|p| p.last_verified_at.is_none()),
                "metadata is not verified payload supply"
            );
            assert_eq!(cached.len(), 4096);
            assert!(cached.iter().any(|p| p.peer.ip == "127.0.0.2"
                && p.peer.port == 1
                && p.last_verified_at == Some(9)));
            let restored = load_cached_magnet_bootstrap(&magnet, &files)
                .await
                .unwrap()
                .unwrap();
            assert!(
                restored
                    .peer_candidates
                    .iter()
                    .any(|p| p.ip == peer.ip && p.port == peer.port)
            );
        }
    }

    struct UnusedTrackerClient;

    impl TrackerHttpClient for UnusedTrackerClient {
        async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            Err("tracker should not be called".into())
        }
    }

    struct FailingRecordingTrackerClient {
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TrackerHttpClient for FailingRecordingTrackerClient {
        async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err("tracker transport timed out".into())
        }
    }

    struct StaticTrackerClient {
        response: Vec<u8>,
    }

    impl TrackerHttpClient for StaticTrackerClient {
        async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            Ok(self.response.clone())
        }
    }

    #[test]
    fn dht_cache_keeps_metadata_discovery_open_but_other_sources_do_not() {
        let mut magnet =
            MagnetLink::parse("magnet:?xt=urn:btih:213bb2d74ba2ccd0424eb2a35436a1548c49176a")
                .unwrap();
        let mut cached = vec![CachedPeer {
            peer: PeerInfo {
                ip: "127.0.0.1".into(),
                port: 6881,
                peer_id: None,
            },
            source: PeerSource::Dht,
            last_successful_at: None,
            last_verified_at: None,
        }];
        assert!(metadata_allows_public_discovery(&magnet, &cached));
        for source in [
            PeerSource::Tracker,
            PeerSource::Explicit,
            PeerSource::SuccessfulConnection,
        ] {
            cached[0].source = source;
            assert!(!metadata_allows_public_discovery(&magnet, &cached));
        }
        cached[0].source = PeerSource::Dht;
        magnet
            .trackers
            .push("https://private.example/announce".into());
        assert!(!metadata_allows_public_discovery(&magnet, &cached));
        magnet.trackers.clear();
        magnet.peers.push(crate::magnet::MagnetPeer {
            host: "127.0.0.1".into(),
            port: 6881,
        });
        assert!(!metadata_allows_public_discovery(&magnet, &cached));
    }

    #[tokio::test]
    async fn failed_first_tracker_peers_continue_to_later_tracker() {
        metadata_discovery_fixture(0).await;
    }

    #[tokio::test]
    async fn public_trackers_supply_metadata_before_it_is_known() {
        metadata_discovery_fixture(1).await;
    }

    #[tokio::test]
    async fn public_fallback_stops_when_metadata_reveals_private() {
        metadata_discovery_fixture(2).await;
    }

    #[tokio::test]
    async fn dht_discovery_adds_new_peer_despite_failed_dht_cache() {
        metadata_discovery_fixture(3).await;
    }

    async fn metadata_discovery_fixture(mode: u8) {
        use crate::peer::{
            extension::ExtendedHandshake, handshake::Handshake, message::PeerMessage,
            metadata::MetadataMessage,
        };
        use std::collections::BTreeMap;
        struct Client {
            port: u16,
        }
        impl TrackerHttpClient for Client {
            async fn get(&self, url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
                let port = if url.host_str() == Some("first.example") {
                    1
                } else {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    self.port
                };
                let mut peers = vec![127, 0, 0, 1, 0, 1];
                if port != 1 {
                    peers.extend_from_slice(&[
                        127,
                        0,
                        0,
                        1,
                        port.to_be_bytes()[0],
                        port.to_be_bytes()[1],
                    ]);
                }
                Ok([
                    format!("d8:intervali60e5:peers{}:", peers.len()).as_bytes(),
                    &peers,
                    b"e",
                ]
                .concat())
            }
        }
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let supplier_port = listener.local_addr().unwrap().port();
        let manager = TrackerManager::with_client(Client {
            port: listener.local_addr().unwrap().port(),
        });
        let raw = if mode == 2 {
            b"d6:lengthi3e4:name5:hello12:piece lengthi3e6:pieces20:123456789012345678907:privatei1ee".to_vec()
        } else {
            b"d6:lengthi3e4:name5:hello12:piece lengthi3e6:pieces20:12345678901234567890e".to_vec()
        };
        let hash = Sha1::digest(&raw).into();
        let expected = raw.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            Handshake::read_from(&mut stream).await.unwrap();
            let mut h = Handshake {
                reserved: [0; 8],
                info_hash: hash,
                peer_id: [8; 20],
            };
            h.enable_extension_protocol();
            h.write_to(&mut stream).await.unwrap();
            PeerMessage::read_from(&mut stream, 4096).await.unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(raw.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 4096).await.unwrap(),
                MetadataMessage::Request { piece: 0 }.encode(7)
            );
            MetadataMessage::Data {
                piece: 0,
                total_size: raw.len() as u64,
                block: raw,
            }
            .encode(1)
            .write_to(&mut stream)
            .await
            .unwrap();
        });
        let temp = tempfile::tempdir().unwrap();
        let files = RuntimeDataManager::new(
            temp.path()
                .join("files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let mut magnet = MagnetLink {
            info_hash: hash,
            display_name: None,
            trackers: vec![
                "http://first.example/announce".into(),
                "http://later.example/announce".into(),
            ],
            peers: vec![],
            select_only: None,
        };
        let public_trackers = if mode == 1 || mode == 2 {
            std::mem::take(&mut magnet.trackers)
        } else {
            Vec::new()
        };
        let discovery = if mode == 3 {
            magnet.trackers.clear();
            files
                .save_peers(
                    hash,
                    &[CachedPeer {
                        peer: PeerInfo {
                            ip: "127.0.0.1".into(),
                            port: 1,
                            peer_id: None,
                        },
                        source: PeerSource::Dht,
                        last_successful_at: None,
                        last_verified_at: None,
                    }],
                )
                .await
                .unwrap();
            Some(MagnetDhtDiscovery {
                peer_candidates: vec![PeerInfo {
                    ip: "127.0.0.1".into(),
                    port: supplier_port,
                    peer_id: None,
                }],
                lookup: GetPeersResult {
                    peers: vec![],
                    peers6: vec![],
                    tokens: vec![],
                    tokens6: vec![],
                    closest_nodes: vec![],
                    closest_nodes6: vec![],
                    queried_nodes: 1,
                },
            })
        } else {
            None
        };
        let result = bootstrap_magnet_with_public_trackers(
            &magnet,
            &manager,
            &files,
            &OutboundPeerConnector::tcp_only(),
            discovery.as_ref(),
            None,
            [3; 20],
            6881,
            4096,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            &public_trackers,
        )
        .await;
        if mode == 2 {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("private metadata requires")
            );
            assert_eq!(files.load_metadata(hash).await.unwrap(), Some(expected));
            let retry = bootstrap_magnet_with_public_trackers(
                &magnet,
                &manager,
                &files,
                &OutboundPeerConnector::tcp_only(),
                None,
                None,
                [3; 20],
                6881,
                4096,
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
                &public_trackers,
            )
            .await;
            assert!(
                retry
                    .unwrap_err()
                    .to_string()
                    .contains("private metadata requires")
            );
            server.await.unwrap();
            return;
        }
        if result.is_err() {
            server.abort();
        }
        let result = result.unwrap();
        assert_eq!(result.raw_info, expected);
        assert!(result.peer_candidates.iter().all(|p| p.port != 1));
        assert!(
            files
                .load_peers(hash)
                .await
                .unwrap()
                .iter()
                .any(|p| p.peer.port != 1)
        );
        if mode == 3 {
            assert!(result.tracker_announce.is_none());
            server.await.unwrap();
            return;
        }
        let announce = result.tracker_announce.unwrap();
        assert_eq!(announce.selected_tracker, "http://later.example/announce");
        assert_eq!(announce.tracker_tiers.iter().flatten().count(), 2);
        assert_eq!(announce.started_trackers.len(), 2);
        server.await.unwrap();
    }

    #[test]
    fn metadata_peer_filter_rejects_non_connectable_ip_endpoints() {
        for ip in ["0.0.0.0", "255.255.255.255", "224.0.0.1", "::", "ff02::1"] {
            assert!(
                !is_usable_magnet_peer(&PeerInfo {
                    peer_id: None,
                    ip: ip.to_owned(),
                    port: 6881,
                }),
                "{ip} must not be used as a metadata peer"
            );
        }
        assert!(!is_usable_magnet_peer(&PeerInfo {
            peer_id: None,
            ip: "198.51.100.7".to_owned(),
            port: 0,
        }));
    }

    #[test]
    fn metadata_peer_filter_keeps_unicast_and_hostname_endpoints() {
        for ip in [
            "127.0.0.1",
            "192.0.2.7",
            "198.51.100.7",
            "::1",
            "2001:db8::7",
        ] {
            assert!(
                is_usable_magnet_peer(&PeerInfo {
                    peer_id: None,
                    ip: ip.to_owned(),
                    port: 6881,
                }),
                "{ip} must remain usable"
            );
        }
        assert!(is_usable_magnet_peer(&PeerInfo {
            peer_id: None,
            ip: "peer.example".to_owned(),
            port: 6881,
        }));
    }

    #[test]
    fn dht_lookup_converts_ipv4_and_ipv6_peers_into_candidates() {
        let peer4 = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 7), 6881);
        let peer6 = SocketAddrV6::new("2001:db8::7".parse::<Ipv6Addr>().unwrap(), 6882, 0, 0);

        let discovery = MagnetDhtDiscovery::from_lookup(GetPeersResult {
            peers: vec![peer4],
            peers6: vec![peer6],
            tokens: Vec::new(),
            tokens6: Vec::new(),
            closest_nodes: Vec::new(),
            closest_nodes6: Vec::new(),
            queried_nodes: 1,
        });

        assert_eq!(
            discovery.peer_candidates,
            [
                PeerInfo {
                    peer_id: None,
                    ip: "198.51.100.7".to_owned(),
                    port: 6881,
                },
                PeerInfo {
                    peer_id: None,
                    ip: "2001:db8::7".to_owned(),
                    port: 6882,
                },
            ]
        );
    }

    #[tokio::test]
    async fn dht_discovery_converts_compact_values_into_metadata_peer_candidates() {
        use crate::dht::compact::CompactNode;
        use crate::dht::runtime::spawn_dht_runtime;

        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server_address = match server.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let discovered_peer = std::net::SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 7), 6881);
        let server_id = [9; 20];
        let mock = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = server.recv_from(&mut buffer).await.unwrap();
            let query = crate::dht::krpc::KrpcMessage::decode(&buffer[..size]).unwrap();
            server
                .send_to(
                    &crate::dht::krpc::KrpcMessage::GetPeersResponseValues {
                        transaction_id: query.transaction_id().to_vec(),
                        node_id: server_id,
                        token: b"token".to_vec(),
                        values: vec![discovered_peer],
                        values6: Vec::new(),
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });
        let magnet = MagnetLink {
            info_hash: [7; 20],
            display_name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            select_only: None,
        };
        let (handle, runtime) = spawn_dht_runtime(
            client,
            [1; 20],
            vec![CompactNode {
                id: server_id,
                address: server_address,
            }],
            Duration::from_secs(1),
        );
        let discovery = discover_magnet_peers_from_dht(&magnet, &handle)
            .await
            .unwrap();

        mock.await.unwrap();
        assert_eq!(
            discovery.peer_candidates,
            [PeerInfo {
                peer_id: None,
                ip: "198.51.100.7".to_owned(),
                port: 6881,
            }]
        );
        assert_eq!(discovery.lookup.tokens.len(), 1);
        drop(handle);
        assert_eq!(runtime.await.unwrap().transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn magnet_dht_discovery_merges_ipv4_and_ipv6_runtime_lookups() {
        use crate::dht::compact::{CompactNode, CompactNode6};
        use crate::dht::krpc::{KrpcMessage, NodeWant};
        use crate::dht::runtime::spawn_dht_runtime_with_ipv6_seeds;

        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let server4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V4(address4) = server4.local_addr().unwrap() else {
            unreachable!();
        };
        let SocketAddr::V6(address6) = server6.local_addr().unwrap() else {
            unreachable!();
        };
        let peer4 = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 7), 6881);
        let peer6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6882, 0, 0);
        let mock4 = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = server4.recv_from(&mut buffer).await.unwrap();
            let query = KrpcMessage::decode(&buffer[..size]).unwrap();
            server4
                .send_to(
                    &KrpcMessage::GetPeersResponseValues {
                        transaction_id: query.transaction_id().to_vec(),
                        node_id: [4; 20],
                        token: b"v4".to_vec(),
                        values: vec![peer4],
                        values6: Vec::new(),
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });
        let mock6 = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = server6.recv_from(&mut buffer).await.unwrap();
            let query = KrpcMessage::decode(&buffer[..size]).unwrap();
            assert!(matches!(
                query,
                KrpcMessage::GetPeersQuery {
                    want: Some(NodeWant::IPV6),
                    ..
                }
            ));
            server6
                .send_to(
                    &KrpcMessage::GetPeersResponseValues {
                        transaction_id: query.transaction_id().to_vec(),
                        node_id: [6; 20],
                        token: b"v6".to_vec(),
                        values: Vec::new(),
                        values6: vec![peer6],
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });
        let (handle, runtime) = spawn_dht_runtime_with_ipv6_seeds(
            socket4,
            socket6,
            [1; 20],
            vec![CompactNode {
                id: [4; 20],
                address: address4,
            }],
            vec![CompactNode6 {
                id: [6; 20],
                address: address6,
            }],
            Duration::from_secs(1),
        );
        let magnet = MagnetLink {
            info_hash: [7; 20],
            display_name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            select_only: None,
        };

        let discovery = discover_magnet_peers_from_dht(&magnet, &handle)
            .await
            .unwrap();

        mock4.await.unwrap();
        mock6.await.unwrap();
        assert_eq!(discovery.lookup.peers, [peer4]);
        assert_eq!(discovery.lookup.peers6, [peer6]);
        assert_eq!(discovery.lookup.queried_nodes, 2);
        assert_eq!(discovery.peer_candidates.len(), 2);
        drop(handle);
        assert_eq!(runtime.await.unwrap().transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn tracker_failure_cannot_fall_back_to_dht_before_metadata_privacy_is_known() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let raw_info = crate::bencode::BencodeValue::Dict(std::collections::BTreeMap::from([
            (b"length".to_vec(), crate::bencode::BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                crate::bencode::BencodeValue::String(b"hello.txt".to_vec()),
            ),
            (
                b"piece length".to_vec(),
                crate::bencode::BencodeValue::Integer(3),
            ),
            (
                b"pieces".to_vec(),
                crate::bencode::BencodeValue::String(vec![7; 20]),
            ),
        ]))
        .encode();
        let info_hash = Sha1::digest(&raw_info).into();
        let magnet = MagnetLink {
            info_hash,
            display_name: None,
            trackers: vec!["http://tracker.example/announce".to_owned()],
            peers: Vec::new(),
            select_only: None,
        };
        let dht_discovery = MagnetDhtDiscovery {
            peer_candidates: vec![
                PeerInfo {
                    peer_id: None,
                    ip: "255.255.255.255".to_owned(),
                    port: 25555,
                },
                PeerInfo {
                    peer_id: None,
                    ip: address.ip().to_string(),
                    port: address.port(),
                },
            ],
            lookup: GetPeersResult {
                peers: vec![match address {
                    std::net::SocketAddr::V4(address) => address,
                    std::net::SocketAddr::V6(_) => unreachable!(),
                }],
                peers6: Vec::new(),
                tokens: Vec::new(),
                tokens6: Vec::new(),
                closest_nodes: Vec::new(),
                closest_nodes6: Vec::new(),
                queried_nodes: 1,
            },
        };
        let cache_directory = tempfile::tempdir().unwrap();
        let file_manager = RuntimeDataManager::new(
            cache_directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );

        let tracker_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let result = bootstrap_magnet_with_dht(
            &magnet,
            &TrackerManager::with_client(FailingRecordingTrackerClient {
                calls: std::sync::Arc::clone(&tracker_calls),
            }),
            &file_manager,
            Some(&dht_discovery),
            None,
            [3; 20],
            6881,
            512,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await;

        assert_eq!(tracker_calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(result.is_err());
        assert_eq!(file_manager.load_metadata(info_hash).await.unwrap(), None);
        assert!(file_manager.load_peers(info_hash).await.unwrap().is_empty());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err(),
            "the precomputed DHT candidate must not be contacted"
        );
    }

    #[tokio::test]
    async fn private_bootstrap_retains_only_tracker_peers_after_metadata_is_known() {
        let raw_info = crate::bencode::BencodeValue::Dict(std::collections::BTreeMap::from([
            (b"length".to_vec(), crate::bencode::BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                crate::bencode::BencodeValue::String(b"private.txt".to_vec()),
            ),
            (
                b"piece length".to_vec(),
                crate::bencode::BencodeValue::Integer(3),
            ),
            (
                b"pieces".to_vec(),
                crate::bencode::BencodeValue::String(vec![7; 20]),
            ),
            (
                b"private".to_vec(),
                crate::bencode::BencodeValue::Integer(1),
            ),
        ]))
        .encode();
        let info_hash = Sha1::digest(&raw_info).into();
        let cache_directory = tempfile::tempdir().unwrap();
        let file_manager = RuntimeDataManager::new(
            cache_directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        file_manager
            .save_metadata(info_hash, &raw_info)
            .await
            .unwrap();
        let cached_peer = PeerInfo {
            peer_id: Some([2; 20]),
            ip: "198.51.100.2".to_owned(),
            port: 7002,
        };
        file_manager
            .save_peers(
                info_hash,
                &[CachedPeer {
                    peer: cached_peer,
                    source: PeerSource::SuccessfulConnection,
                    last_successful_at: Some(10),
                    last_verified_at: None,
                }],
            )
            .await
            .unwrap();
        let tracker_peer = PeerInfo {
            peer_id: None,
            ip: "127.0.0.1".to_owned(),
            port: 7001,
        };
        let tracker_port = tracker_peer.port.to_be_bytes();
        let tracker_response = [
            b"d8:intervali60e5:peers6:".as_slice(),
            &[127, 0, 0, 1, tracker_port[0], tracker_port[1]],
            b"e",
        ]
        .concat();
        let magnet = MagnetLink {
            info_hash,
            display_name: None,
            trackers: vec!["http://tracker.example/announce".to_owned()],
            peers: vec![crate::magnet::MagnetPeer {
                host: "198.51.100.3".to_owned(),
                port: 7003,
            }],
            select_only: None,
        };
        let dht_discovery = MagnetDhtDiscovery {
            peer_candidates: vec![PeerInfo {
                peer_id: None,
                ip: "198.51.100.4".to_owned(),
                port: 7004,
            }],
            lookup: GetPeersResult {
                peers: Vec::new(),
                peers6: Vec::new(),
                tokens: Vec::new(),
                tokens6: Vec::new(),
                closest_nodes: Vec::new(),
                closest_nodes6: Vec::new(),
                queried_nodes: 1,
            },
        };
        let connector = OutboundPeerConnector::tcp_only();

        let result = bootstrap_magnet_with_dht_and_connector(
            &magnet,
            &TrackerManager::with_client(StaticTrackerClient {
                response: tracker_response,
            }),
            &file_manager,
            &connector,
            Some(&dht_discovery),
            None,
            [3; 20],
            6881,
            512,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert!(result.metainfo.private);
        assert_eq!(
            result.peer_candidates.as_slice(),
            std::slice::from_ref(&tracker_peer)
        );
        let TrackerResponse::Success(response) = result.tracker_announce.unwrap().response else {
            panic!("private bootstrap must keep its successful tracker response")
        };
        assert_eq!(
            response.peers.as_slice(),
            std::slice::from_ref(&tracker_peer)
        );
        assert_eq!(
            file_manager.load_peers(info_hash).await.unwrap(),
            [CachedPeer {
                peer: tracker_peer,
                source: PeerSource::Tracker,
                last_successful_at: None,
                last_verified_at: None,
            }]
        );
    }

    #[tokio::test]
    async fn magnet_bootstrap_explicit_peer_overrides_cached_peer_id() {
        let raw_info = crate::bencode::BencodeValue::Dict(std::collections::BTreeMap::from([
            (b"length".to_vec(), crate::bencode::BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                crate::bencode::BencodeValue::String(b"cached.txt".to_vec()),
            ),
            (
                b"piece length".to_vec(),
                crate::bencode::BencodeValue::Integer(3),
            ),
            (
                b"pieces".to_vec(),
                crate::bencode::BencodeValue::String(vec![7; 20]),
            ),
        ]))
        .encode();
        let info_hash = Sha1::digest(&raw_info).into();
        let cache_directory = tempfile::tempdir().unwrap();
        let file_manager = RuntimeDataManager::new(
            cache_directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        file_manager
            .save_metadata(info_hash, &raw_info)
            .await
            .unwrap();
        file_manager
            .save_peers(
                info_hash,
                &[CachedPeer {
                    peer: PeerInfo {
                        peer_id: Some([8; 20]),
                        ip: "127.0.0.1".to_string(),
                        port: 7000,
                    },
                    source: PeerSource::SuccessfulConnection,
                    last_successful_at: Some(10),
                    last_verified_at: None,
                }],
            )
            .await
            .unwrap();
        let magnet = MagnetLink {
            info_hash,
            display_name: None,
            trackers: vec!["http://offline.example/announce".to_string()],
            peers: vec![crate::magnet::MagnetPeer {
                host: "127.0.0.1".to_string(),
                port: 7000,
            }],
            select_only: None,
        };

        let result = bootstrap_magnet(
            &magnet,
            &TrackerManager::with_client(UnusedTrackerClient),
            &file_manager,
            [3; 20],
            6881,
            512,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert_eq!(result.metainfo.info.name, "cached.txt");
        assert_eq!(result.raw_info, raw_info);
        assert_eq!(
            result.peer_candidates,
            vec![PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".to_string(),
                port: 7000,
            }]
        );
        assert!(result.tracker_announce.is_none());
        assert_eq!(
            file_manager.load_peers(info_hash).await.unwrap()[0]
                .peer
                .peer_id,
            Some([8; 20]),
            "using a cached endpoint must not erase its persisted peer id"
        );
    }

    #[tokio::test]
    async fn cached_bootstrap_removes_non_connectable_endpoints_from_peer_cache() {
        let raw_info = crate::bencode::BencodeValue::Dict(std::collections::BTreeMap::from([
            (b"length".to_vec(), crate::bencode::BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                crate::bencode::BencodeValue::String(b"cached.txt".to_vec()),
            ),
            (
                b"piece length".to_vec(),
                crate::bencode::BencodeValue::Integer(3),
            ),
            (
                b"pieces".to_vec(),
                crate::bencode::BencodeValue::String(vec![7; 20]),
            ),
        ]))
        .encode();
        let info_hash = Sha1::digest(&raw_info).into();
        let cache_directory = tempfile::tempdir().unwrap();
        let file_manager = RuntimeDataManager::new(
            cache_directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        file_manager
            .save_metadata(info_hash, &raw_info)
            .await
            .unwrap();
        file_manager
            .save_peers(
                info_hash,
                &[CachedPeer {
                    peer: PeerInfo {
                        peer_id: Some([8; 20]),
                        ip: "255.255.255.255".to_owned(),
                        port: 6881,
                    },
                    source: PeerSource::Dht,
                    last_successful_at: Some(10),
                    last_verified_at: None,
                }],
            )
            .await
            .unwrap();
        let magnet = MagnetLink {
            info_hash,
            display_name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            select_only: None,
        };

        let bootstrap = load_cached_magnet_bootstrap(&magnet, &file_manager)
            .await
            .unwrap()
            .unwrap();

        assert!(bootstrap.peer_candidates.is_empty());
        assert!(file_manager.load_peers(info_hash).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cached_private_metadata_is_visible_before_discovery_policy() {
        let raw_info = crate::bencode::BencodeValue::Dict(std::collections::BTreeMap::from([
            (b"length".to_vec(), crate::bencode::BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                crate::bencode::BencodeValue::String(b"private.txt".to_vec()),
            ),
            (
                b"piece length".to_vec(),
                crate::bencode::BencodeValue::Integer(3),
            ),
            (
                b"pieces".to_vec(),
                crate::bencode::BencodeValue::String(vec![7; 20]),
            ),
            (
                b"private".to_vec(),
                crate::bencode::BencodeValue::Integer(1),
            ),
        ]))
        .encode();
        let info_hash = Sha1::digest(&raw_info).into();
        let cache_directory = tempfile::tempdir().unwrap();
        let file_manager = RuntimeDataManager::new(
            cache_directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        file_manager
            .save_metadata(info_hash, &raw_info)
            .await
            .unwrap();
        let magnet = MagnetLink {
            info_hash,
            display_name: None,
            trackers: vec!["http://tracker.example/announce".to_owned()],
            peers: Vec::new(),
            select_only: None,
        };

        let cached = load_cached_magnet_bootstrap(&magnet, &file_manager)
            .await
            .unwrap()
            .unwrap();

        assert!(cached.metainfo.private);
        assert!(
            bootstrap_cached_public_magnet(&magnet, &file_manager)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn tracker_failure_uses_dht_fallback_only_after_privacy_is_known_public() {
        let magnet = MagnetLink {
            info_hash: [1; 20],
            display_name: None,
            trackers: vec!["http://offline.example/announce".to_owned()],
            peers: Vec::new(),
            select_only: None,
        };
        let dht = MagnetDhtDiscovery {
            peer_candidates: vec![PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".to_owned(),
                port: 6881,
            }],
            lookup: GetPeersResult {
                peers: Vec::new(),
                peers6: Vec::new(),
                tokens: Vec::new(),
                tokens6: Vec::new(),
                closest_nodes: Vec::new(),
                closest_nodes6: Vec::new(),
                queried_nodes: 1,
            },
        };

        assert!(!tracker_failure_has_fallback(
            &magnet,
            &[],
            Some(&dht),
            false,
        ));
        assert!(tracker_failure_has_fallback(&magnet, &[], Some(&dht), true,));
    }

    #[tokio::test]
    async fn magnet_bootstrap_keeps_hostname_peer_out_of_resume_cache() {
        let raw_info = crate::bencode::BencodeValue::Dict(std::collections::BTreeMap::from([
            (b"length".to_vec(), crate::bencode::BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                crate::bencode::BencodeValue::String(b"cached.txt".to_vec()),
            ),
            (
                b"piece length".to_vec(),
                crate::bencode::BencodeValue::Integer(3),
            ),
            (
                b"pieces".to_vec(),
                crate::bencode::BencodeValue::String(vec![7; 20]),
            ),
        ]))
        .encode();
        let info_hash = Sha1::digest(&raw_info).into();
        let cache_directory = tempfile::tempdir().unwrap();
        let file_manager = RuntimeDataManager::new(
            cache_directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        file_manager
            .save_metadata(info_hash, &raw_info)
            .await
            .unwrap();
        let magnet = MagnetLink {
            info_hash,
            display_name: None,
            trackers: Vec::new(),
            peers: vec![crate::magnet::MagnetPeer {
                host: "peer.example".to_string(),
                port: 6881,
            }],
            select_only: None,
        };

        let result = bootstrap_magnet(
            &magnet,
            &TrackerManager::with_client(UnusedTrackerClient),
            &file_manager,
            [3; 20],
            6881,
            512,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert_eq!(result.peer_candidates.len(), 1);
        assert!(file_manager.load_peers(info_hash).await.unwrap().is_empty());
    }
}

#[cfg(test)]
#[path = "magnet_bootstrap/pipeline_tests.rs"]
mod pipeline_tests;
