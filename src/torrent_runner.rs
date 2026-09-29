use std::collections::{BTreeMap, HashSet};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use once_cell::sync::OnceCell;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use sha2::Digest as Sha256Digest;
use tokio::io::AsyncWriteExt;
use tokio::net::UdpSocket;

use crate::bencode::BencodeValue;
use crate::dht::bootstrap::{DhtBootstrapHost, TokioDhtBootstrapResolver, bootstrap_ipv4};
use crate::dht::compact::{CompactNode, CompactNode6};
use crate::dht::runtime::{
    DhtRuntimeHandle, DhtRuntimeState, RoutingNodeSnapshot, RoutingNodeSnapshot6,
    spawn_dht_runtime, spawn_dht_runtime_with_ipv6_seeds,
};
use crate::file_manager::{
    CachedPeer, FileDownloadStatus, FileItem, FileManager, PeerSource, RuntimeDataManager,
    V2FileItem, V2FileManager,
};
use crate::http_seed::{download_from_http_seeds_with_checkpoint, parse_http_seed_urls};
use crate::lifecycle::{
    OutboundPeerFailure, run_bep03_lifecycle, run_static_peer_lifecycle,
    watch_tex_tracker_candidates,
};
use crate::lsd::SharedLsdService;
use crate::magnet::{
    MAGNET_TRACKER_BOOTSTRAP_BUDGET, MagnetDocument, V2MagnetLink, is_usable_magnet_peer,
};
use crate::magnet_bootstrap::{MagnetDhtDiscovery, load_cached_magnet_bootstrap};
use crate::metainfo::{
    Metainfo, MetainfoDocument, MetainfoFile, MetainfoNodeResolver, MetainfoV2,
    TokioMetainfoNodeResolver, TorrentIdentity, validate_hybrid_file_alignment,
};
use crate::peer::session::{
    PeerServiceResult, PeerSessionStats, SharedV2DownloadState, V2PeerDownloadConfig,
    connect_v2_peer_session, download_hybrid_piece_layers_from_candidates_with_connector,
    download_v2_metadata_and_piece_layers_from_candidates_with_connector,
    establish_outbound_peer_session_with_policy, prepare_routed_v2_peer_session,
    run_v2_peer_sessions,
};
use crate::peer::session::{RoutedInboundPeer, SharedDownloadState, SharedPeerListener};
use crate::peer::transport::{OutboundPeerConnector, SharedUtpService};
use crate::tracker::request_param::{
    TrackerAnnouncementEvent, TrackerRequestParam, TrackerTransferStats,
};
use crate::tracker::response::{PeerInfo, TrackerResponse, TrackerResponseSuccessInfo};
use crate::tracker::tracker_manager::{
    TokioTrackerSleeper, TrackerHttpClient, TrackerManager, redact_tracker_error_text,
    redact_tracker_url,
};
use crate::web_seed::{download_from_web_seeds_with_checkpoint, parse_web_seed_urls};

mod preparation;
pub use preparation::{PreparationContext, PreparationFailure, PrepareOutcome};

pub fn redact_source_for_log(source: &str) -> String {
    let Ok(url) = url::Url::parse(source) else {
        return source.to_owned();
    };
    if url.scheme() == "magnet" {
        return url
            .query_pairs()
            .find(|(key, value)| {
                key == "xt" && (value.starts_with("urn:btih:") || value.starts_with("urn:btmh:"))
            })
            .map_or_else(
                || "magnet:<redacted>".to_owned(),
                |(_, topic)| format!("magnet:?xt={topic}"),
            );
    }
    let Some(host) = url.host() else {
        return format!("{}:<redacted>", url.scheme());
    };
    let host = match host {
        url::Host::Domain(host) => host.to_owned(),
        url::Host::Ipv4(host) => host.to_string(),
        url::Host::Ipv6(host) => format!("[{host}]"),
    };
    let authority = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host,
    };
    format!("{}://{authority}/<redacted>", url.scheme())
}

pub fn redact_source_error_text(error: &str, source: &str) -> String {
    let label = redact_source_for_log(source);
    let mut redacted = error.replace(source, &label);
    let Ok(url) = url::Url::parse(source) else {
        return redacted;
    };
    let mut secrets = vec![
        (!url.username().is_empty()).then_some(url.username().to_owned()),
        url.password().map(str::to_owned),
        (url.path() != "/").then_some(url.path().to_owned()),
        url.query().map(str::to_owned),
        url.fragment().map(str::to_owned),
    ];
    if url.scheme() == "magnet" {
        secrets.extend(
            url.query_pairs()
                .filter_map(|(key, value)| {
                    (key != "xt" && !value.is_empty()).then(|| value.into_owned())
                })
                .map(Some),
        );
    }
    for secret in secrets
        .into_iter()
        .flatten()
        .filter(|secret| !secret.is_empty())
    {
        redacted = redacted.replace(&secret, "<redacted>");
    }
    redacted
}

pub struct TorrentTaskInput {
    pub runtime_data_manager: Arc<RuntimeDataManager>,
    pub tracker: Arc<TrackerManager>,
    pub tracker_tiers: Vec<Vec<String>>,
    pub started_trackers: HashSet<String>,
    pub selected_tracker: Option<String>,
    pub tracker_source_ips: Vec<std::net::IpAddr>,
    pub bootstrap_response: Option<TrackerResponse>,
    pub magnet_tracker_lifecycle: bool,
    pub public_tracker_discovery: bool,
    pub static_peers: Vec<PeerInfo>,
    pub listener: SharedPeerListener,
    pub outbound_connector: OutboundPeerConnector,
    pub routed_inbound: tokio::sync::mpsc::Receiver<RoutedInboundPeer>,
    pub info_hash: [u8; 20],
    pub local_peer_id: [u8; 20],
    pub local_dht_port: Option<u16>,
    pub lsd_service: SharedLsdService,
    pub lsd_peers: Option<tokio::sync::mpsc::Receiver<PeerInfo>>,
    pub dht_runtime: Option<DhtRuntimeHandle>,
    pub initial_dht_candidates: Vec<std::net::SocketAddr>,
    pub initial_verified_dht_nodes: Vec<CompactNode>,
    pub initial_verified_dht_nodes6: Vec<CompactNode6>,
    pub initial_dht_candidate_failures: Vec<DhtCandidateFailure>,
    pub manual_peer_batches: Option<tokio::sync::mpsc::Receiver<Vec<PeerInfo>>>,
    pub verified_metadata: Option<Vec<u8>>,
    pub shared_state: Arc<tokio::sync::Mutex<SharedDownloadState>>,
}

const DEFERRED_MAGNET_TRACKER_INTERVAL: Duration = Duration::from_secs(1);
const TRACKER_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct TrackerPreparationCleanup {
    tracker: Arc<TrackerManager>,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
}

impl TrackerPreparationCleanup {
    pub fn new(tracker: Arc<TrackerManager>, info_hash: [u8; 20], peer_id: [u8; 20]) -> Self {
        Self {
            tracker,
            info_hash,
            peer_id,
        }
    }

    pub fn for_source(
        source: &str,
        tracker: Arc<TrackerManager>,
        peer_id: [u8; 20],
    ) -> Result<Option<Self>, Box<dyn Error>> {
        if !source.starts_with("magnet:") {
            return Ok(None);
        }
        let info_hash = match MagnetDocument::parse(source)? {
            MagnetDocument::V1(magnet) => magnet.info_hash,
            MagnetDocument::Hybrid { v1, .. } => v1.info_hash,
            MagnetDocument::V2(magnet) => magnet.wire_info_hash(),
        };
        Ok(Some(Self::new(tracker, info_hash, peer_id)))
    }

    pub fn tracker(&self) -> Arc<TrackerManager> {
        Arc::clone(&self.tracker)
    }

    pub fn peer_id(&self) -> [u8; 20] {
        self.peer_id
    }

    pub async fn cleanup(&self) {
        announce_registered_stopped_bounded(&self.tracker, self.info_hash, self.peer_id).await;
    }
}

pub async fn announce_registered_stopped_bounded<C: TrackerHttpClient>(
    tracker: &TrackerManager<C>,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
) {
    match tokio::time::timeout(
        TRACKER_SHUTDOWN_GRACE,
        tracker.request_registered_stopped(info_hash, peer_id),
    )
    .await
    {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => tracing::warn!(%error, "stopped tracker announce failed"),
        Err(_) => tracing::warn!(
            grace_millis = TRACKER_SHUTDOWN_GRACE.as_millis(),
            "stopped tracker announce exceeded shutdown grace"
        ),
    }
}

fn deferred_magnet_tracker_response(
    cached_fast_path: bool,
    has_trackers: bool,
    peers: &[PeerInfo],
) -> Option<TrackerResponse> {
    (cached_fast_path && has_trackers).then(|| {
        TrackerResponse::Success(TrackerResponseSuccessInfo {
            interval: DEFERRED_MAGNET_TRACKER_INTERVAL.as_secs() as i64,
            peers: peers.to_vec(),
            complete: None,
            incomplete: None,
            downloaded: None,
            external_ip: None,
        })
    })
}

async fn announce_v2_stopped_bounded<C: TrackerHttpClient>(
    tracker: &TrackerManager<C>,
    tracker_tiers: &mut [Vec<String>],
    started_trackers: &mut HashSet<String>,
    tracker_source_ips: &[std::net::IpAddr],
    request: &TrackerRequestParam,
    stats: TrackerTransferStats,
) {
    let announce = async {
        if tracker_source_ips.is_empty() {
            tracker
                .request_stopped(tracker_tiers, started_trackers, request, stats)
                .await
        } else {
            tracker
                .request_stopped_from_sources(
                    tracker_tiers,
                    started_trackers,
                    tracker_source_ips,
                    request,
                    stats,
                )
                .await
        }
    };
    match tokio::time::timeout(TRACKER_SHUTDOWN_GRACE, announce).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => tracing::warn!(%error, "v2 stopped tracker announce failed"),
        Err(_) => tracing::warn!(
            grace_millis = TRACKER_SHUTDOWN_GRACE.as_millis(),
            "v2 stopped tracker announce exceeded shutdown grace"
        ),
    }
}

pub struct TorrentTaskResult {
    pub info_hash: [u8; 20],
    pub listener_address: std::net::SocketAddr,
    pub peer_service: PeerServiceResult,
    pub outbound_failures: Vec<OutboundPeerFailure>,
    pub dht_candidates: Vec<std::net::SocketAddr>,
    pub verified_dht_nodes: Vec<CompactNode>,
    pub verified_dht_nodes6: Vec<CompactNode6>,
    pub dht_candidate_failures: Vec<DhtCandidateFailure>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct DhtCandidateFailure {
    pub address: std::net::SocketAddr,
    pub error: String,
}

#[derive(Default)]
struct DhtCandidateCollection {
    candidates: Vec<std::net::SocketAddr>,
    verified_nodes: Vec<CompactNode>,
    verified_nodes6: Vec<CompactNode6>,
    failures: Vec<DhtCandidateFailure>,
}

pub struct PreparedTorrent {
    pub input: TorrentTaskInput,
    pub listener_address: std::net::SocketAddr,
}

pub struct PreparedV2Torrent {
    pub identity: TorrentIdentity,
    pub file_manager: V2FileManager,
    pub tracker_tiers: Vec<Vec<String>>,
    pub verified_metadata: Vec<u8>,
    pub initial_peers: Vec<PeerInfo>,
    pub started_trackers: HashSet<String>,
    pub bootstrap_tracker: Option<(String, TrackerResponse)>,
    pub magnet_tracker_bootstrap: bool,
    pub static_peer_endpoints: HashSet<(String, u16)>,
}

#[derive(Debug, Deserialize, Serialize)]
struct V2MagnetMetadataCache {
    raw_info: Vec<u8>,
    piece_layers: Vec<V2MagnetPieceLayerCache>,
}

#[derive(Debug, Deserialize, Serialize)]
struct V2MagnetPieceLayerCache {
    pieces_root: [u8; 32],
    hashes: Vec<[u8; 32]>,
}

pub struct V2TorrentRunResult {
    pub identity: TorrentIdentity,
    pub selected_tracker: String,
    pub peer_stats: Vec<(PeerInfo, PeerSessionStats)>,
    pub outbound_failures: Vec<OutboundPeerFailure>,
    pub file_manager: V2FileManager,
}

#[derive(Debug)]
pub(crate) struct V2SharedRunResult {
    pub(crate) identity: TorrentIdentity,
    pub(crate) selected_tracker: String,
    pub(crate) peer_stats: Vec<(PeerInfo, PeerSessionStats)>,
    pub(crate) outbound_failures: Vec<OutboundPeerFailure>,
}

struct V2PeerSourceRaceResult {
    tracker: Option<Result<(String, TrackerResponse), String>>,
    dht: Option<Result<Vec<PeerInfo>, String>>,
}

async fn race_v2_peer_sources<T, D>(tracker: T, dht: D) -> V2PeerSourceRaceResult
where
    T: std::future::Future<Output = Result<(String, TrackerResponse), String>>,
    D: std::future::Future<Output = Result<Vec<PeerInfo>, String>>,
{
    tokio::pin!(tracker);
    tokio::pin!(dht);
    let mut tracker_result = None;
    let mut dht_result = None;
    loop {
        tokio::select! {
            result = &mut tracker, if tracker_result.is_none() => {
                let has_peers = matches!(
                    &result,
                    Ok((_, TrackerResponse::Success(success))) if !success.peers.is_empty()
                );
                tracker_result = Some(result);
                if has_peers {
                    break;
                }
            }
            result = &mut dht, if dht_result.is_none() => {
                let has_peers = result.as_ref().is_ok_and(|peers| !peers.is_empty());
                dht_result = Some(result);
                if has_peers {
                    break;
                }
            }
        }
        if tracker_result.is_some() && dht_result.is_some() {
            break;
        }
    }
    V2PeerSourceRaceResult {
        tracker: tracker_result,
        dht: dht_result,
    }
}

#[allow(clippy::too_many_arguments)]
async fn request_v2_magnet_tracker_round<C: TrackerHttpClient>(
    tracker: &TrackerManager<C>,
    tracker_tiers: &mut [Vec<String>],
    started_trackers: &mut HashSet<String>,
    tracker_source_ips: &[std::net::IpAddr],
    request: &TrackerRequestParam,
    round_name: &'static str,
    preserve_started_success_on_timeout: bool,
) -> Result<(String, TrackerResponse), String> {
    let request_trackers = async {
        if tracker_source_ips.is_empty() {
            tracker
                .request_magnet_bootstrap_tiers(tracker_tiers, request, started_trackers)
                .await
        } else {
            tracker
                .request_magnet_bootstrap_tiers_from_sources(
                    tracker_tiers,
                    tracker_source_ips,
                    request,
                    started_trackers,
                )
                .await
        }
    };
    match tokio::time::timeout(MAGNET_TRACKER_BOOTSTRAP_BUDGET, request_trackers).await {
        Ok(result) => result.map_err(|error| error.to_string()),
        Err(_) => {
            let selected = preserve_started_success_on_timeout
                .then(|| {
                    tracker_tiers
                        .iter()
                        .flatten()
                        .find(|candidate| started_trackers.contains(*candidate))
                        .cloned()
                })
                .flatten();
            selected.map_or_else(
                || {
                    Err(format!(
                        "v2 magnet tracker {round_name} exceeded its {} second budget",
                        MAGNET_TRACKER_BOOTSTRAP_BUDGET.as_secs()
                    ))
                },
                |selected| {
                    Ok((
                        selected,
                        TrackerResponse::Success(TrackerResponseSuccessInfo {
                            interval: 1,
                            peers: Vec::new(),
                            complete: None,
                            incomplete: None,
                            downloaded: None,
                            external_ip: None,
                        }),
                    ))
                },
            )
        }
    }
}

impl PreparedV2Torrent {
    pub fn tracker_request(
        &self,
        local_peer_id: [u8; 20],
        port: u16,
        event: Option<TrackerAnnouncementEvent>,
    ) -> TrackerRequestParam {
        let mut request = TrackerRequestParam {
            info_hash: self.identity.wire_info_hash(),
            peer_id: local_peer_id,
            ip: None,
            port,
            uploaded: self.file_manager.uploaded,
            downloaded: self.file_manager.downloaded,
            left: self.file_manager.left,
            event,
        };
        request.mark_partial_seed(self.file_manager.file().is_partial_seed());
        request
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn run_prepared_v2_torrent<C: TrackerHttpClient>(
    prepared: PreparedV2Torrent,
    tracker: &TrackerManager<C>,
    dht_runtime: Option<&DhtRuntimeHandle>,
    routed_inbound: Option<&mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>>,
    connector: &OutboundPeerConnector,
    local_peer_id: [u8; 20],
    listen_port: u16,
    tracker_source_ips: &[std::net::IpAddr],
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_message_length: usize,
) -> Result<V2TorrentRunResult, Box<dyn Error>> {
    run_prepared_v2_torrent_with_super_seed(
        prepared,
        false,
        tracker,
        dht_runtime,
        routed_inbound,
        connector,
        local_peer_id,
        listen_port,
        tracker_source_ips,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        max_message_length,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_prepared_v2_torrent_with_super_seed<C: TrackerHttpClient>(
    prepared: PreparedV2Torrent,
    super_seed: bool,
    tracker: &TrackerManager<C>,
    dht_runtime: Option<&DhtRuntimeHandle>,
    routed_inbound: Option<&mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>>,
    connector: &OutboundPeerConnector,
    local_peer_id: [u8; 20],
    listen_port: u16,
    tracker_source_ips: &[std::net::IpAddr],
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_message_length: usize,
) -> Result<V2TorrentRunResult, Box<dyn Error>> {
    let (_shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
    run_prepared_v2_torrent_with_super_seed_and_shutdown(
        prepared,
        super_seed,
        tracker,
        dht_runtime,
        routed_inbound,
        connector,
        local_peer_id,
        listen_port,
        tracker_source_ips,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        max_message_length,
        shutdown,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_prepared_v2_torrent_with_super_seed_and_shutdown<C: TrackerHttpClient>(
    prepared: PreparedV2Torrent,
    super_seed: bool,
    tracker: &TrackerManager<C>,
    dht_runtime: Option<&DhtRuntimeHandle>,
    routed_inbound: Option<&mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>>,
    connector: &OutboundPeerConnector,
    local_peer_id: [u8; 20],
    listen_port: u16,
    tracker_source_ips: &[std::net::IpAddr],
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_message_length: usize,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<V2TorrentRunResult, Box<dyn Error>> {
    let shared = Arc::new(tokio::sync::Mutex::new(SharedV2DownloadState::new(
        prepared.file_manager.checkpoint_copy(),
    )));
    let result = run_prepared_v2_torrent_with_shared_state(
        prepared,
        Arc::clone(&shared),
        shutdown,
        super_seed,
        tracker,
        dht_runtime,
        routed_inbound,
        connector,
        local_peer_id,
        listen_port,
        tracker_source_ips,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        max_message_length,
    )
    .await?;
    let shared = Arc::try_unwrap(shared).map_err(|_| "v2 shared download state is still in use")?;
    let file_manager = shared.into_inner().file_manager;
    Ok(V2TorrentRunResult {
        identity: result.identity,
        selected_tracker: result.selected_tracker,
        peer_stats: result.peer_stats,
        outbound_failures: result.outbound_failures,
        file_manager,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_prepared_v2_torrent_with_shared_state<C: TrackerHttpClient>(
    mut prepared: PreparedV2Torrent,
    shared: Arc<tokio::sync::Mutex<SharedV2DownloadState>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    super_seed: bool,
    tracker: &TrackerManager<C>,
    dht_runtime: Option<&DhtRuntimeHandle>,
    mut routed_inbound: Option<&mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>>,
    connector: &OutboundPeerConnector,
    local_peer_id: [u8; 20],
    listen_port: u16,
    tracker_source_ips: &[std::net::IpAddr],
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_message_length: usize,
) -> Result<V2SharedRunResult, Box<dyn Error>> {
    shared.lock().await.discovery_telemetry = tracker.telemetry();
    let TorrentIdentity::V2(prepared_info_hash) = prepared.identity else {
        return Err("prepared pure v2 torrent has a v1 identity".into());
    };
    if shared.lock().await.file_manager.info_hash != prepared_info_hash {
        return Err("shared v2 state identity does not match prepared torrent".into());
    }
    if super_seed && prepared.file_manager.left != 0 {
        return Err("super-seed mode requires a complete torrent".into());
    }
    if listen_port == 0 {
        return Err("v2 tracker announce port must be non-zero".into());
    }
    if prepared.tracker_tiers.is_empty() && dht_runtime.is_none() {
        return Err("v2 torrent has neither tracker tiers nor DHT discovery".into());
    }
    let identity = prepared.identity;
    let mut started_trackers = std::mem::take(&mut prepared.started_trackers);
    let request = prepared.tracker_request(
        local_peer_id,
        listen_port,
        Some(TrackerAnnouncementEvent::Started),
    );
    let mut peers = std::mem::take(&mut prepared.initial_peers);
    let private = prepared.file_manager.metainfo.private;
    let queue_path = prepared
        .file_manager
        .file()
        .download_directory
        .join(".rbittorrent")
        .join(format!(
            "{}.download-sweep.sqlite",
            hex::encode(prepared.file_manager.file().info_hash)
        ));
    peers.sort_by_key(|p| {
        !prepared
            .static_peer_endpoints
            .contains(&(p.ip.clone(), p.port))
    });
    let magnet_tracker_bootstrap = prepared.magnet_tracker_bootstrap;
    if private {
        peers.clear();
    }
    let concurrently_feed_initial_peer =
        !private && !super_seed && magnet_tracker_bootstrap && prepared.bootstrap_tracker.is_none();
    let mut immediate_peer = None;
    let mut immediate_lease = Arc::new(crate::peer::candidates::PeerAttempt::default());
    let queue = async {
        let mut candidates =
            crate::peer::durable_candidates::DurableCandidates::open(queue_path, private, 4096)
                .await?;
        candidates
            .configure_static(prepared.static_peer_endpoints.clone())
            .await?;
        candidates
            .insert_batch(
                peers
                    .iter()
                    .cloned()
                    .map(|peer| {
                        let fixed = prepared
                            .static_peer_endpoints
                            .contains(&(peer.ip.clone(), peer.port));
                        (peer, false, fixed)
                    })
                    .collect(),
                tokio::time::Instant::now(),
            )
            .await?;
        if concurrently_feed_initial_peer
            && let Some((peer, lease)) = candidates.take_ready(tokio::time::Instant::now()).await?
        {
            immediate_peer = Some(peer);
            immediate_lease = lease;
        }
        Ok::<_, String>(candidates)
    }
    .await;
    let mut candidates = match queue {
        Ok(candidates) => candidates,
        Err(error) => {
            let stats = TrackerTransferStats {
                uploaded: prepared.file_manager.uploaded,
                downloaded: prepared.file_manager.downloaded,
                left: prepared.file_manager.left,
            };
            announce_v2_stopped_bounded(
                tracker,
                &mut prepared.tracker_tiers,
                &mut started_trackers,
                tracker_source_ips,
                &request,
                stats,
            )
            .await;
            return Err(error.into());
        }
    };
    let immediate_peer_record = immediate_peer.clone();
    let mut immediate_outbound_failures = Vec::new();
    let mut immediate_feed_error = None;
    let local_dht_port = (!private)
        .then(|| dht_runtime.map(|runtime| runtime.local_address().port()))
        .flatten();
    let (ready_sender, ready_receiver) = tokio::sync::mpsc::channel(20);
    let mut webtorrent_forwarder = if private {
        None
    } else {
        tracker
            .take_webtorrent_sessions()
            .await
            .map(|mut sessions| {
                let sender = ready_sender.clone();
                let shared = Arc::clone(&shared);
                tokio::spawn(async move {
                    while let Some(negotiated) = sessions.recv().await {
                        let verified = shared.lock().await.advertised_pieces();
                        let established = establish_outbound_peer_session_with_policy(
                            negotiated.transport,
                            Some(negotiated.peer_id),
                            identity.wire_info_hash(),
                            local_peer_id,
                            None,
                            Some(listen_port),
                            local_dht_port,
                            true,
                            true,
                            &verified,
                            max_message_length,
                            handshake_timeout,
                            message_timeout,
                        )
                        .await
                        .map_err(|error| error.to_string());
                        let (handshake, session) = match established {
                            Ok(connected) => connected,
                            Err(error) => {
                                tracing::debug!(%error, "WebTorrent v2 handshake failed");
                                continue;
                            }
                        };
                        if !handshake.supports_v2()
                            || sender
                                .send((
                                    std::net::SocketAddr::from(([0, 0, 0, 0], 0)),
                                    handshake,
                                    session,
                                ))
                                .await
                                .is_err()
                        {
                            break;
                        }
                    }
                })
            })
    };
    let (pex_batches, mut pex_receiver) = tokio::sync::mpsc::channel(16);
    if !private {
        shared.lock().await.candidate_batches = Some(pex_batches);
    }
    let (active_sessions, mut active_session_count) = tokio::sync::watch::channel(0);
    shared
        .lock()
        .await
        .configure_active_sessions(active_session_count.clone());
    let (stop_sessions, session_shutdown) = tokio::sync::watch::channel(false);
    let scheduler = run_v2_peer_sessions(
        ready_receiver,
        Arc::clone(&shared),
        20,
        active_sessions,
        session_shutdown,
    );
    tokio::pin!(scheduler);
    let mut scheduler_result = None;
    let allow_pex = !private;
    let initial_discovery_result = {
        let initial_discovery = async {
            let mut selected_tracker = None;
            let mut tracker_succeeded = false;
            let mut tracker_error = None;
            let mut dht_discovery_raced = false;
            let tracker_peers = if !private
                && magnet_tracker_bootstrap
                && prepared.bootstrap_tracker.is_none()
                && !prepared.tracker_tiers.is_empty()
                && let Some(runtime) = dht_runtime
            {
                dht_discovery_raced = true;
                let raced = race_v2_peer_sources(
                    request_v2_magnet_tracker_round(
                        tracker,
                        &mut prepared.tracker_tiers,
                        &mut started_trackers,
                        tracker_source_ips,
                        &request,
                        "bootstrap",
                        true,
                    ),
                    discover_v2_peers_with_telemetry(
                        runtime,
                        identity,
                        listen_port,
                        tracker.telemetry(),
                    ),
                )
                .await;
                let mut discovered = Vec::new();
                match raced.tracker {
                    Some(Ok((selected, TrackerResponse::Success(success)))) => {
                        selected_tracker = Some(selected);
                        tracker_succeeded = true;
                        discovered.extend(success.peers);
                        discovered.extend(
                            tracker
                                .announce_discovered_local_trackers(
                                    success.external_ip,
                                    &request,
                                    tracker_source_ips,
                                )
                                .await,
                        );
                    }
                    Some(Ok((selected, TrackerResponse::Failed(failure)))) => {
                        tracker_error = Some(format!(
                            "v2 tracker rejected announce: {}",
                            redact_tracker_error_text(&failure.fail_reason, &selected)
                        ));
                        selected_tracker = Some(selected);
                    }
                    Some(Err(error)) => tracker_error = Some(error),
                    None => {}
                }
                match raced.dht {
                    Some(Ok(dht_peers)) => discovered.extend(dht_peers),
                    Some(Err(dht_error)) => {
                        if peers.is_empty()
                            && discovered.is_empty()
                            && let Some(tracker_error) = tracker_error.take()
                        {
                            return Err::<_, String>(format!(
                                "v2 tracker discovery failed: {tracker_error}; v2 DHT discovery failed: {dht_error}"
                            ));
                        }
                        tracing::warn!(error = %dht_error, "v2 DHT discovery failed");
                    }
                    None => {}
                }
                discovered
            } else if let Some((selected, response)) = prepared.bootstrap_tracker.take() {
                selected_tracker = Some(selected.clone());
                match response {
                    TrackerResponse::Success(success) => {
                        tracker_succeeded = true;
                        let mut peers = success.peers;
                        peers.extend(
                            tracker
                                .announce_discovered_local_trackers(
                                    success.external_ip,
                                    &request,
                                    tracker_source_ips,
                                )
                                .await,
                        );
                        peers
                    }
                    TrackerResponse::Failed(failure) => {
                        tracker_error = Some(format!(
                            "v2 tracker rejected announce: {}",
                            redact_tracker_error_text(&failure.fail_reason, &selected)
                        ));
                        Vec::new()
                    }
                }
            } else if prepared.tracker_tiers.is_empty() {
                Vec::new()
            } else {
                let response = {
                    let request_trackers = async {
                        if magnet_tracker_bootstrap && tracker_source_ips.is_empty() {
                            tracker
                                .request_magnet_bootstrap_tiers(
                                    &mut prepared.tracker_tiers,
                                    &request,
                                    &mut started_trackers,
                                )
                                .await
                        } else if magnet_tracker_bootstrap {
                            tracker
                                .request_magnet_bootstrap_tiers_from_sources(
                                    &mut prepared.tracker_tiers,
                                    tracker_source_ips,
                                    &request,
                                    &mut started_trackers,
                                )
                                .await
                        } else if tracker_source_ips.is_empty() {
                            tracker
                                .request_tiers(
                                    &mut prepared.tracker_tiers,
                                    &request,
                                    &mut started_trackers,
                                )
                                .await
                        } else {
                            tracker
                                .request_tiers_from_sources(
                                    &mut prepared.tracker_tiers,
                                    tracker_source_ips,
                                    &request,
                                    &mut started_trackers,
                                )
                                .await
                        }
                    };
                    if magnet_tracker_bootstrap {
                        match tokio::time::timeout(
                            MAGNET_TRACKER_BOOTSTRAP_BUDGET,
                            request_trackers,
                        )
                        .await
                        {
                            Ok(response) => response,
                            Err(_) => {
                                let selected = prepared
                                    .tracker_tiers
                                    .iter()
                                    .flatten()
                                    .find(|candidate| started_trackers.contains(*candidate))
                                    .cloned();
                                selected.map_or_else(
                                    || {
                                        Err::<_, Box<dyn Error>>(
                                            format!(
                                                "v2 magnet tracker bootstrap exceeded its {} second budget",
                                                MAGNET_TRACKER_BOOTSTRAP_BUDGET.as_secs()
                                            )
                                            .into(),
                                        )
                                    },
                                    |selected| {
                                        Ok((
                                            selected,
                                            TrackerResponse::Success(TrackerResponseSuccessInfo {
                                                interval: 1,
                                                peers: Vec::new(),
                                                complete: None,
                                                incomplete: None,
                                                downloaded: None,
                                                external_ip: None,
                                            }),
                                        ))
                                    },
                                )
                            }
                        }
                    } else {
                        request_trackers.await
                    }
                };
                match response {
                    Ok((selected, TrackerResponse::Success(success))) => {
                        selected_tracker = Some(selected);
                        tracker_succeeded = true;
                        success.peers
                    }
                    Ok((selected, TrackerResponse::Failed(failure))) => {
                        tracker_error = Some(format!(
                            "v2 tracker rejected announce: {}",
                            redact_tracker_error_text(&failure.fail_reason, &selected)
                        ));
                        selected_tracker = Some(selected);
                        Vec::new()
                    }
                    Err(error) => {
                        tracker_error = Some(error.to_string());
                        Vec::new()
                    }
                }
            };
            peers.extend(tracker_peers);
            if private && !tracker_succeeded {
                return Err::<_, String>(tracker_error.unwrap_or_else(|| {
                    "private v2 torrent requires a successful tracker announce".to_owned()
                }));
            }
            if !private
                && !dht_discovery_raced
                && let Some(runtime) = dht_runtime
            {
                match discover_v2_peers_with_telemetry(
                    runtime,
                    prepared.identity,
                    listen_port,
                    tracker.telemetry(),
                )
                .await
                {
                    Ok(discovered) => peers.extend(discovered),
                    Err(error) if peers.is_empty() && tracker_error.is_some() => {
                        let tracker_error = tracker_error.take().unwrap();
                        return Err(format!("{tracker_error}; v2 DHT discovery failed: {error}"));
                    }
                    Err(error) => tracing::warn!(%error, "v2 DHT discovery failed"),
                }
            }
            if peers.is_empty()
                && let Some(error) = tracker_error.take()
            {
                return Err(error);
            }
            if let Some(error) = tracker_error {
                tracing::warn!(%error, "v2 tracker discovery failed; continuing with other peers");
            }
            Ok::<_, String>((selected_tracker, peers))
        };
        tokio::pin!(initial_discovery);
        if let Some(peer) = immediate_peer {
            let immediate_ready_sender = ready_sender.clone();
            let mut immediate_active_session_count = active_session_count.clone();
            let immediate_feed = async {
                let address = match peer.ip.parse::<std::net::IpAddr>() {
                    Ok(ip) if peer.port > 0 => std::net::SocketAddr::new(ip, peer.port),
                    Ok(_) => {
                        return Ok::<_, String>(Some(OutboundPeerFailure {
                            peer,
                            error: "peer port must be non-zero".to_owned(),
                        }));
                    }
                    Err(error) => {
                        return Ok(Some(OutboundPeerFailure {
                            peer,
                            error: format!("invalid peer IP address: {error}"),
                        }));
                    }
                };
                let verified = shared.lock().await.advertised_pieces();
                let config = V2PeerDownloadConfig {
                    wire_info_hash: identity.wire_info_hash(),
                    local_peer_id,
                    expected_peer_id: peer.peer_id,
                    connection_timeout,
                    handshake_timeout,
                    message_timeout,
                    max_message_length,
                };
                match connect_v2_peer_session(
                    connector,
                    address,
                    config,
                    listen_port,
                    local_dht_port,
                    &verified,
                    allow_pex,
                )
                .await
                .map_err(|error| error.to_string())
                {
                    Ok((handshake, mut session)) => {
                        session.set_endpoint_lease(Arc::clone(&immediate_lease));
                        immediate_ready_sender
                            .send((address, handshake, session))
                            .await
                            .map_err(|_| "v2 ready session receiver is closed".to_owned())?;
                        immediate_active_session_count
                            .wait_for(|count| *count > 0)
                            .await
                            .map_err(|_| "v2 active session counter is closed".to_owned())?;
                        Ok(None)
                    }
                    Err(error) => Ok(Some(OutboundPeerFailure { peer, error })),
                }
            };
            tokio::pin!(immediate_feed);
            let mut discovery_result = None;
            let mut feed_result = None;
            loop {
                tokio::select! {
                    biased;
                    () = wait_for_v2_shutdown(&mut shutdown) => break None,
                    result = &mut initial_discovery, if discovery_result.is_none() => {
                        discovery_result = Some(result);
                    }
                    result = &mut immediate_feed, if feed_result.is_none() => {
                        feed_result = Some(result);
                    }
                    result = &mut scheduler, if scheduler_result.is_none() => {
                        scheduler_result = Some(result);
                    }
                }
                if discovery_result.is_some() && feed_result.is_some() {
                    match feed_result.take().expect("checked above") {
                        Ok(Some(failure)) => immediate_outbound_failures.push(failure),
                        Ok(None) => {}
                        Err(error) => immediate_feed_error = Some(error),
                    }
                    break discovery_result.take();
                }
            }
        } else {
            tokio::select! {
                biased;
                () = wait_for_v2_shutdown(&mut shutdown) => None,
                result = &mut initial_discovery => Some(result),
            }
        }
    };
    let initial_stats = TrackerTransferStats {
        uploaded: request.uploaded,
        downloaded: request.downloaded,
        left: request.left,
    };
    let Some(initial_discovery_result) = initial_discovery_result else {
        stop_sessions.send_replace(true);
        if scheduler_result.is_none() {
            let _ = scheduler.as_mut().await;
        }
        if let Some(forwarder) = webtorrent_forwarder.take() {
            forwarder.abort();
            let _ = forwarder.await;
        }
        announce_v2_stopped_bounded(
            tracker,
            &mut prepared.tracker_tiers,
            &mut started_trackers,
            tracker_source_ips,
            &request,
            initial_stats,
        )
        .await;
        return Ok(V2SharedRunResult {
            identity,
            selected_tracker: "stopped".to_owned(),
            peer_stats: Vec::new(),
            outbound_failures: Vec::new(),
        });
    };
    if let Some(error) = immediate_feed_error {
        stop_sessions.send_replace(true);
        if scheduler_result.is_none() {
            let _ = scheduler.as_mut().await;
        }
        if let Some(forwarder) = webtorrent_forwarder.take() {
            forwarder.abort();
            let _ = forwarder.await;
        }
        announce_v2_stopped_bounded(
            tracker,
            &mut prepared.tracker_tiers,
            &mut started_trackers,
            tracker_source_ips,
            &request,
            initial_stats,
        )
        .await;
        return Err(std::io::Error::other(error).into());
    }
    let (mut selected_tracker, peers) = match initial_discovery_result {
        Ok(discovery) => discovery,
        Err(error) => {
            stop_sessions.send_replace(true);
            if scheduler_result.is_none() {
                let _ = scheduler.as_mut().await;
            }
            if let Some(forwarder) = webtorrent_forwarder.take() {
                forwarder.abort();
                let _ = forwarder.await;
            }
            announce_v2_stopped_bounded(
                tracker,
                &mut prepared.tracker_tiers,
                &mut started_trackers,
                tracker_source_ips,
                &request,
                initial_stats,
            )
            .await;
            return Err(std::io::Error::other(error).into());
        }
    };
    let mut outbound_failures = immediate_outbound_failures;
    let tex_trackers = started_trackers.iter().cloned().collect::<Vec<_>>();
    shared
        .lock()
        .await
        .configure_tex_trackers(private, tex_trackers.iter().map(String::as_str));
    if super_seed {
        let enable_result = shared
            .lock()
            .await
            .enable_super_seed()
            .map_err(|error| error.to_string());
        if let Err(error) = enable_result {
            announce_v2_stopped_bounded(
                tracker,
                &mut prepared.tracker_tiers,
                &mut started_trackers,
                tracker_source_ips,
                &request,
                initial_stats,
            )
            .await;
            return Err(std::io::Error::other(error).into());
        }
    }
    let mut connections = tokio::task::JoinSet::new();
    let feed_sessions = async {
        if let Some(peer) = &immediate_peer_record {
            candidates.connected(peer);
        }
        for failure in &outbound_failures {
            candidates
                .failed(&failure.peer, tokio::time::Instant::now(), None)
                .await?;
        }
        candidates
            .insert_batch(
                peers
                    .into_iter()
                    .map(|peer| {
                        let fixed = prepared
                            .static_peer_endpoints
                            .contains(&(peer.ip.clone(), peer.port));
                        (peer, false, fixed)
                    })
                    .collect(),
                tokio::time::Instant::now(),
            )
            .await?;
        drop(immediate_lease);
        let mut attempted_tex_trackers = HashSet::new();
        let slots = Arc::new(tokio::sync::Semaphore::new(20));
        let mut wake = tokio::time::interval(Duration::from_secs(1));
        wake.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut next_refill = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let download_complete = {
                let state = shared.lock().await;
                state.file_manager.left == 0 && !state.is_super_seed()
            };
            if download_complete {
                break;
            }
            candidates.reap(tokio::time::Instant::now()).await?;
            while connections.len() < 16
                && candidates.has_ready(tokio::time::Instant::now()).await?
            {
                let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
                    break;
                };
                let Some((peer, lease)) =
                    candidates.take_ready(tokio::time::Instant::now()).await?
                else {
                    break;
                };
                let connector = connector.clone();
                let shared = Arc::clone(&shared);
                let sender = ready_sender.clone();
                let generation = shared.lock().await.tracker_generation;
                connections.spawn(async move {
                    let verified = shared.lock().await.advertised_pieces();
                    let config = V2PeerDownloadConfig {
                        wire_info_hash: identity.wire_info_hash(),
                        local_peer_id,
                        expected_peer_id: peer.peer_id,
                        connection_timeout,
                        handshake_timeout,
                        message_timeout,
                        max_message_length,
                    };
                    let result = crate::peer::session::connect_v2_peer_endpoint(
                        &connector,
                        &peer,
                        config,
                        listen_port,
                        local_dht_port,
                        &verified,
                        allow_pex,
                    )
                    .await
                    .map_err(|error| error.to_string());
                    let result = match result {
                        Ok((address, handshake, mut session)) => {
                            if private {
                                if shared.lock().await.tracker_generation != generation {
                                    return (
                                        peer,
                                        Err("private tracker scope changed during connection"
                                            .into()),
                                    );
                                }
                                session.set_tracker_generation(generation);
                            }
                            session.set_endpoint_lease(lease);
                            session.set_admission_permit(permit);
                            sender
                                .send((address, handshake, session))
                                .await
                                .map_err(|_| "v2 ready session receiver is closed".to_string())
                        }
                        Err(error) => Err(error),
                    };
                    (peer, result)
                });
            }
            if tokio::time::Instant::now() < next_refill {
                tokio::select! {
                    _ = wake.tick() => {}
                    Some(batch) = pex_receiver.recv(), if !private => {
                        candidates.insert_batch(batch.into_iter().map(|p| (p,false,false)).collect(), tokio::time::Instant::now()).await?;
                    }
                    _ = active_session_count.changed() => {}
                    result = connections.join_next(), if !connections.is_empty() => {
                        if let Some(result) = result {
                            match result {
                                Ok((peer, Ok(()))) => { candidates.connected(&peer); },
                                Ok((peer, Err(error))) => {
                                    candidates.failed(&peer, tokio::time::Instant::now(), None).await?;
                                    if outbound_failures.len() < 4096 {
                                        outbound_failures.push(OutboundPeerFailure { peer, error });
                                    }
                                }
                                Err(error) => {
                                    tracing::warn!(%error, "v2 connection task failed");
                                    connections.abort_all();
                                    while connections.join_next().await.is_some() {}
                                    candidates.cancel_connecting();
                                },
                            }
                        }
                    }
                    routed = async { routed_inbound.as_deref_mut().unwrap().recv().await }, if routed_inbound.is_some() => {
                        if let Some(routed) = routed {
                            let verified = shared.lock().await.advertised_pieces();
                            let config = V2PeerDownloadConfig {
                                wire_info_hash: identity.wire_info_hash(), local_peer_id,
                                expected_peer_id: Some(routed.handshake.peer_id), connection_timeout,
                                handshake_timeout, message_timeout, max_message_length,
                            };
                            match prepare_routed_v2_peer_session(routed, config, listen_port, local_dht_port, &verified, allow_pex)
                                .await.map_err(|error| error.to_string()) {
                                Ok((address, handshake, mut session)) => {
                                    if private { session.set_tracker_generation(shared.lock().await.tracker_generation); }
                                    ready_sender.send((address, handshake, session)).await.map_err(|_| "v2 ready session receiver is closed")?;
                                }
                                Err(error) => tracing::debug!(%error, "v2 inbound handshake failed"),
                            }
                        } else { routed_inbound = None; }
                    }
                }
                continue;
            }
            next_refill = tokio::time::Instant::now() + Duration::from_secs(30);
            let (uploaded, downloaded, left, partial_seed) = {
                let shared = shared.lock().await;
                (
                    shared.file_manager.uploaded,
                    shared.file_manager.downloaded,
                    shared.file_manager.left,
                    shared.file_manager.file().is_partial_seed(),
                )
            };
            let mut refill_request = TrackerRequestParam {
                info_hash: identity.wire_info_hash(),
                peer_id: local_peer_id,
                ip: None,
                port: listen_port,
                uploaded,
                downloaded,
                left,
                event: None,
            };
            refill_request.mark_partial_seed(partial_seed);
            let previous_tracker = selected_tracker.clone();
            let mut refill = Vec::new();
            let tex_candidates = shared.lock().await.tex_candidates();
            attempted_tex_trackers.retain(|candidate| tex_candidates.contains(candidate));
            if let Some(candidate) = tex_candidates
                .into_iter()
                .find(|candidate| attempted_tex_trackers.insert(candidate.clone()))
            {
                let mut tiers = [vec![candidate.clone()]];
                tracker.telemetry().set_source(
                    &candidate,
                    crate::tracker::tracker_manager::TrackerTelemetrySource::Tex,
                );
                let mut tex_started = HashSet::new();
                match tracker
                    .request_tiers(&mut tiers, &refill_request, &mut tex_started)
                    .await
                    .map_err(|error| error.to_string())
                {
                    Ok((_tracker, TrackerResponse::Success(success))) => {
                        shared.lock().await.promote_tex_tracker(&candidate)?;
                        refill.extend(success.peers);
                    }
                    Ok((_tracker, TrackerResponse::Failed(failure))) => tracing::debug!(
                        tracker = %redact_tracker_url(&candidate),
                        reason = failure.fail_reason,
                        "v2 TEX candidate rejected announce"
                    ),
                    Err(error) => tracing::debug!(
                        tracker = %redact_tracker_url(&candidate),
                        %error,
                        "v2 TEX candidate announce failed"
                    ),
                }
            }
            let mut dht_refill_raced = false;
            if magnet_tracker_bootstrap
                && !private
                && !prepared.tracker_tiers.is_empty()
                && let Some(runtime) = dht_runtime
            {
                dht_refill_raced = true;
                let raced = race_v2_peer_sources(
                    request_v2_magnet_tracker_round(
                        tracker,
                        &mut prepared.tracker_tiers,
                        &mut started_trackers,
                        tracker_source_ips,
                        &refill_request,
                        "refill",
                        false,
                    ),
                    discover_v2_peers_with_telemetry(
                        runtime,
                        identity,
                        listen_port,
                        tracker.telemetry(),
                    ),
                )
                .await;
                let mut tracker_error = None;
                match raced.tracker {
                    Some(Ok((selected, TrackerResponse::Success(success)))) => {
                        selected_tracker = Some(selected);
                        refill.extend(success.peers);
                    }
                    Some(Ok((selected, TrackerResponse::Failed(failure)))) => {
                        tracker_error = Some(format!(
                            "tracker rejected refill: {}",
                            redact_tracker_error_text(&failure.fail_reason, &selected)
                        ));
                    }
                    Some(Err(error)) => tracker_error = Some(error),
                    None => {}
                }
                let dht_error = match raced.dht {
                    Some(Ok(discovered)) => {
                        refill.extend(discovered);
                        None
                    }
                    Some(Err(error)) => Some(error),
                    None => None,
                };
                if refill.is_empty() {
                    match (tracker_error, dht_error) {
                        (Some(tracker_error), Some(dht_error)) => {
                            return Err(format!(
                                "v2 tracker refill failed: {tracker_error}; v2 DHT refill failed: {dht_error}"
                            )
                            .into());
                        }
                        (Some(error), None) => {
                            return Err(format!("v2 tracker refill failed: {error}").into());
                        }
                        (None, Some(error)) => {
                            return Err(format!("v2 DHT refill failed: {error}").into());
                        }
                        (None, None) => {}
                    }
                } else {
                    if let Some(error) = tracker_error {
                        tracing::warn!(%error, "v2 tracker refill failed; continuing with DHT peers");
                    }
                    if let Some(error) = dht_error {
                        tracing::warn!(%error, "v2 DHT refill failed; continuing with tracker peers");
                    }
                }
            } else if !prepared.tracker_tiers.is_empty() {
                let request_trackers = async {
                    if magnet_tracker_bootstrap && tracker_source_ips.is_empty() {
                        tracker
                            .request_magnet_bootstrap_tiers(
                                &mut prepared.tracker_tiers,
                                &refill_request,
                                &mut started_trackers,
                            )
                            .await
                    } else if magnet_tracker_bootstrap {
                        tracker
                            .request_magnet_bootstrap_tiers_from_sources(
                                &mut prepared.tracker_tiers,
                                tracker_source_ips,
                                &refill_request,
                                &mut started_trackers,
                            )
                            .await
                    } else if tracker_source_ips.is_empty() {
                        tracker
                            .request_tiers(
                                &mut prepared.tracker_tiers,
                                &refill_request,
                                &mut started_trackers,
                            )
                            .await
                    } else {
                        tracker
                            .request_tiers_from_sources(
                                &mut prepared.tracker_tiers,
                                tracker_source_ips,
                                &refill_request,
                                &mut started_trackers,
                            )
                            .await
                    }
                };
                let response = if magnet_tracker_bootstrap {
                    tokio::time::timeout(MAGNET_TRACKER_BOOTSTRAP_BUDGET, request_trackers)
                        .await
                        .map_err(|_| {
                            Box::<dyn Error>::from(format!(
                                "v2 magnet tracker refill exceeded its {} second budget",
                                MAGNET_TRACKER_BOOTSTRAP_BUDGET.as_secs()
                            ))
                        })
                        .and_then(|response| response)
                } else {
                    request_trackers.await
                };
                match response {
                    Ok((selected, TrackerResponse::Success(success))) => {
                        selected_tracker = Some(selected);
                        refill.extend(success.peers);
                    }
                    Ok((_, TrackerResponse::Failed(failure))) => tracing::warn!(
                        error = %failure.fail_reason,
                        "v2 tracker refill was rejected"
                    ),
                    Err(error) => tracing::warn!(error = %error, "v2 tracker refill failed"),
                }
            }
            if !private
                && !dht_refill_raced
                && let Some(runtime) = dht_runtime
            {
                match discover_v2_peers_with_telemetry(
                    runtime,
                    identity,
                    listen_port,
                    tracker.telemetry(),
                )
                .await
                {
                    Ok(discovered) => refill.extend(discovered),
                    Err(error) => tracing::warn!(%error, "v2 DHT refill failed"),
                }
            }
            if private && previous_tracker != selected_tracker {
                connections.abort_all();
                while connections.join_next().await.is_some() {}
                shared.lock().await.tracker_generation += 1;
                tokio::time::timeout(Duration::from_secs(3), async {
                    while *active_session_count.borrow() > 0 {
                        active_session_count
                            .changed()
                            .await
                            .map_err(|_| "v2 active session counter is closed")?;
                    }
                    Ok::<(), &str>(())
                })
                .await
                .map_err(|_| "private v2 sessions did not leave the old tracker scope")??;
                candidates.restrict(Some(HashSet::new())).await?;
            }
            // A failed/empty refresh within the same tracker scope must not
            // erase retry candidates. Only a scope switch retires the old pool.
            candidates
                .insert_batch(
                    refill
                        .into_iter()
                        .map(|peer| {
                            let fixed = prepared
                                .static_peer_endpoints
                                .contains(&(peer.ip.clone(), peer.port));
                            (peer, false, fixed)
                        })
                        .collect(),
                    tokio::time::Instant::now(),
                )
                .await?;
        }
        Ok::<_, Box<dyn Error>>((selected_tracker, outbound_failures))
    };

    let feed_with_shutdown = async {
        let mut stopped = false;
        let result = tokio::select! {
            result = feed_sessions => result,
            () = wait_for_v2_shutdown(&mut shutdown) => {
                stopped = true;
                Ok((None, Vec::new()))
            }
        };
        stop_sessions.send_replace(true);
        result
            .map(|result| (result, stopped))
            .map_err(|error| error.to_string())
    };
    let finish_scheduler = async {
        match scheduler_result {
            Some(result) => result,
            None => scheduler.as_mut().await,
        }
    };
    let (feed_result, session_results) = tokio::join!(feed_with_shutdown, finish_scheduler);
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    let queue_result = async {
        candidates.cancel_connecting();
        pex_receiver.close();
        while let Some(batch) = pex_receiver.recv().await {
            if !private {
                candidates
                    .insert_batch(
                        batch.into_iter().map(|peer| (peer, false, false)).collect(),
                        tokio::time::Instant::now(),
                    )
                    .await?;
            }
        }
        candidates.reap(tokio::time::Instant::now()).await
    }
    .await;
    let feed_result = feed_result.and_then(|result| queue_result.map(|()| result));
    if let Some(forwarder) = webtorrent_forwarder.take() {
        forwarder.abort();
        let _ = forwarder.await;
    }
    let ((selected_tracker, mut outbound_failures), stopped) = match feed_result {
        Ok(result) => result,
        Err(error) => {
            let stats = {
                let shared = shared.lock().await;
                TrackerTransferStats {
                    uploaded: shared.file_manager.uploaded,
                    downloaded: shared.file_manager.downloaded,
                    left: shared.file_manager.left,
                }
            };
            announce_v2_stopped_bounded(
                tracker,
                &mut prepared.tracker_tiers,
                &mut started_trackers,
                tracker_source_ips,
                &request,
                stats,
            )
            .await;
            return Err(std::io::Error::other(error).into());
        }
    };
    let session_results = match session_results {
        Ok(results) => results,
        Err(error) => {
            let stats = {
                let shared = shared.lock().await;
                TrackerTransferStats {
                    uploaded: shared.file_manager.uploaded,
                    downloaded: shared.file_manager.downloaded,
                    left: shared.file_manager.left,
                }
            };
            announce_v2_stopped_bounded(
                tracker,
                &mut prepared.tracker_tiers,
                &mut started_trackers,
                tracker_source_ips,
                &request,
                stats,
            )
            .await;
            return Err(std::io::Error::other(error).into());
        }
    };
    let mut peer_stats = Vec::new();
    for result in session_results {
        let peer = PeerInfo {
            peer_id: Some(result.remote_peer_id),
            ip: result.remote_address.ip().to_string(),
            port: result.remote_address.port(),
        };
        match result.result {
            Ok(stats) => peer_stats.push((peer, stats)),
            Err(error) => outbound_failures.push(OutboundPeerFailure { peer, error }),
        }
    }
    let (uploaded, downloaded, left, partial_seed) = {
        let shared = shared.lock().await;
        (
            shared.file_manager.uploaded,
            shared.file_manager.downloaded,
            shared.file_manager.left,
            shared.file_manager.file().is_partial_seed(),
        )
    };
    let incomplete_error = (!stopped && left > 0).then(|| {
        format!(
            "v2 download stopped with {} bytes left after {} peer failures",
            left,
            outbound_failures.len()
        )
    });
    let stats = TrackerTransferStats {
        uploaded,
        downloaded,
        left,
    };
    let mut completion_error = None;
    if incomplete_error.is_none() && !stopped {
        let mut completed = TrackerRequestParam {
            info_hash: identity.wire_info_hash(),
            peer_id: local_peer_id,
            ip: None,
            port: listen_port,
            uploaded,
            downloaded,
            left,
            event: Some(TrackerAnnouncementEvent::Completed),
        };
        completed.mark_partial_seed(partial_seed);
        let result = if tracker_source_ips.is_empty() {
            tracker
                .request_completed(
                    &mut prepared.tracker_tiers,
                    &mut started_trackers,
                    &completed,
                    stats,
                )
                .await
        } else {
            tracker
                .request_completed_from_sources(
                    &mut prepared.tracker_tiers,
                    &mut started_trackers,
                    tracker_source_ips,
                    &completed,
                    stats,
                )
                .await
        };
        if let Err(error) = result {
            completion_error = Some(error.to_string());
        }
    }
    announce_v2_stopped_bounded(
        tracker,
        &mut prepared.tracker_tiers,
        &mut started_trackers,
        tracker_source_ips,
        &request,
        stats,
    )
    .await;
    if let Some(error) = incomplete_error {
        return Err(error.into());
    }
    if let Some(error) = completion_error {
        return Err(std::io::Error::other(error).into());
    }
    Ok(V2SharedRunResult {
        identity,
        selected_tracker: selected_tracker.unwrap_or_else(|| "DHT".to_owned()),
        peer_stats,
        outbound_failures,
    })
}

async fn wait_for_v2_shutdown(shutdown: &mut tokio::sync::watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn discover_v2_peers_with_telemetry(
    runtime: &DhtRuntimeHandle,
    identity: TorrentIdentity,
    port: u16,
    telemetry: crate::tracker::tracker_manager::TrackerTelemetry,
) -> Result<Vec<PeerInfo>, String> {
    let attempt = telemetry.begin_discovery("dht");
    let result = discover_v2_peers_with_dht(runtime, identity, port).await;
    attempt.finish(result.as_ref().ok().map(Vec::len));
    result
}

pub async fn discover_v2_peers_with_dht(
    runtime: &DhtRuntimeHandle,
    identity: TorrentIdentity,
    peer_port: u16,
) -> Result<Vec<PeerInfo>, String> {
    let result = runtime
        .discover_and_announce(identity.wire_info_hash(), peer_port)
        .await?;
    if !result.announce.failures.is_empty() || !result.announce6.failures.is_empty() {
        tracing::warn!(
            ipv4_failures = result.announce.failures.len(),
            ipv6_failures = result.announce6.failures.len(),
            "some v2 DHT announce_peer requests failed"
        );
    }
    Ok(MagnetDhtDiscovery::from_lookup(result.discovery).peer_candidates)
}

pub async fn prepare_v2_torrent_file(
    torrent_path: impl AsRef<Path>,
    download_directory: impl AsRef<Path>,
) -> Result<PreparedV2Torrent, Box<dyn Error>> {
    tokio::fs::create_dir_all(download_directory.as_ref()).await?;
    let encoded = tokio::fs::read(torrent_path.as_ref()).await?;
    let (info_start, info_end) = BencodeValue::location_value(&encoded, b"info")?;
    let verified_metadata = encoded[info_start..info_end].to_vec();
    let MetainfoDocument::V2 {
        metainfo,
        info_hash,
        ..
    } = MetainfoDocument::parse(&encoded)?
    else {
        return Err("metainfo is not a BitTorrent v2 torrent".into());
    };
    let tracker_tiers = metainfo.tracker_tiers();
    let mut file_manager = V2FileManager::new(V2FileItem::new(
        metainfo,
        info_hash,
        download_directory.as_ref().to_path_buf(),
    )?);
    file_manager
        .enable_persistence(download_directory.as_ref().join(".rbittorrent"))
        .await?;
    file_manager.resume_from_disk().await?;
    Ok(PreparedV2Torrent {
        identity: TorrentIdentity::V2(info_hash),
        file_manager,
        tracker_tiers,
        verified_metadata,
        initial_peers: Vec::new(),
        started_trackers: HashSet::new(),
        bootstrap_tracker: None,
        static_peer_endpoints: HashSet::new(),
        magnet_tracker_bootstrap: false,
    })
}

fn v2_magnet_metadata_cache_path(download_directory: &Path, info_hash: [u8; 32]) -> PathBuf {
    download_directory
        .join(".rbittorrent")
        .join(format!("{}.v2-metadata.json", hex::encode(info_hash)))
}

async fn load_v2_magnet_metadata_cache(
    download_directory: &Path,
    expected_info_hash: [u8; 32],
) -> Result<Option<crate::peer::session::V2MetadataDownload>, Box<dyn Error>> {
    let path = v2_magnet_metadata_cache_path(download_directory, expected_info_hash);
    let encoded = match tokio::fs::read(path).await {
        Ok(encoded) => encoded,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let cache: V2MagnetMetadataCache = serde_json::from_slice(&encoded)?;
    let actual_info_hash: [u8; 32] = sha2::Sha256::digest(&cache.raw_info).into();
    if actual_info_hash != expected_info_hash {
        return Err("cached v2 metadata does not match the expected info hash".into());
    }
    let skeleton = MetainfoV2::skeleton_from_raw_info(&cache.raw_info)?;
    let mut piece_layers = BTreeMap::new();
    for layer in cache.piece_layers {
        if piece_layers
            .insert(layer.pieces_root, layer.hashes)
            .is_some()
        {
            return Err("cached v2 metadata contains a duplicate piece layer".into());
        }
    }
    Ok(Some(crate::peer::session::V2MetadataDownload {
        raw_info: cache.raw_info,
        skeleton,
        piece_layers,
    }))
}

async fn save_v2_magnet_metadata_cache(
    download_directory: &Path,
    info_hash: [u8; 32],
    metadata: &crate::peer::session::V2MetadataDownload,
) -> Result<PathBuf, Box<dyn Error>> {
    let actual_info_hash: [u8; 32] = sha2::Sha256::digest(&metadata.raw_info).into();
    if actual_info_hash != info_hash {
        return Err("v2 metadata does not match the expected info hash".into());
    }
    let cache = V2MagnetMetadataCache {
        raw_info: metadata.raw_info.clone(),
        piece_layers: metadata
            .piece_layers
            .iter()
            .map(|(&pieces_root, hashes)| V2MagnetPieceLayerCache {
                pieces_root,
                hashes: hashes.clone(),
            })
            .collect(),
    };
    let path = v2_magnet_metadata_cache_path(download_directory, info_hash);
    let state_directory = path
        .parent()
        .ok_or("v2 metadata cache path has no parent directory")?;
    tokio::fs::create_dir_all(state_directory).await?;
    let encoded = serde_json::to_vec(&cache)?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("v2-metadata");
    let (temporary_path, mut temporary_file) = loop {
        let temporary_path =
            state_directory.join(format!(".{file_name}.{:016x}.tmp", rand::random::<u64>()));
        let mut options = tokio::fs::OpenOptions::new();
        // `create_new` is atomic and rejects existing paths, including
        // symlinks, so an attacker cannot redirect this write.
        options.create_new(true).write(true);
        #[cfg(unix)]
        options.mode(0o600);
        match options.open(&temporary_path).await {
            Ok(file) => break (temporary_path, file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    };
    let write_result: std::io::Result<()> = async {
        temporary_file.write_all(&encoded).await?;
        temporary_file.flush().await?;
        temporary_file.sync_data().await?;
        drop(temporary_file);
        tokio::fs::rename(&temporary_path, &path).await
    }
    .await;
    if let Err(error) = write_result {
        let _ = tokio::fs::remove_file(&temporary_path).await;
        return Err(error.into());
    }
    Ok(path)
}

#[allow(clippy::too_many_arguments)]
pub async fn prepare_v2_magnet<C: TrackerHttpClient>(
    magnet: &V2MagnetLink,
    download_directory: impl AsRef<Path>,
    tracker: &TrackerManager<C>,
    dht_runtime: Option<&DhtRuntimeHandle>,
    local_peer_id: [u8; 20],
    listen_port: u16,
    tracker_source_ips: &[std::net::IpAddr],
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_message_length: usize,
) -> Result<PreparedV2Torrent, Box<dyn Error>> {
    let connector = OutboundPeerConnector::tcp_only();
    prepare_v2_magnet_with_connector(
        magnet,
        &connector,
        download_directory,
        tracker,
        dht_runtime,
        local_peer_id,
        listen_port,
        tracker_source_ips,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        max_message_length,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn prepare_v2_magnet_with_connector<C: TrackerHttpClient>(
    magnet: &V2MagnetLink,
    connector: &OutboundPeerConnector,
    download_directory: impl AsRef<Path>,
    tracker: &TrackerManager<C>,
    dht_runtime: Option<&DhtRuntimeHandle>,
    local_peer_id: [u8; 20],
    listen_port: u16,
    tracker_source_ips: &[std::net::IpAddr],
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_message_length: usize,
) -> Result<PreparedV2Torrent, Box<dyn Error>> {
    let result = prepare_v2_magnet_with_connector_inner(
        magnet,
        connector,
        download_directory,
        tracker,
        dht_runtime,
        local_peer_id,
        listen_port,
        tracker_source_ips,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        max_message_length,
    )
    .await
    .map_err(|error| error.to_string());
    let error = match result {
        Ok(prepared) => return Ok(prepared),
        Err(error) => error,
    };
    announce_registered_stopped_bounded(tracker, magnet.wire_info_hash(), local_peer_id).await;
    Err(std::io::Error::other(error).into())
}

#[allow(clippy::too_many_arguments)]
async fn prepare_v2_magnet_with_connector_inner<C: TrackerHttpClient>(
    magnet: &V2MagnetLink,
    connector: &OutboundPeerConnector,
    download_directory: impl AsRef<Path>,
    tracker: &TrackerManager<C>,
    dht_runtime: Option<&DhtRuntimeHandle>,
    local_peer_id: [u8; 20],
    listen_port: u16,
    tracker_source_ips: &[std::net::IpAddr],
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_message_length: usize,
) -> Result<PreparedV2Torrent, Box<dyn Error>> {
    tokio::fs::create_dir_all(download_directory.as_ref()).await?;
    let mut tracker_tiers = magnet.tracker_tiers();
    let mut started_trackers = HashSet::new();
    let mut bootstrap_tracker = None;
    let mut tracker_discovered = Vec::new();
    let mut dht_discovered = Vec::new();
    let mut tracker_error = None;
    let mut metadata =
        load_v2_magnet_metadata_cache(download_directory.as_ref(), magnet.info_hash).await?;
    let cached_private_metadata = metadata
        .as_ref()
        .is_some_and(|metadata| metadata.skeleton.private);
    let has_non_dht_metadata_source = !magnet.trackers.is_empty() || !magnet.peers.is_empty();
    if (metadata.is_none() || cached_private_metadata) && !tracker_tiers.is_empty() {
        let request = TrackerRequestParam {
            info_hash: magnet.wire_info_hash(),
            peer_id: local_peer_id,
            ip: None,
            port: listen_port,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let response = tokio::time::timeout(MAGNET_TRACKER_BOOTSTRAP_BUDGET, async {
            if tracker_source_ips.is_empty() {
                tracker
                    .request_magnet_bootstrap_tiers(
                        &mut tracker_tiers,
                        &request,
                        &mut started_trackers,
                    )
                    .await
            } else {
                tracker
                    .request_magnet_bootstrap_tiers_from_sources(
                        &mut tracker_tiers,
                        tracker_source_ips,
                        &request,
                        &mut started_trackers,
                    )
                    .await
            }
        })
        .await;
        match response {
            Ok(Ok(response)) => {
                if let TrackerResponse::Success(success) = &response.1 {
                    tracker_discovered.extend(success.peers.iter().cloned());
                }
                bootstrap_tracker = Some(response);
            }
            Ok(Err(error)) => {
                tracker_error = Some(error.to_string());
            }
            Err(_) => {
                let selected = tracker_tiers
                    .iter()
                    .flatten()
                    .find(|candidate| started_trackers.contains(*candidate))
                    .cloned();
                if let Some(selected) = selected {
                    bootstrap_tracker = Some((
                        selected,
                        TrackerResponse::Success(TrackerResponseSuccessInfo {
                            interval: 1,
                            peers: Vec::new(),
                            complete: None,
                            incomplete: None,
                            downloaded: None,
                            external_ip: None,
                        }),
                    ));
                } else {
                    tracker_error = Some(format!(
                        "v2 magnet tracker bootstrap exceeded its {} second budget",
                        MAGNET_TRACKER_BOOTSTRAP_BUDGET.as_secs()
                    ));
                }
            }
        }
    }
    if metadata.is_none()
        && !has_non_dht_metadata_source
        && let Some(runtime) = dht_runtime
    {
        tracing::warn!(
            info_hash = %hex::encode(magnet.info_hash),
            "trackerless v2 magnet has no explicit metadata peer; privacy is unknown before DHT bootstrap"
        );
        let wire_hash = magnet.wire_info_hash();
        let (lookup4, lookup6) =
            tokio::join!(runtime.discover(wire_hash), runtime.discover6(wire_hash));
        match (lookup4, lookup6) {
            (Ok(lookup4), Ok(lookup6)) => {
                let lookup =
                    crate::dht::lookup::merge_get_peers_results(wire_hash, [lookup4, lookup6]);
                dht_discovered.extend(MagnetDhtDiscovery::from_lookup(lookup).peer_candidates);
            }
            (lookup4, lookup6) => tracing::warn!(
                ipv4_error = ?lookup4.err(),
                ipv6_error = ?lookup6.err(),
                "v2 magnet DHT metadata discovery failed"
            ),
        }
    }
    let mut discovered = tracker_discovered.clone();
    discovered.extend(dht_discovered.iter().cloned());
    let mut candidates = magnet.peer_candidates(&discovered);
    let mut failures = Vec::new();
    if let Some(error) = &tracker_error {
        failures.push(format!("tracker discovery: {error}"));
    }
    if metadata.is_none() {
        if candidates.is_empty() {
            return Err(tracker_error
                .unwrap_or_else(|| "v2 magnet discovery returned no metadata peers".to_owned())
                .into());
        }
        match download_v2_metadata_and_piece_layers_from_candidates_with_connector(
            connector,
            &candidates,
            magnet.info_hash,
            local_peer_id,
            max_message_length,
            connection_timeout,
            handshake_timeout,
            message_timeout,
        )
        .await
        {
            Ok(download) => {
                save_v2_magnet_metadata_cache(
                    download_directory.as_ref(),
                    magnet.info_hash,
                    &download,
                )
                .await?;
                metadata = Some(download);
            }
            Err(error) => failures.push(error.to_string()),
        }
    }
    let metadata = metadata.ok_or_else(|| {
        format!(
            "all v2 magnet metadata peers failed: {}",
            failures.join("; ")
        )
    })?;
    let announce = magnet.trackers.first().cloned().unwrap_or_default();
    let announce_list = (!magnet.trackers.is_empty()).then(|| {
        magnet
            .trackers
            .iter()
            .cloned()
            .map(|tracker| vec![tracker])
            .collect()
    });
    let metainfo = metadata
        .skeleton
        .complete(announce, announce_list, metadata.piece_layers)?;
    if metainfo.private && bootstrap_tracker.is_none() {
        return Err("private v2 magnet requires a successful tracker announce".into());
    }
    if metainfo.private {
        // BEP 27 forbids carrying DHT or explicit magnet candidates into the
        // private download phase. The successful tracker response is retained
        // separately and remains the sole peer-discovery input.
        candidates.clear();
    }
    let static_peer_endpoints = if metainfo.private {
        HashSet::new()
    } else {
        magnet
            .peers
            .iter()
            .map(|p| (p.host.clone(), p.port))
            .collect()
    };
    let mut file_manager = V2FileManager::new(V2FileItem::new(
        metainfo,
        magnet.info_hash,
        download_directory.as_ref().to_path_buf(),
    )?);
    file_manager
        .enable_persistence(download_directory.as_ref().join(".rbittorrent"))
        .await?;
    file_manager.resume_from_disk().await?;
    Ok(PreparedV2Torrent {
        identity: TorrentIdentity::V2(magnet.info_hash),
        file_manager,
        tracker_tiers,
        verified_metadata: metadata.raw_info,
        initial_peers: candidates,
        started_trackers,
        bootstrap_tracker,
        static_peer_endpoints,
        magnet_tracker_bootstrap: true,
    })
}

pub struct DhtRuntimeConfig {
    pub socket: UdpSocket,
    pub seeds: Vec<CompactNode>,
    pub seeds6: Vec<CompactNode6>,
    pub bootstrap_hosts: Vec<DhtBootstrapHost>,
    pub query_timeout: Duration,
}

pub fn validate_tracker_source_ips(
    listener_address: std::net::SocketAddr,
    configured_sources: &[std::net::IpAddr],
) -> Result<Vec<std::net::IpAddr>, Box<dyn Error>> {
    let listener_ip = listener_address.ip();
    let mut seen = HashSet::new();
    let mut validated = Vec::new();
    for &source_ip in configured_sources {
        let is_broadcast = matches!(source_ip, std::net::IpAddr::V4(ip) if ip.is_broadcast());
        if source_ip.is_unspecified() || source_ip.is_multicast() || is_broadcast {
            return Err("tracker source IP must be a specified unicast address".into());
        }
        if source_ip.is_ipv4() != listener_ip.is_ipv4() {
            return Err("tracker source IP and peer listener address families must match".into());
        }
        if !listener_ip.is_unspecified() && source_ip != listener_ip {
            return Err("tracker source IP must be covered by the peer listener binding".into());
        }
        if seen.insert(source_ip) {
            validated.push(source_ip);
        }
    }
    Ok(validated)
}

fn peer_listener_ip_for_tracker_sources(
    configured_sources: &[std::net::IpAddr],
) -> Result<std::net::IpAddr, Box<dyn Error>> {
    let has_ipv4 = configured_sources.iter().any(std::net::IpAddr::is_ipv4);
    let has_ipv6 = configured_sources.iter().any(std::net::IpAddr::is_ipv6);
    match (has_ipv4, has_ipv6) {
        (true, true) => Err(
            "IPv4 and IPv6 tracker sources cannot share the current single peer listener".into(),
        ),
        (false, true) => Ok(std::net::IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED)),
        _ => Ok(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)),
    }
}

fn merge_dht_seeds(
    explicit: impl IntoIterator<Item = CompactNode>,
    persisted: impl IntoIterator<Item = RoutingNodeSnapshot>,
) -> Vec<CompactNode> {
    let mut node_ids = HashSet::new();
    let mut addresses = HashSet::new();
    let mut merged = Vec::new();
    for node in explicit
        .into_iter()
        .chain(persisted.into_iter().map(|node| CompactNode {
            id: node.id,
            address: node.address,
        }))
    {
        if node_ids.contains(&node.id) || addresses.contains(&node.address) {
            continue;
        }
        node_ids.insert(node.id);
        addresses.insert(node.address);
        merged.push(node);
    }
    merged
}

fn merge_dht_seeds6(
    explicit: impl IntoIterator<Item = CompactNode6>,
    persisted: impl IntoIterator<Item = RoutingNodeSnapshot6>,
) -> Vec<CompactNode6> {
    let mut node_ids = HashSet::new();
    let mut addresses = HashSet::new();
    let mut merged = Vec::new();
    for node in explicit
        .into_iter()
        .chain(persisted.into_iter().map(|node| CompactNode6 {
            id: node.id,
            address: node.address,
        }))
    {
        if node_ids.contains(&node.id) || addresses.contains(&node.address) {
            continue;
        }
        node_ids.insert(node.id);
        addresses.insert(node.address);
        merged.push(node);
    }
    merged
}

fn validate_private_magnet_tracker(
    private: bool,
    has_successful_tracker_announce: bool,
) -> Result<(), &'static str> {
    if private && !has_successful_tracker_announce {
        return Err("private magnet requires a successful tracker announce");
    }
    Ok(())
}

fn can_start_from_cached_v1_metadata(
    cached: Option<&crate::magnet_bootstrap::MagnetBootstrapResult>,
    hybrid_v2_topic: Option<&V2MagnetLink>,
) -> bool {
    cached.is_some_and(|bootstrap| !bootstrap.metainfo.private) && hybrid_v2_topic.is_none()
}

async fn spawn_configured_dht_runtime(
    runtime: DhtRuntimeConfig,
    local_node_id: [u8; 20],
    persisted_seeds: Vec<RoutingNodeSnapshot>,
    persisted_seeds6: Vec<RoutingNodeSnapshot6>,
) -> Result<(DhtRuntimeHandle, tokio::task::JoinHandle<DhtRuntimeState>), std::io::Error> {
    let DhtRuntimeConfig {
        socket,
        seeds,
        seeds6,
        bootstrap_hosts,
        query_timeout,
    } = runtime;
    let seeds = merge_dht_seeds(seeds, persisted_seeds);
    let seeds6 = merge_dht_seeds6(seeds6, persisted_seeds6);
    let (handle, task) = if seeds6.is_empty() {
        spawn_dht_runtime(socket, local_node_id, seeds, query_timeout)
    } else {
        let socket6 = UdpSocket::bind("[::]:0").await?;
        spawn_dht_runtime_with_ipv6_seeds(
            socket,
            socket6,
            local_node_id,
            seeds,
            seeds6,
            query_timeout,
        )
    };
    if !bootstrap_hosts.is_empty() {
        let result = bootstrap_ipv4(&handle, &bootstrap_hosts, &TokioDhtBootstrapResolver).await;
        for failure in &result.resolution.failures {
            tracing::warn!(
                host = %failure.endpoint.host,
                port = failure.endpoint.port,
                error = %failure.error,
                "DHT bootstrap DNS resolution failed"
            );
        }
        for failure in &result.query_failures {
            tracing::warn!(
                address = %failure.address,
                error = %failure.error,
                "DHT bootstrap query failed"
            );
        }
        tracing::info!(
            resolved_endpoints = result.resolution.addresses.len(),
            successful_responses = result.lookup.successful_responses,
            discovered_nodes = result.lookup.closest_nodes.len(),
            "DHT bootstrap finished"
        );
    }
    Ok((handle, task))
}

async fn start_deferred_dht_discovery(
    source: DhtDiscoverySource,
    runtime_data_manager: &RuntimeDataManager,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    listener_port: u16,
    refresh_interval: Option<Duration>,
    telemetry: crate::tracker::tracker_manager::TrackerTelemetry,
) -> Result<tokio::sync::mpsc::Receiver<PeerInfo>, Box<dyn Error>> {
    let (peers, receiver) = tokio::sync::mpsc::channel(256);
    let peer_cache_path = runtime_data_manager.data_path.clone();
    match source {
        DhtDiscoverySource::Shared(runtime) => {
            tokio::spawn(async move {
                let peer_cache = RuntimeDataManager::new(peer_cache_path);
                let mut routing_ready = runtime.shared_routing_ready();
                loop {
                    let round_started = tokio::time::Instant::now();
                    let attempt = telemetry.begin_discovery("dht");
                    let discovery =
                        discover_dht_into_peer_queue(&runtime, info_hash, listener_port, &peers);
                    let result = tokio::select! {
                        biased;
                        _ = peers.closed() => return,
                        result = discovery => result,
                    };
                    let refresh_at =
                        tokio::time::Instant::now() + refresh_interval.unwrap_or_default();
                    let empty = result.as_ref().is_ok_and(|result| {
                        result.discovery.peers.is_empty() && result.discovery.peers6.is_empty()
                    });
                    if !empty {
                        routing_ready = None;
                    }
                    match result {
                        Ok(result) => {
                            let mut candidates =
                                MagnetDhtDiscovery::from_lookup(result.discovery).peer_candidates;
                            retain_unique_usable_dht_peers(&mut candidates);
                            attempt.finish(Some(candidates.len()));
                            tracing::info!(info_hash = %hex::encode(info_hash),
                                candidates = candidates.len(), "download DHT discovery finished");
                            if let Err(error) =
                                persist_deferred_dht_peers(&peer_cache, info_hash, &candidates)
                                    .await
                            {
                                tracing::warn!(%error, "failed to persist deferred DHT peers");
                            }
                        }
                        Err(error) => {
                            attempt.finish(None);
                            tracing::warn!(info_hash = %hex::encode(info_hash),
                            %error, "deferred DHT discovery failed");
                        }
                    }
                    let Some(_) = refresh_interval else {
                        return;
                    };
                    tokio::select! {
                        biased;
                        _ = peers.closed() => return,
                        _ = wait_for_dht_refresh(refresh_at, round_started, &mut routing_ready) => {}
                    }
                }
            });
        }
        DhtDiscoverySource::Direct(runtime) => {
            let persisted_seeds = runtime_data_manager.load_dht_routing_snapshot().await?;
            let persisted_seeds6 = runtime_data_manager.load_dht_routing_snapshot6().await?;
            tokio::spawn(async move {
                let attempt = telemetry.begin_discovery("dht");
                let discovery = async {
                    let (handle, task) = spawn_configured_dht_runtime(
                        runtime,
                        local_peer_id,
                        persisted_seeds,
                        persisted_seeds6,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                    let result =
                        discover_dht_into_peer_queue(&handle, info_hash, listener_port, &peers)
                            .await;
                    drop(handle);
                    let actor_result = task.await.map_err(|error| error.to_string());
                    let result = result?;
                    actor_result?;
                    Ok::<_, String>(result)
                };
                let result = tokio::select! {
                    _ = peers.closed() => return,
                    result = discovery => result,
                };
                match result {
                    Ok(result) => {
                        let mut candidates =
                            MagnetDhtDiscovery::from_lookup(result.discovery).peer_candidates;
                        retain_unique_usable_dht_peers(&mut candidates);
                        attempt.finish(Some(candidates.len()));
                        let peer_cache = RuntimeDataManager::new(peer_cache_path);
                        if let Err(error) =
                            persist_deferred_dht_peers(&peer_cache, info_hash, &candidates).await
                        {
                            tracing::warn!(%error, "failed to persist deferred magnet DHT peers");
                        }
                    }
                    Err(error) => {
                        attempt.finish(None);
                        tracing::warn!(%error, "deferred direct magnet DHT discovery failed")
                    }
                }
            });
        }
    }
    Ok(receiver)
}

async fn wait_for_dht_refresh(
    refresh_at: tokio::time::Instant,
    round_started: tokio::time::Instant,
    routing_ready: &mut Option<tokio::sync::watch::Receiver<bool>>,
) {
    if let Some(mut ready) = routing_ready.take() {
        tokio::select! {
            _ = tokio::time::sleep_until(refresh_at) => return,
            is_ready = async { ready.wait_for(|ready| *ready).await.is_ok() } => {
                if is_ready {
                    tokio::time::sleep_until(refresh_at.min(round_started + Duration::from_secs(5))).await;
                    return;
                }
            }
        }
    }
    tokio::time::sleep_until(refresh_at).await;
}

async fn discover_dht_into_peer_queue(
    runtime: &DhtRuntimeHandle,
    info_hash: [u8; 20],
    listener_port: u16,
    peers: &tokio::sync::mpsc::Sender<PeerInfo>,
) -> Result<crate::dht::runtime::DiscoveryAndAnnounceResult, String> {
    let (sender, mut receiver) = tokio::sync::mpsc::channel(256);
    let discovery =
        runtime.discover_and_announce_streaming(info_hash, listener_port, Some(&sender));
    tokio::pin!(discovery);
    let mut seen = HashSet::new();
    let mut finished = None;
    loop {
        if receiver.is_empty()
            && let Some(result) = finished.take()
        {
            return result;
        }
        tokio::select! {
            biased;
            _ = peers.closed() => return Err("DHT peer receiver closed".into()),
            Some(address) = receiver.recv() => {
                let peer = PeerInfo { peer_id: None, ip: address.ip().to_string(), port: address.port() };
                if is_usable_magnet_peer(&peer)
                    && seen.len() < crate::peer::candidates::MAX_PEER_CANDIDATES
                    && seen.insert(address) {
                    tracing::debug!(info_hash = %hex::encode(info_hash), peer_ip = %peer.ip, peer_port = peer.port, "DHT peer discovered");
                    peers.send(peer).await.map_err(|_| "DHT peer receiver closed".to_owned())?;
                    tracing::debug!(info_hash = %hex::encode(info_hash), peer_ip = %address.ip(), peer_port = address.port(), "DHT peer queued");
                }
            }
            result = &mut discovery, if finished.is_none() => finished = Some(result),
        }
    }
}

fn observe_lsd_peers(
    mut input: tokio::sync::mpsc::Receiver<PeerInfo>,
    telemetry: crate::tracker::tracker_manager::TrackerTelemetry,
) -> tokio::sync::mpsc::Receiver<PeerInfo> {
    let (sender, receiver) = tokio::sync::mpsc::channel(20);
    tokio::spawn(async move {
        loop {
            let peer = tokio::select! { biased; _ = sender.closed() => return, peer = input.recv() => peer };
            let Some(peer) = peer else {
                return;
            };
            telemetry.record_discovery("lsd", 1);
            if sender.send(peer).await.is_err() {
                return;
            }
        }
    });
    receiver
}

fn retain_unique_usable_dht_peers(peers: &mut Vec<PeerInfo>) {
    let mut seen = HashSet::new();
    peers.retain(|peer| is_usable_magnet_peer(peer) && seen.insert((peer.ip.clone(), peer.port)));
}

async fn persist_deferred_dht_peers(
    runtime_data_manager: &RuntimeDataManager,
    info_hash: [u8; 20],
    peers: &[PeerInfo],
) -> Result<(), Box<dyn Error>> {
    if peers.is_empty() {
        return Ok(());
    }
    runtime_data_manager
        .merge_peers(
            info_hash,
            peers.iter().cloned().map(|peer| CachedPeer {
                peer,
                source: PeerSource::Dht,
                last_successful_at: None,
                last_verified_at: None,
            }),
        )
        .await?;
    Ok(())
}

fn merge_discovered_peer_receivers(
    receivers: impl IntoIterator<Item = Option<tokio::sync::mpsc::Receiver<PeerInfo>>>,
) -> Option<tokio::sync::mpsc::Receiver<PeerInfo>> {
    let mut receivers = receivers.into_iter().flatten().collect::<Vec<_>>();
    if receivers.is_empty() {
        return None;
    }
    if receivers.len() == 1 {
        return receivers.pop();
    }
    let (peers, merged) = tokio::sync::mpsc::channel(256);
    for mut receiver in receivers {
        let peers = peers.clone();
        tokio::spawn(async move {
            loop {
                let peer = tokio::select! {
                    biased;
                    _ = peers.closed() => return,
                    peer = receiver.recv() => peer,
                };
                let Some(peer) = peer else {
                    return;
                };
                if peers.send(peer).await.is_err() {
                    return;
                }
            }
        });
    }
    drop(peers);
    Some(merged)
}

pub async fn spawn_v2_dht_runtime(
    runtime: DhtRuntimeConfig,
    local_node_id: [u8; 20],
) -> Result<(DhtRuntimeHandle, tokio::task::JoinHandle<DhtRuntimeState>), std::io::Error> {
    spawn_configured_dht_runtime(runtime, local_node_id, Vec::new(), Vec::new()).await
}

async fn persist_dht_routing_snapshot(
    runtime: &DhtRuntimeHandle,
    runtime_data_manager: &RuntimeDataManager,
) -> Result<PathBuf, Box<dyn Error>> {
    let now_seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let snapshot = runtime
        .routing_snapshot_at(now_seconds)
        .await
        .map_err(std::io::Error::other)?;
    runtime_data_manager
        .save_dht_routing_snapshot(&snapshot)
        .await
}

async fn persist_dht_routing_snapshot6(
    runtime: &DhtRuntimeHandle,
    runtime_data_manager: &RuntimeDataManager,
) -> Result<PathBuf, Box<dyn Error>> {
    let now_seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let snapshot = runtime
        .routing_snapshot6_at(now_seconds)
        .await
        .map_err(std::io::Error::other)?;
    runtime_data_manager
        .save_dht_routing_snapshot6(&snapshot)
        .await
}

pub async fn run_torrent(
    source: String,
    download_directory: PathBuf,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<TorrentTaskResult, Box<dyn Error>> {
    let prepared = prepare_torrent(source, download_directory).await?;
    run_prepared_torrent(prepared, shutdown).await
}

pub async fn run_torrent_with_tracker_sources(
    source: String,
    download_directory: PathBuf,
    tracker_source_ips: Vec<std::net::IpAddr>,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<TorrentTaskResult, Box<dyn Error>> {
    let prepared =
        prepare_torrent_with_tracker_sources(source, download_directory, tracker_source_ips)
            .await?;
    run_prepared_torrent(prepared, shutdown).await
}

pub async fn prepare_torrent(
    source: String,
    download_directory: PathBuf,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_dht(source, download_directory, None).await
}

pub async fn prepare_torrent_with_tracker_sources(
    source: String,
    download_directory: PathBuf,
    tracker_source_ips: Vec<std::net::IpAddr>,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_dht_and_tracker_sources(
        source,
        download_directory,
        None,
        tracker_source_ips,
    )
    .await
}

pub async fn prepare_torrent_with_dht(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtRuntimeConfig>,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_dht_and_tracker_sources(
        source,
        download_directory,
        dht_runtime,
        Vec::new(),
    )
    .await
}

pub async fn prepare_torrent_with_dht_and_tracker_sources(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtRuntimeConfig>,
    tracker_source_ips: Vec<std::net::IpAddr>,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_dht_and_tracker_sources_and_mse(
        source,
        download_directory,
        dht_runtime,
        tracker_source_ips,
        false,
    )
    .await
}

pub async fn prepare_torrent_with_dht_and_tracker_sources_and_mse(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtRuntimeConfig>,
    tracker_source_ips: Vec<std::net::IpAddr>,
    mse_enabled: bool,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_dht_and_tracker_sources_and_mse_using_tracker(
        source,
        download_directory,
        dht_runtime,
        tracker_source_ips,
        mse_enabled,
        Arc::new(TrackerManager::new()),
        create_peer_id(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn prepare_torrent_with_dht_and_tracker_sources_and_mse_using_tracker(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtRuntimeConfig>,
    tracker_source_ips: Vec<std::net::IpAddr>,
    mse_enabled: bool,
    tracker: Arc<TrackerManager>,
    local_peer_id: [u8; 20],
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_discovery_and_cleanup(
        source,
        download_directory,
        dht_runtime.map(DhtDiscoverySource::Direct),
        tracker_source_ips,
        mse_enabled,
        None,
        None,
        None,
        tracker,
        local_peer_id,
        Vec::new(),
    )
    .await
}

pub async fn prepare_torrent_with_dht_handle(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtRuntimeHandle>,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_dht_handle_using_tracker(
        source,
        download_directory,
        dht_runtime,
        Arc::new(TrackerManager::new()),
        create_peer_id(),
    )
    .await
}

pub async fn prepare_torrent_with_dht_handle_using_tracker(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtRuntimeHandle>,
    tracker: Arc<TrackerManager>,
    local_peer_id: [u8; 20],
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_discovery_and_cleanup(
        source,
        download_directory,
        dht_runtime.map(DhtDiscoverySource::Shared),
        Vec::new(),
        false,
        None,
        None,
        None,
        tracker,
        local_peer_id,
        Vec::new(),
    )
    .await
}

pub async fn prepare_torrent_with_dht_handle_and_peer_listener(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtRuntimeHandle>,
    peer_listener: SharedPeerListener,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_dht_handle_and_services(
        source,
        download_directory,
        dht_runtime,
        peer_listener,
        None,
        None,
    )
    .await
}

pub async fn prepare_torrent_with_dht_handle_and_services(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtRuntimeHandle>,
    peer_listener: SharedPeerListener,
    lsd_service: Option<SharedLsdService>,
    utp_service: Option<SharedUtpService>,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_dht_handle_and_services_using_tracker(
        source,
        download_directory,
        dht_runtime,
        peer_listener,
        lsd_service,
        utp_service,
        Arc::new(TrackerManager::new()),
        create_peer_id(),
        Vec::new(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn prepare_torrent_with_dht_handle_and_services_using_tracker(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtRuntimeHandle>,
    peer_listener: SharedPeerListener,
    lsd_service: Option<SharedLsdService>,
    utp_service: Option<SharedUtpService>,
    tracker: Arc<TrackerManager>,
    local_peer_id: [u8; 20],
    metadata_public_trackers: Vec<String>,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_discovery_and_cleanup(
        source,
        download_directory,
        dht_runtime.map(DhtDiscoverySource::Shared),
        Vec::new(),
        false,
        Some(peer_listener),
        lsd_service,
        utp_service,
        tracker,
        local_peer_id,
        metadata_public_trackers,
    )
    .await
}

enum DhtDiscoverySource {
    Direct(DhtRuntimeConfig),
    Shared(DhtRuntimeHandle),
}

#[allow(clippy::too_many_arguments)]
async fn prepare_torrent_with_discovery_and_cleanup(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtDiscoverySource>,
    configured_tracker_source_ips: Vec<std::net::IpAddr>,
    mse_enabled: bool,
    shared_peer_listener: Option<SharedPeerListener>,
    shared_lsd_service: Option<SharedLsdService>,
    shared_utp_service: Option<SharedUtpService>,
    tracker: Arc<TrackerManager>,
    local_peer_id: [u8; 20],
    metadata_public_trackers: Vec<String>,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    // This public-wrapper path historically returned parsing errors directly,
    // then wrapped errors from actual preparation in io::Error::other.
    TrackerPreparationCleanup::for_source(&source, Arc::clone(&tracker), local_peer_id)?;
    let result = PreparationContext {
        dht_runtime,
        tracker_source_ips: configured_tracker_source_ips,
        mse_enabled,
        peer_listener: shared_peer_listener,
        lsd_service: shared_lsd_service,
        utp_service: shared_utp_service,
        tracker,
        local_peer_id,
        metadata_public_trackers,
    }
    .prepare(source, download_directory)
    .await;
    match result {
        Ok(PrepareOutcome::Ready(prepared)) => Ok(prepared),
        Ok(PrepareOutcome::ContinueMetadata(reason)) => {
            Err(std::io::Error::other(reason.to_string()).into())
        }
        Err(error) => Err(std::io::Error::other(error.to_string()).into()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn prepare_torrent_with_discovery(
    source: String,
    download_directory: PathBuf,
    mut dht_runtime: Option<DhtDiscoverySource>,
    configured_tracker_source_ips: Vec<std::net::IpAddr>,
    mse_enabled: bool,
    shared_peer_listener: Option<SharedPeerListener>,
    shared_lsd_service: Option<SharedLsdService>,
    shared_utp_service: Option<SharedUtpService>,
    tracker: Arc<TrackerManager>,
    local_peer_id: [u8; 20],
    metadata_public_trackers: Vec<String>,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    tracing::info!(
        source = %redact_source_for_log(&source),
        download_directory = %download_directory.display(),
        "download starting"
    );
    tokio::fs::create_dir_all(&download_directory).await?;
    let listener_ip = peer_listener_ip_for_tracker_sources(&configured_tracker_source_ips)?;
    let (shared_peer_listener, shared_utp_service) =
        match (shared_peer_listener, shared_utp_service) {
            (None, None) => {
                let (listener, utp) = crate::peer::transport::bind_peer_services_on_same_port(
                    listener_ip,
                    &[6881, 6882, 6883, 0],
                    Duration::from_secs(15),
                    1024 * 1024,
                )
                .await?;
                (Some(listener), Some(utp))
            }
            services => services,
        };
    let listener = match shared_peer_listener {
        Some(listener) => listener,
        None => {
            SharedPeerListener::bind(listener_ip, &[6881, 6882, 6883, 0], Duration::from_secs(15))
                .await?
        }
    };
    let listener_address = listener.local_addr()?;
    let utp_service = match shared_utp_service {
        Some(service) => {
            if service.local_addr()?.is_ipv4() != listener_address.is_ipv4() {
                return Err(
                    "shared uTP service address family does not match peer listener".into(),
                );
            }
            service
        }
        None => {
            SharedUtpService::bind_with_inbound_router(
                listener_address,
                listener.router(),
                listener.handshake_timeout(),
                1024 * 1024,
            )
            .await?
        }
    };
    let outbound_connector =
        OutboundPeerConnector::utp_then_tcp(utp_service, 1024 * 1024).with_mse(mse_enabled);
    let lsd_service = match shared_lsd_service {
        Some(service) => {
            if service.listener_port() != listener_address.port() {
                return Err("shared LSD service port does not match peer listener".into());
            }
            service
        }
        None => SharedLsdService::bind(listener_address).await?,
    };
    let tracker_source_ips =
        validate_tracker_source_ips(listener_address, &configured_tracker_source_ips)?;
    let mut runtime_data_manager = RuntimeDataManager::new(
        download_directory
            .join(".rbittorrent/files.json")
            .to_string_lossy()
            .into_owned(),
    )
    .with_split_checkpoints();
    runtime_data_manager.load_data().await?;
    let mut shared_dht_runtime = match &dht_runtime {
        Some(DhtDiscoverySource::Shared(handle)) => Some(handle.clone()),
        Some(DhtDiscoverySource::Direct(_)) | None => None,
    };

    let (
        metainfo,
        info_hash,
        verified_metadata,
        torrent_path,
        tracker_tiers,
        started_trackers,
        selected_tracker,
        bootstrap_response,
        mut static_peers,
        selected_pieces,
        hybrid_v2_metainfo,
        hybrid_v2_info_hash,
        http_seed_urls,
        web_seed_urls,
        mut deferred_discovery_peers,
    ) = if source.starts_with("magnet:") {
        let (magnet, hybrid_v2_topic) = match MagnetDocument::parse(&source)? {
            MagnetDocument::V1(magnet) => (magnet, None),
            MagnetDocument::Hybrid { v1, v2 } => (v1, Some(v2)),
            MagnetDocument::V2(_) => {
                return Err("pure v2 magnet must use the v2 prepare path".into());
            }
        };
        let cached_bootstrap = load_cached_magnet_bootstrap(&magnet, &runtime_data_manager).await?;
        // A hybrid magnet may still need BEP 52 piece layers from a peer. Until
        // those layers have their own cache, run normal bounded discovery so an
        // empty peer cache cannot make the otherwise valid metadata cache fail.
        let cached_fast_path =
            can_start_from_cached_v1_metadata(cached_bootstrap.as_ref(), hybrid_v2_topic.as_ref());
        let cached_private_metadata = cached_bootstrap
            .as_ref()
            .is_some_and(|bootstrap| bootstrap.metainfo.private);
        let cached_metadata_peers = runtime_data_manager.load_peers(magnet.info_hash).await?;
        let metadata_is_fresh = cached_bootstrap.is_none();
        let has_non_dht_metadata_source =
            !crate::magnet_bootstrap::metadata_allows_public_discovery(
                &magnet,
                &cached_metadata_peers,
            );
        tracker.telemetry().configure_discovery(
            dht_runtime.is_some()
                && !cached_private_metadata
                && (!metadata_is_fresh || !has_non_dht_metadata_source),
            false,
            false,
            false,
        );
        let mut deferred_discovery_peers = if cached_fast_path {
            match dht_runtime.take() {
                Some(source) => Some(
                    start_deferred_dht_discovery(
                        source,
                        &runtime_data_manager,
                        magnet.info_hash,
                        local_peer_id,
                        listener_address.port(),
                        None,
                        tracker.telemetry(),
                    )
                    .await?,
                ),
                None => None,
            }
        } else {
            None
        };
        let dht_discovery = if cached_fast_path
            || cached_private_metadata
            || (metadata_is_fresh && has_non_dht_metadata_source)
        {
            None
        } else {
            if metadata_is_fresh && dht_runtime.is_some() {
                tracing::warn!(
                    info_hash = %hex::encode(magnet.info_hash),
                    "trackerless magnet has no non-DHT metadata source; continuing DHT discovery"
                );
            }
            let mut discovery_attempt = dht_runtime
                .as_ref()
                .map(|_| tracker.telemetry().begin_discovery("dht"));
            match dht_runtime.take() {
                Some(DhtDiscoverySource::Direct(runtime)) => {
                    let persisted_seeds = runtime_data_manager.load_dht_routing_snapshot().await?;
                    let persisted_seeds6 =
                        runtime_data_manager.load_dht_routing_snapshot6().await?;
                    let (handle, task) = spawn_configured_dht_runtime(
                        runtime,
                        local_peer_id,
                        persisted_seeds,
                        persisted_seeds6,
                    )
                    .await?;
                    let result = handle
                        .discover_and_announce(magnet.info_hash, listener_address.port())
                        .await
                        .map_err(std::io::Error::other)?;
                    if !result.announce.failures.is_empty() {
                        tracing::warn!(
                            failures = result.announce.failures.len(),
                            "some direct DHT announce_peer requests failed"
                        );
                    }
                    if !result.announce6.failures.is_empty() {
                        tracing::warn!(
                            failures = result.announce6.failures.len(),
                            "some direct IPv6 DHT announce_peer requests failed"
                        );
                    }
                    let discovery = MagnetDhtDiscovery::from_lookup(result.discovery);
                    if let Some(attempt) = discovery_attempt.take() {
                        attempt.finish(Some(discovery.peer_candidates.len()));
                    }
                    let persistence = persist_dht_routing_snapshot(&handle, &runtime_data_manager)
                        .await
                        .map_err(|error| error.to_string());
                    let persistence6 =
                        persist_dht_routing_snapshot6(&handle, &runtime_data_manager)
                            .await
                            .map_err(|error| error.to_string());
                    drop(handle);
                    task.await?;
                    persistence.map_err(std::io::Error::other)?;
                    persistence6.map_err(std::io::Error::other)?;
                    Some(discovery)
                }
                Some(DhtDiscoverySource::Shared(runtime)) => {
                    let result = runtime
                        .discover_and_announce(magnet.info_hash, listener_address.port())
                        .await
                        .map_err(std::io::Error::other)?;
                    if !result.announce.failures.is_empty() {
                        tracing::warn!(
                            failures = result.announce.failures.len(),
                            "some DHT announce_peer requests failed"
                        );
                    }
                    if !result.announce6.failures.is_empty() {
                        tracing::warn!(
                            failures = result.announce6.failures.len(),
                            "some IPv6 DHT announce_peer requests failed"
                        );
                    }
                    let discovery = MagnetDhtDiscovery::from_lookup(result.discovery);
                    if let Some(attempt) = discovery_attempt.take() {
                        attempt.finish(Some(discovery.peer_candidates.len()));
                    }
                    Some(discovery)
                }
                None => None,
            }
        };
        let bootstrap = match cached_bootstrap {
            Some(bootstrap) if cached_fast_path => bootstrap,
            Some(_) | None => {
                crate::magnet_bootstrap::bootstrap_magnet_with_public_trackers(
                    &magnet,
                    &tracker,
                    &runtime_data_manager,
                    &outbound_connector,
                    dht_discovery.as_ref(),
                    hybrid_v2_topic.as_ref().map(V2MagnetLink::wire_info_hash),
                    local_peer_id,
                    listener_address.port(),
                    1024 * 1024,
                    Duration::from_secs(15),
                    Duration::from_secs(10),
                    Duration::from_secs(60),
                    &metadata_public_trackers,
                )
                .await?
            }
        };
        let hybrid_v2 = if let Some(v2_topic) = hybrid_v2_topic {
            let actual_v2_hash: [u8; 32] = sha2::Sha256::digest(&bootstrap.raw_info).into();
            if actual_v2_hash != v2_topic.info_hash {
                return Err("hybrid metadata does not match the btmh info hash".into());
            }
            let skeleton = MetainfoV2::skeleton_from_raw_info(&bootstrap.raw_info)?;
            let needs_piece_layers = skeleton
                .info
                .files
                .iter()
                .any(|file| file.length > skeleton.info.piece_length);
            let piece_layers = if needs_piece_layers {
                download_hybrid_piece_layers_from_candidates_with_connector(
                    &outbound_connector,
                    &bootstrap.peer_candidates,
                    v2_topic.wire_info_hash(),
                    local_peer_id,
                    &skeleton,
                    1024 * 1024,
                    Duration::from_secs(15),
                    Duration::from_secs(10),
                    Duration::from_secs(60),
                )
                .await?
            } else {
                BTreeMap::new()
            };
            let supported_tracker_tiers = magnet.tracker_tiers();
            let announce = supported_tracker_tiers
                .first()
                .and_then(|tier| tier.first())
                .cloned()
                .unwrap_or_default();
            let announce_list =
                (!supported_tracker_tiers.is_empty()).then_some(supported_tracker_tiers);
            let metainfo_v2 = skeleton.complete(announce, announce_list, piece_layers)?;
            validate_hybrid_file_alignment(&bootstrap.metainfo, &metainfo_v2)?;
            Some((metainfo_v2, v2_topic.info_hash))
        } else {
            None
        };
        validate_private_magnet_tracker(
            bootstrap.metainfo.private,
            bootstrap.tracker_announce.is_some(),
        )?;
        if deferred_discovery_peers.is_none()
            && metadata_is_fresh
            && has_non_dht_metadata_source
            && !bootstrap.metainfo.private
            && let Some(source) = dht_runtime.take()
        {
            deferred_discovery_peers = Some(
                start_deferred_dht_discovery(
                    source,
                    &runtime_data_manager,
                    magnet.info_hash,
                    local_peer_id,
                    listener_address.port(),
                    None,
                    tracker.telemetry(),
                )
                .await?,
            );
        }
        let selected_pieces = magnet.selected_piece_mask(&bootstrap.metainfo.info)?;
        let (tracker_tiers, started_trackers, selected_tracker, response, static_peers) =
            match bootstrap.tracker_announce {
                Some(announce) => (
                    announce.tracker_tiers,
                    announce.started_trackers,
                    Some(announce.selected_tracker),
                    Some(announce.response),
                    Vec::new(),
                ),
                None if deferred_magnet_tracker_response(
                    cached_fast_path,
                    !magnet.tracker_tiers().is_empty(),
                    &bootstrap.peer_candidates,
                )
                .is_some() =>
                {
                    let peers = bootstrap.peer_candidates;
                    let static_peers = peers.clone();
                    let response = deferred_magnet_tracker_response(true, true, &peers)
                        .expect("guard checked deferred tracker response eligibility");
                    (
                        magnet.tracker_tiers(),
                        HashSet::new(),
                        None,
                        Some(response),
                        static_peers,
                    )
                }
                None => (
                    magnet.tracker_tiers(),
                    HashSet::new(),
                    None,
                    None,
                    bootstrap.peer_candidates,
                ),
            };
        let (hybrid_v2_metainfo, hybrid_v2_info_hash) = match hybrid_v2 {
            Some((metainfo, info_hash)) => (Some(metainfo), Some(info_hash)),
            None => (None, None),
        };
        (
            bootstrap.metainfo,
            magnet.info_hash,
            Some(bootstrap.raw_info),
            None,
            tracker_tiers,
            started_trackers,
            selected_tracker,
            response,
            static_peers,
            selected_pieces,
            hybrid_v2_metainfo,
            hybrid_v2_info_hash,
            Vec::new(),
            Vec::new(),
            deferred_discovery_peers,
        )
    } else {
        let torrent_path = PathBuf::from(&source);
        let encoded = tokio::fs::read(&torrent_path).await?;
        let (info_start, info_end) = BencodeValue::location_value(&encoded, b"info")?;
        let verified_metadata = encoded[info_start..info_end].to_vec();
        let http_seed_urls = parse_http_seed_urls(&encoded)?;
        let web_seed_urls = parse_web_seed_urls(&encoded)?;
        let (metainfo, info_hash, hybrid_v2_metainfo, hybrid_v2_info_hash) =
            match MetainfoDocument::parse(&encoded)? {
                MetainfoDocument::V1 {
                    metainfo,
                    info_hash,
                } => (metainfo, info_hash, None, None),
                MetainfoDocument::Hybrid {
                    metainfo_v1,
                    metainfo_v2,
                    v1_info_hash,
                    v2_info_hash,
                } => (
                    metainfo_v1,
                    v1_info_hash,
                    Some(metainfo_v2),
                    Some(v2_info_hash),
                ),
                MetainfoDocument::V2 { .. } => {
                    return Err("pure v2 torrent must use the v2 prepare path".into());
                }
            };
        let tracker_tiers = metainfo.tracker_tiers();
        let selected_pieces = vec![true; metainfo.info.pieces.len()];
        (
            metainfo,
            info_hash,
            Some(verified_metadata),
            Some(torrent_path),
            tracker_tiers,
            HashSet::new(),
            None,
            None,
            Vec::new(),
            selected_pieces,
            hybrid_v2_metainfo,
            hybrid_v2_info_hash,
            http_seed_urls,
            web_seed_urls,
            None,
        )
    };

    let decentralized_discovery = !metainfo.private;
    if !decentralized_discovery {
        shared_dht_runtime = None;
        static_peers.clear();
    }
    let mut cached_peer_candidates = if decentralized_discovery && !source.starts_with("magnet:") {
        match runtime_data_manager.load_peers(info_hash).await {
            Ok(peers) => peers
                .into_iter()
                .map(|cached| {
                    let mut peer = cached.peer;
                    // Cached identities can change when a remote client restarts.
                    // Fresh tracker and explicit-peer constraints stay outside this cache path.
                    peer.peer_id = None;
                    peer
                })
                .collect::<Vec<_>>(),
            Err(_) => {
                tracing::warn!("ignoring unreadable peer cache during torrent preparation");
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };
    let local_dht_port = shared_dht_runtime
        .as_ref()
        .map(|handle| handle.local_address().port());
    let initial_dht_collection = match (&shared_dht_runtime, decentralized_discovery) {
        (Some(runtime), true) => {
            bootstrap_metainfo_nodes(&metainfo, runtime, &TokioMetainfoNodeResolver).await
        }
        (Some(_), false) | (None, _) => DhtCandidateCollection::default(),
    };
    if let Some(runtime) = &shared_dht_runtime
        && !initial_dht_collection.verified_nodes.is_empty()
    {
        let discovered = discover_and_announce_peers_from_verified_nodes(
            runtime,
            info_hash,
            listener_address.port(),
            &initial_dht_collection.verified_nodes,
        )
        .await;
        tracker
            .telemetry()
            .record_discovery("dht", discovered.len());
        let mut known: HashSet<_> = static_peers
            .iter()
            .map(|peer| (peer.ip.clone(), peer.port))
            .collect();
        static_peers.extend(
            discovered
                .into_iter()
                .filter(|peer| known.insert((peer.ip.clone(), peer.port))),
        );
    }

    if decentralized_discovery && source.starts_with("magnet:") {
        let explicit = crate::magnet::MagnetLink::parse(&source)?.peer_candidates(&[]);
        let endpoints: HashSet<_> = explicit.iter().map(|p| (p.ip.clone(), p.port)).collect();
        cached_peer_candidates.extend(
            static_peers
                .drain(..)
                .filter(|p| !endpoints.contains(&(p.ip.clone(), p.port))),
        );
        static_peers = explicit;
    } else if decentralized_discovery {
        // Bootstrap DHT hints are ordinary candidates, never permanent static peers.
        cached_peer_candidates.append(&mut static_peers);
    }

    let mut file = create_file_item(
        torrent_path.as_deref(),
        &download_directory,
        metainfo,
        info_hash,
        selected_pieces,
    );
    if let Some(v2_info_hash) = hybrid_v2_info_hash {
        file.id = TorrentIdentity::Hybrid {
            v1: info_hash,
            v2: v2_info_hash,
        }
        .persistent_id();
    }
    let file_id = file.id.clone();
    runtime_data_manager.add_file(file).await?;
    let mut file = runtime_data_manager
        .files
        .remove(&file_id)
        .ok_or("runtime data manager did not retain the download task")?;
    if !http_seed_urls.is_empty() {
        let completed = download_from_http_seeds_with_checkpoint(
            &reqwest::Client::new(),
            &http_seed_urls,
            info_hash,
            &mut file,
            hybrid_v2_metainfo.as_ref(),
            &runtime_data_manager,
        )
        .await?;
        tracing::info!(completed, "downloaded pieces from BEP 17 HTTP seeds");
    }
    if !web_seed_urls.is_empty() {
        let completed = download_from_web_seeds_with_checkpoint(
            &reqwest::Client::new(),
            &web_seed_urls,
            &mut file,
            hybrid_v2_metainfo.as_ref(),
            &runtime_data_manager,
        )
        .await?;
        tracing::info!(completed, "downloaded pieces from BEP 19 web seeds");
    }
    let mut shared_state = SharedDownloadState::from_file_manager(FileManager::new(file));
    shared_state.discovery_telemetry = tracker.telemetry();
    if let Some(metainfo_v2) = hybrid_v2_metainfo {
        shared_state = shared_state.with_hybrid_v2_metainfo(metainfo_v2)?;
    }
    if let Some(v2_info_hash) = hybrid_v2_info_hash {
        shared_state = shared_state
            .with_hybrid_v2_wire_info_hash(Metainfo::truncate_v2_info_hash(v2_info_hash));
    }
    let shared_state = Arc::new(tokio::sync::Mutex::new(shared_state));
    let runtime_data_manager = Arc::new(runtime_data_manager);
    let routed_inbound = listener.register(info_hash, 20).await?;
    let lsd_peers = match decentralized_discovery {
        true => match lsd_service.register(info_hash, 20).await {
            Ok(peers) => Some(observe_lsd_peers(peers, tracker.telemetry())),
            Err(error) => {
                listener.unregister(&info_hash).await;
                return Err(std::io::Error::other(error).into());
            }
        },
        false => None,
    };
    if !source.starts_with("magnet:")
        && decentralized_discovery
        && let Some(runtime) = &shared_dht_runtime
    {
        // Metainfo nodes are bootstrap hints, not a prerequisite for using the shared table.
        // Repeat after cold bootstrap and later swarm changes without delaying prepare.
        deferred_discovery_peers = Some(
            start_deferred_dht_discovery(
                DhtDiscoverySource::Shared(runtime.clone()),
                &runtime_data_manager,
                info_hash,
                local_peer_id,
                listener_address.port(),
                Some(Duration::from_secs(60)),
                tracker.telemetry(),
            )
            .await?,
        );
    }
    let cached_peers = if cached_peer_candidates.is_empty() {
        None
    } else {
        // Cached endpoints use the same bounded candidate pool and backoff as live discovery.
        // They are not explicit/static peers and must not acquire its rapid retry semantics.
        let (sender, receiver) = tokio::sync::mpsc::channel(256);
        tokio::spawn(async move {
            for peer in cached_peer_candidates {
                if sender.send(peer).await.is_err() {
                    break;
                }
            }
        });
        Some(receiver)
    };
    let lsd_peers =
        merge_discovered_peer_receivers([lsd_peers, deferred_discovery_peers, cached_peers]);
    let magnet_tracker_lifecycle =
        source.starts_with("magnet:") && !tracker_tiers.is_empty() && decentralized_discovery;

    tracing::info!(
        info_hash = %hex::encode(info_hash),
        peer_listener = %listener_address,
        "torrent initialized"
    );
    Ok(PreparedTorrent {
        input: TorrentTaskInput {
            runtime_data_manager,
            tracker,
            tracker_tiers,
            started_trackers,
            selected_tracker,
            tracker_source_ips,
            bootstrap_response,
            magnet_tracker_lifecycle,
            public_tracker_discovery: false,
            static_peers,
            listener,
            outbound_connector,
            routed_inbound,
            info_hash,
            local_peer_id,
            local_dht_port,
            lsd_service,
            lsd_peers,
            dht_runtime: shared_dht_runtime,
            initial_dht_candidates: initial_dht_collection.candidates,
            initial_verified_dht_nodes: initial_dht_collection.verified_nodes,
            initial_verified_dht_nodes6: initial_dht_collection.verified_nodes6,
            initial_dht_candidate_failures: initial_dht_collection.failures,
            manual_peer_batches: None,
            verified_metadata,
            shared_state,
        },
        listener_address,
    })
}

pub async fn run_prepared_torrent(
    prepared: PreparedTorrent,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<TorrentTaskResult, Box<dyn Error>> {
    let listener_address = prepared.listener_address;
    let info_hash = prepared.input.info_hash;
    let listener = prepared.input.listener.clone();
    let lsd_service = prepared.input.lsd_service.clone();
    let result = run_torrent_task(prepared.input, shutdown)
        .await
        .map_err(|error| error.to_string());
    listener.unregister(&info_hash).await;
    lsd_service.unregister(&info_hash).await;
    let mut result = result.map_err(std::io::Error::other)?;
    result.listener_address = listener_address;
    Ok(result)
}

fn merge_peer_batch_receivers(
    primary: tokio::sync::mpsc::Receiver<Vec<PeerInfo>>,
    secondary: Option<tokio::sync::mpsc::Receiver<Vec<PeerInfo>>>,
) -> tokio::sync::mpsc::Receiver<Vec<PeerInfo>> {
    let Some(mut secondary) = secondary else {
        return primary;
    };
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    let mut primary = primary;
    let primary_sender = sender.clone();
    tokio::spawn(async move {
        while let Some(batch) = primary.recv().await {
            if primary_sender.send(batch).await.is_err() {
                return;
            }
        }
    });
    tokio::spawn(async move {
        while let Some(batch) = secondary.recv().await {
            if sender.send(batch).await.is_err() {
                return;
            }
        }
    });
    receiver
}

pub async fn run_torrent_task(
    mut input: TorrentTaskInput,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<TorrentTaskResult, Box<dyn Error>> {
    let mut initial_dht_candidates = std::mem::take(&mut input.initial_dht_candidates);
    let mut initial_verified_dht_nodes = std::mem::take(&mut input.initial_verified_dht_nodes);
    let mut initial_verified_dht_nodes6 = std::mem::take(&mut input.initial_verified_dht_nodes6);
    let mut initial_dht_candidate_failures =
        std::mem::take(&mut input.initial_dht_candidate_failures);
    let (dht_candidates, dht_candidate_collector) =
        start_dht_candidate_collector(input.dht_runtime.clone(), shutdown.subscribe());
    let lsd_peers = input.lsd_peers.take();
    let has_lsd_peer_source = lsd_peers.is_some();
    let file = input.shared_state.lock().await.file_manager.file().clone();

    let mut tracker_request = TrackerRequestParam {
        info_hash: input.info_hash,
        peer_id: input.local_peer_id,
        ip: None,
        port: 0,
        uploaded: 0,
        downloaded: 0,
        left: file.left,
        event: Some(TrackerAnnouncementEvent::Started),
    };
    tracker_request.mark_partial_seed(file.is_partial_seed());
    tracker_request.set_port_from_listener(input.listener.listener())?;

    let used_bootstrap_response = input.bootstrap_response.is_some();
    let (selected_tracker, initial_response) = match (
        input.bootstrap_response,
        input.static_peers.is_empty(),
    ) {
        (Some(response), _) => (input.selected_tracker.take(), Some(response)),
        (None, true) => {
            let announce = if input.public_tracker_discovery && input.tracker_source_ips.is_empty()
            {
                input
                    .tracker
                    .request_public_tiers_for_peers(
                        &mut input.tracker_tiers,
                        &tracker_request,
                        &mut input.started_trackers,
                    )
                    .await
            } else if input.public_tracker_discovery {
                input
                    .tracker
                    .request_public_tiers_for_peers_from_sources(
                        &mut input.tracker_tiers,
                        &input.tracker_source_ips,
                        &tracker_request,
                        &mut input.started_trackers,
                    )
                    .await
            } else if input.tracker_source_ips.is_empty() {
                input
                    .tracker
                    .request_tiers(
                        &mut input.tracker_tiers,
                        &tracker_request,
                        &mut input.started_trackers,
                    )
                    .await
            } else {
                input
                    .tracker
                    .request_tiers_from_sources(
                        &mut input.tracker_tiers,
                        &input.tracker_source_ips,
                        &tracker_request,
                        &mut input.started_trackers,
                    )
                    .await
            };
            match announce {
                Ok((tracker_url, response)) => {
                    tracing::info!(tracker = %redact_tracker_url(&tracker_url), "selected tracker for initial announce");
                    (Some(tracker_url), Some(response))
                }
                Err(error) if has_lsd_peer_source => {
                    tracing::warn!(%error, "initial tracker announce failed; continuing with LSD");
                    (None, None)
                }
                Err(error) => return Err(error),
            }
        }
        (None, false) => (None, None),
    };

    if let Some(TrackerResponse::Success(success)) = &initial_response {
        tracing::info!(
            interval = success.interval,
            peers = success.peers.len(),
            "initial tracker announce succeeded"
        );
    }

    let mut initial_response = initial_response;
    if used_bootstrap_response
        && let Some(TrackerResponse::Success(success)) = &mut initial_response
    {
        success.peers.extend(
            input
                .tracker
                .announce_discovered_local_trackers(
                    success.external_ip,
                    &tracker_request,
                    &input.tracker_source_ips,
                )
                .await,
        );
    }

    let (peer_service, outbound_failures) = match initial_response {
        Some(initial_response) => {
            let result = run_bep03_lifecycle(
                input.runtime_data_manager,
                input.outbound_connector,
                input.static_peers,
                &input.tracker,
                &TokioTrackerSleeper,
                input.tracker_tiers,
                input.started_trackers,
                input.tracker_source_ips,
                &tracker_request,
                selected_tracker,
                input.magnet_tracker_lifecycle,
                input.public_tracker_discovery,
                initial_response,
                input.listener.listener(),
                Some(&mut input.routed_inbound),
                input.info_hash,
                input.local_peer_id,
                input.local_dht_port,
                dht_candidates,
                lsd_peers,
                input.manual_peer_batches.take(),
                input.verified_metadata,
                file,
                Some(Arc::clone(&input.shared_state)),
                1024 * 1024,
                Duration::from_secs(15),
                Duration::from_secs(60),
                20,
                40,
                Duration::from_secs(10),
                shutdown,
            )
            .await?;
            (result.peer_service, result.outbound_failures)
        }
        None => {
            input
                .shared_state
                .lock()
                .await
                .configure_tex_trackers(file.metainfo.private, std::iter::empty());
            let (tex_peer_sender, tex_peer_receiver) = tokio::sync::mpsc::channel(1);
            let tex_worker = watch_tex_tracker_candidates(
                &input.tracker,
                Arc::clone(&input.shared_state),
                tracker_request.clone(),
                tex_peer_sender,
                shutdown.subscribe(),
            );
            let lifecycle = async {
                run_static_peer_lifecycle(
                    input.runtime_data_manager,
                    input.outbound_connector,
                    input.static_peers,
                    input.listener.listener(),
                    Some(&mut input.routed_inbound),
                    input.info_hash,
                    input.local_peer_id,
                    input.local_dht_port,
                    dht_candidates,
                    lsd_peers,
                    Some(merge_peer_batch_receivers(
                        tex_peer_receiver,
                        input.manual_peer_batches.take(),
                    )),
                    input.verified_metadata,
                    file,
                    Some(Arc::clone(&input.shared_state)),
                    1024 * 1024,
                    Duration::from_secs(15),
                    Duration::from_secs(60),
                    20,
                    40,
                    Duration::from_secs(10),
                    shutdown,
                )
                .await
                .map_err(|error| error.to_string())
            };
            let (result, tex_result) = tokio::join!(lifecycle, tex_worker);
            let result = result.map_err(std::io::Error::other)?;
            tex_result.map_err(std::io::Error::other)?;
            (result.peer_service, result.outbound_failures)
        }
    };
    let mut dht_collection = match dht_candidate_collector {
        Some(collector) => collector.await?,
        None => DhtCandidateCollection {
            candidates: Vec::new(),
            verified_nodes: Vec::new(),
            verified_nodes6: Vec::new(),
            failures: Vec::new(),
        },
    };
    initial_dht_candidates.append(&mut dht_collection.candidates);
    initial_verified_dht_nodes.append(&mut dht_collection.verified_nodes);
    initial_verified_dht_nodes6.append(&mut dht_collection.verified_nodes6);
    initial_dht_candidate_failures.append(&mut dht_collection.failures);

    Ok(TorrentTaskResult {
        info_hash: input.info_hash,
        listener_address: input.listener.local_addr()?,
        peer_service,
        outbound_failures,
        dht_candidates: initial_dht_candidates,
        verified_dht_nodes: initial_verified_dht_nodes,
        verified_dht_nodes6: initial_verified_dht_nodes6,
        dht_candidate_failures: initial_dht_candidate_failures,
    })
}

fn start_dht_candidate_collector(
    runtime: Option<DhtRuntimeHandle>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> (
    Option<tokio::sync::mpsc::Sender<std::net::SocketAddr>>,
    Option<tokio::task::JoinHandle<DhtCandidateCollection>>,
) {
    if let Some(runtime) = runtime {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(256);
        let collector = tokio::spawn(async move {
            let mut candidates = Vec::new();
            let mut verified_nodes = Vec::new();
            let mut verified_nodes6 = Vec::new();
            let mut failures = Vec::new();
            let mut seen = HashSet::new();
            loop {
                if *shutdown.borrow() {
                    break;
                }
                let candidate = tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() { break; }
                        continue;
                    }
                    candidate = receiver.recv() => match candidate {
                        Some(candidate) => candidate,
                        None => break,
                    },
                };
                if seen.len() >= 4096 || !seen.insert(candidate) {
                    continue;
                }
                candidates.push(candidate);
                let verify = async {
                    match candidate {
                        std::net::SocketAddr::V4(address) => {
                            match verify_dht_candidate(&runtime, address).await {
                                Ok(node) => verified_nodes.push(node),
                                Err(error) => failures.push(DhtCandidateFailure {
                                    address: candidate,
                                    error,
                                }),
                            }
                        }
                        std::net::SocketAddr::V6(address) => {
                            match verify_dht_candidate6(&runtime, address).await {
                                Ok(node) => verified_nodes6.push(node),
                                Err(error) => failures.push(DhtCandidateFailure {
                                    address: candidate,
                                    error,
                                }),
                            }
                        }
                    }
                };
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => break,
                    () = verify => (),
                }
            }
            tracing::info!(
                candidates = candidates.len(),
                verified = verified_nodes.len() + verified_nodes6.len(),
                "download DHT candidate verification ended"
            );
            DhtCandidateCollection {
                candidates,
                verified_nodes,
                verified_nodes6,
                failures,
            }
        });
        (Some(sender), Some(collector))
    } else {
        (None, None)
    }
}

async fn verify_dht_candidate(
    runtime: &DhtRuntimeHandle,
    address: std::net::SocketAddrV4,
) -> Result<CompactNode, String> {
    let crate::dht::krpc::KrpcMessage::PingResponse { node_id, .. } = runtime.ping(address).await?
    else {
        return Err("DHT ping returned an unexpected message".to_string());
    };
    let node = CompactNode {
        id: node_id,
        address,
    };
    runtime.record_verified_node(node).await?;
    Ok(node)
}

async fn verify_dht_candidate6(
    runtime: &DhtRuntimeHandle,
    address: std::net::SocketAddrV6,
) -> Result<CompactNode6, String> {
    let crate::dht::krpc::KrpcMessage::PingResponse { node_id, .. } =
        runtime.ping6(address).await?
    else {
        return Err("IPv6 DHT ping returned an unexpected message".to_string());
    };
    Ok(CompactNode6 {
        id: node_id,
        address,
    })
}

async fn bootstrap_metainfo_nodes<R: MetainfoNodeResolver>(
    metainfo: &Metainfo,
    runtime: &DhtRuntimeHandle,
    resolver: &R,
) -> DhtCandidateCollection {
    let resolution = metainfo.resolve_ipv4_node_addresses(resolver).await;
    for failure in resolution.failures {
        tracing::warn!(
            host = %failure.node.host,
            port = failure.node.port,
            error = %failure.error,
            "torrent DHT node resolution failed"
        );
    }
    let mut collection = DhtCandidateCollection::default();
    for address in resolution.addresses {
        collection.candidates.push(address.into());
        match verify_dht_candidate(runtime, address).await {
            Ok(node) => collection.verified_nodes.push(node),
            Err(error) => collection.failures.push(DhtCandidateFailure {
                address: address.into(),
                error,
            }),
        }
    }
    collection
}

async fn discover_and_announce_peers_from_verified_nodes(
    runtime: &DhtRuntimeHandle,
    info_hash: [u8; 20],
    peer_port: u16,
    nodes: &[CompactNode],
) -> Vec<PeerInfo> {
    let result = runtime
        .discover_and_announce_from(info_hash, peer_port, nodes.iter().copied())
        .await;
    let Ok(result) = result else {
        tracing::warn!(error = %result.unwrap_err(), "torrent nodes DHT discovery failed");
        return Vec::new();
    };
    if !result.announce.failures.is_empty() {
        tracing::warn!(
            failures = result.announce.failures.len(),
            "some torrent nodes announce_peer requests failed"
        );
    }
    MagnetDhtDiscovery::from_lookup(result.discovery).peer_candidates
}

fn total_size(metainfo: &Metainfo) -> u64 {
    match &metainfo.info.file_info {
        MetainfoFile::File(file) => file.length,
        MetainfoFile::Directory(directory) => directory.files.iter().map(|file| file.length).sum(),
    }
}

fn create_file_item(
    torrent_path: Option<&Path>,
    download_directory: &Path,
    metainfo: Metainfo,
    info_hash: [u8; 20],
    selected_pieces: Vec<bool>,
) -> FileItem {
    let total_size = total_size(&metainfo);
    let piece_count = metainfo.info.pieces.len();
    let mut file = FileItem {
        id: hex::encode(info_hash),
        metainfo,
        metainfo_file_path: torrent_path.map(|path| path.to_string_lossy().into_owned()),
        dir_path: Some(download_directory.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size,
        downloaded: 0,
        uploaded: 0,
        left: total_size,
        selected_pieces,
        finished_pieces: vec![false; piece_count],
        verified_pieces: vec![false; piece_count],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    };
    file.refresh_selection_progress();
    file
}

pub fn create_peer_id() -> [u8; 20] {
    let seed = format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let digest = Sha1::digest(seed.as_bytes());
    let random_suffix = hex::encode(digest);
    let mut peer_id = [0; 20];
    peer_id[..8].copy_from_slice(b"-RB0001-");
    peer_id[8..].copy_from_slice(&random_suffix.as_bytes()[..12]);
    peer_id
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bittorrent_value::BittorrentValue;
    use crate::metainfo::calculate_v2_file_root;
    use crate::peer::message::PeerMessage;
    use std::collections::{BTreeMap, HashMap};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn log_source_redacts_magnet_and_remote_url_secrets() {
        let magnet = redact_source_for_log(concat!(
            "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
            "&dn=private-name&tr=https%3A%2F%2Ftracker.example%2Fpasskey%2Fannounce%3Ftoken%3Dsecret"
        ));
        assert_eq!(
            magnet,
            "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213"
        );
        assert!(!magnet.contains("private-name"));
        assert!(!magnet.contains("passkey"));
        assert!(!magnet.contains("secret"));

        let remote = redact_source_for_log(
            "https://alice:password@example.test/private/file.torrent?token=secret#fragment",
        );
        assert_eq!(remote, "https://example.test/<redacted>");

        let source = concat!(
            "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
            "&dn=private-name&tr=https%3A%2F%2Ftracker.example%2Fpasskey%2Fannounce%3Ftoken%3Dsecret"
        );
        let error = redact_source_error_text(
            "request to https://tracker.example/passkey/announce?token=secret timed out for private-name",
            source,
        );
        assert!(error.contains("timed out"));
        assert!(!error.contains("passkey"));
        assert!(!error.contains("token=secret"));
        assert!(!error.contains("private-name"));
    }

    #[test]
    fn cached_magnet_without_static_peers_starts_short_deferred_tracker_lifecycle() {
        let Some(TrackerResponse::Success(empty)) =
            deferred_magnet_tracker_response(true, true, &[])
        else {
            panic!("cached metadata should enter the lifecycle before network discovery")
        };
        assert_eq!(empty.interval, 1);
        assert!(empty.peers.is_empty());
        let peer = PeerInfo {
            peer_id: None,
            ip: "192.0.2.1".to_owned(),
            port: 6881,
        };
        let Some(TrackerResponse::Success(response)) =
            deferred_magnet_tracker_response(true, true, std::slice::from_ref(&peer))
        else {
            panic!("cached static peer should enable deferred tracker discovery")
        };
        assert_eq!(response.interval, 1);
        assert_eq!(response.peers, [peer]);
    }

    #[tokio::test]
    async fn cached_public_magnet_retains_original_tracker_tiers_and_clears_runtime_peer_id() {
        let directory = tempfile::tempdir().unwrap();
        let download_directory = directory.path().join("download");
        let raw_info = BencodeValue::Dict(BTreeMap::from([
            (b"length".to_vec(), BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                BencodeValue::String(b"cached.txt".to_vec()),
            ),
            (b"piece length".to_vec(), BencodeValue::Integer(3)),
            (b"pieces".to_vec(), BencodeValue::String(vec![7; 20])),
        ]))
        .encode();
        let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
        let manager = RuntimeDataManager::new(
            download_directory
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        manager.save_metadata(info_hash, &raw_info).await.unwrap();
        manager
            .save_peers(
                info_hash,
                &[crate::file_manager::CachedPeer {
                    peer: PeerInfo {
                        peer_id: Some([9; 20]),
                        ip: "127.0.0.1".to_owned(),
                        port: 65534,
                    },
                    source: crate::file_manager::PeerSource::SuccessfulConnection,
                    last_successful_at: Some(1),
                    last_verified_at: None,
                }],
            )
            .await
            .unwrap();
        let tracker = "http://127.0.0.1:9/private/announce?token=secret";
        let source = format!(
            "magnet:?xt=urn:btih:{}&tr={}",
            hex::encode(info_hash),
            urlencoding::encode(tracker)
        );

        let prepared = tokio::time::timeout(
            Duration::from_secs(2),
            prepare_torrent(source, download_directory),
        )
        .await
        .expect("cached metadata must not wait for its tracker")
        .unwrap();

        assert_eq!(prepared.input.tracker_tiers, [vec![tracker.to_owned()]]);
        assert!(prepared.input.static_peers.is_empty());
        let Some(TrackerResponse::Success(response)) = &prepared.input.bootstrap_response else {
            panic!("cached peers should enter the tracker lifecycle immediately")
        };
        assert_eq!(response.peers[0].peer_id, None);
        assert_eq!(
            manager.load_peers(info_hash).await.unwrap()[0].peer.peer_id,
            Some([9; 20])
        );
    }

    #[tokio::test]
    async fn cached_hybrid_metadata_without_cached_peers_still_discovers_piece_layer_peer() {
        use crate::metainfo::{calculate_v2_piece_hash, calculate_v2_root_from_piece_layer};
        use crate::peer::handshake::Handshake;

        let directory = tempfile::tempdir().unwrap();
        let download_directory = directory.path().join("download");
        let piece_length = 16 * 1024_u64;
        let data = [
            vec![1_u8; piece_length as usize],
            vec![2_u8; piece_length as usize],
        ]
        .concat();
        let v1_pieces = data
            .chunks(piece_length as usize)
            .flat_map(|piece| Sha1::digest(piece).to_vec())
            .collect::<Vec<_>>();
        let piece_hashes = data
            .chunks(piece_length as usize)
            .map(|piece| calculate_v2_piece_hash(piece, piece_length).unwrap())
            .collect::<Vec<_>>();
        let pieces_root =
            calculate_v2_root_from_piece_layer(&piece_hashes, data.len() as u64, piece_length)
                .unwrap();
        let raw_info = BencodeValue::Dict(BTreeMap::from([
            (
                b"file tree".to_vec(),
                BencodeValue::Dict(BTreeMap::from([(
                    b"file.bin".to_vec(),
                    BencodeValue::Dict(BTreeMap::from([(
                        Vec::new(),
                        BencodeValue::Dict(BTreeMap::from([
                            (b"length".to_vec(), BencodeValue::Integer(data.len() as i64)),
                            (
                                b"pieces root".to_vec(),
                                BencodeValue::String(pieces_root.to_vec()),
                            ),
                        ])),
                    )])),
                )])),
            ),
            (
                b"files".to_vec(),
                BencodeValue::List(vec![BencodeValue::Dict(BTreeMap::from([
                    (b"length".to_vec(), BencodeValue::Integer(data.len() as i64)),
                    (
                        b"path".to_vec(),
                        BencodeValue::List(vec![BencodeValue::String(b"file.bin".to_vec())]),
                    ),
                ]))]),
            ),
            (b"meta version".to_vec(), BencodeValue::Integer(2)),
            (
                b"name".to_vec(),
                BencodeValue::String(b"cached-hybrid".to_vec()),
            ),
            (
                b"piece length".to_vec(),
                BencodeValue::Integer(piece_length as i64),
            ),
            (b"pieces".to_vec(), BencodeValue::String(v1_pieces)),
        ]))
        .encode();
        let v1_info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
        let v2_info_hash: [u8; 32] = sha2::Sha256::digest(&raw_info).into();
        let v2_wire_info_hash = Metainfo::truncate_v2_info_hash(v2_info_hash);
        let manager = RuntimeDataManager::new(
            download_directory
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        manager
            .save_metadata(v1_info_hash, &raw_info)
            .await
            .unwrap();
        assert!(manager.load_peers(v1_info_hash).await.unwrap().is_empty());

        let peer_listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let peer_address = peer_listener.local_addr().unwrap();
        let expected_hashes = piece_hashes.clone();
        let peer = tokio::spawn(async move {
            let (mut stream, _) = peer_listener.accept().await.unwrap();
            let request = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(request.info_hash, v2_wire_info_hash);
            assert!(request.supports_v2());
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: v2_wire_info_hash,
                peer_id: *b"-RB0001-HYBRID-CACHE",
            };
            response.enable_v2();
            response.write_to(&mut stream).await.unwrap();
            PeerMessage::Bitfield { bytes: vec![0xc0] }
                .write_to(&mut stream)
                .await
                .unwrap();
            let PeerMessage::HashRequest(request) =
                PeerMessage::read_from(&mut stream, 4096).await.unwrap()
            else {
                panic!("expected cached hybrid piece-layer request")
            };
            PeerMessage::Hashes {
                request,
                hashes: expected_hashes,
            }
            .write_to(&mut stream)
            .await
            .unwrap();
        });

        let tracker_listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let tracker_address = tracker_listener.local_addr().unwrap();
        let tracker = tokio::spawn(async move {
            let (mut stream, _) = tracker_listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let length = stream.read(&mut buffer).await.unwrap();
                if length == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..length]);
            }
            assert!(String::from_utf8_lossy(&request).contains("event=started"));
            let peer_port = peer_address.port().to_be_bytes();
            let body = [
                b"d8:intervali60e5:peers6:".as_slice(),
                &[127, 0, 0, 1, peer_port[0], peer_port[1]],
                b"e",
            ]
            .concat();
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
        });
        let tracker_url = format!("http://{tracker_address}/announce");
        let source = format!(
            "magnet:?xt=urn:btih:{}&xt=urn:btmh:1220{}&tr={}",
            hex::encode(v1_info_hash),
            hex::encode(v2_info_hash),
            urlencoding::encode(&tracker_url)
        );

        let prepared = tokio::time::timeout(
            Duration::from_secs(3),
            prepare_torrent(source, download_directory),
        )
        .await
        .expect("cached hybrid preparation should use tracker discovery")
        .unwrap();

        tracker.await.unwrap();
        peer.await.unwrap();
        assert!(prepared.input.started_trackers.contains(&tracker_url));
        assert_eq!(
            prepared
                .input
                .shared_state
                .lock()
                .await
                .hybrid_v2_metainfo()
                .unwrap()
                .piece_layers[&pieces_root],
            piece_hashes
        );
    }

    fn single_piece_hybrid_metainfo(data: &[u8]) -> Vec<u8> {
        let v1_piece: [u8; 20] = Sha1::digest(data).into();
        let v2_root = calculate_v2_file_root(data).unwrap();
        let file_properties = BencodeValue::Dict(BTreeMap::from([
            (b"length".to_vec(), BencodeValue::Integer(data.len() as i64)),
            (
                b"pieces root".to_vec(),
                BencodeValue::String(v2_root.to_vec()),
            ),
        ]));
        BencodeValue::Dict(BTreeMap::from([
            (
                b"announce".to_vec(),
                BencodeValue::String(b"http://tracker.example/announce".to_vec()),
            ),
            (
                b"info".to_vec(),
                BencodeValue::Dict(BTreeMap::from([
                    (
                        b"file tree".to_vec(),
                        BencodeValue::Dict(BTreeMap::from([(
                            b"file.bin".to_vec(),
                            BencodeValue::Dict(BTreeMap::from([(Vec::new(), file_properties)])),
                        )])),
                    ),
                    (
                        b"files".to_vec(),
                        BencodeValue::List(vec![BencodeValue::Dict(BTreeMap::from([
                            (b"length".to_vec(), BencodeValue::Integer(data.len() as i64)),
                            (
                                b"path".to_vec(),
                                BencodeValue::List(vec![BencodeValue::String(
                                    b"file.bin".to_vec(),
                                )]),
                            ),
                        ]))]),
                    ),
                    (b"meta version".to_vec(), BencodeValue::Integer(2)),
                    (b"name".to_vec(), BencodeValue::String(b"bundle".to_vec())),
                    (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
                    (b"pieces".to_vec(), BencodeValue::String(v1_piece.to_vec())),
                ])),
            ),
            (
                b"piece layers".to_vec(),
                BencodeValue::Dict(BTreeMap::new()),
            ),
        ]))
        .encode()
    }

    fn single_piece_v1_raw_info(name: &[u8], private: bool) -> Vec<u8> {
        let mut info = BTreeMap::from([
            (b"length".to_vec(), BencodeValue::Integer(1)),
            (b"name".to_vec(), BencodeValue::String(name.to_vec())),
            (b"piece length".to_vec(), BencodeValue::Integer(1)),
            (b"pieces".to_vec(), BencodeValue::String(vec![7; 20])),
        ]);
        if private {
            info.insert(b"private".to_vec(), BencodeValue::Integer(1));
        }
        BencodeValue::Dict(info).encode()
    }

    fn single_piece_v2_raw_info(name: &[u8], private: bool) -> Vec<u8> {
        let mut info = BTreeMap::from([
            (
                b"file tree".to_vec(),
                BencodeValue::Dict(BTreeMap::from([(
                    b"file.bin".to_vec(),
                    BencodeValue::Dict(BTreeMap::from([(
                        Vec::new(),
                        BencodeValue::Dict(BTreeMap::from([
                            (b"length".to_vec(), BencodeValue::Integer(1)),
                            (
                                b"pieces root".to_vec(),
                                BencodeValue::String(
                                    calculate_v2_file_root(b"x").unwrap().to_vec(),
                                ),
                            ),
                        ])),
                    )])),
                )])),
            ),
            (b"meta version".to_vec(), BencodeValue::Integer(2)),
            (b"name".to_vec(), BencodeValue::String(name.to_vec())),
            (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
        ]);
        if private {
            info.insert(b"private".to_vec(), BencodeValue::Integer(1));
        }
        BencodeValue::Dict(info).encode()
    }

    async fn spawn_magnet_metadata_peer(
        raw_info: Vec<u8>,
        v1_info_hash: [u8; 20],
        response_info_hash: [u8; 20],
        supports_v2: bool,
        metadata_requested: Option<tokio::sync::oneshot::Sender<()>>,
        release_metadata: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        use crate::peer::extension::ExtendedHandshake;
        use crate::peer::handshake::Handshake;
        use crate::peer::metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID};

        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(request.info_hash, v1_info_hash);
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: response_info_hash,
                peer_id: [4; 20],
            };
            response.enable_extension_protocol();
            if supports_v2 {
                response.enable_v2();
            }
            response.write_to(&mut stream).await.unwrap();
            let _local_extended = PeerMessage::read_from(&mut stream, 4096).await.unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(raw_info.len() as u64),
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
            if let Some(metadata_requested) = metadata_requested {
                let _ = metadata_requested.send(());
            }
            if let Some(release_metadata) = release_metadata {
                release_metadata.await.unwrap();
            }
            MetadataMessage::Data {
                piece: 0,
                total_size: raw_info.len() as u64,
                block: raw_info,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut stream)
            .await
            .unwrap();
        });
        (address, task)
    }

    async fn spawn_http_tracker_with_peer(
        peer: std::net::SocketAddr,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let length = stream.read(&mut buffer).await.unwrap();
                if length == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..length]);
            }
            let body = compact_tracker_response(peer);
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
        });
        (format!("http://{address}/announce"), task)
    }

    async fn spawn_recording_http_tracker_with_peer(
        peer: std::net::SocketAddr,
    ) -> (
        String,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let task = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok(Ok((mut stream, _))) =
                    // Keep the fixture alive through the bounded uTP retry window.
                    tokio::time::timeout(Duration::from_secs(10), listener.accept()).await
                else {
                    break;
                };
                let mut request = Vec::new();
                let mut buffer = [0; 1024];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    let length = stream.read(&mut buffer).await.unwrap();
                    if length == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..length]);
                }
                recorded
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&request).into_owned());
                let body = compact_tracker_response(peer);
                let headers = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(headers.as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
            }
        });
        (format!("http://{address}/announce"), requests, task)
    }

    fn compact_tracker_response(peer: std::net::SocketAddr) -> Vec<u8> {
        let std::net::SocketAddr::V4(peer) = peer else {
            panic!("test tracker peer must be IPv4")
        };
        let port = peer.port().to_be_bytes();
        [
            b"d8:intervali60e5:peers6:".as_slice(),
            &[
                peer.ip().octets()[0],
                peer.ip().octets()[1],
                peer.ip().octets()[2],
                peer.ip().octets()[3],
                port[0],
                port[1],
            ],
            b"e",
        ]
        .concat()
    }

    async fn spawn_magnet_dht_spy() -> (
        UdpSocket,
        DhtRuntimeHandle,
        tokio::task::JoinHandle<DhtRuntimeState>,
        [u8; 20],
    ) {
        let actor_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let seed_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let std::net::SocketAddr::V4(seed_address) = seed_socket.local_addr().unwrap() else {
            unreachable!()
        };
        let seed_node_id = [8; 20];
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            [1; 20],
            vec![CompactNode {
                id: seed_node_id,
                address: seed_address,
            }],
            Duration::from_secs(1),
        );
        (seed_socket, handle, runtime, seed_node_id)
    }

    async fn answer_dht_discover_and_announce(
        seed_socket: &UdpSocket,
        seed_node_id: [u8; 20],
        expected_info_hash: [u8; 20],
        peer: Option<std::net::SocketAddrV4>,
    ) {
        let mut buffer = [0; 2048];
        let (transaction_id, source) = loop {
            let (length, source) =
                tokio::time::timeout(Duration::from_secs(1), seed_socket.recv_from(&mut buffer))
                    .await
                    .expect("public metadata should release deferred DHT discovery")
                    .unwrap();
            match KrpcMessage::decode(&buffer[..length]).unwrap() {
                KrpcMessage::GetPeersQuery {
                    transaction_id,
                    info_hash,
                    ..
                } => {
                    assert_eq!(info_hash, expected_info_hash);
                    break (transaction_id, source);
                }
                KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                    seed_socket
                        .send_to(
                            &KrpcMessage::FindNodeResponse {
                                transaction_id,
                                node_id: seed_node_id,
                                families: crate::dht::krpc::NodeWant::IPV4,
                                nodes: Vec::new(),
                                nodes6: Vec::new(),
                            }
                            .encode()
                            .unwrap(),
                            source,
                        )
                        .await
                        .unwrap();
                }
                KrpcMessage::PingQuery { transaction_id, .. } => {
                    seed_socket
                        .send_to(
                            &KrpcMessage::PingResponse {
                                transaction_id,
                                node_id: seed_node_id,
                            }
                            .encode()
                            .unwrap(),
                            source,
                        )
                        .await
                        .unwrap();
                }
                message => panic!("unexpected DHT message before get_peers: {message:?}"),
            }
        };
        seed_socket
            .send_to(
                &KrpcMessage::GetPeersResponseValues {
                    transaction_id,
                    node_id: seed_node_id,
                    token: b"token".to_vec(),
                    values: peer.into_iter().collect(),
                    values6: Vec::new(),
                }
                .encode()
                .unwrap(),
                source,
            )
            .await
            .unwrap();

        let (transaction_id, source) = loop {
            let (length, source) =
                tokio::time::timeout(Duration::from_secs(1), seed_socket.recv_from(&mut buffer))
                    .await
                    .expect("deferred DHT discovery should announce after receiving a token")
                    .unwrap();
            match KrpcMessage::decode(&buffer[..length]).unwrap() {
                KrpcMessage::AnnouncePeerQuery {
                    transaction_id,
                    info_hash,
                    token,
                    ..
                } => {
                    assert_eq!(info_hash, expected_info_hash);
                    assert_eq!(token, b"token");
                    break (transaction_id, source);
                }
                KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                    seed_socket
                        .send_to(
                            &KrpcMessage::FindNodeResponse {
                                transaction_id,
                                node_id: seed_node_id,
                                families: crate::dht::krpc::NodeWant::IPV4,
                                nodes: Vec::new(),
                                nodes6: Vec::new(),
                            }
                            .encode()
                            .unwrap(),
                            source,
                        )
                        .await
                        .unwrap();
                }
                KrpcMessage::PingQuery { transaction_id, .. } => {
                    seed_socket
                        .send_to(
                            &KrpcMessage::PingResponse {
                                transaction_id,
                                node_id: seed_node_id,
                            }
                            .encode()
                            .unwrap(),
                            source,
                        )
                        .await
                        .unwrap();
                }
                message => panic!("unexpected DHT message before announce_peer: {message:?}"),
            }
        };
        seed_socket
            .send_to(
                &KrpcMessage::announce_peer_response(transaction_id, seed_node_id)
                    .encode()
                    .unwrap(),
                source,
            )
            .await
            .unwrap();
    }

    async fn assert_no_dht_swarm_activity(
        seed_socket: &UdpSocket,
        seed_node_id: [u8; 20],
        duration: Duration,
    ) {
        let deadline = tokio::time::Instant::now() + duration;
        let mut buffer = [0; 2048];
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return;
            }
            let Ok(received) =
                tokio::time::timeout(remaining, seed_socket.recv_from(&mut buffer)).await
            else {
                return;
            };
            let (length, source) = received.unwrap();
            match KrpcMessage::decode(&buffer[..length]).unwrap() {
                KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                    seed_socket
                        .send_to(
                            &KrpcMessage::FindNodeResponse {
                                transaction_id,
                                node_id: seed_node_id,
                                families: crate::dht::krpc::NodeWant::IPV4,
                                nodes: Vec::new(),
                                nodes6: Vec::new(),
                            }
                            .encode()
                            .unwrap(),
                            source,
                        )
                        .await
                        .unwrap();
                }
                KrpcMessage::PingQuery { transaction_id, .. } => {
                    seed_socket
                        .send_to(
                            &KrpcMessage::PingResponse {
                                transaction_id,
                                node_id: seed_node_id,
                            }
                            .encode()
                            .unwrap(),
                            source,
                        )
                        .await
                        .unwrap();
                }
                KrpcMessage::GetPeersQuery { .. } | KrpcMessage::AnnouncePeerQuery { .. } => {
                    panic!("DHT get_peers/announce_peer ran before metadata privacy was known")
                }
                message => panic!("unexpected DHT maintenance message: {message:?}"),
            }
        }
    }

    #[tokio::test]
    async fn fresh_private_hybrid_tracker_metadata_never_touches_dht() {
        let directory = tempfile::tempdir().unwrap();
        let encoded = single_piece_hybrid_metainfo(b"private hybrid");
        let (info_start, info_end) = BencodeValue::location_value(&encoded, b"info").unwrap();
        let BencodeValue::Dict(mut info) =
            BencodeValue::decode(&encoded[info_start..info_end]).unwrap()
        else {
            unreachable!()
        };
        info.insert(b"private".to_vec(), BencodeValue::Integer(1));
        let raw_info = BencodeValue::Dict(info).encode();
        let v1_info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
        let v2_info_hash: [u8; 32] = sha2::Sha256::digest(&raw_info).into();
        let v2_wire_info_hash = Metainfo::truncate_v2_info_hash(v2_info_hash);
        let (metadata_peer, metadata_task) =
            spawn_magnet_metadata_peer(raw_info, v1_info_hash, v2_wire_info_hash, true, None, None)
                .await;
        let (tracker_url, tracker_task) = spawn_http_tracker_with_peer(metadata_peer).await;
        let (dht_spy, dht_handle, dht_runtime, seed_node_id) = spawn_magnet_dht_spy().await;
        let source = format!(
            "magnet:?xt=urn:btih:{}&xt=urn:btmh:1220{}&tr={}",
            hex::encode(v1_info_hash),
            hex::encode(v2_info_hash),
            urlencoding::encode(&tracker_url)
        );

        let prepared = tokio::time::timeout(
            Duration::from_secs(3),
            prepare_torrent_with_dht_handle(
                source,
                directory.path().join("download"),
                Some(dht_handle.clone()),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        metadata_task.await.unwrap();
        tracker_task.await.unwrap();
        assert!(
            prepared
                .input
                .shared_state
                .lock()
                .await
                .file_manager
                .file()
                .metainfo
                .private
        );
        assert!(prepared.input.dht_runtime.is_none());
        assert_no_dht_swarm_activity(&dht_spy, seed_node_id, Duration::from_millis(200)).await;

        drop(prepared);
        drop(dht_handle);
        dht_runtime.await.unwrap();
    }

    #[tokio::test]
    async fn dht_cache_does_not_block_next_metadata_lookup() {
        metadata_public_discovery_runner_fixture(false).await;
    }

    #[tokio::test]
    async fn trackerless_metadata_uses_public_tracker_and_dht() {
        metadata_public_discovery_runner_fixture(true).await;
    }

    async fn metadata_public_discovery_runner_fixture(public_tracker: bool) {
        let directory = tempfile::tempdir().unwrap();
        let raw_info = single_piece_v1_raw_info(b"discovery-refill", false);
        let hash: [u8; 20] = Sha1::digest(&raw_info).into();
        let (peer, peer_task) =
            spawn_magnet_metadata_peer(raw_info, hash, hash, false, None, None).await;
        let (tracker_url, tracker_task) = spawn_http_tracker_with_peer(peer).await;
        let (spy, handle, runtime, seed_id) = spawn_magnet_dht_spy().await;
        let root = directory.path().join("download");
        tokio::fs::create_dir_all(&root).await.unwrap();
        let files = RuntimeDataManager::new(
            root.join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        files
            .save_peers(
                hash,
                &[crate::file_manager::CachedPeer {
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
        let source = format!("magnet:?xt=urn:btih:{}", hex::encode(hash));
        let prepare = tokio::spawn({
            let handle = handle.clone();
            async move {
                prepare_torrent_with_discovery_and_cleanup(
                    source,
                    root,
                    Some(DhtDiscoverySource::Shared(handle)),
                    vec![],
                    false,
                    None,
                    None,
                    None,
                    Arc::new(TrackerManager::new()),
                    create_peer_id(),
                    if public_tracker {
                        vec![tracker_url]
                    } else {
                        vec![]
                    },
                )
                .await
                .map_err(|e| e.to_string())
            }
        });
        let std::net::SocketAddr::V4(peer) = peer else {
            unreachable!()
        };
        answer_dht_discover_and_announce(
            &spy,
            seed_id,
            hash,
            if public_tracker { None } else { Some(peer) },
        )
        .await;
        let prepared = tokio::time::timeout(Duration::from_secs(10), prepare)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(!prepared.input.tracker_tiers.is_empty(), public_tracker);
        peer_task.await.unwrap();
        if public_tracker {
            tracker_task.await.unwrap();
        } else {
            tracker_task.abort();
        }
        drop(prepared);
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn fresh_public_tracker_metadata_defers_dht_until_metadata_arrives() {
        let directory = tempfile::tempdir().unwrap();
        let raw_info = single_piece_v1_raw_info(b"public", false);
        let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
        let (metadata_requested, metadata_requested_rx) = tokio::sync::oneshot::channel();
        let (release_metadata, release_metadata_rx) = tokio::sync::oneshot::channel();
        let (metadata_peer, metadata_task) = spawn_magnet_metadata_peer(
            raw_info,
            info_hash,
            info_hash,
            false,
            Some(metadata_requested),
            Some(release_metadata_rx),
        )
        .await;
        let (tracker_url, tracker_task) = spawn_http_tracker_with_peer(metadata_peer).await;
        let (dht_spy, dht_handle, dht_runtime, seed_node_id) = spawn_magnet_dht_spy().await;
        let source = format!(
            "magnet:?xt=urn:btih:{}&tr={}",
            hex::encode(info_hash),
            urlencoding::encode(&tracker_url)
        );
        let download_directory = directory.path().join("download");
        let prepare = tokio::spawn({
            let dht_handle = dht_handle.clone();
            async move {
                prepare_torrent_with_dht_handle(source, download_directory, Some(dht_handle))
                    .await
                    .map_err(|error| error.to_string())
            }
        });

        tokio::time::timeout(Duration::from_secs(2), metadata_requested_rx)
            .await
            .expect("tracker peer should receive the metadata request")
            .unwrap();
        assert_no_dht_swarm_activity(&dht_spy, seed_node_id, Duration::from_millis(200)).await;
        release_metadata.send(()).unwrap();

        let prepared = tokio::time::timeout(Duration::from_secs(2), prepare)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            !prepared
                .input
                .shared_state
                .lock()
                .await
                .file_manager
                .file()
                .metainfo
                .private
        );
        assert!(prepared.input.dht_runtime.is_some());
        answer_dht_discover_and_announce(&dht_spy, seed_node_id, info_hash, None).await;
        metadata_task.await.unwrap();
        tracker_task.await.unwrap();

        drop(prepared);
        drop(dht_handle);
        dht_runtime.await.unwrap();
    }

    #[tokio::test]
    async fn fresh_tracker_failure_does_not_fall_back_to_dht_before_privacy_is_known() {
        let directory = tempfile::tempdir().unwrap();
        let unavailable_tracker = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let tracker_address = unavailable_tracker.local_addr().unwrap();
        drop(unavailable_tracker);
        let (dht_spy, dht_handle, dht_runtime, seed_node_id) = spawn_magnet_dht_spy().await;
        let source = format!(
            "magnet:?xt=urn:btih:{}&tr={}",
            hex::encode([7; 20]),
            urlencoding::encode(&format!("http://{tracker_address}/announce"))
        );

        let result = tokio::time::timeout(
            Duration::from_secs(6),
            prepare_torrent_with_dht_handle(
                source,
                directory.path().join("download"),
                Some(dht_handle.clone()),
            ),
        )
        .await
        .expect("local tracker refusal should fail before the 20-second bootstrap budget");
        let error = match result {
            Ok(_) => panic!("an unavailable tracker must fail metadata preparation"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("tracker"));
        assert_no_dht_swarm_activity(&dht_spy, seed_node_id, Duration::from_millis(200)).await;

        drop(dht_handle);
        dht_runtime.await.unwrap();
    }

    #[tokio::test]
    async fn failed_v1_magnet_preparation_stops_the_started_tracker_session() {
        let directory = tempfile::tempdir().unwrap();
        let raw_info = single_piece_v1_raw_info(b"failed-v1", false);
        let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
        let unavailable_peer = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let unavailable_address = unavailable_peer.local_addr().unwrap();
        drop(unavailable_peer);
        let (tracker_url, tracker_requests, tracker_task) =
            spawn_recording_http_tracker_with_peer(unavailable_address).await;
        let source = format!(
            "magnet:?xt=urn:btih:{}&tr={}",
            hex::encode(info_hash),
            urlencoding::encode(&tracker_url)
        );

        let result = tokio::time::timeout(
            Duration::from_secs(12),
            prepare_torrent(source, directory.path().join("download")),
        )
        .await
        .expect("failed metadata peer should finish within the test timeout");
        let error = match result {
            Ok(_) => panic!("a failed metadata peer must fail preparation"),
            Err(error) => error,
        };

        assert!(error.to_string().contains("metadata"));
        tracker_task.await.unwrap();
        let requests = tracker_requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].contains("event=started"));
        assert!(requests[1].contains("event=stopped"));
    }

    #[tokio::test]
    async fn fresh_private_v2_tracker_metadata_never_touches_dht() {
        let directory = tempfile::tempdir().unwrap();
        let raw_info = single_piece_v2_raw_info(b"private-v2", true);
        let info_hash: [u8; 32] = sha2::Sha256::digest(&raw_info).into();
        let wire_info_hash = Metainfo::truncate_v2_info_hash(info_hash);
        let (metadata_peer, metadata_task) =
            spawn_magnet_metadata_peer(raw_info, wire_info_hash, wire_info_hash, true, None, None)
                .await;
        let tracker_urls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let tracker = TrackerManager::with_client(V2MockTrackerClient {
            response: compact_tracker_response(metadata_peer),
            urls: std::sync::Arc::clone(&tracker_urls),
        });
        let tracker_url = "http://tracker.example/announce";
        let magnet = V2MagnetLink::parse(&format!(
            "magnet:?xt=urn:btmh:1220{}&tr={}",
            hex::encode(info_hash),
            urlencoding::encode(tracker_url)
        ))
        .unwrap();
        let (dht_spy, dht_handle, dht_runtime, seed_node_id) = spawn_magnet_dht_spy().await;

        let prepared = prepare_v2_magnet(
            &magnet,
            directory.path(),
            &tracker,
            Some(&dht_handle),
            [0x33; 20],
            6881,
            &[],
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            4096,
        )
        .await
        .unwrap();

        metadata_task.await.unwrap();
        assert!(prepared.file_manager.metainfo.private);
        assert!(prepared.initial_peers.is_empty());
        assert_eq!(tracker_urls.lock().unwrap().len(), 1);
        assert_no_dht_swarm_activity(&dht_spy, seed_node_id, Duration::from_millis(200)).await;

        drop(prepared);
        drop(dht_handle);
        dht_runtime.await.unwrap();
    }

    #[tokio::test]
    async fn private_magnet_preparation_connects_only_tracker_peers_after_mixed_sources() {
        let directory = tempfile::tempdir().unwrap();
        let download_directory = directory.path().join("download");
        let raw_info = BencodeValue::Dict(BTreeMap::from([
            (b"length".to_vec(), BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                BencodeValue::String(b"private.bin".to_vec()),
            ),
            (b"piece length".to_vec(), BencodeValue::Integer(3)),
            (b"pieces".to_vec(), BencodeValue::String(vec![7; 20])),
            (b"private".to_vec(), BencodeValue::Integer(1)),
        ]))
        .encode();
        let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
        let manager = RuntimeDataManager::new(
            download_directory
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        manager.save_metadata(info_hash, &raw_info).await.unwrap();
        manager
            .save_peers(
                info_hash,
                &[
                    crate::file_manager::CachedPeer {
                        peer: PeerInfo {
                            peer_id: Some([2; 20]),
                            ip: "198.51.100.2".to_owned(),
                            port: 7002,
                        },
                        source: crate::file_manager::PeerSource::SuccessfulConnection,
                        last_successful_at: Some(10),
                        last_verified_at: None,
                    },
                    crate::file_manager::CachedPeer {
                        peer: PeerInfo {
                            peer_id: None,
                            ip: "198.51.100.4".to_owned(),
                            port: 7004,
                        },
                        source: crate::file_manager::PeerSource::Dht,
                        last_successful_at: None,
                        last_verified_at: None,
                    },
                ],
            )
            .await
            .unwrap();

        let tracker_peer_listener =
            tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
        let tracker_peer_address = tracker_peer_listener.local_addr().unwrap();
        let tracker_peer = PeerInfo {
            peer_id: None,
            ip: tracker_peer_address.ip().to_string(),
            port: tracker_peer_address.port(),
        };
        let (tracker_url, tracker_task) = spawn_http_tracker_with_peer(tracker_peer_address).await;
        let magnet = format!(
            "magnet:?xt=urn:btih:{}&tr={}&x.pe=198.51.100.3%3A7003",
            hex::encode(info_hash),
            urlencoding::encode(&tracker_url),
        );
        let dht_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let (dht_handle, dht_runtime) =
            spawn_dht_runtime(dht_socket, [1; 20], Vec::new(), Duration::from_secs(1));

        let prepared =
            prepare_torrent_with_dht_handle(magnet, download_directory, Some(dht_handle.clone()))
                .await
                .unwrap();
        tracker_task.await.unwrap();

        assert!(
            prepared
                .input
                .shared_state
                .lock()
                .await
                .file_manager
                .file()
                .metainfo
                .private
        );
        let Some(TrackerResponse::Success(response)) = &prepared.input.bootstrap_response else {
            panic!("private magnet must retain the successful tracker response")
        };
        assert_eq!(
            response.peers.as_slice(),
            std::slice::from_ref(&tracker_peer)
        );
        assert!(prepared.input.static_peers.is_empty());
        assert!(prepared.input.initial_dht_candidates.is_empty());
        assert!(prepared.input.dht_runtime.is_none());
        assert!(prepared.input.lsd_peers.is_none());
        assert_eq!(
            prepared
                .input
                .runtime_data_manager
                .load_peers(info_hash)
                .await
                .unwrap(),
            [crate::file_manager::CachedPeer {
                peer: tracker_peer,
                source: crate::file_manager::PeerSource::Tracker,
                last_successful_at: None,
                last_verified_at: None,
            }]
        );

        drop(prepared);
        drop(tracker_peer_listener);
        drop(dht_handle);
        dht_runtime.await.unwrap();
    }

    #[tokio::test]
    async fn failed_v2_tracker_metadata_peer_does_not_fall_back_to_dht() {
        let directory = tempfile::tempdir().unwrap();
        let raw_info = single_piece_v2_raw_info(b"failed-v2", false);
        let info_hash: [u8; 32] = sha2::Sha256::digest(&raw_info).into();
        let unavailable_peer = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let unavailable_address = unavailable_peer.local_addr().unwrap();
        drop(unavailable_peer);
        let tracker_urls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let tracker = TrackerManager::with_client(V2MockTrackerClient {
            response: compact_tracker_response(unavailable_address),
            urls: std::sync::Arc::clone(&tracker_urls),
        });
        let magnet = V2MagnetLink::parse(&format!(
            "magnet:?xt=urn:btmh:1220{}&tr=http%3A%2F%2Ftracker.example%2Fannounce",
            hex::encode(info_hash)
        ))
        .unwrap();
        let (dht_spy, dht_handle, dht_runtime, seed_node_id) = spawn_magnet_dht_spy().await;

        let result = prepare_v2_magnet(
            &magnet,
            directory.path(),
            &tracker,
            Some(&dht_handle),
            [0x33; 20],
            6881,
            &[],
            Duration::from_millis(100),
            Duration::from_millis(100),
            Duration::from_millis(100),
            4096,
        )
        .await;
        let error = match result {
            Ok(_) => panic!("a failed tracker metadata peer must fail preparation"),
            Err(error) => error,
        };

        assert!(
            error
                .to_string()
                .contains("all v2 magnet metadata peers failed")
        );
        let tracker_urls = tracker_urls.lock().unwrap().clone();
        assert_eq!(tracker_urls.len(), 2);
        assert!(
            tracker_urls[0]
                .query_pairs()
                .any(|(key, value)| key == "event" && value == "started")
        );
        assert!(
            tracker_urls[1]
                .query_pairs()
                .any(|(key, value)| key == "event" && value == "stopped")
        );
        assert_no_dht_swarm_activity(&dht_spy, seed_node_id, Duration::from_millis(200)).await;

        drop(dht_handle);
        dht_runtime.await.unwrap();
    }

    struct V2MockTrackerClient {
        response: Vec<u8>,
        urls: std::sync::Arc<std::sync::Mutex<Vec<url::Url>>>,
    }

    struct FailingRecordingV2TrackerClient {
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TrackerHttpClient for FailingRecordingV2TrackerClient {
        async fn get(&self, _url: url::Url) -> Result<Vec<u8>, Box<dyn Error>> {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err("tracker transport timed out".into())
        }
    }

    impl TrackerHttpClient for V2MockTrackerClient {
        async fn get(&self, url: url::Url) -> Result<Vec<u8>, Box<dyn Error>> {
            self.urls.lock().unwrap().push(url);
            Ok(self.response.clone())
        }
    }

    struct LateV2TrackerWinnerClient {
        winner_index: usize,
        response: Vec<u8>,
        urls: std::sync::Arc<std::sync::Mutex<Vec<url::Url>>>,
        winner_reached: Arc<tokio::sync::Notify>,
    }

    struct EmptyThenPendingV2TrackerClient {
        first_empty_returned: std::sync::atomic::AtomicBool,
        first_empty_seen: Arc<tokio::sync::Notify>,
        urls: Arc<std::sync::Mutex<Vec<url::Url>>>,
    }

    impl TrackerHttpClient for LateV2TrackerWinnerClient {
        fn get(
            &self,
            url: url::Url,
        ) -> impl std::future::Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let tracker_index = url
                .host_str()
                .and_then(|host| host.strip_prefix("tracker-"))
                .and_then(|host| host.strip_suffix(".example"))
                .and_then(|index| index.parse::<usize>().ok())
                .expect("test tracker host must contain its index");
            let lifecycle_event = url
                .query_pairs()
                .find(|(key, _)| key == "event")
                .map(|(_, value)| value.into_owned());
            let winner_index = self.winner_index;
            let response = self.response.clone();
            let urls = std::sync::Arc::clone(&self.urls);
            let winner_reached = Arc::clone(&self.winner_reached);
            async move {
                urls.lock().unwrap().push(url);
                if lifecycle_event.as_deref() == Some("completed")
                    || lifecycle_event.as_deref() == Some("stopped")
                {
                    return Ok(b"d8:intervali60e5:peers0:e".to_vec());
                }
                if tracker_index == winner_index {
                    winner_reached.notify_one();
                    return Ok(response);
                }
                std::future::pending::<Result<Vec<u8>, Box<dyn Error>>>().await
            }
        }
    }

    impl TrackerHttpClient for EmptyThenPendingV2TrackerClient {
        fn get(
            &self,
            url: url::Url,
        ) -> impl std::future::Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let event = url
                .query_pairs()
                .find(|(key, _)| key == "event")
                .map(|(_, value)| value.into_owned());
            let first_empty = event.as_deref() == Some("started")
                && !self
                    .first_empty_returned
                    .swap(true, std::sync::atomic::Ordering::SeqCst);
            let first_empty_seen = Arc::clone(&self.first_empty_seen);
            let urls = Arc::clone(&self.urls);
            async move {
                urls.lock().unwrap().push(url);
                if event.as_deref() == Some("stopped") {
                    return Ok(b"d8:intervali60e5:peers0:e".to_vec());
                }
                if first_empty {
                    first_empty_seen.notify_one();
                    return Ok(b"d8:intervali60e5:peers0:e".to_vec());
                }
                std::future::pending::<Result<Vec<u8>, Box<dyn Error>>>().await
            }
        }
    }

    #[test]
    fn private_magnet_requires_successful_tracker_announce() {
        assert_eq!(
            validate_private_magnet_tracker(true, false),
            Err("private magnet requires a successful tracker announce")
        );
        assert!(validate_private_magnet_tracker(true, true).is_ok());
        assert!(validate_private_magnet_tracker(false, false).is_ok());
    }

    #[test]
    fn cached_v1_fast_path_excludes_private_and_hybrid_metadata() {
        let mut bootstrap = crate::magnet_bootstrap::MagnetBootstrapResult {
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_owned(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "cached".to_owned(),
                    piece_length: 1,
                    pieces: vec![[1; 20]],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            },
            raw_info: Vec::new(),
            peer_candidates: Vec::new(),
            tracker_announce: None,
        };
        let hybrid = V2MagnetLink {
            info_hash: [2; 32],
            display_name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
        };

        assert!(can_start_from_cached_v1_metadata(Some(&bootstrap), None));
        assert!(!can_start_from_cached_v1_metadata(
            Some(&bootstrap),
            Some(&hybrid)
        ));
        bootstrap.metainfo.private = true;
        assert!(!can_start_from_cached_v1_metadata(Some(&bootstrap), None));
    }
    use crate::dht::krpc::KrpcMessage;
    use crate::metainfo::{MetainfoContent, MetainfoFileInfo, MetainfoNode};

    #[test]
    fn explicit_dht_seeds_win_over_persisted_id_and_endpoint_conflicts() {
        let explicit = CompactNode {
            id: [1; 20],
            address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7001),
        };
        let unique = RoutingNodeSnapshot {
            id: [4; 20],
            address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7004),
        };
        let merged = merge_dht_seeds(
            [explicit],
            [
                RoutingNodeSnapshot {
                    id: explicit.id,
                    address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7002),
                },
                RoutingNodeSnapshot {
                    id: [3; 20],
                    address: explicit.address,
                },
                unique,
            ],
        );

        assert_eq!(
            merged,
            vec![
                explicit,
                CompactNode {
                    id: unique.id,
                    address: unique.address,
                },
            ]
        );
    }

    #[test]
    fn explicit_ipv6_seeds_win_over_persisted_conflicts() {
        let address = |port| std::net::SocketAddrV6::new(std::net::Ipv6Addr::LOCALHOST, port, 0, 0);
        let explicit = CompactNode6 {
            id: [1; 20],
            address: address(7001),
        };
        let unique = RoutingNodeSnapshot6 {
            id: [4; 20],
            address: address(7004),
        };

        let merged = merge_dht_seeds6(
            [explicit],
            [
                RoutingNodeSnapshot6 {
                    id: explicit.id,
                    address: address(7002),
                },
                RoutingNodeSnapshot6 {
                    id: [3; 20],
                    address: explicit.address,
                },
                unique,
            ],
        );

        assert_eq!(
            merged,
            [
                explicit,
                CompactNode6 {
                    id: unique.id,
                    address: unique.address,
                },
            ]
        );
    }

    #[tokio::test]
    async fn direct_runtime_persists_current_good_routing_nodes_before_shutdown() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let (handle, runtime) =
            spawn_dht_runtime(socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let node = CompactNode {
            id: [2; 20],
            address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7002),
        };
        handle.record_verified_node(node).await.unwrap();

        let path = persist_dht_routing_snapshot(&handle, &manager)
            .await
            .unwrap();

        assert_eq!(path, manager.dht_routing_path());
        assert_eq!(
            manager.load_dht_routing_snapshot().await.unwrap(),
            vec![RoutingNodeSnapshot {
                id: node.id,
                address: node.address,
            }]
        );
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn direct_runtime_persists_verified_ipv6_routing_nodes() {
        let directory = tempfile::tempdir().unwrap();
        let manager = RuntimeDataManager::new(
            directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let socket4 = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let socket6 = UdpSocket::bind((std::net::Ipv6Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let server = UdpSocket::bind((std::net::Ipv6Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let std::net::SocketAddr::V6(server_address) = server.local_addr().unwrap() else {
            unreachable!();
        };
        let (handle, runtime) = crate::dht::runtime::spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let ping_handle = handle.clone();
        let waiting = tokio::spawn(async move { ping_handle.ping6(server_address).await });
        let mut buffer = [0; 2048];
        let (size, source) = server.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..size]).unwrap();
        server
            .send_to(
                &KrpcMessage::PingResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: [6; 20],
                }
                .encode()
                .unwrap(),
                source,
            )
            .await
            .unwrap();
        waiting.await.unwrap().unwrap();

        let path = persist_dht_routing_snapshot6(&handle, &manager)
            .await
            .unwrap();

        assert_eq!(path, manager.dht_routing6_path());
        assert_eq!(
            manager.load_dht_routing_snapshot6().await.unwrap(),
            [RoutingNodeSnapshot6 {
                id: [6; 20],
                address: server_address,
            }]
        );
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn direct_runtime_binds_ipv6_socket_only_when_ipv6_seeds_are_configured() {
        let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let config = DhtRuntimeConfig {
            socket,
            seeds: Vec::new(),
            seeds6: vec![CompactNode6 {
                id: [6; 20],
                address: std::net::SocketAddrV6::new(std::net::Ipv6Addr::LOCALHOST, 6881, 0, 0),
            }],
            bootstrap_hosts: Vec::new(),
            query_timeout: Duration::from_secs(1),
        };

        let (handle, runtime) =
            spawn_configured_dht_runtime(config, [1; 20], Vec::new(), Vec::new())
                .await
                .unwrap();

        assert!(handle.local_address6().is_some());
        drop(handle);
        runtime.await.unwrap();

        let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let config = DhtRuntimeConfig {
            socket,
            seeds: Vec::new(),
            seeds6: Vec::new(),
            bootstrap_hosts: Vec::new(),
            query_timeout: Duration::from_secs(1),
        };
        let (handle, runtime) =
            spawn_configured_dht_runtime(config, [1; 20], Vec::new(), Vec::new())
                .await
                .unwrap();

        assert_eq!(handle.local_address6(), None);
        drop(handle);
        runtime.await.unwrap();

        let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let config = DhtRuntimeConfig {
            socket,
            seeds: Vec::new(),
            seeds6: Vec::new(),
            bootstrap_hosts: Vec::new(),
            query_timeout: Duration::from_secs(1),
        };
        let persisted6 = RoutingNodeSnapshot6 {
            id: [6; 20],
            address: std::net::SocketAddrV6::new(std::net::Ipv6Addr::LOCALHOST, 6881, 0, 0),
        };
        let (handle, runtime) =
            spawn_configured_dht_runtime(config, [1; 20], Vec::new(), vec![persisted6])
                .await
                .unwrap();

        assert!(handle.local_address6().is_some());
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn configured_runtime_bootstraps_unknown_ipv4_endpoint_into_routing_table() {
        let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let bootstrap = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let bootstrap_address = match bootstrap.local_addr().unwrap() {
            std::net::SocketAddr::V4(address) => address,
            std::net::SocketAddr::V6(_) => unreachable!(),
        };
        let bootstrap_node_id = [2; 20];
        let server = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            for _ in 0..2 {
                let (length, source) = bootstrap.recv_from(&mut buffer).await.unwrap();
                let query = KrpcMessage::decode(&buffer[..length]).unwrap();
                bootstrap
                    .send_to(
                        &KrpcMessage::FindNodeResponse {
                            transaction_id: query.transaction_id().to_vec(),
                            node_id: bootstrap_node_id,
                            families: crate::dht::krpc::NodeWant::IPV4,
                            nodes: Vec::new(),
                            nodes6: Vec::new(),
                        }
                        .encode()
                        .unwrap(),
                        source,
                    )
                    .await
                    .unwrap();
            }
        });
        let config = DhtRuntimeConfig {
            socket,
            seeds: Vec::new(),
            seeds6: Vec::new(),
            bootstrap_hosts: vec![
                DhtBootstrapHost::new(bootstrap_address.ip().to_string(), bootstrap_address.port())
                    .unwrap(),
            ],
            query_timeout: Duration::from_secs(1),
        };

        let (handle, runtime) =
            spawn_configured_dht_runtime(config, [1; 20], Vec::new(), Vec::new())
                .await
                .unwrap();

        assert_eq!(
            handle.routing_seeds([1; 20]).await.unwrap(),
            [CompactNode {
                id: bootstrap_node_id,
                address: bootstrap_address,
            }]
        );
        server.await.unwrap();
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn prepared_torrent_carries_only_shared_runtime_dht_port() {
        let fixture = tempfile::tempdir().unwrap();
        let torrent_path = fixture.path().join("public.torrent");
        let metainfo = Metainfo {
            announce: "http://tracker.example/announce".to_string(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "public.bin".to_string(),
                piece_length: 1,
                pieces: vec![[0; 20]],
                file_info: crate::metainfo::MetainfoFile::File(MetainfoFileInfo::new(1)),
            },
        };
        tokio::fs::write(
            &torrent_path,
            BencodeValue::from(BittorrentValue::from(metainfo)).encode(),
        )
        .await
        .unwrap();
        let source = torrent_path.to_string_lossy().into_owned();
        let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let expected_port = socket.local_addr().unwrap().port();
        let (handle, runtime) =
            spawn_dht_runtime(socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let with_shared = tempfile::tempdir().unwrap();
        let without_dht = tempfile::tempdir().unwrap();

        let shared = prepare_torrent_with_dht_handle(
            source.clone(),
            with_shared.path().to_path_buf(),
            Some(handle.clone()),
        )
        .await
        .unwrap();
        let plain = prepare_torrent(source, without_dht.path().to_path_buf())
            .await
            .unwrap();

        assert_eq!(shared.input.local_dht_port, Some(expected_port));
        assert!(shared.input.dht_runtime.is_some());
        assert_eq!(plain.input.local_dht_port, None);
        assert!(plain.input.dht_runtime.is_none());

        drop(shared);
        drop(plain);
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn preparation_applies_mse_to_connector_before_metadata_downloads() {
        let fixture = tempfile::tempdir().unwrap();
        let torrent_path = fixture.path().join("public.torrent");
        let metainfo = Metainfo {
            announce: "http://tracker.example/announce".to_string(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "public.bin".to_string(),
                piece_length: 1,
                pieces: vec![[0; 20]],
                file_info: crate::metainfo::MetainfoFile::File(MetainfoFileInfo::new(1)),
            },
        };
        tokio::fs::write(
            &torrent_path,
            BencodeValue::from(BittorrentValue::from(metainfo)).encode(),
        )
        .await
        .unwrap();

        let prepared = prepare_torrent_with_dht_and_tracker_sources_and_mse(
            torrent_path.to_string_lossy().into_owned(),
            fixture.path().join("download"),
            None,
            Vec::new(),
            true,
        )
        .await
        .unwrap();

        assert!(prepared.input.outbound_connector.mse_enabled());
        assert_eq!(
            prepared.input.outbound_connector.policy(),
            crate::peer::transport::OutboundTransportPolicy::UtpThenTcp
        );
    }

    #[tokio::test]
    async fn prepare_v2_torrent_file_keeps_full_identity_and_restores_verified_disk_piece() {
        let directory = tempfile::tempdir().unwrap();
        let torrent_path = directory.path().join("v2.torrent");
        let download_path = directory.path().join("download");
        tokio::fs::create_dir_all(&download_path).await.unwrap();
        let data = b"hello v2";
        tokio::fs::write(download_path.join("file.bin"), data)
            .await
            .unwrap();
        let root = calculate_v2_file_root(data).unwrap();
        let file_properties = BencodeValue::Dict(BTreeMap::from([
            (b"length".to_vec(), BencodeValue::Integer(data.len() as i64)),
            (b"pieces root".to_vec(), BencodeValue::String(root.to_vec())),
        ]));
        let encoded = BencodeValue::Dict(BTreeMap::from([
            (
                b"announce".to_vec(),
                BencodeValue::String(b"http://tracker.example/announce".to_vec()),
            ),
            (
                b"info".to_vec(),
                BencodeValue::Dict(BTreeMap::from([
                    (
                        b"file tree".to_vec(),
                        BencodeValue::Dict(BTreeMap::from([(
                            b"file.bin".to_vec(),
                            BencodeValue::Dict(BTreeMap::from([(Vec::new(), file_properties)])),
                        )])),
                    ),
                    (b"meta version".to_vec(), BencodeValue::Integer(2)),
                    (b"name".to_vec(), BencodeValue::String(b"display".to_vec())),
                    (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
                ])),
            ),
            (
                b"piece layers".to_vec(),
                BencodeValue::Dict(BTreeMap::new()),
            ),
        ]))
        .encode();
        tokio::fs::write(&torrent_path, &encoded).await.unwrap();

        let prepared = prepare_v2_torrent_file(&torrent_path, &download_path)
            .await
            .unwrap();
        let full_hash = Metainfo::calculate_v2_info_hash(&encoded).unwrap();
        assert_eq!(prepared.identity, TorrentIdentity::V2(full_hash));
        assert_eq!(prepared.file_manager.file().id, hex::encode(full_hash));
        assert_eq!(prepared.file_manager.verified_pieces, vec![true]);
        assert_eq!(prepared.file_manager.left, 0);
        assert_eq!(
            prepared.tracker_tiers,
            vec![vec!["http://tracker.example/announce".to_owned()]]
        );
        assert_eq!(
            prepared
                .tracker_request([0x33; 20], 6881, Some(TrackerAnnouncementEvent::Started))
                .info_hash,
            Metainfo::truncate_v2_info_hash(full_hash)
        );
    }

    #[tokio::test]
    async fn prepare_hybrid_torrent_uses_v1_swarm_and_keeps_v2_validation_view() {
        let directory = tempfile::tempdir().unwrap();
        let torrent_path = directory.path().join("hybrid.torrent");
        let download_path = directory.path().join("download");
        let data = b"hello";
        let v2_root = calculate_v2_file_root(data).unwrap();
        let encoded = single_piece_hybrid_metainfo(data);
        tokio::fs::write(&torrent_path, &encoded).await.unwrap();

        let mut prepared = prepare_torrent(
            torrent_path.to_string_lossy().into_owned(),
            download_path.clone(),
        )
        .await
        .unwrap();
        let expected_v1 = Metainfo::calculate_info_hash(&encoded).unwrap();
        let expected_v2 = Metainfo::calculate_v2_info_hash(&encoded).unwrap();

        assert_eq!(prepared.input.info_hash, expected_v1);
        let shared = prepared.input.shared_state.lock().await;
        assert_eq!(
            shared.file_manager.file().id,
            TorrentIdentity::Hybrid {
                v1: expected_v1,
                v2: expected_v2,
            }
            .persistent_id()
        );
        assert_eq!(
            shared
                .hybrid_v2_metainfo()
                .map(|metainfo| metainfo.info.files[0].pieces_root),
            Some(Some(v2_root))
        );
        assert_eq!(
            TorrentIdentity::Hybrid {
                v1: expected_v1,
                v2: expected_v2,
            }
            .wire_info_hash(),
            prepared.input.info_hash
        );
        drop(shared);

        let peer_listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let peer_address = peer_listener.local_addr().unwrap();
        let remote_peer_id = *b"-RB0001-HYBRID-PEER1";
        let remote = tokio::spawn(async move {
            let (mut stream, _) = peer_listener.accept().await.unwrap();
            let request = crate::peer::handshake::Handshake::read_from(&mut stream)
                .await
                .unwrap();
            assert_eq!(request.info_hash, expected_v1);
            assert!(request.supports_v2());
            let mut response = crate::peer::handshake::Handshake {
                reserved: [0; 8],
                info_hash: expected_v1,
                peer_id: remote_peer_id,
            };
            response.enable_v2();
            response.write_to(&mut stream).await.unwrap();
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut stream)
                .await
                .unwrap();
            PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Interested
            );
            assert_eq!(
                PeerMessage::read_from(&mut stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: data.len() as u32,
                }
            );
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: data.to_vec(),
            }
            .write_to(&mut stream)
            .await
            .unwrap();
        });
        prepared.input.static_peers = vec![PeerInfo {
            peer_id: Some(remote_peer_id),
            ip: peer_address.ip().to_string(),
            port: peer_address.port(),
        }];
        prepared.input.outbound_connector = OutboundPeerConnector::tcp_only();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let stop = shutdown.clone();
        let shared = Arc::clone(&prepared.input.shared_state);
        let monitor = async {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if shared.lock().await.file_manager.left == 0 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            stop.send(true).unwrap();
        };
        let (result, ()) = tokio::join!(run_prepared_torrent(prepared, shutdown), monitor);
        let result = result.unwrap();

        remote.await.unwrap();
        assert_eq!(
            tokio::fs::read(download_path.join("bundle/file.bin"))
                .await
                .unwrap(),
            data
        );
        assert_eq!(result.peer_service.shared.lock().await.file_manager.left, 0);
    }

    #[tokio::test]
    async fn hybrid_magnet_upgrades_v1_swarm_connections_to_v2_wire_hash() {
        use crate::peer::extension::ExtendedHandshake;
        use crate::peer::metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID};

        let directory = tempfile::tempdir().unwrap();
        let download_path = directory.path().join("download");
        let data = b"hybrid magnet";
        let encoded = single_piece_hybrid_metainfo(data);
        let (info_start, info_end) = BencodeValue::location_value(&encoded, b"info").unwrap();
        let raw_info = encoded[info_start..info_end].to_vec();
        let v1_info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
        let v2_info_hash: [u8; 32] = sha2::Sha256::digest(&raw_info).into();
        let v2_wire_info_hash = Metainfo::truncate_v2_info_hash(v2_info_hash);
        let peer_listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let peer_address = peer_listener.local_addr().unwrap();
        let remote_peer_id = *b"-RB0001-HYBRID-MAG01";
        let peer_metadata = raw_info.clone();
        let remote = tokio::spawn(async move {
            let (mut metadata_stream, _) = peer_listener.accept().await.unwrap();
            let metadata_handshake =
                crate::peer::handshake::Handshake::read_from(&mut metadata_stream)
                    .await
                    .unwrap();
            assert_eq!(metadata_handshake.info_hash, v1_info_hash);
            let mut response = crate::peer::handshake::Handshake {
                reserved: [0; 8],
                info_hash: v2_wire_info_hash,
                peer_id: remote_peer_id,
            };
            response.enable_extension_protocol();
            response.enable_v2();
            response.write_to(&mut metadata_stream).await.unwrap();
            let _local_extended = PeerMessage::read_from(&mut metadata_stream, 4096)
                .await
                .unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(peer_metadata.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut metadata_stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut metadata_stream, 4096)
                    .await
                    .unwrap(),
                MetadataMessage::Request { piece: 0 }.encode(7)
            );
            MetadataMessage::Data {
                piece: 0,
                total_size: peer_metadata.len() as u64,
                block: peer_metadata,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut metadata_stream)
            .await
            .unwrap();

            let (mut data_stream, _) = peer_listener.accept().await.unwrap();
            let data_handshake = crate::peer::handshake::Handshake::read_from(&mut data_stream)
                .await
                .unwrap();
            assert_eq!(data_handshake.info_hash, v1_info_hash);
            assert!(data_handshake.supports_v2());
            let mut response = crate::peer::handshake::Handshake {
                reserved: [0; 8],
                info_hash: v2_wire_info_hash,
                peer_id: remote_peer_id,
            };
            response.enable_v2();
            response.write_to(&mut data_stream).await.unwrap();
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut data_stream)
                .await
                .unwrap();
            PeerMessage::Unchoke
                .write_to(&mut data_stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut data_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Interested
            );
            assert_eq!(
                PeerMessage::read_from(&mut data_stream, 1024 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: data.len() as u32,
                }
            );
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: data.to_vec(),
            }
            .write_to(&mut data_stream)
            .await
            .unwrap();
        });
        let magnet = format!(
            "magnet:?xt=urn:btih:{}&xt=urn:btmh:1220{}&x.pe={peer_address}",
            hex::encode(v1_info_hash),
            hex::encode(v2_info_hash)
        );

        let mut prepared = prepare_torrent(magnet, download_path.clone())
            .await
            .unwrap();
        assert_eq!(prepared.input.info_hash, v1_info_hash);
        assert_eq!(
            prepared
                .input
                .shared_state
                .lock()
                .await
                .file_manager
                .file()
                .id,
            TorrentIdentity::Hybrid {
                v1: v1_info_hash,
                v2: v2_info_hash,
            }
            .persistent_id()
        );
        prepared.input.outbound_connector = OutboundPeerConnector::tcp_only();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let stop = shutdown.clone();
        let shared = Arc::clone(&prepared.input.shared_state);
        let monitor = async {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if shared.lock().await.file_manager.left == 0 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            stop.send(true).unwrap();
        };
        let (result, ()) = tokio::join!(run_prepared_torrent(prepared, shutdown), monitor);

        result.unwrap();
        remote.await.unwrap();
        assert_eq!(
            tokio::fs::read(download_path.join("bundle/file.bin"))
                .await
                .unwrap(),
            data
        );
    }

    #[tokio::test]
    async fn v2_magnet_metadata_cache_round_trips_verified_protocol_data() {
        let directory = tempfile::tempdir().unwrap();
        let raw_info = BencodeValue::Dict(BTreeMap::from([
            (
                b"file tree".to_vec(),
                BencodeValue::Dict(BTreeMap::from([(
                    b"file.bin".to_vec(),
                    BencodeValue::Dict(BTreeMap::from([(
                        Vec::new(),
                        BencodeValue::Dict(BTreeMap::from([
                            (b"length".to_vec(), BencodeValue::Integer(1)),
                            (
                                b"pieces root".to_vec(),
                                BencodeValue::String([0x55; 32].to_vec()),
                            ),
                        ])),
                    )])),
                )])),
            ),
            (b"meta version".to_vec(), BencodeValue::Integer(2)),
            (b"name".to_vec(), BencodeValue::String(b"display".to_vec())),
            (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
        ]))
        .encode();
        let info_hash: [u8; 32] = sha2::Sha256::digest(&raw_info).into();
        let metadata = crate::peer::session::V2MetadataDownload {
            skeleton: MetainfoV2::skeleton_from_raw_info(&raw_info).unwrap(),
            raw_info: raw_info.clone(),
            piece_layers: BTreeMap::new(),
        };

        let path = save_v2_magnet_metadata_cache(directory.path(), info_hash, &metadata)
            .await
            .unwrap();
        let restored = load_v2_magnet_metadata_cache(directory.path(), info_hash)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            path,
            v2_magnet_metadata_cache_path(directory.path(), info_hash)
        );
        assert_eq!(restored.raw_info, raw_info);
        assert!(restored.piece_layers.is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn v2_magnet_metadata_cache_does_not_follow_legacy_temporary_symlink() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let raw_info = BencodeValue::Dict(BTreeMap::from([
            (
                b"file tree".to_vec(),
                BencodeValue::Dict(BTreeMap::from([(
                    b"file.bin".to_vec(),
                    BencodeValue::Dict(BTreeMap::from([(
                        Vec::new(),
                        BencodeValue::Dict(BTreeMap::from([
                            (b"length".to_vec(), BencodeValue::Integer(1)),
                            (
                                b"pieces root".to_vec(),
                                BencodeValue::String([0x56; 32].to_vec()),
                            ),
                        ])),
                    )])),
                )])),
            ),
            (b"meta version".to_vec(), BencodeValue::Integer(2)),
            (b"name".to_vec(), BencodeValue::String(b"display".to_vec())),
            (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
        ]))
        .encode();
        let info_hash: [u8; 32] = sha2::Sha256::digest(&raw_info).into();
        let metadata = crate::peer::session::V2MetadataDownload {
            skeleton: MetainfoV2::skeleton_from_raw_info(&raw_info).unwrap(),
            raw_info,
            piece_layers: BTreeMap::new(),
        };
        let cache_path = v2_magnet_metadata_cache_path(directory.path(), info_hash);
        tokio::fs::create_dir_all(cache_path.parent().unwrap())
            .await
            .unwrap();
        let sentinel_path = directory.path().join("outside-sentinel");
        tokio::fs::write(&sentinel_path, b"do not truncate")
            .await
            .unwrap();
        let legacy_temporary_path = cache_path.with_extension("json.tmp");
        symlink(&sentinel_path, &legacy_temporary_path).unwrap();

        save_v2_magnet_metadata_cache(directory.path(), info_hash, &metadata)
            .await
            .unwrap();

        assert_eq!(
            tokio::fs::read(&sentinel_path).await.unwrap(),
            b"do not truncate"
        );
        assert!(
            tokio::fs::symlink_metadata(&legacy_temporary_path)
                .await
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(cache_path.is_file());
    }

    #[tokio::test]
    async fn v2_magnet_metadata_cache_removes_unique_temporary_file_after_rename_error() {
        let directory = tempfile::tempdir().unwrap();
        let raw_info = BencodeValue::Dict(BTreeMap::from([
            (
                b"file tree".to_vec(),
                BencodeValue::Dict(BTreeMap::from([(
                    b"file.bin".to_vec(),
                    BencodeValue::Dict(BTreeMap::from([(
                        Vec::new(),
                        BencodeValue::Dict(BTreeMap::from([
                            (b"length".to_vec(), BencodeValue::Integer(1)),
                            (
                                b"pieces root".to_vec(),
                                BencodeValue::String([0x57; 32].to_vec()),
                            ),
                        ])),
                    )])),
                )])),
            ),
            (b"meta version".to_vec(), BencodeValue::Integer(2)),
            (b"name".to_vec(), BencodeValue::String(b"display".to_vec())),
            (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
        ]))
        .encode();
        let info_hash: [u8; 32] = sha2::Sha256::digest(&raw_info).into();
        let metadata = crate::peer::session::V2MetadataDownload {
            skeleton: MetainfoV2::skeleton_from_raw_info(&raw_info).unwrap(),
            raw_info,
            piece_layers: BTreeMap::new(),
        };
        let cache_path = v2_magnet_metadata_cache_path(directory.path(), info_hash);
        tokio::fs::create_dir_all(&cache_path).await.unwrap();

        assert!(
            save_v2_magnet_metadata_cache(directory.path(), info_hash, &metadata)
                .await
                .is_err()
        );

        let file_name = cache_path.file_name().unwrap().to_string_lossy();
        let mut entries = tokio::fs::read_dir(cache_path.parent().unwrap())
            .await
            .unwrap();
        while let Some(entry) = entries.next_entry().await.unwrap() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            assert!(
                !name.starts_with(&format!(".{file_name}.")) || !name.ends_with(".tmp"),
                "unique temporary cache file was left behind: {name}"
            );
        }
    }

    #[tokio::test]
    async fn v2_magnet_metadata_cache_rejects_wrong_full_info_hash() {
        let directory = tempfile::tempdir().unwrap();
        let expected_info_hash = [0x77; 32];
        let path = v2_magnet_metadata_cache_path(directory.path(), expected_info_hash);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(
            path,
            serde_json::to_vec(&V2MagnetMetadataCache {
                raw_info: b"d1:ai1ee".to_vec(),
                piece_layers: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();

        assert_eq!(
            load_v2_magnet_metadata_cache(directory.path(), expected_info_hash)
                .await
                .unwrap_err()
                .to_string(),
            "cached v2 metadata does not match the expected info hash"
        );
    }

    #[tokio::test]
    async fn v2_magnet_bootstrap_downloads_sha256_metadata_and_piece_layer_proof() {
        use crate::metainfo::{calculate_v2_piece_hash, calculate_v2_root_from_piece_layer};
        use crate::peer::extension::ExtendedHandshake;
        use crate::peer::handshake::Handshake;
        use crate::peer::message::PeerMessage;
        use crate::peer::metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID};
        use sha2::{Digest, Sha256};
        use tokio::net::TcpListener;

        let temp_dir = tempfile::tempdir().unwrap();
        let piece_length = 16 * 1024_u64;
        let data = [
            vec![1_u8; piece_length as usize],
            vec![2_u8; piece_length as usize],
        ]
        .concat();
        let piece_hashes = data
            .chunks(piece_length as usize)
            .map(|piece| calculate_v2_piece_hash(piece, piece_length).unwrap())
            .collect::<Vec<_>>();
        let pieces_root =
            calculate_v2_root_from_piece_layer(&piece_hashes, data.len() as u64, piece_length)
                .unwrap();
        let raw_info = BencodeValue::Dict(BTreeMap::from([
            (
                b"file tree".to_vec(),
                BencodeValue::Dict(BTreeMap::from([(
                    b"magnet.bin".to_vec(),
                    BencodeValue::Dict(BTreeMap::from([(
                        Vec::new(),
                        BencodeValue::Dict(BTreeMap::from([
                            (b"length".to_vec(), BencodeValue::Integer(data.len() as i64)),
                            (
                                b"pieces root".to_vec(),
                                BencodeValue::String(pieces_root.to_vec()),
                            ),
                        ])),
                    )])),
                )])),
            ),
            (b"meta version".to_vec(), BencodeValue::Integer(2)),
            (b"name".to_vec(), BencodeValue::String(b"magnet".to_vec())),
            (
                b"piece length".to_vec(),
                BencodeValue::Integer(piece_length as i64),
            ),
        ]))
        .encode();
        let full_hash: [u8; 32] = Sha256::digest(&raw_info).into();
        let wire_hash = Metainfo::truncate_v2_info_hash(full_hash);
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let peer_address = listener.local_addr().unwrap();
        let remote_peer_id = *b"-RB0001-V2MAGNETPEER";
        let peer_metadata = raw_info.clone();
        let peer_hashes = piece_hashes.clone();
        let remote = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(request.info_hash, wire_hash);
            assert!(request.supports_v2());
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: wire_hash,
                peer_id: remote_peer_id,
            };
            response.enable_v2();
            response.enable_extension_protocol();
            response.write_to(&mut stream).await.unwrap();
            let _local_extended = PeerMessage::read_from(&mut stream, 4096).await.unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(peer_metadata.len() as u64),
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
                total_size: peer_metadata.len() as u64,
                block: peer_metadata,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut stream)
            .await
            .unwrap();
            let PeerMessage::HashRequest(request) =
                PeerMessage::read_from(&mut stream, 4096).await.unwrap()
            else {
                panic!("expected v2 hash request")
            };
            PeerMessage::Hashes {
                request,
                hashes: peer_hashes,
            }
            .write_to(&mut stream)
            .await
            .unwrap();
        });
        let tracker_response = BencodeValue::Dict(BTreeMap::from([
            (b"interval".to_vec(), BencodeValue::Integer(60)),
            (
                b"peers".to_vec(),
                BencodeValue::List(vec![BencodeValue::Dict(BTreeMap::from([
                    (
                        b"ip".to_vec(),
                        BencodeValue::String(peer_address.ip().to_string().into_bytes()),
                    ),
                    (
                        b"peer id".to_vec(),
                        BencodeValue::String(remote_peer_id.to_vec()),
                    ),
                    (
                        b"port".to_vec(),
                        BencodeValue::Integer(i64::from(peer_address.port())),
                    ),
                ]))]),
            ),
        ]))
        .encode();
        let tracker = TrackerManager::with_client(V2MockTrackerClient {
            response: tracker_response,
            urls: Default::default(),
        });
        let magnet = V2MagnetLink::parse(&format!(
            "magnet:?xt=urn:btmh:1220{}&tr=http%3A%2F%2Ftracker.example%2Fannounce",
            hex::encode(full_hash)
        ))
        .unwrap();

        let connector = OutboundPeerConnector::tcp_only();
        let prepared = prepare_v2_magnet_with_connector(
            &magnet,
            &connector,
            temp_dir.path(),
            &tracker,
            None,
            [0x33; 20],
            6881,
            &[],
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            4096,
        )
        .await
        .unwrap();

        remote.await.unwrap();
        assert_eq!(prepared.identity, TorrentIdentity::V2(full_hash));
        assert_eq!(prepared.verified_metadata, raw_info);
        assert_eq!(
            prepared.file_manager.metainfo.piece_layers[&pieces_root],
            piece_hashes
        );
        assert_eq!(prepared.initial_peers.len(), 1);
        assert_eq!(prepared.started_trackers.len(), 1);
        assert!(prepared.bootstrap_tracker.is_some());

        let restored = prepare_v2_magnet(
            &magnet,
            temp_dir.path(),
            &tracker,
            None,
            [0x33; 20],
            6881,
            &[],
            Duration::from_millis(50),
            Duration::from_millis(50),
            Duration::from_millis(50),
            4096,
        )
        .await
        .unwrap();
        assert_eq!(restored.verified_metadata, raw_info);
        assert_eq!(
            restored.file_manager.metainfo.piece_layers[&pieces_root],
            piece_hashes
        );
    }

    #[tokio::test]
    async fn failed_v2_tracker_does_not_fall_back_to_dht_metadata_peer() {
        use crate::peer::extension::ExtendedHandshake;
        use crate::peer::handshake::Handshake;
        use crate::peer::metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID};

        let temp_dir = tempfile::tempdir().unwrap();
        let data = b"x";
        let pieces_root = calculate_v2_file_root(data).unwrap();
        let raw_info = BencodeValue::Dict(BTreeMap::from([
            (
                b"file tree".to_vec(),
                BencodeValue::Dict(BTreeMap::from([(
                    b"fallback.bin".to_vec(),
                    BencodeValue::Dict(BTreeMap::from([(
                        Vec::new(),
                        BencodeValue::Dict(BTreeMap::from([
                            (b"length".to_vec(), BencodeValue::Integer(1)),
                            (
                                b"pieces root".to_vec(),
                                BencodeValue::String(pieces_root.to_vec()),
                            ),
                        ])),
                    )])),
                )])),
            ),
            (b"meta version".to_vec(), BencodeValue::Integer(2)),
            (b"name".to_vec(), BencodeValue::String(b"fallback".to_vec())),
            (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
        ]))
        .encode();
        let full_hash: [u8; 32] = sha2::Sha256::digest(&raw_info).into();
        let wire_hash = Metainfo::truncate_v2_info_hash(full_hash);

        let peer_listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let peer_address = peer_listener.local_addr().unwrap();
        let peer_metadata = raw_info.clone();
        let metadata_peer = tokio::spawn(async move {
            let (mut stream, _) = peer_listener.accept().await.unwrap();
            let request = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(request.info_hash, wire_hash);
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: wire_hash,
                peer_id: *b"-RB0001-V2DHT-FALLBK",
            };
            response.enable_v2();
            response.enable_extension_protocol();
            response.write_to(&mut stream).await.unwrap();
            let _local_extended = PeerMessage::read_from(&mut stream, 4096).await.unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(peer_metadata.len() as u64),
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
                total_size: peer_metadata.len() as u64,
                block: peer_metadata,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut stream)
            .await
            .unwrap();
        });

        let dht_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let seed_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let seed_address = match seed_socket.local_addr().unwrap() {
            std::net::SocketAddr::V4(address) => address,
            std::net::SocketAddr::V6(_) => unreachable!(),
        };
        let seed_node_id = [8; 20];
        let dht_seed = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            loop {
                let (length, source) = seed_socket.recv_from(&mut buffer).await.unwrap();
                match KrpcMessage::decode(&buffer[..length]).unwrap() {
                    KrpcMessage::GetPeersQuery { transaction_id, .. } => {
                        seed_socket
                            .send_to(
                                &KrpcMessage::GetPeersResponseValues {
                                    transaction_id,
                                    node_id: seed_node_id,
                                    token: b"token".to_vec(),
                                    values: vec![match peer_address {
                                        std::net::SocketAddr::V4(address) => address,
                                        std::net::SocketAddr::V6(_) => unreachable!(),
                                    }],
                                    values6: Vec::new(),
                                }
                                .encode()
                                .unwrap(),
                                source,
                            )
                            .await
                            .unwrap();
                        break;
                    }
                    KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                        seed_socket
                            .send_to(
                                &KrpcMessage::FindNodeResponse {
                                    transaction_id,
                                    node_id: seed_node_id,
                                    families: crate::dht::krpc::NodeWant::IPV4,
                                    nodes: Vec::new(),
                                    nodes6: Vec::new(),
                                }
                                .encode()
                                .unwrap(),
                                source,
                            )
                            .await
                            .unwrap();
                    }
                    message => panic!("unexpected DHT message: {message:?}"),
                }
            }
        });
        let (dht_handle, dht_runtime) = spawn_dht_runtime(
            dht_socket,
            [1; 20],
            vec![CompactNode {
                id: seed_node_id,
                address: seed_address,
            }],
            Duration::from_secs(1),
        );
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let tracker = TrackerManager::with_client(FailingRecordingV2TrackerClient {
            calls: std::sync::Arc::clone(&calls),
        });
        let magnet = V2MagnetLink::parse(&format!(
            "magnet:?xt=urn:btmh:1220{}&tr=http%3A%2F%2Ftracker.example%2Fannounce",
            hex::encode(full_hash)
        ))
        .unwrap();

        let result = prepare_v2_magnet(
            &magnet,
            temp_dir.path(),
            &tracker,
            Some(&dht_handle),
            [0x33; 20],
            6881,
            &[],
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            4096,
        )
        .await;

        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(result.is_err());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !metadata_peer.is_finished(),
            "the DHT-only metadata peer must not be contacted after tracker failure"
        );
        assert!(
            !dht_seed.is_finished(),
            "tracker failure must not start a DHT get_peers lookup"
        );
        metadata_peer.abort();
        dht_seed.abort();
        let _ = metadata_peer.await;
        let _ = dht_seed.await;
        drop(dht_handle);
        dht_runtime.await.unwrap();
    }

    #[tokio::test]
    async fn shared_v2_runner_rejects_mismatched_state_before_networking() {
        use crate::metainfo::{MetainfoV2, MetainfoV2Content, MetainfoV2File};
        use crate::tracker::tracker_manager::TrackerManager;

        let directory = tempfile::tempdir().unwrap();
        let metainfo = MetainfoV2 {
            announce: "http://tracker.example/announce".to_owned(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "mismatch".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: 1,
                    pieces_root: Some([0x33; 32]),
                }],
            },
            piece_layers: Default::default(),
        };
        let prepared = PreparedV2Torrent {
            identity: TorrentIdentity::V2([0x11; 32]),
            file_manager: V2FileManager::new(
                V2FileItem::new(metainfo.clone(), [0x11; 32], directory.path().to_path_buf())
                    .unwrap(),
            ),
            tracker_tiers: vec![vec!["http://tracker.example/announce".to_owned()]],
            verified_metadata: Vec::new(),
            initial_peers: Vec::new(),
            started_trackers: HashSet::new(),
            bootstrap_tracker: None,
            static_peer_endpoints: HashSet::new(),
            magnet_tracker_bootstrap: false,
        };
        let shared = Arc::new(tokio::sync::Mutex::new(SharedV2DownloadState::new(
            V2FileManager::new(
                V2FileItem::new(metainfo, [0x22; 32], directory.path().to_path_buf()).unwrap(),
            ),
        )));
        let tracker = TrackerManager::with_client(V2MockTrackerClient {
            response: Vec::new(),
            urls: Arc::new(std::sync::Mutex::new(Vec::new())),
        });
        let (_shutdown_sender, shutdown) = tokio::sync::watch::channel(false);

        let error = run_prepared_v2_torrent_with_shared_state(
            prepared,
            shared,
            shutdown,
            false,
            &tracker,
            None,
            None,
            &OutboundPeerConnector::tcp_only(),
            [0x44; 20],
            6881,
            &[],
            Duration::from_millis(10),
            Duration::from_millis(10),
            Duration::from_millis(10),
            1024,
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "shared v2 state identity does not match prepared torrent"
        );
    }

    #[tokio::test]
    async fn cached_v2_magnet_runner_reaches_late_tracker_within_bootstrap_budget() {
        use crate::metainfo::{MetainfoV2, MetainfoV2Content, MetainfoV2File};
        use crate::peer::handshake::Handshake;
        use tokio::net::TcpListener;

        let directory = tempfile::tempdir().unwrap();
        let piece = b"late v2 tracker";
        let info_hash = [0x29; 32];
        let wire_info_hash = Metainfo::truncate_v2_info_hash(info_hash);
        let metainfo = MetainfoV2 {
            announce: "http://tracker-1.example/announce".to_owned(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "late-v2".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["late-v2.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let peer_listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let peer_address = peer_listener.local_addr().unwrap();
        let remote_peer_id = *b"-RB0001-LATEV2PEER01";
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let remote_shutdown = shutdown_sender.clone();
        let remote = tokio::spawn(async move {
            let (mut stream, _) = peer_listener.accept().await.unwrap();
            let request = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(request.info_hash, wire_info_hash);
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: wire_info_hash,
                peer_id: remote_peer_id,
            };
            response.enable_v2();
            response.write_to(&mut stream).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 1024).await.unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut stream)
                .await
                .unwrap();
            PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
            let request = PeerMessage::read_from(&mut stream, 1024).await.unwrap();
            let begin = match request {
                PeerMessage::Request {
                    piece_index: 0,
                    begin,
                    ..
                } => begin,
                message => panic!("expected v2 piece request, got {message:?}"),
            };
            PeerMessage::Piece {
                piece_index: 0,
                begin,
                block: piece.to_vec(),
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 1024).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            remote_shutdown.send(true).unwrap();
        });
        let urls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let winner_reached = Arc::new(tokio::sync::Notify::new());
        let tracker = TrackerManager::with_client(LateV2TrackerWinnerClient {
            winner_index: 58,
            response: compact_tracker_response(peer_address),
            urls: Arc::clone(&urls),
            winner_reached: Arc::clone(&winner_reached),
        });
        let prepared = PreparedV2Torrent {
            identity: TorrentIdentity::V2(info_hash),
            file_manager: V2FileManager::new(
                V2FileItem::new(metainfo, info_hash, directory.path().to_path_buf()).unwrap(),
            ),
            tracker_tiers: (1..=64)
                .map(|index| vec![format!("http://tracker-{index}.example/announce")])
                .collect(),
            verified_metadata: Vec::new(),
            initial_peers: Vec::new(),
            started_trackers: HashSet::new(),
            bootstrap_tracker: None,
            static_peer_endpoints: HashSet::new(),
            magnet_tracker_bootstrap: true,
        };

        let connector = OutboundPeerConnector::tcp_only();
        let runner = tokio::time::timeout(
            Duration::from_secs(20),
            run_prepared_v2_torrent_with_super_seed_and_shutdown(
                prepared,
                false,
                &tracker,
                None,
                None,
                &connector,
                [0x2a; 20],
                6881,
                &[],
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(60),
                1024,
                shutdown_receiver,
            ),
        );
        let tracker_deadline = async {
            tokio::time::timeout(Duration::from_secs(12), winner_reached.notified())
                .await
                .expect("tracker 58 must be reached inside the bounded magnet race");
        };
        let (result, ()) = tokio::join!(runner, tracker_deadline);
        let result = result
            .expect("v2 runner must stop within its tracker budget")
            .unwrap();

        remote.await.unwrap();
        assert_eq!(result.file_manager.left, 0);
        let urls = urls.lock().unwrap();
        assert!(
            urls.iter()
                .any(|url| url.host_str() == Some("tracker-58.example"))
        );
        assert!(urls.iter().any(|url| {
            url.host_str() == Some("tracker-58.example")
                && url
                    .query_pairs()
                    .any(|(key, value)| key == "event" && value == "stopped")
        }));
    }

    async fn assert_cached_public_v2_magnet_discovery_race(initial_peer: bool) {
        use crate::dht::krpc::KrpcMessage;
        use crate::metainfo::{MetainfoV2, MetainfoV2Content, MetainfoV2File};
        use crate::peer::handshake::Handshake;
        use tokio::net::TcpListener;

        let directory = tempfile::tempdir().unwrap();
        let info_hash = [0x2b; 32];
        let wire_info_hash = Metainfo::truncate_v2_info_hash(info_hash);
        let metainfo = MetainfoV2 {
            announce: "http://tracker-1.example/announce".to_owned(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "cached-dht-race".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["cached-dht-race.bin".to_owned()],
                    length: 1,
                    pieces_root: calculate_v2_file_root(b"x"),
                }],
            },
            piece_layers: Default::default(),
        };

        let peer_listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let std::net::SocketAddr::V4(peer_address) = peer_listener.local_addr().unwrap() else {
            unreachable!()
        };
        let peer_connected = Arc::new(tokio::sync::Notify::new());
        let remote_connected = Arc::clone(&peer_connected);
        let remote = tokio::spawn(async move {
            let (mut stream, _) = peer_listener.accept().await.unwrap();
            let request = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(request.info_hash, wire_info_hash);
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: wire_info_hash,
                peer_id: *b"-RB0001-V2DHT-RACE01",
            };
            response.enable_v2();
            response.write_to(&mut stream).await.unwrap();
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut stream)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 1024).await.unwrap(),
                PeerMessage::Interested
            );
            remote_connected.notify_one();
            let mut buffer = [0_u8; 64];
            while tokio::io::AsyncReadExt::read(&mut stream, &mut buffer)
                .await
                .unwrap_or(0)
                != 0
            {}
        });

        let actor_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let seed_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let std::net::SocketAddr::V4(seed_address) = seed_socket.local_addr().unwrap() else {
            unreachable!()
        };
        let seed_node_id = [0x2c; 20];
        let dht_query_seen = Arc::new(tokio::sync::Notify::new());
        let release_dht = Arc::new(tokio::sync::Notify::new());
        let dht_finished = Arc::new(tokio::sync::Notify::new());
        let seed_query_seen = Arc::clone(&dht_query_seen);
        let seed_release = Arc::clone(&release_dht);
        let seed_finished = Arc::clone(&dht_finished);
        let dht_seed = tokio::spawn(async move {
            let mut buffer = [0_u8; 2048];
            let (transaction_id, source) = loop {
                let (length, source) = seed_socket.recv_from(&mut buffer).await.unwrap();
                match KrpcMessage::decode(&buffer[..length]).unwrap() {
                    KrpcMessage::GetPeersQuery {
                        transaction_id,
                        info_hash,
                        ..
                    } => {
                        assert_eq!(info_hash, wire_info_hash);
                        seed_query_seen.notify_one();
                        break (transaction_id, source);
                    }
                    KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                        seed_socket
                            .send_to(
                                &KrpcMessage::FindNodeResponse {
                                    transaction_id,
                                    node_id: seed_node_id,
                                    families: crate::dht::krpc::NodeWant::IPV4,
                                    nodes: Vec::new(),
                                    nodes6: Vec::new(),
                                }
                                .encode()
                                .unwrap(),
                                source,
                            )
                            .await
                            .unwrap();
                    }
                    message => panic!("unexpected DHT message before get_peers: {message:?}"),
                }
            };
            seed_release.notified().await;
            seed_socket
                .send_to(
                    &KrpcMessage::GetPeersResponseValues {
                        transaction_id,
                        node_id: seed_node_id,
                        token: b"token".to_vec(),
                        values: vec![peer_address],
                        values6: Vec::new(),
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
            loop {
                let (length, source) = seed_socket.recv_from(&mut buffer).await.unwrap();
                match KrpcMessage::decode(&buffer[..length]).unwrap() {
                    KrpcMessage::AnnouncePeerQuery {
                        transaction_id,
                        info_hash,
                        token,
                        ..
                    } => {
                        assert_eq!(info_hash, wire_info_hash);
                        assert_eq!(token, b"token");
                        seed_socket
                            .send_to(
                                &KrpcMessage::announce_peer_response(transaction_id, seed_node_id)
                                    .encode()
                                    .unwrap(),
                                source,
                            )
                            .await
                            .unwrap();
                        seed_finished.notify_one();
                        break;
                    }
                    KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                        seed_socket
                            .send_to(
                                &KrpcMessage::FindNodeResponse {
                                    transaction_id,
                                    node_id: seed_node_id,
                                    families: crate::dht::krpc::NodeWant::IPV4,
                                    nodes: Vec::new(),
                                    nodes6: Vec::new(),
                                }
                                .encode()
                                .unwrap(),
                                source,
                            )
                            .await
                            .unwrap();
                    }
                    message => panic!("unexpected DHT message before announce_peer: {message:?}"),
                }
            }
        });
        let (dht_handle, dht_runtime) = spawn_dht_runtime(
            actor_socket,
            [0x2d; 20],
            vec![CompactNode {
                id: seed_node_id,
                address: seed_address,
            }],
            Duration::from_secs(1),
        );

        let first_empty_seen = Arc::new(tokio::sync::Notify::new());
        let tracker_urls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let tracker = TrackerManager::with_client(EmptyThenPendingV2TrackerClient {
            first_empty_returned: std::sync::atomic::AtomicBool::new(false),
            first_empty_seen: Arc::clone(&first_empty_seen),
            urls: Arc::clone(&tracker_urls),
        });
        let prepared = PreparedV2Torrent {
            identity: TorrentIdentity::V2(info_hash),
            file_manager: V2FileManager::new(
                V2FileItem::new(metainfo, info_hash, directory.path().to_path_buf()).unwrap(),
            ),
            tracker_tiers: (1..=128)
                .map(|index| vec![format!("http://tracker-{index}.example/announce")])
                .collect(),
            verified_metadata: Vec::new(),
            initial_peers: initial_peer
                .then(|| PeerInfo {
                    peer_id: None,
                    ip: peer_address.ip().to_string(),
                    port: peer_address.port(),
                })
                .into_iter()
                .collect(),
            started_trackers: HashSet::new(),
            bootstrap_tracker: None,
            static_peer_endpoints: HashSet::new(),
            magnet_tracker_bootstrap: true,
        };
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let driver_shutdown = shutdown_sender.clone();
        let driver = async {
            tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(first_empty_seen.notified(), dht_query_seen.notified());
                if initial_peer {
                    peer_connected.notified().await;
                    release_dht.notify_one();
                } else {
                    release_dht.notify_one();
                    peer_connected.notified().await;
                }
                dht_finished.notified().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            })
            .await
            .expect(if initial_peer {
                "cached peer session and discovery must run before the pending tracker race"
            } else {
                "DHT peer path must not wait for the pending 20 second tracker race"
            });
            driver_shutdown.send(true).unwrap();
        };
        let connector = OutboundPeerConnector::tcp_only();
        let runner = run_prepared_v2_torrent_with_super_seed_and_shutdown(
            prepared,
            false,
            &tracker,
            Some(&dht_handle),
            None,
            &connector,
            [0x2e; 20],
            6881,
            &[],
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(60),
            1024,
            shutdown_receiver,
        );

        let (result, ()) = tokio::join!(runner, driver);
        let result = result.unwrap();
        assert_eq!(result.selected_tracker, "DHT");
        assert!({
            let urls = tracker_urls.lock().unwrap();
            urls.iter().any(|url| {
                url.query_pairs()
                    .any(|(key, value)| key == "event" && value == "stopped")
            })
        });
        remote.await.unwrap();
        dht_seed.await.unwrap();
        drop(dht_handle);
        dht_runtime.await.unwrap();
    }

    #[tokio::test]
    async fn cached_public_v2_magnet_dht_peer_does_not_wait_for_pending_tracker_race() {
        assert_cached_public_v2_magnet_discovery_race(false).await;
    }

    #[tokio::test]
    async fn cached_public_v2_magnet_initial_peer_starts_while_discovery_is_pending() {
        assert_cached_public_v2_magnet_discovery_race(true).await;
    }

    #[tokio::test]
    async fn shared_v2_runner_shutdown_interrupts_the_inbound_peer_wait() {
        use crate::metainfo::{MetainfoV2, MetainfoV2Content, MetainfoV2File};
        use crate::tracker::response::TrackerResponseSuccessInfo;
        use crate::tracker::tracker_manager::TrackerManager;

        let directory = tempfile::tempdir().unwrap();
        let info_hash = [0x31; 32];
        let tracker_url = "http://tracker.example/announce".to_owned();
        let metainfo = MetainfoV2 {
            announce: tracker_url.clone(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "shutdown".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: 1,
                    pieces_root: Some([0x32; 32]),
                }],
            },
            piece_layers: Default::default(),
        };
        let file_manager = V2FileManager::new(
            V2FileItem::new(metainfo, info_hash, directory.path().to_path_buf()).unwrap(),
        );
        let prepared = PreparedV2Torrent {
            identity: TorrentIdentity::V2(info_hash),
            file_manager,
            tracker_tiers: vec![vec!["http://tracker.example/announce".to_owned()]],
            verified_metadata: Vec::new(),
            initial_peers: Vec::new(),
            started_trackers: HashSet::from([tracker_url.clone()]),
            bootstrap_tracker: Some((
                tracker_url,
                TrackerResponse::Success(TrackerResponseSuccessInfo {
                    interval: 60,
                    peers: Vec::new(),
                    external_ip: None,
                    ..Default::default()
                }),
            )),
            static_peer_endpoints: HashSet::new(),
            magnet_tracker_bootstrap: false,
        };
        let tracker_urls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let tracker = TrackerManager::with_client(V2MockTrackerClient {
            response: b"d8:intervali60e5:peers0:e".to_vec(),
            urls: Arc::clone(&tracker_urls),
        });
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
        let (_inbound_sender, mut inbound) = tokio::sync::mpsc::channel(1);
        let stop = async move {
            tokio::task::yield_now().await;
            shutdown_sender.send_replace(true);
        };
        let connector = OutboundPeerConnector::tcp_only();
        let run = run_prepared_v2_torrent_with_super_seed_and_shutdown(
            prepared,
            false,
            &tracker,
            None,
            Some(&mut inbound),
            &connector,
            [0x44; 20],
            6881,
            &[],
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            1024,
            shutdown,
        );

        let (result, ()) = tokio::time::timeout(Duration::from_millis(200), async {
            tokio::join!(run, stop)
        })
        .await
        .expect("shutdown must interrupt the 30 second inbound wait");
        assert_eq!(result.unwrap().file_manager.left, 1);
        assert!(tracker_urls.lock().unwrap().iter().any(|url| {
            url.query_pairs()
                .any(|(key, value)| key == "event" && value == "stopped")
        }));
    }

    #[tokio::test]
    async fn v2_stopped_cleanup_uses_registered_session_when_started_set_is_empty() {
        let urls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let tracker = TrackerManager::with_client(V2MockTrackerClient {
            response: b"d8:intervali60e5:peers0:e".to_vec(),
            urls: Arc::clone(&urls),
        });
        let request = TrackerRequestParam {
            info_hash: [0x61; 20],
            peer_id: [0x62; 20],
            ip: None,
            port: 6881,
            uploaded: 3,
            downloaded: 5,
            left: 8,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut tiers = vec![vec!["http://tracker.example/announce".to_owned()]];
        let mut started = HashSet::new();
        tracker
            .request_tiers(&mut tiers, &request, &mut started)
            .await
            .unwrap();
        started.clear();
        urls.lock().unwrap().clear();

        announce_v2_stopped_bounded(
            &tracker,
            &mut tiers,
            &mut started,
            &[],
            &request,
            TrackerTransferStats {
                uploaded: 13,
                downloaded: 21,
                left: 0,
            },
        )
        .await;

        let urls = urls.lock().unwrap();
        assert_eq!(urls.len(), 1);
        let pairs = urls[0].query_pairs().collect::<HashMap<_, _>>();
        assert_eq!(pairs.get("event").map(AsRef::as_ref), Some("stopped"));
        assert_eq!(pairs.get("uploaded").map(AsRef::as_ref), Some("13"));
        assert_eq!(pairs.get("downloaded").map(AsRef::as_ref), Some("21"));
        assert_eq!(pairs.get("left").map(AsRef::as_ref), Some("0"));
    }

    #[tokio::test]
    async fn v2_runner_broadcasts_completion_to_every_started_tracker() {
        use crate::metainfo::{MetainfoV2, MetainfoV2Content, MetainfoV2File};
        use crate::peer::handshake::Handshake;
        use crate::peer::message::PeerMessage;
        use crate::tracker::tracker_manager::TrackerManager;
        use tokio::net::TcpListener;

        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"tracker v2";
        let full_hash = [0x72; 32];
        let wire_hash = Metainfo::truncate_v2_info_hash(full_hash);
        let metainfo = MetainfoV2 {
            announce: "http://tracker.example/announce".to_owned(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["tracker.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let peer_address = listener.local_addr().unwrap();
        let remote_peer_id = *b"-RB0001-V2TRACKRPEER";
        let remote = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = Handshake::read_from(&mut stream).await.unwrap();
            assert!(request.supports_v2());
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: wire_hash,
                peer_id: remote_peer_id,
            };
            response.enable_v2();
            response.write_to(&mut stream).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 1024).await.unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Bitfield {
                bytes: vec![0b1000_0000],
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
            assert!(matches!(
                PeerMessage::read_from(&mut stream, 1024).await.unwrap(),
                PeerMessage::Request { piece_index: 0, .. }
            ));
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: piece.to_vec(),
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 1024).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
        });
        let tracker_peer = PeerInfo {
            peer_id: Some(remote_peer_id),
            ip: peer_address.ip().to_string(),
            port: peer_address.port(),
        };
        let tracker_response = BencodeValue::Dict(BTreeMap::from([
            (b"interval".to_vec(), BencodeValue::Integer(60)),
            (
                b"peers".to_vec(),
                BencodeValue::List(vec![BencodeValue::Dict(BTreeMap::from([
                    (
                        b"ip".to_vec(),
                        BencodeValue::String(peer_address.ip().to_string().into_bytes()),
                    ),
                    (
                        b"peer id".to_vec(),
                        BencodeValue::String(remote_peer_id.to_vec()),
                    ),
                    (
                        b"port".to_vec(),
                        BencodeValue::Integer(i64::from(peer_address.port())),
                    ),
                ]))]),
            ),
        ]))
        .encode();
        let urls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let tracker = TrackerManager::with_client(V2MockTrackerClient {
            response: tracker_response,
            urls: std::sync::Arc::clone(&urls),
        });
        let first_tracker = "http://first-tracker.example/announce".to_owned();
        let second_tracker = "http://second-tracker.example/announce".to_owned();
        let prepared = PreparedV2Torrent {
            identity: TorrentIdentity::V2(full_hash),
            file_manager: V2FileManager::new(
                V2FileItem::new(metainfo, full_hash, temp_dir.path().to_path_buf()).unwrap(),
            ),
            tracker_tiers: vec![vec![first_tracker.clone(), second_tracker.clone()]],
            verified_metadata: Vec::new(),
            initial_peers: Vec::new(),
            started_trackers: HashSet::from([first_tracker.clone(), second_tracker]),
            bootstrap_tracker: Some((
                first_tracker,
                TrackerResponse::Success(TrackerResponseSuccessInfo {
                    interval: 60,
                    peers: vec![tracker_peer],
                    external_ip: None,
                    ..Default::default()
                }),
            )),
            static_peer_endpoints: HashSet::new(),
            magnet_tracker_bootstrap: false,
        };

        let result = run_prepared_v2_torrent(
            prepared,
            &tracker,
            None,
            None,
            &OutboundPeerConnector::tcp_only(),
            [0x33; 20],
            6881,
            &[],
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            1024,
        )
        .await
        .unwrap();
        remote.await.unwrap();
        assert_eq!(result.file_manager.left, 0);
        assert_eq!(result.peer_stats.len(), 1);
        let recorded_urls = urls
            .lock()
            .unwrap()
            .iter()
            .map(url::Url::to_string)
            .collect::<Vec<_>>();
        assert_eq!(recorded_urls.len(), 4);
        assert!(
            recorded_urls[..2]
                .iter()
                .all(|url| url.contains("event=completed"))
        );
        assert!(
            recorded_urls[2..]
                .iter()
                .all(|url| url.contains("event=stopped"))
        );
        for event_urls in [&recorded_urls[..2], &recorded_urls[2..]] {
            assert!(
                event_urls
                    .iter()
                    .any(|url| url.contains("first-tracker.example"))
            );
            assert!(
                event_urls
                    .iter()
                    .any(|url| url.contains("second-tracker.example"))
            );
        }
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("tracker.bin"))
                .await
                .unwrap(),
            piece
        );
    }

    #[tokio::test]
    async fn v2_refills_while_a_peer_keeps_connection_open_without_blocks() {
        use crate::metainfo::{MetainfoV2, MetainfoV2Content, MetainfoV2File};
        use crate::peer::{handshake::Handshake, message::PeerMessage};
        let directory = tempfile::tempdir().unwrap();
        let full_hash = [0x61; 32];
        let wire_hash = Metainfo::truncate_v2_info_hash(full_hash);
        let metainfo = MetainfoV2 {
            announce: "http://tracker.example/announce".into(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "stall".into(),
                piece_length: 16384,
                files: vec![MetainfoV2File {
                    path: vec!["stall.bin".into()],
                    length: 1,
                    pieces_root: calculate_v2_file_root(b"x"),
                }],
            },
            piece_layers: Default::default(),
        };
        let file = V2FileItem::new(metainfo, full_hash, directory.path().to_path_buf()).unwrap();
        let shared = Arc::new(tokio::sync::Mutex::new(SharedV2DownloadState::new(
            V2FileManager::new(file.clone()),
        )));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let remote = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            Handshake::read_from(&mut stream).await.unwrap();
            let mut handshake = Handshake {
                reserved: [0; 8],
                info_hash: wire_hash,
                peer_id: [5; 20],
            };
            handshake.enable_v2();
            handshake.write_to(&mut stream).await.unwrap();
            let _ = PeerMessage::read_from(&mut stream, 1024).await.unwrap();
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut stream)
                .await
                .unwrap();
            std::future::pending::<()>().await;
        });
        let urls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let tracker = TrackerManager::with_client(V2MockTrackerClient {
            response: b"d8:intervali60e5:peers0:e".to_vec(),
            urls: urls.clone(),
        });
        let prepared = PreparedV2Torrent {
            identity: TorrentIdentity::V2(full_hash),
            file_manager: V2FileManager::new(file),
            tracker_tiers: vec![vec!["http://tracker.example/announce".into()]],
            verified_metadata: Vec::new(),
            initial_peers: vec![PeerInfo {
                ip: address.ip().to_string(),
                port: address.port(),
                peer_id: None,
            }],
            started_trackers: HashSet::new(),
            bootstrap_tracker: None,
            static_peer_endpoints: HashSet::new(),
            magnet_tracker_bootstrap: false,
        };
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let driver = async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while shared.lock().await.active_peer_count() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(31)).await;
            tokio::time::resume();
            tokio::time::timeout(Duration::from_secs(2), async {
                while urls.lock().unwrap().len() < 2 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("an active but nonproductive session must not suppress refill");
            assert_eq!(shared.lock().await.active_peer_count(), 1);
            stop.send_replace(true);
        };
        let connector = OutboundPeerConnector::tcp_only();
        let runner = run_prepared_v2_torrent_with_shared_state(
            prepared,
            shared.clone(),
            shutdown,
            false,
            &tracker,
            None,
            None,
            &connector,
            [4; 20],
            6882,
            &[],
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(300),
            1024,
        );
        let (result, ()) = tokio::join!(runner, driver);
        assert!(result.is_ok());
        remote.abort();
        let _ = remote.await;
    }

    #[tokio::test]
    async fn v2_runner_downloads_distinct_pieces_from_two_concurrent_peers() {
        use crate::metainfo::{MetainfoV2, MetainfoV2Content, MetainfoV2File};
        use crate::peer::handshake::Handshake;
        use crate::peer::message::PeerMessage;
        use crate::tracker::tracker_manager::TrackerManager;
        use tokio::net::TcpListener;

        let temp_dir = tempfile::tempdir().unwrap();
        let pieces = Arc::new(vec![b"first".to_vec(), b"second".to_vec()]);
        let full_hash = [0x73; 32];
        let wire_hash = Metainfo::truncate_v2_info_hash(full_hash);
        let metainfo = MetainfoV2 {
            announce: "http://tracker.example/announce".to_owned(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: pieces
                    .iter()
                    .enumerate()
                    .map(|(index, piece)| MetainfoV2File {
                        path: vec![format!("{index}.bin")],
                        length: piece.len() as u64,
                        pieces_root: calculate_v2_file_root(piece),
                    })
                    .collect(),
            },
            piece_layers: Default::default(),
        };
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut peer_entries = Vec::new();
        let mut remote_tasks = Vec::new();
        for (suffix, remote_peer_id) in [
            (1_u8, *b"-RB0001-V2CONCUR0001"),
            (2_u8, *b"-RB0001-V2CONCUR0002"),
        ] {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            peer_entries.push(BencodeValue::Dict(BTreeMap::from([
                (
                    b"ip".to_vec(),
                    BencodeValue::String(address.ip().to_string().into_bytes()),
                ),
                (
                    b"peer id".to_vec(),
                    BencodeValue::String(remote_peer_id.to_vec()),
                ),
                (
                    b"port".to_vec(),
                    BencodeValue::Integer(i64::from(address.port())),
                ),
            ])));
            let barrier = Arc::clone(&barrier);
            let pieces = Arc::clone(&pieces);
            remote_tasks.push(tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = Handshake::read_from(&mut stream).await.unwrap();
                assert!(request.supports_v2());
                let mut response = Handshake {
                    reserved: [0; 8],
                    info_hash: wire_hash,
                    peer_id: remote_peer_id,
                };
                // Both TCP handshakes must be in flight before either can
                // complete: this tests connector concurrency, not only sessions.
                barrier.wait().await;
                response.enable_v2();
                response.write_to(&mut stream).await.unwrap();
                assert_eq!(
                    PeerMessage::read_from(&mut stream, 1024).await.unwrap(),
                    PeerMessage::Interested
                );
                barrier.wait().await;
                PeerMessage::Bitfield {
                    bytes: vec![0b1100_0000],
                }
                .write_to(&mut stream)
                .await
                .unwrap();
                PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
                let request = PeerMessage::read_from(&mut stream, 1024).await.unwrap();
                let (piece_index, begin) = match request {
                    PeerMessage::Request {
                        piece_index, begin, ..
                    } => (piece_index, begin),
                    message => panic!("peer {suffix} expected request, got {message:?}"),
                };
                PeerMessage::Piece {
                    piece_index,
                    begin,
                    block: pieces[usize::try_from(piece_index).unwrap()].clone(),
                }
                .write_to(&mut stream)
                .await
                .unwrap();
                assert_eq!(
                    PeerMessage::read_from(&mut stream, 1024).await.unwrap(),
                    PeerMessage::Have { piece_index }
                );
                barrier.wait().await;
                // Drain pending Have messages before closing. Closing with unread
                // TCP data sends RESET and tests teardown timing, not scheduling.
                tokio::time::timeout(Duration::from_secs(2), async {
                    while PeerMessage::read_from(&mut stream, 1024).await.is_ok() {}
                })
                .await
                .expect("completed sessions should close cleanly");
                piece_index
            }));
        }
        let tracker_response = BencodeValue::Dict(BTreeMap::from([
            (b"interval".to_vec(), BencodeValue::Integer(60)),
            (b"peers".to_vec(), BencodeValue::List(peer_entries)),
        ]))
        .encode();
        let tracker = TrackerManager::with_client(V2MockTrackerClient {
            response: tracker_response,
            urls: Arc::new(std::sync::Mutex::new(Vec::new())),
        });
        let prepared = PreparedV2Torrent {
            identity: TorrentIdentity::V2(full_hash),
            file_manager: V2FileManager::new(
                V2FileItem::new(metainfo, full_hash, temp_dir.path().to_path_buf()).unwrap(),
            ),
            tracker_tiers: vec![vec!["http://tracker.example/announce".to_owned()]],
            verified_metadata: Vec::new(),
            initial_peers: Vec::new(),
            started_trackers: HashSet::new(),
            bootstrap_tracker: None,
            static_peer_endpoints: HashSet::new(),
            magnet_tracker_bootstrap: false,
        };

        let result = tokio::time::timeout(
            Duration::from_secs(3),
            run_prepared_v2_torrent(
                prepared,
                &tracker,
                None,
                None,
                &OutboundPeerConnector::tcp_only(),
                [0x33; 20],
                6881,
                &[],
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
                1024,
            ),
        )
        .await
        .expect("v2 peers must run concurrently")
        .unwrap();
        let mut requested = Vec::new();
        for task in remote_tasks {
            requested.push(task.await.unwrap());
        }
        assert!(requested == vec![0, 1] || requested == vec![1, 0]);
        assert_eq!(result.file_manager.left, 0);
        assert!(
            result.outbound_failures.is_empty(),
            "unexpected peer failures: {:?}",
            result.outbound_failures
        );
        assert_eq!(
            result
                .peer_stats
                .iter()
                .map(|(_, stats)| stats.downloaded_pieces)
                .sum::<u64>(),
            2
        );
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("0.bin"))
                .await
                .unwrap(),
            pieces[0]
        );
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("1.bin"))
                .await
                .unwrap(),
            pieces[1]
        );
    }

    #[tokio::test]
    async fn torrent_file_reuses_cached_public_peers_without_leaking_private_peers() {
        for private in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("cached.torrent");
            let raw = single_piece_v1_raw_info(b"cache", private);
            let hash: [u8; 20] = Sha1::digest(&raw).into();
            tokio::fs::write(
                &path,
                [b"d8:announce0:4:info".as_slice(), &raw, b"e"].concat(),
            )
            .await
            .unwrap();
            let download = directory.path().join("download");
            let manager = RuntimeDataManager::new(
                download
                    .join(".rbittorrent/files.json")
                    .to_string_lossy()
                    .into_owned(),
            );
            let mut peer = PeerInfo {
                peer_id: Some([7; 20]),
                ip: "192.0.2.51".to_owned(),
                port: 6881,
            };
            manager
                .save_peers(
                    hash,
                    &[CachedPeer {
                        peer: peer.clone(),
                        source: PeerSource::Dht,
                        last_successful_at: None,
                        last_verified_at: None,
                    }],
                )
                .await
                .unwrap();
            // A persisted identity is only a historical observation of this endpoint.
            peer.peer_id = None;
            let listener = SharedPeerListener::bind(
                "127.0.0.1".parse().unwrap(),
                &[0],
                Duration::from_secs(1),
            )
            .await
            .unwrap();
            let lsd = SharedLsdService::without_socket(listener.local_addr().unwrap().port());
            let mut prepared = prepare_torrent_with_dht_handle_and_services(
                path.to_string_lossy().into_owned(),
                download,
                None,
                listener,
                Some(lsd),
                None,
            )
            .await
            .unwrap();
            assert!(
                prepared.input.static_peers.is_empty(),
                "cache must use normal candidate backoff"
            );
            assert_eq!(
                manager.load_peers(hash).await.unwrap()[0].peer.peer_id,
                Some([7; 20])
            );
            if private {
                assert!(prepared.input.lsd_peers.is_none());
            } else {
                let received = tokio::time::timeout(
                    Duration::from_secs(1),
                    prepared.input.lsd_peers.as_mut().unwrap().recv(),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(received, peer);
            }
        }
    }

    #[tokio::test]
    async fn lsd_observations_reach_details_and_cancel_with_receiver() {
        let telemetry = crate::tracker::tracker_manager::TrackerTelemetry::default();
        let (sender, input) = tokio::sync::mpsc::channel(2);
        let mut receiver = observe_lsd_peers(input, telemetry.clone());
        sender
            .send(PeerInfo {
                peer_id: None,
                ip: "192.0.2.1".to_owned(),
                port: 6881,
            })
            .await
            .unwrap();
        receiver.recv().await.unwrap();
        assert_eq!(telemetry.discovery_result("lsd").returned, Some(1));
        drop(receiver);
        tokio::time::timeout(Duration::from_secs(1), sender.closed())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn deferred_dht_delivers_peer_before_announce_response() {
        let directory = tempfile::tempdir().unwrap();
        let manager = RuntimeDataManager::new(
            directory
                .path()
                .join("files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let (spy, handle, runtime, node_id) = spawn_magnet_dht_spy().await;
        let mut peers = start_deferred_dht_discovery(
            DhtDiscoverySource::Shared(handle.clone()),
            &manager,
            [7; 20],
            [1; 20],
            6881,
            None,
            crate::tracker::tracker_manager::TrackerTelemetry::default(),
        )
        .await
        .unwrap();
        let mut buffer = [0; 2048];
        let (transaction_id, source) = loop {
            let (size, source) =
                tokio::time::timeout(Duration::from_secs(2), spy.recv_from(&mut buffer))
                    .await
                    .unwrap()
                    .unwrap();
            match KrpcMessage::decode(&buffer[..size]).unwrap() {
                KrpcMessage::GetPeersQuery { transaction_id, .. } => {
                    break (transaction_id, source);
                }
                KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                    spy.send_to(
                        &KrpcMessage::FindNodeResponse {
                            transaction_id,
                            node_id,
                            families: crate::dht::krpc::NodeWant::IPV4,
                            nodes: Vec::new(),
                            nodes6: Vec::new(),
                        }
                        .encode()
                        .unwrap(),
                        source,
                    )
                    .await
                    .unwrap();
                }
                message => panic!("unexpected query: {message:?}"),
            }
        };
        spy.send_to(
            &KrpcMessage::GetPeersResponseValues {
                transaction_id,
                node_id,
                token: vec![1, 2],
                values: vec!["192.0.2.50:6881".parse().unwrap()],
                values6: Vec::new(),
            }
            .encode()
            .unwrap(),
            source,
        )
        .await
        .unwrap();
        let peer = tokio::time::timeout(Duration::from_millis(200), peers.recv())
            .await
            .expect("peer must not wait for announce timeout")
            .unwrap();
        assert_eq!(peer.ip, "192.0.2.50");
        drop(peers);
        assert!(handle.node_health(node_id).await.unwrap().is_some());
        drop(handle);
        tokio::time::timeout(Duration::from_secs(2), runtime)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn dht_bootstrap_ready_retries_once_with_five_second_floor() {
        let (sender, receiver) = tokio::sync::watch::channel(false);
        let started = tokio::time::Instant::now();
        let waiting = tokio::spawn(async move {
            let mut ready = Some(receiver);
            wait_for_dht_refresh(started + Duration::from_secs(60), started, &mut ready).await;
            assert!(ready.is_none());
        });
        tokio::time::advance(Duration::from_secs(1)).await;
        sender.send_replace(true);
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        tokio::time::advance(Duration::from_secs(4)).await;
        waiting.await.unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(5));
        let started = tokio::time::Instant::now();
        wait_for_dht_refresh(started + Duration::from_secs(60), started, &mut None).await;
        assert_eq!(started.elapsed(), Duration::from_secs(60));
    }

    #[tokio::test]
    async fn public_torrent_without_nodes_queries_shared_dht() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("public.torrent");
        let raw_info = single_piece_v1_raw_info(b"public", false);
        let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
        tokio::fs::write(
            &path,
            [b"d8:announce0:4:info".as_slice(), &raw_info, b"e"].concat(),
        )
        .await
        .unwrap();
        let (spy, handle, runtime, node_id) = spawn_magnet_dht_spy().await;
        let listener =
            SharedPeerListener::bind("127.0.0.1".parse().unwrap(), &[0], Duration::from_secs(1))
                .await
                .unwrap();
        let lsd = SharedLsdService::without_socket(listener.local_addr().unwrap().port());
        let mut prepared = tokio::time::timeout(
            Duration::from_secs(2),
            prepare_torrent_with_dht_handle_and_services(
                path.to_string_lossy().into_owned(),
                directory.path().join("download"),
                Some(handle.clone()),
                listener,
                Some(lsd),
                None,
            ),
        )
        .await
        .expect("prepare must not wait for DHT")
        .unwrap();
        assert!(prepared.input.initial_dht_candidates.is_empty());
        let peer = "192.0.2.50:6881".parse().unwrap();
        answer_dht_discover_and_announce(&spy, node_id, info_hash, Some(peer)).await;
        let received = tokio::time::timeout(
            Duration::from_secs(2),
            prepared.input.lsd_peers.as_mut().unwrap().recv(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(received.ip, peer.ip().to_string());
        assert_eq!(received.port, peer.port());
        // Streaming peers may arrive before the round's telemetry is finalized.
        tokio::time::timeout(Duration::from_secs(2), async {
            while prepared
                .input
                .tracker
                .telemetry()
                .discovery_result("dht")
                .returned
                .is_none()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            prepared
                .input
                .tracker
                .telemetry()
                .discovery_result("dht")
                .returned,
            Some(1)
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::time::resume();
        answer_dht_discover_and_announce(&spy, node_id, info_hash, None).await;
        drop(prepared);
        // Dropping this download must leave another user's shared DHT handle usable.
        assert!(handle.node_health(node_id).await.unwrap().is_some());
        drop(handle);
        tokio::time::timeout(Duration::from_secs(2), runtime)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn dropping_merged_discovery_cancels_idle_sources() {
        let (first, first_rx) = tokio::sync::mpsc::channel(1);
        let (second, second_rx) = tokio::sync::mpsc::channel(1);
        let receiver = merge_discovered_peer_receivers([Some(first_rx), Some(second_rx)]).unwrap();
        drop(receiver);
        tokio::time::timeout(Duration::from_millis(200), async {
            tokio::join!(first.closed(), second.closed());
        })
        .await
        .expect("idle discovery sources must observe download cancellation");
    }

    #[tokio::test]
    async fn private_torrent_does_not_register_dht_or_lsd_discovery() {
        let temp_dir = tempfile::tempdir().unwrap();
        let torrent_path = temp_dir.path().join("private.torrent");
        let metainfo = Metainfo {
            announce: "http://tracker.example/announce".to_string(),
            announce_list: None,
            nodes: Some(vec![MetainfoNode {
                host: "192.0.2.1".to_string(),
                port: 6881,
            }]),
            private: true,
            info: MetainfoContent {
                name: "private.bin".to_string(),
                piece_length: 1,
                pieces: vec![[0; 20]],
                file_info: crate::metainfo::MetainfoFile::File(MetainfoFileInfo::new(1)),
            },
        };
        let encoded = BencodeValue::from(BittorrentValue::from(metainfo)).encode();
        tokio::fs::write(&torrent_path, encoded).await.unwrap();

        let listener =
            SharedPeerListener::bind("127.0.0.1".parse().unwrap(), &[0], Duration::from_secs(1))
                .await
                .unwrap();
        let lsd_service = SharedLsdService::without_socket(listener.local_addr().unwrap().port());
        let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let (handle, runtime) =
            spawn_dht_runtime(socket, [1; 20], Vec::new(), Duration::from_secs(1));

        let prepared = prepare_torrent_with_dht_handle_and_services(
            torrent_path.to_string_lossy().into_owned(),
            temp_dir.path().join("download"),
            Some(handle.clone()),
            listener,
            Some(lsd_service.clone()),
            None,
        )
        .await
        .unwrap();

        assert_eq!(prepared.input.local_dht_port, None);
        assert!(prepared.input.dht_runtime.is_none());
        assert!(prepared.input.initial_dht_candidates.is_empty());
        assert!(prepared.input.lsd_peers.is_none());
        assert!(lsd_service.active_info_hashes().await.is_empty());

        drop(prepared);
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn public_and_private_torrents_share_services_without_leaking_discovery() {
        fn encoded_torrent(name: &str, private: bool) -> Vec<u8> {
            BencodeValue::from(BittorrentValue::from(Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private,
                info: MetainfoContent {
                    name: name.to_string(),
                    piece_length: 1,
                    pieces: vec![[private as u8; 20]],
                    file_info: crate::metainfo::MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            }))
            .encode()
        }

        let temp_dir = tempfile::tempdir().unwrap();
        let public_path = temp_dir.path().join("public.torrent");
        let private_path = temp_dir.path().join("private.torrent");
        tokio::fs::write(&public_path, encoded_torrent("public.bin", false))
            .await
            .unwrap();
        tokio::fs::write(&private_path, encoded_torrent("private.bin", true))
            .await
            .unwrap();
        let listener =
            SharedPeerListener::bind("127.0.0.1".parse().unwrap(), &[0], Duration::from_secs(1))
                .await
                .unwrap();
        let lsd_service = SharedLsdService::without_socket(listener.local_addr().unwrap().port());
        let utp_service = SharedUtpService::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let (handle, runtime) =
            spawn_dht_runtime(socket, [1; 20], Vec::new(), Duration::from_secs(1));

        let public = prepare_torrent_with_dht_handle_and_services(
            public_path.to_string_lossy().into_owned(),
            temp_dir.path().join("public-download"),
            Some(handle.clone()),
            listener.clone(),
            Some(lsd_service.clone()),
            Some(utp_service.clone()),
        )
        .await
        .unwrap();
        let private = prepare_torrent_with_dht_handle_and_services(
            private_path.to_string_lossy().into_owned(),
            temp_dir.path().join("private-download"),
            Some(handle.clone()),
            listener,
            Some(lsd_service.clone()),
            Some(utp_service.clone()),
        )
        .await
        .unwrap();

        assert!(public.input.dht_runtime.is_some());
        assert!(public.input.lsd_peers.is_some());
        assert!(private.input.dht_runtime.is_none());
        assert!(private.input.lsd_peers.is_none());
        assert_eq!(
            public.input.outbound_connector.utp_local_addr().unwrap(),
            utp_service.local_addr().unwrap()
        );
        assert_eq!(
            private.input.outbound_connector.utp_local_addr().unwrap(),
            utp_service.local_addr().unwrap()
        );
        assert_eq!(
            lsd_service.active_info_hashes().await,
            vec![public.input.info_hash]
        );

        drop(public);
        drop(private);
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn shared_runtime_task_pings_unique_dual_stack_dht_candidates() {
        let actor_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let actor_socket6 = UdpSocket::bind((std::net::Ipv6Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let mock_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let mock_address = match mock_socket.local_addr().unwrap() {
            std::net::SocketAddr::V4(address) => address,
            std::net::SocketAddr::V6(_) => unreachable!(),
        };
        let remote_node_id = [9; 20];
        let mock_socket6 = UdpSocket::bind((std::net::Ipv6Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let mock_address6 = match mock_socket6.local_addr().unwrap() {
            std::net::SocketAddr::V6(address) => address,
            std::net::SocketAddr::V4(_) => unreachable!(),
        };
        let remote_node_id6 = [8; 20];
        let mock = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (length, source) = mock_socket.recv_from(&mut buffer).await.unwrap();
            let KrpcMessage::PingQuery { transaction_id, .. } =
                KrpcMessage::decode(&buffer[..length]).unwrap()
            else {
                panic!("candidate verification must send ping")
            };
            let response = KrpcMessage::PingResponse {
                transaction_id,
                node_id: remote_node_id,
            }
            .encode()
            .unwrap();
            mock_socket.send_to(&response, source).await.unwrap();
        });
        let mock6 = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (length, source) = mock_socket6.recv_from(&mut buffer).await.unwrap();
            let KrpcMessage::PingQuery { transaction_id, .. } =
                KrpcMessage::decode(&buffer[..length]).unwrap()
            else {
                panic!("IPv6 candidate verification must send ping")
            };
            let response = KrpcMessage::PingResponse {
                transaction_id,
                node_id: remote_node_id6,
            }
            .encode()
            .unwrap();
            mock_socket6.send_to(&response, source).await.unwrap();
        });
        let (handle, runtime) = crate::dht::runtime::spawn_dht_runtime_with_ipv6(
            actor_socket,
            actor_socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let (_stop, stop_rx) = tokio::sync::watch::channel(false);
        let (sender, collector) = start_dht_candidate_collector(Some(handle.clone()), stop_rx);
        let sender = sender.unwrap();
        sender.try_send(mock_address.into()).unwrap();
        sender.try_send(mock_address.into()).unwrap();
        sender.try_send(mock_address6.into()).unwrap();
        sender.try_send(mock_address6.into()).unwrap();
        drop(sender);

        let collected = collector.unwrap().await.unwrap();
        assert_eq!(
            collected.candidates,
            vec![
                std::net::SocketAddr::from(mock_address),
                std::net::SocketAddr::from(mock_address6)
            ]
        );
        assert_eq!(
            collected.verified_nodes,
            vec![CompactNode {
                id: remote_node_id,
                address: mock_address,
            }]
        );
        assert_eq!(
            collected.verified_nodes6,
            vec![CompactNode6 {
                id: remote_node_id6,
                address: mock_address6,
            }]
        );
        assert!(collected.failures.is_empty());
        assert_eq!(
            handle.node_health(remote_node_id).await.unwrap(),
            Some(crate::dht::routing::NodeHealth::Good)
        );
        mock.await.unwrap();
        mock6.await.unwrap();

        let (_stop, stop_rx) = tokio::sync::watch::channel(false);
        let (sender, collector) = start_dht_candidate_collector(None, stop_rx);
        assert!(sender.is_none());
        assert!(collector.is_none());
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn stopping_candidate_collector_cancels_an_inflight_ping() {
        let actor = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let blackhole = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let (handle, runtime) = crate::dht::runtime::spawn_dht_runtime(
            actor,
            [1; 20],
            Vec::new(),
            Duration::from_secs(30),
        );
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        let (sender, collector) = start_dht_candidate_collector(Some(handle.clone()), stop_rx);
        let sender = sender.unwrap();
        sender.try_send(blackhole.local_addr().unwrap()).unwrap();
        let mut packet = [0; 2048];
        tokio::time::timeout(Duration::from_secs(1), blackhole.recv_from(&mut packet))
            .await
            .unwrap()
            .unwrap();
        stop.send_replace(true);
        let result = tokio::time::timeout(Duration::from_millis(300), collector.unwrap())
            .await
            .expect("Stop must not drain slow DHT verification")
            .unwrap();
        assert!(result.verified_nodes.is_empty());
        drop(sender);
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn torrent_nodes_bootstrap_pings_and_records_explicit_ipv4_seed() {
        let actor_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let seed_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let seed_address = match seed_socket.local_addr().unwrap() {
            std::net::SocketAddr::V4(address) => address,
            std::net::SocketAddr::V6(_) => unreachable!(),
        };
        let seed_node_id = [8; 20];
        let seed = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (length, source) = seed_socket.recv_from(&mut buffer).await.unwrap();
            let KrpcMessage::PingQuery { transaction_id, .. } =
                KrpcMessage::decode(&buffer[..length]).unwrap()
            else {
                panic!("torrent node bootstrap must send ping")
            };
            seed_socket
                .send_to(
                    &KrpcMessage::PingResponse {
                        transaction_id,
                        node_id: seed_node_id,
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let metainfo = Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: Some(vec![MetainfoNode {
                host: seed_address.ip().to_string(),
                port: seed_address.port(),
            }]),
            private: false,
            info: MetainfoContent {
                name: "test.bin".to_string(),
                piece_length: 1,
                pieces: vec![[0; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
            },
        };

        let result = bootstrap_metainfo_nodes(&metainfo, &handle, &TokioMetainfoNodeResolver).await;

        assert_eq!(
            result.candidates,
            vec![std::net::SocketAddr::from(seed_address)]
        );
        assert_eq!(
            result.verified_nodes,
            vec![CompactNode {
                id: seed_node_id,
                address: seed_address,
            }]
        );
        assert!(result.failures.is_empty());
        assert_eq!(
            handle.node_health(seed_node_id).await.unwrap(),
            Some(crate::dht::routing::NodeHealth::Good)
        );
        seed.await.unwrap();
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn v2_dht_discovery_uses_truncated_hash_and_announces_with_returned_token() {
        let actor_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let seed_socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let seed_address = match seed_socket.local_addr().unwrap() {
            std::net::SocketAddr::V4(address) => address,
            std::net::SocketAddr::V6(_) => unreachable!(),
        };
        let seed_node_id = [8; 20];
        let info_hash = [7; 20];
        let mut full_info_hash = [9; 32];
        full_info_hash[..20].copy_from_slice(&info_hash);
        let expected_peer: std::net::SocketAddrV4 = "192.0.2.50:6881".parse().unwrap();
        let seed = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (length, source) = seed_socket.recv_from(&mut buffer).await.unwrap();
            let KrpcMessage::GetPeersQuery {
                transaction_id,
                info_hash: received_info_hash,
                ..
            } = KrpcMessage::decode(&buffer[..length]).unwrap()
            else {
                panic!("torrent node discovery must send get_peers")
            };
            assert_eq!(received_info_hash, info_hash);
            seed_socket
                .send_to(
                    &KrpcMessage::GetPeersResponseValues {
                        transaction_id,
                        node_id: seed_node_id,
                        token: b"token".to_vec(),
                        values: vec![expected_peer],
                        values6: Vec::new(),
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
            loop {
                let (length, source) = seed_socket.recv_from(&mut buffer).await.unwrap();
                match KrpcMessage::decode(&buffer[..length]).unwrap() {
                    KrpcMessage::GetPeersQuery { transaction_id, .. } => {
                        seed_socket
                            .send_to(
                                &KrpcMessage::GetPeersResponseValues {
                                    transaction_id,
                                    node_id: seed_node_id,
                                    token: b"token".to_vec(),
                                    values: vec![expected_peer],
                                    values6: Vec::new(),
                                }
                                .encode()
                                .unwrap(),
                                source,
                            )
                            .await
                            .unwrap();
                    }
                    KrpcMessage::AnnouncePeerQuery {
                        transaction_id,
                        info_hash: announced_info_hash,
                        port,
                        implied_port,
                        token,
                        ..
                    } => {
                        assert_eq!(announced_info_hash, info_hash);
                        assert_eq!(port, 51_413);
                        assert!(!implied_port);
                        assert_eq!(token, b"token");
                        seed_socket
                            .send_to(
                                &KrpcMessage::announce_peer_response(transaction_id, seed_node_id)
                                    .encode()
                                    .unwrap(),
                                source,
                            )
                            .await
                            .unwrap();
                        break;
                    }
                    KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                        seed_socket
                            .send_to(
                                &KrpcMessage::FindNodeResponse {
                                    transaction_id,
                                    node_id: seed_node_id,
                                    families: crate::dht::krpc::NodeWant::IPV4,
                                    nodes: Vec::new(),
                                    nodes6: Vec::new(),
                                }
                                .encode()
                                .unwrap(),
                                source,
                            )
                            .await
                            .unwrap();
                    }
                    message => panic!("unexpected DHT message before announce: {message:?}"),
                }
            }
        });
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            [1; 20],
            vec![CompactNode {
                id: seed_node_id,
                address: seed_address,
            }],
            Duration::from_secs(1),
        );

        let peers =
            discover_v2_peers_with_dht(&handle, TorrentIdentity::V2(full_info_hash), 51_413)
                .await
                .unwrap();

        assert_eq!(
            peers,
            vec![PeerInfo {
                peer_id: None,
                ip: expected_peer.ip().to_string(),
                port: expected_peer.port(),
            }]
        );
        seed.await.unwrap();
        drop(handle);
        runtime.await.unwrap();
    }

    #[test]
    fn file_item_starts_with_all_pieces_unfinished() {
        let metainfo = Metainfo {
            announce: "http://tracker.example/announce".to_string(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "file.bin".to_string(),
                piece_length: 4,
                pieces: vec![[1; 20], [2; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(7)),
            },
        };

        let file = create_file_item(
            Some(Path::new("file.torrent")),
            Path::new("downloads"),
            metainfo,
            [3; 20],
            vec![true, true],
        );

        assert_eq!(file.total_size, 7);
        assert_eq!(file.left, 7);
        assert_eq!(file.selected_pieces, vec![true, true]);
        assert_eq!(file.finished_pieces, vec![false, false]);
        assert_eq!(file.verified_pieces, vec![false, false]);
    }

    #[test]
    fn generated_peer_id_is_twenty_printable_ascii_bytes() {
        let peer_id = create_peer_id();

        assert_eq!(&peer_id[..8], b"-RB0001-");
        assert!(peer_id.iter().all(u8::is_ascii_graphic));
        assert!(peer_id[8..].iter().all(u8::is_ascii_hexdigit));
    }
    #[test]
    fn tracker_source_ips_follow_listener_scope_and_preserve_first_seen_order() {
        let listener = "0.0.0.0:6881".parse().unwrap();
        let first = "192.0.2.10".parse().unwrap();
        let second = "198.51.100.20".parse().unwrap();

        assert_eq!(
            validate_tracker_source_ips(listener, &[first, second, first]).unwrap(),
            vec![first, second]
        );
        assert!(validate_tracker_source_ips(listener, &["::1".parse().unwrap()]).is_err());

        let specific_listener = "192.0.2.10:6881".parse().unwrap();
        assert_eq!(
            validate_tracker_source_ips(specific_listener, &[first]).unwrap(),
            vec![first]
        );
        assert!(validate_tracker_source_ips(specific_listener, &[second]).is_err());
    }

    #[test]
    fn peer_listener_family_follows_configured_tracker_sources() {
        assert_eq!(
            peer_listener_ip_for_tracker_sources(&[]).unwrap(),
            "0.0.0.0".parse::<std::net::IpAddr>().unwrap()
        );
        assert_eq!(
            peer_listener_ip_for_tracker_sources(&[
                "192.0.2.10".parse().unwrap(),
                "198.51.100.20".parse().unwrap(),
            ])
            .unwrap(),
            "0.0.0.0".parse::<std::net::IpAddr>().unwrap()
        );
        assert_eq!(
            peer_listener_ip_for_tracker_sources(&[
                "2001:db8::10".parse().unwrap(),
                "2001:db8::20".parse().unwrap(),
            ])
            .unwrap(),
            "::".parse::<std::net::IpAddr>().unwrap()
        );
        assert!(
            peer_listener_ip_for_tracker_sources(&[
                "192.0.2.10".parse().unwrap(),
                "2001:db8::10".parse().unwrap(),
            ])
            .is_err()
        );
    }

    #[tokio::test]
    async fn ipv6_tracker_source_is_covered_by_selected_peer_listener() {
        let source = "::1".parse().unwrap();
        let listener_ip = peer_listener_ip_for_tracker_sources(&[source]).unwrap();
        let listener = crate::peer::session::bind_peer_listener(listener_ip, &[0])
            .await
            .unwrap();
        let listener_address = listener.local_addr().unwrap();

        assert!(listener_address.is_ipv6());
        assert!(listener_address.ip().is_unspecified());
        assert_eq!(
            validate_tracker_source_ips(listener_address, &[source]).unwrap(),
            vec![source]
        );
    }

    #[test]
    fn tracker_source_ips_reject_unspecified_and_multicast_addresses() {
        let listener = "[::]:6881".parse().unwrap();

        assert!(validate_tracker_source_ips(listener, &["::".parse().unwrap()]).is_err());
        assert!(validate_tracker_source_ips(listener, &["ff02::1".parse().unwrap()]).is_err());
        assert!(
            validate_tracker_source_ips(listener, &[])
                .unwrap()
                .is_empty()
        );
    }
}
