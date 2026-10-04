//! Pure-v2 execution: discovery, peer scheduling, tracker lifecycle and shutdown.
//! Preparation and metadata-cache ownership remain in the parent module.
use std::collections::HashSet;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use super::{PreparedV2Torrent, TRACKER_SHUTDOWN_GRACE};
use crate::dht::runtime::DhtRuntimeHandle;
use crate::file_manager::V2FileManager;
use crate::lifecycle::OutboundPeerFailure;
use crate::magnet::MAGNET_TRACKER_BOOTSTRAP_BUDGET;
use crate::magnet_bootstrap::MagnetDhtDiscovery;
use crate::metainfo::TorrentIdentity;
use crate::peer::delivery::{self, DeliveryOutcome};
use crate::peer::inbound::RoutedInboundPeer;
use crate::peer::session::{
    PeerSessionStats, SharedV2DownloadState, V2PeerDownloadConfig, connect_v2_peer_session,
    establish_outbound_peer_session_with_policy, prepare_routed_v2_peer_session,
    run_v2_peer_sessions,
};
use crate::peer::transport::OutboundPeerConnector;
use crate::tracker::request_param::{
    TrackerAnnouncementEvent, TrackerRequestParam, TrackerTransferStats,
};
use crate::tracker::response::{PeerInfo, TrackerResponse, TrackerResponseSuccessInfo};
use crate::tracker::tracker_manager::{
    TrackerHttpClient, TrackerManager, redact_tracker_error_text, redact_tracker_url,
};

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
        Ok(Err(error)) => {
            tracing::warn!(target: "rbittorrent::torrent_runner", %error, "v2 stopped tracker announce failed")
        }
        Err(_) => tracing::warn!(target: "rbittorrent::torrent_runner",
            grace_millis = TRACKER_SHUTDOWN_GRACE.as_millis(),
            "v2 stopped tracker announce exceeded shutdown grace"
        ),
    }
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

struct V2DiscoveryBatch {
    tracker: Option<String>,
    peers: Vec<PeerInfo>,
}

struct V2PublicDiscoveryInput {
    tiers: Vec<Vec<String>>,
    started: HashSet<String>,
    bootstrap: Option<(String, TrackerResponse)>,
    request: TrackerRequestParam,
    initial: bool,
    magnet: bool,
    tex: Option<String>,
}

struct V2PublicDiscoveryResult {
    tiers: Vec<Vec<String>>,
    started: HashSet<String>,
    selected: Option<String>,
    tracker_error: Option<String>,
    dht_error: Option<String>,
    tex_error: Option<String>,
    delivered: usize,
    initial: bool,
    raced_magnet: bool,
}

async fn send_v2_discovery_batch(
    sender: &tokio::sync::mpsc::Sender<V2DiscoveryBatch>,
    info_hash: [u8; 20],
    tracker: Option<&str>,
    peers: &[PeerInfo],
) -> Result<(), String> {
    // Empty successes still carry tracker selection, but never count as peers.
    if peers.is_empty() {
        if delivery::send(
            sender,
            V2DiscoveryBatch {
                tracker: tracker.map(str::to_owned),
                peers: Vec::new(),
            },
        )
        .await
            != DeliveryOutcome::Sent
        {
            return Err("v2 discovery receiver is closed".to_owned());
        }
    } else {
        for batch in peers.chunks(128) {
            crate::pipeline_timing::event(info_hash, "candidates_ready", None, batch.len() as u64);
            if delivery::send(
                sender,
                V2DiscoveryBatch {
                    tracker: tracker.map(str::to_owned),
                    peers: batch.to_vec(),
                },
            )
            .await
                != DeliveryOutcome::Sent
            {
                return Err("v2 discovery receiver is closed".to_owned());
            }
            crate::pipeline_timing::event(
                info_hash,
                "candidates_delivered",
                None,
                batch.len() as u64,
            );
        }
    }
    Ok(())
}

/// One owned, bounded round. Both source futures remain owned until completion
/// or until the feed owner cancels the round; no source outlives that owner.
#[allow(clippy::too_many_arguments)]
async fn stream_v2_public_discovery_round<C: TrackerHttpClient>(
    tracker: &TrackerManager<C>,
    dht_runtime: Option<&DhtRuntimeHandle>,
    identity: TorrentIdentity,
    listen_port: u16,
    source_ips: &[std::net::IpAddr],
    shared: Arc<tokio::sync::Mutex<SharedV2DownloadState>>,
    mut input: V2PublicDiscoveryInput,
    sender: tokio::sync::mpsc::Sender<V2DiscoveryBatch>,
) -> V2PublicDiscoveryResult {
    let raced_magnet = input.magnet && !input.tiers.is_empty() && dht_runtime.is_some();
    let announce_local = input.initial && (input.bootstrap.is_some() || raced_magnet);
    let tracker_source = async {
        let response = if let Some(response) = input.bootstrap.take() {
            Ok(Some(response))
        } else if input.tiers.is_empty() {
            Ok(None)
        } else if input.magnet {
            request_v2_magnet_tracker_round(
                tracker,
                &mut input.tiers,
                &mut input.started,
                source_ips,
                &input.request,
                if input.initial { "bootstrap" } else { "refill" },
                input.initial,
            )
            .await
            .map(Some)
        } else {
            // Retain BEP 12 tier selection; this is not the aggregate public sweep.
            let response = if source_ips.is_empty() {
                tracker
                    .request_tiers(&mut input.tiers, &input.request, &mut input.started)
                    .await
            } else {
                tracker
                    .request_tiers_from_sources(
                        &mut input.tiers,
                        source_ips,
                        &input.request,
                        &mut input.started,
                    )
                    .await
            };
            response.map(Some).map_err(|error| error.to_string())
        };
        let Some((selected, response)) = response? else {
            return Ok::<_, String>((None, 0));
        };
        match response {
            TrackerResponse::Success(success) => {
                send_v2_discovery_batch(
                    &sender,
                    identity.wire_info_hash(),
                    Some(&selected),
                    &success.peers,
                )
                .await?;
                let mut count = success.peers.len();
                if announce_local {
                    let local = tracker
                        .announce_discovered_local_trackers(
                            success.external_ip,
                            &input.request,
                            source_ips,
                        )
                        .await;
                    count += local.len();
                    if !local.is_empty() {
                        send_v2_discovery_batch(&sender, identity.wire_info_hash(), None, &local)
                            .await?;
                    }
                }
                Ok((Some(selected), count))
            }
            TrackerResponse::Failed(failure) => Err(format!(
                "{}: {}",
                if input.initial {
                    "v2 tracker rejected announce"
                } else {
                    "tracker rejected refill"
                },
                redact_tracker_error_text(&failure.fail_reason, &selected)
            )),
        }
    };
    let dht_source = async {
        let Some(runtime) = dht_runtime else {
            return Ok::<_, String>(0);
        };
        let peers =
            discover_v2_peers_with_telemetry(runtime, identity, listen_port, tracker.telemetry())
                .await?;
        if !peers.is_empty() {
            send_v2_discovery_batch(&sender, identity.wire_info_hash(), None, &peers).await?;
        }
        Ok(peers.len())
    };
    let tex_source = async {
        let Some(candidate) = &input.tex else {
            return Ok::<usize, String>(0);
        };
        tracker.telemetry().set_source(
            candidate,
            crate::tracker::tracker_manager::TrackerTelemetrySource::Tex,
        );
        let mut tiers = [vec![candidate.clone()]];
        let mut started = HashSet::new();
        let result = tracker
            .request_tiers(&mut tiers, &input.request, &mut started)
            .await
            .map_err(|error| error.to_string());
        match result {
            Ok((_, TrackerResponse::Success(success))) => {
                let promoted = shared
                    .lock()
                    .await
                    .promote_tex_tracker(candidate)
                    .map_err(|error| error.to_string());
                if let Err(error) = promoted {
                    tracing::warn!(target: "rbittorrent::torrent_runner", %error, "v2 TEX candidate promotion failed");
                    return Err(error);
                }
                let count = success.peers.len();
                if !success.peers.is_empty()
                    && send_v2_discovery_batch(
                        &sender,
                        identity.wire_info_hash(),
                        None,
                        &success.peers,
                    )
                    .await
                    .is_err()
                {
                    return Err("v2 discovery receiver is closed".to_owned());
                }
                Ok(count)
            }
            Ok((_, TrackerResponse::Failed(failure))) => {
                tracing::warn!(target: "rbittorrent::torrent_runner", tracker = %redact_tracker_url(candidate), error = %redact_tracker_error_text(&failure.fail_reason, candidate), "v2 TEX candidate rejected announce");
                Ok(0)
            }
            Err(error) => {
                tracing::warn!(target: "rbittorrent::torrent_runner", tracker = %redact_tracker_url(candidate), %error, "v2 TEX candidate announce failed");
                Ok(0)
            }
        }
    };
    let (tracker_result, dht_result, tex_result) =
        tokio::join!(tracker_source, dht_source, tex_source);
    let (tex_count, tex_error) = match tex_result {
        Ok(count) => (count, None),
        Err(error) => (0, Some(error)),
    };
    let (selected, tracker_count, tracker_error) = match tracker_result {
        Ok((selected, count)) => (selected, count, None),
        Err(error) => (None, 0, Some(error)),
    };
    let (dht_count, dht_error) = match dht_result {
        Ok(count) => (count, None),
        Err(error) => (0, Some(error)),
    };
    V2PublicDiscoveryResult {
        tiers: input.tiers,
        started: input.started,
        selected,
        tracker_error,
        dht_error,
        tex_error,
        delivered: tracker_count + dht_count + tex_count,
        initial: input.initial,
        raced_magnet,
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
) -> Result<super::V2SharedRunResult, Box<dyn Error>> {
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
    let had_initial_peers = !prepared.initial_peers.is_empty();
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
    let public_candidate_stream = !private && !super_seed && prepared.file_manager.left > 0;
    let concurrently_feed_initial_peer = !public_candidate_stream
        && !private
        && !super_seed
        && magnet_tracker_bootstrap
        && prepared.bootstrap_tracker.is_none();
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
                                tracing::debug!(target: "rbittorrent::torrent_runner", %error, "WebTorrent v2 handshake failed");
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
    let initial_discovery_result = if public_candidate_stream {
        Some(Ok((None, Vec::new())))
    } else {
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
                        tracing::warn!(target: "rbittorrent::torrent_runner", error = %dht_error, "v2 DHT discovery failed");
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
                    Err(error) => {
                        tracing::warn!(target: "rbittorrent::torrent_runner", %error, "v2 DHT discovery failed")
                    }
                }
            }
            if peers.is_empty()
                && let Some(error) = tracker_error.take()
            {
                return Err(error);
            }
            if let Some(error) = tracker_error {
                tracing::warn!(target: "rbittorrent::torrent_runner", %error, "v2 tracker discovery failed; continuing with other peers");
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
    let (discovery_sender, mut discovery_receiver) = tokio::sync::mpsc::channel(1);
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
        let mut public_round = public_candidate_stream.then(|| {
            Box::pin(stream_v2_public_discovery_round(
                tracker,
                dht_runtime,
                identity,
                listen_port,
                tracker_source_ips,
                Arc::clone(&shared),
                V2PublicDiscoveryInput {
                    tiers: prepared.tracker_tiers.clone(),
                    started: started_trackers.clone(),
                    bootstrap: prepared.bootstrap_tracker.take(),
                    request: request.clone(),
                    initial: true,
                    magnet: magnet_tracker_bootstrap,
                    tex: None,
                },
                discovery_sender.clone(),
            ))
        });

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
                            session.set_outbound_admission(permit, lease);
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
            if public_round.is_some() || tokio::time::Instant::now() < next_refill {
                tokio::select! {
                    Some(batch) = discovery_receiver.recv(), if public_candidate_stream => {
                        if let Some(tracker) = batch.tracker { selected_tracker = Some(tracker); }
                        candidates.insert_batch(batch.peers.into_iter().map(|peer| {
                            let fixed = prepared.static_peer_endpoints.contains(&(peer.ip.clone(), peer.port));
                            (peer, false, fixed)
                        }).collect(), tokio::time::Instant::now()).await?;
                    }
                    result = async { public_round.as_mut().expect("guarded round").as_mut().await }, if public_round.is_some() => {
                        public_round = None;
                        prepared.tracker_tiers = result.tiers;
                        started_trackers.extend(result.started);
                        if result.selected.is_some() { selected_tracker = result.selected; }
                        shared.lock().await.merge_announced_trackers(started_trackers.iter().map(String::as_str));
                        if let Some(error) = result.tex_error { return Err(error.into()); }
                        let empty_failure = result.delivered == 0 &&
                            ((result.initial && !had_initial_peers && result.tracker_error.is_some()) ||
                             (!result.initial && result.raced_magnet && (result.tracker_error.is_some() || result.dht_error.is_some())));
                        if empty_failure {
                            let error = match (result.tracker_error, result.dht_error) {
                                (Some(tracker_error), Some(dht_error)) if result.initial && result.raced_magnet => format!("v2 tracker discovery failed: {tracker_error}; v2 DHT discovery failed: {dht_error}"),
                                (Some(tracker_error), Some(dht_error)) if result.initial => format!("{tracker_error}; v2 DHT discovery failed: {dht_error}"),
                                (Some(tracker_error), Some(dht_error)) => format!("v2 tracker refill failed: {tracker_error}; v2 DHT refill failed: {dht_error}"),
                                (Some(error), None) if result.initial => error,
                                (Some(error), None) => format!("v2 tracker refill failed: {error}"),
                                (None, Some(error)) => format!("v2 DHT refill failed: {error}"),
                                (None, None) => unreachable!("empty failure requires a source error"),
                            };
                            return Err(error.into());
                        }
                        if let Some(error) = result.tracker_error {
                            tracing::warn!(target: "rbittorrent::torrent_runner", %error, "v2 tracker discovery failed; continuing with other peers");
                        }
                        if let Some(error) = result.dht_error {
                            tracing::warn!(target: "rbittorrent::torrent_runner", %error, "v2 DHT discovery failed; continuing with other peers");
                        }
                        if result.initial { next_refill = tokio::time::Instant::now() + Duration::from_secs(30); }
                    }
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
                                    tracing::warn!(target: "rbittorrent::torrent_runner", %error, "v2 connection task failed");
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
                                Err(error) => tracing::debug!(target: "rbittorrent::torrent_runner", %error, "v2 inbound handshake failed"),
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
            if public_candidate_stream {
                let tex_candidates = shared.lock().await.tex_candidates();
                attempted_tex_trackers.retain(|candidate| tex_candidates.contains(candidate));
                let tex = tex_candidates
                    .into_iter()
                    .find(|candidate| attempted_tex_trackers.insert(candidate.clone()));
                public_round = Some(Box::pin(stream_v2_public_discovery_round(
                    tracker,
                    dht_runtime,
                    identity,
                    listen_port,
                    tracker_source_ips,
                    Arc::clone(&shared),
                    V2PublicDiscoveryInput {
                        tiers: prepared.tracker_tiers.clone(),
                        started: started_trackers.clone(),
                        bootstrap: None,
                        request: refill_request,
                        initial: false,
                        magnet: magnet_tracker_bootstrap,
                        tex,
                    },
                    discovery_sender.clone(),
                )));
                continue;
            }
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
                    Ok((_tracker, TrackerResponse::Failed(failure))) => {
                        tracing::debug!(target: "rbittorrent::torrent_runner",
                            tracker = %redact_tracker_url(&candidate),
                            reason = failure.fail_reason,
                            "v2 TEX candidate rejected announce"
                        )
                    }
                    Err(error) => tracing::debug!(target: "rbittorrent::torrent_runner",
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
                        tracing::warn!(target: "rbittorrent::torrent_runner", %error, "v2 tracker refill failed; continuing with DHT peers");
                    }
                    if let Some(error) = dht_error {
                        tracing::warn!(target: "rbittorrent::torrent_runner", %error, "v2 DHT refill failed; continuing with tracker peers");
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
                    Ok((_, TrackerResponse::Failed(failure))) => {
                        tracing::warn!(target: "rbittorrent::torrent_runner",
                            error = %failure.fail_reason,
                            "v2 tracker refill was rejected"
                        )
                    }
                    Err(error) => {
                        tracing::warn!(target: "rbittorrent::torrent_runner", error = %error, "v2 tracker refill failed")
                    }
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
                    Err(error) => {
                        tracing::warn!(target: "rbittorrent::torrent_runner", %error, "v2 DHT refill failed")
                    }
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
        discovery_receiver.close();
        while let Some(batch) = discovery_receiver.recv().await {
            candidates
                .insert_batch(
                    batch
                        .peers
                        .into_iter()
                        .map(|peer| (peer, false, false))
                        .collect(),
                    tokio::time::Instant::now(),
                )
                .await?;
        }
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
    let timing =
        crate::pipeline_timing::StageTimer::start(identity.wire_info_hash(), "dht_discovery");
    let result = discover_v2_peers_with_dht(runtime, identity, port).await;
    timing.finish(result.is_ok());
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
        tracing::warn!(target: "rbittorrent::torrent_runner",
            ipv4_failures = result.announce.failures.len(),
            ipv6_failures = result.announce6.failures.len(),
            "some v2 DHT announce_peer requests failed"
        );
    }
    Ok(MagnetDhtDiscovery::from_lookup(result.discovery).peer_candidates)
}

#[cfg(test)]
mod tests {
    use super::announce_v2_stopped_bounded;
    use crate::tracker::request_param::{
        TrackerAnnouncementEvent, TrackerRequestParam, TrackerTransferStats,
    };
    use crate::tracker::tracker_manager::{TrackerHttpClient, TrackerManager};
    use std::collections::{HashMap, HashSet};
    use std::error::Error;
    use std::sync::Arc;

    struct V2MockTrackerClient {
        response: Vec<u8>,
        urls: std::sync::Arc<std::sync::Mutex<Vec<url::Url>>>,
    }

    impl TrackerHttpClient for V2MockTrackerClient {
        async fn get(&self, url: url::Url) -> Result<Vec<u8>, Box<dyn Error>> {
            self.urls.lock().unwrap().push(url);
            Ok(self.response.clone())
        }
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
}

#[cfg(test)]
#[path = "v2_runtime/discovery_tests.rs"]
mod discovery_tests;
