use std::collections::{BTreeMap, HashSet, VecDeque};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use once_cell::sync::OnceCell;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use sha2::Digest as Sha256Digest;
use tokio::net::UdpSocket;

use crate::bencode::BencodeValue;
use crate::dht::bootstrap::{DhtBootstrapHost, TokioDhtBootstrapResolver, bootstrap_ipv4};
use crate::dht::compact::{CompactNode, CompactNode6};
use crate::dht::runtime::{
    DhtRuntimeHandle, DhtRuntimeState, RoutingNodeSnapshot, RoutingNodeSnapshot6,
    spawn_dht_runtime, spawn_dht_runtime_with_ipv6_seeds,
};
use crate::file_manager::{
    FileDownloadStatus, FileItem, FileManager, RuntimeDataManager, V2FileItem, V2FileManager,
};
use crate::http_seed::{download_from_http_seeds, parse_http_seed_urls};
use crate::lifecycle::{
    OutboundPeerFailure, run_bep03_lifecycle, run_static_peer_lifecycle,
    watch_tex_tracker_candidates,
};
use crate::lsd::SharedLsdService;
use crate::magnet::{MagnetDocument, V2MagnetLink};
use crate::magnet_bootstrap::{MagnetDhtDiscovery, bootstrap_magnet_with_dht};
use crate::metainfo::{
    Metainfo, MetainfoDocument, MetainfoFile, MetainfoNodeResolver, MetainfoV2,
    TokioMetainfoNodeResolver, TorrentIdentity, validate_hybrid_file_alignment,
};
use crate::peer::session::{
    PeerServiceResult, PeerSessionStats, SharedV2DownloadState, V2PeerDownloadConfig,
    connect_v2_peer_session, download_hybrid_piece_layers_from_candidates,
    download_v2_metadata_and_piece_layers_from_peer, prepare_routed_v2_peer_session,
    run_v2_peer_sessions,
};
use crate::peer::session::{RoutedInboundPeer, SharedDownloadState, SharedPeerListener};
use crate::peer::transport::{OutboundPeerConnector, SharedUtpService};
use crate::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use crate::tracker::response::{PeerInfo, TrackerResponse};
use crate::tracker::tracker_manager::{TokioTrackerSleeper, TrackerHttpClient, TrackerManager};
use crate::web_seed::{download_from_web_seeds, parse_web_seed_urls};

pub struct TorrentTaskInput {
    pub runtime_data_manager: Arc<RuntimeDataManager>,
    pub tracker: TrackerManager,
    pub tracker_tiers: Vec<Vec<String>>,
    pub started_trackers: HashSet<String>,
    pub selected_tracker: Option<String>,
    pub tracker_source_ips: Vec<std::net::IpAddr>,
    pub bootstrap_response: Option<TrackerResponse>,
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
    pub verified_metadata: Option<Vec<u8>>,
    pub shared_state: Arc<tokio::sync::Mutex<SharedDownloadState>>,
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
    let shared = Arc::new(tokio::sync::Mutex::new(SharedV2DownloadState::new(
        prepared.file_manager.checkpoint_copy(),
    )));
    let (_shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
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
    let mut started_trackers = std::mem::take(&mut prepared.started_trackers);
    let request = prepared.tracker_request(
        local_peer_id,
        listen_port,
        Some(TrackerAnnouncementEvent::Started),
    );
    let mut selected_tracker = None;
    let mut peers = std::mem::take(&mut prepared.initial_peers);
    let tracker_peers = if let Some((selected, response)) = prepared.bootstrap_tracker.take() {
        selected_tracker = Some(selected);
        match response {
            TrackerResponse::Success(success) => {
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
                return Err(
                    format!("v2 tracker rejected announce: {}", failure.fail_reason).into(),
                );
            }
        }
    } else if prepared.tracker_tiers.is_empty() {
        Vec::new()
    } else {
        let (selected, response) = if tracker_source_ips.is_empty() {
            tracker
                .request_tiers(&mut prepared.tracker_tiers, &request, &mut started_trackers)
                .await?
        } else {
            tracker
                .request_tiers_from_sources(
                    &mut prepared.tracker_tiers,
                    tracker_source_ips,
                    &request,
                    &mut started_trackers,
                )
                .await?
        };
        selected_tracker = Some(selected);
        match response {
            TrackerResponse::Success(success) => success.peers,
            TrackerResponse::Failed(failure) => {
                return Err(
                    format!("v2 tracker rejected announce: {}", failure.fail_reason).into(),
                );
            }
        }
    };
    peers.extend(tracker_peers);
    if let Some(runtime) = dht_runtime {
        peers.extend(
            discover_v2_peers_with_dht(runtime, prepared.identity, listen_port)
                .await
                .map_err(std::io::Error::other)?,
        );
    }
    let mut seen_peers = HashSet::new();
    peers.retain(|peer| seen_peers.insert((peer.ip.clone(), peer.port)));
    let mut peers = VecDeque::from(peers);
    let mut outbound_failures = Vec::new();
    let private = prepared.file_manager.metainfo.private;
    let metainfo_tracker_tiers = prepared.file_manager.metainfo.tracker_tiers();
    let tex_trackers = metainfo_tracker_tiers
        .iter()
        .flatten()
        .cloned()
        .chain(started_trackers.iter().cloned())
        .collect::<Vec<_>>();
    shared
        .lock()
        .await
        .configure_tex_trackers(private, tex_trackers.iter().map(String::as_str));
    if super_seed {
        shared.lock().await.enable_super_seed()?;
    }
    let (ready_sender, ready_receiver) = tokio::sync::mpsc::channel(20);
    let (active_sessions, mut active_session_count) = tokio::sync::watch::channel(0);
    let (stop_sessions, session_shutdown) = tokio::sync::watch::channel(false);
    let scheduler = run_v2_peer_sessions(
        ready_receiver,
        Arc::clone(&shared),
        20,
        active_sessions,
        session_shutdown,
    );
    let local_dht_port = dht_runtime.map(|runtime| runtime.local_address().port());
    let identity = prepared.identity;
    let allow_pex = !shared.lock().await.file_manager.metainfo.private;
    let feed_sessions = async {
        let mut attempted_tex_trackers = HashSet::new();
        loop {
            let download_complete = {
                let state = shared.lock().await;
                state.file_manager.left == 0 && !state.is_super_seed()
            };
            if download_complete {
                break;
            }
            if let Some(peer) = peers.pop_front() {
                let address = match peer.ip.parse::<std::net::IpAddr>() {
                    Ok(ip) if peer.port > 0 => std::net::SocketAddr::new(ip, peer.port),
                    Ok(_) => {
                        outbound_failures.push(OutboundPeerFailure {
                            peer,
                            error: "peer port must be non-zero".to_owned(),
                        });
                        continue;
                    }
                    Err(error) => {
                        outbound_failures.push(OutboundPeerFailure {
                            peer,
                            error: format!("invalid peer IP address: {error}"),
                        });
                        continue;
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
                let outbound = connect_v2_peer_session(
                    connector,
                    address,
                    config,
                    listen_port,
                    local_dht_port,
                    &verified,
                    allow_pex,
                );
                let outbound = async move { outbound.await.map_err(|error| error.to_string()) };
                tokio::pin!(outbound);
                let routed = if let Some(receiver) = routed_inbound.as_deref_mut() {
                    tokio::select! {
                        result = &mut outbound => {
                            match result {
                                Ok((handshake, session)) => {
                                    ready_sender.send((address, handshake, session)).await
                                        .map_err(|_| "v2 ready session receiver is closed")?;
                                    active_session_count.wait_for(|count| *count > 0).await
                                        .map_err(|_| "v2 active session counter is closed")?;
                                }
                                Err(error) => outbound_failures.push(OutboundPeerFailure {
                                    peer: peer.clone(),
                                    error,
                                }),
                            }
                            None
                        }
                        routed = receiver.recv() => routed,
                    }
                } else {
                    match outbound.await {
                        Ok((handshake, session)) => {
                            ready_sender
                                .send((address, handshake, session))
                                .await
                                .map_err(|_| "v2 ready session receiver is closed")?;
                            active_session_count
                                .wait_for(|count| *count > 0)
                                .await
                                .map_err(|_| "v2 active session counter is closed")?;
                        }
                        Err(error) => outbound_failures.push(OutboundPeerFailure {
                            peer: peer.clone(),
                            error,
                        }),
                    }
                    None
                };
                if let Some(routed) = routed {
                    peers.push_front(peer);
                    let inbound_peer = PeerInfo {
                        peer_id: Some(routed.handshake.peer_id),
                        ip: routed.remote_address.ip().to_string(),
                        port: routed.remote_address.port(),
                    };
                    let verified = shared.lock().await.advertised_pieces();
                    match prepare_routed_v2_peer_session(
                        routed,
                        V2PeerDownloadConfig {
                            expected_peer_id: inbound_peer.peer_id,
                            ..config
                        },
                        listen_port,
                        local_dht_port,
                        &verified,
                        allow_pex,
                    )
                    .await
                    .map_err(|error| error.to_string())
                    {
                        Ok((address, handshake, session)) => {
                            ready_sender
                                .send((address, handshake, session))
                                .await
                                .map_err(|_| "v2 ready session receiver is closed")?;
                            active_session_count
                                .wait_for(|count| *count > 0)
                                .await
                                .map_err(|_| "v2 active session counter is closed")?;
                        }
                        Err(error) => outbound_failures.push(OutboundPeerFailure {
                            peer: inbound_peer,
                            error,
                        }),
                    }
                }
                continue;
            }

            if *active_session_count.borrow() > 0 {
                if let Some(receiver) = routed_inbound.as_deref_mut() {
                    tokio::select! {
                        _ = active_session_count.changed() => {}
                        routed = receiver.recv() => {
                            if let Some(routed) = routed {
                                let inbound_peer = PeerInfo {
                                    peer_id: Some(routed.handshake.peer_id),
                                    ip: routed.remote_address.ip().to_string(),
                                    port: routed.remote_address.port(),
                                };
                                let verified = shared.lock().await.advertised_pieces();
                                let config = V2PeerDownloadConfig {
                                    wire_info_hash: identity.wire_info_hash(),
                                    local_peer_id,
                                    expected_peer_id: inbound_peer.peer_id,
                                    connection_timeout,
                                    handshake_timeout,
                                    message_timeout,
                                    max_message_length,
                                };
                                match prepare_routed_v2_peer_session(
                                    routed, config, listen_port, local_dht_port, &verified, allow_pex,
                                ).await.map_err(|error| error.to_string()) {
                                    Ok((address, handshake, session)) => ready_sender
                                        .send((address, handshake, session)).await
                                        .map_err(|_| "v2 ready session receiver is closed")?,
                                    Err(error) => outbound_failures.push(OutboundPeerFailure {
                                        peer: inbound_peer,
                                        error,
                                    }),
                                }
                            }
                        }
                    }
                } else {
                    let _ = active_session_count.changed().await;
                }
                continue;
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
            let mut refill = Vec::new();
            let tex_candidates = shared.lock().await.tex_candidates();
            attempted_tex_trackers.retain(|candidate| tex_candidates.contains(candidate));
            if let Some(candidate) = tex_candidates
                .into_iter()
                .find(|candidate| attempted_tex_trackers.insert(candidate.clone()))
            {
                let mut tiers = [vec![candidate.clone()]];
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
                        tracker = candidate,
                        reason = failure.fail_reason,
                        "v2 TEX candidate rejected announce"
                    ),
                    Err(error) => tracing::debug!(
                        tracker = candidate,
                        %error,
                        "v2 TEX candidate announce failed"
                    ),
                }
            }
            if !prepared.tracker_tiers.is_empty() {
                let response = if tracker_source_ips.is_empty() {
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
            if let Some(runtime) = dht_runtime {
                match discover_v2_peers_with_dht(runtime, identity, listen_port).await {
                    Ok(discovered) => refill.extend(discovered),
                    Err(error) => tracing::warn!(%error, "v2 DHT refill failed"),
                }
            }
            refill.retain(|candidate| seen_peers.insert((candidate.ip.clone(), candidate.port)));
            peers.extend(refill);
            if peers.is_empty() {
                if let Some(receiver) = routed_inbound.as_deref_mut() {
                    match tokio::time::timeout(Duration::from_secs(30), receiver.recv()).await {
                        Ok(Some(routed)) => {
                            let inbound_peer = PeerInfo {
                                peer_id: Some(routed.handshake.peer_id),
                                ip: routed.remote_address.ip().to_string(),
                                port: routed.remote_address.port(),
                            };
                            let verified = shared.lock().await.advertised_pieces();
                            let config = V2PeerDownloadConfig {
                                wire_info_hash: identity.wire_info_hash(),
                                local_peer_id,
                                expected_peer_id: inbound_peer.peer_id,
                                connection_timeout,
                                handshake_timeout,
                                message_timeout,
                                max_message_length,
                            };
                            match prepare_routed_v2_peer_session(
                                routed,
                                config,
                                listen_port,
                                local_dht_port,
                                &verified,
                                allow_pex,
                            )
                            .await
                            .map_err(|error| error.to_string())
                            {
                                Ok((address, handshake, session)) => {
                                    ready_sender
                                        .send((address, handshake, session))
                                        .await
                                        .map_err(|_| "v2 ready session receiver is closed")?;
                                    active_session_count
                                        .wait_for(|count| *count > 0)
                                        .await
                                        .map_err(|_| "v2 active session counter is closed")?;
                                }
                                Err(error) => outbound_failures.push(OutboundPeerFailure {
                                    peer: inbound_peer,
                                    error,
                                }),
                            }
                            continue;
                        }
                        _ => break,
                    }
                }
                break;
            }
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
    let (feed_result, session_results) = tokio::join!(feed_with_shutdown, scheduler);
    let ((selected_tracker, mut outbound_failures), stopped) =
        feed_result.map_err(std::io::Error::other)?;
    let session_results = session_results.map_err(std::io::Error::other)?;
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
    if !stopped && left > 0 {
        return Err(format!(
            "v2 download stopped with {} bytes left after {} peer failures",
            left,
            outbound_failures.len()
        )
        .into());
    }
    if !stopped && !prepared.tracker_tiers.is_empty() {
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
        if tracker_source_ips.is_empty() {
            tracker
                .request_tiers(
                    &mut prepared.tracker_tiers,
                    &completed,
                    &mut started_trackers,
                )
                .await?;
        } else {
            tracker
                .request_tiers_from_sources(
                    &mut prepared.tracker_tiers,
                    tracker_source_ips,
                    &completed,
                    &mut started_trackers,
                )
                .await?;
        }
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
    let temporary_path = path.with_extension("json.tmp");
    tokio::fs::write(&temporary_path, serde_json::to_vec(&cache)?).await?;
    tokio::fs::rename(temporary_path, &path).await?;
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
    tokio::fs::create_dir_all(download_directory.as_ref()).await?;
    let mut tracker_tiers = magnet
        .trackers
        .iter()
        .cloned()
        .map(|tracker| vec![tracker])
        .collect::<Vec<_>>();
    let mut started_trackers = HashSet::new();
    let mut bootstrap_tracker = None;
    let mut discovered = Vec::new();
    if !tracker_tiers.is_empty() {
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
        let response = if tracker_source_ips.is_empty() {
            tracker
                .request_tiers(&mut tracker_tiers, &request, &mut started_trackers)
                .await?
        } else {
            tracker
                .request_tiers_from_sources(
                    &mut tracker_tiers,
                    tracker_source_ips,
                    &request,
                    &mut started_trackers,
                )
                .await?
        };
        if let TrackerResponse::Success(success) = &response.1 {
            discovered.extend(success.peers.iter().cloned());
        }
        bootstrap_tracker = Some(response);
    }
    if let Some(runtime) = dht_runtime {
        let wire_hash = magnet.wire_info_hash();
        let (lookup4, lookup6) =
            tokio::join!(runtime.discover(wire_hash), runtime.discover6(wire_hash));
        match (lookup4, lookup6) {
            (Ok(lookup4), Ok(lookup6)) => {
                let lookup =
                    crate::dht::lookup::merge_get_peers_results(wire_hash, [lookup4, lookup6]);
                discovered.extend(MagnetDhtDiscovery::from_lookup(lookup).peer_candidates);
            }
            (lookup4, lookup6) => tracing::warn!(
                ipv4_error = ?lookup4.err(),
                ipv6_error = ?lookup6.err(),
                "v2 magnet DHT metadata discovery failed"
            ),
        }
    }
    let candidates = magnet.peer_candidates(&discovered);
    let mut failures = Vec::new();
    let mut metadata =
        load_v2_magnet_metadata_cache(download_directory.as_ref(), magnet.info_hash).await?;
    if metadata.is_none() {
        if candidates.is_empty() {
            return Err("v2 magnet discovery returned no metadata peers".into());
        }
        for peer in &candidates {
            match download_v2_metadata_and_piece_layers_from_peer(
                peer,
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
                    break;
                }
                Err(error) => failures.push(format!("{}:{}: {error}", peer.ip, peer.port)),
            }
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
    prepare_torrent_with_discovery(
        source,
        download_directory,
        dht_runtime.map(DhtDiscoverySource::Direct),
        tracker_source_ips,
        None,
        None,
        None,
    )
    .await
}

pub async fn prepare_torrent_with_dht_handle(
    source: String,
    download_directory: PathBuf,
    dht_runtime: Option<DhtRuntimeHandle>,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    prepare_torrent_with_discovery(
        source,
        download_directory,
        dht_runtime.map(DhtDiscoverySource::Shared),
        Vec::new(),
        None,
        None,
        None,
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
    prepare_torrent_with_discovery(
        source,
        download_directory,
        dht_runtime.map(DhtDiscoverySource::Shared),
        Vec::new(),
        Some(peer_listener),
        lsd_service,
        utp_service,
    )
    .await
}

enum DhtDiscoverySource {
    Direct(DhtRuntimeConfig),
    Shared(DhtRuntimeHandle),
}

async fn prepare_torrent_with_discovery(
    source: String,
    download_directory: PathBuf,
    mut dht_runtime: Option<DhtDiscoverySource>,
    configured_tracker_source_ips: Vec<std::net::IpAddr>,
    shared_peer_listener: Option<SharedPeerListener>,
    shared_lsd_service: Option<SharedLsdService>,
    shared_utp_service: Option<SharedUtpService>,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    tracing::info!(
        source = %source,
        download_directory = %download_directory.display(),
        "download starting"
    );
    tokio::fs::create_dir_all(&download_directory).await?;
    let listener_ip = peer_listener_ip_for_tracker_sources(&configured_tracker_source_ips)?;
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
    let outbound_connector = OutboundPeerConnector::utp_then_tcp(utp_service, 1024 * 1024);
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
    let local_peer_id = create_peer_id();
    let tracker = TrackerManager::new();
    let mut runtime_data_manager = RuntimeDataManager::new(
        download_directory
            .join(".rbittorrent/files.json")
            .to_string_lossy()
            .into_owned(),
    );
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
    ) = if source.starts_with("magnet:") {
        let (magnet, hybrid_v2_topic) = match MagnetDocument::parse(&source)? {
            MagnetDocument::V1(magnet) => (magnet, None),
            MagnetDocument::Hybrid { v1, v2 } => (v1, Some(v2)),
            MagnetDocument::V2(_) => {
                return Err("pure v2 magnet must use the v2 prepare path".into());
            }
        };
        let dht_discovery = match dht_runtime.take() {
            Some(DhtDiscoverySource::Direct(runtime)) => {
                let persisted_seeds = runtime_data_manager.load_dht_routing_snapshot().await?;
                let persisted_seeds6 = runtime_data_manager.load_dht_routing_snapshot6().await?;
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
                let persistence = persist_dht_routing_snapshot(&handle, &runtime_data_manager)
                    .await
                    .map_err(|error| error.to_string());
                let persistence6 = persist_dht_routing_snapshot6(&handle, &runtime_data_manager)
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
                Some(MagnetDhtDiscovery::from_lookup(result.discovery))
            }
            None => None,
        };
        let bootstrap = bootstrap_magnet_with_dht(
            &magnet,
            &tracker,
            &runtime_data_manager,
            dht_discovery.as_ref(),
            hybrid_v2_topic.as_ref().map(V2MagnetLink::wire_info_hash),
            local_peer_id,
            listener_address.port(),
            1024 * 1024,
            Duration::from_secs(15),
            Duration::from_secs(10),
            Duration::from_secs(60),
        )
        .await?;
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
                download_hybrid_piece_layers_from_candidates(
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
            let announce = magnet.trackers.first().cloned().unwrap_or_default();
            let announce_list = (!magnet.trackers.is_empty()).then(|| {
                magnet
                    .trackers
                    .iter()
                    .cloned()
                    .map(|tracker| vec![tracker])
                    .collect()
            });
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
                None => (
                    Vec::new(),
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
        )
    };

    let decentralized_discovery = !metainfo.private;
    if !decentralized_discovery {
        shared_dht_runtime = None;
        static_peers.clear();
    }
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
    if !http_seed_urls.is_empty() {
        let completed = download_from_http_seeds(
            &reqwest::Client::new(),
            &http_seed_urls,
            info_hash,
            &mut file,
            hybrid_v2_metainfo.as_ref(),
        )
        .await?;
        tracing::info!(completed, "downloaded pieces from BEP 17 HTTP seeds");
    }
    if !web_seed_urls.is_empty() {
        let completed = download_from_web_seeds(
            &reqwest::Client::new(),
            &web_seed_urls,
            &mut file,
            hybrid_v2_metainfo.as_ref(),
        )
        .await?;
        tracing::info!(completed, "downloaded pieces from BEP 19 web seeds");
    }
    let file_id = file.id.clone();
    runtime_data_manager.add_file(file).await?;
    let file = runtime_data_manager
        .files
        .remove(&file_id)
        .ok_or("runtime data manager did not retain the download task")?;
    let mut shared_state = SharedDownloadState::from_file_manager(FileManager::new(file));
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
            Ok(peers) => Some(peers),
            Err(error) => {
                listener.unregister(&info_hash).await;
                return Err(std::io::Error::other(error).into());
            }
        },
        false => None,
    };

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
        start_dht_candidate_collector(input.dht_runtime.clone());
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
            let announce = if input.tracker_source_ips.is_empty() {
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
                    tracing::info!(tracker = %tracker_url, "selected tracker for initial announce");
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
                &input.tracker,
                &TokioTrackerSleeper,
                input.tracker_tiers,
                input.started_trackers,
                input.tracker_source_ips,
                &tracker_request,
                selected_tracker,
                initial_response,
                input.listener.listener(),
                Some(&mut input.routed_inbound),
                input.info_hash,
                input.local_peer_id,
                input.local_dht_port,
                dht_candidates,
                lsd_peers,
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
            input.shared_state.lock().await.configure_tex_trackers(
                file.metainfo.private,
                file.metainfo
                    .tracker_tiers()
                    .iter()
                    .flatten()
                    .map(String::as_str),
            );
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
                    Some(tex_peer_receiver),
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
) -> (
    Option<tokio::sync::mpsc::UnboundedSender<std::net::SocketAddr>>,
    Option<tokio::task::JoinHandle<DhtCandidateCollection>>,
) {
    if let Some(runtime) = runtime {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let collector = tokio::spawn(async move {
            let mut candidates = Vec::new();
            let mut verified_nodes = Vec::new();
            let mut verified_nodes6 = Vec::new();
            let mut failures = Vec::new();
            let mut seen = HashSet::new();
            while let Some(candidate) = receiver.recv().await {
                if !seen.insert(candidate) {
                    continue;
                }
                candidates.push(candidate);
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
            }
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
    use std::collections::BTreeMap;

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

    #[test]
    fn private_magnet_requires_successful_tracker_announce() {
        assert_eq!(
            validate_private_magnet_tracker(true, false),
            Err("private magnet requires a successful tracker announce")
        );
        assert!(validate_private_magnet_tracker(true, true).is_ok());
        assert!(validate_private_magnet_tracker(false, false).is_ok());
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

        let prepared = prepare_v2_magnet(
            &magnet,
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
    async fn shared_v2_runner_shutdown_interrupts_the_inbound_peer_wait() {
        use crate::metainfo::{MetainfoV2, MetainfoV2Content, MetainfoV2File};
        use crate::tracker::response::TrackerResponseSuccessInfo;
        use crate::tracker::tracker_manager::TrackerManager;

        let directory = tempfile::tempdir().unwrap();
        let info_hash = [0x31; 32];
        let metainfo = MetainfoV2 {
            announce: "http://tracker.example/announce".to_owned(),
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
        let shared = Arc::new(tokio::sync::Mutex::new(SharedV2DownloadState::new(
            file_manager.checkpoint_copy(),
        )));
        let prepared = PreparedV2Torrent {
            identity: TorrentIdentity::V2(info_hash),
            file_manager,
            tracker_tiers: vec![vec!["http://tracker.example/announce".to_owned()]],
            verified_metadata: Vec::new(),
            initial_peers: Vec::new(),
            started_trackers: HashSet::new(),
            bootstrap_tracker: Some((
                "http://tracker.example/announce".to_owned(),
                TrackerResponse::Success(TrackerResponseSuccessInfo {
                    interval: 60,
                    peers: Vec::new(),
                    external_ip: None,
                }),
            )),
        };
        let tracker = TrackerManager::with_client(V2MockTrackerClient {
            response: Vec::new(),
            urls: Arc::new(std::sync::Mutex::new(Vec::new())),
        });
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
        let (_inbound_sender, mut inbound) = tokio::sync::mpsc::channel(1);
        let stop = async move {
            tokio::task::yield_now().await;
            shutdown_sender.send_replace(true);
        };
        let connector = OutboundPeerConnector::tcp_only();
        let run = run_prepared_v2_torrent_with_shared_state(
            prepared,
            Arc::clone(&shared),
            shutdown,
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
        );

        let (result, ()) = tokio::time::timeout(Duration::from_millis(200), async {
            tokio::join!(run, stop)
        })
        .await
        .expect("shutdown must interrupt the 30 second inbound wait");
        assert!(result.is_ok());
        assert_eq!(shared.lock().await.file_manager.left, 1);
    }

    #[tokio::test]
    async fn v2_runner_announces_downloads_from_tracker_peer_and_completes() {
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
        assert_eq!(recorded_urls.len(), 2);
        assert!(recorded_urls[0].contains("event=started"));
        assert!(recorded_urls[1].contains("event=completed"));
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("tracker.bin"))
                .await
                .unwrap(),
            piece
        );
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
        let (sender, collector) = start_dht_candidate_collector(Some(handle.clone()));
        let sender = sender.unwrap();
        sender.send(mock_address.into()).unwrap();
        sender.send(mock_address.into()).unwrap();
        sender.send(mock_address6.into()).unwrap();
        sender.send(mock_address6.into()).unwrap();
        drop(sender);

        let collected = collector.unwrap().await.unwrap();
        assert_eq!(
            collected.candidates,
            vec![mock_address.into(), mock_address6.into()]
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

        let (sender, collector) = start_dht_candidate_collector(None);
        assert!(sender.is_none());
        assert!(collector.is_none());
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

        assert_eq!(result.candidates, vec![seed_address.into()]);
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
