use std::error::Error;
use std::time::Duration;

use tokio::net::TcpListener;

use crate::file_manager::{FileItem, RuntimeDataManager};
use crate::peer::handshake::Handshake;
use crate::peer::session::{
    PeerServiceResult, PeerSession, RoutedInboundPeer, SharedDownloadState,
    run_peer_service_with_routed_inbound, run_peer_service_with_shared_state,
};
use crate::peer::transport::{OutboundPeerConnector, PeerTransport};
use crate::tracker::request_param::TrackerRequestParam;
use crate::tracker::request_param::TrackerTransferStats;
use crate::tracker::response::{PeerInfo, TrackerResponse};
use crate::tracker::tracker_manager::{TrackerHttpClient, TrackerManager, TrackerSleeper};

const PEER_REPLENISHMENT_INTERVAL: Duration = Duration::from_secs(30);
const STATIC_PEER_RECONNECT_INTERVAL: Duration = Duration::from_secs(1);
const TEX_CANDIDATE_POLL_INTERVAL: Duration = Duration::from_secs(1);

fn tracker_replenishment_enabled(private: bool) -> bool {
    !private
}

async fn forward_discovered_peers(
    mut discovered: tokio::sync::mpsc::Receiver<PeerInfo>,
    peer_batches: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            peer = discovered.recv() => match peer {
                Some(peer) => {
                    tokio::select! {
                        biased;
                        changed = shutdown.changed() => {
                            if changed.is_err() || *shutdown.borrow() {
                                return Ok(());
                            }
                        }
                        sent = peer_batches.send(vec![peer]) => {
                            sent.map_err(|_| "peer batch receiver was dropped".to_string())?;
                        }
                    }
                }
                None => return Ok(()),
            }
        }
    }
}

pub(crate) async fn watch_tex_tracker_candidates<C: TrackerHttpClient>(
    tracker_manager: &TrackerManager<C>,
    shared: std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>,
    tracker_request: TrackerRequestParam,
    peer_batches: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    let mut attempted = std::collections::HashSet::new();
    let mut interval = tokio::time::interval(TEX_CANDIDATE_POLL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            _ = interval.tick() => {
                let candidates = shared.lock().await.take_tex_candidates();
                attempted.retain(|tracker| candidates.contains(tracker));
                let Some(candidate) = candidates.into_iter().find(|tracker| attempted.insert(tracker.clone())) else {
                    continue;
                };
                let mut tiers = [vec![candidate.clone()]];
                let mut started = std::collections::HashSet::new();
                let mut request = tracker_request.clone();
                request.event = None;
                let announce = tracker_manager
                    .request_tiers(&mut tiers, &request, &mut started)
                    .await
                    .map_err(|error| error.to_string());
                match announce {
                    Ok((_tracker, TrackerResponse::Success(success))) => {
                        shared.lock().await.promote_tex_tracker(&candidate)
                            .map_err(|error| error.to_string())?;
                        if !success.peers.is_empty() {
                            peer_batches.send(success.peers).await
                                .map_err(|_| "peer batch receiver was dropped".to_owned())?;
                        }
                    }
                    Ok((_tracker, TrackerResponse::Failed(failure))) => {
                        tracing::debug!(tracker = candidate, reason = failure.fail_reason, "TEX candidate rejected announce");
                    }
                    Err(error) => tracing::debug!(tracker = candidate, %error, "TEX candidate announce failed"),
                }
            }
        }
    }
}

async fn forward_peer_batches(
    mut batches: tokio::sync::mpsc::Receiver<Vec<PeerInfo>>,
    peer_batches: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            batch = batches.recv() => match batch {
                Some(batch) => peer_batches.send(batch).await
                    .map_err(|_| "peer batch receiver was dropped".to_owned())?,
                None => return Ok(()),
            }
        }
    }
}

pub struct Bep03LifecycleResult {
    pub latest_tracker_response: TrackerResponse,
    pub peer_service: PeerServiceResult,
    pub outbound_failures: Vec<OutboundPeerFailure>,
}

pub struct StaticPeerLifecycleResult {
    pub peer_service: PeerServiceResult,
    pub outbound_failures: Vec<OutboundPeerFailure>,
}

enum VerifiedPiecesSource {
    #[cfg(test)]
    Snapshot(Vec<bool>),
    Shared(std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>),
}

impl VerifiedPiecesSource {
    async fn snapshot(&self) -> Vec<bool> {
        match self {
            #[cfg(test)]
            Self::Snapshot(pieces) => pieces.clone(),
            Self::Shared(shared) => shared.lock().await.advertised_pieces(),
        }
    }
}

#[derive(Debug)]
pub struct OutboundPeerFailure {
    pub peer: PeerInfo,
    pub error: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PrivateTrackerScope {
    tracker: String,
    generation: u64,
    peers: std::collections::HashSet<(String, u16)>,
}

type TrackerPeerObservation = (String, Vec<PeerInfo>);

async fn reduce_private_tracker_observations(
    mut observations: tokio::sync::mpsc::UnboundedReceiver<TrackerPeerObservation>,
    scope: tokio::sync::watch::Sender<PrivateTrackerScope>,
    generation: tokio::sync::watch::Sender<u64>,
    peer_batches: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        let observation = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
                continue;
            }
            observation = observations.recv() => observation,
        };
        let Some((tracker, peers)) = observation else {
            return;
        };
        let mut next = scope.borrow().clone();
        let switched = next.observe(tracker, &peers);
        if switched {
            generation.send_replace(next.generation);
        }
        scope.send_replace(next);
        if peer_batches.send(peers).await.is_err() {
            return;
        }
    }
}

impl PrivateTrackerScope {
    fn new(tracker: String, peers: &[PeerInfo]) -> Self {
        Self {
            tracker,
            generation: 0,
            peers: peers
                .iter()
                .map(|peer| (peer.ip.clone(), peer.port))
                .collect(),
        }
    }

    fn observe(&mut self, tracker: String, peers: &[PeerInfo]) -> bool {
        if self.tracker == tracker {
            self.peers
                .extend(peers.iter().map(|peer| (peer.ip.clone(), peer.port)));
            return false;
        }
        self.tracker = tracker;
        self.generation = self.generation.saturating_add(1);
        self.peers = peers
            .iter()
            .map(|peer| (peer.ip.clone(), peer.port))
            .collect();
        true
    }
}

async fn request_tracker_peers_if_below_target<C: TrackerHttpClient>(
    tracker_manager: &TrackerManager<C>,
    tracker_tiers: &mut [Vec<String>],
    started_trackers: &mut std::collections::HashSet<String>,
    tracker_request: &TrackerRequestParam,
    tracker_source_ips: &[std::net::IpAddr],
    active_sessions: usize,
    target_sessions: usize,
) -> Result<Option<(String, Vec<PeerInfo>)>, Box<dyn Error>> {
    if active_sessions >= target_sessions {
        return Ok(None);
    }
    let mut request = tracker_request.clone();
    request.event = None;
    let (tracker, response) = if tracker_source_ips.is_empty() {
        tracker_manager
            .request_tiers(tracker_tiers, &request, started_trackers)
            .await?
    } else {
        tracker_manager
            .request_tiers_from_sources(
                tracker_tiers,
                tracker_source_ips,
                &request,
                started_trackers,
            )
            .await?
    };
    let peers = match response {
        TrackerResponse::Success(success) => success.peers,
        TrackerResponse::Failed(failure) => {
            return Err(format!(
                "tracker rejected peer replenishment: {}",
                failure.fail_reason
            )
            .into());
        }
    };
    Ok(Some((tracker, peers)))
}

#[allow(clippy::too_many_arguments)]
async fn watch_tracker_peer_replenishment<C: TrackerHttpClient>(
    tracker_manager: &TrackerManager<C>,
    mut tracker_tiers: Vec<Vec<String>>,
    mut started_trackers: std::collections::HashSet<String>,
    tracker_request: TrackerRequestParam,
    tracker_source_ips: Vec<std::net::IpAddr>,
    mut active_sessions: tokio::sync::watch::Receiver<usize>,
    target_sessions: usize,
    minimum_interval: Duration,
    peer_batches: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    private_tracker_observations: Option<
        tokio::sync::mpsc::UnboundedSender<TrackerPeerObservation>,
    >,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), Box<dyn Error>> {
    if minimum_interval.is_zero() {
        return Err("peer replenishment interval must be positive".into());
    }
    let mut previous_active = *active_sessions.borrow_and_update();
    let mut last_request = None;
    let mut interval = tokio::time::interval(minimum_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    loop {
        let should_check = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
                false
            }
            changed = active_sessions.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                let active = *active_sessions.borrow_and_update();
                let dropped = active < previous_active;
                previous_active = active;
                dropped
            }
            _ = interval.tick() => true,
        };
        let interval_elapsed = last_request
            .is_none_or(|last: tokio::time::Instant| last.elapsed() >= minimum_interval);
        let current_active_sessions = *active_sessions.borrow();
        let peers = if should_check && interval_elapsed {
            request_tracker_peers_if_below_target(
                tracker_manager,
                &mut tracker_tiers,
                &mut started_trackers,
                &tracker_request,
                &tracker_source_ips,
                current_active_sessions,
                target_sessions,
            )
            .await
            .map_err(|error| std::io::Error::other(error.to_string()))?
        } else {
            None
        };
        if let Some((tracker, peers)) = peers {
            last_request = Some(tokio::time::Instant::now());
            if let Some(observations) = &private_tracker_observations {
                let _ = observations.send((tracker, peers.clone()));
            }
            if private_tracker_observations.is_none() {
                peer_batches
                    .send(peers)
                    .await
                    .map_err(|_| "outbound peer batch receiver is closed")?;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn connect_tracker_peers(
    file_manager: std::sync::Arc<RuntimeDataManager>,
    connector: OutboundPeerConnector,
    peers: Vec<PeerInfo>,
    info_hash: [u8; 20],
    upgraded_info_hash: Option<[u8; 20]>,
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: u16,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    private_tracker_scope: Option<tokio::sync::watch::Receiver<PrivateTrackerScope>>,
    local_verified_pieces: Vec<bool>,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_outbound_sessions: usize,
    connected: tokio::sync::mpsc::Sender<(
        std::net::SocketAddr,
        Handshake,
        PeerSession<PeerTransport>,
    )>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<Vec<OutboundPeerFailure>, String> {
    if max_outbound_sessions == 0 {
        return Err("outbound connection concurrency limit must be positive".to_string());
    }
    let mut failures = Vec::new();
    let mut pending = std::collections::VecDeque::new();
    for peer in peers {
        let port = peer.port;
        match peer.ip.parse() {
            Ok(ip) => pending.push_back((peer, std::net::SocketAddr::new(ip, port))),
            Err(error) => {
                let error = format!("invalid peer IP address: {error}");
                failures.push(OutboundPeerFailure { peer, error });
            }
        }
    }
    let verified = std::sync::Arc::new(local_verified_pieces);
    let mut tasks = tokio::task::JoinSet::new();
    while tasks.len() < max_outbound_sessions {
        let Some((peer, address)) = pending.pop_front() else {
            break;
        };
        spawn_outbound_connect(
            &mut tasks,
            connector.clone(),
            peer,
            address,
            info_hash,
            upgraded_info_hash,
            local_peer_id,
            local_metadata_size,
            local_listen_port,
            local_dht_port,
            allow_pex,
            enable_v2,
            private_tracker_scope.clone(),
            std::sync::Arc::clone(&verified),
            max_message_length,
            connection_timeout,
            handshake_timeout,
            message_timeout,
            connected.clone(),
            std::sync::Arc::clone(&session_slots),
            shutdown.clone(),
        );
    }
    while !tasks.is_empty() {
        let joined = tokio::select! {
            biased;
            _ = shutdown.changed() => {
                tasks.abort_all();
                break;
            }
            joined = tasks.join_next() => joined,
        };
        let Some(Ok((peer, result))) = joined else {
            continue;
        };
        match result {
            Ok(Some(successful_peer)) => {
                let successful_at = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(|error| error.to_string())?
                    .as_secs();
                file_manager
                    .record_successful_peer(info_hash, successful_peer, successful_at)
                    .await
                    .map_err(|error| error.to_string())?;
            }
            Ok(None) => {}
            Err(error) => {
                failures.push(OutboundPeerFailure { peer, error });
            }
        }
        if let Some((peer, address)) = pending.pop_front() {
            spawn_outbound_connect(
                &mut tasks,
                connector.clone(),
                peer,
                address,
                info_hash,
                upgraded_info_hash,
                local_peer_id,
                local_metadata_size,
                local_listen_port,
                local_dht_port,
                allow_pex,
                enable_v2,
                private_tracker_scope.clone(),
                std::sync::Arc::clone(&verified),
                max_message_length,
                connection_timeout,
                handshake_timeout,
                message_timeout,
                connected.clone(),
                std::sync::Arc::clone(&session_slots),
                shutdown.clone(),
            );
        }
    }
    Ok(failures)
}

#[allow(clippy::too_many_arguments)]
async fn connect_peer_batches(
    file_manager: std::sync::Arc<RuntimeDataManager>,
    connector: OutboundPeerConnector,
    mut peer_batches: tokio::sync::mpsc::Receiver<Vec<PeerInfo>>,
    local_listener: std::net::SocketAddr,
    info_hash: [u8; 20],
    upgraded_info_hash: Option<[u8; 20]>,
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    private_tracker_scope: Option<tokio::sync::watch::Receiver<PrivateTrackerScope>>,
    verified_pieces: VerifiedPiecesSource,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_outbound_sessions: usize,
    connected: tokio::sync::mpsc::Sender<(
        std::net::SocketAddr,
        Handshake,
        PeerSession<PeerTransport>,
    )>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    retryable_endpoints: std::collections::HashSet<(String, u16)>,
    connecting: std::sync::Arc<std::sync::atomic::AtomicBool>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<Vec<OutboundPeerFailure>, String> {
    let mut attempted = std::collections::HashSet::new();
    let mut failures = Vec::new();
    let mut failure_indices = std::collections::HashMap::new();
    loop {
        let batch = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(failures);
                }
                continue;
            }
            batch = peer_batches.recv() => match batch {
                Some(batch) => batch,
                None => return Ok(failures),
            },
        };
        let peers = batch
            .into_iter()
            .filter(|peer| private_tracker_scope_allows_peer(private_tracker_scope.as_ref(), peer))
            .filter(|peer| !is_local_listener_peer(peer, local_listener))
            .filter(|peer| should_attempt_peer(peer, &retryable_endpoints, &mut attempted))
            .collect();
        let local_verified_pieces = verified_pieces.snapshot().await;
        connecting.store(true, std::sync::atomic::Ordering::Release);
        let batch_result = connect_tracker_peers(
            std::sync::Arc::clone(&file_manager),
            connector.clone(),
            peers,
            info_hash,
            upgraded_info_hash,
            local_peer_id,
            local_metadata_size,
            local_listener.port(),
            local_dht_port,
            allow_pex,
            enable_v2,
            private_tracker_scope.clone(),
            local_verified_pieces.clone(),
            max_message_length,
            connection_timeout,
            handshake_timeout,
            message_timeout,
            max_outbound_sessions,
            connected.clone(),
            std::sync::Arc::clone(&session_slots),
            shutdown.clone(),
        )
        .await;
        connecting.store(false, std::sync::atomic::Ordering::Release);
        let batch_failures = batch_result?;
        for failure in batch_failures {
            let endpoint = (failure.peer.ip.clone(), failure.peer.port);
            if let Some(index) = failure_indices.get(&endpoint).copied() {
                tracing::debug!(
                    peer_ip = %failure.peer.ip,
                    peer_port = failure.peer.port,
                    error = %failure.error,
                    "repeated outbound peer failure"
                );
                failures[index] = failure;
            } else {
                tracing::error!(
                    peer_ip = %failure.peer.ip,
                    peer_port = failure.peer.port,
                    error = %failure.error,
                    "outbound peer failed"
                );
                failure_indices.insert(endpoint, failures.len());
                failures.push(failure);
            }
        }
    }
}

fn should_attempt_peer(
    peer: &PeerInfo,
    retryable_endpoints: &std::collections::HashSet<(String, u16)>,
    attempted: &mut std::collections::HashSet<(String, u16)>,
) -> bool {
    let endpoint = (peer.ip.clone(), peer.port);
    retryable_endpoints.contains(&endpoint) || attempted.insert(endpoint)
}

async fn watch_static_peer_reconnect(
    peers: Vec<PeerInfo>,
    active_sessions: tokio::sync::watch::Receiver<usize>,
    retry_interval: Duration,
    peer_batches: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    connecting: std::sync::Arc<std::sync::atomic::AtomicBool>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    if retry_interval.is_zero() {
        return Err("static peer reconnect interval must be positive".to_string());
    }
    let mut interval = tokio::time::interval(retry_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            _ = interval.tick() => {
                let connecting = connecting.load(std::sync::atomic::Ordering::Acquire);
                if static_peer_reconnect_is_ready(*active_sessions.borrow(), connecting) {
                    peer_batches
                        .send(peers.clone())
                        .await
                        .map_err(|_| "outbound peer batch receiver is closed".to_string())?;
                }
            }
        }
    }
}

fn static_peer_reconnect_is_ready(active_sessions: usize, connecting: bool) -> bool {
    active_sessions == 0 && !connecting
}

fn is_local_listener_peer(peer: &PeerInfo, listener: std::net::SocketAddr) -> bool {
    if peer.port != listener.port() {
        return false;
    }
    let Ok(peer_ip) = peer.ip.parse::<std::net::IpAddr>() else {
        return false;
    };
    if peer_ip == listener.ip() {
        return true;
    }
    listener.ip().is_unspecified()
        && peer_ip.is_loopback()
        && matches!(
            (listener.ip(), peer_ip),
            (std::net::IpAddr::V4(_), std::net::IpAddr::V4(_))
                | (std::net::IpAddr::V6(_), std::net::IpAddr::V6(_))
        )
}

fn private_tracker_scope_allows_peer(
    scope: Option<&tokio::sync::watch::Receiver<PrivateTrackerScope>>,
    peer: &PeerInfo,
) -> bool {
    scope.is_none_or(|scope| scope.borrow().peers.contains(&(peer.ip.clone(), peer.port)))
}

#[allow(clippy::too_many_arguments)]
fn spawn_outbound_connect(
    tasks: &mut tokio::task::JoinSet<(PeerInfo, Result<Option<PeerInfo>, String>)>,
    connector: OutboundPeerConnector,
    peer: PeerInfo,
    address: std::net::SocketAddr,
    info_hash: [u8; 20],
    upgraded_info_hash: Option<[u8; 20]>,
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: u16,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    private_tracker_scope: Option<tokio::sync::watch::Receiver<PrivateTrackerScope>>,
    verified: std::sync::Arc<Vec<bool>>,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    connected: tokio::sync::mpsc::Sender<(
        std::net::SocketAddr,
        Handshake,
        PeerSession<PeerTransport>,
    )>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let tracker_generation = private_tracker_scope
        .as_ref()
        .map(|scope| scope.borrow().generation);
    tasks.spawn(async move {
        let session_permit = tokio::select! {
            biased;
            _ = shutdown.changed() => return (peer, Ok(None)),
            permit = session_slots.acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => return (peer, Ok(None)),
            },
        };
        let permit = tokio::select! {
            biased;
            _ = shutdown.changed() => return (peer, Ok(None)),
            permit = connected.reserve_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => return (peer, Ok(None)),
            },
        };
        let result = tokio::select! {
            biased;
            _ = shutdown.changed() => return (peer, Ok(None)),
            result = async {
                if peer.peer_id == Some(local_peer_id) {
                    return Err("peer id matches local peer id".to_string());
                }
                let stream = connector
                    .connect_for_torrent(address, connection_timeout, info_hash)
                    .await
                    .map_err(|error| error.to_string())?;
                crate::peer::session::establish_outbound_peer_session_with_hash_upgrade_policy(
                    stream,
                    peer.peer_id,
                    info_hash,
                    upgraded_info_hash,
                    local_peer_id,
                    local_metadata_size,
                    Some(local_listen_port),
                    local_dht_port,
                    allow_pex,
                    enable_v2,
                    &verified,
                    max_message_length,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())
            } => result,
        };
        match result {
            Ok((remote_handshake, mut session)) => {
                if !private_tracker_scope_allows_peer(private_tracker_scope.as_ref(), &peer) {
                    return (peer, Ok(None));
                }
                if let Err(error) = session
                    .configure_allowed_fast(
                        remote_handshake.info_hash,
                        address.ip(),
                        verified.len(),
                    )
                    .await
                {
                    return (peer, Err(error.to_string()));
                }
                if let Some(generation) = tracker_generation {
                    session.set_tracker_generation(generation);
                }
                let remote_peer_id = remote_handshake.peer_id;
                session.set_admission_permit(session_permit);
                permit.send((address, remote_handshake, session));
                let successful_peer = PeerInfo {
                    peer_id: Some(remote_peer_id),
                    ip: address.ip().to_string(),
                    port: address.port(),
                };
                (peer, Ok(Some(successful_peer)))
            }
            Err(error) => (peer, Err(error)),
        }
    });
}

#[allow(clippy::too_many_arguments)]
pub async fn run_bep03_lifecycle<C, S>(
    file_manager: std::sync::Arc<RuntimeDataManager>,
    outbound_connector: OutboundPeerConnector,
    tracker_manager: &TrackerManager<C>,
    sleeper: &S,
    tracker_tiers: Vec<Vec<String>>,
    started_trackers: std::collections::HashSet<String>,
    tracker_source_ips: Vec<std::net::IpAddr>,
    tracker_request: &TrackerRequestParam,
    selected_tracker: Option<String>,
    initial_tracker_response: TrackerResponse,
    listener: &TcpListener,
    routed_inbound: Option<&mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>>,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_dht_port: Option<u16>,
    dht_candidates: Option<tokio::sync::mpsc::UnboundedSender<std::net::SocketAddr>>,
    discovered_peers: Option<tokio::sync::mpsc::Receiver<PeerInfo>>,
    verified_metadata: Option<Vec<u8>>,
    file: FileItem,
    shared_state: Option<std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>>,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_inbound_sessions: usize,
    max_outbound_sessions: usize,
    connection_timeout: Duration,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<Bep03LifecycleResult, Box<dyn Error>>
where
    C: TrackerHttpClient,
    S: TrackerSleeper,
{
    let local_metadata_size = verified_metadata
        .as_ref()
        .map(|metadata| u64::try_from(metadata.len()))
        .transpose()?;
    let tracker_peers = match &initial_tracker_response {
        TrackerResponse::Success(success) => success.peers.clone(),
        TrackerResponse::Failed(_) => Vec::new(),
    };
    let (peer_batch_sender, peer_batch_receiver) = tokio::sync::mpsc::channel(1);
    let (
        private_tracker_observations,
        private_tracker_scope,
        private_tracker_generation,
        private_tracker_reducer,
    ) = if file.metainfo.private {
        let tracker = selected_tracker.ok_or("private torrent has no selected tracker")?;
        let (scope, updates) =
            tokio::sync::watch::channel(PrivateTrackerScope::new(tracker, &tracker_peers));
        let (observations, receiver) = tokio::sync::mpsc::unbounded_channel();
        let (generation, generation_updates) = tokio::sync::watch::channel(0);
        let reducer = tokio::spawn(reduce_private_tracker_observations(
            receiver,
            scope,
            generation,
            peer_batch_sender.clone(),
            shutdown.subscribe(),
        ));
        (
            Some(observations),
            Some(updates),
            Some(generation_updates),
            Some(reducer),
        )
    } else {
        (None, None, None, None)
    };
    let max_scheduled_sessions = max_inbound_sessions.saturating_add(max_outbound_sessions);
    let (accepted_sender, accepted_receiver) =
        tokio::sync::mpsc::channel(max_scheduled_sessions.max(1));
    let outbound_session_slots =
        std::sync::Arc::new(tokio::sync::Semaphore::new(max_outbound_sessions));
    let inbound_session_slots =
        std::sync::Arc::new(tokio::sync::Semaphore::new(max_inbound_sessions));
    let (transfer_stats_sender, transfer_stats_receiver) =
        tokio::sync::watch::channel(TrackerTransferStats {
            downloaded: tracker_request.downloaded,
            uploaded: tracker_request.uploaded,
            left: tracker_request.left,
        });
    let download_state_manager = std::sync::Arc::clone(&file_manager);
    let shared_state = shared_state.unwrap_or_else(|| {
        std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(
            file.clone(),
        )))
    });
    {
        let mut shared = shared_state.lock().await;
        shared.configure_service(
            verified_metadata.clone().map(std::sync::Arc::<[u8]>::from),
            Some(std::sync::Arc::clone(&download_state_manager)),
            transfer_stats_sender.clone(),
        );
        let metainfo_tiers = file.metainfo.tracker_tiers();
        let verified_trackers = metainfo_tiers
            .iter()
            .flatten()
            .map(String::as_str)
            .chain(started_trackers.iter().map(String::as_str));
        shared.configure_tex_trackers(file.metainfo.private, verified_trackers);
    }
    let (active_sessions_sender, active_sessions_receiver) = tokio::sync::watch::channel(0_usize);
    peer_batch_sender.send(tracker_peers).await?;
    let discovered_peer_forwarder = discovered_peers.map(|discovered| {
        tokio::spawn(forward_discovered_peers(
            discovered,
            peer_batch_sender.clone(),
            shutdown.subscribe(),
        ))
    });
    let allow_pex = !file.metainfo.private;
    let (enable_v2, upgraded_info_hash) = {
        let shared = shared_state.lock().await;
        (
            shared.hybrid_v2_metainfo().is_some(),
            shared.hybrid_v2_wire_info_hash(),
        )
    };
    let pex_peer_batches = allow_pex.then(|| peer_batch_sender.clone());
    let connector = tokio::spawn(connect_peer_batches(
        file_manager,
        outbound_connector,
        peer_batch_receiver,
        listener.local_addr()?,
        info_hash,
        upgraded_info_hash,
        local_peer_id,
        local_metadata_size,
        local_dht_port,
        allow_pex,
        enable_v2,
        private_tracker_scope,
        VerifiedPiecesSource::Shared(std::sync::Arc::clone(&shared_state)),
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        max_outbound_sessions,
        accepted_sender.clone(),
        outbound_session_slots,
        std::collections::HashSet::new(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        shutdown.subscribe(),
    ));
    let is_private = file.metainfo.private;
    let public_replenishment_state = tracker_replenishment_enabled(is_private).then(|| {
        (
            tracker_tiers.clone(),
            started_trackers.clone(),
            tracker_source_ips.clone(),
        )
    });
    let periodic_tracker_lifecycle = tracker_manager.run_periodic_announces(
        tracker_tiers,
        started_trackers,
        tracker_source_ips,
        tracker_request,
        initial_tracker_response,
        sleeper,
        transfer_stats_receiver,
        private_tracker_observations,
        shutdown.subscribe(),
    );
    let tex_peer_batches = peer_batch_sender.clone();
    let replenishment = async {
        if is_private {
            let mut private_shutdown = shutdown.subscribe();
            while !*private_shutdown.borrow() {
                if private_shutdown.changed().await.is_err() {
                    break;
                }
            }
            Ok(())
        } else {
            let (replenishment_tiers, replenishment_started, replenishment_source_ips) =
                public_replenishment_state
                    .expect("public torrent must retain replenishment tracker state");
            watch_tracker_peer_replenishment(
                tracker_manager,
                replenishment_tiers,
                replenishment_started,
                tracker_request.clone(),
                replenishment_source_ips,
                active_sessions_receiver,
                max_outbound_sessions,
                PEER_REPLENISHMENT_INTERVAL,
                peer_batch_sender,
                None,
                shutdown.subscribe(),
            )
            .await
            .map_err(|error| error.to_string())
        }
    };
    let periodic_tracker = async {
        periodic_tracker_lifecycle
            .await
            .map_err(|error| error.to_string())
    };
    let tex_candidates = watch_tex_tracker_candidates(
        tracker_manager,
        std::sync::Arc::clone(&shared_state),
        tracker_request.clone(),
        tex_peer_batches,
        shutdown.subscribe(),
    );
    let tracker = async {
        let (latest, (), ()) = tokio::try_join!(periodic_tracker, replenishment, tex_candidates)?;
        Ok::<TrackerResponse, String>(latest)
    };
    let peer_lifecycle = async {
        match routed_inbound {
            Some(routed_inbound) => {
                run_peer_service_with_routed_inbound(
                    routed_inbound,
                    listener.local_addr()?.port(),
                    info_hash,
                    local_peer_id,
                    local_dht_port,
                    shared_state,
                    max_message_length,
                    message_timeout,
                    max_scheduled_sessions,
                    accepted_sender,
                    accepted_receiver,
                    inbound_session_slots,
                    active_sessions_sender,
                    pex_peer_batches.clone(),
                    dht_candidates,
                    private_tracker_generation.clone(),
                    shutdown.subscribe(),
                )
                .await
            }
            None => {
                run_peer_service_with_shared_state(
                    listener,
                    info_hash,
                    local_peer_id,
                    local_dht_port,
                    shared_state,
                    max_message_length,
                    handshake_timeout,
                    message_timeout,
                    max_scheduled_sessions,
                    accepted_sender,
                    accepted_receiver,
                    inbound_session_slots,
                    active_sessions_sender,
                    pex_peer_batches,
                    dht_candidates,
                    private_tracker_generation,
                    shutdown.subscribe(),
                )
                .await
            }
        }
    };
    let peers = async { peer_lifecycle.await.map_err(|error| error.to_string()) };
    tokio::pin!(tracker);
    tokio::pin!(peers);

    let (latest_tracker_response, peer_service) = tokio::select! {
        biased;
        tracker_result = &mut tracker => {
            let _ = shutdown.send(true);
            (
                tracker_result,
                peers.await,
            )
        }
        peer_result = &mut peers => {
            let _ = shutdown.send(true);
            (tracker.await, peer_result)
        }
    };
    if let Some(forwarder) = discovered_peer_forwarder {
        forwarder.await??;
    }
    if let Some(reducer) = private_tracker_reducer {
        reducer.await?;
    }
    let outbound_failures = connector.await??;

    Ok(Bep03LifecycleResult {
        latest_tracker_response: latest_tracker_response.map_err(std::io::Error::other)?,
        peer_service: peer_service.map_err(std::io::Error::other)?,
        outbound_failures,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn run_static_peer_lifecycle(
    file_manager: std::sync::Arc<RuntimeDataManager>,
    outbound_connector: OutboundPeerConnector,
    peers: Vec<PeerInfo>,
    listener: &TcpListener,
    routed_inbound: Option<&mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>>,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_dht_port: Option<u16>,
    dht_candidates: Option<tokio::sync::mpsc::UnboundedSender<std::net::SocketAddr>>,
    discovered_peers: Option<tokio::sync::mpsc::Receiver<PeerInfo>>,
    external_peer_batches: Option<tokio::sync::mpsc::Receiver<Vec<PeerInfo>>>,
    verified_metadata: Option<Vec<u8>>,
    file: FileItem,
    shared_state: Option<std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>>,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_inbound_sessions: usize,
    max_outbound_sessions: usize,
    connection_timeout: Duration,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<StaticPeerLifecycleResult, Box<dyn Error>> {
    let local_metadata_size = verified_metadata
        .as_ref()
        .map(|metadata| u64::try_from(metadata.len()))
        .transpose()?;
    let max_scheduled_sessions = max_inbound_sessions.saturating_add(max_outbound_sessions);
    let (accepted_sender, accepted_receiver) =
        tokio::sync::mpsc::channel(max_scheduled_sessions.max(1));
    let outbound_session_slots =
        std::sync::Arc::new(tokio::sync::Semaphore::new(max_outbound_sessions));
    let inbound_session_slots =
        std::sync::Arc::new(tokio::sync::Semaphore::new(max_inbound_sessions));
    let (transfer_stats_sender, _transfer_stats_receiver) =
        tokio::sync::watch::channel(TrackerTransferStats {
            downloaded: file.downloaded,
            uploaded: file.uploaded,
            left: file.left,
        });
    let download_state_manager = std::sync::Arc::clone(&file_manager);
    let shared_state = shared_state.unwrap_or_else(|| {
        std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(
            file.clone(),
        )))
    });
    shared_state.lock().await.configure_service(
        verified_metadata.clone().map(std::sync::Arc::<[u8]>::from),
        Some(std::sync::Arc::clone(&download_state_manager)),
        transfer_stats_sender.clone(),
    );
    let static_tracker_tiers = file.metainfo.tracker_tiers();
    shared_state.lock().await.ensure_tex_trackers(
        file.metainfo.private,
        static_tracker_tiers.iter().flatten().map(String::as_str),
    );
    let (active_sessions_sender, active_sessions_receiver) = tokio::sync::watch::channel(0_usize);
    let (peer_batch_sender, peer_batch_receiver) = tokio::sync::mpsc::channel(1);
    peer_batch_sender.send(peers.clone()).await?;
    let discovered_peer_forwarder = discovered_peers.map(|discovered| {
        tokio::spawn(forward_discovered_peers(
            discovered,
            peer_batch_sender.clone(),
            shutdown.subscribe(),
        ))
    });
    let external_batch_forwarder = external_peer_batches.map(|batches| {
        tokio::spawn(forward_peer_batches(
            batches,
            peer_batch_sender.clone(),
            shutdown.subscribe(),
        ))
    });
    let retryable_endpoints: std::collections::HashSet<_> = peers
        .iter()
        .map(|peer| (peer.ip.clone(), peer.port))
        .collect();
    let connecting = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let allow_pex = !file.metainfo.private;
    let (enable_v2, upgraded_info_hash) = {
        let shared = shared_state.lock().await;
        (
            shared.hybrid_v2_metainfo().is_some(),
            shared.hybrid_v2_wire_info_hash(),
        )
    };
    let pex_peer_batches = allow_pex.then(|| peer_batch_sender.clone());
    let connector = tokio::spawn(connect_peer_batches(
        file_manager,
        outbound_connector,
        peer_batch_receiver,
        listener.local_addr()?,
        info_hash,
        upgraded_info_hash,
        local_peer_id,
        local_metadata_size,
        local_dht_port,
        allow_pex,
        enable_v2,
        None,
        VerifiedPiecesSource::Shared(std::sync::Arc::clone(&shared_state)),
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        max_outbound_sessions,
        accepted_sender.clone(),
        outbound_session_slots,
        retryable_endpoints,
        std::sync::Arc::clone(&connecting),
        shutdown.subscribe(),
    ));
    let reconnect = tokio::spawn(watch_static_peer_reconnect(
        peers,
        active_sessions_receiver,
        STATIC_PEER_RECONNECT_INTERVAL,
        peer_batch_sender,
        connecting,
        shutdown.subscribe(),
    ));
    let peer_service = match routed_inbound {
        Some(routed_inbound) => {
            run_peer_service_with_routed_inbound(
                routed_inbound,
                listener.local_addr()?.port(),
                info_hash,
                local_peer_id,
                local_dht_port,
                shared_state,
                max_message_length,
                message_timeout,
                max_scheduled_sessions,
                accepted_sender,
                accepted_receiver,
                inbound_session_slots,
                active_sessions_sender,
                pex_peer_batches.clone(),
                dht_candidates,
                None,
                shutdown.subscribe(),
            )
            .await
        }
        None => {
            run_peer_service_with_shared_state(
                listener,
                info_hash,
                local_peer_id,
                local_dht_port,
                shared_state,
                max_message_length,
                handshake_timeout,
                message_timeout,
                max_scheduled_sessions,
                accepted_sender,
                accepted_receiver,
                inbound_session_slots,
                active_sessions_sender,
                pex_peer_batches,
                dht_candidates,
                None,
                shutdown.subscribe(),
            )
            .await
        }
    };
    let peer_service = peer_service.map_err(|error| error.to_string());
    let _ = shutdown.send(true);
    reconnect.await??;
    if let Some(forwarder) = discovered_peer_forwarder {
        forwarder.await??;
    }
    if let Some(forwarder) = external_batch_forwarder {
        forwarder.await??;
    }
    let outbound_failures = connector.await??;

    Ok(StaticPeerLifecycleResult {
        peer_service: peer_service.map_err(std::io::Error::other)?,
        outbound_failures,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_manager::FileDownloadStatus;
    use crate::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
    use crate::peer::extension::ExtendedHandshake;
    use crate::peer::message::PeerMessage;
    use crate::peer::pex::{PexContact, PexMessage, UT_PEX_EXTENSION_ID};

    #[test]
    fn private_tracker_scope_accumulates_same_tracker_and_replaces_on_switch() {
        let first = PeerInfo {
            peer_id: None,
            ip: "192.0.2.1".to_string(),
            port: 6881,
        };
        let second = PeerInfo {
            peer_id: None,
            ip: "192.0.2.2".to_string(),
            port: 6882,
        };
        let replacement = PeerInfo {
            peer_id: None,
            ip: "198.51.100.1".to_string(),
            port: 7000,
        };
        let mut scope =
            PrivateTrackerScope::new("tracker-a".to_string(), std::slice::from_ref(&first));

        assert!(!scope.observe("tracker-a".to_string(), std::slice::from_ref(&second)));
        assert_eq!(scope.generation, 0);
        assert_eq!(
            scope.peers,
            std::collections::HashSet::from([(first.ip, first.port), (second.ip, second.port),])
        );

        assert!(scope.observe("tracker-b".to_string(), std::slice::from_ref(&replacement)));
        assert_eq!(scope.tracker, "tracker-b");
        assert_eq!(scope.generation, 1);
        assert_eq!(
            scope.peers,
            std::collections::HashSet::from([(replacement.ip, replacement.port)])
        );
    }

    #[test]
    fn private_tracker_scope_rejects_queued_peer_after_switch() {
        let old_peer = PeerInfo {
            peer_id: None,
            ip: "192.0.2.1".to_string(),
            port: 6881,
        };
        let new_peer = PeerInfo {
            peer_id: None,
            ip: "198.51.100.1".to_string(),
            port: 7000,
        };
        let (scope, updates) = tokio::sync::watch::channel(PrivateTrackerScope::new(
            "tracker-a".to_string(),
            std::slice::from_ref(&old_peer),
        ));
        let mut switched = scope.borrow().clone();
        switched.observe("tracker-b".to_string(), std::slice::from_ref(&new_peer));
        scope.send_replace(switched);

        assert!(!private_tracker_scope_allows_peer(
            Some(&updates),
            &old_peer
        ));
        assert!(private_tracker_scope_allows_peer(Some(&updates), &new_peer));
        assert!(private_tracker_scope_allows_peer(None, &old_peer));
    }

    #[test]
    fn only_public_torrents_run_independent_peer_replenishment() {
        assert!(tracker_replenishment_enabled(false));
        assert!(!tracker_replenishment_enabled(true));
    }
    use crate::tracker::response::TrackerResponseSuccessInfo;
    use once_cell::sync::OnceCell;
    use sha1::{Digest, Sha1};
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn discovered_peer_forwarder_emits_batches_and_stops_on_shutdown() {
        let (discovered_sender, discovered_receiver) = tokio::sync::mpsc::channel(1);
        let (batch_sender, mut batch_receiver) = tokio::sync::mpsc::channel(1);
        let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
        let peer = PeerInfo {
            peer_id: None,
            ip: "192.0.2.1".to_string(),
            port: 6881,
        };
        let forwarder = tokio::spawn(forward_discovered_peers(
            discovered_receiver,
            batch_sender,
            shutdown_receiver,
        ));

        discovered_sender.send(peer.clone()).await.unwrap();
        assert_eq!(batch_receiver.recv().await, Some(vec![peer]));
        shutdown.send(true).unwrap();
        forwarder.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn discovered_peer_forwarder_stops_while_batch_channel_is_full() {
        let (discovered_sender, discovered_receiver) = tokio::sync::mpsc::channel(1);
        let (batch_sender, _batch_receiver) = tokio::sync::mpsc::channel(1);
        batch_sender.send(Vec::new()).await.unwrap();
        let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
        let forwarder = tokio::spawn(forward_discovered_peers(
            discovered_receiver,
            batch_sender,
            shutdown_receiver,
        ));
        discovered_sender
            .send(PeerInfo {
                peer_id: None,
                ip: "192.0.2.1".to_string(),
                port: 6881,
            })
            .await
            .unwrap();
        tokio::task::yield_now().await;

        shutdown.send(true).unwrap();

        tokio::time::timeout(Duration::from_secs(1), forwarder)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    use std::net::{Ipv4Addr, SocketAddrV4};
    use std::sync::{Arc, Mutex};
    use url::Url;

    struct RecordingStoppedClient {
        urls: Arc<Mutex<Vec<Url>>>,
    }

    impl TrackerHttpClient for RecordingStoppedClient {
        fn get(
            &self,
            url: Url,
        ) -> impl std::future::Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            self.urls.lock().unwrap().push(url);
            async { Ok(b"d8:intervali30e5:peerslee".to_vec()) }
        }
    }

    struct PendingSleeper;

    impl TrackerSleeper for PendingSleeper {
        fn sleep(&self, _duration: Duration) -> impl std::future::Future<Output = ()> + Send {
            std::future::pending()
        }
    }

    struct SwitchAfterOldPeerSleeper {
        calls: std::sync::atomic::AtomicUsize,
        old_peer_connected: Arc<tokio::sync::Notify>,
    }

    impl TrackerSleeper for SwitchAfterOldPeerSleeper {
        fn sleep(&self, _duration: Duration) -> impl std::future::Future<Output = ()> + Send {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let old_peer_connected = Arc::clone(&self.old_peer_connected);
            async move {
                if call == 0 {
                    old_peer_connected.notified().await;
                } else {
                    std::future::pending().await
                }
            }
        }
    }

    struct SwitchingTrackerClient {
        new_peer_port: u16,
        urls: Arc<Mutex<Vec<Url>>>,
    }

    impl TrackerHttpClient for SwitchingTrackerClient {
        fn get(
            &self,
            url: Url,
        ) -> impl std::future::Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            self.urls.lock().unwrap().push(url.clone());
            let new_peer_port = self.new_peer_port;
            async move {
                if url.host_str() == Some("old") {
                    return Err(std::io::Error::other("old tracker offline").into());
                }
                let mut response = b"d8:intervali30e5:peers6:".to_vec();
                response.extend_from_slice(&[127, 0, 0, 1]);
                response.extend_from_slice(&new_peer_port.to_be_bytes());
                response.push(b'e');
                Ok(response)
            }
        }
    }

    #[test]
    fn wildcard_listener_excludes_only_same_port_loopback_candidate() {
        let listener = "0.0.0.0:6881".parse().unwrap();

        assert!(is_local_listener_peer(
            &PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".to_string(),
                port: 6881,
            },
            listener,
        ));
        assert!(!is_local_listener_peer(
            &PeerInfo {
                peer_id: None,
                ip: "192.0.2.1".to_string(),
                port: 6881,
            },
            listener,
        ));
        assert!(!is_local_listener_peer(
            &PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".to_string(),
                port: 6882,
            },
            listener,
        ));
    }

    #[test]
    fn connector_retries_only_configured_static_peer_endpoints() {
        let static_peer = PeerInfo {
            peer_id: None,
            ip: "192.0.2.10".to_string(),
            port: 6881,
        };
        let pex_peer = PeerInfo {
            peer_id: None,
            ip: "192.0.2.20".to_string(),
            port: 6882,
        };
        let retryable =
            std::collections::HashSet::from([(static_peer.ip.clone(), static_peer.port)]);
        let mut attempted = std::collections::HashSet::new();

        assert!(should_attempt_peer(
            &static_peer,
            &retryable,
            &mut attempted
        ));
        assert!(should_attempt_peer(
            &static_peer,
            &retryable,
            &mut attempted
        ));
        assert!(should_attempt_peer(&pex_peer, &retryable, &mut attempted));
        assert!(!should_attempt_peer(&pex_peer, &retryable, &mut attempted));
    }

    #[test]
    fn static_reconnect_requires_no_active_or_connecting_session() {
        assert!(static_peer_reconnect_is_ready(0, false));
        assert!(!static_peer_reconnect_is_ready(1, false));
        assert!(!static_peer_reconnect_is_ready(0, true));
        assert!(!static_peer_reconnect_is_ready(1, true));
    }

    #[tokio::test]
    async fn static_reconnect_watcher_waits_for_in_flight_connection() {
        let peer = PeerInfo {
            peer_id: None,
            ip: "192.0.2.10".to_string(),
            port: 6881,
        };
        let (_active_sender, active_sessions) = tokio::sync::watch::channel(0_usize);
        let (batch_sender, mut batch_receiver) = tokio::sync::mpsc::channel(1);
        let connecting = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let watcher = tokio::spawn(watch_static_peer_reconnect(
            vec![peer.clone()],
            active_sessions,
            Duration::from_millis(10),
            batch_sender,
            Arc::clone(&connecting),
            shutdown.subscribe(),
        ));

        assert!(
            tokio::time::timeout(Duration::from_millis(35), batch_receiver.recv())
                .await
                .is_err()
        );
        connecting.store(false, std::sync::atomic::Ordering::Release);
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(35), batch_receiver.recv())
                .await
                .unwrap(),
            Some(vec![peer])
        );

        shutdown.send(true).unwrap();
        watcher.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn verified_piece_source_reads_latest_shared_bitmap() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = FileItem {
            id: "bitmap".to_string(),
            metainfo: Metainfo {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "file.bin".to_string(),
                    piece_length: 1,
                    pieces: vec![Sha1::digest(b"x").into()],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Downloading,
            total_size: 1,
            downloaded: 0,
            uploaded: 0,
            left: 1,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let shared = Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file)));
        let source = VerifiedPiecesSource::Shared(Arc::clone(&shared));

        assert_eq!(source.snapshot().await, vec![false]);
        shared.lock().await.file_manager.verified_pieces[0] = true;
        assert_eq!(source.snapshot().await, vec![true]);
    }

    #[tokio::test]
    async fn stopped_lifecycle_returns_both_tracker_and_peer_results() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = FileItem {
            id: "lifecycle".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "file.bin".to_string(),
                    piece_length: 1,
                    pieces: vec![Sha1::digest(b"x").into()],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 1,
            downloaded: 0,
            uploaded: 0,
            left: 1,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: listener.local_addr().unwrap().port(),
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let initial = TrackerResponse::Success(TrackerResponseSuccessInfo {
            interval: 30,
            external_ip: None,
            peers: vec![PeerInfo {
                peer_id: Some([3; 20]),
                ip: "not-an-ip".to_string(),
                port: 6881,
            }],
        });
        let tracker_urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingStoppedClient {
            urls: Arc::clone(&tracker_urls),
        });
        let (shutdown, _) = tokio::sync::watch::channel(true);
        let file_manager = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));

        let result = run_bep03_lifecycle(
            file_manager,
            OutboundPeerConnector::tcp_only(),
            &manager,
            &PendingSleeper,
            vec![vec!["http://tracker.example/announce".to_string()]],
            std::collections::HashSet::from(["http://tracker.example/announce".to_string()]),
            Vec::new(),
            &request,
            Some("http://tracker.example/announce".to_string()),
            initial,
            &listener,
            None,
            [1; 20],
            [2; 20],
            None,
            None,
            None,
            None,
            file,
            None,
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            2,
            2,
            Duration::from_secs(1),
            shutdown,
        )
        .await
        .unwrap();

        assert!(matches!(
            result.latest_tracker_response,
            TrackerResponse::Success(_)
        ));
        assert_eq!(result.peer_service.accepted_count, 0);
        assert!(result.peer_service.sessions.is_empty());
        let tracker_urls = tracker_urls.lock().unwrap();
        assert_eq!(tracker_urls.len(), 1);
        assert!(
            tracker_urls[0]
                .query_pairs()
                .any(|(key, value)| key == "event" && value == "stopped")
        );
        assert_eq!(result.outbound_failures.len(), 1);
        assert!(
            result.outbound_failures[0]
                .error
                .starts_with("invalid peer IP address:")
        );
    }

    #[tokio::test]
    async fn private_lifecycle_switch_disconnects_old_peer_before_connecting_new_peer() {
        let info_hash = [1; 20];
        let local_peer_id = [2; 20];
        let old_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let new_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let old_address = old_listener.local_addr().unwrap();
        let new_address = new_listener.local_addr().unwrap();
        let old_peer_connected = Arc::new(tokio::sync::Notify::new());
        let old_peer_closed = Arc::new(tokio::sync::Notify::new());
        let new_peer_connected = Arc::new(tokio::sync::Notify::new());

        let old_peer = {
            let connected = Arc::clone(&old_peer_connected);
            let closed = Arc::clone(&old_peer_closed);
            tokio::spawn(async move {
                let (mut stream, _) = old_listener.accept().await.unwrap();
                let handshake = crate::peer::handshake::Handshake::read_from(&mut stream)
                    .await
                    .unwrap();
                assert_eq!(handshake.info_hash, info_hash);
                assert!(!handshake.supports_dht());
                crate::peer::handshake::Handshake {
                    reserved: [0; 8],
                    info_hash,
                    peer_id: [3; 20],
                }
                .write_to(&mut stream)
                .await
                .unwrap();
                PeerMessage::Bitfield { bytes: vec![0x80] }
                    .write_to(&mut stream)
                    .await
                    .unwrap();
                connected.notify_one();
                let mut byte = [0; 1];
                while tokio::io::AsyncReadExt::read(&mut stream, &mut byte)
                    .await
                    .unwrap_or(0)
                    != 0
                {}
                closed.notify_one();
            })
        };
        let new_peer = {
            let connected = Arc::clone(&new_peer_connected);
            tokio::spawn(async move {
                let (mut stream, _) = new_listener.accept().await.unwrap();
                let handshake = crate::peer::handshake::Handshake::read_from(&mut stream)
                    .await
                    .unwrap();
                assert_eq!(handshake.info_hash, info_hash);
                assert!(!handshake.supports_dht());
                crate::peer::handshake::Handshake {
                    reserved: [0; 8],
                    info_hash,
                    peer_id: [4; 20],
                }
                .write_to(&mut stream)
                .await
                .unwrap();
                connected.notify_one();
            })
        };

        let temp_dir = tempfile::tempdir().unwrap();
        let file = FileItem {
            id: "private-switch".to_string(),
            metainfo: Metainfo {
                announce: "http://old/announce".to_string(),
                announce_list: Some(vec![vec![
                    "http://old/announce".to_string(),
                    "http://new/announce".to_string(),
                ]]),
                nodes: None,
                private: true,
                info: MetainfoContent {
                    name: "private.bin".to_string(),
                    piece_length: 1,
                    pieces: vec![Sha1::digest(b"x").into()],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 1,
            downloaded: 0,
            uploaded: 0,
            left: 1,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let inbound_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let request = TrackerRequestParam {
            info_hash,
            peer_id: local_peer_id,
            ip: None,
            port: inbound_listener.local_addr().unwrap().port(),
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(crate::tracker::request_param::TrackerAnnouncementEvent::Started),
        };
        let initial = TrackerResponse::Success(TrackerResponseSuccessInfo {
            interval: 30,
            external_ip: None,
            peers: vec![PeerInfo {
                peer_id: None,
                ip: old_address.ip().to_string(),
                port: old_address.port(),
            }],
        });
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(SwitchingTrackerClient {
            new_peer_port: new_address.port(),
            urls: Arc::clone(&urls),
        });
        let sleeper = SwitchAfterOldPeerSleeper {
            calls: std::sync::atomic::AtomicUsize::new(0),
            old_peer_connected: Arc::clone(&old_peer_connected),
        };
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let driver = async {
            new_peer_connected.notified().await;
            old_peer_closed.notified().await;
            shutdown.send(true).unwrap();
        };
        let lifecycle = run_bep03_lifecycle(
            Arc::new(RuntimeDataManager::new(
                temp_dir
                    .path()
                    .join(".rbittorrent/files.json")
                    .to_string_lossy()
                    .into_owned(),
            )),
            OutboundPeerConnector::tcp_only(),
            &manager,
            &sleeper,
            vec![vec![
                "http://old/announce".to_string(),
                "http://new/announce".to_string(),
            ]],
            std::collections::HashSet::from(["http://old/announce".to_string()]),
            Vec::new(),
            &request,
            Some("http://old/announce".to_string()),
            initial,
            &inbound_listener,
            None,
            info_hash,
            local_peer_id,
            None,
            None,
            None,
            None,
            file,
            None,
            1024,
            Duration::from_secs(1),
            Duration::from_secs(10),
            1,
            1,
            Duration::from_secs(1),
            shutdown.clone(),
        );

        let (result, ()) = tokio::join!(lifecycle, driver);
        let result = result.unwrap();
        old_peer.await.unwrap();
        new_peer.await.unwrap();

        if let Some(old_session) = result
            .peer_service
            .sessions
            .iter()
            .find(|session| session.remote_address == old_address)
        {
            assert_eq!(
                old_session.result.as_ref().err().map(String::as_str),
                Some("private tracker switched; closing peer session")
            );
        }
        assert!(
            urls.lock()
                .unwrap()
                .iter()
                .any(|url| url.host_str() == Some("new"))
        );
    }

    #[tokio::test]
    async fn outbound_connector_rejects_zero_concurrency_limit() {
        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let (connected, _receiver) = tokio::sync::mpsc::channel(1);
        let session_slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let temp_dir = tempfile::tempdir().unwrap();
        let file_manager = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));
        let result = connect_tracker_peers(
            file_manager,
            OutboundPeerConnector::tcp_only(),
            Vec::new(),
            [1; 20],
            None,
            [2; 20],
            None,
            6881,
            None,
            true,
            false,
            None,
            Vec::new(),
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            0,
            connected,
            session_slots,
            shutdown,
        )
        .await;
        let error = match result {
            Ok(_) => panic!("zero concurrency limit must fail"),
            Err(error) => error,
        };

        assert_eq!(
            error.to_string(),
            "outbound connection concurrency limit must be positive"
        );
    }

    #[tokio::test]
    async fn outbound_connector_forwards_dht_port_and_hybrid_v2_capability() {
        let info_hash = [1; 20];
        let upgraded_info_hash = [4; 20];
        let local_peer_id = [2; 20];
        let remote_peer_id = [3; 20];
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let peer_address = listener.local_addr().unwrap();
        let mock_peer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let local_handshake = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(local_handshake.info_hash, info_hash);
            assert!(local_handshake.supports_dht());
            assert!(local_handshake.supports_v2());

            let mut remote_handshake = Handshake {
                reserved: [0; 8],
                info_hash: upgraded_info_hash,
                peer_id: remote_peer_id,
            };
            remote_handshake.enable_dht();
            remote_handshake.write_to(&mut stream).await.unwrap();

            let message = PeerMessage::read_from(&mut stream, 64).await.unwrap();
            assert_eq!(message, PeerMessage::Port { port: 49_001 });
        });
        let temp_dir = tempfile::tempdir().unwrap();
        let file_manager = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));
        let (connected, mut receiver) = tokio::sync::mpsc::channel(1);
        let session_slots = Arc::new(tokio::sync::Semaphore::new(1));
        let (_stop, shutdown) = tokio::sync::watch::channel(false);

        let failures = connect_tracker_peers(
            file_manager,
            OutboundPeerConnector::tcp_only(),
            vec![PeerInfo {
                peer_id: Some(remote_peer_id),
                ip: peer_address.ip().to_string(),
                port: peer_address.port(),
            }],
            info_hash,
            Some(upgraded_info_hash),
            local_peer_id,
            None,
            6881,
            Some(49_001),
            true,
            true,
            None,
            Vec::new(),
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            1,
            connected,
            session_slots,
            shutdown,
        )
        .await
        .unwrap();

        assert!(failures.is_empty());
        let (_, remote_handshake, session) = receiver.recv().await.unwrap();
        assert_eq!(remote_handshake.info_hash, upgraded_info_hash);
        assert!(remote_handshake.supports_dht());
        assert!(matches!(session.into_inner(), PeerTransport::Tcp(_)));
        mock_peer.await.unwrap();
    }

    #[tokio::test]
    async fn outbound_batch_connector_does_not_retry_address_from_later_batch() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_manager = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));
        let peer = PeerInfo {
            peer_id: None,
            ip: "not-an-ip".to_string(),
            port: 6881,
        };
        let (batch_sender, batch_receiver) = tokio::sync::mpsc::channel(2);
        batch_sender.send(vec![peer.clone()]).await.unwrap();
        batch_sender.send(vec![peer]).await.unwrap();
        drop(batch_sender);
        let (connected, _receiver) = tokio::sync::mpsc::channel(1);
        let session_slots = Arc::new(tokio::sync::Semaphore::new(1));
        let (_stop, shutdown) = tokio::sync::watch::channel(false);

        let failures = connect_peer_batches(
            file_manager,
            OutboundPeerConnector::tcp_only(),
            batch_receiver,
            "0.0.0.0:0".parse().unwrap(),
            [1; 20],
            None,
            [2; 20],
            None,
            None,
            true,
            false,
            None,
            VerifiedPiecesSource::Snapshot(Vec::new()),
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            1,
            connected,
            session_slots,
            std::collections::HashSet::new(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown,
        )
        .await
        .unwrap();

        assert_eq!(failures.len(), 1);
        assert!(failures[0].error.starts_with("invalid peer IP address:"));
    }

    #[tokio::test]
    async fn outbound_batch_connector_bounds_repeated_static_peer_failures() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_manager = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));
        let static_peer = PeerInfo {
            peer_id: None,
            ip: "static-invalid".to_string(),
            port: 6881,
        };
        let pex_peer = PeerInfo {
            peer_id: None,
            ip: "pex-invalid".to_string(),
            port: 6882,
        };
        let (batch_sender, batch_receiver) = tokio::sync::mpsc::channel(4);
        batch_sender.send(vec![static_peer.clone()]).await.unwrap();
        batch_sender.send(vec![pex_peer.clone()]).await.unwrap();
        batch_sender.send(vec![static_peer.clone()]).await.unwrap();
        batch_sender.send(vec![pex_peer]).await.unwrap();
        drop(batch_sender);
        let (connected, _receiver) = tokio::sync::mpsc::channel(1);
        let session_slots = Arc::new(tokio::sync::Semaphore::new(1));
        let (_stop, shutdown) = tokio::sync::watch::channel(false);

        let failures = connect_peer_batches(
            file_manager,
            OutboundPeerConnector::tcp_only(),
            batch_receiver,
            "0.0.0.0:0".parse().unwrap(),
            [1; 20],
            None,
            [2; 20],
            None,
            None,
            true,
            false,
            None,
            VerifiedPiecesSource::Snapshot(Vec::new()),
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            1,
            connected,
            session_slots,
            std::collections::HashSet::from([(static_peer.ip.clone(), static_peer.port)]),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown,
        )
        .await
        .unwrap();

        assert_eq!(failures.len(), 2);
        assert_eq!(
            failures
                .iter()
                .filter(|failure| failure.peer.ip == static_peer.ip)
                .count(),
            1
        );
        assert_eq!(
            failures
                .iter()
                .filter(|failure| failure.peer.ip == "pex-invalid")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn tracker_replenishment_only_requests_below_active_session_target() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingStoppedClient {
            urls: Arc::clone(&urls),
        });
        let tracker_url = "http://tracker.example/announce".to_string();
        let mut tiers = vec![vec![tracker_url.clone()]];
        let mut started = std::collections::HashSet::from([tracker_url]);
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(crate::tracker::request_param::TrackerAnnouncementEvent::Started),
        };

        assert_eq!(
            request_tracker_peers_if_below_target(
                &manager,
                &mut tiers,
                &mut started,
                &request,
                &[],
                2,
                2,
            )
            .await
            .unwrap(),
            None
        );
        assert!(urls.lock().unwrap().is_empty());

        assert_eq!(
            request_tracker_peers_if_below_target(
                &manager,
                &mut tiers,
                &mut started,
                &request,
                &[],
                1,
                2,
            )
            .await
            .unwrap(),
            Some(("http://tracker.example/announce".to_string(), Vec::new()))
        );
        let urls = urls.lock().unwrap();
        assert_eq!(urls.len(), 1);
        assert!(
            !urls[0]
                .query_pairs()
                .any(|(key, value)| key == "event" && value == "started")
        );
    }

    #[tokio::test]
    async fn tracker_replenishment_uses_source_aware_tiers_when_sources_are_configured() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingStoppedClient {
            urls: Arc::clone(&urls),
        });
        let tracker_url = "http://tracker.example/announce".to_string();
        let mut tiers = vec![vec![tracker_url.clone()]];
        let mut started = std::collections::HashSet::from([tracker_url]);
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };

        assert!(
            request_tracker_peers_if_below_target(
                &manager,
                &mut tiers,
                &mut started,
                &request,
                &[std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)],
                0,
                1,
            )
            .await
            .is_err()
        );
        assert!(urls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn tracker_replenishment_watch_emits_batch_after_active_count_drops() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingStoppedClient {
            urls: Arc::clone(&urls),
        });
        let tracker_url = "http://tracker.example/announce".to_string();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let (active_sender, active_receiver) = tokio::sync::watch::channel(2_usize);
        let (batch_sender, _batch_receiver) = tokio::sync::mpsc::channel(1);
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let (private_scope, mut private_updates) = tokio::sync::watch::channel(
            PrivateTrackerScope::new("http://old.example/announce".to_string(), &[]),
        );
        let (observations, observation_receiver) = tokio::sync::mpsc::unbounded_channel();
        let (generation, _generation_updates) = tokio::sync::watch::channel(0);
        let (reduced_batches, mut reduced_batch_receiver) = tokio::sync::mpsc::channel(1);
        let reducer = reduce_private_tracker_observations(
            observation_receiver,
            private_scope.clone(),
            generation,
            reduced_batches,
            shutdown_sender.subscribe(),
        );

        let watcher = watch_tracker_peer_replenishment(
            &manager,
            vec![vec![tracker_url.clone()]],
            std::collections::HashSet::from([tracker_url]),
            request,
            Vec::new(),
            active_receiver,
            2,
            Duration::from_secs(60),
            batch_sender,
            Some(observations),
            shutdown_receiver,
        );
        let driver = async {
            tokio::task::yield_now().await;
            active_sender.send(1).unwrap();
            assert_eq!(reduced_batch_receiver.recv().await, Some(Vec::new()));
            private_updates.changed().await.unwrap();
            shutdown_sender.send(true).unwrap();
        };

        let (result, (), ()) = tokio::join!(watcher, reducer, driver);

        result.unwrap();
        assert_eq!(urls.lock().unwrap().len(), 1);
        assert_eq!(private_scope.borrow().generation, 1);
        assert_eq!(
            private_scope.borrow().tracker,
            "http://tracker.example/announce"
        );
    }

    #[tokio::test]
    async fn tracker_replenishment_watch_queries_when_initial_active_count_stays_zero() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingStoppedClient {
            urls: Arc::clone(&urls),
        });
        let tracker_url = "http://tracker.example/announce".to_string();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let (_active_sender, active_receiver) = tokio::sync::watch::channel(0_usize);
        let (batch_sender, mut batch_receiver) = tokio::sync::mpsc::channel(1);
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);

        let watcher = watch_tracker_peer_replenishment(
            &manager,
            vec![vec![tracker_url.clone()]],
            std::collections::HashSet::from([tracker_url]),
            request,
            Vec::new(),
            active_receiver,
            2,
            Duration::from_millis(10),
            batch_sender,
            None,
            shutdown_receiver,
        );
        let driver = async {
            assert_eq!(
                tokio::time::timeout(Duration::from_millis(100), batch_receiver.recv())
                    .await
                    .unwrap(),
                Some(Vec::new())
            );
            shutdown_sender.send(true).unwrap();
        };

        let (result, ()) = tokio::join!(watcher, driver);

        result.unwrap();
        assert_eq!(urls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn static_peer_lifecycle_runs_without_tracker() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = FileItem {
            id: "static".to_string(),
            metainfo: Metainfo {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "file.bin".to_string(),
                    piece_length: 1,
                    pieces: vec![Sha1::digest(b"x").into()],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 1,
            downloaded: 0,
            uploaded: 0,
            left: 1,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let stop = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let _ = stop.send(true);
        });
        let file_manager = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));

        let result = run_static_peer_lifecycle(
            file_manager,
            OutboundPeerConnector::tcp_only(),
            vec![PeerInfo {
                peer_id: None,
                ip: "not-an-ip".to_string(),
                port: 6881,
            }],
            &listener,
            None,
            [1; 20],
            [2; 20],
            None,
            None,
            None,
            None,
            None,
            file,
            None,
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            2,
            2,
            Duration::from_secs(1),
            shutdown,
        )
        .await
        .unwrap();

        assert_eq!(result.peer_service.accepted_count, 0);
        assert_eq!(result.outbound_failures.len(), 1);
        assert!(
            result.outbound_failures[0]
                .error
                .starts_with("invalid peer IP address:")
        );
    }

    #[tokio::test]
    async fn static_peer_lifecycle_connects_peer_introduced_by_pex() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = FileItem {
            id: "static-pex".to_string(),
            metainfo: Metainfo {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "file.bin".to_string(),
                    piece_length: 1,
                    pieces: vec![Sha1::digest(b"x").into()],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 1,
            downloaded: 0,
            uploaded: 0,
            left: 1,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let initial_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let initial_address = initial_listener.local_addr().unwrap();
        let introduced_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let introduced_address = introduced_listener.local_addr().unwrap();
        let service_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let info_hash = [1; 20];
        let local_peer_id = [2; 20];
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let stop = shutdown.clone();
        let introduced_connected = Arc::new(tokio::sync::Notify::new());
        let keep_initial_peer_open = Arc::clone(&introduced_connected);

        let initial_peer = tokio::spawn(async move {
            let (mut stream, _) = initial_listener.accept().await.unwrap();
            Handshake::read_from(&mut stream).await.unwrap();
            let mut handshake = Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: [3; 20],
            };
            handshake.enable_extension_protocol();
            handshake.write_to(&mut stream).await.unwrap();
            PeerMessage::read_from(&mut stream, 1024).await.unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_pex".to_vec(), 9)]),
                metadata_size: None,
            }
            .encode_message()
            .unwrap()
            .write_to(&mut stream)
            .await
            .unwrap();
            PexMessage {
                added: vec![PexContact {
                    address: SocketAddrV4::new(Ipv4Addr::LOCALHOST, introduced_address.port()),
                    flags: 0x10,
                }],
                dropped: Vec::new(),
                added6: Vec::new(),
                dropped6: Vec::new(),
            }
            .encode(UT_PEX_EXTENSION_ID, true)
            .unwrap()
            .write_to(&mut stream)
            .await
            .unwrap();
            keep_initial_peer_open.notified().await;
        });
        let introduced_peer = tokio::spawn(async move {
            let (mut stream, _) = introduced_listener.accept().await.unwrap();
            Handshake::read_from(&mut stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: [4; 20],
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            introduced_connected.notify_one();
            tokio::time::sleep(Duration::from_millis(50)).await;
            stop.send(true).unwrap();
        });
        let file_manager = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));

        let result = tokio::time::timeout(
            Duration::from_secs(2),
            run_static_peer_lifecycle(
                file_manager,
                OutboundPeerConnector::tcp_only(),
                vec![PeerInfo {
                    peer_id: None,
                    ip: initial_address.ip().to_string(),
                    port: initial_address.port(),
                }],
                &service_listener,
                None,
                info_hash,
                local_peer_id,
                None,
                None,
                None,
                None,
                None,
                file,
                None,
                1024,
                Duration::from_secs(1),
                Duration::from_secs(1),
                1,
                2,
                Duration::from_secs(1),
                shutdown,
            ),
        )
        .await
        .expect("static lifecycle did not connect the PEX peer")
        .unwrap();

        initial_peer.await.unwrap();
        introduced_peer.await.unwrap();
        assert_eq!(result.outbound_failures.len(), 0);
        assert_eq!(result.peer_service.sessions.len(), 2);
    }

    #[tokio::test]
    async fn static_peer_lifecycle_reconnects_after_session_ends() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = FileItem {
            id: "static-reconnect".to_string(),
            metainfo: Metainfo {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "file.bin".to_string(),
                    piece_length: 1,
                    pieces: vec![Sha1::digest(b"x").into()],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 1,
            downloaded: 0,
            uploaded: 0,
            left: 1,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let peer_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let peer_address = peer_listener.local_addr().unwrap();
        let service_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let info_hash = [1; 20];
        let local_peer_id = [2; 20];
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let stop = shutdown.clone();

        let peer = tokio::spawn(async move {
            for connection in 0..2 {
                let (mut stream, _) = peer_listener.accept().await.unwrap();
                Handshake::read_from(&mut stream).await.unwrap();
                Handshake {
                    reserved: [0; 8],
                    info_hash,
                    peer_id: [3 + connection; 20],
                }
                .write_to(&mut stream)
                .await
                .unwrap();
                if connection == 0 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                } else {
                    stop.send(true).unwrap();
                }
            }
        });
        let file_manager = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));

        let result = tokio::time::timeout(
            Duration::from_secs(3),
            run_static_peer_lifecycle(
                file_manager,
                OutboundPeerConnector::tcp_only(),
                vec![PeerInfo {
                    peer_id: None,
                    ip: peer_address.ip().to_string(),
                    port: peer_address.port(),
                }],
                &service_listener,
                None,
                info_hash,
                local_peer_id,
                None,
                None,
                None,
                None,
                None,
                file,
                None,
                1024,
                Duration::from_secs(1),
                Duration::from_millis(50),
                1,
                1,
                Duration::from_secs(1),
                shutdown,
            ),
        )
        .await
        .expect("static lifecycle did not reconnect the peer")
        .unwrap();

        peer.await.unwrap();
        assert_eq!(result.outbound_failures.len(), 0);
        assert_eq!(result.peer_service.sessions.len(), 1);
    }
}
