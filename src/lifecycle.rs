use std::error::Error;
use std::time::Duration;

use tokio::net::TcpListener;
use tracing::Instrument;

use crate::file_manager::{FileItem, RuntimeDataManager};
use crate::peer::handshake::Handshake;
use crate::peer::inbound::RoutedInboundPeer;
use crate::peer::session::{
    PeerServiceResult, PeerSession, SharedDownloadState, run_peer_service_with_routed_inbound,
    run_peer_service_with_shared_state,
};
use crate::peer::transport::{OutboundPeerConnector, PeerTransport};
use crate::tracker::request_param::TrackerRequestParam;
use crate::tracker::request_param::TrackerTransferStats;
use crate::tracker::response::{PeerInfo, TrackerResponse};
use crate::tracker::tracker_manager::{
    PublicTrackerPeerDelivery, TrackerHttpClient, TrackerManager, TrackerSleeper,
    redact_tracker_error_text, redact_tracker_url,
};

const PEER_REPLENISHMENT_INTERVAL: Duration = Duration::from_secs(30);
const STATIC_PEER_RECONNECT_INTERVAL: Duration = Duration::from_secs(1);
const TEX_CANDIDATE_POLL_INTERVAL: Duration = Duration::from_secs(1);
const TRACKER_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const MAX_PENDING_OUTBOUND_PEERS: usize = 4096;

// Retain the periodic owner until its bounded Stopped cleanup has finished,
// even when either candidate producer fails first.
async fn supervise_tracker_workers<P, R, T>(
    periodic: P,
    replenishment: R,
    tex: T,
    shutdown: &tokio::sync::watch::Sender<bool>,
) -> Result<TrackerResponse, String>
where
    P: std::future::Future<Output = Result<TrackerResponse, String>>,
    R: std::future::Future<Output = Result<(), String>>,
    T: std::future::Future<Output = Result<(), String>>,
{
    let periodic = async {
        let result = periodic.await;
        if result.is_err() {
            shutdown.send_replace(true);
        }
        result
    };
    let replenishment = async {
        let result = replenishment.await;
        if result.is_err() {
            shutdown.send_replace(true);
        }
        result
    };
    let tex = async {
        let result = tex.await;
        if result.is_err() {
            shutdown.send_replace(true);
        }
        result
    };
    let (periodic, replenishment, tex) = tokio::join!(periodic, replenishment, tex);
    replenishment?;
    tex?;
    periodic
}

#[derive(Debug, Eq, PartialEq)]
enum PeerBatchSendStatus {
    Sent,
    Shutdown,
}

async fn send_peer_batch_until_shutdown(
    peer_batches: &tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    batch: Vec<PeerInfo>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
    receiver_closed_error: &'static str,
) -> Result<PeerBatchSendStatus, String> {
    loop {
        if *shutdown.borrow() {
            return Ok(PeerBatchSendStatus::Shutdown);
        }
        let permit = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(PeerBatchSendStatus::Shutdown);
                }
                continue;
            }
            permit = peer_batches.reserve() => permit,
        };
        match permit {
            Ok(permit) => {
                if *shutdown.borrow() {
                    return Ok(PeerBatchSendStatus::Shutdown);
                }
                permit.send(batch);
                return Ok(PeerBatchSendStatus::Sent);
            }
            Err(_) if *shutdown.borrow() => return Ok(PeerBatchSendStatus::Shutdown),
            Err(_) => return Err(receiver_closed_error.to_owned()),
        }
    }
}

fn tracker_replenishment_enabled(private: bool) -> bool {
    !private
}

fn clone_tracker_response(response: &TrackerResponse) -> TrackerResponse {
    match response {
        TrackerResponse::Success(success) => {
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: success.interval,
                peers: success.peers.clone(),
                complete: success.complete,
                incomplete: success.incomplete,
                downloaded: success.downloaded,
                external_ip: success.external_ip,
            })
        }
        TrackerResponse::Failed(failure) => {
            TrackerResponse::Failed(crate::tracker::response::TrackerResponseFailInfo {
                fail_reason: failure.fail_reason.clone(),
            })
        }
    }
}

async fn supervise_periodic_tracker<F, E>(
    tracker_lifecycle: F,
    fallback: TrackerResponse,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    shutdown_grace: Duration,
) -> TrackerResponse
where
    F: std::future::Future<Output = Result<TrackerResponse, E>>,
    E: std::fmt::Display,
{
    tokio::pin!(tracker_lifecycle);
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            result = &mut tracker_lifecycle => {
                return match result {
                    Ok(response) => response,
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            "periodic tracker lifecycle failed; continuing peer lifecycle without periodic announces"
                        );
                        while !*shutdown.borrow() {
                            if shutdown.changed().await.is_err() {
                                break;
                            }
                        }
                        fallback
                    }
                };
            }
        }
    }

    match tokio::time::timeout(shutdown_grace, &mut tracker_lifecycle).await {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            tracing::warn!(
                %error,
                "tracker shutdown announce failed; using previous tracker response"
            );
            fallback
        }
        Err(_) => {
            tracing::warn!(
                grace_millis = shutdown_grace.as_millis(),
                "tracker shutdown grace expired; stopped announce was abandoned"
            );
            fallback
        }
    }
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
                    if send_peer_batch_until_shutdown(
                        &peer_batches,
                        vec![peer],
                        &mut shutdown,
                        "peer batch receiver was dropped",
                    )
                    .await?
                        == PeerBatchSendStatus::Shutdown
                    {
                        return Ok(());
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
        if *shutdown.borrow() {
            return Ok(());
        }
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
                tracker_manager.telemetry().set_source(
                    &candidate,
                    crate::tracker::tracker_manager::TrackerTelemetrySource::Tex,
                );
                let mut started = std::collections::HashSet::new();
                let mut request = tracker_request.clone();
                request.event = None;
                let announce = tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            return Ok(());
                        }
                        continue;
                    }
                    announce = tracker_manager.request_tiers(&mut tiers, &request, &mut started) => {
                        announce.map_err(|error| error.to_string())
                    }
                };
                let tracker_label = redact_tracker_url(&candidate);
                match announce {
                    Ok((_tracker, TrackerResponse::Success(success))) => {
                        shared.lock().await.promote_tex_tracker(&candidate)
                            .map_err(|error| error.to_string())?;
                        if !success.peers.is_empty()
                            && send_peer_batch_until_shutdown(
                                &peer_batches,
                                success.peers,
                                &mut shutdown,
                                "peer batch receiver was dropped",
                            )
                            .await?
                                == PeerBatchSendStatus::Shutdown
                        {
                            return Ok(());
                        }
                    }
                    Ok((_tracker, TrackerResponse::Failed(failure))) => {
                        let reason = redact_tracker_error_text(&failure.fail_reason, &candidate);
                        tracing::debug!(tracker = %tracker_label, %reason, "TEX candidate rejected announce");
                    }
                    Err(error) => tracing::debug!(tracker = %tracker_label, %error, "TEX candidate announce failed; candidate remains unverified"),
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
                Some(batch) => {
                    if send_peer_batch_until_shutdown(
                        &peer_batches,
                        batch,
                        &mut shutdown,
                        "peer batch receiver was dropped",
                    )
                    .await?
                        == PeerBatchSendStatus::Shutdown
                    {
                        return Ok(());
                    }
                }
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

#[allow(clippy::too_many_arguments)]
async fn forward_webtorrent_sessions(
    mut sessions: tokio::sync::mpsc::Receiver<
        crate::tracker::tracker_manager::NegotiatedWebTorrentPeer,
    >,
    accepted: tokio::sync::mpsc::Sender<(
        std::net::SocketAddr,
        Handshake,
        PeerSession<PeerTransport>,
    )>,
    slots: std::sync::Arc<tokio::sync::Semaphore>,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: Option<u16>,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    verified_pieces: VerifiedPiecesSource,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    loop {
        let Some(negotiated) = (tokio::select! {
            biased;
            _ = shutdown.changed() => return Ok(()),
            session = sessions.recv() => session,
        }) else {
            return Ok(());
        };
        let permit = tokio::select! {
            biased;
            _ = shutdown.changed() => return Ok(()),
            permit = std::sync::Arc::clone(&slots).acquire_owned() => {
                permit.map_err(|_| "peer session semaphore is closed")?
            }
        };
        let local_verified_pieces = verified_pieces.snapshot().await;
        let established = crate::peer::session::establish_outbound_peer_session_with_policy(
            negotiated.transport,
            Some(negotiated.peer_id),
            info_hash,
            local_peer_id,
            local_metadata_size,
            local_listen_port,
            local_dht_port,
            allow_pex,
            enable_v2,
            &local_verified_pieces,
            max_message_length,
            handshake_timeout,
            message_timeout,
        )
        .await
        .map_err(|error| error.to_string());
        let (handshake, mut session) = match established {
            Ok(connected) => connected,
            Err(error) => {
                tracing::debug!(%error, "WebTorrent peer handshake failed");
                continue;
            }
        };
        session.set_admission_permit(permit);
        accepted
            .send((
                std::net::SocketAddr::from(([0, 0, 0, 0], 0)),
                handshake,
                session,
            ))
            .await
            .map_err(|_| "peer session receiver is closed".to_owned())?;
    }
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

struct OutboundConnectingGuard {
    connecting: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl OutboundConnectingGuard {
    fn new(connecting: std::sync::Arc<std::sync::atomic::AtomicBool>) -> Self {
        connecting.store(false, std::sync::atomic::Ordering::Release);
        Self { connecting }
    }

    fn set(&self, connecting: bool) {
        self.connecting
            .store(connecting, std::sync::atomic::Ordering::Release);
    }
}

impl Drop for OutboundConnectingGuard {
    fn drop(&mut self) {
        self.set(false);
    }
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
) -> Result<(), String> {
    loop {
        let observation = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
                continue;
            }
            observation = observations.recv() => observation,
        };
        let Some((tracker, peers)) = observation else {
            return Ok(());
        };
        let mut next = scope.borrow().clone();
        let switched = next.observe(tracker, &peers);
        if switched {
            generation.send_replace(next.generation);
        }
        scope.send_replace(next);
        if send_peer_batch_until_shutdown(
            &peer_batches,
            peers,
            &mut shutdown,
            "outbound peer batch receiver is closed",
        )
        .await?
            == PeerBatchSendStatus::Shutdown
        {
            return Ok(());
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

#[cfg(test)]
async fn request_tracker_peers_if_below_target<C: TrackerHttpClient>(
    tracker_manager: &TrackerManager<C>,
    tracker_tiers: &mut [Vec<String>],
    started_trackers: &mut std::collections::HashSet<String>,
    tracker_request: &TrackerRequestParam,
    tracker_source_ips: &[std::net::IpAddr],
    active_sessions: usize,
    target_sessions: usize,
) -> Result<Option<(String, Vec<PeerInfo>)>, Box<dyn Error>> {
    request_tracker_peers_if_below_target_with_mode(
        tracker_manager,
        tracker_tiers,
        started_trackers,
        tracker_request,
        tracker_source_ips,
        false,
        active_sessions,
        target_sessions,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn request_tracker_peers_if_below_target_with_mode<C: TrackerHttpClient>(
    tracker_manager: &TrackerManager<C>,
    tracker_tiers: &mut [Vec<String>],
    started_trackers: &mut std::collections::HashSet<String>,
    tracker_request: &TrackerRequestParam,
    tracker_source_ips: &[std::net::IpAddr],
    magnet_tracker_lifecycle: bool,
    active_sessions: usize,
    target_sessions: usize,
) -> Result<Option<(String, Vec<PeerInfo>)>, Box<dyn Error>> {
    if active_sessions >= target_sessions {
        return Ok(None);
    }
    let mut request = tracker_request.clone();
    request.event = None;
    let (tracker, response) = if magnet_tracker_lifecycle {
        if tracker_source_ips.is_empty() {
            tracker_manager
                .request_public_tiers_for_peers(tracker_tiers, &request, started_trackers)
                .await?
        } else {
            tracker_manager
                .request_public_tiers_for_peers_from_sources(
                    tracker_tiers,
                    tracker_source_ips,
                    &request,
                    started_trackers,
                )
                .await?
        }
    } else if tracker_source_ips.is_empty() {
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
async fn request_public_tracker_tiers_streaming<C: TrackerHttpClient>(
    tracker_manager: &TrackerManager<C>,
    tracker_tiers: &mut [Vec<String>],
    started_trackers: &mut std::collections::HashSet<String>,
    request: &TrackerRequestParam,
    source_ips: &[std::net::IpAddr],
    peer_batches: &tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<Option<(String, TrackerResponse)>, Box<dyn Error>> {
    let round = tracker_manager
        .request_public_tiers_for_peers_streaming(
            tracker_tiers,
            request,
            started_trackers,
            (!source_ips.is_empty()).then_some(source_ips),
            peer_batches,
            shutdown.clone(),
        )
        .await?;
    if *shutdown.borrow() || round.delivery == PublicTrackerPeerDelivery::Shutdown {
        return Ok(None);
    }
    if round.delivery == PublicTrackerPeerDelivery::ReceiverClosed {
        return Err("outbound peer batch receiver is closed".into());
    }
    let Some((tracker, response)) = round.response else {
        return Err("public tracker round returned no response".into());
    };
    if let TrackerResponse::Success(success) = &response {
        let tail = success
            .peers
            .get(round.delivered_peers..)
            .ok_or("public tracker delivery count exceeds aggregate peers")?;
        // A round deadline bounds discovery, not ownership of its completed
        // candidates. Deliver only the unsent suffix in the same bounded batches.
        for batch in tail.chunks(128) {
            if send_peer_batch_until_shutdown(
                peer_batches,
                batch.to_vec(),
                shutdown,
                "outbound peer batch receiver is closed",
            )
            .await?
                == PeerBatchSendStatus::Shutdown
            {
                return Ok(None);
            }
        }
    }
    Ok(Some((tracker, response)))
}

async fn request_magnet_tracker_tiers_with_budget<C: TrackerHttpClient>(
    tracker_manager: &TrackerManager<C>,
    tracker_tiers: &mut [Vec<String>],
    started_trackers: &mut std::collections::HashSet<String>,
    tracker_request: &TrackerRequestParam,
    tracker_source_ips: &[std::net::IpAddr],
) -> Result<(String, TrackerResponse), String> {
    let request = async {
        if tracker_source_ips.is_empty() {
            tracker_manager
                .request_magnet_bootstrap_tiers(tracker_tiers, tracker_request, started_trackers)
                .await
        } else {
            tracker_manager
                .request_magnet_bootstrap_tiers_from_sources(
                    tracker_tiers,
                    tracker_source_ips,
                    tracker_request,
                    started_trackers,
                )
                .await
        }
    };
    match tokio::time::timeout(crate::magnet::MAGNET_TRACKER_BOOTSTRAP_BUDGET, request).await {
        Ok(result) => result.map_err(|error| error.to_string()),
        Err(_) => Err(format!(
            "magnet tracker round exceeded its {} second budget",
            crate::magnet::MAGNET_TRACKER_BOOTSTRAP_BUDGET.as_secs()
        )),
    }
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn watch_tracker_peer_replenishment<C: TrackerHttpClient>(
    tracker_manager: &TrackerManager<C>,
    tracker_tiers: Vec<Vec<String>>,
    started_trackers: std::collections::HashSet<String>,
    tracker_request: TrackerRequestParam,
    tracker_source_ips: Vec<std::net::IpAddr>,
    active_sessions: tokio::sync::watch::Receiver<usize>,
    target_sessions: usize,
    minimum_interval: Duration,
    peer_batches: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    private_tracker_observations: Option<
        tokio::sync::mpsc::UnboundedSender<TrackerPeerObservation>,
    >,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), Box<dyn Error>> {
    watch_tracker_peer_replenishment_with_mode(
        tracker_manager,
        tracker_tiers,
        started_trackers,
        tracker_request,
        tracker_source_ips,
        false,
        false,
        active_sessions,
        None,
        target_sessions,
        minimum_interval,
        peer_batches,
        private_tracker_observations,
        shutdown,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn watch_tracker_peer_replenishment_with_mode<C: TrackerHttpClient>(
    tracker_manager: &TrackerManager<C>,
    mut tracker_tiers: Vec<Vec<String>>,
    mut started_trackers: std::collections::HashSet<String>,
    tracker_request: TrackerRequestParam,
    tracker_source_ips: Vec<std::net::IpAddr>,
    magnet_tracker_lifecycle: bool,
    public_tracker_discovery: bool,
    mut active_sessions: tokio::sync::watch::Receiver<usize>,
    progress: Option<std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>>,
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
    if *shutdown.borrow() {
        return Ok(());
    }
    let mut previous_active = *active_sessions.borrow_and_update();
    let mut last_request = None;
    let mut interval = tokio::time::interval(minimum_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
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
        let mut current_active_sessions = *active_sessions.borrow();
        if let Some(progress) = &progress {
            let shared = progress.lock().await;
            if shared.file_manager.left > 0
                && shared.last_download_block_at.elapsed() >= Duration::from_secs(60)
            {
                current_active_sessions = 0;
            }
        }
        let peers = if should_check && interval_elapsed {
            last_request = Some(tokio::time::Instant::now());
            let mut request_shutdown = shutdown.clone();
            let request = async {
                if (magnet_tracker_lifecycle || public_tracker_discovery)
                    && private_tracker_observations.is_none()
                {
                    if current_active_sessions < target_sessions {
                        let mut request = tracker_request.clone();
                        request.event = None;
                        request_public_tracker_tiers_streaming(
                            tracker_manager,
                            &mut tracker_tiers,
                            &mut started_trackers,
                            &request,
                            &tracker_source_ips,
                            &peer_batches,
                            &mut request_shutdown,
                        )
                        .await?;
                    }
                    // Streaming already delivered each batch (and any deadline tail).
                    Ok(None)
                } else {
                    request_tracker_peers_if_below_target_with_mode(
                        tracker_manager,
                        &mut tracker_tiers,
                        &mut started_trackers,
                        &tracker_request,
                        &tracker_source_ips,
                        magnet_tracker_lifecycle,
                        current_active_sessions,
                        target_sessions,
                    )
                    .await
                }
            };
            let request_result = tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                    continue;
                }
                result = request => result,
            };
            match request_result {
                Ok(peers) => peers,
                Err(error) => {
                    if peer_batches.is_closed() {
                        return if *shutdown.borrow() {
                            Ok(())
                        } else {
                            Err(error)
                        };
                    }
                    tracing::warn!(%error, "tracker peer replenishment failed; will retry");
                    continue;
                }
            }
        } else {
            None
        };
        if let Some((tracker, peers)) = peers {
            if let Some(observations) = &private_tracker_observations {
                let _ = observations.send((tracker, peers.clone()));
            }
            if private_tracker_observations.is_none()
                && send_peer_batch_until_shutdown(
                    &peer_batches,
                    peers,
                    &mut shutdown,
                    "outbound peer batch receiver is closed",
                )
                .await?
                    == PeerBatchSendStatus::Shutdown
            {
                return Ok(());
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
#[tracing::instrument(skip_all, fields(wire_info_hash = %hex::encode(info_hash)))]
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
    let local_listener = std::net::SocketAddr::new(
        std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
        local_listen_port,
    );
    let mut tasks = tokio::task::JoinSet::new();
    while tasks.len() < max_outbound_sessions {
        let Some((peer, address)) = pending.pop_front() else {
            break;
        };
        let _ = spawn_outbound_connect(
            &mut tasks,
            file_manager.clone(),
            connector.clone(),
            peer,
            Some(address),
            info_hash,
            upgraded_info_hash,
            local_peer_id,
            local_metadata_size,
            local_listener,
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
            OutboundSessionPermit::Wait(std::sync::Arc::clone(&session_slots)),
            shutdown.clone(),
        );
    }
    while !tasks.is_empty() {
        let joined = tokio::select! {
            biased;
            _ = shutdown.changed() => {
                finish_outbound_cache_saves(&mut tasks).await;
                break;
            }
            joined = tasks.join_next() => joined,
        };
        let Some(Ok((peer, result))) = joined else {
            continue;
        };
        match result {
            Ok(Some(_)) => {}
            Ok(None) => {}
            Err(error) => {
                failures.push(OutboundPeerFailure { peer, error });
            }
        }
        if let Some((peer, address)) = pending.pop_front() {
            let _ = spawn_outbound_connect(
                &mut tasks,
                file_manager.clone(),
                connector.clone(),
                peer,
                Some(address),
                info_hash,
                upgraded_info_hash,
                local_peer_id,
                local_metadata_size,
                local_listener,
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
                OutboundSessionPermit::Wait(std::sync::Arc::clone(&session_slots)),
                shutdown.clone(),
            );
        }
    }
    Ok(failures)
}

#[allow(clippy::too_many_arguments)]
#[tracing::instrument(skip_all, fields(wire_info_hash = %hex::encode(info_hash)))]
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
    mut private_tracker_scope: Option<tokio::sync::watch::Receiver<PrivateTrackerScope>>,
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
    if max_outbound_sessions == 0 {
        return Err("outbound connection concurrency limit must be positive".to_owned());
    }
    let queue_path = file_manager
        .peers_path(info_hash)
        .with_extension("download-sweep.sqlite");
    let mut candidates = crate::peer::durable_candidates::DurableCandidates::open(
        queue_path,
        private_tracker_scope.is_some(),
        MAX_PENDING_OUTBOUND_PEERS,
    )
    .await?;
    candidates
        .configure_static(retryable_endpoints.clone())
        .await?;
    candidates.set_fast_static().await?;
    // Seed verified suppliers once. Rediscovery must not undo a later demotion.
    let mut verified_suppliers: std::collections::HashSet<_> = if allow_pex {
        file_manager
            .load_peers(info_hash)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|p| p.last_verified_at.is_some())
            .map(|p| (p.peer.ip, p.peer.port))
            .collect()
    } else {
        std::collections::HashSet::new()
    };
    let mut failures = Vec::new();
    let mut failure_indices = std::collections::HashMap::new();
    let mut tasks: tokio::task::JoinSet<(PeerInfo, Result<Option<PeerInfo>, String>)> =
        tokio::task::JoinSet::new();
    let mut retry_tick = tokio::time::interval(Duration::from_secs(1));
    retry_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let connecting = OutboundConnectingGuard::new(connecting);
    let mut queue_generation = None;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let now = tokio::time::Instant::now();
        candidates.reap(now).await?;
        sync_candidate_scope(
            &candidates,
            &mut private_tracker_scope,
            &mut queue_generation,
        )
        .await?;
        let can_dispatch = tasks.len() < max_outbound_sessions && candidates.has_ready(now).await?;
        connecting.set(can_dispatch || !tasks.is_empty());
        tokio::select! {
            _ = retry_tick.tick() => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            batch = peer_batches.recv() => {
                let Some(batch) = batch else {
                    if *shutdown.borrow() {
                        break;
                    }
                    tasks.abort_all();
                    return Err("outbound peer batch producers closed before shutdown".to_owned());
                };
                let allowed = sync_candidate_scope(&candidates, &mut private_tracker_scope, &mut queue_generation).await?;
                let mut queued = Vec::new();
                for peer in batch {
                    if allowed.as_ref().is_some_and(|scope| !scope.contains(&(peer.ip.clone(),peer.port)))
                        || is_local_listener_peer(&peer, local_listener) { continue; }
                    if let Some(failure) = invalid_outbound_peer(peer.clone()) {
                        record_outbound_batch_failures(&mut failures, &mut failure_indices,
                            vec![failure], *shutdown.borrow());
                    } else {
                        let endpoint = (peer.ip.clone(), peer.port);
                        let high = verified_suppliers.remove(&endpoint);
                        let fixed = retryable_endpoints.contains(&endpoint);
                        queued.push((peer, high, fixed));
                    }
                }
                let count = queued.len() as u64;
                let timing = crate::pipeline_timing::StageTimer::start(info_hash, "candidate_persist");
                candidates.insert_batch(queued, tokio::time::Instant::now()).await?;
                timing.finish(true);
                crate::pipeline_timing::event(info_hash, "candidates_queued", None, count);
                candidates.set_fast_static().await?;
            }
            joined = tasks.join_next(), if !tasks.is_empty() => {
                match joined {
                    Some(Ok((peer, result))) => match result {
                        Ok(_) => { candidates.connected(&peer); },
                        Err(error) => {
                            let delay = retryable_endpoints.contains(&(peer.ip.clone(), peer.port)).then_some(STATIC_PEER_RECONNECT_INTERVAL);
                            candidates.failed(&peer, tokio::time::Instant::now(), delay).await?;
                            record_outbound_batch_failures(&mut failures, &mut failure_indices,
                                vec![OutboundPeerFailure { peer, error }], *shutdown.borrow());
                        }
                    },
                    Some(Err(error)) => {
                        tracing::error!(%error, "outbound connection task failed");
                        tasks.abort_all();
                        while tasks.join_next().await.is_some() {}
                        candidates.cancel_connecting();
                    },
                    None => {}
                }
            }
            permit = std::sync::Arc::clone(&session_slots).acquire_owned(), if can_dispatch => {
                let permit = permit.map_err(|_| "outbound session semaphore is closed")?;
                let Some((peer, lease)) = candidates.take_ready(tokio::time::Instant::now()).await? else { continue; };
                let address = peer.ip.parse().ok().map(|ip| std::net::SocketAddr::new(ip, peer.port));
                let local_verified_pieces = verified_pieces.snapshot().await;
                spawn_outbound_connect(
                    &mut tasks, file_manager.clone(), connector.clone(), peer, address,
                    info_hash, upgraded_info_hash, local_peer_id, local_metadata_size,
                    local_listener, local_dht_port, allow_pex, enable_v2,
                    private_tracker_scope.clone(), std::sync::Arc::new(local_verified_pieces),
                    max_message_length, connection_timeout, handshake_timeout, message_timeout,
                    connected.clone(), OutboundSessionPermit::Acquired(permit, lease), shutdown.clone(),
                );
            }
        }
    }
    peer_batches.close();
    finish_outbound_cache_saves(&mut tasks).await;
    candidates.cancel_connecting();
    while let Some(batch) = peer_batches.recv().await {
        let mut queued = Vec::new();
        for peer in batch {
            if let Some(failure) = invalid_outbound_peer(peer.clone()) {
                record_outbound_batch_failures(
                    &mut failures,
                    &mut failure_indices,
                    vec![failure],
                    true,
                );
            } else if private_tracker_scope_allows_peer(private_tracker_scope.as_ref(), &peer)
                && !is_local_listener_peer(&peer, local_listener)
            {
                let endpoint = (peer.ip.clone(), peer.port);
                queued.push((
                    peer,
                    verified_suppliers.remove(&endpoint),
                    retryable_endpoints.contains(&endpoint),
                ));
            }
        }
        candidates
            .insert_batch(queued, tokio::time::Instant::now())
            .await?;
    }
    candidates.reap(tokio::time::Instant::now()).await?;
    Ok(failures)
}

async fn sync_candidate_scope(
    candidates: &crate::peer::durable_candidates::DurableCandidates,
    scope: &mut Option<tokio::sync::watch::Receiver<PrivateTrackerScope>>,
    applied_generation: &mut Option<u64>,
) -> Result<Option<std::collections::HashSet<(String, u16)>>, String> {
    let Some(scope) = scope else {
        return Ok(None);
    };
    let observed_change = scope.has_changed().unwrap_or(false);
    let (generation, allowed) = {
        let current = scope.borrow_and_update();
        (current.generation, current.peers.clone())
    };
    if observed_change || *applied_generation != Some(generation) {
        if applied_generation.is_some_and(|previous| previous != generation) {
            candidates
                .restrict(Some(std::collections::HashSet::new()))
                .await?;
        }
        candidates.restrict(Some(allowed.clone())).await?;
        *applied_generation = Some(generation);
    }
    // Called before admitting each batch as well as before dispatch: a new batch
    // must not be inserted and then revoked by a delayed generation update.
    Ok(Some(allowed))
}

fn invalid_outbound_peer(peer: PeerInfo) -> Option<OutboundPeerFailure> {
    let error = if peer.ip.is_empty() || peer.ip.contains('\0') {
        "invalid peer hostname: empty or contains NUL"
    } else if !crate::magnet::is_usable_magnet_peer(&peer) {
        "unusable peer endpoint"
    } else {
        return None;
    };
    Some(OutboundPeerFailure {
        peer,
        error: error.into(),
    })
}

fn record_outbound_batch_failures(
    failures: &mut Vec<OutboundPeerFailure>,
    failure_indices: &mut std::collections::HashMap<(String, u16), usize>,
    batch_failures: Vec<OutboundPeerFailure>,
    shutting_down: bool,
) {
    if shutting_down && !batch_failures.is_empty() {
        tracing::debug!(
            failure_count = batch_failures.len(),
            "outbound peer failures observed during shutdown"
        );
    }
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
            if shutting_down {
                tracing::debug!(
                    peer_ip = %failure.peer.ip,
                    peer_port = failure.peer.port,
                    error = %failure.error,
                    "outbound peer failed while shutting down"
                );
            } else {
                tracing::error!(
                    peer_ip = %failure.peer.ip,
                    peer_port = failure.peer.port,
                    error = %failure.error,
                    "outbound peer failed"
                );
            }
            if failures.len() >= MAX_PENDING_OUTBOUND_PEERS {
                continue;
            }
            failure_indices.insert(endpoint, failures.len());
            failures.push(failure);
        }
    }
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
                let reconnect_ready =
                    static_peer_reconnect_is_ready(*active_sessions.borrow(), connecting);
                if reconnect_ready
                    && send_peer_batch_until_shutdown(
                        &peer_batches,
                        peers.clone(),
                        &mut shutdown,
                        "outbound peer batch receiver is closed",
                    )
                    .await?
                        == PeerBatchSendStatus::Shutdown
                {
                    return Ok(());
                }
            }
        }
    }
}

fn static_peer_reconnect_is_ready(active_sessions: usize, connecting: bool) -> bool {
    active_sessions == 0 && !connecting
}

fn is_local_listener_peer(peer: &PeerInfo, listener: std::net::SocketAddr) -> bool {
    let Ok(peer_ip) = peer.ip.parse::<std::net::IpAddr>() else {
        return false;
    };
    is_local_listener_address(std::net::SocketAddr::new(peer_ip, peer.port), listener)
}

fn is_local_listener_address(peer: std::net::SocketAddr, listener: std::net::SocketAddr) -> bool {
    if peer.port() != listener.port() {
        return false;
    }
    if peer.ip() == listener.ip() {
        return true;
    }
    listener.ip().is_unspecified()
        && peer.ip().is_loopback()
        && matches!(
            (listener.ip(), peer.ip()),
            (std::net::IpAddr::V4(_), std::net::IpAddr::V4(_))
                | (std::net::IpAddr::V6(_), std::net::IpAddr::V6(_))
        )
}

fn is_usable_peer_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(ip) => {
            !ip.is_unspecified() && !ip.is_broadcast() && !ip.is_multicast()
        }
        std::net::IpAddr::V6(ip) => !ip.is_unspecified() && !ip.is_multicast(),
    }
}

async fn connect_peer_endpoint(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    address: Option<std::net::SocketAddr>,
    local_listener: std::net::SocketAddr,
    connection_timeout: Duration,
    info_hash: [u8; 20],
) -> Result<(std::net::SocketAddr, PeerTransport), String> {
    match tokio::time::timeout(connection_timeout, async {
        let addresses = match address {
            Some(address) => vec![address],
            None => tokio::net::lookup_host((peer.ip.as_str(), peer.port))
                .await
                .map_err(|error| format!("peer hostname resolution failed: {error}"))?
                .collect(),
        };
        let mut seen = std::collections::HashSet::new();
        let mut last_error = None;
        for address in addresses {
            if !seen.insert(address)
                || !is_usable_peer_ip(address.ip())
                || is_local_listener_address(address, local_listener)
            {
                continue;
            }
            match connector
                .connect_for_torrent(address, connection_timeout, info_hash)
                .await
            {
                Ok(stream) => return Ok((address, stream)),
                Err(error) => last_error = Some(error),
            }
        }
        match last_error {
            Some(error) => Err(format!("peer connection failed: {error}")),
            None => Err("peer endpoint resolved to no usable addresses".to_owned()),
        }
    })
    .await
    {
        Ok(result) => result,
        Err(_) => Err(format!(
            "peer endpoint resolution or connection timed out after {connection_timeout:?}"
        )),
    }
}

fn private_tracker_scope_allows_peer(
    scope: Option<&tokio::sync::watch::Receiver<PrivateTrackerScope>>,
    peer: &PeerInfo,
) -> bool {
    scope.is_none_or(|scope| scope.borrow().peers.contains(&(peer.ip.clone(), peer.port)))
}

enum OutboundSessionPermit {
    #[cfg(test)]
    Wait(std::sync::Arc<tokio::sync::Semaphore>),
    Acquired(
        tokio::sync::OwnedSemaphorePermit,
        std::sync::Arc<crate::peer::candidates::PeerAttempt>,
    ),
}

const PEER_CACHE_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

async fn persist_peer_before_delivery(
    save: impl std::future::Future<Output = Result<(), String>>,
    address: std::net::SocketAddr,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    deliver: impl FnOnce(),
) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    // The save operation owns its deadline, including cache lock acquisition.
    if let Err(error) = save.await {
        tracing::warn!(peer = %address, %error, "failed to save successful peer; continuing without cache confirmation");
    }
    if *shutdown.borrow() {
        return false;
    }
    deliver();
    true
}

async fn finish_outbound_cache_saves(
    tasks: &mut tokio::task::JoinSet<(PeerInfo, Result<Option<PeerInfo>, String>)>,
) {
    // Connecting tasks observe shutdown themselves. Already-started saves get
    // their remaining one-second budget instead of being aborted immediately.
    if tokio::time::timeout(PEER_CACHE_SHUTDOWN_TIMEOUT, async {
        while tasks.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_outbound_connect(
    tasks: &mut tokio::task::JoinSet<(PeerInfo, Result<Option<PeerInfo>, String>)>,
    file_manager: std::sync::Arc<RuntimeDataManager>,
    connector: OutboundPeerConnector,
    peer: PeerInfo,
    address: Option<std::net::SocketAddr>,
    info_hash: [u8; 20],
    upgraded_info_hash: Option<[u8; 20]>,
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listener: std::net::SocketAddr,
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
    session_permit: OutboundSessionPermit,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::AbortHandle {
    let tracker_generation = private_tracker_scope
        .as_ref()
        .map(|scope| scope.borrow().generation);
    let span = tracing::debug_span!("peer_connect", wire_info_hash = %hex::encode(info_hash), peer_ip = %peer.ip, peer_port = peer.port);
    tasks.spawn(async move {
        if *shutdown.borrow() {
            return (peer, Ok(None));
        }
        #[allow(clippy::infallible_destructuring_match)]
        let (session_permit, endpoint_lease) = match session_permit {
            OutboundSessionPermit::Acquired(permit, lease) => (permit, lease),
            #[cfg(test)]
            OutboundSessionPermit::Wait(session_slots) => tokio::select! {
                biased;
                _ = shutdown.changed() => return (peer, Ok(None)),
                permit = session_slots.acquire_owned() => match permit {
                    Ok(permit) => (permit, std::sync::Arc::new(crate::peer::candidates::PeerAttempt::default())),
                    Err(_) => return (peer, Ok(None)),
                },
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
                let (address, stream) = connect_peer_endpoint(
                    &connector,
                    &peer,
                    address,
                    local_listener,
                    connection_timeout,
                    info_hash,
                )
                .await?;
                let (remote_handshake, session) =
                    crate::peer::session::establish_outbound_peer_session_with_hash_upgrade_policy(
                    stream,
                    peer.peer_id,
                    info_hash,
                    upgraded_info_hash,
                    local_peer_id,
                    local_metadata_size,
                    Some(local_listener.port()),
                    local_dht_port,
                    allow_pex,
                    enable_v2,
                    &verified,
                    max_message_length,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())?;
                Ok((address, remote_handshake, session))
            } => result,
        };
        match result {
            Ok((address, remote_handshake, mut session)) => {
                if !private_tracker_scope_allows_peer(private_tracker_scope.as_ref(), &peer)
                    || private_tracker_scope
                        .as_ref()
                        .is_some_and(|scope| Some(scope.borrow().generation) != tracker_generation)
                {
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
                session.set_endpoint_lease(endpoint_lease);
                let successful_peer = PeerInfo {
                    peer_id: Some(remote_peer_id),
                    ip: address.ip().to_string(),
                    port: address.port(),
                };
                if allow_pex {
                    session.set_supply_cache(file_manager.clone(), info_hash, successful_peer.clone());
                }
                let delivered = persist_peer_before_delivery(
                    async {
                        let successful_at = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map_err(|error| error.to_string())?
                            .as_secs();
                        file_manager
                            .record_successful_peer(
                                info_hash,
                                successful_peer.clone(),
                                successful_at,
                            )
                            .await
                            .map_err(|error| error.to_string())
                    },
                    address,
                    &shutdown,
                    || {
                        if private_tracker_scope_allows_peer(private_tracker_scope.as_ref(), &peer)
                        {
                            permit.send((address, remote_handshake, session));
                        }
                    },
                )
                .await;
                (peer, Ok(delivered.then_some(successful_peer)))
            }
            Err(error) => (peer, Err(error)),
        }
    }.instrument(span))
}

#[allow(clippy::too_many_arguments)]
pub async fn run_bep03_lifecycle<C, S>(
    file_manager: std::sync::Arc<RuntimeDataManager>,
    outbound_connector: OutboundPeerConnector,
    static_peers: Vec<PeerInfo>,
    tracker_manager: &TrackerManager<C>,
    sleeper: &S,
    tracker_tiers: Vec<Vec<String>>,
    started_trackers: std::collections::HashSet<String>,
    tracker_source_ips: Vec<std::net::IpAddr>,
    tracker_request: &TrackerRequestParam,
    selected_tracker: Option<String>,
    magnet_tracker_lifecycle: bool,
    public_tracker_discovery: bool,
    initial_tracker_response: TrackerResponse,
    listener: &TcpListener,
    routed_inbound: Option<&mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>>,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_dht_port: Option<u16>,
    dht_candidates: Option<tokio::sync::mpsc::Sender<std::net::SocketAddr>>,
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
) -> Result<Bep03LifecycleResult, Box<dyn Error>>
where
    C: TrackerHttpClient,
    S: TrackerSleeper,
{
    Box::pin(run_bep03_lifecycle_with_public_bootstrap_policy(
        file_manager,
        outbound_connector,
        static_peers,
        tracker_manager,
        sleeper,
        tracker_tiers,
        started_trackers,
        tracker_source_ips,
        tracker_request,
        selected_tracker,
        magnet_tracker_lifecycle,
        public_tracker_discovery,
        initial_tracker_response,
        listener,
        routed_inbound,
        info_hash,
        local_peer_id,
        local_dht_port,
        dht_candidates,
        discovered_peers,
        external_peer_batches,
        verified_metadata,
        file,
        shared_state,
        max_message_length,
        handshake_timeout,
        message_timeout,
        max_inbound_sessions,
        max_outbound_sessions,
        connection_timeout,
        shutdown,
        false,
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_bep03_lifecycle_with_public_bootstrap_policy<C, S>(
    file_manager: std::sync::Arc<RuntimeDataManager>,
    outbound_connector: OutboundPeerConnector,
    static_peers: Vec<PeerInfo>,
    tracker_manager: &TrackerManager<C>,
    sleeper: &S,
    tracker_tiers: Vec<Vec<String>>,
    started_trackers: std::collections::HashSet<String>,
    tracker_source_ips: Vec<std::net::IpAddr>,
    tracker_request: &TrackerRequestParam,
    selected_tracker: Option<String>,
    magnet_tracker_lifecycle: bool,
    public_tracker_discovery: bool,
    initial_tracker_response: TrackerResponse,
    listener: &TcpListener,
    routed_inbound: Option<&mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>>,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_dht_port: Option<u16>,
    dht_candidates: Option<tokio::sync::mpsc::Sender<std::net::SocketAddr>>,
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
    fail_public_bootstrap: bool,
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
    let deferred_public_tracker_bootstrap =
        !file.metainfo.private && public_tracker_discovery && selected_tracker.is_none();
    let deferred_magnet_tracker_bootstrap = !file.metainfo.private
        && !deferred_public_tracker_bootstrap
        && magnet_tracker_lifecycle
        && selected_tracker.is_none()
        && !tracker_tiers.is_empty();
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
        let verified_trackers = started_trackers.iter().map(String::as_str);
        shared.configure_tex_trackers(file.metainfo.private, verified_trackers);
    }
    let (active_sessions_sender, active_sessions_receiver) = tokio::sync::watch::channel(0_usize);
    shared_state
        .lock()
        .await
        .configure_active_sessions(active_sessions_receiver.clone());
    let static_peers = if file.metainfo.private {
        Vec::new()
    } else {
        static_peers
    };
    let retryable_endpoints = static_peers
        .iter()
        .map(|peer| (peer.ip.clone(), peer.port))
        .collect();
    let mut initial_peers = static_peers;
    initial_peers.extend(tracker_peers);
    peer_batch_sender.send(initial_peers).await?;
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
    let allow_pex = !file.metainfo.private;
    let (enable_v2, upgraded_info_hash) = {
        let shared = shared_state.lock().await;
        (
            shared.hybrid_v2_metainfo().is_some(),
            shared.hybrid_v2_wire_info_hash(),
        )
    };

    let local_listen_port = Some(listener.local_addr()?.port());
    let webtorrent_forwarder = tracker_manager
        .take_webtorrent_sessions()
        .await
        .map(|sessions| {
            tokio::spawn(forward_webtorrent_sessions(
                sessions,
                accepted_sender.clone(),
                std::sync::Arc::clone(&outbound_session_slots),
                info_hash,
                local_peer_id,
                local_metadata_size,
                local_listen_port,
                local_dht_port,
                allow_pex,
                enable_v2,
                VerifiedPiecesSource::Shared(std::sync::Arc::clone(&shared_state)),
                max_message_length,
                handshake_timeout,
                message_timeout,
                shutdown.subscribe(),
            ))
        });
    let pex_peer_batches = allow_pex.then(|| peer_batch_sender.clone());
    let connector = connect_peer_batches(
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
        retryable_endpoints,
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        shutdown.subscribe(),
    );
    let connector_shutdown = shutdown.clone();
    let connector = tokio::spawn(async move {
        let result = connector.await;
        if result.is_err() {
            connector_shutdown.send_replace(true);
        }
        result
    });
    let is_private = file.metainfo.private;
    let tracker_peer_batches = peer_batch_sender.clone();
    let tex_peer_batches = peer_batch_sender.clone();
    let tracker_shared_state = std::sync::Arc::clone(&shared_state);
    let replenishment_shared_state = std::sync::Arc::clone(&shared_state);
    let tracker = async {
        let mut tracker_tiers = tracker_tiers;
        let mut started_trackers = started_trackers;
        let mut latest_response = initial_tracker_response;
        let mut tracker_shutdown = shutdown.subscribe();
        let mut bootstrap_error = None;
        if deferred_public_tracker_bootstrap && !*tracker_shutdown.borrow() {
            match request_public_tracker_tiers_streaming(
                tracker_manager,
                &mut tracker_tiers,
                &mut started_trackers,
                tracker_request,
                &tracker_source_ips,
                &tracker_peer_batches,
                &mut tracker_shutdown,
            )
            .await
            .map_err(|error| error.to_string())
            {
                Ok(Some((_, response))) => latest_response = response,
                Ok(None) => {}
                Err(error) if !*tracker_shutdown.borrow() && fail_public_bootstrap => {
                    bootstrap_error = Some(error);
                    shutdown.send_replace(true);
                }
                Err(error) if !*tracker_shutdown.borrow() => {
                    tracing::warn!(%error, "initial public tracker announce failed; continuing peer lifecycle");
                }
                Err(_) => {}
            }
        }
        if deferred_public_tracker_bootstrap {
            // Sessions already run during bootstrap. Preserve their pending TEX
            // candidates while adding successful public announces, even on stop.
            tracker_shared_state
                .lock()
                .await
                .merge_announced_trackers(started_trackers.iter().map(String::as_str));
        }
        if deferred_magnet_tracker_bootstrap && !*tracker_shutdown.borrow() {
            let bootstrap = request_magnet_tracker_tiers_with_budget(
                tracker_manager,
                &mut tracker_tiers,
                &mut started_trackers,
                tracker_request,
                &tracker_source_ips,
            );
            tokio::pin!(bootstrap);
            let bootstrap_result = loop {
                tokio::select! {
                    biased;
                    changed = tracker_shutdown.changed() => {
                        match changed {
                            Ok(()) if *tracker_shutdown.borrow() => break None,
                            Ok(()) => continue,
                            Err(_) => break Some(bootstrap.await),
                        }
                    }
                    result = &mut bootstrap => break Some(result),
                }
            };
            match bootstrap_result {
                Some(Ok((tracker, mut response))) => {
                    if let TrackerResponse::Success(success) = &mut response {
                        let mut peers = success.peers.clone();
                        peers.extend(
                            tracker_manager
                                .announce_discovered_local_trackers(
                                    success.external_ip,
                                    tracker_request,
                                    &tracker_source_ips,
                                )
                                .await,
                        );
                        if !peers.is_empty()
                            && send_peer_batch_until_shutdown(
                                &tracker_peer_batches,
                                peers,
                                &mut tracker_shutdown,
                                "outbound peer batch receiver is closed",
                            )
                            .await?
                                == PeerBatchSendStatus::Shutdown
                        {
                            tracing::debug!(
                                tracker = %redact_tracker_url(&tracker),
                                "magnet tracker bootstrap peers were discarded during shutdown"
                            );
                        }
                    }
                    latest_response = response;
                }
                Some(Err(error)) => tracing::warn!(
                    %error,
                    "deferred magnet tracker bootstrap failed; continuing cached peer lifecycle"
                ),
                None => {}
            }
        }

        let public_replenishment_state = tracker_replenishment_enabled(is_private).then(|| {
            (
                tracker_tiers.clone(),
                started_trackers.clone(),
                tracker_source_ips.clone(),
            )
        });
        let tracker_fallback = clone_tracker_response(&latest_response);
        let periodic_tracker_lifecycle = async {
            tracker_manager
                .run_periodic_announces_with_magnet_mode(
                    tracker_tiers,
                    started_trackers,
                    tracker_source_ips,
                    tracker_request,
                    latest_response,
                    magnet_tracker_lifecycle,
                    sleeper,
                    transfer_stats_receiver,
                    private_tracker_observations,
                    shutdown.subscribe(),
                )
                .await
                .map_err(|error| error.to_string())
        };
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
                watch_tracker_peer_replenishment_with_mode(
                    tracker_manager,
                    replenishment_tiers,
                    replenishment_started,
                    tracker_request.clone(),
                    replenishment_source_ips,
                    magnet_tracker_lifecycle,
                    public_tracker_discovery,
                    active_sessions_receiver,
                    Some(replenishment_shared_state),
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
            Ok::<TrackerResponse, String>(
                supervise_periodic_tracker(
                    periodic_tracker_lifecycle,
                    tracker_fallback,
                    shutdown.subscribe(),
                    TRACKER_SHUTDOWN_GRACE,
                )
                .await,
            )
        };
        let tex_candidates = watch_tex_tracker_candidates(
            tracker_manager,
            tracker_shared_state,
            tracker_request.clone(),
            tex_peer_batches,
            shutdown.subscribe(),
        );
        let latest = supervise_tracker_workers(
            Box::pin(periodic_tracker),
            Box::pin(replenishment),
            Box::pin(tex_candidates),
            &shutdown,
        )
        .await?;
        if let Some(error) = bootstrap_error {
            return Err(error);
        }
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
    if let Some(forwarder) = external_batch_forwarder {
        forwarder.await??;
    }
    if let Some(reducer) = private_tracker_reducer {
        reducer.await??;
    }
    if let Some(forwarder) = webtorrent_forwarder {
        forwarder.abort();
        let _ = forwarder.await;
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
    dht_candidates: Option<tokio::sync::mpsc::Sender<std::net::SocketAddr>>,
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
    shared_state
        .lock()
        .await
        .ensure_tex_trackers(file.metainfo.private, std::iter::empty());
    let (active_sessions_sender, active_sessions_receiver) = tokio::sync::watch::channel(0_usize);
    shared_state
        .lock()
        .await
        .configure_active_sessions(active_sessions_receiver.clone());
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
    let connector = connect_peer_batches(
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
    );
    let connector_shutdown = shutdown.clone();
    let connector = tokio::spawn(async move {
        let result = connector.await;
        if result.is_err() {
            connector_shutdown.send_replace(true);
        }
        result
    });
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
    use crate::peer::tex::TexMessage;

    #[tokio::test]
    async fn peer_cache_save_finishes_before_delivery_even_during_shutdown() {
        for stop_during_save in [false, true] {
            let (stop, shutdown) = tokio::sync::watch::channel(false);
            let (entered, entering) = tokio::sync::oneshot::channel();
            let (release, released) = tokio::sync::oneshot::channel();
            let (delivered, mut delivery) = tokio::sync::mpsc::channel(1);
            let task = tokio::spawn(async move {
                persist_peer_before_delivery(
                    async {
                        entered.send(()).unwrap();
                        released.await.unwrap();
                        Ok(())
                    },
                    "127.0.0.1:1".parse().unwrap(),
                    &shutdown,
                    || {
                        delivered.try_send(()).unwrap();
                    },
                )
                .await
            });
            entering.await.unwrap();
            assert!(delivery.try_recv().is_err());
            if stop_during_save {
                stop.send_replace(true);
            }
            assert!(!task.is_finished());
            release.send(()).unwrap();
            assert_eq!(task.await.unwrap(), !stop_during_save);
            assert_eq!(delivery.try_recv().is_ok(), !stop_during_save);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn peer_cache_failure_and_timeout_do_not_prevent_delivery() {
        for timeout in [false, true] {
            let (_stop, shutdown) = tokio::sync::watch::channel(false);
            let mut delivered = false;
            let started = tokio::time::Instant::now();
            let result = persist_peer_before_delivery(
                async {
                    if timeout {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        return Err("successful peer cache save timed out".to_owned());
                    }
                    Err("cache unavailable".to_owned())
                },
                "127.0.0.1:1".parse().unwrap(),
                &shutdown,
                || delivered = true,
            )
            .await;
            assert!(result && delivered);
            assert_eq!(
                started.elapsed(),
                if timeout {
                    Duration::from_secs(1)
                } else {
                    Duration::ZERO
                }
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn peer_cache_shutdown_during_timeout_prevents_delivery() {
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let started = tokio::time::Instant::now();
        let delivered = persist_peer_before_delivery(
            async {
                tokio::time::sleep(Duration::from_millis(250)).await;
                stop.send_replace(true);
                tokio::time::sleep(Duration::from_millis(750)).await;
                Err("successful peer cache save timed out".to_owned())
            },
            "127.0.0.1:1".parse().unwrap(),
            &shutdown,
            || panic!("must not deliver after shutdown"),
        )
        .await;
        assert!(!delivered);
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert!(
            !persist_peer_before_delivery(
                async { panic!("must not start saving after shutdown") },
                "127.0.0.1:1".parse().unwrap(),
                &shutdown,
                || panic!("must not deliver")
            )
            .await
        );
    }

    #[tokio::test]
    async fn peer_cache_shutdown_drain_finishes_started_save() {
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let (entered, entering) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let saved = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = saved.clone();
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(async move {
            persist_peer_before_delivery(
                async {
                    entered.send(()).unwrap();
                    released.await.unwrap();
                    observed.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                },
                "127.0.0.1:1".parse().unwrap(),
                &shutdown,
                || panic!("shutdown must prevent delivery"),
            )
            .await;
            (
                PeerInfo {
                    peer_id: None,
                    ip: "127.0.0.1".into(),
                    port: 1,
                },
                Ok(None),
            )
        });
        entering.await.unwrap();
        stop.send_replace(true);
        let drain = tokio::spawn(async move {
            finish_outbound_cache_saves(&mut tasks).await;
        });
        tokio::task::yield_now().await;
        assert!(!drain.is_finished());
        release.send(()).unwrap();
        drain.await.unwrap();
        assert!(saved.load(std::sync::atomic::Ordering::SeqCst));
    }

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

    struct GatedTrackerClient {
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    impl TrackerHttpClient for GatedTrackerClient {
        fn get(
            &self,
            _url: Url,
        ) -> impl std::future::Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let started = Arc::clone(&self.started);
            let release = Arc::clone(&self.release);
            async move {
                started.notify_one();
                release.notified().await;
                Ok(b"d8:intervali30e5:peerslee".to_vec())
            }
        }
    }

    struct FailOnceTrackerClient {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TrackerHttpClient for FailOnceTrackerClient {
        fn get(
            &self,
            _url: Url,
        ) -> impl std::future::Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                if call == 0 {
                    Err(std::io::Error::other("temporary tracker failure").into())
                } else {
                    Ok(b"d8:intervali30e5:peerslee".to_vec())
                }
            }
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

    struct LateLifecycleTrackerClient {
        winner_index: usize,
        peer_address: std::net::SocketAddr,
        urls: Arc<Mutex<Vec<Url>>>,
    }

    impl TrackerHttpClient for LateLifecycleTrackerClient {
        fn get(
            &self,
            url: Url,
        ) -> impl std::future::Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let tracker_index = url
                .host_str()
                .and_then(|host| host.strip_prefix("tracker-"))
                .and_then(|host| host.strip_suffix(".example"))
                .and_then(|index| index.parse::<usize>().ok())
                .expect("test tracker host must contain its index");
            let event = url
                .query_pairs()
                .find(|(key, _)| key == "event")
                .map(|(_, value)| value.into_owned());
            let winner_index = self.winner_index;
            let peer_address = self.peer_address;
            let urls = Arc::clone(&self.urls);
            async move {
                urls.lock().unwrap().push(url);
                if event.as_deref() == Some("stopped") {
                    return Ok(b"d8:intervali60e5:peers0:e".to_vec());
                }
                if tracker_index == winner_index {
                    let std::net::IpAddr::V4(ip) = peer_address.ip() else {
                        panic!("test peer must use IPv4")
                    };
                    let mut response = b"d8:intervali60e5:peers6:".to_vec();
                    response.extend_from_slice(&ip.octets());
                    response.extend_from_slice(&peer_address.port().to_be_bytes());
                    response.push(b'e');
                    return Ok(response);
                }
                std::future::pending::<Result<Vec<u8>, Box<dyn Error>>>().await
            }
        }
    }

    async fn serve_idle_lifecycle_peer(
        listener: TcpListener,
        info_hash: [u8; 20],
        peer_id: [u8; 20],
        connected: Arc<tokio::sync::Notify>,
    ) {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = crate::peer::handshake::Handshake::read_from(&mut stream)
            .await
            .unwrap();
        assert_eq!(request.info_hash, info_hash);
        crate::peer::handshake::Handshake {
            reserved: [0; 8],
            info_hash,
            peer_id,
        }
        .write_to(&mut stream)
        .await
        .unwrap();
        PeerMessage::Bitfield { bytes: vec![0x80] }
            .write_to(&mut stream)
            .await
            .unwrap();
        connected.notify_one();
        let mut buffer = [0_u8; 64];
        while tokio::io::AsyncReadExt::read(&mut stream, &mut buffer)
            .await
            .unwrap_or(0)
            != 0
        {}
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
    async fn peer_batch_send_treats_closed_receiver_as_normal_only_during_shutdown() {
        let (batch_sender, batch_receiver) = tokio::sync::mpsc::channel(1);
        drop(batch_receiver);
        let (shutdown_sender, mut shutdown) = tokio::sync::watch::channel(false);

        let error = send_peer_batch_until_shutdown(
            &batch_sender,
            Vec::new(),
            &mut shutdown,
            "peer batch receiver was dropped",
        )
        .await
        .unwrap_err();
        assert_eq!(error, "peer batch receiver was dropped");

        shutdown_sender.send(true).unwrap();
        assert_eq!(
            send_peer_batch_until_shutdown(
                &batch_sender,
                Vec::new(),
                &mut shutdown,
                "peer batch receiver was dropped",
            )
            .await
            .unwrap(),
            PeerBatchSendStatus::Shutdown
        );
    }

    #[tokio::test]
    async fn static_reconnect_stops_when_shutdown_interrupts_full_batch_channel() {
        let peer = PeerInfo {
            peer_id: None,
            ip: "192.0.2.10".to_string(),
            port: 6881,
        };
        let (_active_sender, active_sessions) = tokio::sync::watch::channel(0_usize);
        let (batch_sender, _batch_receiver) = tokio::sync::mpsc::channel(1);
        batch_sender.send(Vec::new()).await.unwrap();
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let watcher = tokio::spawn(watch_static_peer_reconnect(
            vec![peer],
            active_sessions,
            Duration::from_millis(1),
            batch_sender,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown_receiver,
        ));
        tokio::time::sleep(Duration::from_millis(10)).await;

        shutdown_sender.send(true).unwrap();

        tokio::time::timeout(Duration::from_secs(1), watcher)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn replenishment_queries_full_connections_after_sixty_seconds_without_blocks() {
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
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingStoppedClient { urls: urls.clone() });
        let (_active_sender, active) = tokio::sync::watch::channel(20);
        let (batches, mut received) = tokio::sync::mpsc::channel(2);
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6882,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let watcher = watch_tracker_peer_replenishment_with_mode(
            &manager,
            vec![vec!["http://tracker.example/announce".into()]],
            std::collections::HashSet::new(),
            request,
            Vec::new(),
            false,
            false,
            active,
            Some(shared.clone()),
            20,
            Duration::from_secs(30),
            batches,
            None,
            shutdown,
        );
        let driver = async {
            tokio::time::sleep(Duration::from_secs(31)).await;
            assert!(urls.lock().unwrap().is_empty());
            tokio::time::timeout(Duration::from_secs(31), received.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(urls.lock().unwrap().len(), 1);
            shared.lock().await.last_download_block_at = tokio::time::Instant::now();
            tokio::time::sleep(Duration::from_secs(30)).await;
            assert_eq!(urls.lock().unwrap().len(), 1);
            stop.send_replace(true);
        };
        let (result, ()) = tokio::join!(watcher, driver);
        result.unwrap();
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
                ip: String::new(),
                port: 6881,
            }],
            ..Default::default()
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
            vec![PeerInfo {
                ip: "192.0.2.20".into(),
                port: 6882,
                peer_id: None,
            }],
            &manager,
            &PendingSleeper,
            vec![vec!["http://tracker.example/announce".to_string()]],
            std::collections::HashSet::from(["http://tracker.example/announce".to_string()]),
            Vec::new(),
            &request,
            Some("http://tracker.example/announce".to_string()),
            false,
            false,
            initial,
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
                .starts_with("invalid peer hostname:")
        );
        let queue = temp_dir.path().join(".rbittorrent").join(format!(
            "{}.peers.download-sweep.sqlite",
            hex::encode([1; 20])
        ));
        let db = rusqlite::Connection::open(queue).unwrap();
        let flags = db
            .query_row(
                "SELECT high,fixed FROM peers WHERE host='192.0.2.20' AND port=6882",
                [],
                |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)),
            )
            .unwrap();
        assert_eq!(
            flags,
            (true, true),
            "explicit peers remain fixed high even with Tracker discovery"
        );
    }

    #[tokio::test]
    async fn cached_magnet_peers_and_dht_start_before_late_tracker_race_finishes() {
        let info_hash = [0x41; 20];
        let local_peer_id = [0x42; 20];
        let temp_dir = tempfile::tempdir().unwrap();
        let file = FileItem {
            id: "cached-magnet-race".to_owned(),
            metainfo: Metainfo {
                announce: "http://tracker-1.example/announce".to_owned(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "cached.bin".to_owned(),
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
        let cached_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let cached_address = cached_listener.local_addr().unwrap();
        let dht_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let dht_address = dht_listener.local_addr().unwrap();
        let tracker_peer_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let tracker_peer_address = tracker_peer_listener.local_addr().unwrap();
        let cached_connected = Arc::new(tokio::sync::Notify::new());
        let dht_connected = Arc::new(tokio::sync::Notify::new());
        let tracker_connected = Arc::new(tokio::sync::Notify::new());
        let cached_peer = tokio::spawn(serve_idle_lifecycle_peer(
            cached_listener,
            info_hash,
            [0x43; 20],
            Arc::clone(&cached_connected),
        ));
        let dht_peer = tokio::spawn(serve_idle_lifecycle_peer(
            dht_listener,
            info_hash,
            [0x44; 20],
            Arc::clone(&dht_connected),
        ));
        let tracker_peer = tokio::spawn(serve_idle_lifecycle_peer(
            tracker_peer_listener,
            info_hash,
            [0x45; 20],
            Arc::clone(&tracker_connected),
        ));
        let initial = TrackerResponse::Success(TrackerResponseSuccessInfo {
            interval: 1,
            peers: vec![PeerInfo {
                peer_id: None,
                ip: cached_address.ip().to_string(),
                port: cached_address.port(),
            }],
            external_ip: None,
            ..Default::default()
        });
        let (dht_sender, dht_receiver) = tokio::sync::mpsc::channel(1);
        dht_sender
            .send(PeerInfo {
                peer_id: None,
                ip: dht_address.ip().to_string(),
                port: dht_address.port(),
            })
            .await
            .unwrap();
        drop(dht_sender);
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(LateLifecycleTrackerClient {
            winner_index: 58,
            peer_address: tracker_peer_address,
            urls: Arc::clone(&urls),
        });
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
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let driver_shutdown = shutdown.clone();
        let began = tokio::time::Instant::now();
        let driver = async {
            cached_connected.notified().await;
            dht_connected.notified().await;
            assert!(
                began.elapsed() < Duration::from_secs(3),
                "cached and DHT peers must not wait for the first tracker timeout"
            );
            tracker_connected.notified().await;
            assert!(began.elapsed() < Duration::from_secs(12));
            driver_shutdown.send(true).unwrap();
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
            Vec::new(),
            &manager,
            &PendingSleeper,
            (1..=64)
                .map(|index| vec![format!("http://tracker-{index}.example/announce")])
                .collect(),
            std::collections::HashSet::new(),
            Vec::new(),
            &request,
            None,
            true,
            false,
            initial,
            &inbound_listener,
            None,
            info_hash,
            local_peer_id,
            None,
            None,
            Some(dht_receiver),
            None,
            None,
            file,
            None,
            1024,
            Duration::from_secs(1),
            Duration::from_secs(60),
            2,
            4,
            Duration::from_secs(1),
            shutdown,
        );

        let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(lifecycle, driver)
        })
        .await
        .expect("cached magnet lifecycle must reach tracker 58");
        result.unwrap();
        cached_peer.await.unwrap();
        dht_peer.await.unwrap();
        tracker_peer.await.unwrap();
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
            ..Default::default()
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
            Vec::new(),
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
            false,
            false,
            initial,
            &inbound_listener,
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
        for cache_available in [true, false] {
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
            if !cache_available {
                tokio::fs::write(temp_dir.path().join(".rbittorrent"), b"not a directory")
                    .await
                    .unwrap();
            }
            let (connected, mut receiver) = tokio::sync::mpsc::channel(1);
            let session_slots = Arc::new(tokio::sync::Semaphore::new(1));
            let (_stop, shutdown) = tokio::sync::watch::channel(false);

            let connect = tokio::spawn(connect_tracker_peers(
                file_manager.clone(),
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
            ));
            let (_, remote_handshake, session) = receiver.recv().await.unwrap();
            if cache_available {
                let cached = file_manager.load_peers(info_hash).await.unwrap();
                assert!(
                    cached
                        .iter()
                        .any(|cached| cached.peer.peer_id == Some(remote_peer_id)
                            && cached.last_successful_at.is_some())
                );
            }
            let failures = connect.await.unwrap().unwrap();
            assert!(failures.is_empty());
            assert_eq!(remote_handshake.info_hash, upgraded_info_hash);
            assert!(remote_handshake.supports_dht());
            assert!(matches!(session.into_inner(), PeerTransport::Tcp(_)));
            mock_peer.await.unwrap();
        }
    }

    #[tokio::test]
    async fn outbound_batch_connector_requires_shutdown_when_all_producers_close() {
        for shutdown_requested in [false, true] {
            let temp_dir = tempfile::tempdir().unwrap();
            let file_manager = Arc::new(RuntimeDataManager::new(
                temp_dir
                    .path()
                    .join(".rbittorrent/files.json")
                    .to_string_lossy()
                    .into_owned(),
            ));
            let (batch_sender, batch_receiver) = tokio::sync::mpsc::channel(1);
            drop(batch_sender);
            let (connected, _connected_receiver) = tokio::sync::mpsc::channel(1);
            let session_slots = Arc::new(tokio::sync::Semaphore::new(1));
            let (_shutdown_sender, shutdown) = tokio::sync::watch::channel(shutdown_requested);

            let result = tokio::time::timeout(
                Duration::from_secs(1),
                connect_peer_batches(
                    file_manager,
                    OutboundPeerConnector::tcp_only(),
                    batch_receiver,
                    "127.0.0.1:0".parse().unwrap(),
                    [1; 20],
                    None,
                    [2; 20],
                    None,
                    None,
                    false,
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
                ),
            )
            .await
            .unwrap();

            if shutdown_requested {
                assert!(result.unwrap().is_empty());
            } else {
                assert_eq!(
                    result.unwrap_err(),
                    "outbound peer batch producers closed before shutdown"
                );
            }
        }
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
            ip: String::new(),
            port: 6881,
        };
        let (batch_sender, batch_receiver) = tokio::sync::mpsc::channel(2);
        batch_sender.send(vec![peer.clone()]).await.unwrap();
        batch_sender.send(vec![peer]).await.unwrap();
        let (connected, _receiver) = tokio::sync::mpsc::channel(1);
        let session_slots = Arc::new(tokio::sync::Semaphore::new(1));
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);

        let connector = connect_peer_batches(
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
        );
        let shutdown_after_batches = async {
            while batch_sender.capacity() != batch_sender.max_capacity() {
                tokio::task::yield_now().await;
            }
            shutdown_sender.send(true).unwrap();
        };
        let (failures, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(connector, shutdown_after_batches)
        })
        .await
        .unwrap();
        let failures = failures.unwrap();

        assert_eq!(failures.len(), 1);
        assert!(failures[0].error.starts_with("invalid peer hostname:"));
    }

    #[tokio::test]
    async fn outbound_batch_connector_resumes_saved_candidate_and_retries_without_new_batch() {
        let temp_dir = tempfile::tempdir().unwrap();
        let files = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join("files.json")
                .to_string_lossy()
                .into_owned(),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (batches, receiver) = tokio::sync::mpsc::channel(1);
        batches
            .send(vec![PeerInfo {
                peer_id: None,
                ip: address.ip().to_string(),
                port: address.port(),
            }])
            .await
            .unwrap();
        let (connected, _sessions) = tokio::sync::mpsc::channel(1);
        // A stopped connector must persist queued discovery without dialing it.
        let (_stopped, already_stopped) = tokio::sync::watch::channel(true);
        connect_peer_batches(
            Arc::clone(&files),
            OutboundPeerConnector::tcp_only(),
            receiver,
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
            connected.clone(),
            Arc::new(tokio::sync::Semaphore::new(1)),
            std::collections::HashSet::new(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            already_stopped,
        )
        .await
        .unwrap();
        // No rediscovery on restart: the endpoint must come exclusively from the saved queue.
        let (_batches, receiver) = tokio::sync::mpsc::channel(1);
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let connector = connect_peer_batches(
            files,
            OutboundPeerConnector::tcp_only(),
            receiver,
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
            Arc::new(tokio::sync::Semaphore::new(1)),
            std::collections::HashSet::new(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown,
        );
        let peer_flow = async {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream); // The first handshake fails before any session is delivered.
            assert!(
                tokio::time::timeout(Duration::from_secs(1), listener.accept())
                    .await
                    .is_err()
            );
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(31)).await;
            tokio::time::resume();
            let (stream, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
                .await
                .unwrap()
                .unwrap();
            drop(stream);
            stop.send_replace(true);
        };
        let (result, ()) = tokio::join!(connector, peer_flow);
        assert!(result.is_ok());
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
            ip: String::new(),
            port: 6881,
        };
        let pex_peer = PeerInfo {
            peer_id: None,
            ip: "\0".to_string(),
            port: 6882,
        };
        let (batch_sender, batch_receiver) = tokio::sync::mpsc::channel(4);
        batch_sender.send(vec![static_peer.clone()]).await.unwrap();
        batch_sender.send(vec![pex_peer.clone()]).await.unwrap();
        batch_sender.send(vec![static_peer.clone()]).await.unwrap();
        batch_sender.send(vec![pex_peer]).await.unwrap();
        let (connected, _receiver) = tokio::sync::mpsc::channel(1);
        let session_slots = Arc::new(tokio::sync::Semaphore::new(1));
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);

        let connector = connect_peer_batches(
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
        );
        let shutdown_after_batches = async {
            while batch_sender.capacity() != batch_sender.max_capacity() {
                tokio::task::yield_now().await;
            }
            shutdown_sender.send(true).unwrap();
        };
        let (failures, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(connector, shutdown_after_batches)
        })
        .await
        .unwrap();
        let failures = failures.unwrap();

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
                .filter(|failure| failure.peer.ip == "\0")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn outbound_batch_connector_resolves_hostname_and_drains_later_batches() {
        let info_hash = [1; 20];
        let local_peer_id = [2; 20];
        let remote_peer_id = [3; 20];
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let peer_address = listener.local_addr().unwrap();
        let release_peer = Arc::new(tokio::sync::Notify::new());
        let peer_release = Arc::clone(&release_peer);
        let mock_peer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let local_handshake = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(local_handshake.info_hash, info_hash);
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: remote_peer_id,
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            peer_release.notified().await;
        });
        let temp_dir = tempfile::tempdir().unwrap();
        let file_manager = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));
        let (batch_sender, batch_receiver) = tokio::sync::mpsc::channel(1);
        batch_sender
            .send(vec![
                PeerInfo {
                    peer_id: Some(remote_peer_id),
                    ip: "localhost".to_string(),
                    port: peer_address.port(),
                },
                PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.10".to_string(),
                    port: 6881,
                },
            ])
            .await
            .unwrap();
        let (connected, mut connected_receiver) = tokio::sync::mpsc::channel(1);
        let session_slots = Arc::new(tokio::sync::Semaphore::new(1));
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
        let connecting = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let connector = tokio::spawn(connect_peer_batches(
            file_manager,
            OutboundPeerConnector::tcp_only(),
            batch_receiver,
            "127.0.0.1:0".parse().unwrap(),
            info_hash,
            None,
            local_peer_id,
            None,
            None,
            false,
            false,
            None,
            VerifiedPiecesSource::Snapshot(Vec::new()),
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            1,
            connected,
            Arc::clone(&session_slots),
            std::collections::HashSet::new(),
            Arc::clone(&connecting),
            shutdown,
        ));
        let (address, _handshake, held_session) =
            tokio::time::timeout(Duration::from_secs(1), connected_receiver.recv())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(address, peer_address);
        assert_eq!(session_slots.available_permits(), 0);
        assert!(connecting.load(std::sync::atomic::Ordering::Acquire));

        batch_sender
            .send(vec![PeerInfo {
                peer_id: None,
                ip: "192.0.2.20".to_string(),
                port: 6882,
            }])
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(1),
            batch_sender.send(vec![PeerInfo {
                peer_id: None,
                ip: "192.0.2.30".to_string(),
                port: 6883,
            }]),
        )
        .await
        .expect("connector must keep draining peer batches while all session slots are held")
        .unwrap();

        shutdown_sender.send(true).unwrap();
        drop(held_session);
        release_peer.notify_one();
        tokio::time::timeout(Duration::from_secs(1), connector)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        mock_peer.await.unwrap();
        assert!(!connecting.load(std::sync::atomic::Ordering::Acquire));
    }

    #[tokio::test]
    async fn outbound_batch_connector_clears_connecting_flag_when_cancelled() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_manager = Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));
        let (batch_sender, batch_receiver) = tokio::sync::mpsc::channel(1);
        batch_sender
            .send(vec![PeerInfo {
                peer_id: None,
                ip: "192.0.2.10".to_string(),
                port: 6881,
            }])
            .await
            .unwrap();
        let (connected, _connected_receiver) = tokio::sync::mpsc::channel(1);
        let session_slots = Arc::new(tokio::sync::Semaphore::new(0));
        let (_shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
        let connecting = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let connector = tokio::spawn(connect_peer_batches(
            file_manager,
            OutboundPeerConnector::tcp_only(),
            batch_receiver,
            "127.0.0.1:0".parse().unwrap(),
            [1; 20],
            None,
            [2; 20],
            None,
            None,
            false,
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
            Arc::clone(&connecting),
            shutdown,
        ));
        tokio::time::timeout(Duration::from_secs(1), async {
            while !connecting.load(std::sync::atomic::Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        connector.abort();
        assert!(connector.await.unwrap_err().is_cancelled());
        assert!(!connecting.load(std::sync::atomic::Ordering::Acquire));
    }

    #[test]
    fn outbound_batch_failures_are_retained_without_error_level_shutdown_logging() {
        let failure = OutboundPeerFailure {
            peer: PeerInfo {
                peer_id: None,
                ip: "192.0.2.1".to_string(),
                port: 6881,
            },
            error: "early eof".to_string(),
        };
        let mut failures = Vec::new();
        let mut failure_indices = std::collections::HashMap::new();

        record_outbound_batch_failures(&mut failures, &mut failure_indices, vec![failure], true);

        assert_eq!(failures.len(), 1);
        assert_eq!(failure_indices.len(), 1);

        record_outbound_batch_failures(
            &mut failures,
            &mut failure_indices,
            vec![OutboundPeerFailure {
                peer: PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.2".to_string(),
                    port: 6882,
                },
                error: "connection refused".to_string(),
            }],
            false,
        );

        assert_eq!(failures.len(), 2);
        assert_eq!(failure_indices.len(), 2);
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

        let (result, reducer_result, ()) = tokio::join!(watcher, reducer, driver);

        result.unwrap();
        reducer_result.unwrap();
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

    #[tokio::test(start_paused = true)]
    async fn tracker_replenishment_retries_after_temporary_tracker_failure() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let manager = TrackerManager::with_client(FailOnceTrackerClient {
            calls: Arc::clone(&calls),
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
            Duration::from_secs(30),
            batch_sender,
            None,
            shutdown_receiver,
        );
        let driver = async {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(125), batch_receiver.recv())
                    .await
                    .unwrap(),
                Some(Vec::new())
            );
            shutdown_sender.send(true).unwrap();
        };

        let (result, ()) = tokio::join!(watcher, driver);

        result.unwrap();
        assert!(calls.load(std::sync::atomic::Ordering::SeqCst) >= 2);
    }

    #[tokio::test]
    async fn tracker_replenishment_cancels_in_flight_request_on_shutdown() {
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let manager = TrackerManager::with_client(GatedTrackerClient {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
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
        let (batch_sender, batch_receiver) = tokio::sync::mpsc::channel(1);
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let watcher = watch_tracker_peer_replenishment(
            &manager,
            vec![vec![tracker_url.clone()]],
            std::collections::HashSet::from([tracker_url]),
            request,
            Vec::new(),
            active_receiver,
            2,
            Duration::from_millis(1),
            batch_sender,
            None,
            shutdown_receiver,
        );
        let driver = async {
            started.notified().await;
            shutdown_sender.send(true).unwrap();
            drop(batch_receiver);
            release.notify_waiters();
        };

        let (result, ()) = tokio::join!(watcher, driver);

        result.unwrap();
    }

    #[tokio::test]
    async fn tracker_replenishment_reports_closed_receiver_without_shutdown() {
        let manager = TrackerManager::with_client(RecordingStoppedClient {
            urls: Arc::new(Mutex::new(Vec::new())),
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
        let (batch_sender, batch_receiver) = tokio::sync::mpsc::channel(1);
        drop(batch_receiver);
        let (_shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);

        let error = watch_tracker_peer_replenishment(
            &manager,
            vec![vec![tracker_url.clone()]],
            std::collections::HashSet::from([tracker_url]),
            request,
            Vec::new(),
            active_receiver,
            2,
            Duration::from_millis(1),
            batch_sender,
            None,
            shutdown_receiver,
        )
        .await
        .unwrap_err();

        assert_eq!(error.to_string(), "outbound peer batch receiver is closed");
    }

    #[tokio::test]
    async fn periodic_tracker_failure_degrades_until_shutdown() {
        let fallback = TrackerResponse::Success(TrackerResponseSuccessInfo {
            interval: 30,
            peers: Vec::new(),
            external_ip: None,
            ..Default::default()
        });
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let supervised = supervise_periodic_tracker(
            async { Err::<TrackerResponse, _>("temporary tracker failure") },
            fallback,
            shutdown_receiver,
            Duration::from_millis(10),
        );
        tokio::pin!(supervised);

        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut supervised)
                .await
                .is_err()
        );
        shutdown_sender.send(true).unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), &mut supervised)
                .await
                .unwrap(),
            TrackerResponse::Success(_)
        ));
    }

    #[tokio::test]
    async fn periodic_tracker_shutdown_grace_bounds_pending_cleanup() {
        let fallback = TrackerResponse::Success(TrackerResponseSuccessInfo {
            interval: 30,
            peers: Vec::new(),
            external_ip: None,
            ..Default::default()
        });
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let supervised = supervise_periodic_tracker(
            std::future::pending::<Result<TrackerResponse, &'static str>>(),
            fallback,
            shutdown_receiver,
            Duration::from_millis(10),
        );
        tokio::pin!(supervised);
        shutdown_sender.send(true).unwrap();

        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), &mut supervised)
                .await
                .unwrap(),
            TrackerResponse::Success(_)
        ));
    }

    #[tokio::test]
    async fn tex_candidate_failure_degrades_without_terminating_watcher() {
        let temp_dir = tempfile::tempdir().unwrap();
        let candidate = "http://tracker.example/private/announce?passkey=secret".to_string();
        let file = FileItem {
            id: "tex-failure".to_string(),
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
        let mut state = SharedDownloadState::new(file);
        state.configure_tex_trackers(false, std::iter::empty());
        state.receive_tex(
            1,
            TexMessage {
                added: vec![candidate],
            },
        );
        let shared = Arc::new(tokio::sync::Mutex::new(state));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let manager = TrackerManager::with_client(FailOnceTrackerClient {
            calls: Arc::clone(&calls),
        });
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
        let (batch_sender, _batch_receiver) = tokio::sync::mpsc::channel(1);
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let watcher = watch_tex_tracker_candidates(
            &manager,
            shared,
            request,
            batch_sender,
            shutdown_receiver,
        );
        tokio::pin!(watcher);

        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut watcher)
                .await
                .is_err()
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        shutdown_sender.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(1), &mut watcher)
            .await
            .unwrap()
            .unwrap();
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
            Arc::clone(&file_manager),
            OutboundPeerConnector::tcp_only(),
            vec![PeerInfo {
                peer_id: None,
                ip: String::new(),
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
            file.clone(),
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
                .starts_with("invalid peer hostname:")
        );
        // Storage errors must stop the peer service instead of silently losing its connector.
        let queue = file_manager
            .peers_path([1; 20])
            .with_extension("download-sweep.sqlite");
        std::fs::remove_file(&queue).unwrap();
        std::fs::create_dir(&queue).unwrap();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            run_static_peer_lifecycle(
                file_manager,
                OutboundPeerConnector::tcp_only(),
                Vec::new(),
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
            ),
        )
        .await
        .expect("queue error must wake the peer service");
        let error = match result {
            Ok(_) => panic!("invalid queue must fail"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("regular file"), "{error}");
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
            // A handshake alone no longer means the session was delivered:
            // wait for a scheduler response after the cache-save attempt.
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut stream)
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if PeerMessage::read_from(&mut stream, 1024).await.unwrap()
                        == PeerMessage::Interested
                    {
                        break;
                    }
                }
            })
            .await
            .expect("introduced peer was not admitted to the downloader");
            introduced_connected.notify_one();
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
            Duration::from_secs(5),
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

#[cfg(test)]
#[path = "lifecycle/public_discovery_tests.rs"]
mod public_discovery_tests;
