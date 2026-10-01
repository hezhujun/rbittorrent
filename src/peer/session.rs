use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::error::Error;
use std::future::Future;
use std::io::Write;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;
use tracing::Instrument;

use crate::encryption::accept_mse;
use crate::file_manager::{FileItem, FileManager, RuntimeDataManager, V2FileItem, V2FileManager};
use crate::metainfo::{
    Metainfo, MetainfoV2, MetainfoV2Skeleton, V2_LEAF_BLOCK_LENGTH,
    verify_v2_piece_layer_hash_block,
};
use crate::peer::block::BLOCK_LENGTH;
use crate::peer::download::PieceDownloadPlan;
use crate::peer::extension::{EXTENDED_HANDSHAKE_ID, ExtendedHandshake};
use crate::peer::fast::generate_allowed_fast_set;
use crate::peer::handshake::{HANDSHAKE_LENGTH, Handshake};
use crate::peer::message::{PeerHashRequest, PeerMessage, PeerMessageReadError};
use crate::peer::metadata::{
    MetadataCollector, MetadataInfoHash, MetadataMessage, MetadataRequestPlan,
    UT_METADATA_EXTENSION_ID,
};
use crate::peer::partial_store::{PartialPieceStore, restore_partial};
use crate::peer::pex::{
    PEX_FLAG_OUTGOING, PexEventQueue, PexMessage, PexPeerEvent, UT_PEX_EXTENSION_ID,
};
use crate::peer::piece_availability::{
    PeerPieceAvailability, PieceAvailabilityCounts, PieceClaims, encode_bitfield,
};
use crate::peer::piece_commit::{self, PieceCommitLocks};
use crate::peer::snub::PeerSnubTracker;
use crate::peer::state::PeerState;
use crate::peer::super_seed::SuperSeedRegistry;
use crate::peer::tex::{LT_TEX_EXTENSION_ID, TexMessage, TexTrackerState, tracker_list_hash};
use crate::peer::transfer_rate::TransferRateSampler;
use crate::peer::transport::{OutboundPeerConnector, PeerTransport};
pub use crate::peer::upload::piece_response_for_request;
use crate::peer::upload::{UploadAdmission, UploadFile, upload_admission};
use crate::peer::upload_slots::{UploadSlotMode, UploadSlotRegistry};
use crate::tracker::request_param::TrackerTransferStats;
use crate::tracker::response::PeerInfo;

pub struct RoutedInboundPeer {
    pub stream: PeerTransport,
    pub remote_address: SocketAddr,
    pub handshake: Handshake,
}

#[derive(Clone, Default)]
pub struct InboundPeerRouter {
    routes: std::sync::Arc<RwLock<HashMap<[u8; 20], tokio::sync::mpsc::Sender<RoutedInboundPeer>>>>,
}

impl InboundPeerRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(
        &self,
        info_hash: [u8; 20],
        capacity: usize,
    ) -> Result<tokio::sync::mpsc::Receiver<RoutedInboundPeer>, String> {
        if capacity == 0 {
            return Err("inbound peer route capacity must be positive".to_string());
        }
        let mut routes = self.routes.write().await;
        if routes.contains_key(&info_hash) {
            return Err("inbound peer route is already registered".to_string());
        }
        let (sender, receiver) = tokio::sync::mpsc::channel(capacity);
        routes.insert(info_hash, sender);
        Ok(receiver)
    }

    pub async fn unregister(&self, info_hash: &[u8; 20]) -> bool {
        self.routes.write().await.remove(info_hash).is_some()
    }

    pub async fn route(&self, peer: RoutedInboundPeer) -> Result<(), String> {
        let sender = self
            .routes
            .read()
            .await
            .get(&peer.handshake.info_hash)
            .cloned();
        let Some(sender) = sender else {
            return Err("peer handshake info hash has no active torrent route".to_string());
        };
        sender
            .send(peer)
            .await
            .map_err(|_| "inbound peer route receiver is closed".to_string())
    }

    pub async fn registered_info_hashes(&self) -> Vec<[u8; 20]> {
        self.routes.read().await.keys().copied().collect()
    }
}

pub async fn route_inbound_peer_by_handshake<S>(
    stream: S,
    remote_address: SocketAddr,
    router: &InboundPeerRouter,
    handshake_timeout: Duration,
) -> Result<(), Box<dyn Error>>
where
    S: Into<PeerTransport>,
{
    let mut stream = stream.into();
    let handshake = read_handshake_with_timeout(&mut stream, handshake_timeout).await?;
    router
        .route(RoutedInboundPeer {
            stream,
            remote_address,
            handshake,
        })
        .await
        .map_err(Into::into)
}

async fn route_inbound_tcp_peer(
    stream: TcpStream,
    remote_address: SocketAddr,
    router: &InboundPeerRouter,
    handshake_timeout: Duration,
) -> Result<(), Box<dyn Error>> {
    let plaintext = tokio::time::timeout(handshake_timeout, detect_plaintext_handshake(&stream))
        .await
        .map_err(|_| "inbound peer protocol detection timed out")??;
    if plaintext {
        return route_inbound_peer_by_handshake(stream, remote_address, router, handshake_timeout)
            .await;
    }
    let info_hashes = router.registered_info_hashes().await;
    let (matched_info_hash, mut stream) =
        tokio::time::timeout(handshake_timeout, accept_mse(stream, &info_hashes))
            .await
            .map_err(|_| "inbound MSE handshake timed out")??;
    let handshake = read_handshake_with_timeout(&mut stream, handshake_timeout).await?;
    if handshake.info_hash != matched_info_hash {
        return Err("MSE SKEY does not match the encrypted BitTorrent handshake".into());
    }
    router
        .route(RoutedInboundPeer {
            stream: PeerTransport::MseTcp(Box::new(stream)),
            remote_address,
            handshake,
        })
        .await
        .map_err(Into::into)
}

async fn detect_plaintext_handshake(stream: &TcpStream) -> Result<bool, Box<dyn Error>> {
    let mut encoded = [0; HANDSHAKE_LENGTH];
    loop {
        let length = stream.peek(&mut encoded).await?;
        if length == 0 {
            return Err("inbound peer closed before protocol detection".into());
        }
        if encoded[0] != crate::peer::handshake::PROTOCOL_NAME.len() as u8 {
            return Ok(false);
        }
        if length == HANDSHAKE_LENGTH {
            return Ok(Handshake::decode(&encoded).is_ok());
        }
        tokio::task::yield_now().await;
    }
}

struct SharedPeerListenerInner {
    listener: std::sync::Arc<TcpListener>,
    router: InboundPeerRouter,
    handshake_timeout: Duration,
    shutdown: tokio::sync::watch::Sender<bool>,
}

impl Drop for SharedPeerListenerInner {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
    }
}

#[derive(Clone)]
pub struct SharedPeerListener {
    inner: std::sync::Arc<SharedPeerListenerInner>,
}

impl SharedPeerListener {
    pub async fn bind(
        ip: IpAddr,
        candidate_ports: &[u16],
        handshake_timeout: Duration,
    ) -> std::io::Result<Self> {
        let listener = bind_peer_listener(ip, candidate_ports).await?;
        Ok(Self::from_listener(listener, handshake_timeout))
    }

    pub(crate) fn from_listener(listener: TcpListener, handshake_timeout: Duration) -> Self {
        let listener = std::sync::Arc::new(listener);
        let router = InboundPeerRouter::new();
        let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
        tokio::spawn(run_shared_peer_listener(
            std::sync::Arc::clone(&listener),
            router.clone(),
            handshake_timeout,
            shutdown_receiver,
        ));
        Self {
            inner: std::sync::Arc::new(SharedPeerListenerInner {
                listener,
                router,
                handshake_timeout,
                shutdown,
            }),
        }
    }

    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.inner.listener.local_addr()
    }

    pub fn listener(&self) -> &TcpListener {
        &self.inner.listener
    }

    pub fn router(&self) -> InboundPeerRouter {
        self.inner.router.clone()
    }

    pub fn handshake_timeout(&self) -> Duration {
        self.inner.handshake_timeout
    }

    pub async fn register(
        &self,
        info_hash: [u8; 20],
        capacity: usize,
    ) -> Result<tokio::sync::mpsc::Receiver<RoutedInboundPeer>, String> {
        self.inner.router.register(info_hash, capacity).await
    }

    pub async fn unregister(&self, info_hash: &[u8; 20]) -> bool {
        self.inner.router.unregister(info_hash).await
    }
}

async fn run_shared_peer_listener(
    listener: std::sync::Arc<TcpListener>,
    router: InboundPeerRouter,
    handshake_timeout: Duration,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        let accepted = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
                continue;
            }
            accepted = listener.accept() => accepted,
        };
        let (stream, remote_address) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                tracing::warn!(%error, "shared peer listener accept failed");
                continue;
            }
        };
        let router = router.clone();
        tokio::spawn(async move {
            if let Err(error) =
                route_inbound_tcp_peer(stream, remote_address, &router, handshake_timeout).await
            {
                tracing::warn!(peer = %remote_address, %error, "shared inbound peer routing failed");
            }
        });
    }
}

#[derive(Debug, Default)]
pub struct PendingUploadRequests {
    requests: VecDeque<PeerMessage>,
}

impl PendingUploadRequests {
    pub fn apply_message(
        &mut self,
        state: &PeerState,
        message: &PeerMessage,
    ) -> Result<(), Box<dyn Error>> {
        match message {
            PeerMessage::Request { length, .. } => {
                if *length == 0 {
                    return Err("request block length must be positive".into());
                }
                if *length > BLOCK_LENGTH {
                    return Err("request block length exceeds 16 KiB".into());
                }
                if !state.am_choking {
                    self.requests.push_back(message.clone());
                }
                Ok(())
            }
            PeerMessage::Cancel {
                piece_index,
                begin,
                length,
            } => {
                let position = self.requests.iter().position(|request| {
                    matches!(
                        request,
                        PeerMessage::Request {
                            piece_index: request_piece_index,
                            begin: request_begin,
                            length: request_length,
                        } if request_piece_index == piece_index
                            && request_begin == begin
                            && request_length == length
                    )
                });
                if let Some(position) = position {
                    self.requests.remove(position);
                }
                Ok(())
            }
            _ => Err("expected request or cancel message".into()),
        }
    }

    pub fn pop_next(&mut self) -> Option<PeerMessage> {
        self.requests.pop_front()
    }

    pub fn len(&self) -> usize {
        self.requests.len()
    }

    pub fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }

    pub fn clear(&mut self) {
        self.requests.clear();
    }

    fn drain(&mut self) -> impl Iterator<Item = PeerMessage> + '_ {
        self.requests.drain(..)
    }
}

fn reject_for_request(message: &PeerMessage) -> Option<PeerMessage> {
    match message {
        PeerMessage::Request {
            piece_index,
            begin,
            length,
        }
        | PeerMessage::Cancel {
            piece_index,
            begin,
            length,
        } => Some(PeerMessage::RejectRequest {
            piece_index: *piece_index,
            begin: *begin,
            length: *length,
        }),
        _ => None,
    }
}

struct PeerSupplyCache {
    manager: std::sync::Arc<RuntimeDataManager>,
    info_hash: [u8; 20],
    peer: PeerInfo,
}

/// Inventory is sampled for each accepted connection, never for the listener lifetime.
pub enum PeerInventory<'a> {
    Snapshot(&'a [bool]),
    Shared(&'a tokio::sync::Mutex<SharedDownloadState>),
}

impl<'a> From<&'a [bool]> for PeerInventory<'a> {
    fn from(pieces: &'a [bool]) -> Self {
        Self::Snapshot(pieces)
    }
}
impl<'a> From<&'a Vec<bool>> for PeerInventory<'a> {
    fn from(pieces: &'a Vec<bool>) -> Self {
        Self::Snapshot(pieces)
    }
}
impl<'a, const N: usize> From<&'a [bool; N]> for PeerInventory<'a> {
    fn from(pieces: &'a [bool; N]) -> Self {
        Self::Snapshot(pieces)
    }
}
impl<'a> From<&'a tokio::sync::Mutex<SharedDownloadState>> for PeerInventory<'a> {
    fn from(shared: &'a tokio::sync::Mutex<SharedDownloadState>) -> Self {
        Self::Shared(shared)
    }
}
impl PeerInventory<'_> {
    async fn snapshot(&self) -> Vec<bool> {
        match self {
            Self::Snapshot(pieces) => pieces.to_vec(),
            Self::Shared(shared) => shared.lock().await.advertised_pieces(),
        }
    }
}

pub struct PeerSession<S> {
    pipeline_hash: Option<[u8; 20]>,
    stream: S,
    telemetry: std::sync::Arc<std::sync::Mutex<super::telemetry::PeerTelemetry>>,
    admission_permit: Option<tokio::sync::OwnedSemaphorePermit>,
    endpoint_lease: Option<std::sync::Arc<crate::peer::candidates::PeerAttempt>>,
    supply_cache: Option<PeerSupplyCache>,
    invalid_piece: bool,
    tracker_generation: Option<u64>,
    pub state: PeerState,
    pending_uploads: PendingUploadRequests,
    announced_pieces: Vec<bool>,
    active_download: Option<PieceDownloadPlan>,
    held_claims: HashSet<u32>,
    accepted_payload_bytes: u64,
    committed_payload_bytes: u64,
    payload_wait_us: u64,
    payload_io_us: u64,
    checkpoint_wait_us: u64,
    wait_stage: &'static str,
    prefetched_download: Option<PieceDownloadPlan>,
    completed_piece: Option<(u32, Vec<u8>, u64)>,
    snub_tracker: PeerSnubTracker,
    accepted_piece_block: bool,
    last_download_progress_at: tokio::time::Instant,
    rejected_retry_at: Option<tokio::time::Instant>,
    local_allowed_fast: HashSet<u32>,
    remote_allowed_fast: HashSet<u32>,
    outstanding_fast_requests: HashSet<(u32, u32, u32)>,
    queued_download_requests: VecDeque<PeerMessage>,
    sent_download_requests: std::collections::BTreeMap<(u32, u32, u32), tokio::time::Instant>,
    remote_request_limit: usize,
    request_window: crate::peer::request_window::DownloadRequestWindow,
    super_seed_piece: Option<u32>,
    super_seed_enabled: bool,
    suggested_pieces: VecDeque<u32>,
    peer_piece_availability: Option<PeerPieceAvailability>,
    initial_bitfield: Option<Vec<u8>>,
    deferred_fast_availability: Option<bool>,
    defer_piece_availability: bool,
    fast_extension_enabled: bool,
    received_initial_availability: bool,
    remote_extensions: BTreeMap<Vec<u8>, u8>,
    remote_metadata_size: Option<u64>,
    remote_listen_port: Option<u16>,
    remote_tracker_hash: Option<[u8; 20]>,
    received_dht_ports: VecDeque<u16>,
    is_outbound: bool,
    received_pex_messages: VecDeque<PexMessage>,
    has_received_pex: bool,
    conflicting_pex_count: u8,
    pending_pex_observation: bool,
    accepted_pex_ips: HashSet<IpAddr>,
    last_pex_sent_at: Option<tokio::time::Instant>,
    received_tex_messages: VecDeque<TexMessage>,
    announced_tex_trackers: BTreeSet<String>,
    last_tex_sent_at: Option<tokio::time::Instant>,
    tex_advertised: bool,
    local_advertisement: ExtendedHandshake,
    local_advertised_port: Option<u16>,
    local_tracker_hash: Option<[u8; 20]>,
    local_upload_only: bool,
    received_peer_message: bool,
    sent_peer_message: bool,
    receive_buffer: Vec<u8>,
    receive_deadline: Option<tokio::time::Instant>,
    max_message_length: usize,
    message_timeout: Duration,
}

const STANDARD_PIECE_FRAME_LENGTH: usize = 4 + 9 + BLOCK_LENGTH as usize;
const REGULAR_UPLOAD_SLOT_COUNT: usize = 4;
const UPLOAD_SLOT_RESELECT_INTERVAL: Duration = Duration::from_secs(10);
const PEER_SNUB_TIMEOUT: Duration = Duration::from_secs(60);
const PEER_SNUB_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_ALLOWED_FAST_COUNT: usize = 10;

fn upload_slot_mode(left: u64) -> UploadSlotMode {
    if left == 0 {
        UploadSlotMode::Seeding
    } else {
        UploadSlotMode::Downloading
    }
}

fn new_upload_slot_registry(left: u64) -> UploadSlotRegistry {
    let mut registry = UploadSlotRegistry::new(REGULAR_UPLOAD_SLOT_COUNT)
        .expect("the default upload slot count is positive");
    registry.set_mode(upload_slot_mode(left));
    registry
}

#[derive(Debug, Default, Eq, PartialEq)]
pub struct PeerSessionStats {
    pub received_messages: u64,
    pub downloaded_pieces: u64,
    pub uploaded_blocks: u64,
}

#[derive(Default)]
struct PartialPieceCache {
    pieces: BTreeMap<u32, PieceDownloadPlan>,
    store: Option<PartialPieceStore>,
    shutdown: Option<tokio::sync::watch::Receiver<bool>>,
    persistence_error: Option<String>,
}

impl PartialPieceCache {
    fn insert(&mut self, plan: PieceDownloadPlan) {
        const MAX_BYTES: u64 = 32 * 1024 * 1024;
        let draining = self.store.is_some()
            && self
                .shutdown
                .as_ref()
                .is_some_and(|shutdown| *shutdown.borrow());
        if plan.received_bytes() == 0
            || plan.received_bytes() >= u64::from(plan.piece_length)
            || (!draining && u64::from(plan.piece_length) > MAX_BYTES)
        {
            return;
        }
        if self
            .pieces
            .get(&plan.piece_index)
            .is_some_and(|old| old.received_bytes() >= plan.received_bytes())
        {
            return;
        }
        self.pieces.remove(&plan.piece_index);
        while !draining
            && (self.pieces.len() >= 64
                || self
                    .pieces
                    .values()
                    .map(|p| u64::from(p.piece_length))
                    .sum::<u64>()
                    + u64::from(plan.piece_length)
                    > MAX_BYTES)
        {
            self.pieces.pop_first();
        }
        self.pieces.insert(plan.piece_index, plan);
    }
    fn resume(&mut self, fresh: PieceDownloadPlan) -> PieceDownloadPlan {
        match self.pieces.remove(&fresh.piece_index) {
            Some(old)
                if old.piece_length == fresh.piece_length
                    && old.expected_hash == fresh.expected_hash =>
            {
                old
            }
            _ => fresh,
        }
    }
}

async fn persist_partial_cache(cache: PartialPieceCache) -> Result<(), String> {
    let Some(store) = cache.store else {
        return Ok(());
    };
    let mut failure = None;
    for plan in cache.pieces.into_values() {
        if let Err(error) = store.save(&plan).await {
            let error = error.to_string();
            tracing::error!(piece_index = plan.piece_index, %error, "failed to persist partial piece");
            failure.get_or_insert(error);
        }
    }
    failure.map_or(Ok(()), |error| {
        Err(format!("partial piece persistence failed: {error}"))
    })
}

pub struct SharedDownloadState {
    pub file_manager: FileManager,
    pub claims: PieceClaims,
    piece_availability: PieceAvailabilityCounts,
    next_availability_id: u64,
    completed_pieces: tokio::sync::broadcast::Sender<u32>,
    hybrid_v2_metainfo: Option<std::sync::Arc<MetainfoV2>>,
    hybrid_v2_wire_info_hash: Option<[u8; 20]>,
    verified_metadata: Option<std::sync::Arc<[u8]>>,
    runtime_data_manager: Option<std::sync::Arc<RuntimeDataManager>>,
    transfer_stats: Option<tokio::sync::watch::Sender<TrackerTransferStats>>,
    active_sessions: Option<tokio::sync::watch::Receiver<usize>>,
    active_peers: BTreeMap<u64, super::telemetry::ActivePeer>,
    transfer_rates: TransferRateSampler,
    pub(crate) discovery_telemetry: crate::tracker::tracker_manager::TrackerTelemetry,
    piece_commit_lock: std::sync::Arc<PieceCommitLocks>,
    partial_downloads: PartialPieceCache,
    pub(crate) last_download_block_at: tokio::time::Instant,
    upload_slots: UploadSlotRegistry,
    super_seed: Option<SuperSeedRegistry>,
    tex_trackers: Option<TexTrackerState>,
}

pub struct SharedV2DownloadState {
    pub file_manager: V2FileManager,
    pub claims: PieceClaims,
    piece_availability: PieceAvailabilityCounts,
    next_availability_id: u64,
    completed_pieces: tokio::sync::broadcast::Sender<u32>,
    upload_slots: UploadSlotRegistry,
    super_seed: Option<SuperSeedRegistry>,
    tex_trackers: Option<TexTrackerState>,
    active_sessions: Option<tokio::sync::watch::Receiver<usize>>,
    active_peers: BTreeMap<u64, super::telemetry::ActivePeer>,
    transfer_rates: TransferRateSampler,
    pub(crate) discovery_telemetry: crate::tracker::tracker_manager::TrackerTelemetry,
    piece_commit_lock: std::sync::Arc<PieceCommitLocks>,
    partial_downloads: PartialPieceCache,
    pub(crate) last_download_block_at: tokio::time::Instant,
    pub(crate) tracker_generation: u64,
    pub(crate) candidate_batches: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
}

#[derive(Debug)]
pub struct PeerSessionTaskResult {
    pub remote_address: SocketAddr,
    pub remote_peer_id: [u8; 20],
    pub result: Result<PeerSessionStats, String>,
}

pub struct PeerServiceResult {
    pub accepted_count: u64,
    pub sessions: Vec<PeerSessionTaskResult>,
    pub shared: std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>,
}

#[derive(Debug, PartialEq)]
struct DownloadProgress {
    percent: f64,
    downloaded: u64,
    uploaded: u64,
    total_size: u64,
    verified_pieces: usize,
    total_pieces: usize,
    download_bytes_per_second: u64,
    upload_bytes_per_second: u64,
    eta_seconds: Option<u64>,
}

#[derive(Default)]
struct DownloadProgressSampler {
    previous_downloaded: Option<u64>,
    previous_uploaded: Option<u64>,
}

impl DownloadProgressSampler {
    fn sample(&mut self, file: &FileItem) -> DownloadProgress {
        let current_downloaded = file.selected_verified_bytes();
        let current_uploaded = file.uploaded;
        let progress = DownloadProgress::from_file(
            file,
            self.previous_downloaded.unwrap_or(current_downloaded),
            self.previous_uploaded.unwrap_or(current_uploaded),
        );
        self.previous_downloaded = Some(progress.downloaded);
        self.previous_uploaded = Some(progress.uploaded);
        progress
    }
}

async fn send_pex_peer_batch_until_shutdown(
    peer_batches: &tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    peers: Vec<PeerInfo>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<bool, String> {
    loop {
        if *shutdown.borrow() {
            return Ok(false);
        }
        let permit = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(false);
                }
                continue;
            }
            permit = peer_batches.reserve() => permit,
        };
        match permit {
            Ok(permit) => {
                if *shutdown.borrow() {
                    return Ok(false);
                }
                permit.send(peers);
                return Ok(true);
            }
            Err(_) if *shutdown.borrow() => return Ok(false),
            Err(_) => return Err("PEX peer batch receiver is closed".to_owned()),
        }
    }
}

impl DownloadProgress {
    fn from_file(file: &FileItem, previous_downloaded: u64, previous_uploaded: u64) -> Self {
        let selected_downloaded = file.selected_verified_bytes();
        let selected_total_size = file.selected_total_bytes();
        let download_bytes_per_second = selected_downloaded.saturating_sub(previous_downloaded);
        let upload_bytes_per_second = file.uploaded.saturating_sub(previous_uploaded);
        let remaining = file.left;
        let eta_seconds =
            (download_bytes_per_second > 0).then(|| remaining.div_ceil(download_bytes_per_second));
        let percent = if selected_total_size == 0 {
            100.0
        } else {
            selected_downloaded as f64 * 100.0 / selected_total_size as f64
        };
        Self {
            percent,
            downloaded: selected_downloaded,
            uploaded: file.uploaded,
            total_size: selected_total_size,
            verified_pieces: file
                .selected_pieces
                .iter()
                .zip(&file.verified_pieces)
                .filter(|(selected, verified)| **selected && **verified)
                .count(),
            total_pieces: file
                .selected_pieces
                .iter()
                .filter(|selected| **selected)
                .count(),
            download_bytes_per_second,
            upload_bytes_per_second,
            eta_seconds,
        }
    }
}

async fn report_download_progress(
    shared: std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut sampler = DownloadProgressSampler::default();
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    loop {
        if *shutdown.borrow() {
            eprintln!();
            return;
        }
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    eprintln!();
                    return;
                }
            }
            _ = interval.tick() => {
                let progress = {
                    let shared = shared.lock().await;
                    sampler.sample(&shared.file_manager)
                };
                let eta = progress
                    .eta_seconds
                    .map(|seconds| format!("{seconds}s"))
                    .unwrap_or_else(|| "--".to_string());
                eprint!(
                    "\rprogress: {:6.2}% | {}/{} bytes | pieces {}/{} | down {}/s | up {}/s | ETA {}    ",
                    progress.percent,
                    progress.downloaded,
                    progress.total_size,
                    progress.verified_pieces,
                    progress.total_pieces,
                    progress.download_bytes_per_second,
                    progress.upload_bytes_per_second,
                    eta,
                );
                let _ = std::io::stderr().flush();
                tracing::debug!(
                    percent = progress.percent,
                    downloaded = progress.downloaded,
                    total_size = progress.total_size,
                    verified_pieces = progress.verified_pieces,
                    total_pieces = progress.total_pieces,
                    download_bytes_per_second = progress.download_bytes_per_second,
                    upload_bytes_per_second = progress.upload_bytes_per_second,
                    eta_seconds = progress.eta_seconds,
                    "download progress"
                );
            }
        }
    }
}

impl SharedDownloadState {
    pub(crate) fn partial_persistence_error(&self) -> Option<String> {
        self.partial_downloads.persistence_error.clone()
    }
    pub fn new(file: FileItem) -> Self {
        Self::from_file_manager(FileManager::new(file))
    }

    pub fn from_file_manager(file_manager: FileManager) -> Self {
        let file = file_manager.file();
        let transfer_rates = TransferRateSampler::new(
            file.downloaded,
            file.uploaded,
            file.download_speed,
            file.upload_speed,
        );
        let upload_slots = new_upload_slot_registry(file_manager.left);
        let claims = PieceClaims::new(&file_manager.finished_pieces);
        let piece_availability = PieceAvailabilityCounts::new(file_manager.finished_pieces.len());
        let (completed_pieces, _) = tokio::sync::broadcast::channel(64);
        Self {
            file_manager,
            claims,
            piece_availability,
            next_availability_id: 0,
            completed_pieces,
            hybrid_v2_metainfo: None,
            hybrid_v2_wire_info_hash: None,
            verified_metadata: None,
            runtime_data_manager: None,
            transfer_stats: None,
            active_sessions: None,
            active_peers: BTreeMap::new(),
            transfer_rates,
            discovery_telemetry: Default::default(),
            piece_commit_lock: std::sync::Arc::new(PieceCommitLocks::default()),
            partial_downloads: PartialPieceCache::default(),
            last_download_block_at: tokio::time::Instant::now(),
            upload_slots,
            super_seed: None,
            tex_trackers: None,
        }
    }

    pub fn configure_active_sessions(
        &mut self,
        active_sessions: tokio::sync::watch::Receiver<usize>,
    ) {
        self.active_sessions = Some(active_sessions);
    }

    pub fn active_peer_count(&self) -> usize {
        self.active_sessions
            .as_ref()
            .map_or(0, |count| *count.borrow())
    }

    pub fn active_peer_details(&self) -> Vec<super::telemetry::PeerConnectionSnapshot> {
        self.active_peers
            .iter()
            .map(|(id, peer)| peer.snapshot(*id))
            .collect()
    }

    pub fn active_peers(&self) -> Vec<(SocketAddr, [u8; 20])> {
        self.active_peers
            .values()
            .map(|p| (p.address, p.peer_id))
            .collect()
    }

    pub fn sample_transfer_rates(&mut self) -> (u64, u64) {
        let file = self.file_manager.file();
        self.transfer_rates.sample(file.downloaded, file.uploaded)
    }

    pub fn with_hybrid_v2_metainfo(mut self, metainfo: MetainfoV2) -> Result<Self, Box<dyn Error>> {
        if self.file_manager.file().metainfo.info.pieces.len() != metainfo.piece_count() {
            return Err("hybrid v1 and v2 piece counts must match".into());
        }
        self.hybrid_v2_metainfo = Some(std::sync::Arc::new(metainfo));
        Ok(self)
    }

    pub fn hybrid_v2_metainfo(&self) -> Option<&MetainfoV2> {
        self.hybrid_v2_metainfo.as_deref()
    }

    pub fn with_hybrid_v2_wire_info_hash(mut self, info_hash: [u8; 20]) -> Self {
        self.hybrid_v2_wire_info_hash = Some(info_hash);
        self
    }

    pub fn hybrid_v2_wire_info_hash(&self) -> Option<[u8; 20]> {
        self.hybrid_v2_wire_info_hash
    }

    pub(crate) fn configure_service(
        &mut self,
        verified_metadata: Option<std::sync::Arc<[u8]>>,
        runtime_data_manager: Option<std::sync::Arc<RuntimeDataManager>>,
        transfer_stats: tokio::sync::watch::Sender<TrackerTransferStats>,
    ) {
        self.verified_metadata = verified_metadata;
        self.runtime_data_manager = runtime_data_manager;
        self.transfer_stats = Some(transfer_stats);
    }

    pub fn configure_tex_trackers<'a>(
        &mut self,
        private: bool,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        self.tex_trackers = (!private).then(|| TexTrackerState::new(trackers));
    }

    pub fn ensure_tex_trackers<'a>(
        &mut self,
        private: bool,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        if private {
            self.tex_trackers = None;
        } else if self.tex_trackers.is_none() {
            self.tex_trackers = Some(TexTrackerState::new(trackers));
        }
    }

    /// Add verified announce results without replacing candidates received by
    /// already-running peers or counting the announce as a TEX verification.
    pub(crate) fn merge_announced_trackers<'a>(
        &mut self,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        if let Some(state) = &mut self.tex_trackers {
            for tracker in trackers {
                let _ = state.record_announce_success(tracker);
            }
        }
    }

    pub fn tex_verified_trackers(&self) -> Vec<String> {
        self.tex_trackers
            .as_ref()
            .map_or_else(Vec::new, TexTrackerState::verified_trackers)
    }

    fn tex_snapshot(&self) -> Option<Vec<String>> {
        self.tex_trackers
            .as_ref()
            .map(TexTrackerState::verified_trackers)
    }

    pub fn take_tex_candidates(&self) -> Vec<String> {
        self.tex_trackers
            .as_ref()
            .map_or_else(Vec::new, TexTrackerState::candidate_trackers)
    }

    pub fn promote_tex_tracker(&mut self, tracker: &str) -> Result<bool, Box<dyn Error>> {
        let promoted = self
            .tex_trackers
            .as_mut()
            .map_or(Ok(false), |state| state.record_announce_success(tracker))?;
        if promoted {
            self.discovery_telemetry.record_verified_tex();
        }
        Ok(promoted)
    }

    pub(crate) fn receive_tex(&mut self, session_id: u64, message: TexMessage) {
        if let Some(state) = &mut self.tex_trackers {
            self.discovery_telemetry
                .record_discovery("tex", message.added.len());
            state.receive(session_id, message);
        }
    }

    fn remove_tex_session(&mut self, session_id: u64) {
        if let Some(state) = &mut self.tex_trackers {
            state.remove_session(session_id);
        }
    }

    pub fn enable_super_seed(&mut self) -> Result<(), Box<dyn Error>> {
        if self.file_manager.left != 0 {
            return Err("super-seed mode requires a complete torrent".into());
        }
        u32::try_from(self.file_manager.finished_pieces.len())
            .map_err(|_| "super-seed piece count exceeds the wire piece index range")?;
        self.super_seed = Some(SuperSeedRegistry::new(
            self.file_manager.finished_pieces.len(),
        ));
        Ok(())
    }

    pub(crate) fn advertised_pieces(&self) -> Vec<bool> {
        if self.super_seed.is_some() {
            vec![false; self.file_manager.verified_pieces.len()]
        } else {
            self.file_manager.verified_pieces.clone()
        }
    }

    pub(crate) fn publish_transfer_stats(&self) {
        if let Some(sender) = &self.transfer_stats {
            sender.send_replace(TrackerTransferStats {
                downloaded: self.file_manager.downloaded,
                uploaded: self.file_manager.uploaded,
                left: self.file_manager.left,
            });
        }
    }

    pub(crate) fn persistence_snapshot(
        &self,
    ) -> Option<(std::sync::Arc<RuntimeDataManager>, FileItem)> {
        self.runtime_data_manager.as_ref().map(|manager| {
            (
                std::sync::Arc::clone(manager),
                self.file_manager.file().clone(),
            )
        })
    }

    fn allocate_availability_id(&mut self) -> Result<u64, Box<dyn Error>> {
        let id = self.next_availability_id;
        self.next_availability_id = self
            .next_availability_id
            .checked_add(1)
            .ok_or("peer availability id overflow")?;
        Ok(id)
    }

    fn register_super_seed_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<Option<tokio::sync::watch::Receiver<Option<u32>>>, Box<dyn Error>> {
        self.super_seed
            .as_mut()
            .map(|registry| registry.register(peer_id, availability.pieces()))
            .transpose()
    }

    fn update_super_seed_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<(), Box<dyn Error>> {
        if let Some(registry) = &mut self.super_seed {
            registry.update_peer(peer_id, availability.pieces())?;
        }
        Ok(())
    }

    fn unregister_super_seed_peer(&mut self, peer_id: u64) {
        if let Some(registry) = &mut self.super_seed {
            registry.unregister(peer_id);
        }
    }

    fn new_with_transfer_stats(
        file: FileItem,
        verified_metadata: Option<std::sync::Arc<[u8]>>,
        runtime_data_manager: Option<std::sync::Arc<RuntimeDataManager>>,
        transfer_stats: tokio::sync::watch::Sender<TrackerTransferStats>,
    ) -> Self {
        let transfer_rates = TransferRateSampler::new(
            file.downloaded,
            file.uploaded,
            file.download_speed,
            file.upload_speed,
        );
        let upload_slots = new_upload_slot_registry(file.left);
        let claims = PieceClaims::new(&file.finished_pieces);
        let piece_availability = PieceAvailabilityCounts::new(file.finished_pieces.len());
        let (completed_pieces, _) = tokio::sync::broadcast::channel(64);
        Self {
            file_manager: FileManager::new(file),
            claims,
            piece_availability,
            next_availability_id: 0,
            completed_pieces,
            hybrid_v2_metainfo: None,
            hybrid_v2_wire_info_hash: None,
            verified_metadata,
            runtime_data_manager,
            transfer_stats: Some(transfer_stats),
            upload_slots,
            super_seed: None,
            tex_trackers: None,
            active_sessions: None,
            active_peers: BTreeMap::new(),
            transfer_rates,
            discovery_telemetry: Default::default(),
            piece_commit_lock: std::sync::Arc::new(PieceCommitLocks::default()),
            partial_downloads: PartialPieceCache::default(),
            last_download_block_at: tokio::time::Instant::now(),
        }
    }
}

impl SharedV2DownloadState {
    pub(crate) fn partial_persistence_error(&self) -> Option<String> {
        self.partial_downloads.persistence_error.clone()
    }
    pub fn new(file_manager: V2FileManager) -> Self {
        let transfer_rates =
            TransferRateSampler::new(file_manager.downloaded, file_manager.uploaded, 0, 0);
        let upload_slots = new_upload_slot_registry(file_manager.left);
        let claims = PieceClaims::new(&file_manager.finished_pieces);
        let piece_availability = PieceAvailabilityCounts::new(file_manager.finished_pieces.len());
        let (completed_pieces, _) = tokio::sync::broadcast::channel(64);
        Self {
            file_manager,
            claims,
            piece_availability,
            next_availability_id: 0,
            completed_pieces,
            upload_slots,
            super_seed: None,
            tex_trackers: None,
            active_sessions: None,
            active_peers: BTreeMap::new(),
            tracker_generation: 0,
            candidate_batches: None,
            transfer_rates,
            discovery_telemetry: Default::default(),
            piece_commit_lock: std::sync::Arc::new(PieceCommitLocks::default()),
            partial_downloads: PartialPieceCache::default(),
            last_download_block_at: tokio::time::Instant::now(),
        }
    }

    pub fn configure_active_sessions(
        &mut self,
        active_sessions: tokio::sync::watch::Receiver<usize>,
    ) {
        self.active_sessions = Some(active_sessions);
    }

    pub fn active_peer_count(&self) -> usize {
        self.active_sessions
            .as_ref()
            .map_or(0, |count| *count.borrow())
    }

    pub fn active_peer_details(&self) -> Vec<super::telemetry::PeerConnectionSnapshot> {
        self.active_peers
            .iter()
            .map(|(id, peer)| peer.snapshot(*id))
            .collect()
    }

    pub fn active_peers(&self) -> Vec<(SocketAddr, [u8; 20])> {
        self.active_peers
            .values()
            .map(|p| (p.address, p.peer_id))
            .collect()
    }

    pub fn sample_transfer_rates(&mut self) -> (u64, u64) {
        self.transfer_rates
            .sample(self.file_manager.downloaded, self.file_manager.uploaded)
    }

    pub fn configure_tex_trackers<'a>(
        &mut self,
        private: bool,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        self.tex_trackers = (!private).then(|| TexTrackerState::new(trackers));
    }

    /// Add verified announce results without replacing candidates received by
    /// already-running peers or counting the announce as a TEX verification.
    pub(crate) fn merge_announced_trackers<'a>(
        &mut self,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        if let Some(state) = &mut self.tex_trackers {
            for tracker in trackers {
                let _ = state.record_announce_success(tracker);
            }
        }
    }

    pub fn tex_verified_trackers(&self) -> Vec<String> {
        self.tex_trackers
            .as_ref()
            .map_or_else(Vec::new, TexTrackerState::verified_trackers)
    }

    fn tex_snapshot(&self) -> Option<Vec<String>> {
        self.tex_trackers
            .as_ref()
            .map(TexTrackerState::verified_trackers)
    }

    pub fn tex_candidates(&self) -> Vec<String> {
        self.tex_trackers
            .as_ref()
            .map_or_else(Vec::new, TexTrackerState::candidate_trackers)
    }

    pub fn promote_tex_tracker(&mut self, tracker: &str) -> Result<bool, Box<dyn Error>> {
        let promoted = self
            .tex_trackers
            .as_mut()
            .map_or(Ok(false), |state| state.record_announce_success(tracker))?;
        if promoted {
            self.discovery_telemetry.record_verified_tex();
        }
        Ok(promoted)
    }

    fn receive_tex(&mut self, session_id: u64, message: TexMessage) {
        if let Some(state) = &mut self.tex_trackers {
            self.discovery_telemetry
                .record_discovery("tex", message.added.len());
            state.receive(session_id, message);
        }
    }

    fn remove_tex_session(&mut self, session_id: u64) {
        if let Some(state) = &mut self.tex_trackers {
            state.remove_session(session_id);
        }
    }

    pub fn allocate_availability_id(&mut self) -> Result<u64, Box<dyn Error>> {
        let id = self.next_availability_id;
        self.next_availability_id = self
            .next_availability_id
            .checked_add(1)
            .ok_or("v2 peer availability id overflow")?;
        Ok(id)
    }

    fn register_super_seed_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<Option<tokio::sync::watch::Receiver<Option<u32>>>, Box<dyn Error>> {
        self.super_seed
            .as_mut()
            .map(|registry| registry.register(peer_id, availability.pieces()))
            .transpose()
    }

    fn update_super_seed_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<(), Box<dyn Error>> {
        if let Some(registry) = &mut self.super_seed {
            registry.update_peer(peer_id, availability.pieces())?;
        }
        Ok(())
    }

    fn unregister_super_seed_peer(&mut self, peer_id: u64) {
        if let Some(registry) = &mut self.super_seed {
            registry.unregister(peer_id);
        }
    }

    pub fn enable_super_seed(&mut self) -> Result<(), Box<dyn Error>> {
        if self.file_manager.left != 0 {
            return Err("super-seed mode requires a complete torrent".into());
        }
        u32::try_from(self.file_manager.finished_pieces.len())
            .map_err(|_| "super-seed piece count exceeds the wire piece index range")?;
        self.super_seed = Some(SuperSeedRegistry::new(
            self.file_manager.finished_pieces.len(),
        ));
        Ok(())
    }

    pub(crate) fn advertised_pieces(&self) -> Vec<bool> {
        if self.super_seed.is_some() {
            vec![false; self.file_manager.verified_pieces.len()]
        } else {
            self.file_manager.verified_pieces.clone()
        }
    }

    pub(crate) fn is_super_seed(&self) -> bool {
        self.super_seed.is_some()
    }

    pub fn update_peer_availability(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<(), Box<dyn Error>> {
        self.piece_availability.update_peer(peer_id, availability)
    }

    pub fn remove_peer_availability(&mut self, peer_id: u64) {
        self.piece_availability.remove_peer(peer_id);
    }

    pub fn piece_availability_counts(&self) -> &[usize] {
        self.piece_availability.counts()
    }

    pub fn subscribe_completed_pieces(&self) -> tokio::sync::broadcast::Receiver<u32> {
        self.completed_pieces.subscribe()
    }

    pub fn publish_completed_piece(&self, piece_index: u32) {
        let _ = self.completed_pieces.send(piece_index);
    }
}

impl<S> PeerSession<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    pub fn new(
        stream: S,
        state: PeerState,
        max_message_length: usize,
        message_timeout: Duration,
    ) -> Self {
        Self {
            pipeline_hash: None,
            stream,
            telemetry: std::sync::Arc::new(std::sync::Mutex::new(
                super::telemetry::PeerTelemetry::new(state.clone()),
            )),
            admission_permit: None,
            endpoint_lease: None,
            supply_cache: None,
            invalid_piece: false,
            tracker_generation: None,
            state,
            pending_uploads: PendingUploadRequests::default(),
            announced_pieces: Vec::new(),
            active_download: None,
            held_claims: HashSet::new(),
            accepted_payload_bytes: 0,
            committed_payload_bytes: 0,
            payload_wait_us: 0,
            payload_io_us: 0,
            checkpoint_wait_us: 0,
            wait_stage: "created",
            prefetched_download: None,
            completed_piece: None,
            snub_tracker: PeerSnubTracker::new(PEER_SNUB_TIMEOUT),
            accepted_piece_block: false,
            last_download_progress_at: tokio::time::Instant::now(),
            rejected_retry_at: None,
            local_allowed_fast: HashSet::new(),
            remote_allowed_fast: HashSet::new(),
            outstanding_fast_requests: HashSet::new(),
            queued_download_requests: VecDeque::new(),
            sent_download_requests: std::collections::BTreeMap::new(),
            remote_request_limit: 128,
            request_window: Default::default(),
            super_seed_piece: None,
            super_seed_enabled: false,
            suggested_pieces: VecDeque::new(),
            peer_piece_availability: None,
            initial_bitfield: None,
            deferred_fast_availability: None,
            defer_piece_availability: false,
            fast_extension_enabled: false,
            received_initial_availability: false,
            remote_extensions: BTreeMap::new(),
            remote_metadata_size: None,
            remote_listen_port: None,
            remote_tracker_hash: None,
            received_dht_ports: VecDeque::new(),
            is_outbound: false,
            received_pex_messages: VecDeque::new(),
            has_received_pex: false,
            conflicting_pex_count: 0,
            pending_pex_observation: false,
            accepted_pex_ips: HashSet::new(),
            last_pex_sent_at: None,
            received_tex_messages: VecDeque::new(),
            announced_tex_trackers: BTreeSet::new(),
            last_tex_sent_at: None,
            tex_advertised: false,
            local_advertisement: ExtendedHandshake {
                extensions: local_extension_ids(false),
                metadata_size: None,
            },
            local_advertised_port: None,
            local_tracker_hash: None,
            local_upload_only: false,
            received_peer_message: false,
            sent_peer_message: false,
            receive_buffer: Vec::with_capacity(
                max_message_length
                    .saturating_add(4)
                    .min(STANDARD_PIECE_FRAME_LENGTH),
            ),
            receive_deadline: None,
            max_message_length,
            message_timeout,
        }
    }

    pub(crate) fn set_endpoint_lease(
        &mut self,
        lease: std::sync::Arc<crate::peer::candidates::PeerAttempt>,
    ) {
        lease.handshake_completed();
        self.endpoint_lease = Some(lease);
    }

    pub(crate) fn set_supply_cache(
        &mut self,
        manager: std::sync::Arc<RuntimeDataManager>,
        info_hash: [u8; 20],
        peer: PeerInfo,
    ) {
        self.supply_cache = Some(PeerSupplyCache {
            manager,
            info_hash,
            peer,
        });
    }

    async fn record_verified_supply(&mut self) {
        // One bounded write per session, only after hash, payload sync and checkpoint.
        let Some(cache) = self.supply_cache.take() else {
            return;
        };
        if self.accepted_payload_bytes == 0 {
            return;
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        if let Err(error) = cache
            .manager
            .record_verified_peer(cache.info_hash, cache.peer, now)
            .await
        {
            tracing::warn!(%error, "failed to cache verified peer supply");
        }
    }

    async fn finish_peer_attempt(&mut self, neutral: bool) -> Result<(), String> {
        if let Some(attempt) = &self.endpoint_lease {
            attempt.finish(
                self.accepted_payload_bytes > 0 && !self.invalid_piece,
                neutral,
            );
            attempt.persist().await?;
        }
        Ok(())
    }

    pub fn set_admission_permit(&mut self, permit: tokio::sync::OwnedSemaphorePermit) {
        self.admission_permit = Some(permit);
    }

    pub fn set_tracker_generation(&mut self, generation: u64) {
        self.tracker_generation = Some(generation);
    }

    fn enable_fast_extension(&mut self) {
        self.fast_extension_enabled = true;
    }

    pub(crate) async fn configure_allowed_fast(
        &mut self,
        info_hash: [u8; 20],
        peer_ip: IpAddr,
        piece_count: usize,
    ) -> Result<(), Box<dyn Error>> {
        if !self.fast_extension_enabled {
            return Ok(());
        }
        let IpAddr::V4(peer_ip) = peer_ip else {
            return Ok(());
        };
        let indexes =
            generate_allowed_fast_set(info_hash, peer_ip, piece_count, DEFAULT_ALLOWED_FAST_COUNT)?;
        self.local_allowed_fast = indexes.iter().copied().collect();
        for piece_index in indexes {
            self.send(&PeerMessage::AllowedFast { piece_index }).await?;
        }
        Ok(())
    }

    fn downloadable_availability(&self) -> Result<PeerPieceAvailability, Box<dyn Error>> {
        let mut availability = self
            .peer_piece_availability
            .clone()
            .ok_or("peer piece availability is not configured")?;
        if self.state.peer_choking {
            availability.retain_piece_indexes(&self.remote_allowed_fast);
        }
        Ok(availability)
    }

    fn can_request_piece(&self) -> bool {
        !self.state.peer_choking || !self.remote_allowed_fast.is_empty()
    }

    async fn apply_super_seed_assignment(
        &mut self,
        piece_index: Option<u32>,
    ) -> Result<(), Box<dyn Error>> {
        self.super_seed_enabled = true;
        self.super_seed_piece = piece_index;
        let mut retained = VecDeque::new();
        let mut rejected = Vec::new();
        for request in self.pending_uploads.drain() {
            if matches!(request, PeerMessage::Request { piece_index: requested, .. } if Some(requested) == piece_index)
            {
                retained.push_back(request);
            } else if self.fast_extension_enabled
                && let Some(reject) = reject_for_request(&request)
            {
                rejected.push(reject);
            }
        }
        self.pending_uploads.requests = retained;
        for reject in rejected {
            self.send(&reject).await?;
        }
        if let Some(piece_index) = piece_index {
            self.send(&PeerMessage::Have { piece_index }).await?;
            if self.fast_extension_enabled {
                self.send(&PeerMessage::SuggestPiece { piece_index })
                    .await?;
            }
        }
        Ok(())
    }

    fn take_suggested_piece(
        &mut self,
        peer: &PeerPieceAvailability,
        finished: &[bool],
        selected: &[bool],
    ) -> Result<Option<usize>, Box<dyn Error>> {
        while let Some(piece_index) = self.suggested_pieces.pop_front() {
            let piece_index = usize::try_from(piece_index)?;
            if selected.get(piece_index) == Some(&true)
                && finished.get(piece_index) == Some(&false)
                && peer.has_piece(piece_index)
            {
                return Ok(Some(piece_index));
            }
        }
        Ok(None)
    }

    fn claim_suggested_piece(
        &mut self,
        claims: &mut PieceClaims,
        peer: &PeerPieceAvailability,
        selected: &[bool],
    ) -> Result<Option<usize>, Box<dyn Error>> {
        while let Some(piece_index) = self.suggested_pieces.pop_front() {
            let piece_index = usize::try_from(piece_index)?;
            if claims.claim_piece_selected(piece_index, peer, selected)? {
                return Ok(Some(piece_index));
            }
        }
        Ok(None)
    }

    pub fn remote_extension_id(&self, name: &[u8]) -> Option<u8> {
        self.remote_extensions.get(name).copied()
    }

    pub fn remote_metadata_size(&self) -> Option<u64> {
        self.remote_metadata_size
    }

    pub fn remote_listen_port(&self) -> Option<u16> {
        self.remote_listen_port
    }

    pub fn take_received_dht_port(&mut self) -> Option<u16> {
        self.received_dht_ports.pop_front()
    }

    fn mark_outbound(&mut self) {
        self.is_outbound = true;
    }

    fn pex_address(&self, remote_socket_address: SocketAddr) -> Option<SocketAddr> {
        if self.is_outbound {
            Some(remote_socket_address)
        } else {
            self.remote_listen_port
                .map(|port| SocketAddr::new(remote_socket_address.ip(), port))
        }
    }

    fn pex_flags(&self) -> u8 {
        if self.is_outbound {
            PEX_FLAG_OUTGOING
        } else {
            0
        }
    }

    pub fn take_received_pex(&mut self) -> Option<PexMessage> {
        self.received_pex_messages.pop_front()
    }

    pub fn remote_tracker_hash(&self) -> Option<[u8; 20]> {
        self.remote_tracker_hash
    }

    pub fn take_received_tex(&mut self) -> Option<TexMessage> {
        self.received_tex_messages.pop_front()
    }

    pub async fn send_tex_at(
        &mut self,
        verified_trackers: &[String],
        now: tokio::time::Instant,
    ) -> Result<bool, Box<dyn Error>> {
        let Some(extension_id) = self.remote_extension_id(b"lt_tex") else {
            return Ok(false);
        };
        if let Some(last_sent_at) = self.last_tex_sent_at {
            let Some(elapsed) = now.checked_duration_since(last_sent_at) else {
                return Ok(false);
            };
            if elapsed < Duration::from_secs(120) {
                return Ok(false);
            }
        }
        let normalized = verified_trackers
            .iter()
            .filter_map(|tracker| crate::peer::tex::normalize_tracker_url(tracker).ok())
            .collect::<BTreeSet<_>>();
        if self.announced_tex_trackers.is_empty()
            && self.remote_tracker_hash
                == Some(tracker_list_hash(normalized.iter().map(String::as_str)))
        {
            self.announced_tex_trackers = normalized;
            return Ok(false);
        }
        let added = normalized
            .difference(&self.announced_tex_trackers)
            .take(crate::peer::tex::MAX_TEX_TRACKERS)
            .cloned()
            .collect::<Vec<_>>();
        if added.is_empty() {
            return Ok(false);
        }
        let message = TexMessage {
            added: added.clone(),
        }
        .encode(extension_id)?;
        self.send(&message).await?;
        self.announced_tex_trackers.extend(added);
        self.last_tex_sent_at = Some(now);
        Ok(true)
    }

    async fn advertise_tex(&mut self, verified_trackers: &[String]) -> Result<(), Box<dyn Error>> {
        if self.tex_advertised {
            return Ok(());
        }
        self.local_advertisement
            .extensions
            .insert(b"lt_tex".to_vec(), LT_TEX_EXTENSION_ID);
        self.local_tracker_hash = Some(tracker_list_hash(
            verified_trackers.iter().map(String::as_str),
        ));
        self.send_local_advertisement().await?;
        self.tex_advertised = true;
        Ok(())
    }

    fn configure_local_advertisement(
        &mut self,
        metadata_size: Option<u64>,
        listen_port: Option<u16>,
        allow_pex: bool,
    ) {
        self.local_advertisement = ExtendedHandshake {
            extensions: download_extension_ids(allow_pex),
            metadata_size,
        };
        self.local_advertised_port = listen_port;
    }

    async fn send_local_advertisement(&mut self) -> Result<(), Box<dyn Error>> {
        let message = self.local_advertisement.encode_advertisement(
            self.local_advertised_port,
            self.local_tracker_hash,
            self.local_upload_only,
        )?;
        self.send(&message).await
    }

    async fn advertise_upload_only(&mut self) -> Result<(), Box<dyn Error>> {
        if !self.local_upload_only {
            self.local_upload_only = true;
            self.send_local_advertisement().await?;
        }
        Ok(())
    }

    pub async fn send_pending_pex_at(
        &mut self,
        queue: &mut PexEventQueue,
        now: tokio::time::Instant,
    ) -> Result<bool, Box<dyn Error>> {
        let Some(extension_id) = self.remote_extension_id(b"ut_pex") else {
            return Ok(false);
        };
        let is_initial = self.last_pex_sent_at.is_none();
        if let Some(last_sent_at) = self.last_pex_sent_at {
            let Some(elapsed) = now.checked_duration_since(last_sent_at) else {
                return Ok(false);
            };
            if elapsed < Duration::from_secs(60) {
                return Ok(false);
            }
        }
        let Some(prepared) = queue.prepare(is_initial) else {
            return Ok(false);
        };
        let message = prepared.message().encode(extension_id, is_initial)?;
        self.send(&message).await?;
        queue.commit(prepared);
        self.last_pex_sent_at = Some(now);
        Ok(true)
    }

    fn take_received_pex_peers(&mut self) -> Vec<PeerInfo> {
        let mut peers = Vec::new();
        while let Some(pex) = self.take_received_pex() {
            for contact in pex.added {
                let ip = IpAddr::V4(*contact.address.ip());
                if self.accepted_pex_ips.insert(ip) {
                    peers.push(PeerInfo {
                        peer_id: None,
                        ip: ip.to_string(),
                        port: contact.address.port(),
                    });
                }
            }
            for contact in pex.added6 {
                let ip = IpAddr::V6(*contact.address.ip());
                if self.accepted_pex_ips.insert(ip) {
                    peers.push(PeerInfo {
                        peer_id: None,
                        ip: ip.to_string(),
                        port: contact.address.port(),
                    });
                }
            }
        }
        peers
    }

    pub async fn request_metadata_piece(&mut self, piece: u32) -> Result<(), Box<dyn Error>> {
        let extension_id = self
            .remote_extension_id(b"ut_metadata")
            .ok_or("peer does not support ut_metadata")?;
        let metadata_size = self
            .remote_metadata_size
            .ok_or("peer did not provide metadata_size")?;
        let request = MetadataRequestPlan::new(metadata_size)?.request(piece)?;
        self.send(&request.encode(extension_id)).await
    }

    pub async fn request_all_metadata_pieces(&mut self) -> Result<u32, Box<dyn Error>> {
        let extension_id = self
            .remote_extension_id(b"ut_metadata")
            .ok_or("peer does not support ut_metadata")?;
        let metadata_size = self
            .remote_metadata_size
            .ok_or("peer did not provide metadata_size")?;
        let mut plan = MetadataRequestPlan::new(metadata_size)?;
        let mut sent = 0;
        while let Some(request) = plan.next_request() {
            self.send(&request.encode(extension_id)).await?;
            sent += 1;
        }
        Ok(sent)
    }

    pub async fn receive_metadata_response(
        &mut self,
        collector: &mut MetadataCollector,
    ) -> Result<Option<Vec<u8>>, Box<dyn Error>> {
        loop {
            let message = self.receive_next().await?;
            if !matches!(
                &message,
                PeerMessage::Extended {
                    extension_id: UT_METADATA_EXTENSION_ID,
                    ..
                }
            ) {
                continue;
            }
            let Some(message) = MetadataMessage::decode(&message, UT_METADATA_EXTENSION_ID)? else {
                continue;
            };
            return match message {
                MetadataMessage::Data { .. } => collector.add_message(message),
                MetadataMessage::Reject { piece } => {
                    Err(format!("peer rejected metadata piece {piece}").into())
                }
                MetadataMessage::Request { .. } => {
                    Err("received metadata request while waiting for a response".into())
                }
            };
        }
    }

    pub async fn respond_to_metadata_request(
        &mut self,
        message: &PeerMessage,
        verified_metadata: Option<&[u8]>,
    ) -> Result<bool, Box<dyn Error>> {
        if !matches!(
            message,
            PeerMessage::Extended {
                extension_id: UT_METADATA_EXTENSION_ID,
                ..
            }
        ) {
            return Ok(false);
        }
        let Some(request) = MetadataMessage::decode(message, UT_METADATA_EXTENSION_ID)? else {
            return Ok(false);
        };
        if !matches!(request, MetadataMessage::Request { .. }) {
            return Ok(false);
        }
        let remote_extension_id = self
            .remote_extension_id(b"ut_metadata")
            .ok_or("peer requested metadata without advertising ut_metadata")?;
        let response = request.response_for_request(verified_metadata)?;
        self.send(&response.encode(remote_extension_id)).await?;
        Ok(true)
    }

    pub async fn download_metadata(
        &mut self,
        expected_info_hash: [u8; 20],
    ) -> Result<Vec<u8>, Box<dyn Error>> {
        self.download_metadata_with_hash(MetadataInfoHash::V1(expected_info_hash))
            .await
    }

    pub async fn download_v2_metadata(
        &mut self,
        expected_info_hash: [u8; 32],
    ) -> Result<Vec<u8>, Box<dyn Error>> {
        self.download_metadata_with_hash(MetadataInfoHash::V2(expected_info_hash))
            .await
    }

    async fn download_metadata_with_hash(
        &mut self,
        expected_info_hash: MetadataInfoHash,
    ) -> Result<Vec<u8>, Box<dyn Error>> {
        let metadata_size = self
            .remote_metadata_size
            .ok_or("peer did not provide metadata_size")?;
        let mut collector = match expected_info_hash {
            MetadataInfoHash::V1(hash) => MetadataCollector::new(metadata_size, hash)?,
            MetadataInfoHash::V2(hash) => MetadataCollector::new_v2(metadata_size, hash)?,
            MetadataInfoHash::DiscoveryWire(hash) => {
                MetadataCollector::with_hash(metadata_size, MetadataInfoHash::DiscoveryWire(hash))?
            }
        };
        self.request_all_metadata_pieces().await?;
        loop {
            if let Some(metadata) = self.receive_metadata_response(&mut collector).await? {
                return Ok(metadata);
            }
        }
    }

    pub async fn download_v2_piece_layers(
        &mut self,
        skeleton: &MetainfoV2Skeleton,
    ) -> Result<BTreeMap<[u8; 32], Vec<[u8; 32]>>, Box<dyn Error>> {
        let ratio = skeleton.info.piece_length / V2_LEAF_BLOCK_LENGTH as u64;
        let base_layer = ratio.ilog2();
        let mut piece_layers = BTreeMap::new();
        for file in &skeleton.info.files {
            let piece_count = usize::try_from(file.length.div_ceil(skeleton.info.piece_length))?;
            if piece_count < 2 {
                continue;
            }
            let pieces_root = file
                .pieces_root
                .ok_or("multi-piece v2 file has no pieces root")?;
            let padded_count = piece_count.next_power_of_two();
            let request_length = padded_count.min(512);
            let proof_layers = padded_count.ilog2() - request_length.ilog2();
            let mut layer = Vec::with_capacity(piece_count);
            for index in (0..padded_count).step_by(request_length) {
                let request = PeerHashRequest {
                    pieces_root,
                    base_layer,
                    index: u32::try_from(index)?,
                    length: u32::try_from(request_length)?,
                    proof_layers,
                };
                self.send(&PeerMessage::HashRequest(request)).await?;
                let hashes = loop {
                    match self.receive_next().await? {
                        PeerMessage::Hashes {
                            request: response,
                            hashes,
                        } if response == request => break hashes,
                        PeerMessage::HashReject(response) if response == request => {
                            return Err("peer rejected v2 piece layer hash request".into());
                        }
                        _ => {}
                    }
                };
                layer.extend(verify_v2_piece_layer_hash_block(
                    pieces_root,
                    piece_count,
                    index,
                    request_length,
                    &hashes,
                )?);
            }
            if layer.len() != piece_count {
                return Err("downloaded v2 piece layer has the wrong hash count".into());
            }
            piece_layers.insert(pieces_root, layer);
        }
        Ok(piece_layers)
    }

    pub async fn receive_next(&mut self) -> Result<PeerMessage, Box<dyn Error>> {
        self.wait_stage = "peer_read";
        self.accepted_piece_block = false;
        let mut idle_probe_sent = false;
        let message = loop {
            if self.receive_deadline.is_none() {
                self.receive_deadline = Some(tokio::time::Instant::now() + self.message_timeout);
            }
            let frame_length = loop {
                if self.receive_buffer.len() >= 4 {
                    let message_length =
                        usize::try_from(u32::from_be_bytes(self.receive_buffer[..4].try_into()?))?;
                    if message_length > self.max_message_length {
                        return Err("peer message exceeds configured maximum length".into());
                    }
                    break 4 + message_length;
                }
                self.read_more_or_probe_idle(&mut idle_probe_sent).await?;
            };
            while self.receive_buffer.len() < frame_length {
                self.read_more_or_probe_idle(&mut idle_probe_sent).await?;
            }
            let message = PeerMessage::decode(&self.receive_buffer[..frame_length])?;
            self.receive_buffer.drain(..frame_length);
            self.receive_deadline = None;
            idle_probe_sent = false;
            if message != PeerMessage::KeepAlive {
                break message;
            }
        };
        if matches!(&message, PeerMessage::Bitfield { .. }) && self.received_peer_message {
            return Err("bitfield must be the first peer message".into());
        }
        let fast_message = matches!(
            &message,
            PeerMessage::SuggestPiece { .. }
                | PeerMessage::HaveAll
                | PeerMessage::HaveNone
                | PeerMessage::RejectRequest { .. }
                | PeerMessage::AllowedFast { .. }
        );
        if fast_message && !self.fast_extension_enabled {
            return Err("peer sent a fast extension message without negotiation".into());
        }
        if matches!(&message, PeerMessage::HaveAll | PeerMessage::HaveNone)
            && self.received_peer_message
        {
            return Err("have all or have none must be the first peer message".into());
        }
        if self.fast_extension_enabled
            && !self.defer_piece_availability
            && !self.received_initial_availability
            && !matches!(
                &message,
                PeerMessage::Bitfield { .. }
                    | PeerMessage::HaveAll
                    | PeerMessage::HaveNone
                    | PeerMessage::Choke
                    | PeerMessage::Unchoke
                    | PeerMessage::Interested
                    | PeerMessage::NotInterested
                    | PeerMessage::Port { .. }
                    | PeerMessage::Extended {
                        extension_id: EXTENDED_HANDSHAKE_ID,
                        ..
                    }
            )
        {
            return Err("fast peer must declare initial piece availability first".into());
        }
        self.state.apply_received_message(&message);
        match &message {
            PeerMessage::Choke => tracing::debug!("peer choked this session"),
            PeerMessage::Unchoke => tracing::debug!("peer unchoked this session"),
            PeerMessage::Piece {
                piece_index,
                begin,
                block,
            } => tracing::debug!(
                piece_index,
                begin,
                block_length = block.len(),
                "received piece block"
            ),
            _ => {}
        }
        if matches!(
            &message,
            PeerMessage::Extended {
                extension_id: EXTENDED_HANDSHAKE_ID,
                ..
            }
        ) {
            let handshake = ExtendedHandshake::decode_message(&message)?;
            if let Some(limit) = ExtendedHandshake::decode_request_queue_limit(&message)? {
                self.remote_request_limit = limit.min(128);
            }
            if let Some(tracker_hash) = ExtendedHandshake::decode_tracker_hash(&message)? {
                if self
                    .remote_tracker_hash
                    .is_some_and(|current| current != tracker_hash)
                {
                    return Err("peer changed tracker hash during the session".into());
                }
                self.remote_tracker_hash = Some(tracker_hash);
            }
            if let Some(listen_port) = ExtendedHandshake::decode_listen_port(&message)? {
                if self
                    .remote_listen_port
                    .is_some_and(|current| current != listen_port)
                {
                    return Err("peer changed listen port during the session".into());
                }
                self.remote_listen_port = Some(listen_port);
            }
            if let Some(metadata_size) = handshake.metadata_size {
                if self
                    .remote_metadata_size
                    .is_some_and(|current| current != metadata_size)
                {
                    return Err("peer changed metadata_size during the session".into());
                }
                self.remote_metadata_size = Some(metadata_size);
            }
            let extensions = handshake.extensions;
            let changed_extensions = extensions.len();
            for (name, id) in extensions {
                if id == 0 {
                    self.remote_extensions.remove(&name);
                } else {
                    self.remote_extensions.insert(name, id);
                }
            }
            tracing::debug!(
                changed_extensions,
                active_extensions = self.remote_extensions.len(),
                remote_metadata_size = ?self.remote_metadata_size,
                "peer extended handshake applied"
            );
        }
        if matches!(
            &message,
            PeerMessage::Extended {
                extension_id: UT_PEX_EXTENSION_ID,
                ..
            }
        ) {
            let pex =
                match PexMessage::decode(&message, UT_PEX_EXTENSION_ID, !self.has_received_pex) {
                    Ok(pex) => Some(pex),
                    Err(error) if error.is::<crate::peer::pex::ConflictingPexContacts>() => {
                        // Discard the entire hint, including otherwise valid contacts.
                        // The lifetime budget is deliberately not reset by valid PEX.
                        self.conflicting_pex_count = self.conflicting_pex_count.saturating_add(1);
                        if self.conflicting_pex_count >= 3 {
                            return Err("PEX conflicting contact limit reached".into());
                        }
                        tracing::warn!(
                            conflict_count = self.conflicting_pex_count,
                            disconnect_at = 3,
                            "discarded PEX with conflicting added/dropped contacts"
                        );
                        None
                    }
                    Err(error) => return Err(error),
                };
            // Even a discarded message consumes the initial-message exemption.
            self.has_received_pex = true;
            if let Some(pex) = pex {
                self.pending_pex_observation = true;
                if !pex.added.is_empty()
                    || !pex.dropped.is_empty()
                    || !pex.added6.is_empty()
                    || !pex.dropped6.is_empty()
                {
                    self.received_pex_messages.push_back(pex);
                }
            }
        }
        if matches!(
            &message,
            PeerMessage::Extended {
                extension_id: LT_TEX_EXTENSION_ID,
                ..
            }
        ) {
            self.received_tex_messages
                .push_back(TexMessage::decode(&message, LT_TEX_EXTENSION_ID)?);
        }
        if let PeerMessage::Port { port } = &message {
            self.received_dht_ports.push_back(*port);
        }
        match &message {
            // Metadata-only sessions do not know the payload's piece count and are
            // discarded after returning raw info. Do not retain unvalidated hints.
            PeerMessage::AllowedFast { .. } | PeerMessage::SuggestPiece { .. }
                if self.defer_piece_availability => {}
            PeerMessage::AllowedFast { piece_index }
            | PeerMessage::SuggestPiece { piece_index } => {
                let piece_count = self
                    .peer_piece_availability
                    .as_ref()
                    .ok_or("peer piece availability is not configured")?
                    .piece_count();
                if usize::try_from(*piece_index)? >= piece_count {
                    return Err("fast extension piece index is out of range".into());
                }
                if matches!(&message, PeerMessage::AllowedFast { .. }) {
                    self.remote_allowed_fast.insert(*piece_index);
                } else if !self.suggested_pieces.contains(piece_index) {
                    self.suggested_pieces.push_back(*piece_index);
                }
            }
            _ => {}
        }
        match &message {
            PeerMessage::Bitfield { bytes } if self.defer_piece_availability => {
                self.initial_bitfield = Some(bytes.clone());
            }
            PeerMessage::Have { .. } if self.defer_piece_availability => {}
            PeerMessage::Bitfield { bytes } => self
                .peer_piece_availability
                .as_mut()
                .ok_or("peer piece availability is not configured")?
                .apply_bitfield(bytes)?,
            PeerMessage::Have { piece_index } => self
                .peer_piece_availability
                .as_mut()
                .ok_or("peer piece availability is not configured")?
                .apply_have(*piece_index)?,
            PeerMessage::HaveAll if self.defer_piece_availability => {
                self.deferred_fast_availability = Some(true);
            }
            PeerMessage::HaveNone if self.defer_piece_availability => {
                self.deferred_fast_availability = Some(false);
            }
            PeerMessage::HaveAll => self
                .peer_piece_availability
                .as_mut()
                .ok_or("peer piece availability is not configured")?
                .apply_have_all(),
            PeerMessage::HaveNone => self
                .peer_piece_availability
                .as_mut()
                .ok_or("peer piece availability is not configured")?
                .apply_have_none(),
            _ => {}
        }
        if matches!(
            &message,
            PeerMessage::Bitfield { .. } | PeerMessage::HaveAll | PeerMessage::HaveNone
        ) {
            self.received_initial_availability = true;
        }
        if matches!(
            &message,
            PeerMessage::Request { .. } | PeerMessage::Cancel { .. }
        ) {
            let queued_before = self.pending_uploads.len();
            let mut upload_state = self.state.clone();
            let denied_by_super_seed = matches!(
                &message,
                PeerMessage::Request { piece_index, .. }
                    if self.super_seed_enabled && self.super_seed_piece != Some(*piece_index)
            );
            if denied_by_super_seed {
                upload_state.am_choking = true;
            }
            if let PeerMessage::Request { piece_index, .. } = &message
                && self.fast_extension_enabled
                && self.local_allowed_fast.contains(piece_index)
                && !denied_by_super_seed
            {
                upload_state.am_choking = false;
            }
            self.pending_uploads
                .apply_message(&upload_state, &message)?;
            let cancelled_queued_request = matches!(&message, PeerMessage::Cancel { .. })
                && self.pending_uploads.len() < queued_before;
            if self.fast_extension_enabled
                && ((matches!(&message, PeerMessage::Request { .. })
                    && (self.state.am_choking || denied_by_super_seed)
                    && self.pending_uploads.len() == queued_before)
                    || cancelled_queued_request)
                && let Some(reject) = reject_for_request(&message)
            {
                self.send(&reject).await?;
            }
        }
        let fast_piece_response = if self.fast_extension_enabled {
            match &message {
                PeerMessage::Piece {
                    piece_index,
                    begin,
                    block,
                } => Some((
                    *piece_index,
                    *begin,
                    u32::try_from(block.len()).map_err(|_| "piece block length exceeds u32")?,
                )),
                PeerMessage::RejectRequest {
                    piece_index,
                    begin,
                    length,
                } => Some((*piece_index, *begin, *length)),
                _ => None,
            }
        } else {
            None
        };
        if let Some(request) = fast_piece_response
            && !self.outstanding_fast_requests.remove(&request)
        {
            return Err("fast peer responded to a request that was not outstanding".into());
        }
        let response_request = match &message {
            PeerMessage::Piece {
                piece_index,
                begin,
                block,
            } => Some((*piece_index, *begin, block.len() as u32)),
            PeerMessage::RejectRequest {
                piece_index,
                begin,
                length,
            } => Some((*piece_index, *begin, *length)),
            _ => None,
        };
        let was_requested = response_request
            .is_some_and(|request| self.sent_download_requests.remove(&request).is_some());
        if was_requested {
            if matches!(message, PeerMessage::RejectRequest { .. }) {
                self.snub_tracker.cancelled_request()?;
            } else {
                self.snub_tracker
                    .block_received_at(tokio::time::Instant::now())?;
            }
        }
        if let PeerMessage::Piece { piece_index, .. } = &message
            && was_requested
            && let Some(plan) = self
                .active_download
                .as_mut()
                .filter(|plan| plan.piece_index == *piece_index)
                .or_else(|| {
                    self.prefetched_download
                        .as_mut()
                        .filter(|plan| plan.piece_index == *piece_index)
                })
        {
            let received_before = plan.received_bytes();
            let completed = match plan.apply_piece_message(&message) {
                Ok(completed) => completed,
                Err(error) => {
                    self.invalid_piece = true;
                    return Err(error);
                }
            };
            self.accepted_piece_block = plan.received_bytes() > received_before;
            crate::traffic::record(plan.received_bytes() - received_before, 0);
            self.telemetry
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .record(plan.received_bytes() - received_before, 0);
            if self.accepted_piece_block
                && self.accepted_payload_bytes == 0
                && let Some(hash) = self.pipeline_hash
            {
                crate::pipeline_timing::event(
                    hash,
                    "first_payload_block",
                    None,
                    plan.received_bytes() - received_before,
                );
            }
            self.accepted_payload_bytes = self
                .accepted_payload_bytes
                .saturating_add(plan.received_bytes() - received_before);
            if self.accepted_piece_block {
                self.last_download_progress_at = tokio::time::Instant::now();
            }
            if self.accepted_piece_block {
                self.request_window.accepted_block(
                    plan.received_bytes() - received_before,
                    tokio::time::Instant::now(),
                );
            }
            if let Some(piece) = completed {
                let completed_index = plan.piece_index;
                self.completed_piece = Some((completed_index, piece, plan.received_bytes()));
                self.remove_download_plan(completed_index);
            }
        }
        if let PeerMessage::RejectRequest {
            piece_index,
            begin,
            length,
        } = &message
            && was_requested
        {
            // Reject applies to this request, not the peer's inventory or the
            // already received blocks. Keep the plan and its claim for resumption.
            let pending = self
                .active_download
                .iter()
                .chain(self.prefetched_download.iter())
                .any(|plan| plan.piece_index == *piece_index);
            if pending {
                self.queued_download_requests
                    .push_back(PeerMessage::Request {
                        piece_index: *piece_index,
                        begin: *begin,
                        length: *length,
                    });
                self.rejected_retry_at = Some(tokio::time::Instant::now() + Duration::from_secs(1));
                tracing::debug!(
                    piece_index,
                    begin,
                    length,
                    "peer rejected block; retained partial piece and delayed retry"
                );
            }
        }
        if !matches!(
            &message,
            PeerMessage::Extended {
                extension_id: EXTENDED_HANDSHAKE_ID,
                ..
            }
        ) && !matches!(
            &message,
            PeerMessage::Choke
                | PeerMessage::Unchoke
                | PeerMessage::Interested
                | PeerMessage::NotInterested
                | PeerMessage::Port { .. }
        ) {
            // Some clients send control state or a DHT port before their initial inventory.
            // Inventory/data messages still close this window, including Fast declarations.
            self.received_peer_message = true;
        }
        self.refresh_peer_telemetry(matches!(
            message,
            PeerMessage::Bitfield { .. }
                | PeerMessage::Have { .. }
                | PeerMessage::HaveAll
                | PeerMessage::HaveNone
        ));
        if let PeerMessage::Extended {
            extension_id: EXTENDED_HANDSHAKE_ID,
            payload,
        } = &message
            && let Ok(crate::bencode::BencodeValue::Dict(fields)) =
                crate::bencode::BencodeValue::decode_peer_extension(payload)
            && let Some(crate::bencode::BencodeValue::String(name)) = fields.get(b"v".as_slice())
        {
            let name: String = String::from_utf8_lossy(name)
                .chars()
                .filter(|c| !c.is_control())
                .take(128)
                .collect();
            if !name.is_empty() {
                self.telemetry
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .client = Some(name);
            }
        }
        Ok(message)
    }

    async fn read_more_or_probe_idle(
        &mut self,
        idle_probe_sent: &mut bool,
    ) -> Result<(), Box<dyn Error>> {
        {
            match self.read_more_of_current_frame().await {
                Ok(()) => return Ok(()),
                Err(error) => {
                    let should_probe = self.receive_buffer.is_empty()
                        && !*idle_probe_sent
                        && error
                            .downcast_ref::<std::io::Error>()
                            .is_some_and(|error| error.kind() == std::io::ErrorKind::TimedOut);
                    if !should_probe {
                        return Err(error);
                    }
                }
            }
        }

        self.send(&PeerMessage::KeepAlive).await?;
        self.receive_deadline = Some(tokio::time::Instant::now() + self.message_timeout);
        *idle_probe_sent = true;
        Ok(())
    }

    async fn read_more_of_current_frame(&mut self) -> Result<(), Box<dyn Error>> {
        let deadline = self
            .receive_deadline
            .ok_or("peer message read deadline is not initialized")?;
        let read =
            tokio::time::timeout_at(deadline, self.stream.read_buf(&mut self.receive_buffer))
                .await
                .map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "peer message timed out")
                })??;
        if read == 0 {
            if !self.receive_buffer.is_empty() {
                let declared_length = self
                    .receive_buffer
                    .get(..4)
                    .map(|bytes| u32::from_be_bytes(bytes.try_into().expect("four-byte prefix")));
                let message_id = self.receive_buffer.get(4).copied();
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!(
                        "peer message frame ended before its declared length: buffered_bytes={} declared_length={declared_length:?} message_id={message_id:?}",
                        self.receive_buffer.len()
                    ),
                )
                .into());
            }
            return Err(PeerMessageReadError::ConnectionClosed.into());
        }
        Ok(())
    }

    async fn write_wire(&mut self, message: &PeerMessage) -> Result<(), Box<dyn Error>> {
        self.wait_stage = "wire_write";
        let frame = message.encode();
        let message_id = frame.get(4).copied();
        let frame_bytes = frame.len();
        let timeout = self.message_timeout.min(Duration::from_secs(10));
        tokio::time::timeout(timeout, async {
            // Drain the other direction while writing, but never decode/apply a
            // later frame before this send finishes. Bound read-ahead independently
            // of peer-provided lengths and preserve the original receive deadline.
            const MAX_WRITE_READ_AHEAD: usize = 4 * 1024 * 1024;
            let (mut reader, mut writer) = tokio::io::split(&mut self.stream);
            let write = tokio::io::AsyncWriteExt::write_all(&mut writer, &frame);
            tokio::pin!(write);
            let mut read_open = true;
            let mut buffer = [0_u8; 16 * 1024];
            loop {
                let available = MAX_WRITE_READ_AHEAD.saturating_sub(self.receive_buffer.len()).min(buffer.len());
                tokio::select! {
                    result = &mut write => return result,
                    result = reader.read(&mut buffer[..available]), if read_open && available > 0 => {
                        let read = result?;
                        if read == 0 { read_open = false; }
                        else { self.receive_buffer.extend_from_slice(&buffer[..read]); }
                    }
                }
            }
        })
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("peer wire write timed out: message_id={message_id:?} frame_bytes={frame_bytes} timeout_ms={}", timeout.as_millis()),
                )
            })??;
        if let PeerMessage::Piece { block, .. } = message {
            self.telemetry
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .record(0, block.len() as u64);
        }
        Ok(())
    }

    fn refresh_peer_telemetry(&self, inventory_changed: bool) {
        let mut data = self.telemetry.lock().unwrap_or_else(|e| e.into_inner());
        data.state = self.state.clone();
        data.pending_requests = self.sent_download_requests.len();
        if inventory_changed && let Some(availability) = &self.peer_piece_availability {
            data.inventory = Some((
                availability.pieces().iter().filter(|piece| **piece).count(),
                availability.piece_count(),
            ));
        }
    }

    fn active_peer(
        &self,
        address: SocketAddr,
        peer_id: [u8; 20],
        transport: &str,
    ) -> super::telemetry::ActivePeer {
        self.refresh_peer_telemetry(self.received_initial_availability);
        {
            let mut data = self.telemetry.lock().unwrap_or_else(|e| e.into_inner());
            data.transport = (transport != "generic").then(|| transport.to_owned());
            data.outbound = self.is_outbound;
        }
        super::telemetry::ActivePeer {
            address,
            peer_id,
            telemetry: std::sync::Arc::clone(&self.telemetry),
        }
    }

    fn report_session(&self, peer: SocketAddr, transport: &str, elapsed: Duration, failed: bool) {
        tracing::info!(%peer, transport, lifetime_ms = elapsed.as_millis() as u64, failed,
            accepted_bytes = self.accepted_payload_bytes, committed_bytes = self.committed_payload_bytes,
            payload_wait_us = self.payload_wait_us, payload_io_us = self.payload_io_us,
            checkpoint_wait_us = self.checkpoint_wait_us, stage = self.wait_stage,
            "peer session summary");
    }

    pub async fn send(&mut self, message: &PeerMessage) -> Result<(), Box<dyn Error>> {
        if matches!(message, PeerMessage::Bitfield { .. }) && self.sent_peer_message {
            return Err("bitfield must be the first sent peer message".into());
        }
        self.write_wire(message).await?;
        if let PeerMessage::Have { piece_index } = message {
            let index = usize::try_from(*piece_index)?;
            if self.announced_pieces.len() <= index {
                self.announced_pieces.resize(index + 1, false);
            }
            self.announced_pieces[index] = true;
        }
        self.state.apply_sent_message(message);
        self.refresh_peer_telemetry(false);
        if message != &PeerMessage::KeepAlive {
            self.sent_peer_message = true;
        }
        if message == &PeerMessage::Choke {
            if self.fast_extension_enabled {
                let mut allowed = VecDeque::new();
                let mut rejects = Vec::new();
                for request in self.pending_uploads.drain() {
                    if matches!(
                        &request,
                        PeerMessage::Request { piece_index, .. }
                            if self.local_allowed_fast.contains(piece_index)
                                && (!self.super_seed_enabled
                                    || self.super_seed_piece == Some(*piece_index))
                    ) {
                        allowed.push_back(request);
                    } else if let Some(reject) = reject_for_request(&request) {
                        rejects.push(reject);
                    }
                }
                self.pending_uploads.requests = allowed;
                for reject in rejects {
                    self.write_wire(&reject).await?;
                }
            } else {
                self.pending_uploads.clear();
            }
        }
        Ok(())
    }

    pub fn pending_upload_count(&self) -> usize {
        self.pending_uploads.len()
    }

    pub fn configure_piece_availability(
        &mut self,
        piece_count: usize,
    ) -> Result<(), Box<dyn Error>> {
        let mut availability = PeerPieceAvailability::new(piece_count);
        if let Some(bytes) = self.initial_bitfield.take()
            && let Err(error) = availability.apply_bitfield(&bytes)
        {
            self.initial_bitfield = Some(bytes);
            return Err(error);
        }
        if let Some(have_all) = self.deferred_fast_availability {
            if have_all {
                availability.apply_have_all();
            } else {
                availability.apply_have_none();
            }
            self.deferred_fast_availability = None;
        }
        self.peer_piece_availability = Some(availability);
        Ok(())
    }

    pub async fn start_piece_download(
        &mut self,
        plan: PieceDownloadPlan,
    ) -> Result<(), Box<dyn Error>> {
        if self.state.peer_choking && !self.remote_allowed_fast.contains(&plan.piece_index) {
            return Err("cannot request piece while peer is choking".into());
        }
        if self.active_download.is_some() {
            return Err("piece download is already active".into());
        }
        if self.completed_piece.is_some() {
            return Err("completed piece must be taken before starting another download".into());
        }

        tracing::debug!(
            piece_index = plan.piece_index,
            piece_length = plan.piece_length,
            request_count = plan.requests.len(),
            "starting piece download"
        );
        self.queued_download_requests = plan.pending_requests().into();
        self.active_download = Some(plan);
        self.fill_download_request_window().await
    }

    async fn fill_download_request_window(&mut self) -> Result<(), Box<dyn Error>> {
        if let Some(retry_at) = self.rejected_retry_at {
            if tokio::time::Instant::now() < retry_at {
                return Ok(());
            }
            self.rejected_retry_at = None;
        }
        if self.active_download.is_none() && self.prefetched_download.is_none() {
            return Ok(());
        }
        let deadline =
            tokio::time::Instant::now() + self.message_timeout.min(Duration::from_secs(10));
        let limit = self
            .request_window
            .target(tokio::time::Instant::now())
            .min(self.remote_request_limit);
        while self.sent_download_requests.len() < limit {
            let position = self.queued_download_requests.iter().position(|request| {
                !self.state.peer_choking || matches!(request, PeerMessage::Request { piece_index, .. } if self.remote_allowed_fast.contains(piece_index))
            });
            let Some(request) =
                position.and_then(|index| self.queued_download_requests.remove(index))
            else {
                break;
            };
            let PeerMessage::Request {
                piece_index,
                begin,
                length,
            } = request
            else {
                unreachable!();
            };
            if self.outstanding_fast_requests.len() >= 4096 {
                return Err("fast response ledger capacity exhausted".into());
            }
            self.wait_stage = "request_write";
            tokio::time::timeout_at(deadline, self.write_wire(&request))
                .await
                .map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "peer request window write timed out",
                    )
                })??;
            let key = (piece_index, begin, length);
            let now = tokio::time::Instant::now();
            self.request_window.request_sent(now);
            self.sent_download_requests.insert(key, now);
            self.snub_tracker.request_sent_at(now)?;
            if self.fast_extension_enabled {
                self.outstanding_fast_requests.insert(key);
            }
        }
        Ok(())
    }

    pub async fn start_next_unfinished_piece(
        &mut self,
        file: &FileItem,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        if !self.can_request_piece() {
            return Err("cannot request piece while peer is choking".into());
        }
        if file.finished_pieces.len() != file.metainfo.info.pieces.len() {
            return Err("finished piece count does not match metainfo".into());
        }
        if file.selected_pieces.len() != file.metainfo.info.pieces.len() {
            return Err("selected piece count does not match metainfo".into());
        }
        let peer = self.downloadable_availability()?;
        let piece_index =
            match self.take_suggested_piece(&peer, &file.finished_pieces, &file.selected_pieces)? {
                Some(piece_index) => Some(piece_index),
                None => {
                    peer.select_next_selected_piece(&file.finished_pieces, &file.selected_pieces)?
                }
            };
        let Some(piece_index) = piece_index else {
            return Ok(None);
        };
        let piece_index = u32::try_from(piece_index)?;
        let plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, piece_index)?;
        self.start_piece_download(plan).await?;
        Ok(Some(piece_index))
    }

    pub async fn start_next_claimed_piece(
        &mut self,
        file: &FileItem,
        claims: &mut PieceClaims,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        self.start_next_claimed_piece_with_counts(file, claims, None)
            .await
    }

    async fn start_next_claimed_piece_with_counts(
        &mut self,
        file: &FileItem,
        claims: &mut PieceClaims,
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        let Some(plan) = self.plan_next_claimed_piece_with_counts(file, claims, peer_copies)?
        else {
            return Ok(None);
        };
        let index = plan.piece_index;
        if let Err(error) = self.start_piece_download(plan).await {
            self.active_download = None;
            self.held_claims.remove(&index);
            claims.release(index as usize)?;
            return Err(error);
        }
        Ok(Some(index))
    }

    fn plan_next_claimed_piece_with_counts(
        &mut self,
        file: &FileItem,
        claims: &mut PieceClaims,
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<PieceDownloadPlan>, Box<dyn Error>> {
        if !self.can_request_piece() {
            return Err("cannot request piece while peer is choking".into());
        }
        if file.finished_pieces.len() != file.metainfo.info.pieces.len() {
            return Err("finished piece count does not match metainfo".into());
        }
        if file.selected_pieces.len() != file.metainfo.info.pieces.len() {
            return Err("selected piece count does not match metainfo".into());
        }
        let mut peer = self.downloadable_availability()?;
        for index in &self.held_claims {
            peer.mark_piece_unusable(*index)?;
        }
        let suggested = self.claim_suggested_piece(claims, &peer, &file.selected_pieces)?;
        let piece_index = match match suggested {
            Some(piece_index) => Some(piece_index),
            None => claims.claim_selected(&peer, &file.selected_pieces, peer_copies)?,
        } {
            Some(piece_index) => Some(piece_index),
            None => peer_copies
                .map(|copies| claims.claim_endgame_selected(&peer, &file.selected_pieces, copies))
                .transpose()?
                .flatten(),
        };
        let Some(piece_index) = piece_index else {
            return Ok(None);
        };
        let protocol_piece_index = match u32::try_from(piece_index) {
            Ok(piece_index) => piece_index,
            Err(error) => {
                claims.release(piece_index)?;
                return Err(error.into());
            }
        };
        let plan = match PieceDownloadPlan::from_metainfo(&file.metainfo.info, protocol_piece_index)
        {
            Ok(plan) => plan,
            Err(error) => {
                claims.release(piece_index)?;
                return Err(error);
            }
        };
        self.held_claims.insert(protocol_piece_index);
        Ok(Some(plan))
    }

    pub async fn start_next_hybrid_claimed_piece(
        &mut self,
        file: &FileItem,
        v2: &MetainfoV2,
        claims: &mut PieceClaims,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        self.start_next_hybrid_claimed_piece_with_counts(file, v2, claims, None)
            .await
    }

    async fn start_next_hybrid_claimed_piece_with_counts(
        &mut self,
        file: &FileItem,
        v2: &MetainfoV2,
        claims: &mut PieceClaims,
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        let Some(plan) =
            self.plan_next_hybrid_claimed_piece_with_counts(file, v2, claims, peer_copies)?
        else {
            return Ok(None);
        };
        let index = plan.piece_index;
        if let Err(error) = self.start_piece_download(plan).await {
            self.active_download = None;
            self.held_claims.remove(&index);
            claims.release(index as usize)?;
            return Err(error);
        }
        Ok(Some(index))
    }

    fn plan_next_hybrid_claimed_piece_with_counts(
        &mut self,
        file: &FileItem,
        v2: &MetainfoV2,
        claims: &mut PieceClaims,
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<PieceDownloadPlan>, Box<dyn Error>> {
        if !self.can_request_piece() {
            return Err("cannot request piece while peer is choking".into());
        }
        if file.finished_pieces.len() != file.metainfo.info.pieces.len()
            || file.finished_pieces.len() != v2.piece_count()
        {
            return Err("finished piece count does not match hybrid metainfo".into());
        }
        let mut peer = self.downloadable_availability()?;
        for index in &self.held_claims {
            peer.mark_piece_unusable(*index)?;
        }
        let suggested = self.claim_suggested_piece(claims, &peer, &file.selected_pieces)?;
        let piece_index = match match suggested {
            Some(piece_index) => Some(piece_index),
            None => claims.claim_selected(&peer, &file.selected_pieces, peer_copies)?,
        } {
            Some(piece_index) => Some(piece_index),
            None => peer_copies
                .map(|copies| claims.claim_endgame_selected(&peer, &file.selected_pieces, copies))
                .transpose()?
                .flatten(),
        };
        let Some(piece_index) = piece_index else {
            return Ok(None);
        };
        let protocol_piece_index = u32::try_from(piece_index)?;
        let plan = match PieceDownloadPlan::from_hybrid_metainfo(
            &file.metainfo.info,
            v2,
            protocol_piece_index,
        ) {
            Ok(plan) => plan,
            Err(error) => {
                claims.release(piece_index)?;
                return Err(error);
            }
        };
        self.held_claims.insert(protocol_piece_index);
        Ok(Some(plan))
    }

    pub async fn start_next_v2_claimed_piece(
        &mut self,
        file: &V2FileItem,
        claims: &mut PieceClaims,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        self.start_next_v2_claimed_piece_with_counts(file, claims, None)
            .await
    }

    async fn start_next_v2_claimed_piece_with_counts(
        &mut self,
        file: &V2FileItem,
        claims: &mut PieceClaims,
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        let Some(plan) = self.plan_next_v2_claimed_piece_with_counts(file, claims, peer_copies)?
        else {
            return Ok(None);
        };
        let index = plan.piece_index;
        if let Err(error) = self.start_piece_download(plan).await {
            self.active_download = None;
            self.held_claims.remove(&index);
            claims.release(index as usize)?;
            return Err(error);
        }
        Ok(Some(index))
    }

    fn plan_next_v2_claimed_piece_with_counts(
        &mut self,
        file: &V2FileItem,
        claims: &mut PieceClaims,
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<PieceDownloadPlan>, Box<dyn Error>> {
        if !self.can_request_piece() {
            return Err("cannot request piece while peer is choking".into());
        }
        let piece_count = file.metainfo.piece_count();
        if file.finished_pieces.len() != piece_count {
            return Err("finished piece count does not match v2 metainfo".into());
        }
        if file.selected_pieces.len() != piece_count {
            return Err("selected piece count does not match v2 metainfo".into());
        }
        let mut peer = self.downloadable_availability()?;
        for index in &self.held_claims {
            peer.mark_piece_unusable(*index)?;
        }
        let suggested = self.claim_suggested_piece(claims, &peer, &file.selected_pieces)?;
        let piece_index = match match suggested {
            Some(piece_index) => Some(piece_index),
            None => claims.claim_selected(&peer, &file.selected_pieces, peer_copies)?,
        } {
            Some(piece_index) => Some(piece_index),
            None => peer_copies
                .map(|copies| claims.claim_endgame_selected(&peer, &file.selected_pieces, copies))
                .transpose()?
                .flatten(),
        };
        let Some(piece_index) = piece_index else {
            return Ok(None);
        };
        let protocol_piece_index = match u32::try_from(piece_index) {
            Ok(piece_index) => piece_index,
            Err(error) => {
                claims.release(piece_index)?;
                return Err(error.into());
            }
        };
        let plan = match PieceDownloadPlan::from_v2_metainfo(&file.metainfo, protocol_piece_index) {
            Ok(plan) => plan,
            Err(error) => {
                claims.release(piece_index)?;
                return Err(error);
            }
        };
        self.held_claims.insert(protocol_piece_index);
        Ok(Some(plan))
    }

    async fn resume_active_download(&mut self) -> Result<bool, Box<dyn Error>> {
        if self.active_download.is_none() {
            return Ok(false);
        }
        // Only non-Fast sessions resend requests on Unchoke. Unsent queued
        // blocks are then admitted once through the common window.
        if !self.fast_extension_enabled {
            let requests: Vec<_> = self.sent_download_requests.keys().copied().collect();
            let deadline =
                tokio::time::Instant::now() + self.message_timeout.min(Duration::from_secs(10));
            for (piece_index, begin, length) in requests {
                tokio::time::timeout_at(
                    deadline,
                    self.write_wire(&PeerMessage::Request {
                        piece_index,
                        begin,
                        length,
                    }),
                )
                .await
                .map_err(|_| "peer request resend timed out")??;
                self.sent_download_requests
                    .insert((piece_index, begin, length), tokio::time::Instant::now());
            }
            if self.snub_tracker.outstanding_requests() > 0 {
                self.snub_tracker
                    .restart_wait_at(tokio::time::Instant::now())?;
            }
        }
        self.fill_download_request_window().await?;
        Ok(true)
    }

    fn remove_download_plan(&mut self, index: u32) -> bool {
        if self
            .active_download
            .as_ref()
            .is_some_and(|plan| plan.piece_index == index)
        {
            self.active_download = self.prefetched_download.take();
            true
        } else if self
            .prefetched_download
            .as_ref()
            .is_some_and(|plan| plan.piece_index == index)
        {
            self.prefetched_download = None;
            true
        } else {
            false
        }
    }

    async fn cancel_piece_requests(&mut self, index: u32) -> Result<(), Box<dyn Error>> {
        self.queued_download_requests.retain(|request| !matches!(request, PeerMessage::Request { piece_index, .. } if *piece_index == index));
        let requests: Vec<_> = self
            .sent_download_requests
            .keys()
            .filter(|key| key.0 == index)
            .copied()
            .collect();
        for (piece_index, begin, length) in requests {
            self.send(&PeerMessage::Cancel {
                piece_index,
                begin,
                length,
            })
            .await?;
            self.sent_download_requests
                .remove(&(piece_index, begin, length));
            self.snub_tracker.cancelled_request()?;
        }
        Ok(())
    }

    async fn cancel_active_download_if_completed(
        &mut self,
        piece_index: u32,
    ) -> Result<bool, Box<dyn Error>> {
        if !self.remove_download_plan(piece_index) {
            return Ok(false);
        }
        self.held_claims.remove(&piece_index);
        self.cancel_piece_requests(piece_index).await?;
        Ok(true)
    }

    fn can_prefetch(&self, next_piece_length: u64) -> bool {
        self.prefetched_download.is_none()
            && self.active_download.as_ref().is_some_and(|plan| {
                u64::from(plan.piece_length).saturating_add(next_piece_length) <= 4 * 1024 * 1024
            })
    }

    async fn start_prefetched_download(
        &mut self,
        plan: PieceDownloadPlan,
    ) -> Result<(), Box<dyn Error>> {
        self.queued_download_requests
            .extend(plan.pending_requests());
        self.prefetched_download = Some(plan);
        self.fill_download_request_window().await
    }

    fn is_snubbed_at(&self, now: tokio::time::Instant) -> bool {
        !self.state.peer_choking && self.snub_tracker.is_snubbed_at(now)
    }

    fn download_stalled_at(&self, left: u64, now: tokio::time::Instant) -> bool {
        left > 0
            && (self.is_snubbed_at(now)
                || (!self.state.peer_choking
                    && self.sent_download_requests.values().any(|sent| {
                        now.saturating_duration_since(*sent) >= Duration::from_secs(60)
                    }))
                || now.saturating_duration_since(self.last_download_progress_at)
                    >= Duration::from_secs(180))
    }

    async fn schedule_after_external_completion(
        &mut self,
        shared: &tokio::sync::Mutex<SharedDownloadState>,
    ) -> Result<(), Box<dyn Error>> {
        let interested = {
            let state = shared.lock().await;
            self.peer_piece_availability
                .as_ref()
                .map(|availability| {
                    availability
                        .select_next_selected_piece(
                            &state.file_manager.finished_pieces,
                            &state.file_manager.selected_pieces,
                        )
                        .map(|piece| piece.is_some())
                })
                .transpose()?
                .unwrap_or(false)
        };
        if interested != self.state.am_interested {
            self.send(&if interested {
                PeerMessage::Interested
            } else {
                PeerMessage::NotInterested
            })
            .await?;
        }
        if self.can_request_piece() && interested && self.active_download.is_none() {
            let plan = {
                let mut state = shared.lock().await;
                let SharedDownloadState {
                    file_manager,
                    claims,
                    piece_availability,
                    hybrid_v2_metainfo,
                    ..
                } = &mut *state;
                if let Some(v2) = hybrid_v2_metainfo {
                    self.plan_next_hybrid_claimed_piece_with_counts(
                        file_manager,
                        v2,
                        claims,
                        Some(piece_availability.counts()),
                    )?
                } else {
                    self.plan_next_claimed_piece_with_counts(
                        file_manager,
                        claims,
                        Some(piece_availability.counts()),
                    )?
                }
            };
            if let Some(plan) = plan {
                let (plan, store) = {
                    let mut state = shared.lock().await;
                    (
                        state.partial_downloads.resume(plan),
                        state.partial_downloads.store.clone(),
                    )
                };
                let plan = restore_partial(store, plan).await;
                self.start_piece_download(plan).await?;
            }
        }
        if self.can_request_piece() && interested {
            let plan = {
                let mut state = shared.lock().await;
                if self.can_prefetch(state.file_manager.metainfo.info.piece_length as u64)
                    && (self.accepted_piece_block || state.piece_availability.peer_count() <= 1)
                {
                    let SharedDownloadState {
                        file_manager,
                        claims,
                        piece_availability,
                        hybrid_v2_metainfo,
                        ..
                    } = &mut *state;
                    if let Some(v2) = hybrid_v2_metainfo {
                        self.plan_next_hybrid_claimed_piece_with_counts(
                            file_manager,
                            v2,
                            claims,
                            Some(piece_availability.counts()),
                        )?
                    } else {
                        self.plan_next_claimed_piece_with_counts(
                            file_manager,
                            claims,
                            Some(piece_availability.counts()),
                        )?
                    }
                } else {
                    None
                }
            };
            if let Some(plan) = plan {
                let (plan, store) = {
                    let mut state = shared.lock().await;
                    (
                        state.partial_downloads.resume(plan),
                        state.partial_downloads.store.clone(),
                    )
                };
                let plan = restore_partial(store, plan).await;
                self.start_prefetched_download(plan).await?;
            }
        }
        Ok(())
    }

    async fn schedule_after_external_v2_completion(
        &mut self,
        shared: &tokio::sync::Mutex<SharedV2DownloadState>,
    ) -> Result<(), Box<dyn Error>> {
        let completed = shared.lock().await.file_manager.left == 0;
        if completed {
            if self.state.am_interested {
                self.send(&PeerMessage::NotInterested).await?;
            }
            return Ok(());
        }
        if self.can_request_piece() && self.active_download.is_none() {
            let plan = {
                let mut state = shared.lock().await;
                let SharedV2DownloadState {
                    file_manager,
                    claims,
                    piece_availability,
                    ..
                } = &mut *state;
                self.plan_next_v2_claimed_piece_with_counts(
                    file_manager,
                    claims,
                    Some(piece_availability.counts()),
                )?
            };
            if let Some(plan) = plan {
                let (plan, store) = {
                    let mut state = shared.lock().await;
                    (
                        state.partial_downloads.resume(plan),
                        state.partial_downloads.store.clone(),
                    )
                };
                let plan = restore_partial(store, plan).await;
                self.start_piece_download(plan).await?;
            }
        }
        if self.can_request_piece() {
            let plan = {
                let mut state = shared.lock().await;
                if self.can_prefetch(state.file_manager.metainfo.info.piece_length)
                    && (self.accepted_piece_block || state.piece_availability.peer_count() <= 1)
                {
                    let SharedV2DownloadState {
                        file_manager,
                        claims,
                        piece_availability,
                        ..
                    } = &mut *state;
                    self.plan_next_v2_claimed_piece_with_counts(
                        file_manager,
                        claims,
                        Some(piece_availability.counts()),
                    )?
                } else {
                    None
                }
            };
            if let Some(plan) = plan {
                let (plan, store) = {
                    let mut state = shared.lock().await;
                    (
                        state.partial_downloads.resume(plan),
                        state.partial_downloads.store.clone(),
                    )
                };
                let plan = restore_partial(store, plan).await;
                self.start_prefetched_download(plan).await?;
            }
        }
        Ok(())
    }

    async fn update_interest(&mut self, file: &FileItem) -> Result<bool, Box<dyn Error>> {
        let Some(availability) = &self.peer_piece_availability else {
            return Ok(false);
        };
        let should_be_interested = availability
            .select_next_selected_piece(&file.finished_pieces, &file.selected_pieces)?
            .is_some();
        if should_be_interested == self.state.am_interested {
            return Ok(false);
        }
        let message = if should_be_interested {
            PeerMessage::Interested
        } else {
            PeerMessage::NotInterested
        };
        self.send(&message).await?;
        Ok(true)
    }

    async fn update_choking(&mut self, message: &PeerMessage) -> Result<bool, Box<dyn Error>> {
        let next_message = match message {
            PeerMessage::Interested if self.state.am_choking => Some(PeerMessage::Unchoke),
            PeerMessage::NotInterested if !self.state.am_choking => Some(PeerMessage::Choke),
            _ => None,
        };
        let Some(next_message) = next_message else {
            return Ok(false);
        };
        self.send(&next_message).await?;
        Ok(true)
    }

    async fn apply_upload_slot_target(
        &mut self,
        upload_target: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), Box<dyn Error>> {
        let should_unchoke = *upload_target.borrow_and_update();
        let message = match (self.state.am_choking, should_unchoke) {
            (true, true) => Some(PeerMessage::Unchoke),
            (false, false) => Some(PeerMessage::Choke),
            _ => None,
        };
        if let Some(message) = message {
            self.send(&message).await?;
        }
        Ok(())
    }

    pub fn take_completed_piece(&mut self) -> Option<Vec<u8>> {
        self.completed_piece
            .take()
            .map(|(_piece_index, piece, _received_bytes)| piece)
    }

    async fn persist_shared_piece(
        &mut self,
        shared: &tokio::sync::Mutex<SharedDownloadState>,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        let Some(index) = self.completed_piece.as_ref().map(|piece| piece.0) else {
            return Ok(None);
        };
        let commit_lock = shared.lock().await.piece_commit_lock.clone();
        self.wait_stage = "payload_wait";
        let started = tokio::time::Instant::now();
        let _commit = commit_lock.lock(index).await;
        let wait = started.elapsed();
        let mut snapshot = {
            let state = shared.lock().await;
            if state.file_manager.finished_pieces[index as usize] {
                self.completed_piece = None;
                self.held_claims.remove(&index);
                return Ok(None);
            }
            state.file_manager.file().clone()
        };
        self.wait_stage = "payload_write";
        let disk_started = tokio::time::Instant::now();
        let Some(commit) =
            piece_commit::persist_v1(&mut self.completed_piece, &mut snapshot).await?
        else {
            return Ok(None);
        };
        let disk_time = disk_started.elapsed();
        self.payload_wait_us = self.payload_wait_us.saturating_add(wait.as_micros() as u64);
        self.payload_io_us = self
            .payload_io_us
            .saturating_add(disk_time.as_micros() as u64);
        let completed_bytes = commit.completed_bytes();
        let mut state = shared.lock().await;
        let final_piece = state
            .file_manager
            .verified_pieces
            .iter()
            .enumerate()
            .all(|(i, done)| i == index as usize || *done);
        if final_piece {
            drop(state);
            if let Err(error) = FileManager::finish_payload_layout(&snapshot).await {
                self.completed_piece = Some(commit.into_completed());
                return Err(error);
            }
            state = shared.lock().await;
        }
        if let Err(error) = commit.publish_v1(state.file_manager.file_mut()) {
            self.completed_piece = Some(commit.into_completed());
            return Err(error);
        }
        if self.committed_payload_bytes == 0
            && let Some(hash) = self.pipeline_hash
        {
            crate::pipeline_timing::event(hash, "first_verified_piece", None, index as u64);
        }
        self.committed_payload_bytes = self.committed_payload_bytes.saturating_add(completed_bytes);
        state.claims.complete(index as usize)?;
        state.partial_downloads.pieces.remove(&index);
        self.held_claims.remove(&index);
        let _ = state.completed_pieces.send(index);
        tracing::debug!(
            piece_index = index,
            commit_wait_us = wait.as_micros() as u64,
            payload_us = disk_time.as_micros() as u64,
            "piece commit timing"
        );
        Ok(Some(index))
    }

    async fn persist_shared_v2_piece(
        &mut self,
        shared: &tokio::sync::Mutex<SharedV2DownloadState>,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        let Some(index) = self.completed_piece.as_ref().map(|piece| piece.0) else {
            return Ok(None);
        };
        let commit_lock = shared.lock().await.piece_commit_lock.clone();
        self.wait_stage = "payload_wait";
        let started = tokio::time::Instant::now();
        let _commit = commit_lock.lock(index).await;
        self.payload_wait_us = self
            .payload_wait_us
            .saturating_add(started.elapsed().as_micros() as u64);
        let mut snapshot = {
            let state = shared.lock().await;
            if state.file_manager.finished_pieces[index as usize] {
                self.completed_piece = None;
                self.held_claims.remove(&index);
                return Ok(None);
            }
            state.file_manager.checkpoint_copy()
        };
        self.wait_stage = "payload_write";
        let started = tokio::time::Instant::now();
        let Some(commit) =
            piece_commit::persist_v2(&mut self.completed_piece, &mut snapshot, false).await?
        else {
            return Ok(None);
        };
        self.payload_io_us = self
            .payload_io_us
            .saturating_add(started.elapsed().as_micros() as u64);
        self.finish_shared_v2_commit(shared, &snapshot, commit)
            .await
    }

    // The caller retains this piece's commit lane through layout and publication.
    async fn finish_shared_v2_commit(
        &mut self,
        shared: &tokio::sync::Mutex<SharedV2DownloadState>,
        snapshot: &V2FileManager,
        commit: piece_commit::PayloadCommit,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        let index = commit.index();
        let mut state = shared.lock().await;
        let final_piece = state
            .file_manager
            .verified_pieces
            .iter()
            .enumerate()
            .all(|(i, done)| i == index as usize || *done);
        if final_piece {
            drop(state);
            if let Err(error) = FileManager::materialize_v2_empty_files(
                &snapshot.metainfo,
                &snapshot.download_directory,
            )
            .await
            {
                self.completed_piece = Some(commit.into_completed());
                return Err(error);
            }
            state = shared.lock().await;
        }
        if let Err(error) = commit.publish_v2(&mut state.file_manager) {
            self.completed_piece = Some(commit.into_completed());
            return Err(error);
        }
        if self.committed_payload_bytes == 0
            && let Some(hash) = self.pipeline_hash
        {
            crate::pipeline_timing::event(hash, "first_verified_piece", None, index as u64);
        }
        self.committed_payload_bytes = self
            .committed_payload_bytes
            .saturating_add(commit.completed_bytes());
        state.claims.complete(index as usize)?;
        state.partial_downloads.pieces.remove(&index);
        self.held_claims.remove(&index);
        state.publish_completed_piece(index);
        Ok(Some(index))
    }

    async fn persist_completed_piece(
        &mut self,
        file: &mut FileItem,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        Ok(piece_commit::persist_v1(&mut self.completed_piece, file)
            .await?
            .map(|commit| commit.index()))
    }

    pub async fn persist_completed_v2_piece(
        &mut self,
        file: &mut V2FileManager,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        Ok(
            piece_commit::persist_v2(&mut self.completed_piece, file, true)
                .await?
                .map(|commit| commit.index()),
        )
    }

    pub async fn send_next_upload(&mut self, file: &mut FileItem) -> Result<bool, Box<dyn Error>> {
        let Some(uploaded) = self.send_next_upload_from(UploadFile::V1(file)).await? else {
            return Ok(false);
        };
        file.uploaded = uploaded;
        Ok(true)
    }

    pub async fn send_next_v2_upload(
        &mut self,
        file: &mut V2FileItem,
    ) -> Result<bool, Box<dyn Error>> {
        let Some(uploaded) = self.send_next_upload_from(UploadFile::V2(file)).await? else {
            return Ok(false);
        };
        file.uploaded = uploaded;
        Ok(true)
    }

    async fn send_next_upload_from(
        &mut self,
        file: UploadFile<'_>,
    ) -> Result<Option<u64>, Box<dyn Error>> {
        let Some(request) = self.pending_uploads.requests.front().cloned() else {
            return Ok(None);
        };
        match upload_admission(
            &request,
            self.state.am_choking,
            self.fast_extension_enabled,
            &self.local_allowed_fast,
            self.super_seed_enabled,
            self.super_seed_piece,
        ) {
            UploadAdmission::Discard => {
                if self.fast_extension_enabled {
                    let reject = reject_for_request(&request)
                        .expect("pending uploads contain only request messages");
                    self.write_wire(&reject).await?;
                }
                self.pending_uploads.pop_next();
                return Ok(None);
            }
            UploadAdmission::Wait => return Ok(None),
            UploadAdmission::Serve => {}
        }
        match file
            .response(&request)
            .await
            .map_err(|error| error.to_string())
        {
            Ok(response) => {
                let PeerMessage::Piece { block, .. } = &response else {
                    unreachable!();
                };
                let uploaded = file
                    .uploaded()
                    .checked_add(u64::try_from(block.len())?)
                    .ok_or("uploaded byte count overflow")?;
                self.write_wire(&response).await?;
                crate::traffic::record(0, block.len() as u64);
                self.pending_uploads.pop_next();
                Ok(Some(uploaded))
            }
            Err(error) if self.fast_extension_enabled => {
                let reject = reject_for_request(&request)
                    .expect("pending uploads contain only request messages");
                self.write_wire(&reject).await?;
                self.pending_uploads.pop_next();
                tracing::debug!(%error, "fast upload request rejected");
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    pub async fn process_next(
        &mut self,
        file: &mut FileItem,
    ) -> Result<(PeerMessage, bool, bool), Box<dyn Error>> {
        let message = self.receive_next().await?;
        self.fill_download_request_window().await?;
        let downloaded_piece_index = self.persist_completed_piece(file).await?;
        if let Some(piece_index) = downloaded_piece_index {
            self.send(&PeerMessage::Have { piece_index }).await?;
        }
        let downloaded = downloaded_piece_index.is_some();
        self.update_interest(file).await?;
        self.update_choking(&message).await?;
        if message == PeerMessage::Unchoke && self.resume_active_download().await? {
            // The active plan was resumed above.
        } else if self.can_request_piece()
            && self.state.am_interested
            && self.active_download.is_none()
        {
            self.start_next_unfinished_piece(file).await?;
        }
        let uploaded = self.send_next_upload(file).await?;
        Ok((message, downloaded, uploaded))
    }

    pub async fn process_next_with_claims(
        &mut self,
        file: &mut FileItem,
        claims: &mut PieceClaims,
    ) -> Result<(PeerMessage, bool, bool), Box<dyn Error>> {
        let message = self.receive_next().await?;
        let (downloaded, uploaded) = self
            .process_received_with_claims(&message, file, claims)
            .await?;
        Ok((message, downloaded, uploaded))
    }

    pub async fn process_received_with_claims(
        &mut self,
        message: &PeerMessage,
        file: &mut FileItem,
        claims: &mut PieceClaims,
    ) -> Result<(bool, bool), Box<dyn Error>> {
        self.process_received_with_claims_and_v2(message, file, claims, None, None, None, true)
            .await
    }

    // Keep hybrid verification, availability, completion events, and the legacy
    // single-session choking behavior explicit at this protocol boundary.
    #[allow(clippy::too_many_arguments)]
    async fn process_received_with_claims_and_v2(
        &mut self,
        message: &PeerMessage,
        file: &mut FileItem,
        claims: &mut PieceClaims,
        hybrid_v2: Option<&MetainfoV2>,
        peer_copies: Option<&[usize]>,
        completed_pieces: Option<&tokio::sync::broadcast::Sender<u32>>,
        auto_choking: bool,
    ) -> Result<(bool, bool), Box<dyn Error>> {
        self.fill_download_request_window().await?;
        if self
            .completed_piece
            .as_ref()
            .is_some_and(|(piece_index, _piece, _received_bytes)| {
                usize::try_from(*piece_index)
                    .ok()
                    .is_some_and(|index| file.finished_pieces.get(index).copied().unwrap_or(false))
            })
        {
            self.completed_piece = None;
        }
        let downloaded_piece_index = self.persist_completed_piece(file).await?;
        if let Some(piece_index) = downloaded_piece_index {
            claims.complete(usize::try_from(piece_index)?)?;
            self.held_claims.remove(&piece_index);
            if let Some(completed_pieces) = completed_pieces {
                let _ = completed_pieces.send(piece_index);
            }
            self.send(&PeerMessage::Have { piece_index }).await?;
        }
        let downloaded = downloaded_piece_index.is_some();
        self.update_interest(file).await?;
        if auto_choking {
            self.update_choking(message).await?;
        }
        if *message == PeerMessage::Unchoke && self.resume_active_download().await? {
            // The active plan was resumed above.
        } else if self.can_request_piece()
            && self.state.am_interested
            && self.active_download.is_none()
        {
            if let Some(v2) = hybrid_v2 {
                self.start_next_hybrid_claimed_piece_with_counts(file, v2, claims, peer_copies)
                    .await?;
            } else {
                self.start_next_claimed_piece_with_counts(file, claims, peer_copies)
                    .await?;
            }
        }
        let uploaded = self.send_next_upload(file).await?;
        Ok((downloaded, uploaded))
    }

    fn cache_and_release_v1(
        &mut self,
        state: &mut SharedDownloadState,
    ) -> Result<(), Box<dyn Error>> {
        for plan in self
            .active_download
            .take()
            .into_iter()
            .chain(self.prefetched_download.take())
        {
            if !state.file_manager.finished_pieces[plan.piece_index as usize] {
                state.partial_downloads.insert(plan);
            }
        }
        self.release_current_claim(&mut state.claims)
    }

    fn cache_and_release_v2(
        &mut self,
        state: &mut SharedV2DownloadState,
    ) -> Result<(), Box<dyn Error>> {
        for plan in self
            .active_download
            .take()
            .into_iter()
            .chain(self.prefetched_download.take())
        {
            if !state.file_manager.finished_pieces[plan.piece_index as usize] {
                state.partial_downloads.insert(plan);
            }
        }
        self.release_current_claim(&mut state.claims)
    }

    fn release_current_claim(&mut self, claims: &mut PieceClaims) -> Result<(), Box<dyn Error>> {
        for piece_index in self.held_claims.drain() {
            if claims.claim_count(piece_index as usize).unwrap_or(0) > 0 {
                claims.release(piece_index as usize)?;
            }
        }
        Ok(())
    }

    pub async fn run_with_claims(
        &mut self,
        file: &mut FileItem,
        claims: &mut PieceClaims,
    ) -> Result<PeerSessionStats, Box<dyn Error>> {
        let mut stats = PeerSessionStats::default();
        loop {
            match self.process_next_with_claims(file, claims).await {
                Ok((_message, downloaded, uploaded)) => {
                    stats.received_messages = stats
                        .received_messages
                        .checked_add(1)
                        .ok_or("received message count overflow")?;
                    if downloaded {
                        stats.downloaded_pieces = stats
                            .downloaded_pieces
                            .checked_add(1)
                            .ok_or("downloaded piece count overflow")?;
                    }
                    if uploaded {
                        stats.uploaded_blocks = stats
                            .uploaded_blocks
                            .checked_add(1)
                            .ok_or("uploaded block count overflow")?;
                    }
                }
                Err(error) => {
                    self.release_current_claim(claims)?;
                    if error
                        .downcast_ref::<PeerMessageReadError>()
                        .is_some_and(|error| *error == PeerMessageReadError::ConnectionClosed)
                    {
                        return Ok(stats);
                    }
                    return Err(error);
                }
            }
        }
    }

    // The caller snapshots under the torrent lock; slow writes never hold it.
    async fn announce_inventory(&mut self, pieces: &[bool]) -> Result<(), Box<dyn Error>> {
        if self.super_seed_enabled {
            return Ok(());
        }
        self.announced_pieces.resize(pieces.len(), false);
        for (index, available) in pieces.iter().enumerate() {
            if *available && !self.announced_pieces[index] {
                self.send(&PeerMessage::Have {
                    piece_index: u32::try_from(index)?,
                })
                .await?;
            }
        }
        Ok(())
    }

    pub async fn run_with_shared_state(
        &mut self,
        shared: &tokio::sync::Mutex<SharedDownloadState>,
        peer_batches: Option<&tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<PeerSessionStats, Box<dyn Error>> {
        let availability_id = shared.lock().await.allocate_availability_id()?;
        let result = self
            .run_with_shared_state_and_pex(
                shared,
                peer_batches,
                None,
                shutdown,
                None,
                availability_id,
            )
            .await;
        shared
            .lock()
            .await
            .piece_availability
            .remove_peer(availability_id);
        shared
            .lock()
            .await
            .unregister_super_seed_peer(availability_id);
        shared.lock().await.upload_slots.unregister(availability_id);
        shared.lock().await.remove_tex_session(availability_id);
        self.cache_and_release_v1(&mut *shared.lock().await)?;
        result
    }

    async fn run_with_shared_state_and_pex(
        &mut self,
        shared: &tokio::sync::Mutex<SharedDownloadState>,
        peer_batches: Option<&tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
        dht_candidates: Option<&tokio::sync::mpsc::Sender<SocketAddr>>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
        pex_context: Option<(SocketAddr, PexPeerRegistry)>,
        availability_id: u64,
    ) -> Result<PeerSessionStats, Box<dyn Error>> {
        self.last_download_progress_at = tokio::time::Instant::now();
        let mut stats = PeerSessionStats::default();
        let mut completed_piece_events = shared.lock().await.completed_pieces.subscribe();
        if let Some(availability) = &self.peer_piece_availability {
            let mut state = shared.lock().await;
            state
                .piece_availability
                .update_peer(availability_id, availability)?;
        }
        let mut super_seed_assignment = if let Some(availability) = &self.peer_piece_availability {
            shared
                .lock()
                .await
                .register_super_seed_peer(availability_id, availability)?
        } else {
            None
        };
        if let Some(receiver) = &mut super_seed_assignment {
            let assignment = *receiver.borrow_and_update();
            self.apply_super_seed_assignment(assignment).await?;
        }
        let inventory = shared.lock().await.advertised_pieces();
        self.announce_inventory(&inventory).await?;
        let mut upload_target = shared.lock().await.upload_slots.register(availability_id)?;
        let mut pex_queue = PexEventQueue::default();
        let mut registered_pex_address = None;
        let mut pex_events = pex_context
            .as_ref()
            .map(|(_remote_socket_address, registry)| registry.subscribe());
        if let Some((remote_socket_address, registry)) = &pex_context
            && let Some(address) = self.pex_address(*remote_socket_address)
        {
            for (existing, flags) in registry.register(address, self.pex_flags()).await {
                pex_queue.connected(existing, flags);
            }
            registered_pex_address = Some(address);
        }
        let mut pex_interval = tokio::time::interval(Duration::from_secs(1));
        pex_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut tex_interval = tokio::time::interval(Duration::from_secs(1));
        tex_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut snub_interval = tokio::time::interval(PEER_SNUB_CHECK_INTERVAL);
        snub_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        snub_interval.tick().await;
        loop {
            self.refresh_peer_telemetry(false);
            if *shutdown.borrow() {
                let mut shared = shared.lock().await;
                self.cache_and_release_v1(&mut shared)?;
                return Ok(stats);
            }
            let received = tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        let mut shared = shared.lock().await;
                        self.cache_and_release_v1(&mut shared)?;
                        return Ok(stats);
                    }
                    continue;
                }
                changed = upload_target.changed() => {
                    changed.map_err(|_| "upload slot registry is closed")?;
                    self.apply_upload_slot_target(&mut upload_target).await?;
                    continue;
                }
                changed = async {
                    match &mut super_seed_assignment {
                        Some(receiver) => receiver.changed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    changed.map_err(|_| "super-seed assignment registry is closed")?;
                    let assignment = *super_seed_assignment
                        .as_mut()
                        .expect("super-seed receiver exists in this select branch")
                        .borrow_and_update();
                    self.apply_super_seed_assignment(assignment).await?;
                    continue;
                }
                _ = tokio::time::sleep_until(self.rejected_retry_at.unwrap_or_else(tokio::time::Instant::now)), if self.rejected_retry_at.is_some() => {
                    self.fill_download_request_window().await?;
                    continue;
                }
                _ = snub_interval.tick() => {
                    let mut shared = shared.lock().await;
                    if self.download_stalled_at(shared.file_manager.left, tokio::time::Instant::now()) {
                        self.cache_and_release_v1(&mut shared)?;
                        return Err("peer download stalled; freeing connection slot".into());
                    }
                    shared.upload_slots.update_snubbed(
                        availability_id,
                        self.is_snubbed_at(tokio::time::Instant::now()),
                    )?;
                    continue;
                }
                completed = completed_piece_events.recv() => {
                    match completed {
                        Ok(piece_index) => {
                            if self.cancel_active_download_if_completed(piece_index).await? {
                                self.schedule_after_external_completion(shared).await?;
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            let completed_active_piece = {
                                let shared = shared.lock().await;
                                self.active_download.as_ref().is_some_and(|plan| {
                                    usize::try_from(plan.piece_index).ok().is_some_and(|index| {
                                        shared
                                            .file_manager
                                            .finished_pieces
                                            .get(index)
                                            .copied()
                                            .unwrap_or(false)
                                    })
                                })
                            };
                            if completed_active_piece
                                && let Some(piece_index) = self
                                    .active_download
                                    .as_ref()
                                    .map(|plan| plan.piece_index)
                                && self.cancel_active_download_if_completed(piece_index).await?
                            {
                                self.schedule_after_external_completion(shared).await?;
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            return Err("completed piece event channel is closed".into());
                        }
                    }
                    let inventory = shared.lock().await.advertised_pieces();
                    self.announce_inventory(&inventory).await?;
                    continue;
                }
                _ = pex_interval.tick(), if pex_events.is_some() => {
                    self.send_pending_pex_at(&mut pex_queue, tokio::time::Instant::now())
                        .await?;
                    continue;
                }
                _ = tex_interval.tick() => {
                    let trackers = shared.lock().await.tex_snapshot();
                    if let Some(trackers) = trackers {
                        self.send_tex_at(&trackers, tokio::time::Instant::now())
                            .await?;
                    }
                    continue;
                }
                event = async {
                    match &mut pex_events {
                        Some(receiver) => receiver.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    match event {
                        Ok(PexPeerEvent::Connected(address, flags)) => {
                            if registered_pex_address != Some(address) {
                                pex_queue.connected(address, flags);
                            }
                        }
                        Ok(PexPeerEvent::Disconnected(address)) => {
                            if registered_pex_address != Some(address) {
                                pex_queue.disconnected(address);
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            pex_events = None;
                        }
                    }
                    self.send_pending_pex_at(&mut pex_queue, tokio::time::Instant::now())
                        .await?;
                    continue;
                }
                received = async {
                    self.receive_next()
                        .await
                        .map_err(classify_peer_session_error)
                } => received,
            };
            let message = match received {
                Ok(message) => message,
                Err((connection_closed, error_message)) => {
                    let mut shared = shared.lock().await;
                    self.cache_and_release_v1(&mut shared)?;
                    if connection_closed {
                        return Ok(stats);
                    }
                    return Err(error_message.into());
                }
            };
            if matches!(
                message,
                PeerMessage::Extended {
                    extension_id: EXTENDED_HANDSHAKE_ID,
                    ..
                }
            ) {
                let (trackers, partial_seed) = {
                    let state = shared.lock().await;
                    (
                        state.tex_snapshot(),
                        state.file_manager.file().is_partial_seed(),
                    )
                };
                if let Some(trackers) = trackers {
                    self.advertise_tex(&trackers).await?;
                }
                if partial_seed {
                    self.advertise_upload_only().await?;
                }
            }
            while let Some(tex) = self.take_received_tex() {
                shared.lock().await.receive_tex(availability_id, tex);
            }
            let trackers = { shared.lock().await.tex_snapshot() };
            if let Some(trackers) = trackers {
                self.send_tex_at(&trackers, tokio::time::Instant::now())
                    .await?;
            }
            if let Some((remote_address, _)) = &pex_context
                && let Some(dht_candidates) = dht_candidates
            {
                while let Some(port) = self.take_received_dht_port() {
                    let _ = dht_candidates.try_send(SocketAddr::new(remote_address.ip(), port));
                }
            }
            if registered_pex_address.is_none()
                && let Some((remote_socket_address, registry)) = &pex_context
                && let Some(address) = self.pex_address(*remote_socket_address)
            {
                for (existing, flags) in registry.register(address, self.pex_flags()).await {
                    pex_queue.connected(existing, flags);
                }
                registered_pex_address = Some(address);
            }
            let pex_received = std::mem::take(&mut self.pending_pex_observation);
            let pex_peers = self.take_received_pex_peers();
            if pex_received {
                shared
                    .lock()
                    .await
                    .discovery_telemetry
                    .record_discovery("pex", pex_peers.len());
            }
            if !pex_peers.is_empty()
                && let Some(peer_batches) = peer_batches
                && !send_pex_peer_batch_until_shutdown(peer_batches, pex_peers, &mut shutdown)
                    .await?
            {
                let mut shared = shared.lock().await;
                self.cache_and_release_v1(&mut shared)?;
                return Ok(stats);
            }
            let verified_metadata = {
                let shared = shared.lock().await;
                shared.verified_metadata.clone()
            };
            self.respond_to_metadata_request(&message, verified_metadata.as_deref())
                .await?;

            if self.accepted_piece_block
                && let PeerMessage::Piece { block, .. } = &message
            {
                shared
                    .lock()
                    .await
                    .transfer_rates
                    .record_payload(block.len() as u64, 0);
            }
            let completed_index = self.persist_shared_piece(shared).await?;
            let (downloaded, checkpoint) = {
                let mut shared = shared.lock().await;
                if matches!(
                    message,
                    PeerMessage::Interested | PeerMessage::NotInterested
                ) {
                    shared
                        .upload_slots
                        .update_interest(availability_id, self.state.peer_interested)?;
                }
                if self.accepted_piece_block
                    && let PeerMessage::Piece { block, .. } = &message
                {
                    shared
                        .upload_slots
                        .record_downloaded_bytes(availability_id, u64::try_from(block.len())?)?;
                }
                if self.accepted_piece_block {
                    shared.last_download_block_at = tokio::time::Instant::now();
                    shared.upload_slots.update_snubbed(availability_id, false)?;
                }
                if matches!(
                    message,
                    PeerMessage::Bitfield { .. }
                        | PeerMessage::Have { .. }
                        | PeerMessage::HaveAll
                        | PeerMessage::HaveNone
                        | PeerMessage::RejectRequest { .. }
                ) {
                    let availability = self
                        .peer_piece_availability
                        .as_ref()
                        .ok_or("peer piece availability is not configured")?;
                    shared
                        .piece_availability
                        .update_peer(availability_id, availability)?;
                    shared.update_super_seed_peer(availability_id, availability)?;
                }
                let SharedDownloadState {
                    file_manager,
                    runtime_data_manager,
                    upload_slots,
                    ..
                } = &mut *shared;
                let downloaded = completed_index.is_some();
                upload_slots.set_mode(upload_slot_mode(file_manager.left));
                let checkpoint = downloaded
                    .then(|| {
                        runtime_data_manager.as_ref().map(|manager| {
                            (std::sync::Arc::clone(manager), file_manager.file().clone())
                        })
                    })
                    .flatten();
                (downloaded, checkpoint)
            };
            if let Some((runtime_data_manager, file)) = checkpoint {
                self.wait_stage = "checkpoint";
                let started = tokio::time::Instant::now();
                let stage = self
                    .pipeline_hash
                    .map(|hash| crate::pipeline_timing::StageTimer::start(hash, "checkpoint"));
                let result = runtime_data_manager.save_completed_file_state(&file).await;
                if let Some(stage) = stage {
                    stage.finish(result.is_ok());
                }
                result?;
                if let Some(hash) = self.pipeline_hash {
                    crate::pipeline_timing::event(hash, "checkpoint_ack", None, 1);
                }
                self.checkpoint_wait_us = self
                    .checkpoint_wait_us
                    .saturating_add(started.elapsed().as_micros() as u64);
            }
            if downloaded {
                self.record_verified_supply().await;
            }
            if *shutdown.borrow() {
                if downloaded {
                    stats.downloaded_pieces += 1;
                }
                self.cache_and_release_v1(&mut *shared.lock().await)?;
                return Ok(stats);
            }
            self.fill_download_request_window().await?;
            if downloaded && let Some(piece_index) = completed_index {
                self.send(&PeerMessage::Have { piece_index }).await?;
            }
            if message == PeerMessage::Unchoke {
                self.resume_active_download().await?;
            }
            self.schedule_after_external_completion(shared).await?;
            let uploaded = if self.pending_uploads.requests.is_empty() {
                false
            } else {
                let mut file = shared.lock().await.file_manager.file().clone();
                let before = file.uploaded;
                let sent = self.send_next_upload(&mut file).await?;
                if sent {
                    let mut state = shared.lock().await;
                    state
                        .transfer_rates
                        .record_payload(0, file.uploaded - before);
                    state.file_manager.uploaded = state
                        .file_manager
                        .uploaded
                        .checked_add(file.uploaded - before)
                        .ok_or("uploaded byte count overflow")?;
                }
                sent
            };
            let transfer_stats = if downloaded || uploaded {
                let state = shared.lock().await;
                state.transfer_stats.as_ref().map(|sender| {
                    (
                        sender.clone(),
                        TrackerTransferStats {
                            downloaded: state.file_manager.downloaded,
                            uploaded: state.file_manager.uploaded,
                            left: state.file_manager.left,
                        },
                    )
                })
            } else {
                None
            };
            if let Some((sender, stats)) = transfer_stats {
                let _ = sender.send(stats);
            }
            stats.received_messages = stats
                .received_messages
                .checked_add(1)
                .ok_or("received message count overflow")?;
            if downloaded {
                stats.downloaded_pieces = stats
                    .downloaded_pieces
                    .checked_add(1)
                    .ok_or("downloaded piece count overflow")?;
            }
            if uploaded {
                stats.uploaded_blocks = stats
                    .uploaded_blocks
                    .checked_add(1)
                    .ok_or("uploaded block count overflow")?;
            }
            self.send_pending_pex_at(&mut pex_queue, tokio::time::Instant::now())
                .await?;
        }
    }

    pub async fn run_with_shared_v2_state(
        &mut self,
        shared: &tokio::sync::Mutex<SharedV2DownloadState>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
        availability_id: u64,
    ) -> Result<PeerSessionStats, Box<dyn Error>> {
        self.last_download_progress_at = tokio::time::Instant::now();
        if let Some(availability) = &self.peer_piece_availability {
            shared
                .lock()
                .await
                .update_peer_availability(availability_id, availability)?;
        }
        let mut super_seed_assignment = if let Some(availability) = &self.peer_piece_availability {
            shared
                .lock()
                .await
                .register_super_seed_peer(availability_id, availability)?
        } else {
            None
        };
        if let Some(receiver) = &mut super_seed_assignment {
            let assignment = *receiver.borrow_and_update();
            let assignment_result = self
                .apply_super_seed_assignment(assignment)
                .await
                .map_err(|error| error.to_string());
            if let Err(error) = assignment_result {
                let mut state = shared.lock().await;
                state.remove_peer_availability(availability_id);
                state.unregister_super_seed_peer(availability_id);
                return Err(error.into());
            }
        }
        let mut upload_target = shared.lock().await.upload_slots.register(availability_id)?;
        let mut completed_piece_events = shared.lock().await.subscribe_completed_pieces();
        let mut tex_interval = tokio::time::interval(Duration::from_secs(1));
        tex_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut snub_interval = tokio::time::interval(PEER_SNUB_CHECK_INTERVAL);
        snub_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        snub_interval.tick().await;
        let result = async {
            let mut stats = PeerSessionStats::default();
            if shared.lock().await.file_manager.left > 0 {
                self.send(&PeerMessage::Interested)
                    .await
                    .map_err(|error| error.to_string())?;
            }
            let inventory = shared.lock().await.advertised_pieces();
            self.announce_inventory(&inventory).await.map_err(|error| error.to_string())?;
            loop {
                self.refresh_peer_telemetry(false);
                if *shutdown.borrow() {
                    break Ok(stats);
                }
                let message = tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            break Ok(stats);
                        }
                        continue;
                    }
                    changed = upload_target.changed() => {
                        changed.map_err(|_| "v2 upload slot registry is closed".to_owned())?;
                        self.apply_upload_slot_target(&mut upload_target)
                            .await
                            .map_err(|error| error.to_string())?;
                        continue;
                    }
                    changed = async {
                        match &mut super_seed_assignment {
                            Some(receiver) => receiver.changed().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        changed.map_err(|_| "v2 super-seed assignment registry is closed".to_owned())?;
                        let assignment = *super_seed_assignment
                            .as_mut()
                            .expect("super-seed receiver exists in this select branch")
                            .borrow_and_update();
                        self.apply_super_seed_assignment(assignment)
                            .await
                            .map_err(|error| error.to_string())?;
                        continue;
                    }
                    _ = tokio::time::sleep_until(self.rejected_retry_at.unwrap_or_else(tokio::time::Instant::now)), if self.rejected_retry_at.is_some() => {
                        self.fill_download_request_window().await.map_err(|error| error.to_string())?;
                        continue;
                    }
                    _ = snub_interval.tick() => {
                        let mut shared = shared.lock().await;
                        if self.tracker_generation.is_some_and(|generation| generation != shared.tracker_generation) {
                            break Err("private tracker switched; closing v2 peer session".to_owned());
                        }
                        if self.download_stalled_at(shared.file_manager.left, tokio::time::Instant::now()) {
                            break Err("peer download stalled; freeing connection slot".to_owned());
                        }
                        shared.upload_slots.update_snubbed(
                            availability_id,
                            self.is_snubbed_at(tokio::time::Instant::now()),
                        ).map_err(|error| error.to_string())?;
                        continue;
                    }
                    _ = tex_interval.tick() => {
                        let trackers = shared.lock().await.tex_snapshot();
                        if let Some(trackers) = trackers {
                            self.send_tex_at(&trackers, tokio::time::Instant::now())
                                .await
                                .map_err(|error| error.to_string())?;
                        }
                        continue;
                    }
                    completed = completed_piece_events.recv() => {
                        match completed {
                            Ok(piece_index) => {
                                if self
                                    .cancel_active_download_if_completed(piece_index)
                                    .await
                                    .map_err(|error| error.to_string())?
                                {
                                    self.schedule_after_external_v2_completion(shared)
                                        .await
                                        .map_err(|error| error.to_string())?;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                let completed_piece = {
                                    let shared = shared.lock().await;
                                    self.active_download.as_ref().and_then(|plan| {
                                        let index = usize::try_from(plan.piece_index).ok()?;
                                        shared.file_manager.finished_pieces.get(index).copied()
                                            .filter(|finished| *finished)
                                            .map(|_| plan.piece_index)
                                    })
                                };
                                if let Some(piece_index) = completed_piece
                                    && self
                                        .cancel_active_download_if_completed(piece_index)
                                        .await
                                        .map_err(|error| error.to_string())?
                                {
                                    self.schedule_after_external_v2_completion(shared)
                                        .await
                                        .map_err(|error| error.to_string())?;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                break Err("v2 completed piece event channel is closed".to_owned());
                            }
                        }
                        let inventory = shared.lock().await.advertised_pieces();
                        self.announce_inventory(&inventory).await.map_err(|error| error.to_string())?;
                        continue;
                    }
                    received = async {
                        self.receive_next().await.map_err(|error| error.to_string())
                    } => match received {
                        Ok(message) => message,
                        Err(error) => break Err(error),
                    },
                };
                self.fill_download_request_window().await.map_err(|error| error.to_string())?;
                let pex_received = std::mem::take(&mut self.pending_pex_observation);
                let pex_peers = self.take_received_pex_peers();
                if pex_received { shared.lock().await.discovery_telemetry.record_discovery("pex", pex_peers.len()); }
                if !pex_peers.is_empty() && let Some(sender) = &shared.lock().await.candidate_batches {
                    // Discovery congestion must not stall a live data session.
                    if sender.try_send(pex_peers).is_err() {
                        tracing::debug!("v2 PEX batch dropped because discovery is busy or stopped");
                    }
                }
                stats.received_messages = stats
                    .received_messages
                    .checked_add(1)
                    .ok_or_else(|| "received message count overflow".to_owned())?;

                if matches!(
                    message,
                    PeerMessage::Extended {
                        extension_id: EXTENDED_HANDSHAKE_ID,
                        ..
                    }
                ) {
                    let (trackers, partial_seed) = {
                        let state = shared.lock().await;
                        (
                            state.tex_snapshot(),
                            state.file_manager.file().is_partial_seed(),
                        )
                    };
                    if let Some(trackers) = trackers {
                        self.advertise_tex(&trackers)
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                    if partial_seed {
                        self.advertise_upload_only()
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                }
                while let Some(tex) = self.take_received_tex() {
                    shared.lock().await.receive_tex(availability_id, tex);
                }
                let trackers = { shared.lock().await.tex_snapshot() };
            if let Some(trackers) = trackers {
                    self.send_tex_at(&trackers, tokio::time::Instant::now())
                        .await
                        .map_err(|error| error.to_string())?;
                }

                if self.accepted_piece_block && let PeerMessage::Piece { block, .. } = &message {
                    shared.lock().await.transfer_rates.record_payload(block.len() as u64, 0);
                }
                let downloaded_piece_index = self.persist_shared_v2_piece(shared).await.map_err(|error| error.to_string())?;
                let (downloaded_piece_index, checkpoint, torrent_completed, super_seed) = {
                    let mut shared = shared.lock().await;
                    if matches!(
                        message,
                        PeerMessage::Interested | PeerMessage::NotInterested
                    ) {
                        let interested = self.state.peer_interested;
                        shared
                            .upload_slots
                            .update_interest(availability_id, interested)
                            .map_err(|error| error.to_string())?;
                    }
                    if self.accepted_piece_block
                        && let PeerMessage::Piece { block, .. } = &message
                    {
                        shared
                            .upload_slots
                            .record_downloaded_bytes(
                                availability_id,
                                u64::try_from(block.len()).map_err(|error| error.to_string())?,
                            )
                            .map_err(|error| error.to_string())?;
                    }
                    if self.accepted_piece_block {
                        shared.last_download_block_at = tokio::time::Instant::now();
                        shared
                            .upload_slots
                            .update_snubbed(availability_id, false)
                            .map_err(|error| error.to_string())?;
                    }
                    if matches!(
                        message,
                        PeerMessage::Bitfield { .. }
                            | PeerMessage::Have { .. }
                            | PeerMessage::HaveAll
                            | PeerMessage::HaveNone
                            | PeerMessage::RejectRequest { .. }
                    ) {
                        let availability = self.peer_piece_availability.as_ref().ok_or_else(|| {
                            "peer piece availability is not configured".to_owned()
                        })?;
                        shared
                            .update_peer_availability(availability_id, availability)
                            .map_err(|error| error.to_string())?;
                        shared
                            .update_super_seed_peer(availability_id, availability)
                            .map_err(|error| error.to_string())?;
                    }
                    let checkpoint = downloaded_piece_index
                        .map(|_| shared.file_manager.checkpoint_copy());
                    let mode = upload_slot_mode(shared.file_manager.left);
                    shared.upload_slots.set_mode(mode);
                    (
                        downloaded_piece_index,
                        checkpoint,
                        shared.file_manager.left == 0,
                        shared.is_super_seed(),
                    )
                };
                if let Some(checkpoint) = checkpoint {
                    self.wait_stage = "checkpoint";
                    let started = tokio::time::Instant::now();
                    let stage = self.pipeline_hash.map(|hash| crate::pipeline_timing::StageTimer::start(hash, "checkpoint"));
                    let result = checkpoint.persist_completed_state().await;
                    if let Some(stage) = stage { stage.finish(result.is_ok()); }
                    result.map_err(|error| error.to_string())?;
                    if let Some(hash) = self.pipeline_hash { crate::pipeline_timing::event(hash, "checkpoint_ack", None, 1); }
                    self.checkpoint_wait_us = self.checkpoint_wait_us.saturating_add(started.elapsed().as_micros() as u64);
                }
                if let Some(piece_index) = downloaded_piece_index {
                    self.send(&PeerMessage::Have { piece_index })
                        .await
                        .map_err(|error| error.to_string())?;
                    stats.downloaded_pieces = stats
                        .downloaded_pieces
                        .checked_add(1)
                        .ok_or_else(|| "downloaded piece count overflow".to_owned())?;
                }
                // Snapshot under the shared lock; payload reads and wire writes
                // must not block other peers or Stop on this torrent.
                if !*shutdown.borrow() && !self.pending_uploads.requests.is_empty() {
                    let mut file = shared.lock().await.file_manager.file().clone();
                    let before = file.uploaded;
                    if self.send_next_v2_upload(&mut file).await.map_err(|error| error.to_string())? {
                        let bytes = file.uploaded - before;
                        let mut state = shared.lock().await;
                        state.file_manager.uploaded = state.file_manager.uploaded.checked_add(bytes)
                            .ok_or_else(|| "uploaded byte count overflow".to_owned())?;
                        state.transfer_rates.record_payload(0, bytes);
                        stats.uploaded_blocks = stats.uploaded_blocks.checked_add(1)
                            .ok_or_else(|| "uploaded block count overflow".to_owned())?;
                    }
                }
                if torrent_completed {
                    if super_seed {
                        continue;
                    }
                    break Ok(stats);
                }
                if message == PeerMessage::Unchoke
                    && self
                        .resume_active_download()
                        .await
                        .map_err(|error| error.to_string())?
                {
                    continue;
                }
                self.schedule_after_external_v2_completion(shared).await.map_err(|error| error.to_string())?;
            }
        }
        .await;

        let mut shared = shared.lock().await;
        let release_result = self.cache_and_release_v2(&mut shared);
        shared.remove_peer_availability(availability_id);
        shared.unregister_super_seed_peer(availability_id);
        shared.upload_slots.unregister(availability_id);
        release_result?;
        result.map_err(Into::into)
    }

    pub async fn run(&mut self, file: &mut FileItem) -> Result<PeerSessionStats, Box<dyn Error>> {
        let mut stats = PeerSessionStats::default();
        loop {
            match self.process_next(file).await {
                Ok((_message, downloaded, uploaded)) => {
                    stats.received_messages = stats
                        .received_messages
                        .checked_add(1)
                        .ok_or("received message count overflow")?;
                    if downloaded {
                        stats.downloaded_pieces = stats
                            .downloaded_pieces
                            .checked_add(1)
                            .ok_or("downloaded piece count overflow")?;
                    }
                    if uploaded {
                        stats.uploaded_blocks = stats
                            .uploaded_blocks
                            .checked_add(1)
                            .ok_or("uploaded block count overflow")?;
                    }
                }
                Err(error)
                    if error
                        .downcast_ref::<PeerMessageReadError>()
                        .is_some_and(|error| *error == PeerMessageReadError::ConnectionClosed) =>
                {
                    return Ok(stats);
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub fn into_inner(self) -> S {
        self.stream
    }
}

async fn await_io_with_timeout<T, F>(future: F, duration: Duration) -> std::io::Result<T>
where
    F: Future<Output = std::io::Result<T>>,
{
    match tokio::time::timeout(duration, future).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "peer connection timed out",
        )),
    }
}

fn classify_peer_session_error(error: Box<dyn Error>) -> (bool, String) {
    let connection_closed = error
        .downcast_ref::<PeerMessageReadError>()
        .is_some_and(|error| *error == PeerMessageReadError::ConnectionClosed);
    (connection_closed, error.to_string())
}

pub async fn connect_to_peer(peer: &PeerInfo, timeout: Duration) -> std::io::Result<TcpStream> {
    await_io_with_timeout(TcpStream::connect((peer.ip.as_str(), peer.port)), timeout).await
}

pub async fn bind_peer_listener(
    ip: IpAddr,
    candidate_ports: &[u16],
) -> std::io::Result<TcpListener> {
    if candidate_ports.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "peer listener requires at least one candidate port",
        ));
    }

    let mut last_address_in_use = None;
    for port in candidate_ports {
        match TcpListener::bind(SocketAddr::new(ip, *port)).await {
            Ok(listener) => return Ok(listener),
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                last_address_in_use = Some(error);
            }
            Err(error) => return Err(error),
        }
    }
    match last_address_in_use {
        Some(error) => Err(error),
        None => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "peer listener requires at least one candidate port",
        )),
    }
}

// Keep the peer identity, advertised capabilities, wire limit, and three
// independently enforced timeout phases aligned with the lower-level helpers.
#[allow(clippy::too_many_arguments)]
pub async fn connect_peer_session(
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_verified_pieces: &[bool],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<(Handshake, PeerSession<PeerTransport>), Box<dyn Error>> {
    connect_peer_session_with_listen_port(
        peer,
        info_hash,
        local_peer_id,
        local_metadata_size,
        None,
        local_verified_pieces,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn connect_peer_session_with_listen_port(
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: Option<u16>,
    local_verified_pieces: &[bool],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<(Handshake, PeerSession<PeerTransport>), Box<dyn Error>> {
    connect_peer_session_with_ports(
        peer,
        info_hash,
        local_peer_id,
        local_metadata_size,
        local_listen_port,
        None,
        local_verified_pieces,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn connect_peer_session_with_ports(
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: Option<u16>,
    local_dht_port: Option<u16>,
    local_verified_pieces: &[bool],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<(Handshake, PeerSession<PeerTransport>), Box<dyn Error>> {
    connect_peer_session_with_policy(
        peer,
        info_hash,
        local_peer_id,
        local_metadata_size,
        local_listen_port,
        local_dht_port,
        true,
        false,
        local_verified_pieces,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn connect_peer_session_with_policy(
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: Option<u16>,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    local_verified_pieces: &[bool],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<(Handshake, PeerSession<PeerTransport>), Box<dyn Error>> {
    if peer.peer_id == Some(local_peer_id) {
        return Err("peer id matches local peer id".into());
    }
    let stream = connect_to_peer(peer, connection_timeout).await?;
    let (handshake, mut session) = establish_outbound_peer_session_with_policy(
        PeerTransport::from(stream),
        peer.peer_id,
        info_hash,
        local_peer_id,
        local_metadata_size,
        local_listen_port,
        local_dht_port,
        allow_pex,
        enable_v2,
        local_verified_pieces,
        max_message_length,
        handshake_timeout,
        message_timeout,
    )
    .await?;
    if let Ok(peer_ip) = peer.ip.parse() {
        session
            .configure_allowed_fast(info_hash, peer_ip, local_verified_pieces.len())
            .await?;
    }
    Ok((handshake, session))
}

/// Completes the outbound BitTorrent handshake over an already-connected transport.
#[allow(clippy::too_many_arguments)]
pub async fn establish_outbound_peer_session_with_policy<S>(
    stream: S,
    expected_peer_id: Option<[u8; 20]>,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: Option<u16>,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    local_verified_pieces: &[bool],
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<(Handshake, PeerSession<S>), Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    establish_outbound_peer_session_with_hash_upgrade_policy(
        stream,
        expected_peer_id,
        info_hash,
        None,
        local_peer_id,
        local_metadata_size,
        local_listen_port,
        local_dht_port,
        allow_pex,
        enable_v2,
        local_verified_pieces,
        max_message_length,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn establish_outbound_peer_session_with_hash_upgrade_policy<S>(
    mut stream: S,
    expected_peer_id: Option<[u8; 20]>,
    info_hash: [u8; 20],
    upgraded_info_hash: Option<[u8; 20]>,
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: Option<u16>,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    local_verified_pieces: &[bool],
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<(Handshake, PeerSession<S>), Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if expected_peer_id == Some(local_peer_id) {
        return Err("peer id matches local peer id".into());
    }
    let (remote_handshake, state) = exchange_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash,
            upgraded_info_hash,
            local_peer_id,
            local_metadata_size,
            local_listen_port,
            local_dht_port,
            allow_pex,
            enable_v2,
            local_verified_pieces: Some(local_verified_pieces),
        },
        expected_peer_id,
        false,
        handshake_timeout,
    )
    .await?;

    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(info_hash);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.mark_outbound();
    session.configure_local_advertisement(local_metadata_size, local_listen_port, allow_pex);
    session.configure_piece_availability(local_verified_pieces.len())?;
    session.announced_pieces = local_verified_pieces.to_vec();
    session.sent_peer_message = local_verified_pieces.iter().any(|piece| *piece)
        || remote_handshake.supports_extension_protocol()
        || remote_handshake.supports_fast_extension()
        || (local_dht_port.is_some() && remote_handshake.supports_dht());
    Ok((remote_handshake, session))
}

pub async fn download_metadata_from_peer(
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_from_peer_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peer,
        info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_metadata_from_peer_with_connector(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_from_peer_with_limit(
        connector,
        peer,
        info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        usize::MAX,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_metadata_from_peer_with_limit(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    metadata_limit: usize,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_with_pex(
        connector,
        peer,
        info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        metadata_limit,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_metadata_with_pex(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    metadata_limit: usize,
    pex: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_with_pex_hash(
        connector,
        peer,
        MetadataInfoHash::V1(info_hash),
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        metadata_limit,
        pex,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_discovery_metadata_with_pex(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    metadata_limit: usize,
    pex: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_with_pex_hash(
        connector,
        peer,
        MetadataInfoHash::DiscoveryWire(info_hash),
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        metadata_limit,
        pex,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn download_metadata_with_pex_hash(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    expected_hash: MetadataInfoHash,
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    metadata_limit: usize,
    pex: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let info_hash = match expected_hash {
        MetadataInfoHash::V1(hash) | MetadataInfoHash::DiscoveryWire(hash) => hash,
        MetadataInfoHash::V2(hash) => crate::metainfo::Metainfo::truncate_v2_info_hash(hash),
    };
    let (_remote, mut stream) = connector
        .connect_host_for_torrent(&peer.ip, peer.port, connection_timeout, info_hash)
        .await?;
    let (remote_handshake, state) = exchange_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash,
            upgraded_info_hash: None,
            local_peer_id,
            local_metadata_size: None,
            local_listen_port: None,
            local_dht_port: None,
            allow_pex: pex.is_some(),
            enable_v2: matches!(
                expected_hash,
                MetadataInfoHash::DiscoveryWire(_) | MetadataInfoHash::V2(_)
            ),
            local_verified_pieces: None,
        },
        peer.peer_id,
        false,
        handshake_timeout,
    )
    .await?;
    if !remote_handshake.supports_extension_protocol() {
        return Err("peer does not support the extension protocol".into());
    }

    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(info_hash);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.defer_piece_availability = true;
    let result = async {
        while session.remote_extension_id(b"ut_metadata").is_none()
            || session.remote_metadata_size().is_none()
        {
            session.receive_next().await?;
        }
        if session
            .remote_metadata_size()
            .is_some_and(|size| size > metadata_limit as u64)
        {
            return Err("metadata exceeds configured size limit".into());
        }
        session.download_metadata_with_hash(expected_hash).await
    }
    .await;
    if let Some(pex) = pex {
        let peers = session
            .take_received_pex_peers()
            .into_iter()
            .filter(crate::magnet::is_usable_magnet_peer)
            .take(32)
            .collect::<Vec<_>>();
        if !peers.is_empty() {
            let _ = pex.try_send(peers);
        }
    }
    result
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_metadata_from_peer(
    peer: &PeerInfo,
    v1_info_hash: [u8; 20],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_hybrid_metadata_from_peer_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peer,
        v1_info_hash,
        v2_wire_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_metadata_from_peer_with_connector(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    v1_info_hash: [u8; 20],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let (_remote, mut stream) = connector
        .connect_host_for_torrent(&peer.ip, peer.port, connection_timeout, v1_info_hash)
        .await?;
    let (remote_handshake, state) = exchange_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash: v1_info_hash,
            upgraded_info_hash: Some(v2_wire_info_hash),
            local_peer_id,
            local_metadata_size: None,
            local_listen_port: None,
            local_dht_port: None,
            allow_pex: true,
            enable_v2: true,
            local_verified_pieces: None,
        },
        peer.peer_id,
        false,
        handshake_timeout,
    )
    .await?;
    if !remote_handshake.supports_extension_protocol() {
        return Err("peer does not support the extension protocol".into());
    }
    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(v1_info_hash);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.defer_piece_availability = true;
    while session.remote_extension_id(b"ut_metadata").is_none()
        || session.remote_metadata_size().is_none()
    {
        session.receive_next().await?;
    }
    session.download_metadata(v1_info_hash).await
}

pub async fn download_v2_metadata_from_peer(
    peer: &PeerInfo,
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_v2_metadata_from_peer_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peer,
        full_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_from_peer_with_connector(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    Ok(
        download_v2_metadata_and_piece_layers_from_peer_with_connector(
            connector,
            peer,
            full_info_hash,
            local_peer_id,
            max_message_length,
            connection_timeout,
            handshake_timeout,
            message_timeout,
        )
        .await?
        .raw_info,
    )
}

#[derive(Debug)]
pub struct V2MetadataDownload {
    pub raw_info: Vec<u8>,
    pub skeleton: MetainfoV2Skeleton,
    pub piece_layers: BTreeMap<[u8; 32], Vec<[u8; 32]>>,
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_and_piece_layers_from_peer(
    peer: &PeerInfo,
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<V2MetadataDownload, Box<dyn Error>> {
    download_v2_metadata_and_piece_layers_from_peer_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peer,
        full_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_and_piece_layers_from_peer_with_connector(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<V2MetadataDownload, Box<dyn Error>> {
    let wire_info_hash = Metainfo::truncate_v2_info_hash(full_info_hash);
    let (_remote, mut stream) = connector
        .connect_host_for_torrent(&peer.ip, peer.port, connection_timeout, wire_info_hash)
        .await?;
    let (remote_handshake, state) = exchange_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash: wire_info_hash,
            upgraded_info_hash: None,
            local_peer_id,
            local_metadata_size: None,
            local_listen_port: None,
            local_dht_port: None,
            allow_pex: true,
            enable_v2: true,
            local_verified_pieces: None,
        },
        peer.peer_id,
        false,
        handshake_timeout,
    )
    .await?;
    if !remote_handshake.supports_v2() {
        return Err("peer does not advertise BitTorrent v2 support".into());
    }
    if !remote_handshake.supports_extension_protocol() {
        return Err("peer does not support the extension protocol".into());
    }
    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(wire_info_hash);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.defer_piece_availability = true;
    while session.remote_extension_id(b"ut_metadata").is_none()
        || session.remote_metadata_size().is_none()
    {
        session.receive_next().await?;
    }
    let raw_info = session.download_v2_metadata(full_info_hash).await?;
    let skeleton = MetainfoV2::skeleton_from_raw_info(&raw_info)?;
    session.configure_piece_availability(skeleton.piece_count())?;
    let piece_layers = session.download_v2_piece_layers(&skeleton).await?;
    Ok(V2MetadataDownload {
        raw_info,
        skeleton,
        piece_layers,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_piece_layers_from_peer(
    peer: &PeerInfo,
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    skeleton: &MetainfoV2Skeleton,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<BTreeMap<[u8; 32], Vec<[u8; 32]>>, Box<dyn Error>> {
    download_hybrid_piece_layers_from_peer_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peer,
        v2_wire_info_hash,
        local_peer_id,
        skeleton,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_piece_layers_from_peer_with_connector(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    skeleton: &MetainfoV2Skeleton,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<BTreeMap<[u8; 32], Vec<[u8; 32]>>, Box<dyn Error>> {
    let (_remote, mut stream) = connector
        .connect_host_for_torrent(&peer.ip, peer.port, connection_timeout, v2_wire_info_hash)
        .await?;
    let (remote_handshake, state) = exchange_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash: v2_wire_info_hash,
            upgraded_info_hash: None,
            local_peer_id,
            local_metadata_size: None,
            local_listen_port: None,
            local_dht_port: None,
            allow_pex: true,
            enable_v2: true,
            local_verified_pieces: None,
        },
        peer.peer_id,
        false,
        handshake_timeout,
    )
    .await?;
    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(v2_wire_info_hash);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.configure_piece_availability(skeleton.piece_count())?;
    session.download_v2_piece_layers(skeleton).await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_piece_layers_from_candidates(
    peers: &[PeerInfo],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    skeleton: &MetainfoV2Skeleton,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<BTreeMap<[u8; 32], Vec<[u8; 32]>>, Box<dyn Error>> {
    download_hybrid_piece_layers_from_candidates_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peers,
        v2_wire_info_hash,
        local_peer_id,
        skeleton,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

const MAX_CONCURRENT_CANDIDATE_DOWNLOADS: usize = 8;
const MAX_CANDIDATE_FAILURE_SUMMARY_ENTRIES: usize = 8;
const MAX_CANDIDATE_ENDPOINT_SUMMARY_CHARS: usize = 96;
const MAX_CANDIDATE_ERROR_SUMMARY_CHARS: usize = 256;

type CandidateDownloadFuture<T> =
    std::pin::Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'static>>;

#[derive(Default)]
struct CandidateFailureSummary {
    entries: Vec<String>,
    omitted: usize,
}

impl CandidateFailureSummary {
    fn push(&mut self, peer: &PeerInfo, error: &str) {
        let endpoint = format!("{}:{}", peer.ip, peer.port);
        self.push_entry(format!(
            "{}: {}",
            truncate_candidate_summary(&endpoint, MAX_CANDIDATE_ENDPOINT_SUMMARY_CHARS),
            truncate_candidate_summary(error, MAX_CANDIDATE_ERROR_SUMMARY_CHARS)
        ));
    }

    fn push_task_error(&mut self, error: &tokio::task::JoinError) {
        self.push_entry(format!(
            "candidate task failed: {}",
            truncate_candidate_summary(&error.to_string(), MAX_CANDIDATE_ERROR_SUMMARY_CHARS)
        ));
    }

    fn push_entry(&mut self, entry: String) {
        if self.entries.len() < MAX_CANDIDATE_FAILURE_SUMMARY_ENTRIES {
            self.entries.push(entry);
        } else {
            self.omitted = self.omitted.saturating_add(1);
        }
    }

    fn render(&self, prefix: &str) -> String {
        let entries = self.entries.join("; ");
        match (entries.is_empty(), self.omitted) {
            (true, 0) => prefix.to_owned(),
            (true, omitted) => format!("{prefix}: {omitted} omitted"),
            (false, 0) => format!("{prefix}: {entries}"),
            (false, omitted) => format!("{prefix}: {entries}; {omitted} omitted"),
        }
    }
}

fn truncate_candidate_summary(value: &str, max_chars: usize) -> String {
    let mut chars = value.chars();
    let mut summary: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        summary.push('…');
    }
    summary
}

async fn download_first_valid_candidate<T, F>(
    peers: &[PeerInfo],
    empty_error: &'static str,
    all_failed_prefix: &'static str,
    mut download: F,
) -> Result<T, Box<dyn Error>>
where
    T: Send + 'static,
    F: FnMut(PeerInfo) -> CandidateDownloadFuture<T>,
{
    if peers.is_empty() {
        return Err(empty_error.into());
    }
    let mut tasks = tokio::task::JoinSet::new();
    let mut next_peer = 0;
    while next_peer < peers.len() && tasks.len() < MAX_CONCURRENT_CANDIDATE_DOWNLOADS {
        let peer = peers[next_peer].clone();
        let future = download(peer.clone());
        tasks.spawn(async move { (peer, future.await) });
        next_peer += 1;
    }

    let mut failures = CandidateFailureSummary::default();
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok((_peer, Ok(downloaded))) => {
                tasks.abort_all();
                return Ok(downloaded);
            }
            Ok((peer, Err(error))) => failures.push(&peer, &error),
            Err(error) => failures.push_task_error(&error),
        }
        if next_peer < peers.len() {
            let peer = peers[next_peer].clone();
            let future = download(peer.clone());
            tasks.spawn(async move { (peer, future.await) });
            next_peer += 1;
        }
    }
    Err(failures.render(all_failed_prefix).into())
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_piece_layers_from_candidates_with_connector(
    connector: &OutboundPeerConnector,
    peers: &[PeerInfo],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    skeleton: &MetainfoV2Skeleton,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<BTreeMap<[u8; 32], Vec<[u8; 32]>>, Box<dyn Error>> {
    let connector = connector.clone();
    let skeleton = std::sync::Arc::new(skeleton.clone());
    download_first_valid_candidate(
        peers,
        "all hybrid piece-layer peers failed: ",
        "all hybrid piece-layer peers failed",
        move |peer| {
            let connector = connector.clone();
            let skeleton = std::sync::Arc::clone(&skeleton);
            Box::pin(async move {
                download_hybrid_piece_layers_from_peer_with_connector(
                    &connector,
                    &peer,
                    v2_wire_info_hash,
                    local_peer_id,
                    &skeleton,
                    max_message_length,
                    connection_timeout,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())
            })
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_metadata_from_candidates(
    peers: &[PeerInfo],
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_from_candidates_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peers,
        info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_metadata_from_candidates_with_connector(
    connector: &OutboundPeerConnector,
    peers: &[PeerInfo],
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let connector = connector.clone();
    download_first_valid_candidate(
        peers,
        "no metadata peer candidates",
        "all metadata peers failed",
        move |peer| {
            let connector = connector.clone();
            Box::pin(async move {
                download_metadata_from_peer_with_connector(
                    &connector,
                    &peer,
                    info_hash,
                    local_peer_id,
                    max_message_length,
                    connection_timeout,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())
            })
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_metadata_from_candidates(
    peers: &[PeerInfo],
    v1_info_hash: [u8; 20],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_hybrid_metadata_from_candidates_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peers,
        v1_info_hash,
        v2_wire_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_metadata_from_candidates_with_connector(
    connector: &OutboundPeerConnector,
    peers: &[PeerInfo],
    v1_info_hash: [u8; 20],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let connector = connector.clone();
    download_first_valid_candidate(
        peers,
        "no metadata peer candidates",
        "all metadata peers failed",
        move |peer| {
            let connector = connector.clone();
            Box::pin(async move {
                download_hybrid_metadata_from_peer_with_connector(
                    &connector,
                    &peer,
                    v1_info_hash,
                    v2_wire_info_hash,
                    local_peer_id,
                    max_message_length,
                    connection_timeout,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())
            })
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_and_piece_layers_from_candidates(
    peers: &[PeerInfo],
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<V2MetadataDownload, Box<dyn Error>> {
    download_v2_metadata_and_piece_layers_from_candidates_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peers,
        full_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_and_piece_layers_from_candidates_with_connector(
    connector: &OutboundPeerConnector,
    peers: &[PeerInfo],
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<V2MetadataDownload, Box<dyn Error>> {
    let connector = connector.clone();
    download_first_valid_candidate(
        peers,
        "no v2 metadata peer candidates",
        "all v2 metadata peers failed",
        move |peer| {
            let connector = connector.clone();
            Box::pin(async move {
                download_v2_metadata_and_piece_layers_from_peer_with_connector(
                    &connector,
                    &peer,
                    full_info_hash,
                    local_peer_id,
                    max_message_length,
                    connection_timeout,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())
            })
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_from_candidates(
    peers: &[PeerInfo],
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_v2_metadata_from_candidates_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peers,
        full_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_from_candidates_with_connector(
    connector: &OutboundPeerConnector,
    peers: &[PeerInfo],
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    Ok(
        download_v2_metadata_and_piece_layers_from_candidates_with_connector(
            connector,
            peers,
            full_info_hash,
            local_peer_id,
            max_message_length,
            connection_timeout,
            handshake_timeout,
            message_timeout,
        )
        .await?
        .raw_info,
    )
}

// Mirror the lower-level inbound handshake inputs while supplying the default
// listen-port, DHT-port, and PEX policy used by this convenience entry point.
#[allow(clippy::too_many_arguments)]
pub async fn accept_peer_session(
    stream: TcpStream,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_verified_pieces: &[bool],
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<(Handshake, PeerSession<TcpStream>), Box<dyn Error>> {
    let peer_ip = stream.peer_addr()?.ip();
    let (handshake, mut session) = accept_peer_session_with_listen_port(
        stream,
        info_hash,
        local_peer_id,
        local_metadata_size,
        None,
        None,
        true,
        false,
        local_verified_pieces,
        max_message_length,
        handshake_timeout,
        message_timeout,
    )
    .await?;
    session
        .configure_allowed_fast(info_hash, peer_ip, local_verified_pieces.len())
        .await?;
    Ok((handshake, session))
}

#[allow(clippy::too_many_arguments)]
async fn accept_peer_session_with_listen_port<S>(
    mut stream: S,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: Option<u16>,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    local_verified_pieces: &[bool],
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<(Handshake, PeerSession<S>), Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (remote_handshake, state) = exchange_inbound_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash,
            upgraded_info_hash: None,
            local_peer_id,
            local_metadata_size,
            local_listen_port,
            local_dht_port,
            allow_pex,
            enable_v2,
            local_verified_pieces: Some(local_verified_pieces),
        },
        handshake_timeout,
    )
    .await?;

    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(info_hash);
    session.configure_local_advertisement(local_metadata_size, local_listen_port, allow_pex);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.configure_piece_availability(local_verified_pieces.len())?;
    session.announced_pieces = local_verified_pieces.to_vec();
    session.sent_peer_message = local_verified_pieces.iter().any(|piece| *piece)
        || remote_handshake.supports_extension_protocol()
        || remote_handshake.supports_fast_extension();
    Ok((remote_handshake, session))
}

#[allow(clippy::too_many_arguments)]
async fn accept_routed_peer_session(
    routed: RoutedInboundPeer,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: u16,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    local_verified_pieces: &[bool],
    max_message_length: usize,
    message_timeout: Duration,
) -> Result<(SocketAddr, Handshake, PeerSession<PeerTransport>), Box<dyn Error>> {
    let RoutedInboundPeer {
        stream,
        remote_address,
        handshake,
    } = routed;
    let mut stream = stream;
    let (remote_handshake, state) = complete_inbound_handshake_and_initial_messages(
        &mut stream,
        handshake,
        PeerHandshakeConfig {
            info_hash,
            upgraded_info_hash: None,
            local_peer_id,
            local_metadata_size,
            local_listen_port: Some(local_listen_port),
            local_dht_port,
            allow_pex,
            enable_v2,
            local_verified_pieces: Some(local_verified_pieces),
        },
    )
    .await?;
    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(info_hash);
    session.configure_local_advertisement(local_metadata_size, Some(local_listen_port), allow_pex);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.configure_piece_availability(local_verified_pieces.len())?;
    session.announced_pieces = local_verified_pieces.to_vec();
    session
        .configure_allowed_fast(info_hash, remote_address.ip(), local_verified_pieces.len())
        .await?;
    session.sent_peer_message = local_verified_pieces.iter().any(|piece| *piece)
        || remote_handshake.supports_extension_protocol()
        || remote_handshake.supports_fast_extension();
    Ok((remote_address, remote_handshake, session))
}

#[allow(clippy::too_many_arguments)]
pub async fn accept_routed_peer_sessions_until_shutdown<'a>(
    routed_peers: &mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: u16,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    inventory: impl Into<PeerInventory<'a>>,
    max_message_length: usize,
    message_timeout: Duration,
    accepted_peers: tokio::sync::mpsc::Sender<(SocketAddr, Handshake, PeerSession<PeerTransport>)>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    tracker_generation: Option<tokio::sync::watch::Receiver<u64>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<u64, Box<dyn Error>> {
    let inventory = inventory.into();
    let mut accepted_count = 0_u64;
    loop {
        if *shutdown.borrow() {
            return Ok(accepted_count);
        }
        let session_permit = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(accepted_count);
                }
                continue;
            }
            permit = std::sync::Arc::clone(&session_slots).acquire_owned() => {
                permit.map_err(|_| "peer session semaphore is closed")?
            }
        };
        let channel_permit = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(accepted_count);
                }
                continue;
            }
            permit = accepted_peers.reserve() => {
                permit.map_err(|_| "inbound peer session receiver is closed")?
            }
        };
        let Some(routed) = (tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(accepted_count);
                }
                continue;
            }
            routed = routed_peers.recv() => routed,
        }) else {
            return Ok(accepted_count);
        };
        let local_verified_pieces = inventory.snapshot().await;
        let remote_address = routed.remote_address;
        match accept_routed_peer_session(
            routed,
            info_hash,
            local_peer_id,
            local_metadata_size,
            local_listen_port,
            local_dht_port,
            allow_pex,
            enable_v2,
            &local_verified_pieces,
            max_message_length,
            message_timeout,
        )
        .await
        {
            Ok((address, handshake, mut session)) => {
                session.set_admission_permit(session_permit);
                if let Some(generation) = &tracker_generation {
                    session.set_tracker_generation(*generation.borrow());
                }
                channel_permit.send((address, handshake, session));
                accepted_count = accepted_count
                    .checked_add(1)
                    .ok_or("accepted peer count overflow")?;
            }
            Err(error) => {
                tracing::warn!(peer = %remote_address, %error, "routed inbound peer handshake failed");
            }
        }
    }
}

// Accept one TCP stream and forward the same explicit inbound protocol limits
// while deriving the advertised listen port from the bound listener.
#[allow(clippy::too_many_arguments)]
pub async fn accept_next_peer_session(
    listener: &TcpListener,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_verified_pieces: &[bool],
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<(SocketAddr, Handshake, PeerSession<TcpStream>), Box<dyn Error>> {
    let (stream, remote_address) = listener.accept().await?;
    let (remote_handshake, session) = accept_peer_session_with_listen_port(
        stream,
        info_hash,
        local_peer_id,
        local_metadata_size,
        Some(listener.local_addr()?.port()),
        None,
        true,
        false,
        local_verified_pieces,
        max_message_length,
        handshake_timeout,
        message_timeout,
    )
    .await?;
    Ok((remote_address, remote_handshake, session))
}

// Keep the handshake capabilities and the independently closing admission,
// concurrency, tracker-generation, and shutdown channels explicit. This also
// mirrors the routed inbound listener lifecycle.
#[allow(clippy::too_many_arguments)]
pub async fn accept_peer_sessions_until_shutdown<'a>(
    listener: &TcpListener,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    inventory: impl Into<PeerInventory<'a>>,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    accepted_peers: tokio::sync::mpsc::Sender<(SocketAddr, Handshake, PeerSession<PeerTransport>)>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    tracker_generation: Option<tokio::sync::watch::Receiver<u64>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<u64, Box<dyn Error>> {
    let inventory = inventory.into();
    let mut accepted_count = 0_u64;
    let local_listen_port = listener.local_addr()?.port();
    loop {
        if *shutdown.borrow() {
            return Ok(accepted_count);
        }
        let session_permit = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(accepted_count);
                }
                continue;
            }
            permit = std::sync::Arc::clone(&session_slots).acquire_owned() => {
                permit.map_err(|_| "peer session semaphore is closed")?
            }
        };
        let channel_permit = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(accepted_count);
                }
                continue;
            }
            permit = accepted_peers.reserve() => {
                permit.map_err(|_| "inbound peer session receiver is closed")?
            }
        };
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(accepted_count);
                }
            }
            accepted = async {
                let (stream, remote_address) = listener.accept().await
                    .map_err(|error| format!("failed to accept peer connection: {error}"))?;
                let local_verified_pieces = inventory.snapshot().await;
                let session = accept_peer_session_with_listen_port(
                    PeerTransport::from(stream),
                    info_hash,
                    local_peer_id,
                    local_metadata_size,
                    Some(local_listen_port),
                    local_dht_port,
                    allow_pex,
                    enable_v2,
                    &local_verified_pieces,
                    max_message_length,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| (remote_address, error.to_string()));
                Ok::<_, String>((remote_address, session))
            } => {
                let (address, session) =
                    accepted.map_err(|error| -> Box<dyn Error> { error.into() })?;
                match session {
                    Ok((handshake, mut session)) => {
                        session.set_admission_permit(session_permit);
                        if let Some(generation) = &tracker_generation {
                            session.set_tracker_generation(*generation.borrow());
                        }
                        channel_permit.send((address, handshake, session));
                        accepted_count = accepted_count
                            .checked_add(1)
                            .ok_or("accepted peer count overflow")?;
                    }
                    Err((address, error)) => {
                        tracing::warn!(peer = %address, %error, "inbound peer handshake failed");
                    }
                }
            }
        }
    }
}

#[derive(Clone)]
struct PexPeerRegistry {
    peers: std::sync::Arc<tokio::sync::Mutex<BTreeMap<SocketAddr, u8>>>,
    events: tokio::sync::broadcast::Sender<PexPeerEvent>,
}

impl PexPeerRegistry {
    fn new() -> Self {
        let (events, _) = tokio::sync::broadcast::channel(256);
        Self {
            peers: std::sync::Arc::new(tokio::sync::Mutex::new(BTreeMap::new())),
            events,
        }
    }

    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<PexPeerEvent> {
        self.events.subscribe()
    }

    async fn register(&self, address: SocketAddr, flags: u8) -> Vec<(SocketAddr, u8)> {
        let mut peers = self.peers.lock().await;
        if peers.contains_key(&address) {
            return Vec::new();
        }
        let existing = peers
            .iter()
            .map(|(address, flags)| (*address, *flags))
            .collect();
        peers.insert(address, flags);
        drop(peers);
        let _ = self.events.send(PexPeerEvent::Connected(address, flags));
        existing
    }

    async fn unregister(&self, address: SocketAddr) {
        if self.peers.lock().await.remove(&address).is_some() {
            let _ = self.events.send(PexPeerEvent::Disconnected(address));
        }
    }
}

// Keep scheduler input, shared state, capacity, observations, discovery outputs,
// tracker generation, and shutdown as independently closing async channels.
#[allow(clippy::too_many_arguments)]
pub async fn run_peer_sessions<S>(
    mut accepted_peers: tokio::sync::mpsc::Receiver<(SocketAddr, Handshake, PeerSession<S>)>,
    shared: std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>,
    max_concurrent_sessions: usize,
    active_sessions: tokio::sync::watch::Sender<usize>,
    peer_batches: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
    dht_candidates: Option<tokio::sync::mpsc::Sender<SocketAddr>>,
    tracker_generation: Option<tokio::sync::watch::Receiver<u64>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<Vec<PeerSessionTaskResult>, String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    if max_concurrent_sessions == 0 {
        return Err("peer session concurrency limit must be positive".to_string());
    }
    let task_id = {
        let mut state = shared.lock().await;
        state.partial_downloads.store = state
            .file_manager
            .dir_path
            .as_ref()
            .map(|root| PartialPieceStore::new(root.into(), &state.file_manager.id));
        state.partial_downloads.shutdown = Some(shutdown.clone());
        state.file_manager.id.clone()
    };
    let mut tasks = tokio::task::JoinSet::new();
    let mut results = Vec::new();
    let pex_registry = PexPeerRegistry::new();
    let mut upload_slot_interval = tokio::time::interval(UPLOAD_SLOT_RESELECT_INTERVAL);
    upload_slot_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    upload_slot_interval.tick().await;
    loop {
        if *shutdown.borrow() {
            break;
        }
        if tasks.len() >= max_concurrent_sessions {
            tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                _ = upload_slot_interval.tick() => {
                    let mut shared = shared.lock().await;
                    let mode = upload_slot_mode(shared.file_manager.left);
                    shared.upload_slots.set_mode(mode);
                    shared.upload_slots.tick();
                }
                joined = tasks.join_next() => {
                    if let Some(joined) = joined {
                        let result = peer_session_task_result(joined, &task_id);
                        push_bounded_peer_result(&mut results, result);
                        active_sessions.send_replace(tasks.len());
                    }
                }
            }
            continue;
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = upload_slot_interval.tick() => {
                let mut shared = shared.lock().await;
                let mode = upload_slot_mode(shared.file_manager.left);
                shared.upload_slots.set_mode(mode);
                shared.upload_slots.tick();
            }
            accepted = accepted_peers.recv() => {
                let Some((remote_address, handshake, mut session)) = accepted else {
                    break;
                };
                let shared = std::sync::Arc::clone(&shared);
                let availability_id = shared
                    .lock()
                    .await
                    .allocate_availability_id()
                    .map_err(|error| error.to_string())?;
                let transport = (&session.stream as &dyn std::any::Any).downcast_ref::<PeerTransport>().map(|stream| stream.kind().to_string()).unwrap_or_else(|| "generic".to_string());
                shared
                    .lock()
                    .await
                    .active_peers
                    .insert(availability_id, session.active_peer(remote_address, handshake.peer_id, &transport));
                let session_shutdown = shutdown.clone();
                let peer_batches = peer_batches.clone();
                let dht_candidates = dht_candidates.clone();
                let mut tracker_generation = tracker_generation.clone();
                let session_generation = session.tracker_generation.or_else(|| {
                    tracker_generation
                        .as_ref()
                        .map(|generation| *generation.borrow())
                });
                let pex_registry = pex_registry.clone();
                let span = tracing::info_span!("peer_session", task_id = %task_id,
                    wire_info_hash = %hex::encode(handshake.info_hash),
                    session_id = availability_id, peer = %remote_address, transport = %transport);
                let result_span = span.clone();
                tasks.spawn(async move {
                    let pex_address = session.pex_address(remote_address);
                    let pex_context = tracker_generation
                        .is_none()
                        .then(|| (remote_address, pex_registry.clone()));
                    let session_started = tokio::time::Instant::now();
                    let result = {
                        let mut session_shutdown = session_shutdown.clone();
                        let (graceful_stop, stop_receiver) = tokio::sync::watch::channel(*session_shutdown.borrow());
                        let run = async { session.run_with_shared_state_and_pex(
                            &shared,
                            peer_batches.as_ref(),
                            dht_candidates.as_ref(),
                            stop_receiver,
                            pex_context,
                            availability_id,
                        ).await.map_err(|error| error.to_string()) };
                        tokio::pin!(run);
                        loop {
                            tokio::select! {
                                result = &mut run => break result,
                                changed = session_shutdown.changed() => {
                                    if changed.is_err() || *session_shutdown.borrow() {
                                        graceful_stop.send_replace(true);
                                        break run.await;
                                    }
                                }
                                changed = async {
                                    tracker_generation.as_mut().unwrap().changed().await
                                }, if tracker_generation.is_some() => {
                                    if changed.is_err()
                                        || tracker_generation.as_ref().is_some_and(|generation| {
                                            Some(*generation.borrow()) != session_generation
                                        })
                                    {
                                        break finish_private_tracker_session(
                                            &session_shutdown, &graceful_stop, run,
                                        ).await;
                                    }
                                }
                            }
                        }
                    };
                    let neutral = *session_shutdown.borrow()
                        || shared.lock().await.file_manager.left == 0
                        || tracker_generation.as_ref().is_some_and(|generation| Some(*generation.borrow()) != session_generation)
                        || matches!(session.wait_stage, "payload_wait" | "payload_write" | "checkpoint");
                    let persistence = session.finish_peer_attempt(neutral).await;
                    let result = persistence.and(result);
                    shared
                        .lock()
                        .await
                        .piece_availability
                        .remove_peer(availability_id);
                    shared
                        .lock()
                        .await
                        .unregister_super_seed_peer(availability_id);
                    shared.lock().await.upload_slots.unregister(availability_id);
                    shared.lock().await.remove_tex_session(availability_id);
                    shared.lock().await.active_peers.remove(&availability_id);
                    let result = match session.cache_and_release_v1(&mut *shared.lock().await) {
                        Ok(()) => result,
                        Err(error) => Err(error.to_string()),
                    };
                    session.report_session(remote_address, &transport, session_started.elapsed(), result.is_err());
                    if let Some(address) = pex_address {
                        pex_registry.unregister(address).await;
                    } else if let Some(address) = session.pex_address(remote_address) {
                        pex_registry.unregister(address).await;
                    }
                    (result_span, PeerSessionTaskResult {
                        remote_address,
                        remote_peer_id: handshake.peer_id,
                        result,
                    })
                }.instrument(span));
                active_sessions.send_replace(tasks.len());
            }
            joined = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(joined) = joined {
                    let result = peer_session_task_result(joined, &task_id);
                    push_bounded_peer_result(&mut results, result);
                    active_sessions.send_replace(tasks.len());
                }
            }
        }
    }

    while let Some(joined) = tasks.join_next().await {
        let result = peer_session_task_result(joined, &task_id);
        push_bounded_peer_result(&mut results, result);
        active_sessions.send_replace(tasks.len());
    }
    let partials = { std::mem::take(&mut shared.lock().await.partial_downloads) };
    let persistence = persist_partial_cache(partials).await;
    if let Err(error) = &persistence {
        shared.lock().await.partial_downloads.persistence_error = Some(error.clone());
    }
    persistence?;
    Ok(results)
}

async fn finish_private_tracker_session(
    shutdown: &tokio::sync::watch::Receiver<bool>,
    graceful_stop: &tokio::sync::watch::Sender<bool>,
    run: impl std::future::Future<Output = Result<PeerSessionStats, String>>,
) -> Result<PeerSessionStats, String> {
    // Shutdown drops the private Tracker reducer and its generation sender.
    // If both watch branches are ready, preserve normal shutdown (and its
    // cleanup errors) rather than misreporting the closed sender as a switch.
    let stopping = *shutdown.borrow() || shutdown.has_changed().is_err();
    graceful_stop.send_replace(true);
    let result = run.await;
    if stopping {
        result
    } else {
        Err("private tracker switched; closing peer session".to_string())
    }
}

fn push_bounded_peer_result(
    results: &mut Vec<PeerSessionTaskResult>,
    result: PeerSessionTaskResult,
) {
    if results.len() == 4096 {
        results.remove(0);
    }
    results.push(result);
}

pub async fn run_v2_peer_sessions<S>(
    mut ready_peers: tokio::sync::mpsc::Receiver<(SocketAddr, Handshake, PeerSession<S>)>,
    shared: std::sync::Arc<tokio::sync::Mutex<SharedV2DownloadState>>,
    max_concurrent_sessions: usize,
    active_sessions: tokio::sync::watch::Sender<usize>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<Vec<PeerSessionTaskResult>, String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    if max_concurrent_sessions == 0 {
        return Err("v2 peer session concurrency limit must be positive".to_owned());
    }
    let task_id = {
        let mut state = shared.lock().await;
        state.partial_downloads.store = Some(PartialPieceStore::new(
            state.file_manager.download_directory.clone(),
            &state.file_manager.id,
        ));
        state.partial_downloads.shutdown = Some(shutdown.clone());
        state.file_manager.id.clone()
    };
    let mut tasks = tokio::task::JoinSet::new();
    let mut results = Vec::new();
    let mut upload_slot_interval = tokio::time::interval(UPLOAD_SLOT_RESELECT_INTERVAL);
    upload_slot_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    upload_slot_interval.tick().await;
    loop {
        if *shutdown.borrow() {
            break;
        }
        if tasks.len() >= max_concurrent_sessions {
            tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                _ = upload_slot_interval.tick() => {
                    let mut shared = shared.lock().await;
                    let mode = upload_slot_mode(shared.file_manager.left);
                    shared.upload_slots.set_mode(mode);
                    shared.upload_slots.tick();
                }
                joined = tasks.join_next() => {
                    if let Some(joined) = joined {
                        push_bounded_peer_result(&mut results, peer_session_task_result(joined, &task_id));
                        active_sessions.send_replace(tasks.len());
                    }
                }
            }
            continue;
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = upload_slot_interval.tick() => {
                let mut shared = shared.lock().await;
                let mode = upload_slot_mode(shared.file_manager.left);
                shared.upload_slots.set_mode(mode);
                shared.upload_slots.tick();
            }
            ready = ready_peers.recv() => {
                let Some((remote_address, handshake, mut session)) = ready else {
                    break;
                };
                let shared = std::sync::Arc::clone(&shared);
                let availability_id = shared
                    .lock()
                    .await
                    .allocate_availability_id()
                    .map_err(|error| error.to_string())?;
                let transport = (&session.stream as &dyn std::any::Any).downcast_ref::<PeerTransport>().map(|stream| stream.kind().to_string()).unwrap_or_else(|| "generic".to_string());
                shared
                    .lock()
                    .await
                    .active_peers
                    .insert(availability_id, session.active_peer(remote_address, handshake.peer_id, &transport));
                let session_shutdown = shutdown.clone();
                let span = tracing::info_span!("peer_session", task_id = %task_id,
                    wire_info_hash = %hex::encode(handshake.info_hash),
                    session_id = availability_id, peer = %remote_address, transport = %transport);
                let result_span = span.clone();
                tasks.spawn(async move {
                    let session_started = tokio::time::Instant::now();
                    let result = session
                        .run_with_shared_v2_state(&shared, session_shutdown.clone(), availability_id)
                        .await
                        .map_err(|error| error.to_string());
                    let state = shared.lock().await;
                    let neutral = *session_shutdown.borrow() || state.file_manager.left == 0
                        || session.tracker_generation.is_some_and(|generation| generation != state.tracker_generation)
                        || matches!(session.wait_stage, "payload_wait" | "payload_write" | "checkpoint");
                    drop(state);
                    let persistence = session.finish_peer_attempt(neutral).await;
                    let result = persistence.and(result);
                    session.report_session(remote_address, &transport, session_started.elapsed(), result.is_err());
                    shared.lock().await.remove_tex_session(availability_id);
                    shared.lock().await.active_peers.remove(&availability_id);
                    (result_span, PeerSessionTaskResult {
                        remote_address,
                        remote_peer_id: handshake.peer_id,
                        result,
                    })
                }.instrument(span));
                active_sessions.send_replace(tasks.len());
            }
            joined = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(joined) = joined {
                    push_bounded_peer_result(&mut results, peer_session_task_result(joined, &task_id));
                    active_sessions.send_replace(tasks.len());
                }
            }
        }
    }

    while let Some(joined) = tasks.join_next().await {
        push_bounded_peer_result(&mut results, peer_session_task_result(joined, &task_id));
        active_sessions.send_replace(tasks.len());
    }
    let partials = { std::mem::take(&mut shared.lock().await.partial_downloads) };
    let persistence = persist_partial_cache(partials).await;
    if let Err(error) = &persistence {
        shared.lock().await.partial_downloads.persistence_error = Some(error.clone());
    }
    persistence?;
    Ok(results)
}

fn peer_session_task_result(
    joined: Result<(tracing::Span, PeerSessionTaskResult), tokio::task::JoinError>,
    task_id: &str,
) -> PeerSessionTaskResult {
    let (span, result) = match joined {
        Ok(result) => result,
        Err(error) => (
            tracing::info_span!("peer_session_join", %task_id),
            PeerSessionTaskResult {
                remote_address: SocketAddr::from(([0, 0, 0, 0], 0)),
                remote_peer_id: [0; 20],
                result: Err(format!("peer session task failed: {error}")),
            },
        ),
    };
    let _entered = span.enter();
    match &result.result {
        Ok(stats) => tracing::info!(
            peer = %result.remote_address,
            received_messages = stats.received_messages,
            downloaded_pieces = stats.downloaded_pieces,
            uploaded_blocks = stats.uploaded_blocks,
            "peer session ended"
        ),
        Err(error) => tracing::error!(
            peer = %result.remote_address,
            %error,
            "peer session failed"
        ),
    }
    result
}

// Keep this convenience wrapper aligned with `run_peer_service`: it builds the
// default shared counters/channels and adds only the initial-session feed.
#[allow(clippy::too_many_arguments)]
pub async fn run_inbound_peer_service(
    listener: &TcpListener,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    file: FileItem,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_inbound_sessions: usize,
    initial_sessions: Vec<(SocketAddr, Handshake, PeerSession<PeerTransport>)>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<PeerServiceResult, Box<dyn Error>> {
    let (accepted_sender, accepted_receiver) =
        tokio::sync::mpsc::channel(max_inbound_sessions.max(1));
    let session_slots = std::sync::Arc::new(tokio::sync::Semaphore::new(max_inbound_sessions));
    let initial_sender = accepted_sender.clone();
    let initial_slots = std::sync::Arc::clone(&session_slots);
    let feed_initial = async move {
        for (address, handshake, mut session) in initial_sessions {
            let permit = std::sync::Arc::clone(&initial_slots)
                .acquire_owned()
                .await
                .map_err(|_| "peer session semaphore is closed")?;
            session.set_admission_permit(permit);
            initial_sender
                .send((address, handshake, session))
                .await
                .map_err(|_| "peer session receiver is closed")?;
        }
        Ok::<(), Box<dyn Error>>(())
    };
    let (transfer_stats, _) = tokio::sync::watch::channel(TrackerTransferStats {
        downloaded: file.downloaded,
        uploaded: file.uploaded,
        left: file.left,
    });
    let (active_sessions, _) = tokio::sync::watch::channel(0);
    let service = run_peer_service(
        listener,
        info_hash,
        local_peer_id,
        None,
        None,
        file,
        max_message_length,
        handshake_timeout,
        message_timeout,
        max_inbound_sessions,
        accepted_sender,
        accepted_receiver,
        session_slots,
        transfer_stats,
        active_sessions,
        None,
        shutdown,
    );
    let (feed_result, service_result) = tokio::join!(feed_initial, service);
    feed_result?;
    service_result
}

#[allow(clippy::too_many_arguments)]
pub async fn run_peer_service(
    listener: &TcpListener,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    verified_metadata: Option<Vec<u8>>,
    file_manager: Option<std::sync::Arc<RuntimeDataManager>>,
    file: FileItem,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_scheduled_sessions: usize,
    accepted_sender: tokio::sync::mpsc::Sender<(SocketAddr, Handshake, PeerSession<PeerTransport>)>,
    accepted_receiver: tokio::sync::mpsc::Receiver<(
        SocketAddr,
        Handshake,
        PeerSession<PeerTransport>,
    )>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    transfer_stats: tokio::sync::watch::Sender<TrackerTransferStats>,
    active_sessions: tokio::sync::watch::Sender<usize>,
    peer_batches: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<PeerServiceResult, Box<dyn Error>> {
    let verified_metadata = verified_metadata.map(std::sync::Arc::<[u8]>::from);
    let shared = std::sync::Arc::new(tokio::sync::Mutex::new(
        SharedDownloadState::new_with_transfer_stats(
            file,
            verified_metadata,
            file_manager,
            transfer_stats,
        ),
    ));
    run_peer_service_with_shared_state(
        listener,
        info_hash,
        local_peer_id,
        None,
        shared,
        max_message_length,
        handshake_timeout,
        message_timeout,
        max_scheduled_sessions,
        accepted_sender,
        accepted_receiver,
        session_slots,
        active_sessions,
        peer_batches,
        None,
        None,
        shutdown,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_peer_service_with_shared_state(
    listener: &TcpListener,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_dht_port: Option<u16>,
    shared: std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_scheduled_sessions: usize,
    accepted_sender: tokio::sync::mpsc::Sender<(SocketAddr, Handshake, PeerSession<PeerTransport>)>,
    accepted_receiver: tokio::sync::mpsc::Receiver<(
        SocketAddr,
        Handshake,
        PeerSession<PeerTransport>,
    )>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    active_sessions: tokio::sync::watch::Sender<usize>,
    peer_batches: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
    dht_candidates: Option<tokio::sync::mpsc::Sender<SocketAddr>>,
    tracker_generation: Option<tokio::sync::watch::Receiver<u64>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<PeerServiceResult, Box<dyn Error>> {
    let (local_metadata_size, allow_pex, enable_v2) = {
        let state = shared.lock().await;
        (
            state
                .verified_metadata
                .as_ref()
                .map(|metadata| u64::try_from(metadata.len()))
                .transpose()?,
            !state.file_manager.file().metainfo.private,
            state.hybrid_v2_metainfo.is_some(),
        )
    };
    let accept_tracker_generation = tracker_generation.clone();
    let accept = async {
        accept_peer_sessions_until_shutdown(
            listener,
            info_hash,
            local_peer_id,
            local_metadata_size,
            local_dht_port,
            allow_pex,
            enable_v2,
            shared.as_ref(),
            max_message_length,
            handshake_timeout,
            message_timeout,
            accepted_sender,
            session_slots,
            accept_tracker_generation,
            shutdown.clone(),
        )
        .await
        .map_err(|error| error.to_string())
    };
    let schedule = run_peer_sessions(
        accepted_receiver,
        std::sync::Arc::clone(&shared),
        max_scheduled_sessions,
        active_sessions,
        peer_batches,
        dht_candidates,
        tracker_generation,
        shutdown.clone(),
    );

    let progress = report_download_progress(std::sync::Arc::clone(&shared), shutdown.clone());
    let (accepted_count, sessions, ()) = tokio::join!(accept, schedule, progress);

    Ok(PeerServiceResult {
        accepted_count: accepted_count.map_err(std::io::Error::other)?,
        sessions: sessions.map_err(|error| -> Box<dyn Error> { error.into() })?,
        shared,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn run_peer_service_with_routed_inbound(
    routed_peers: &mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>,
    local_listen_port: u16,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_dht_port: Option<u16>,
    shared: std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>,
    max_message_length: usize,
    message_timeout: Duration,
    max_scheduled_sessions: usize,
    accepted_sender: tokio::sync::mpsc::Sender<(SocketAddr, Handshake, PeerSession<PeerTransport>)>,
    accepted_receiver: tokio::sync::mpsc::Receiver<(
        SocketAddr,
        Handshake,
        PeerSession<PeerTransport>,
    )>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    active_sessions: tokio::sync::watch::Sender<usize>,
    peer_batches: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
    dht_candidates: Option<tokio::sync::mpsc::Sender<SocketAddr>>,
    tracker_generation: Option<tokio::sync::watch::Receiver<u64>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<PeerServiceResult, Box<dyn Error>> {
    let (local_metadata_size, allow_pex, enable_v2) = {
        let state = shared.lock().await;
        (
            state
                .verified_metadata
                .as_ref()
                .map(|metadata| u64::try_from(metadata.len()))
                .transpose()?,
            !state.file_manager.file().metainfo.private,
            state.hybrid_v2_metainfo.is_some(),
        )
    };
    let accept_tracker_generation = tracker_generation.clone();
    let accept = async {
        accept_routed_peer_sessions_until_shutdown(
            routed_peers,
            info_hash,
            local_peer_id,
            local_metadata_size,
            local_listen_port,
            local_dht_port,
            allow_pex,
            enable_v2,
            shared.as_ref(),
            max_message_length,
            message_timeout,
            accepted_sender,
            session_slots,
            accept_tracker_generation,
            shutdown.clone(),
        )
        .await
        .map_err(|error| error.to_string())
    };
    let schedule = run_peer_sessions(
        accepted_receiver,
        std::sync::Arc::clone(&shared),
        max_scheduled_sessions,
        active_sessions,
        peer_batches,
        dht_candidates,
        tracker_generation,
        shutdown.clone(),
    );
    let progress = report_download_progress(std::sync::Arc::clone(&shared), shutdown.clone());
    let (accepted_count, sessions, ()) = tokio::join!(accept, schedule, progress);

    Ok(PeerServiceResult {
        accepted_count: accepted_count.map_err(std::io::Error::other)?,
        sessions: sessions.map_err(|error| -> Box<dyn Error> { error.into() })?,
        shared,
    })
}

async fn read_non_keepalive<R>(
    reader: &mut R,
    max_message_length: usize,
    message_timeout: Duration,
) -> Result<PeerMessage, Box<dyn Error>>
where
    R: AsyncRead + Unpin,
{
    loop {
        let message = match tokio::time::timeout(
            message_timeout,
            PeerMessage::read_from(reader, max_message_length),
        )
        .await
        {
            Ok(result) => result?,
            Err(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "peer message timed out",
                )
                .into());
            }
        };
        if message != PeerMessage::KeepAlive {
            return Ok(message);
        }
    }
}

async fn read_handshake_with_timeout<R>(
    reader: &mut R,
    handshake_timeout: Duration,
) -> Result<Handshake, Box<dyn Error>>
where
    R: AsyncRead + Unpin,
{
    match tokio::time::timeout(handshake_timeout, Handshake::read_from(reader)).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "peer handshake timed out",
        )
        .into()),
    }
}

pub async fn exchange_handshake_and_unchoke<S>(
    stream: &mut S,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<(Handshake, PeerState, Option<Vec<u8>>), Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (remote_handshake, mut state) = exchange_handshake_and_initial_messages(
        stream,
        PeerHandshakeConfig {
            info_hash,
            upgraded_info_hash: None,
            local_peer_id: peer_id,
            local_metadata_size: None,
            local_listen_port: None,
            local_dht_port: None,
            allow_pex: true,
            enable_v2: false,
            local_verified_pieces: None,
        },
        None,
        true,
        handshake_timeout,
    )
    .await?;

    let first_response = read_non_keepalive(stream, max_message_length, message_timeout).await?;
    let (initial_bitfield, response) = match first_response {
        PeerMessage::Bitfield { bytes } => (
            Some(bytes),
            read_non_keepalive(stream, max_message_length, message_timeout).await?,
        ),
        response => (None, response),
    };
    if response != PeerMessage::Unchoke {
        return Err("peer must reply with unchoke in initial exchange".into());
    }
    state.apply_received_message(&response);

    Ok((remote_handshake, state, initial_bitfield))
}

fn local_extension_ids(allow_pex: bool) -> BTreeMap<Vec<u8>, u8> {
    let mut extensions = BTreeMap::from([(b"ut_metadata".to_vec(), UT_METADATA_EXTENSION_ID)]);
    if allow_pex {
        extensions.insert(b"ut_pex".to_vec(), UT_PEX_EXTENSION_ID);
    }
    extensions
}

fn download_extension_ids(allow_pex: bool) -> BTreeMap<Vec<u8>, u8> {
    let mut extensions = local_extension_ids(allow_pex);
    if allow_pex {
        extensions.insert(b"lt_tex".to_vec(), LT_TEX_EXTENSION_ID);
    }
    extensions
}

struct PeerHandshakeConfig<'a> {
    info_hash: [u8; 20],
    upgraded_info_hash: Option<[u8; 20]>,
    local_peer_id: [u8; 20],
    local_metadata_size: Option<u64>,
    local_listen_port: Option<u16>,
    local_dht_port: Option<u16>,
    allow_pex: bool,
    enable_v2: bool,
    local_verified_pieces: Option<&'a [bool]>,
}

async fn exchange_handshake_and_initial_messages<S>(
    stream: &mut S,
    config: PeerHandshakeConfig<'_>,
    expected_peer_id: Option<[u8; 20]>,
    send_interested: bool,
    handshake_timeout: Duration,
) -> Result<(Handshake, PeerState), Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    tokio::time::timeout(handshake_timeout, async {
        let wait = crate::pipeline_timing::StageTimer::start(config.info_hash, "handshake_wait");
        let _permit = crate::network_budget::process()
            .handshake
            .acquire(config.info_hash)
            .await;
        wait.finish(true);
        let stage = crate::pipeline_timing::StageTimer::start(config.info_hash, "handshake");
        let result = Box::pin(exchange_handshake_and_initial_messages_inner(
            stream,
            config,
            expected_peer_id,
            send_interested,
            handshake_timeout,
        ))
        .await;
        stage.finish(result.is_ok());
        result
    })
    .await
    .map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "peer admission or handshake timed out",
        )
    })?
}

async fn exchange_handshake_and_initial_messages_inner<S>(
    stream: &mut S,
    config: PeerHandshakeConfig<'_>,
    expected_peer_id: Option<[u8; 20]>,
    send_interested: bool,
    handshake_timeout: Duration,
) -> Result<(Handshake, PeerState), Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let PeerHandshakeConfig {
        info_hash,
        upgraded_info_hash,
        local_peer_id: peer_id,
        local_metadata_size,
        local_listen_port,
        local_dht_port,
        allow_pex,
        enable_v2,
        local_verified_pieces,
    } = config;
    let mut local_handshake = Handshake {
        reserved: [0; 8],
        info_hash,
        peer_id,
    };
    local_handshake.enable_extension_protocol();
    local_handshake.enable_fast_extension();
    if enable_v2 {
        local_handshake.enable_v2();
    }
    if let Some(port) = local_dht_port {
        if port == 0 {
            return Err("DHT port must be greater than zero".into());
        }
        local_handshake.enable_dht();
    }
    local_handshake.write_to(stream).await?;

    let remote_handshake = read_handshake_with_timeout(stream, handshake_timeout).await?;
    if remote_handshake.info_hash != info_hash
        && Some(remote_handshake.info_hash) != upgraded_info_hash
    {
        return Err("peer handshake info hash does not match torrent".into());
    }
    if remote_handshake.peer_id == peer_id {
        return Err("peer id matches local peer id".into());
    }
    if expected_peer_id.is_some_and(|peer_id| remote_handshake.peer_id != peer_id) {
        return Err("peer handshake peer id does not match tracker response".into());
    }
    let mut state = PeerState::default();
    send_initial_piece_availability(stream, &remote_handshake, local_verified_pieces).await?;
    if remote_handshake.supports_dht()
        && let Some(port) = local_dht_port
    {
        PeerMessage::Port { port }.write_to(stream).await?;
    }
    if remote_handshake.supports_extension_protocol() {
        let extended_handshake = ExtendedHandshake {
            extensions: if local_verified_pieces.is_some() {
                download_extension_ids(allow_pex)
            } else {
                local_extension_ids(allow_pex)
            },
            metadata_size: local_metadata_size,
        }
        .encode_message_with_listen_port(local_listen_port)?;
        extended_handshake.write_to(stream).await?;
    }
    if send_interested {
        let interested = PeerMessage::Interested;
        interested.write_to(stream).await?;
        state.apply_sent_message(&interested);
    }
    Ok((remote_handshake, state))
}

async fn exchange_inbound_handshake_and_initial_messages<S>(
    stream: &mut S,
    config: PeerHandshakeConfig<'_>,
    handshake_timeout: Duration,
) -> Result<(Handshake, PeerState), Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let remote_handshake = read_handshake_with_timeout(stream, handshake_timeout).await?;
    complete_inbound_handshake_and_initial_messages(stream, remote_handshake, config).await
}

async fn complete_inbound_handshake_and_initial_messages<S>(
    stream: &mut S,
    remote_handshake: Handshake,
    config: PeerHandshakeConfig<'_>,
) -> Result<(Handshake, PeerState), Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let PeerHandshakeConfig {
        info_hash,
        upgraded_info_hash: _,
        local_peer_id: peer_id,
        local_metadata_size,
        local_listen_port,
        local_dht_port,
        allow_pex,
        enable_v2,
        local_verified_pieces,
    } = config;
    let known_metadata = local_verified_pieces.is_some();
    let local_verified_pieces = local_verified_pieces.unwrap_or_default();
    if remote_handshake.info_hash != info_hash {
        return Err("peer handshake info hash does not match torrent".into());
    }
    if remote_handshake.peer_id == peer_id {
        return Err("peer id matches local peer id".into());
    }

    let mut local_handshake = Handshake {
        reserved: [0; 8],
        info_hash,
        peer_id,
    };
    local_handshake.enable_extension_protocol();
    local_handshake.enable_fast_extension();
    if enable_v2 {
        local_handshake.enable_v2();
    }
    if let Some(port) = local_dht_port {
        if port == 0 {
            return Err("DHT port must be greater than zero".into());
        }
        local_handshake.enable_dht();
    }
    local_handshake.write_to(stream).await?;
    send_initial_piece_availability(stream, &remote_handshake, Some(local_verified_pieces)).await?;
    if remote_handshake.supports_dht()
        && let Some(port) = local_dht_port
    {
        PeerMessage::Port { port }.write_to(stream).await?;
    }
    if remote_handshake.supports_extension_protocol() {
        let extended_handshake = ExtendedHandshake {
            extensions: if known_metadata {
                download_extension_ids(allow_pex)
            } else {
                local_extension_ids(allow_pex)
            },
            metadata_size: local_metadata_size,
        }
        .encode_message_with_listen_port(local_listen_port)?;
        extended_handshake.write_to(stream).await?;
    }
    Ok((remote_handshake, PeerState::default()))
}

async fn send_initial_piece_availability<S>(
    stream: &mut S,
    remote_handshake: &Handshake,
    pieces: Option<&[bool]>,
) -> Result<(), Box<dyn Error>>
where
    S: AsyncWrite + Unpin,
{
    let pieces = pieces.unwrap_or_default();
    let message = if remote_handshake.supports_fast_extension() {
        if !pieces.is_empty() && pieces.iter().all(|piece| *piece) {
            Some(PeerMessage::HaveAll)
        } else if pieces.iter().all(|piece| !*piece) {
            Some(PeerMessage::HaveNone)
        } else {
            Some(PeerMessage::Bitfield {
                bytes: encode_bitfield(pieces),
            })
        }
    } else if pieces.iter().any(|piece| *piece) {
        Some(PeerMessage::Bitfield {
            bytes: encode_bitfield(pieces),
        })
    } else {
        None
    };
    if let Some(message) = message {
        message.write_to(stream).await?;
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct V2PeerDownloadConfig {
    pub wire_info_hash: [u8; 20],
    pub local_peer_id: [u8; 20],
    pub expected_peer_id: Option<[u8; 20]>,
    pub connection_timeout: Duration,
    pub handshake_timeout: Duration,
    pub message_timeout: Duration,
    pub max_message_length: usize,
}

pub async fn connect_v2_peer_session(
    connector: &OutboundPeerConnector,
    remote: SocketAddr,
    config: V2PeerDownloadConfig,
    local_listen_port: u16,
    local_dht_port: Option<u16>,
    local_verified_pieces: &[bool],
    allow_pex: bool,
) -> Result<(Handshake, PeerSession<PeerTransport>), Box<dyn Error>> {
    let peer = PeerInfo {
        ip: remote.ip().to_string(),
        port: remote.port(),
        peer_id: config.expected_peer_id,
    };
    let (_, handshake, session) = connect_v2_peer_endpoint(
        connector,
        &peer,
        config,
        local_listen_port,
        local_dht_port,
        local_verified_pieces,
        allow_pex,
    )
    .await?;
    Ok((handshake, session))
}

pub(crate) async fn connect_v2_peer_endpoint(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    config: V2PeerDownloadConfig,
    local_listen_port: u16,
    local_dht_port: Option<u16>,
    local_verified_pieces: &[bool],
    allow_pex: bool,
) -> Result<(SocketAddr, Handshake, PeerSession<PeerTransport>), Box<dyn Error>> {
    let (remote, stream) = connector
        .connect_host_for_torrent(
            &peer.ip,
            peer.port,
            config.connection_timeout,
            config.wire_info_hash,
        )
        .await?;
    let (handshake, mut session) = establish_outbound_peer_session_with_policy(
        stream,
        config.expected_peer_id,
        config.wire_info_hash,
        config.local_peer_id,
        None,
        Some(local_listen_port),
        local_dht_port,
        allow_pex,
        true,
        local_verified_pieces,
        config.max_message_length,
        config.handshake_timeout,
        config.message_timeout,
    )
    .await?;
    if !handshake.supports_v2() {
        return Err("peer does not advertise BitTorrent v2 support".into());
    }
    session
        .configure_allowed_fast(
            config.wire_info_hash,
            remote.ip(),
            local_verified_pieces.len(),
        )
        .await?;
    if handshake.peer_id == config.local_peer_id {
        return Err("peer id matches local peer id".into());
    }
    Ok((remote, handshake, session))
}

pub async fn prepare_routed_v2_peer_session(
    routed: RoutedInboundPeer,
    config: V2PeerDownloadConfig,
    local_listen_port: u16,
    local_dht_port: Option<u16>,
    local_verified_pieces: &[bool],
    allow_pex: bool,
) -> Result<(SocketAddr, Handshake, PeerSession<PeerTransport>), Box<dyn Error>> {
    let RoutedInboundPeer {
        mut stream,
        remote_address,
        handshake,
    } = routed;
    if handshake.info_hash != config.wire_info_hash {
        return Err("routed v2 peer info hash does not match torrent".into());
    }
    if !handshake.supports_v2() {
        return Err("peer does not advertise BitTorrent v2 support".into());
    }
    if let Some(expected_peer_id) = config.expected_peer_id
        && handshake.peer_id != expected_peer_id
    {
        return Err("peer handshake peer ID does not match expected peer ID".into());
    }
    let (remote_handshake, state) = complete_inbound_handshake_and_initial_messages(
        &mut stream,
        handshake,
        PeerHandshakeConfig {
            info_hash: config.wire_info_hash,
            upgraded_info_hash: None,
            local_peer_id: config.local_peer_id,
            local_metadata_size: None,
            local_listen_port: Some(local_listen_port),
            local_dht_port,
            allow_pex,
            enable_v2: true,
            local_verified_pieces: Some(local_verified_pieces),
        },
    )
    .await?;
    let mut session = PeerSession::new(
        stream,
        state,
        config.max_message_length,
        config.message_timeout,
    );
    session.configure_local_advertisement(None, Some(local_listen_port), allow_pex);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.configure_piece_availability(local_verified_pieces.len())?;
    session.announced_pieces = local_verified_pieces.to_vec();
    session
        .configure_allowed_fast(
            config.wire_info_hash,
            remote_address.ip(),
            local_verified_pieces.len(),
        )
        .await?;
    session.sent_peer_message = local_verified_pieces.iter().any(|piece| *piece)
        || remote_handshake.supports_extension_protocol()
        || remote_handshake.supports_fast_extension();
    Ok((remote_address, remote_handshake, session))
}

pub async fn download_v2_stream<S>(
    mut stream: S,
    file: &mut V2FileManager,
    config: V2PeerDownloadConfig,
) -> Result<(Handshake, PeerSessionStats), Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (remote_handshake, state) = exchange_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash: config.wire_info_hash,
            upgraded_info_hash: None,
            local_peer_id: config.local_peer_id,
            local_metadata_size: None,
            local_listen_port: None,
            local_dht_port: None,
            allow_pex: !file.metainfo.private,
            enable_v2: true,
            local_verified_pieces: Some(&file.verified_pieces),
        },
        config.expected_peer_id,
        false,
        config.handshake_timeout,
    )
    .await?;
    download_v2_after_handshake(stream, state, remote_handshake, file, config).await
}

async fn download_v2_after_handshake<S>(
    stream: S,
    state: PeerState,
    remote_handshake: Handshake,
    file: &mut V2FileManager,
    config: V2PeerDownloadConfig,
) -> Result<(Handshake, PeerSessionStats), Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if !remote_handshake.supports_v2() {
        return Err("peer does not advertise BitTorrent v2 support".into());
    }
    let mut session = PeerSession::new(
        stream,
        state,
        config.max_message_length,
        config.message_timeout,
    );
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.configure_piece_availability(file.metainfo.piece_count())?;
    session.sent_peer_message = file.verified_pieces.iter().any(|piece| *piece)
        || remote_handshake.supports_extension_protocol()
        || remote_handshake.supports_fast_extension();
    let mut claims = PieceClaims::new(&file.finished_pieces);
    let mut stats = PeerSessionStats::default();
    if file.left == 0 {
        return Ok((remote_handshake, stats));
    }
    session.send(&PeerMessage::Interested).await?;

    while file.left > 0 {
        let result = async {
            let message = session.receive_next().await?;
            session.fill_download_request_window().await?;
            stats.received_messages = stats
                .received_messages
                .checked_add(1)
                .ok_or("received message count overflow")?;
            if let Some(piece_index) = session.persist_completed_v2_piece(file).await? {
                claims.complete(usize::try_from(piece_index)?)?;
                session.held_claims.remove(&piece_index);
                session.send(&PeerMessage::Have { piece_index }).await?;
                stats.downloaded_pieces = stats
                    .downloaded_pieces
                    .checked_add(1)
                    .ok_or("downloaded piece count overflow")?;
            }
            if message == PeerMessage::Unchoke && session.resume_active_download().await? {
                // The active plan was resumed after the peer unchoked us.
            } else if !session.state.peer_choking && session.active_download.is_none() {
                session
                    .start_next_v2_claimed_piece(file, &mut claims)
                    .await?;
            }
            Ok::<(), Box<dyn Error>>(())
        }
        .await;
        if let Err(error) = result {
            session.release_current_claim(&mut claims)?;
            return Err(error);
        }
    }
    Ok((remote_handshake, stats))
}

pub async fn download_v2_from_routed_peer(
    routed: RoutedInboundPeer,
    file: &mut V2FileManager,
    config: V2PeerDownloadConfig,
    local_listen_port: u16,
    local_dht_port: Option<u16>,
) -> Result<(SocketAddr, Handshake, PeerSessionStats), Box<dyn Error>> {
    let RoutedInboundPeer {
        mut stream,
        remote_address,
        handshake,
    } = routed;
    if handshake.info_hash != config.wire_info_hash {
        return Err("routed v2 peer info hash does not match torrent".into());
    }
    if let Some(expected_peer_id) = config.expected_peer_id
        && handshake.peer_id != expected_peer_id
    {
        return Err("peer handshake peer ID does not match expected peer ID".into());
    }
    let (remote_handshake, state) = complete_inbound_handshake_and_initial_messages(
        &mut stream,
        handshake,
        PeerHandshakeConfig {
            info_hash: config.wire_info_hash,
            upgraded_info_hash: None,
            local_peer_id: config.local_peer_id,
            local_metadata_size: None,
            local_listen_port: Some(local_listen_port),
            local_dht_port,
            allow_pex: !file.metainfo.private,
            enable_v2: true,
            local_verified_pieces: Some(&file.verified_pieces),
        },
    )
    .await?;
    let (handshake, stats) =
        download_v2_after_handshake(stream, state, remote_handshake, file, config).await?;
    Ok((remote_address, handshake, stats))
}

pub async fn download_v2_from_peer(
    connector: &OutboundPeerConnector,
    remote: SocketAddr,
    file: &mut V2FileManager,
    config: V2PeerDownloadConfig,
) -> Result<(Handshake, PeerSessionStats), Box<dyn Error>> {
    let stream = connector
        .connect_for_torrent(remote, config.connection_timeout, config.wire_info_hash)
        .await?;
    download_v2_stream(stream, file, config).await
}

pub async fn download_piece<S>(
    stream: &mut S,
    plan: &mut PieceDownloadPlan,
    max_message_length: usize,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let pending_requests = plan.pending_requests();
    for request in &pending_requests {
        request.write_to(stream).await?;
    }

    for _ in 0..pending_requests.len() {
        let message = read_non_keepalive(stream, max_message_length, message_timeout).await?;
        if let Some(piece) = plan.apply_piece_message(&message)? {
            return Ok(piece);
        }
    }

    Err("peer did not send a complete piece".into())
}

pub async fn handle_upload_request<S>(
    stream: &mut S,
    file: &mut FileItem,
    state: &PeerState,
    request: &PeerMessage,
) -> Result<bool, Box<dyn Error>>
where
    S: AsyncWrite + Unpin,
{
    if state.am_choking {
        return Ok(false);
    }

    let response = piece_response_for_request(file, request).await?;
    let PeerMessage::Piece { block, .. } = &response else {
        unreachable!();
    };
    let uploaded = file
        .uploaded
        .checked_add(u64::try_from(block.len())?)
        .ok_or("uploaded byte count overflow")?;

    response.write_to(stream).await?;
    crate::traffic::record(0, block.len() as u64);
    file.uploaded = uploaded;
    Ok(true)
}

pub async fn receive_upload_message<R>(
    reader: &mut R,
    state: &mut PeerState,
    pending: &mut PendingUploadRequests,
    max_message_length: usize,
    message_timeout: Duration,
) -> Result<PeerMessage, Box<dyn Error>>
where
    R: AsyncRead + Unpin,
{
    let message = read_non_keepalive(reader, max_message_length, message_timeout).await?;
    state.apply_received_message(&message);
    if matches!(
        &message,
        PeerMessage::Request { .. } | PeerMessage::Cancel { .. }
    ) {
        pending.apply_message(state, &message)?;
    }
    Ok(message)
}

pub async fn send_next_pending_upload<S>(
    stream: &mut S,
    file: &mut FileItem,
    state: &PeerState,
    pending: &mut PendingUploadRequests,
) -> Result<bool, Box<dyn Error>>
where
    S: AsyncWrite + Unpin,
{
    if state.am_choking {
        return Ok(false);
    }
    let Some(request) = pending.requests.front().cloned() else {
        return Ok(false);
    };

    handle_upload_request(stream, file, state, &request).await?;
    pending.requests.pop_front();
    Ok(true)
}

pub async fn run_upload_session<S>(
    stream: &mut S,
    file: &mut FileItem,
    state: &mut PeerState,
    max_message_length: usize,
    message_timeout: Duration,
) -> Result<u64, Box<dyn Error>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut pending = PendingUploadRequests::default();
    let mut sent_blocks = 0_u64;

    loop {
        match receive_upload_message(
            stream,
            state,
            &mut pending,
            max_message_length,
            message_timeout,
        )
        .await
        {
            Ok(_) => {}
            Err(error)
                if error
                    .downcast_ref::<PeerMessageReadError>()
                    .is_some_and(|error| *error == PeerMessageReadError::ConnectionClosed) =>
            {
                return Ok(sent_blocks);
            }
            Err(error) => return Err(error),
        }

        if send_next_pending_upload(stream, file, state, &mut pending).await? {
            sent_blocks = sent_blocks
                .checked_add(1)
                .ok_or("sent block count overflow")?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode::BencodeValue;

    #[test]
    fn session_result_logs_keep_each_task_context_after_join() {
        #[derive(Clone)]
        struct LogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for LogWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let bytes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let writer = LogWriter(bytes.clone());
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            // Spans are created before either result is consumed, as with concurrent tasks.
            let spans = ["task-a", "task-b"]
                .map(|task_id| tracing::info_span!("peer_session", task_id, session_id = 7));
            for (span, error) in spans.into_iter().zip(["failure-a", "failure-b"]) {
                let result = peer_session_task_result(
                    Ok((
                        span,
                        PeerSessionTaskResult {
                            remote_address: "127.0.0.1:6881".parse().unwrap(),
                            remote_peer_id: [0; 20],
                            result: Err(error.into()),
                        },
                    )),
                    "unused-fallback",
                );
                assert!(result.result.is_err());
            }
        });
        let output = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
        let lines: Vec<_> = output.lines().collect();
        assert_eq!(lines.len(), 2, "{output}");
        assert!(lines[0].contains("task-a") && lines[0].contains("failure-a"));
        assert!(!lines[0].contains("task-b"));
        assert!(lines[1].contains("task-b") && lines[1].contains("failure-b"));
        assert!(!lines[1].contains("task-a"));
    }

    use crate::file_manager::{
        FileDownloadStatus, V2FileItem, V2FileManager, lock_task_state_writes_for_test,
        lock_v2_task_state_writes_for_test,
    };
    use crate::metainfo::{
        Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo, MetainfoV2, MetainfoV2Content,
        MetainfoV2File, MetainfoV2Skeleton, calculate_v2_file_root, calculate_v2_piece_hash,
        calculate_v2_root_from_piece_layer,
    };
    use crate::peer::pex::{PexContact, PexEventQueue, PexMessage};
    use crate::utp::{
        accept_via_listener, connect_stream_via_listener, registered_session_into_stream,
        spawn_utp_listener,
    };
    use once_cell::sync::OnceCell;
    use sha1::{Digest, Sha1};
    use std::net::{Ipv4Addr, SocketAddrV4};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UdpSocket;

    const INFO_HASH: [u8; 20] = [0x11; 20];
    const LOCAL_PEER_ID: [u8; 20] = *b"-RB0001-LOCAL--PEER1";
    const REMOTE_PEER_ID: [u8; 20] = *b"-RB0001-REMOTE-PEER1";

    async fn paced_supplier_window_fixture(interval: Duration, reqq: usize) {
        let data = vec![7; 256 * 16384];
        let info = MetainfoContent {
            name: "paced.bin".into(),
            piece_length: data.len() as i64,
            pieces: vec![Sha1::digest(&data).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(data.len() as u64)),
        };
        let (client, mut peer) = tokio::io::duplex(65536);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..Default::default()
            },
            65536,
            Duration::from_secs(10),
        );
        session.remote_request_limit = reqq;
        session
            .start_piece_download(PieceDownloadPlan::from_metainfo(&info, 0).unwrap())
            .await
            .unwrap();
        let mut max_inflight = session.sent_download_requests.len();
        for _ in 0..max_inflight {
            assert!(matches!(
                PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
                PeerMessage::Request { .. }
            ));
        }
        for block in 0..256 {
            tokio::time::advance(interval).await;
            assert!(
                !session.download_stalled_at(1, tokio::time::Instant::now()),
                "continuous supplier prematurely disconnected at block {block}"
            );
            let before = session.sent_download_requests.len();
            assert!(
                session
                    .sent_download_requests
                    .contains_key(&(0, block * 16384, 16384))
            );
            PeerMessage::Piece {
                piece_index: 0,
                begin: block * 16384,
                block: data[..16384].to_vec(),
            }
            .write_to(&mut peer)
            .await
            .unwrap();
            session.receive_next().await.unwrap();
            session.fill_download_request_window().await.unwrap();
            let after = session.sent_download_requests.len();
            assert!(after <= reqq.min(128));
            max_inflight = max_inflight.max(after);
            for _ in 0..after.saturating_sub(before - 1) {
                assert!(matches!(
                    PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
                    PeerMessage::Request { .. }
                ));
            }
            if interval == Duration::from_secs(1) && block > 30 {
                assert!(
                    after <= 4,
                    "slow supplier keeps an oversized queue: {after}"
                );
            }
        }
        assert_eq!(session.take_completed_piece(), Some(data));
        if interval < Duration::from_secs(1) {
            assert!(
                max_inflight >= reqq.min(100),
                "fast supplier never fills its window"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn paced_supplier_slow_window_completes_without_request_timeout() {
        paced_supplier_window_fixture(Duration::from_secs(1), 128).await;
    }

    #[tokio::test(start_paused = true)]
    async fn paced_supplier_fast_window_preserves_throughput_and_reqq() {
        paced_supplier_window_fixture(Duration::from_millis(20), 128).await;
        paced_supplier_window_fixture(Duration::from_millis(20), 8).await;
    }

    #[tokio::test]
    async fn request_window_respects_reqq_refills_and_cancels_only_sent_blocks() {
        let data = vec![7; 4 * 16384];
        let info = MetainfoContent {
            name: "window.bin".into(),
            piece_length: data.len() as i64,
            pieces: vec![Sha1::digest(&data).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(data.len() as u64)),
        };
        let (client, mut peer) = tokio::io::duplex(128 * 1024);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..Default::default()
            },
            128 * 1024,
            Duration::from_secs(1),
        );
        session.enable_fast_extension();
        session.received_initial_availability = true;
        PeerMessage::Extended {
            extension_id: 0,
            payload: b"d4:reqqi2ee".to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        session
            .start_piece_download(PieceDownloadPlan::from_metainfo(&info, 0).unwrap())
            .await
            .unwrap();
        for begin in [0, 16384] {
            assert_eq!(
                PeerMessage::read_from(&mut peer, 128 * 1024).await.unwrap(),
                PeerMessage::Request {
                    piece_index: 0,
                    begin,
                    length: 16384
                }
            );
        }
        assert!(
            tokio::time::timeout(
                Duration::from_millis(10),
                PeerMessage::read_from(&mut peer, 128 * 1024)
            )
            .await
            .is_err()
        );
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: data[..16384].to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(
            session
                .active_peer("127.0.0.1:6881".parse().unwrap(), [0; 20], "tcp")
                .snapshot(1)
                .downloaded_bytes,
            16384
        );
        session.fill_download_request_window().await.unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut peer, 128 * 1024).await.unwrap(),
            PeerMessage::Request {
                piece_index: 0,
                begin: 32768,
                length: 16384
            }
        );
        session
            .cancel_active_download_if_completed(0)
            .await
            .unwrap();
        let mut begins = Vec::new();
        for _ in 0..2 {
            let PeerMessage::Cancel { begin, .. } =
                PeerMessage::read_from(&mut peer, 128 * 1024).await.unwrap()
            else {
                panic!("expected cancel");
            };
            begins.push(begin);
        }
        begins.sort();
        assert_eq!(begins, vec![16384, 32768]);
        assert_eq!(session.snub_tracker.outstanding_requests(), 0);
        // A Fast response may already have been in flight when Cancel was sent.
        PeerMessage::Piece {
            piece_index: 0,
            begin: 16384,
            block: data[..16384].to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(session.snub_tracker.outstanding_requests(), 0);
    }

    #[test]
    fn progress_on_another_block_does_not_hide_an_expired_request() {
        let (stream, _) = tokio::io::duplex(1);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(300));
        session.state.peer_choking = false;
        let started = session.last_download_progress_at;
        session
            .sent_download_requests
            .insert((0, 0, 16384), started);
        session.last_download_progress_at = started + Duration::from_secs(59);
        assert!(!session.download_stalled_at(1, started + Duration::from_secs(59)));
        assert!(session.download_stalled_at(1, started + Duration::from_secs(60)));
        assert!(!session.download_stalled_at(0, started + Duration::from_secs(60)));
        session.state.peer_choking = true;
        assert!(!session.download_stalled_at(1, started + Duration::from_secs(60)));
    }

    #[test]
    fn stalled_download_deadline_excludes_seeding_and_resets_on_progress() {
        let (stream, _) = tokio::io::duplex(1);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(300));
        let started = session.last_download_progress_at;
        assert!(!session.download_stalled_at(1, started + Duration::from_secs(179)));
        assert!(session.download_stalled_at(1, started + Duration::from_secs(180)));
        assert!(!session.download_stalled_at(0, started + Duration::from_secs(3600)));
        session.last_download_progress_at = started + Duration::from_secs(179);
        assert!(!session.download_stalled_at(1, started + Duration::from_secs(180)));
    }

    #[tokio::test(start_paused = true)]
    async fn shared_download_releases_idle_connection_after_deadline() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.left = file.total_size;
        let shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
        let (client, _peer) = tokio::io::duplex(4096);
        let mut session =
            PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(300));
        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let started = tokio::time::Instant::now();
        let error = session
            .run_with_shared_state(&shared, None, shutdown)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("freeing connection slot"));
        assert_eq!(started.elapsed(), Duration::from_secs(180));
    }

    #[test]
    fn peer_session_preallocates_one_standard_piece_frame_with_limit_cap() {
        let (stream, _) = tokio::io::duplex(1);
        let standard = PeerSession::new(
            stream,
            PeerState::default(),
            1024 * 1024,
            Duration::from_secs(1),
        );
        assert_eq!(
            standard.receive_buffer.capacity(),
            STANDARD_PIECE_FRAME_LENGTH
        );

        let (stream, _) = tokio::io::duplex(1);
        let limited = PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(1));
        assert_eq!(limited.receive_buffer.capacity(), 68);
    }

    #[tokio::test]
    async fn protocol_detection_accepts_a_complete_plaintext_handshake() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream
                .write_all(
                    &Handshake {
                        reserved: [0; 8],
                        info_hash: INFO_HASH,
                        peer_id: LOCAL_PEER_ID,
                    }
                    .encode(),
                )
                .await
                .unwrap();
        });
        let (stream, _) = listener.accept().await.unwrap();

        assert!(detect_plaintext_handshake(&stream).await.unwrap());
        client.await.unwrap();
    }

    #[tokio::test]
    async fn protocol_detection_does_not_trust_only_the_first_length_byte() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            let mut encrypted_prefix = [0x44; HANDSHAKE_LENGTH];
            encrypted_prefix[0] = crate::peer::handshake::PROTOCOL_NAME.len() as u8;
            stream.write_all(&encrypted_prefix).await.unwrap();
        });
        let (stream, _) = listener.accept().await.unwrap();

        assert!(!detect_plaintext_handshake(&stream).await.unwrap());
        client.await.unwrap();
    }

    #[tokio::test]
    async fn inbound_peer_router_dispatches_by_raw_info_hash() {
        let router = InboundPeerRouter::new();
        let mut first = router.register([1; 20], 1).await.unwrap();
        let mut second = router.register([2; 20], 1).await.unwrap();
        assert!(router.register([1; 20], 1).await.is_err());
        assert!(router.register([3; 20], 0).await.is_err());

        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (client, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
        let mut client = client.unwrap();
        let (stream, remote_address) = accepted.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: [2; 20],
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut client)
        .await
        .unwrap();
        route_inbound_peer_by_handshake(stream, remote_address, &router, Duration::from_secs(1))
            .await
            .unwrap();

        assert!(first.try_recv().is_err());
        let routed = second.recv().await.unwrap();
        assert_eq!(routed.handshake.info_hash, [2; 20]);
        assert_eq!(routed.remote_address, remote_address);
        assert!(router.unregister(&[2; 20]).await);
        assert!(!router.unregister(&[2; 20]).await);
    }

    #[tokio::test]
    async fn inbound_peer_router_dispatches_real_utp_stream_by_raw_info_hash() {
        let router = InboundPeerRouter::new();
        let mut routed = router.register(INFO_HASH, 1).await.unwrap();
        let server_socket = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        let client_socket = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        let server_address = server_socket.local_addr().unwrap();
        let client_address = client_socket.local_addr().unwrap();
        let (server_listener, mut incoming, server_listener_task) =
            spawn_utp_listener(Arc::clone(&server_socket));
        let (client_listener, client_incoming, client_listener_task) =
            spawn_utp_listener(Arc::clone(&client_socket));
        drop(client_incoming);

        let accept = async {
            let registered =
                accept_via_listener(&server_socket, &server_listener, &mut incoming, 4096)
                    .await
                    .unwrap();
            registered_session_into_stream(
                Arc::clone(&server_socket),
                server_listener.clone(),
                registered,
                4096,
            )
        };
        let connect = connect_stream_via_listener(
            Arc::clone(&client_socket),
            client_listener.clone(),
            server_address,
            4096,
        );
        let (server_stream, client_stream) = tokio::join!(accept, connect);
        let mut client_stream = client_stream.unwrap();
        let remote_handshake = Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        };
        remote_handshake.write_to(&mut client_stream).await.unwrap();

        route_inbound_peer_by_handshake(
            server_stream,
            client_address,
            &router,
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        let (routed_address, routed_handshake, routed_session) = accept_routed_peer_session(
            routed.recv().await.unwrap(),
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            server_address.port(),
            None,
            true,
            false,
            &[],
            1024,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(routed_address, client_address);
        assert_eq!(routed_handshake, remote_handshake);
        let local_handshake = Handshake::read_from(&mut client_stream).await.unwrap();
        assert_eq!(local_handshake.info_hash, INFO_HASH);
        assert_eq!(local_handshake.peer_id, LOCAL_PEER_ID);
        drop(routed_session);

        let accept_unknown = async {
            let registered =
                accept_via_listener(&server_socket, &server_listener, &mut incoming, 4096)
                    .await
                    .unwrap();
            registered_session_into_stream(
                Arc::clone(&server_socket),
                server_listener.clone(),
                registered,
                4096,
            )
        };
        let connect_unknown = connect_stream_via_listener(
            Arc::clone(&client_socket),
            client_listener.clone(),
            server_address,
            4096,
        );
        let (server_stream, client_stream_unknown) = tokio::join!(accept_unknown, connect_unknown);
        let mut client_stream_unknown = client_stream_unknown.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: [0x22; 20],
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut client_stream_unknown)
        .await
        .unwrap();

        assert_eq!(
            route_inbound_peer_by_handshake(
                server_stream,
                client_address,
                &router,
                Duration::from_secs(1),
            )
            .await
            .unwrap_err()
            .to_string(),
            "peer handshake info hash has no active torrent route"
        );

        drop(client_stream);
        drop(client_stream_unknown);
        tokio::task::yield_now().await;
        client_listener.shutdown().await.unwrap();
        server_listener.shutdown().await.unwrap();
        client_listener_task.await.unwrap();
        server_listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn routed_inbound_session_continues_after_pre_read_handshake() {
        let router = InboundPeerRouter::new();
        let mut routed = router.register(INFO_HASH, 1).await.unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (client, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
        let mut client = client.unwrap();
        let (stream, remote_address) = accepted.unwrap();
        let remote_handshake = Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        };
        remote_handshake.write_to(&mut client).await.unwrap();
        route_inbound_peer_by_handshake(stream, remote_address, &router, Duration::from_secs(1))
            .await
            .unwrap();

        let (address, handshake, _session) = accept_routed_peer_session(
            routed.recv().await.unwrap(),
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            listener.local_addr().unwrap().port(),
            None,
            true,
            false,
            &[],
            1024,
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert_eq!(address, remote_address);
        assert_eq!(handshake, remote_handshake);
        let local_handshake = Handshake::read_from(&mut client).await.unwrap();
        assert_eq!(local_handshake.info_hash, INFO_HASH);
        assert_eq!(local_handshake.peer_id, LOCAL_PEER_ID);
    }

    #[tokio::test]
    async fn shared_peer_listener_routes_two_torrents_on_one_address() {
        let listener = SharedPeerListener::bind(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            &[0],
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let listener_clone = listener.clone();
        assert_eq!(
            listener.local_addr().unwrap(),
            listener_clone.local_addr().unwrap()
        );
        let mut first = listener.register([1; 20], 1).await.unwrap();
        let mut second = listener.register([2; 20], 1).await.unwrap();

        for (info_hash, peer_id) in [([1; 20], [3; 20]), ([2; 20], [4; 20])] {
            let mut stream = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id,
            }
            .write_to(&mut stream)
            .await
            .unwrap();
        }

        assert_eq!(first.recv().await.unwrap().handshake.info_hash, [1; 20]);
        assert_eq!(second.recv().await.unwrap().handshake.info_hash, [2; 20]);
    }

    #[tokio::test]
    async fn shared_peer_listener_detects_mse_and_routes_encrypted_handshake() {
        let listener = SharedPeerListener::bind(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            &[0],
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let address = listener.local_addr().unwrap();
        let info_hash = [0x51; 20];
        let peer_id = [0x52; 20];
        let mut routed = listener.register(info_hash, 1).await.unwrap();

        let client = tokio::spawn(async move {
            let stream = TcpStream::connect(address).await.unwrap();
            let mut stream = crate::encryption::initiate_mse(stream, info_hash)
                .await
                .unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id,
            }
            .write_to(&mut stream)
            .await
            .unwrap();
        });

        let routed = tokio::time::timeout(Duration::from_secs(2), routed.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(routed.handshake.info_hash, info_hash);
        assert_eq!(routed.handshake.peer_id, peer_id);
        assert!(matches!(routed.stream, PeerTransport::MseTcp(_)));
        client.await.unwrap();
    }

    #[tokio::test]
    async fn routed_inbound_records_tracker_generation_after_completed_handshake() {
        let listener = SharedPeerListener::bind(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            &[0],
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let address = listener.local_addr().unwrap();
        let mut routed = listener.register(INFO_HASH, 1).await.unwrap();
        let (accepted_sender, mut accepted_receiver) = tokio::sync::mpsc::channel(1);
        let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let (_generation, generation_updates) = tokio::sync::watch::channel(9_u64);
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let server = tokio::spawn(async move {
            accept_routed_peer_sessions_until_shutdown(
                &mut routed,
                INFO_HASH,
                LOCAL_PEER_ID,
                None,
                address.port(),
                None,
                false,
                false,
                &[],
                1024,
                Duration::from_secs(1),
                accepted_sender,
                slots,
                Some(generation_updates),
                shutdown_receiver,
            )
            .await
            .unwrap()
        });

        let mut peer = TcpStream::connect(address).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        let local_handshake = Handshake::read_from(&mut peer).await.unwrap();
        assert_eq!(local_handshake.info_hash, INFO_HASH);
        let (_, _, session) = accepted_receiver.recv().await.unwrap();
        assert_eq!(session.tracker_generation, Some(9));

        shutdown_sender.send(true).unwrap();
        assert_eq!(server.await.unwrap(), 1);
    }

    #[test]
    fn download_progress_calculates_percent_speed_and_eta_from_two_snapshots() {
        let file = FileItem {
            id: "progress".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "file.bin".to_string(),
                    piece_length: 500,
                    pieces: vec![[1; 20], [2; 20]],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1_000)),
                },
            },
            metainfo_file_path: None,
            dir_path: None,
            status: FileDownloadStatus::Downloading,
            total_size: 1_000,
            downloaded: 500,
            uploaded: 80,
            left: 500,
            selected_pieces: vec![true, true],
            finished_pieces: vec![true, false],
            verified_pieces: vec![true, false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };

        let progress = DownloadProgress::from_file(&file, 200, 30);

        assert_eq!(progress.percent, 50.0);
        assert_eq!(progress.download_bytes_per_second, 300);
        assert_eq!(progress.upload_bytes_per_second, 50);
        assert_eq!(progress.verified_pieces, 1);
        assert_eq!(progress.eta_seconds, Some(2));
    }

    #[test]
    fn download_progress_sampler_baselines_restored_counters_before_reporting_rate() {
        let mut file = FileItem {
            id: "restored-progress".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "file.bin".to_string(),
                    piece_length: 500,
                    pieces: vec![[1; 20], [2; 20], [3; 20]],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1_500)),
                },
            },
            metainfo_file_path: None,
            dir_path: None,
            status: FileDownloadStatus::Downloading,
            total_size: 1_500,
            downloaded: 500,
            uploaded: 80,
            left: 1_000,
            selected_pieces: vec![true, true, true],
            finished_pieces: vec![true, false, false],
            verified_pieces: vec![true, false, false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let mut sampler = DownloadProgressSampler::default();

        let first = sampler.sample(&file);

        assert_eq!(first.downloaded, 500);
        assert_eq!(first.uploaded, 80);
        assert_eq!(first.download_bytes_per_second, 0);
        assert_eq!(first.upload_bytes_per_second, 0);
        assert_eq!(first.eta_seconds, None);

        file.downloaded = 1_000;
        file.uploaded = 110;
        file.left = 500;
        file.finished_pieces[1] = true;
        file.verified_pieces[1] = true;

        let second = sampler.sample(&file);

        assert_eq!(second.downloaded, 1_000);
        assert_eq!(second.download_bytes_per_second, 500);
        assert_eq!(second.upload_bytes_per_second, 30);
        assert_eq!(second.eta_seconds, Some(1));
    }

    #[test]
    fn download_progress_ignores_unselected_verified_pieces() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        file.metainfo.info.pieces = vec![[1; 20], [2; 20]];
        file.metainfo.info.piece_length = 5;
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(10));
        file.total_size = 10;
        file.selected_pieces = vec![false, true];
        file.finished_pieces = vec![true, false];
        file.verified_pieces = vec![true, false];
        file.refresh_selection_progress();

        let progress = DownloadProgress::from_file(&file, 0, 0);

        assert_eq!(progress.percent, 0.0);
        assert_eq!(progress.downloaded, 0);
        assert_eq!(progress.total_size, 5);
        assert_eq!(progress.verified_pieces, 0);
        assert_eq!(progress.total_pieces, 1);
        assert_eq!(progress.eta_seconds, None);
    }

    #[tokio::test]
    async fn pex_peer_batch_close_is_normal_only_after_shutdown() {
        let (peer_batches, batches) = tokio::sync::mpsc::channel(1);
        drop(batches);
        let (shutdown_sender, mut shutdown) = tokio::sync::watch::channel(false);

        let error = send_pex_peer_batch_until_shutdown(&peer_batches, Vec::new(), &mut shutdown)
            .await
            .unwrap_err();
        assert_eq!(error, "PEX peer batch receiver is closed");

        shutdown_sender.send(true).unwrap();
        assert!(
            !send_pex_peer_batch_until_shutdown(&peer_batches, Vec::new(), &mut shutdown,)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn tracker_peer_info_connects_to_tcp_peer() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let peer = PeerInfo {
            peer_id: Some(REMOTE_PEER_ID),
            ip: "127.0.0.1".to_string(),
            port,
        };

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut byte = [0; 1];
            socket.read_exact(&mut byte).await.unwrap();
            assert_eq!(byte, [0x2a]);
            socket.write_all(&[0x2b]).await.unwrap();
        });

        let mut stream = connect_to_peer(&peer, Duration::from_secs(1))
            .await
            .unwrap();
        stream.write_all(&[0x2a]).await.unwrap();
        let mut response = [0; 1];
        stream.read_exact(&mut response).await.unwrap();

        server.await.unwrap();
        assert_eq!(response, [0x2b]);
    }

    #[tokio::test]
    async fn tracker_peer_info_reports_connection_refused() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let peer = PeerInfo {
            peer_id: Some(REMOTE_PEER_ID),
            ip: "127.0.0.1".to_string(),
            port,
        };

        let error = connect_to_peer(&peer, Duration::from_secs(1))
            .await
            .unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionRefused);
    }

    #[tokio::test]
    async fn peer_listener_tries_next_candidate_when_port_is_in_use() {
        let ip = "127.0.0.1".parse().unwrap();
        let occupied = TcpListener::bind((ip, 0)).await.unwrap();
        let occupied_port = occupied.local_addr().unwrap().port();

        let listener = bind_peer_listener(ip, &[occupied_port, 0]).await.unwrap();

        assert_eq!(listener.local_addr().unwrap().ip(), ip);
        assert_ne!(listener.local_addr().unwrap().port(), occupied_port);
    }

    #[tokio::test]
    async fn peer_listener_rejects_empty_candidates_and_reports_exhausted_port() {
        let ip = "127.0.0.1".parse().unwrap();
        assert_eq!(
            bind_peer_listener(ip, &[]).await.unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );

        let occupied = TcpListener::bind((ip, 0)).await.unwrap();
        let occupied_port = occupied.local_addr().unwrap().port();
        assert_eq!(
            bind_peer_listener(ip, &[occupied_port])
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::AddrInUse
        );
    }

    #[tokio::test]
    async fn accepted_tcp_peer_exchanges_handshake_and_local_bitfield() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (remote_address, remote_handshake, session) = accept_next_peer_session(
                &listener,
                INFO_HASH,
                LOCAL_PEER_ID,
                None,
                &[true, false, true],
                64,
                Duration::from_secs(1),
                Duration::from_secs(1),
            )
            .await
            .unwrap();
            assert!(remote_address.ip().is_loopback());
            assert_ne!(remote_address.port(), 0);
            assert_eq!(remote_handshake.peer_id, REMOTE_PEER_ID);
            assert!(session.state.am_choking);
            assert!(!session.state.am_interested);
        });

        let mut peer = TcpStream::connect(address).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        let local_handshake = Handshake::read_from(&mut peer).await.unwrap();
        assert_eq!(local_handshake.info_hash, INFO_HASH);
        assert_eq!(local_handshake.peer_id, LOCAL_PEER_ID);
        assert!(local_handshake.supports_extension_protocol());
        assert_eq!(
            PeerMessage::read_from(&mut peer, 64).await.unwrap(),
            PeerMessage::Bitfield {
                bytes: vec![0b1010_0000]
            }
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn inbound_peers_exchange_extended_handshake_only_when_remote_supports_bep10() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            accept_peer_session_with_listen_port(
                stream,
                INFO_HASH,
                LOCAL_PEER_ID,
                Some(12_345),
                Some(address.port()),
                None,
                true,
                false,
                &[],
                128,
                Duration::from_secs(1),
                Duration::from_secs(1),
            )
            .await
            .unwrap()
        });

        let mut peer = TcpStream::connect(address).await.unwrap();
        let mut remote_handshake = Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        };
        remote_handshake.enable_extension_protocol();
        remote_handshake.write_to(&mut peer).await.unwrap();

        let local_handshake = Handshake::read_from(&mut peer).await.unwrap();
        assert!(local_handshake.supports_extension_protocol());
        let local_extended = PeerMessage::read_from(&mut peer, 128).await.unwrap();
        assert_eq!(
            ExtendedHandshake::decode_listen_port(&local_extended).unwrap(),
            Some(address.port())
        );
        assert_eq!(
            ExtendedHandshake::decode_message(&local_extended).unwrap(),
            ExtendedHandshake {
                extensions: BTreeMap::from([
                    (b"lt_tex".to_vec(), LT_TEX_EXTENSION_ID),
                    (b"ut_metadata".to_vec(), UT_METADATA_EXTENSION_ID),
                    (b"ut_pex".to_vec(), crate::peer::pex::UT_PEX_EXTENSION_ID,),
                ]),
                metadata_size: Some(12_345),
            }
        );

        let (received_handshake, _session) = server.await.unwrap();
        assert!(received_handshake.supports_extension_protocol());
    }

    #[tokio::test]
    async fn private_inbound_extended_handshake_omits_pex() {
        let (mut local, mut peer) = tokio::io::duplex(512);
        let mut remote_handshake = Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        };
        remote_handshake.enable_extension_protocol();

        let local = complete_inbound_handshake_and_initial_messages(
            &mut local,
            remote_handshake,
            PeerHandshakeConfig {
                info_hash: INFO_HASH,
                upgraded_info_hash: None,
                local_peer_id: LOCAL_PEER_ID,
                local_metadata_size: Some(123),
                local_listen_port: Some(6881),
                local_dht_port: None,
                allow_pex: false,
                enable_v2: false,
                local_verified_pieces: Some(&[]),
            },
        );
        let peer = async {
            let handshake = Handshake::read_from(&mut peer).await.unwrap();
            assert!(handshake.supports_extension_protocol());
            let message = PeerMessage::read_from(&mut peer, 512).await.unwrap();
            ExtendedHandshake::decode_message(&message).unwrap()
        };

        let (local, extended) = tokio::join!(local, peer);
        local.unwrap();
        assert_eq!(extended.extensions, local_extension_ids(false));
        assert_eq!(extended.metadata_size, Some(123));
    }

    #[tokio::test]
    async fn v2_handshake_config_sets_bep52_capability_without_changing_wire_hash() {
        let wire_info_hash = [0x52; 20];
        let (mut local, mut peer) = tokio::io::duplex(256);
        let local_exchange = exchange_handshake_and_initial_messages(
            &mut local,
            PeerHandshakeConfig {
                info_hash: wire_info_hash,
                upgraded_info_hash: None,
                local_peer_id: LOCAL_PEER_ID,
                local_metadata_size: None,
                local_listen_port: None,
                local_dht_port: None,
                allow_pex: true,
                enable_v2: true,
                local_verified_pieces: Some(&[]),
            },
            None,
            false,
            Duration::from_secs(1),
        );
        let remote = async {
            let received = Handshake::read_from(&mut peer).await.unwrap();
            assert_eq!(received.info_hash, wire_info_hash);
            assert!(received.supports_v2());
            Handshake {
                reserved: [0; 8],
                info_hash: wire_info_hash,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut peer)
            .await
            .unwrap();
        };

        let (result, ()) = tokio::join!(local_exchange, remote);
        assert_eq!(result.unwrap().0.info_hash, wire_info_hash);
    }

    #[tokio::test]
    async fn inbound_listener_sends_dht_port_and_hybrid_v2_capability() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let (accepted_sender, mut accepted_receiver) = tokio::sync::mpsc::channel(1);
        let server = tokio::spawn(async move {
            accept_peer_sessions_until_shutdown(
                &listener,
                INFO_HASH,
                LOCAL_PEER_ID,
                None,
                Some(49_001),
                true,
                true,
                &[],
                64,
                Duration::from_secs(1),
                Duration::from_secs(1),
                accepted_sender,
                std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
                None,
                shutdown_receiver,
            )
            .await
            .unwrap()
        });

        let mut peer = TcpStream::connect(address).await.unwrap();
        let mut remote_handshake = Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        };
        remote_handshake.enable_dht();
        remote_handshake.write_to(&mut peer).await.unwrap();

        let local_handshake = Handshake::read_from(&mut peer).await.unwrap();
        assert!(local_handshake.supports_dht());
        assert!(local_handshake.supports_v2());
        assert_eq!(
            PeerMessage::read_from(&mut peer, 64).await.unwrap(),
            PeerMessage::Port { port: 49_001 }
        );
        let (_, received_handshake, _session) = accepted_receiver.recv().await.unwrap();
        assert!(received_handshake.supports_dht());

        shutdown_sender.send(true).unwrap();
        assert_eq!(server.await.unwrap(), 1);
    }

    #[tokio::test]
    async fn peer_listener_records_tracker_generation_after_completed_handshake() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let (_generation, generation_updates) = tokio::sync::watch::channel(7_u64);
        let (accepted_sender, mut accepted_receiver) = tokio::sync::mpsc::channel(1);
        let server = tokio::spawn(async move {
            accept_peer_sessions_until_shutdown(
                &listener,
                INFO_HASH,
                LOCAL_PEER_ID,
                None,
                None,
                true,
                false,
                &[],
                64,
                Duration::from_secs(1),
                Duration::from_secs(1),
                accepted_sender,
                std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
                Some(generation_updates),
                shutdown_receiver,
            )
            .await
            .unwrap()
        });

        let mut peer = TcpStream::connect(address).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        let local_handshake = Handshake::read_from(&mut peer).await.unwrap();
        assert_eq!(local_handshake.peer_id, LOCAL_PEER_ID);

        let (remote_address, remote_handshake, session) = accepted_receiver.recv().await.unwrap();
        assert!(remote_address.ip().is_loopback());
        assert_eq!(remote_handshake.peer_id, REMOTE_PEER_ID);
        assert_eq!(session.tracker_generation, Some(7));
        shutdown_sender.send(true).unwrap();
        let accepted_count = server.await.unwrap();

        assert_eq!(accepted_count, 1);
    }

    #[tokio::test]
    async fn inbound_listener_reserves_channel_capacity_before_accepting_socket() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let held_permit = sender.reserve().await.unwrap();
        let server_sender = sender.clone();
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let server = tokio::spawn(async move {
            accept_peer_sessions_until_shutdown(
                &listener,
                INFO_HASH,
                LOCAL_PEER_ID,
                None,
                None,
                true,
                false,
                &[],
                64,
                Duration::from_secs(1),
                Duration::from_secs(1),
                server_sender,
                std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
                None,
                shutdown,
            )
            .await
            .unwrap()
        });
        let mut peer = TcpStream::connect(address).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut peer)
        .await
        .unwrap();

        assert!(
            tokio::time::timeout(Duration::from_millis(20), Handshake::read_from(&mut peer))
                .await
                .is_err()
        );
        drop(held_permit);
        assert_eq!(
            Handshake::read_from(&mut peer).await.unwrap().peer_id,
            LOCAL_PEER_ID
        );
        receiver.recv().await.unwrap();
        stop.send(true).unwrap();

        assert_eq!(server.await.unwrap(), 1);
    }

    #[tokio::test]
    async fn accepted_tcp_peer_rejects_wrong_info_hash() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let error = accept_next_peer_session(
                &listener,
                INFO_HASH,
                LOCAL_PEER_ID,
                None,
                &[],
                64,
                Duration::from_secs(1),
                Duration::from_secs(1),
            )
            .await
            .err()
            .unwrap();
            assert_eq!(
                error.to_string(),
                "peer handshake info hash does not match torrent"
            );
        });

        let mut peer = TcpStream::connect(address).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: [0x99; 20],
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        let mut byte = [0; 1];
        assert_eq!(peer.read(&mut byte).await.unwrap(), 0);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn accepted_tcp_peer_rejects_local_peer_id_before_replying() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let error = accept_next_peer_session(
                &listener,
                INFO_HASH,
                LOCAL_PEER_ID,
                None,
                &[],
                64,
                Duration::from_secs(1),
                Duration::from_secs(1),
            )
            .await
            .err()
            .unwrap();
            assert_eq!(error.to_string(), "peer id matches local peer id");
        });

        let mut peer = TcpStream::connect(address).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: LOCAL_PEER_ID,
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        let mut byte = [0; 1];
        assert_eq!(peer.read(&mut byte).await.unwrap(), 0);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn inbound_listener_continues_after_rejected_peer_handshake() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let server = tokio::spawn(async move {
            accept_peer_sessions_until_shutdown(
                &listener,
                INFO_HASH,
                LOCAL_PEER_ID,
                None,
                None,
                true,
                false,
                &[],
                64,
                Duration::from_secs(1),
                Duration::from_secs(1),
                sender,
                std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
                None,
                shutdown,
            )
            .await
            .unwrap()
        });

        let mut rejected_peer = TcpStream::connect(address).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: LOCAL_PEER_ID,
        }
        .write_to(&mut rejected_peer)
        .await
        .unwrap();
        let mut byte = [0; 1];
        assert_eq!(rejected_peer.read(&mut byte).await.unwrap(), 0);

        let mut accepted_peer = TcpStream::connect(address).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut accepted_peer)
        .await
        .unwrap();
        assert_eq!(
            Handshake::read_from(&mut accepted_peer)
                .await
                .unwrap()
                .peer_id,
            LOCAL_PEER_ID
        );

        let (_, handshake, _) = receiver.recv().await.unwrap();
        assert_eq!(handshake.peer_id, REMOTE_PEER_ID);
        stop.send(true).unwrap();
        assert_eq!(server.await.unwrap(), 1);
    }

    #[tokio::test]
    async fn outgoing_peer_rejects_tracker_entry_with_local_peer_id_before_connecting() {
        let peer = PeerInfo {
            peer_id: Some(LOCAL_PEER_ID),
            ip: "127.0.0.1".to_string(),
            port: 1,
        };

        let error = connect_peer_session(
            &peer,
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            &[],
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .err()
        .unwrap();

        assert_eq!(error.to_string(), "peer id matches local peer id");
    }

    #[tokio::test]
    async fn connected_stream_establishes_ready_outbound_peer_session() {
        let (local, mut peer) = tokio::io::duplex(1_024);
        let local = establish_outbound_peer_session_with_policy(
            local,
            Some(REMOTE_PEER_ID),
            INFO_HASH,
            LOCAL_PEER_ID,
            Some(12_345),
            Some(6_881),
            Some(49_001),
            false,
            false,
            &[true, false, true],
            512,
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        let remote = async {
            let handshake = Handshake::read_from(&mut peer).await.unwrap();
            assert_eq!(handshake.info_hash, INFO_HASH);
            assert_eq!(handshake.peer_id, LOCAL_PEER_ID);
            assert!(handshake.supports_extension_protocol());
            assert!(handshake.supports_dht());

            let mut handshake = Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            };
            handshake.enable_extension_protocol();
            handshake.enable_dht();
            handshake.write_to(&mut peer).await.unwrap();

            assert_eq!(
                PeerMessage::read_from(&mut peer, 512).await.unwrap(),
                PeerMessage::Bitfield {
                    bytes: vec![0b1010_0000]
                }
            );
            assert_eq!(
                PeerMessage::read_from(&mut peer, 512).await.unwrap(),
                PeerMessage::Port { port: 49_001 }
            );
            let extended = PeerMessage::read_from(&mut peer, 512).await.unwrap();
            assert_eq!(
                ExtendedHandshake::decode_listen_port(&extended).unwrap(),
                Some(6_881)
            );
            assert_eq!(
                ExtendedHandshake::decode_message(&extended).unwrap(),
                ExtendedHandshake {
                    extensions: BTreeMap::from([(
                        b"ut_metadata".to_vec(),
                        UT_METADATA_EXTENSION_ID,
                    )]),
                    metadata_size: Some(12_345),
                }
            );
            PeerMessage::Bitfield {
                bytes: vec![0b0100_0000],
            }
            .write_to(&mut peer)
            .await
            .unwrap();
            PeerMessage::Unchoke.write_to(&mut peer).await.unwrap();
        };

        let (local, ()) = tokio::join!(local, remote);
        let (remote_handshake, mut session) = local.unwrap();
        assert_eq!(remote_handshake.peer_id, REMOTE_PEER_ID);
        assert!(session.is_outbound);
        assert!(session.sent_peer_message);
        assert_eq!(
            session.receive_next().await.unwrap(),
            PeerMessage::Bitfield {
                bytes: vec![0b0100_0000]
            }
        );
        assert!(
            session
                .peer_piece_availability
                .as_ref()
                .unwrap()
                .has_piece(1)
        );
        assert_eq!(session.receive_next().await.unwrap(), PeerMessage::Unchoke);
        assert!(!session.state.peer_choking);
    }

    #[tokio::test]
    async fn connected_stream_rejects_unexpected_peer_id() {
        let (local, mut peer) = tokio::io::duplex(256);
        let local = establish_outbound_peer_session_with_policy(
            local,
            Some(REMOTE_PEER_ID),
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            None,
            None,
            true,
            false,
            &[],
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        let remote = async {
            Handshake::read_from(&mut peer).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: [0x33; 20],
            }
            .write_to(&mut peer)
            .await
            .unwrap();
        };

        let (local, ()) = tokio::join!(local, remote);
        assert_eq!(
            local.err().unwrap().to_string(),
            "peer handshake peer id does not match tracker response"
        );
    }

    #[tokio::test]
    async fn outbound_peer_receives_local_metadata_size_and_listen_port() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = PeerInfo {
            peer_id: None,
            ip: address.ip().to_string(),
            port: address.port(),
        };
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let local_handshake = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(local_handshake.peer_id, LOCAL_PEER_ID);
            let mut remote_handshake = Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            };
            remote_handshake.enable_extension_protocol();
            remote_handshake.write_to(&mut stream).await.unwrap();
            let extended = PeerMessage::read_from(&mut stream, 128).await.unwrap();
            assert_eq!(
                ExtendedHandshake::decode_listen_port(&extended).unwrap(),
                Some(6881)
            );
            assert_eq!(
                ExtendedHandshake::decode_message(&extended).unwrap(),
                ExtendedHandshake {
                    extensions: BTreeMap::from([
                        (b"lt_tex".to_vec(), LT_TEX_EXTENSION_ID),
                        (b"ut_metadata".to_vec(), UT_METADATA_EXTENSION_ID),
                        (b"ut_pex".to_vec(), crate::peer::pex::UT_PEX_EXTENSION_ID,),
                    ]),
                    metadata_size: Some(12_345),
                }
            );
        });

        let (remote_handshake, _session) = connect_peer_session_with_listen_port(
            &peer,
            INFO_HASH,
            LOCAL_PEER_ID,
            Some(12_345),
            Some(6881),
            &[],
            128,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert_eq!(remote_handshake.peer_id, REMOTE_PEER_ID);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn outbound_peer_receives_dht_port_only_when_both_handshakes_support_dht() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = PeerInfo {
            peer_id: None,
            ip: "127.0.0.1".to_string(),
            port: listener.local_addr().unwrap().port(),
        };
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let local_handshake = Handshake::read_from(&mut stream).await.unwrap();
            assert!(local_handshake.supports_dht());
            let mut remote_handshake = Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            };
            remote_handshake.enable_dht();
            remote_handshake.write_to(&mut stream).await.unwrap();

            assert_eq!(
                PeerMessage::read_from(&mut stream, 64).await.unwrap(),
                PeerMessage::Port { port: 49001 }
            );
        });

        let (remote_handshake, _session) = connect_peer_session_with_ports(
            &peer,
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            None,
            Some(49001),
            &[],
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert!(remote_handshake.supports_dht());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn outbound_peer_does_not_receive_dht_port_without_remote_capability() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = PeerInfo {
            peer_id: None,
            ip: "127.0.0.1".to_string(),
            port: listener.local_addr().unwrap().port(),
        };
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let local_handshake = Handshake::read_from(&mut stream).await.unwrap();
            assert!(local_handshake.supports_dht());
            Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut stream)
            .await
            .unwrap();

            let received = tokio::time::timeout(
                Duration::from_millis(50),
                PeerMessage::read_from(&mut stream, 64),
            )
            .await;
            assert!(!matches!(received, Ok(Ok(PeerMessage::Port { .. }))));
        });

        connect_peer_session_with_ports(
            &peer,
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            None,
            Some(49001),
            &[],
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        server.await.unwrap();
    }

    #[tokio::test]
    async fn tracker_peer_connects_and_returns_ready_peer_session() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = PeerInfo {
            peer_id: Some(REMOTE_PEER_ID),
            ip: "127.0.0.1".to_string(),
            port: listener.local_addr().unwrap().port(),
        };

        let mock = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let handshake = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(handshake.info_hash, INFO_HASH);
            assert_eq!(handshake.peer_id, LOCAL_PEER_ID);

            Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 64).await.unwrap(),
                PeerMessage::Bitfield {
                    bytes: vec![0b1010_0000]
                }
            );
            PeerMessage::Bitfield {
                bytes: vec![0b1000_0000],
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
            PeerMessage::Have { piece_index: 3 }
                .write_to(&mut stream)
                .await
                .unwrap();
        });

        let (remote_handshake, mut session) = connect_peer_session(
            &peer,
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            &[true, false, true, false],
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(remote_handshake.peer_id, REMOTE_PEER_ID);
        assert!(!session.state.am_interested);
        assert!(session.state.peer_choking);
        assert!(matches!(
            session.receive_next().await.unwrap(),
            PeerMessage::Bitfield { .. }
        ));
        assert!(
            session
                .peer_piece_availability
                .as_ref()
                .unwrap()
                .has_piece(0)
        );
        assert_eq!(session.receive_next().await.unwrap(), PeerMessage::Unchoke);
        assert!(!session.state.peer_choking);
        assert_eq!(
            session.receive_next().await.unwrap(),
            PeerMessage::Have { piece_index: 3 }
        );
        mock.await.unwrap();
    }

    #[tokio::test]
    async fn unsorted_extension_handshake_continues_through_request_and_verified_piece() {
        control_preamble_downloads_verified_piece(false).await;
    }

    #[tokio::test]
    async fn fast_control_preamble_continues_through_request_and_verified_piece() {
        control_preamble_downloads_verified_piece(true).await;
    }

    async fn control_preamble_downloads_verified_piece(fast: bool) {
        let directory = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(directory.path(), false);
        file.left = 5;
        file.downloaded = 0;
        let (client, mut peer) = tokio::io::duplex(4096);
        let mut session =
            PeerSession::new(client, PeerState::default(), 1024, Duration::from_secs(1));
        if fast {
            session.enable_fast_extension();
        }
        session.configure_piece_availability(1).unwrap();
        PeerMessage::Port { port: 49001 }
            .write_to(&mut peer)
            .await
            .unwrap();
        session.process_next(&mut file).await.unwrap();
        PeerMessage::Extended {
            extension_id: 0,
            payload: b"d1:md6:ut_pexi1e11:ut_metadatai2ee1:pi31943ee".to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.process_next(&mut file).await.unwrap();
        PeerMessage::Interested.write_to(&mut peer).await.unwrap();
        session.process_next(&mut file).await.unwrap();
        (if fast {
            PeerMessage::HaveAll
        } else {
            PeerMessage::Bitfield { bytes: vec![0x80] }
        })
        .write_to(&mut peer)
        .await
        .unwrap();
        session.process_next(&mut file).await.unwrap();
        PeerMessage::Unchoke.write_to(&mut peer).await.unwrap();
        session.process_next(&mut file).await.unwrap();
        let request = loop {
            let message = PeerMessage::read_from(&mut peer, 1024).await.unwrap();
            if matches!(message, PeerMessage::Request { .. }) {
                break message;
            }
        };
        assert_eq!(
            request,
            PeerMessage::Request {
                piece_index: 0,
                begin: 0,
                length: 5
            }
        );
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        let (_, downloaded, _) = session.process_next(&mut file).await.unwrap();
        assert!(downloaded);
        assert!(file.finished_pieces[0]);
        assert_eq!(
            &tokio::fs::read(directory.path().join("upload.bin"))
                .await
                .unwrap()[..5],
            b"hello"
        );
    }

    #[tokio::test]
    async fn peer_session_applies_incremental_extended_handshake_per_peer() {
        let (client, mut peer) = tokio::io::duplex(256);
        let mut session =
            PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        let first = ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 3), (b"ut_pex".to_vec(), 4)]),
            metadata_size: Some(32_769),
        }
        .encode_message_with_listen_port(Some(6881))
        .unwrap();
        first.write_to(&mut peer).await.unwrap();

        assert_eq!(session.receive_next().await.unwrap(), first);
        assert_eq!(session.remote_extension_id(b"ut_metadata"), Some(3));
        assert_eq!(session.remote_extension_id(b"ut_pex"), Some(4));
        assert_eq!(session.remote_metadata_size(), Some(32_769));
        assert_eq!(session.remote_listen_port(), Some(6881));

        let update = ExtendedHandshake {
            extensions: BTreeMap::from([
                (b"LT_metadata".to_vec(), 9),
                (b"ut_metadata".to_vec(), 0),
            ]),
            metadata_size: None,
        }
        .encode_message()
        .unwrap();
        update.write_to(&mut peer).await.unwrap();

        assert_eq!(session.receive_next().await.unwrap(), update);
        assert_eq!(session.remote_extension_id(b"ut_metadata"), None);
        assert_eq!(session.remote_extension_id(b"ut_pex"), Some(4));
        assert_eq!(session.remote_extension_id(b"LT_metadata"), Some(9));
        assert_eq!(session.remote_metadata_size(), Some(32_769));
        assert_eq!(session.remote_listen_port(), Some(6881));

        let repeated_port = ExtendedHandshake {
            extensions: BTreeMap::new(),
            metadata_size: None,
        }
        .encode_message_with_listen_port(Some(6881))
        .unwrap();
        repeated_port.write_to(&mut peer).await.unwrap();
        assert_eq!(session.receive_next().await.unwrap(), repeated_port);

        let changed_port = ExtendedHandshake {
            extensions: BTreeMap::new(),
            metadata_size: None,
        }
        .encode_message_with_listen_port(Some(6882))
        .unwrap();
        changed_port.write_to(&mut peer).await.unwrap();
        assert_eq!(
            session.receive_next().await.unwrap_err().to_string(),
            "peer changed listen port during the session"
        );

        let bitfield = PeerMessage::Bitfield { bytes: vec![0x80] };
        bitfield.write_to(&mut peer).await.unwrap();
        assert_eq!(session.receive_next().await.unwrap(), bitfield);
    }

    #[tokio::test]
    async fn peer_session_reports_received_dht_ports_once_in_wire_order() {
        let (client, mut peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        assert_eq!(session.take_received_dht_port(), None);
        PeerMessage::Port { port: 49_001 }
            .write_to(&mut peer)
            .await
            .unwrap();
        PeerMessage::Port { port: 49_002 }
            .write_to(&mut peer)
            .await
            .unwrap();

        assert_eq!(
            session.receive_next().await.unwrap(),
            PeerMessage::Port { port: 49_001 }
        );
        assert_eq!(
            session.receive_next().await.unwrap(),
            PeerMessage::Port { port: 49_002 }
        );
        assert_eq!(session.take_received_dht_port(), Some(49_001));
        assert_eq!(session.take_received_dht_port(), Some(49_002));
        assert_eq!(session.take_received_dht_port(), None);
    }

    #[test]
    fn peer_session_uses_listen_port_for_inbound_pex_address() {
        let (stream, _peer) = tokio::io::duplex(64);
        let mut inbound =
            PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(1));
        let remote_socket: SocketAddr = "192.0.2.1:50000".parse().unwrap();

        assert_eq!(inbound.pex_address(remote_socket), None);
        assert_eq!(inbound.pex_flags(), 0);
        inbound.remote_listen_port = Some(6881);
        assert_eq!(
            inbound.pex_address(remote_socket),
            Some("192.0.2.1:6881".parse().unwrap())
        );

        inbound.mark_outbound();
        assert_eq!(inbound.pex_address(remote_socket), Some(remote_socket));
        assert_eq!(inbound.pex_flags(), PEX_FLAG_OUTGOING);
    }

    #[tokio::test]
    async fn pex_registry_preserves_outgoing_flag_in_events_and_snapshots() {
        let registry = PexPeerRegistry::new();
        let mut events = registry.subscribe();
        let first: SocketAddr = "192.0.2.1:6881".parse().unwrap();
        let second: SocketAddr = "192.0.2.2:6881".parse().unwrap();

        assert!(registry.register(first, PEX_FLAG_OUTGOING).await.is_empty());
        assert_eq!(
            events.recv().await.unwrap(),
            PexPeerEvent::Connected(first, PEX_FLAG_OUTGOING)
        );
        assert_eq!(
            registry.register(second, 0).await,
            vec![(first, PEX_FLAG_OUTGOING)]
        );
    }

    #[tokio::test]
    async fn peer_session_sends_pex_with_remote_id_at_most_once_per_minute() {
        let (client, mut peer) = tokio::io::duplex(4096);
        let mut session =
            PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(1));
        let first_address: SocketAddrV4 = "192.0.2.1:6881".parse().unwrap();
        let second_address: SocketAddrV4 = "192.0.2.2:6881".parse().unwrap();
        let mut queue = PexEventQueue::default();
        queue.connected(first_address.into(), 0x10);
        let started_at = tokio::time::Instant::now();
        assert!(
            !session
                .send_pending_pex_at(&mut queue, started_at)
                .await
                .unwrap()
        );

        let handshake = ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_pex".to_vec(), 9)]),
            metadata_size: None,
        }
        .encode_message()
        .unwrap();
        handshake.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();

        assert!(
            session
                .send_pending_pex_at(&mut queue, started_at)
                .await
                .unwrap()
        );
        let first = PeerMessage::read_from(&mut peer, 4096).await.unwrap();
        assert_eq!(
            PexMessage::decode(&first, 9, true).unwrap().added[0].address,
            first_address
        );

        queue.connected(second_address.into(), 0);
        assert!(
            !session
                .send_pending_pex_at(&mut queue, started_at + Duration::from_secs(59))
                .await
                .unwrap()
        );
        assert!(
            session
                .send_pending_pex_at(&mut queue, started_at + Duration::from_secs(60))
                .await
                .unwrap()
        );
        let second = PeerMessage::read_from(&mut peer, 4096).await.unwrap();
        assert_eq!(
            PexMessage::decode(&second, 9, false).unwrap().added[0].address,
            second_address
        );
    }

    #[tokio::test]
    async fn peer_session_keeps_pex_queue_when_write_fails() {
        let (client, mut peer) = tokio::io::duplex(4096);
        let mut session =
            PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(1));
        let handshake = ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_pex".to_vec(), 9)]),
            metadata_size: None,
        }
        .encode_message()
        .unwrap();
        handshake.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();

        let mut queue = PexEventQueue::default();
        queue.connected("192.0.2.1:6881".parse().unwrap(), 0);
        drop(peer);

        session
            .send_pending_pex_at(&mut queue, tokio::time::Instant::now())
            .await
            .unwrap_err();

        assert!(queue.prepare(true).is_some());
    }

    fn conflicting_pex_fixture(ipv6: bool) -> PeerMessage {
        let (added, dropped, contacts) = if ipv6 {
            (
                b"added6".to_vec(),
                b"dropped6".to_vec(),
                [vec![0x20, 1], vec![0; 13], vec![1, 0x1a, 0xe1]].concat(),
            )
        } else {
            (
                b"added".to_vec(),
                b"dropped".to_vec(),
                vec![192, 0, 2, 1, 0x1a, 0xe1],
            )
        };
        let mut extra = contacts.clone();
        extra[1] ^= 1;
        let all = [contacts.clone(), extra].concat();
        PeerMessage::Extended {
            extension_id: UT_PEX_EXTENSION_ID,
            payload: BencodeValue::Dict(BTreeMap::from([
                (added, BencodeValue::String(all)),
                (dropped, BencodeValue::String(contacts)),
            ]))
            .encode(),
        }
    }

    #[tokio::test]
    async fn conflicting_pex_is_discarded_without_interrupting_piece() {
        let data = vec![7; 16384];
        let info = MetainfoContent {
            name: "pex.bin".into(),
            piece_length: data.len() as i64,
            pieces: vec![Sha1::digest(&data).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(data.len() as u64)),
        };
        let (client, mut peer) = tokio::io::duplex(65536);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..Default::default()
            },
            65536,
            Duration::from_secs(1),
        );
        session
            .start_piece_download(PieceDownloadPlan::from_metainfo(&info, 0).unwrap())
            .await
            .unwrap();
        PeerMessage::read_from(&mut peer, 65536).await.unwrap();
        for ipv6 in [false, true] {
            conflicting_pex_fixture(ipv6)
                .write_to(&mut peer)
                .await
                .unwrap();
            session.receive_next().await.unwrap();
            assert!(session.take_received_pex().is_none());
            assert!(!session.pending_pex_observation);
            assert!(session.has_received_pex);
            assert_eq!(session.sent_download_requests.len(), 1);
        }
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: data.clone(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(session.take_completed_piece(), Some(data));
        // Valid PEX must not reset the lifetime violation budget.
        PeerMessage::Extended {
            extension_id: UT_PEX_EXTENSION_ID,
            payload: b"de".to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        conflicting_pex_fixture(false)
            .write_to(&mut peer)
            .await
            .unwrap();
        assert_eq!(
            session.receive_next().await.unwrap_err().to_string(),
            "PEX conflicting contact limit reached"
        );
    }

    #[tokio::test]
    async fn conflicting_pex_consumes_initial_budget_and_keeps_structural_errors() {
        for payload in [
            BencodeValue::Dict(BTreeMap::from([(
                b"added".to_vec(),
                BencodeValue::String(vec![1; 51 * 6]),
            )]))
            .encode(),
            b"d5:added1:xe".to_vec(),
        ] {
            let (client, mut peer) = tokio::io::duplex(4096);
            let mut session =
                PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(1));
            conflicting_pex_fixture(false)
                .write_to(&mut peer)
                .await
                .unwrap();
            session.receive_next().await.unwrap();
            PeerMessage::Extended {
                extension_id: UT_PEX_EXTENSION_ID,
                payload,
            }
            .write_to(&mut peer)
            .await
            .unwrap();
            assert!(session.receive_next().await.is_err());
        }
    }

    #[tokio::test]
    async fn pex_noop_and_zero_port_do_not_interrupt_piece_download() {
        let data = vec![7; 16384];
        let info = MetainfoContent {
            name: "pex.bin".into(),
            piece_length: data.len() as i64,
            pieces: vec![Sha1::digest(&data).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(data.len() as u64)),
        };
        let (client, mut peer) = tokio::io::duplex(65536);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..Default::default()
            },
            65536,
            Duration::from_secs(1),
        );
        session
            .start_piece_download(PieceDownloadPlan::from_metainfo(&info, 0).unwrap())
            .await
            .unwrap();
        assert!(matches!(
            PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
            PeerMessage::Request { .. }
        ));
        for payload in [b"de".as_slice(), b"d5:added6:\x7f\0\0\x01\0\0e"] {
            PeerMessage::Extended {
                extension_id: UT_PEX_EXTENSION_ID,
                payload: payload.to_vec(),
            }
            .write_to(&mut peer)
            .await
            .unwrap();
            session.receive_next().await.unwrap();
            assert!(session.take_received_pex().is_none());
        }
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: data.clone(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(session.take_completed_piece(), Some(data));
    }

    #[tokio::test]
    async fn peer_session_parses_pex_and_tracks_initial_message_per_session() {
        let (client, mut peer) = tokio::io::duplex(4096);
        let mut session =
            PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(1));
        let first = PexMessage {
            added: vec![PexContact {
                address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6881),
                flags: 0x10,
            }],
            dropped: Vec::new(),
            added6: Vec::new(),
            dropped6: Vec::new(),
        };
        first
            .encode(UT_PEX_EXTENSION_ID, true)
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();

        session.receive_next().await.unwrap();
        assert_eq!(session.take_received_pex(), Some(first));
        assert_eq!(session.take_received_pex(), None);

        let overflow = PexMessage {
            added: (1..=51)
                .map(|last_octet| PexContact {
                    address: SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, last_octet), 6881),
                    flags: 0,
                })
                .collect(),
            dropped: Vec::new(),
            added6: Vec::new(),
            dropped6: Vec::new(),
        };
        overflow
            .encode(UT_PEX_EXTENSION_ID, true)
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();

        assert_eq!(
            session.receive_next().await.unwrap_err().to_string(),
            "non-initial PEX message must not add more than 50 contacts"
        );
    }

    #[test]
    fn private_wire_extensions_omit_pex_but_keep_metadata() {
        let public = local_extension_ids(true);
        assert_eq!(
            public.get(b"ut_metadata".as_slice()),
            Some(&UT_METADATA_EXTENSION_ID)
        );
        assert_eq!(public.get(b"ut_pex".as_slice()), Some(&UT_PEX_EXTENSION_ID));

        let private = local_extension_ids(false);
        assert_eq!(
            private.get(b"ut_metadata".as_slice()),
            Some(&UT_METADATA_EXTENSION_ID)
        );
        assert!(!private.contains_key(b"ut_pex".as_slice()));
        assert!(!download_extension_ids(false).contains_key(b"lt_tex".as_slice()));
        assert!(!local_extension_ids(true).contains_key(b"lt_tex".as_slice()));
        assert_eq!(
            download_extension_ids(true).get(b"lt_tex".as_slice()),
            Some(&LT_TEX_EXTENSION_ID)
        );
    }

    #[tokio::test]
    async fn supplemental_handshakes_preserve_full_local_advertisement() {
        for allow_pex in [false, true] {
            let (client, mut peer) = tokio::io::duplex(4096);
            let mut session =
                PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(1));
            session.configure_local_advertisement(Some(8180), Some(6882), allow_pex);
            let expected = session.local_advertisement.clone();
            if allow_pex {
                session
                    .advertise_tex(&["https://tracker.example/announce".to_owned()])
                    .await
                    .unwrap();
                let message = PeerMessage::read_from(&mut peer, 4096).await.unwrap();
                assert_eq!(
                    ExtendedHandshake::decode_message(&message).unwrap(),
                    expected
                );
                assert_eq!(
                    ExtendedHandshake::decode_listen_port(&message).unwrap(),
                    Some(6882)
                );
            }
            session.advertise_upload_only().await.unwrap();
            let message = PeerMessage::read_from(&mut peer, 4096).await.unwrap();
            assert_eq!(
                ExtendedHandshake::decode_message(&message).unwrap(),
                expected
            );
            assert_eq!(
                ExtendedHandshake::decode_listen_port(&message).unwrap(),
                Some(6882)
            );
            assert!(ExtendedHandshake::decode_upload_only(&message).unwrap());
            assert_eq!(
                ExtendedHandshake::decode_tracker_hash(&message).unwrap(),
                session.local_tracker_hash
            );
            session.advertise_upload_only().await.unwrap();
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(10),
                    PeerMessage::read_from(&mut peer, 4096)
                )
                .await
                .is_err()
            );
        }
    }

    #[tokio::test]
    #[ignore = "requires an explicitly authorized live peer and piece fixture environment"]
    async fn live_peer_full_advertisement_downloads_verified_piece() {
        let address: SocketAddr = std::env::var("RB_TEST_PEER").unwrap().parse().unwrap();
        let info_hash: [u8; 20] = hex::decode(std::env::var("RB_TEST_HASH").unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let piece_hash: [u8; 20] = hex::decode(std::env::var("RB_TEST_PIECE_SHA1").unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let piece_length: u64 = std::env::var("RB_TEST_PIECE_LENGTH")
            .unwrap()
            .parse()
            .unwrap();
        let count: usize = std::env::var("RB_TEST_PIECE_COUNT")
            .unwrap()
            .parse()
            .unwrap();
        let metadata_size: u64 = std::env::var("RB_TEST_METADATA_SIZE")
            .unwrap()
            .parse()
            .unwrap();
        assert!(piece_length > 0 && piece_length <= 32 * 1024 * 1024);
        assert!(count > 0 && count <= 1_000_000);
        let peer = PeerInfo {
            ip: address.ip().to_string(),
            port: address.port(),
            peer_id: None,
        };
        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(300), async {
            let (_, mut session) = connect_peer_session_with_listen_port(
                &peer,
                info_hash,
                LOCAL_PEER_ID,
                Some(metadata_size),
                None,
                &vec![false; count],
                1024 * 1024,
                Duration::from_secs(5),
                Duration::from_secs(5),
                Duration::from_secs(30),
            )
            .await
            .unwrap();
            while session.remote_extension_id(b"ut_pex").is_none() {
                session.receive_next().await.unwrap();
            }
            session.advertise_tex(&[]).await.unwrap();
            session
                .send(&PeerMessage::Extended {
                    extension_id: session.remote_extension_id(b"ut_pex").unwrap(),
                    payload: b"de".to_vec(),
                })
                .await
                .unwrap();
            session.send(&PeerMessage::Interested).await.unwrap();
            while session.state.peer_choking {
                session.receive_next().await.unwrap();
            }
            let info = MetainfoContent {
                name: "authorized-peer-probe.bin".into(),
                piece_length: piece_length as i64,
                pieces: vec![piece_hash],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(piece_length)),
            };
            session
                .start_piece_download(PieceDownloadPlan::from_metainfo(&info, 0).unwrap())
                .await
                .unwrap();
            let piece = loop {
                session.receive_next().await.unwrap();
                session.fill_download_request_window().await.unwrap();
                if let Some(piece) = session.take_completed_piece() {
                    break piece;
                }
            };
            assert_eq!(<[u8; 20]>::from(Sha1::digest(&piece)), piece_hash);
            let mut file = tempfile::tempfile().unwrap();
            std::io::Write::write_all(&mut file, &piece).unwrap();
            file.sync_all().unwrap();
            std::io::Seek::rewind(&mut file).unwrap();
            let mut persisted = Vec::new();
            std::io::Read::read_to_end(&mut file, &mut persisted).unwrap();
            assert_eq!(<[u8; 20]>::from(Sha1::digest(&persisted)), piece_hash);
            eprintln!(
                "live peer verified and persisted {} bytes after TEX/PEX in {:?}",
                piece.len(),
                started.elapsed()
            );
        })
        .await
        .expect("live peer trial exceeded five-minute budget");
    }

    #[tokio::test]
    async fn peer_session_receives_tex_and_remembers_binary_tracker_hash() {
        let (client, mut peer) = tokio::io::duplex(4096);
        let mut session =
            PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(1));
        let tracker_hash = [7; 20];
        ExtendedHandshake {
            extensions: BTreeMap::from([(b"lt_tex".to_vec(), 9)]),
            metadata_size: None,
        }
        .encode_message_with_tracker_hash(None, Some(tracker_hash))
        .unwrap()
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(session.remote_tracker_hash(), Some(tracker_hash));

        let tex = TexMessage {
            added: vec!["https://tracker.example/announce".to_owned()],
        };
        tex.encode(LT_TEX_EXTENSION_ID)
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(session.take_received_tex(), Some(tex));
        assert_eq!(session.take_received_tex(), None);
    }

    #[tokio::test]
    async fn peer_session_sends_tex_changes_with_remote_id_at_most_every_two_minutes() {
        let (client, mut peer) = tokio::io::duplex(4096);
        let mut session =
            PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(1));
        ExtendedHandshake {
            extensions: BTreeMap::from([(b"lt_tex".to_vec(), 9)]),
            metadata_size: None,
        }
        .encode_message_with_tracker_hash(None, Some([0; 20]))
        .unwrap()
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        let started_at = tokio::time::Instant::now();
        let mut trackers = vec!["https://one.example/announce".to_owned()];
        assert!(session.send_tex_at(&trackers, started_at).await.unwrap());
        let first = PeerMessage::read_from(&mut peer, 4096).await.unwrap();
        assert_eq!(TexMessage::decode(&first, 9).unwrap().added, trackers);

        trackers.push("https://two.example/announce".to_owned());
        assert!(
            !session
                .send_tex_at(&trackers, started_at + Duration::from_secs(119))
                .await
                .unwrap()
        );
        assert!(
            session
                .send_tex_at(&trackers, started_at + Duration::from_secs(120))
                .await
                .unwrap()
        );
        let second = PeerMessage::read_from(&mut peer, 4096).await.unwrap();
        assert_eq!(
            TexMessage::decode(&second, 9).unwrap().added,
            vec!["https://two.example/announce"]
        );
    }

    #[tokio::test]
    async fn equal_tracker_hash_omits_redundant_initial_tex_message() {
        let trackers = vec!["https://same.example/announce".to_owned()];
        let hash = tracker_list_hash(trackers.iter().map(String::as_str));
        let (client, mut peer) = tokio::io::duplex(4096);
        let mut session =
            PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(1));
        ExtendedHandshake {
            extensions: BTreeMap::from([(b"lt_tex".to_vec(), 9)]),
            metadata_size: None,
        }
        .encode_message_with_tracker_hash(None, Some(hash))
        .unwrap()
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        assert!(
            !session
                .send_tex_at(&trackers, tokio::time::Instant::now())
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn public_shared_session_advertises_tex_collects_candidate_and_cleans_up_source() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), false);
        let mut state = SharedDownloadState::new(file);
        state.configure_tex_trackers(false, ["https://static.example/announce"]);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(state));
        let (client, mut peer) = tokio::io::duplex(4096);
        let mut session =
            PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(1));
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
        let runner_shared = std::sync::Arc::clone(&shared);
        let runner = session.run_with_shared_state(&runner_shared, None, shutdown);
        let peer_shared = std::sync::Arc::clone(&shared);
        let peer_flow = async move {
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"lt_tex".to_vec(), 9)]),
                metadata_size: None,
            }
            .encode_message()
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();
            let advertised = PeerMessage::read_from(&mut peer, 4096).await.unwrap();
            assert_eq!(
                ExtendedHandshake::decode_message(&advertised)
                    .unwrap()
                    .extensions
                    .get(b"lt_tex".as_slice()),
                Some(&LT_TEX_EXTENSION_ID)
            );
            assert_eq!(
                ExtendedHandshake::decode_tracker_hash(&advertised).unwrap(),
                Some(tracker_list_hash(["https://static.example/announce"]))
            );

            TexMessage {
                added: vec!["https://candidate.example/announce".to_owned()],
            }
            .encode(LT_TEX_EXTENSION_ID)
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if !peer_shared.lock().await.take_tex_candidates().is_empty() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            shutdown_sender.send_replace(true);
        };
        let (runner, ()) = tokio::join!(runner, peer_flow);
        runner.unwrap();
        assert!(shared.lock().await.take_tex_candidates().is_empty());
    }

    #[tokio::test]
    async fn idle_public_shared_session_sends_promoted_tex_increment() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), false);
        let initial_tracker = "https://static.example/announce";
        let promoted_tracker = "https://promoted.example/announce";
        let mut state = SharedDownloadState::new(file);
        state.configure_tex_trackers(false, [initial_tracker]);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(state));
        let (client, mut peer) = tokio::io::duplex(4096);
        let mut session =
            PeerSession::new(client, PeerState::default(), 4096, Duration::from_secs(1));
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
        let runner_shared = std::sync::Arc::clone(&shared);
        let runner = session.run_with_shared_state(&runner_shared, None, shutdown);
        let peer_shared = std::sync::Arc::clone(&shared);
        let peer_flow = async move {
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"lt_tex".to_vec(), 9)]),
                metadata_size: None,
            }
            .encode_message_with_tracker_hash(None, Some(tracker_list_hash([initial_tracker])))
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();
            let advertised = PeerMessage::read_from(&mut peer, 4096).await.unwrap();
            assert_eq!(
                ExtendedHandshake::decode_tracker_hash(&advertised).unwrap(),
                Some(tracker_list_hash([initial_tracker]))
            );

            assert!(
                peer_shared
                    .lock()
                    .await
                    .promote_tex_tracker(promoted_tracker)
                    .unwrap()
            );
            let increment = tokio::time::timeout(
                Duration::from_secs(2),
                PeerMessage::read_from(&mut peer, 4096),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                TexMessage::decode(&increment, 9).unwrap().added,
                vec![promoted_tracker]
            );
            shutdown_sender.send_replace(true);
        };
        let (runner, ()) = tokio::join!(runner, peer_flow);
        runner.unwrap();
    }

    #[tokio::test]
    async fn private_shared_session_does_not_advertise_or_collect_tex() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let mut state = SharedDownloadState::new(file);
        state.configure_tex_trackers(true, ["https://private.example/announce"]);
        assert!(state.tex_snapshot().is_none());
        state.receive_tex(
            1,
            TexMessage {
                added: vec!["https://injected.example/announce".to_owned()],
            },
        );
        assert!(state.take_tex_candidates().is_empty());
    }

    #[tokio::test]
    async fn bep21_partial_seed_advertises_upload_only_after_remote_extension_handshake() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.metainfo.info.pieces.push([0; 20]);
        file.selected_pieces = vec![true, false];
        file.finished_pieces = vec![true, false];
        file.verified_pieces = vec![true, false];
        file.left = 0;
        let shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
        let (client, mut peer) = tokio::io::duplex(1024);
        let mut session =
            PeerSession::new(client, PeerState::default(), 1024, Duration::from_secs(1));
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
        let runner = session.run_with_shared_state(&shared, None, shutdown);
        let peer_flow = async {
            assert_eq!(
                PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            ExtendedHandshake {
                extensions: BTreeMap::new(),
                metadata_size: None,
            }
            .encode_message()
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();
            let upload_only = PeerMessage::read_from(&mut peer, 1024).await.unwrap();
            assert!(ExtendedHandshake::decode_upload_only(&upload_only).unwrap());
            shutdown_sender.send_replace(true);
        };
        let (result, ()) = tokio::join!(runner, peer_flow);
        result.unwrap();
    }

    #[tokio::test]
    async fn shared_session_loop_forwards_pex_added_contacts_as_peer_batch() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), false);
        let shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
        let (client, mut peer) = tokio::io::duplex(1024);
        let mut session =
            PeerSession::new(client, PeerState::default(), 1024, Duration::from_secs(1));
        let (peer_batches, mut batches) = tokio::sync::mpsc::channel(1);
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
        let runner = session.run_with_shared_state(&shared, Some(&peer_batches), shutdown);
        let peer = async {
            PexMessage {
                added: vec![
                    PexContact {
                        address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 9), 6881),
                        flags: 0x10,
                    },
                    PexContact {
                        address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 9), 6882),
                        flags: 0,
                    },
                ],
                dropped: vec![SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 10), 6882)],
                added6: Vec::new(),
                dropped6: Vec::new(),
            }
            .encode(UT_PEX_EXTENSION_ID, true)
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();
            assert_eq!(
                batches.recv().await.unwrap(),
                vec![PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.9".to_string(),
                    port: 6881,
                }]
            );
            PexMessage {
                added: vec![PexContact {
                    address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 9), 6883),
                    flags: 0,
                }],
                dropped: Vec::new(),
                added6: Vec::new(),
                dropped6: Vec::new(),
            }
            .encode(UT_PEX_EXTENSION_ID, false)
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(20), batches.recv())
                    .await
                    .is_err()
            );
            shutdown_sender.send(true).unwrap();
        };

        let (result, ()) = tokio::join!(runner, peer);

        assert_eq!(result.unwrap().received_messages, 2);
    }

    #[tokio::test]
    async fn shared_super_seed_session_reveals_only_its_assigned_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let mut state = SharedDownloadState::new(file);
        state.enable_super_seed().unwrap();
        assert_eq!(state.advertised_pieces(), vec![false]);
        let shared = tokio::sync::Mutex::new(state);
        let (client, mut peer) = tokio::io::duplex(128);
        let mut session =
            PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);

        let runner = session.run_with_shared_state(&shared, None, shutdown);
        let peer_side = async {
            assert_eq!(
                PeerMessage::read_from(&mut peer, 128).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            shutdown_sender.send_replace(true);
        };
        let (result, ()) = tokio::join!(runner, peer_side);

        assert_eq!(result.unwrap(), PeerSessionStats::default());
    }

    #[tokio::test]
    async fn super_seed_real_tcp_handshake_masks_seed_and_reveals_one_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let mut state = SharedDownloadState::new(file);
        state.enable_super_seed().unwrap();
        let advertised = state.advertised_pieces();
        let shared = tokio::sync::Mutex::new(state);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);

        let remote = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let handshake = Handshake::read_from(&mut stream).await.unwrap();
            assert!(handshake.supports_fast_extension());
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            };
            response.enable_fast_extension();
            response.write_to(&mut stream).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 128).await.unwrap(),
                PeerMessage::HaveNone
            );
            PeerMessage::HaveNone.write_to(&mut stream).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 128).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            assert_eq!(
                PeerMessage::read_from(&mut stream, 128).await.unwrap(),
                PeerMessage::SuggestPiece { piece_index: 0 }
            );
            shutdown_sender.send_replace(true);
        });
        let stream = TcpStream::connect(address).await.unwrap();
        let (_, mut session) = establish_outbound_peer_session_with_policy(
            stream,
            Some(REMOTE_PEER_ID),
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            None,
            None,
            false,
            false,
            &advertised,
            128,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        session
            .run_with_shared_state(&shared, None, shutdown)
            .await
            .unwrap();
        remote.await.unwrap();
    }

    #[test]
    fn super_seed_rejects_incomplete_torrent() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.left = file.total_size;
        file.downloaded = 0;
        file.status = FileDownloadStatus::Downloading;
        let mut state = SharedDownloadState::new(file);

        assert_eq!(
            state.enable_super_seed().unwrap_err().to_string(),
            "super-seed mode requires a complete torrent"
        );
        assert_eq!(state.advertised_pieces(), vec![false]);
    }

    #[tokio::test]
    async fn shared_v2_super_seed_session_reveals_only_its_assigned_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"v2 seed";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "v2-seed".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["piece.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut file =
            V2FileItem::new(metainfo, [0x16; 32], temp_dir.path().to_path_buf()).unwrap();
        file.downloaded = file.total_size;
        file.left = 0;
        file.status = FileDownloadStatus::Completed;
        file.finished_pieces = vec![true];
        file.verified_pieces = vec![true];
        let mut state = SharedV2DownloadState::new(V2FileManager::new(file));
        state.enable_super_seed().unwrap();
        assert_eq!(state.advertised_pieces(), vec![false]);
        let shared = tokio::sync::Mutex::new(state);
        let (client, mut peer) = tokio::io::duplex(128);
        let mut session =
            PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);

        let runner = session.run_with_shared_v2_state(&shared, shutdown, 7);
        let peer_side = async {
            assert_eq!(
                PeerMessage::read_from(&mut peer, 128).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            shutdown_sender.send_replace(true);
        };
        let (result, ()) = tokio::join!(runner, peer_side);

        assert_eq!(result.unwrap(), PeerSessionStats::default());
    }

    #[tokio::test]
    async fn super_seed_session_advances_after_piece_reaches_another_peer() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        file.metainfo.info.pieces =
            vec![Sha1::digest(b"hello").into(), Sha1::digest(b"world").into()];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(10));
        file.total_size = 10;
        file.downloaded = 10;
        file.selected_pieces = vec![true, true];
        file.finished_pieces = vec![true, true];
        file.verified_pieces = vec![true, true];
        let mut state = SharedDownloadState::new(file);
        state.enable_super_seed().unwrap();
        let shared = tokio::sync::Mutex::new(state);
        let (first_stream, mut first_peer) = tokio::io::duplex(256);
        let (second_stream, mut second_peer) = tokio::io::duplex(256);
        let mut first = PeerSession::new(
            first_stream,
            PeerState::default(),
            256,
            Duration::from_secs(1),
        );
        let mut second = PeerSession::new(
            second_stream,
            PeerState::default(),
            256,
            Duration::from_secs(1),
        );
        first.configure_piece_availability(2).unwrap();
        second.configure_piece_availability(2).unwrap();
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);

        let first_run = first.run_with_shared_state(&shared, None, shutdown.clone());
        let second_run = second.run_with_shared_state(&shared, None, shutdown);
        let peers = async {
            assert_eq!(
                PeerMessage::read_from(&mut first_peer, 256).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            assert_eq!(
                PeerMessage::read_from(&mut second_peer, 256).await.unwrap(),
                PeerMessage::Have { piece_index: 1 }
            );
            PeerMessage::Have { piece_index: 0 }
                .write_to(&mut first_peer)
                .await
                .unwrap();
            PeerMessage::Have { piece_index: 0 }
                .write_to(&mut second_peer)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut first_peer, 256).await.unwrap(),
                PeerMessage::Have { piece_index: 1 }
            );
            shutdown_sender.send_replace(true);
        };
        let (first_result, second_result, ()) = tokio::join!(first_run, second_run, peers);

        first_result.unwrap();
        second_result.unwrap();
    }

    #[tokio::test]
    async fn super_seed_session_ignores_request_for_unrevealed_piece() {
        let (stream, mut peer) = tokio::io::duplex(128);
        let mut session = PeerSession::new(
            stream,
            PeerState {
                am_choking: false,
                ..PeerState::default()
            },
            128,
            Duration::from_secs(1),
        );
        session.apply_super_seed_assignment(Some(0)).await.unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut peer, 128).await.unwrap(),
            PeerMessage::Have { piece_index: 0 }
        );
        PeerMessage::Request {
            piece_index: 1,
            begin: 0,
            length: 5,
        }
        .write_to(&mut peer)
        .await
        .unwrap();

        session.receive_next().await.unwrap();

        assert_eq!(session.pending_upload_count(), 0);
    }

    #[tokio::test]
    async fn shared_session_loop_combines_peer_ip_with_received_dht_port() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), false);
        let shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
        let (client, mut peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        let (dht_candidates, mut candidates) = tokio::sync::mpsc::channel(256);
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);
        let remote_address: SocketAddr = "192.0.2.10:55000".parse().unwrap();
        let runner = session.run_with_shared_state_and_pex(
            &shared,
            None,
            Some(&dht_candidates),
            shutdown,
            Some((remote_address, PexPeerRegistry::new())),
            0,
        );
        let peer = async {
            PeerMessage::Port { port: 49_001 }
                .write_to(&mut peer)
                .await
                .unwrap();
            assert_eq!(
                candidates.recv().await,
                Some("192.0.2.10:49001".parse().unwrap())
            );
            shutdown_sender.send(true).unwrap();
        };

        let (result, ()) = tokio::join!(runner, peer);

        assert_eq!(result.unwrap().received_messages, 1);
    }

    #[tokio::test]
    async fn peer_session_rejects_changed_remote_metadata_size() {
        let (client, mut peer) = tokio::io::duplex(256);
        let mut session =
            PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        for metadata_size in [10, 11] {
            ExtendedHandshake {
                extensions: BTreeMap::new(),
                metadata_size: Some(metadata_size),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();
        }

        session.receive_next().await.unwrap();
        assert_eq!(
            session.receive_next().await.unwrap_err().to_string(),
            "peer changed metadata_size during the session"
        );
        assert_eq!(session.remote_metadata_size(), Some(10));
    }

    #[tokio::test]
    async fn peer_session_sends_metadata_request_with_remote_extension_id() {
        let (client, mut peer) = tokio::io::duplex(256);
        let mut session =
            PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
            metadata_size: Some(16_385),
        }
        .encode_message()
        .unwrap()
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        session.request_metadata_piece(1).await.unwrap();

        let request = PeerMessage::read_from(&mut peer, 128).await.unwrap();
        assert_eq!(
            request,
            crate::peer::metadata::MetadataMessage::Request { piece: 1 }.encode(7)
        );
        assert_eq!(
            session
                .request_metadata_piece(2)
                .await
                .unwrap_err()
                .to_string(),
            "metadata request piece is outside metadata_size"
        );
    }

    #[tokio::test]
    async fn peer_session_requires_remote_metadata_capability_before_requesting() {
        let (client, _peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));

        assert_eq!(
            session
                .request_metadata_piece(0)
                .await
                .unwrap_err()
                .to_string(),
            "peer does not support ut_metadata"
        );
    }

    #[tokio::test]
    async fn peer_session_sends_all_planned_metadata_requests_in_order() {
        let (client, mut peer) = tokio::io::duplex(256);
        let mut session =
            PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 9)]),
            metadata_size: Some(16_385),
        }
        .encode_message()
        .unwrap()
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        assert_eq!(session.request_all_metadata_pieces().await.unwrap(), 2);

        for piece in 0..2 {
            let request = PeerMessage::read_from(&mut peer, 128).await.unwrap();
            assert_eq!(
                request,
                crate::peer::metadata::MetadataMessage::Request { piece }.encode(9)
            );
        }
    }

    #[tokio::test]
    async fn peer_session_receives_metadata_data_through_collector() {
        let (client, mut peer) = tokio::io::duplex(256);
        let mut session =
            PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        let expected_metadata = b"abc".to_vec();
        let expected_info_hash = sha1::Sha1::digest(&expected_metadata).into();
        let mut collector = MetadataCollector::new(3, expected_info_hash).unwrap();

        PeerMessage::Unchoke.write_to(&mut peer).await.unwrap();
        MetadataMessage::Data {
            piece: 0,
            total_size: 3,
            block: expected_metadata.clone(),
        }
        .encode(UT_METADATA_EXTENSION_ID)
        .write_to(&mut peer)
        .await
        .unwrap();

        assert_eq!(
            session
                .receive_metadata_response(&mut collector)
                .await
                .unwrap(),
            Some(expected_metadata)
        );
        assert!(!session.state.peer_choking);
    }

    #[tokio::test]
    async fn peer_session_reports_rejected_metadata_piece() {
        let (client, mut peer) = tokio::io::duplex(128);
        let mut session =
            PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        let mut collector = MetadataCollector::new(1, [0; 20]).unwrap();
        MetadataMessage::Reject { piece: 4 }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut peer)
            .await
            .unwrap();

        assert_eq!(
            session
                .receive_metadata_response(&mut collector)
                .await
                .unwrap_err()
                .to_string(),
            "peer rejected metadata piece 4"
        );
    }

    #[tokio::test]
    async fn peer_session_responds_to_metadata_request_with_remote_extension_id() {
        let (client, mut peer) = tokio::io::duplex(1024);
        let mut session =
            PeerSession::new(client, PeerState::default(), 256, Duration::from_secs(1));
        ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
            metadata_size: None,
        }
        .encode_message()
        .unwrap()
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        let request = MetadataMessage::Request { piece: 0 }.encode(UT_METADATA_EXTENSION_ID);
        assert!(
            session
                .respond_to_metadata_request(&request, Some(b"raw-info"))
                .await
                .unwrap()
        );

        let response = PeerMessage::read_from(&mut peer, 256).await.unwrap();
        assert_eq!(
            MetadataMessage::decode(&response, 7).unwrap(),
            Some(MetadataMessage::Data {
                piece: 0,
                total_size: 8,
                block: b"raw-info".to_vec(),
            })
        );
    }

    #[tokio::test]
    async fn peer_session_rejects_metadata_request_when_metadata_is_unavailable() {
        let (client, mut peer) = tokio::io::duplex(1024);
        let mut session =
            PeerSession::new(client, PeerState::default(), 256, Duration::from_secs(1));
        ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 9)]),
            metadata_size: None,
        }
        .encode_message()
        .unwrap()
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        let request = MetadataMessage::Request { piece: 3 }.encode(UT_METADATA_EXTENSION_ID);
        assert!(
            session
                .respond_to_metadata_request(&request, None)
                .await
                .unwrap()
        );

        let response = PeerMessage::read_from(&mut peer, 256).await.unwrap();
        assert_eq!(
            MetadataMessage::decode(&response, 9).unwrap(),
            Some(MetadataMessage::Reject { piece: 3 })
        );
    }

    #[tokio::test]
    async fn metadata_download_ignores_fast_hints_without_piece_inventory() {
        let (client, mut peer) = tokio::io::duplex(2048);
        let mut session =
            PeerSession::new(client, PeerState::default(), 1024, Duration::from_secs(1));
        session.enable_fast_extension();
        session.defer_piece_availability = true;
        let metadata = b"d4:name5:hello7:privatei0ee".to_vec();
        let info_hash = Sha1::digest(&metadata).into();
        let expected = metadata.clone();
        let server = tokio::spawn(async move {
            PeerMessage::HaveAll.write_to(&mut peer).await.unwrap();
            // Before metadata is known, no trustworthy piece-index bound exists.
            for hint in [
                PeerMessage::AllowedFast {
                    piece_index: u32::MAX,
                },
                PeerMessage::SuggestPiece {
                    piece_index: u32::MAX,
                },
            ] {
                hint.write_to(&mut peer).await.unwrap();
            }
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 6)]),
                metadata_size: Some(metadata.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut peer)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
                MetadataMessage::Request { piece: 0 }.encode(6)
            );
            // The same hints may also arrive while collecting metadata responses.
            for hint in [
                PeerMessage::AllowedFast { piece_index: 1288 },
                PeerMessage::SuggestPiece { piece_index: 1099 },
            ] {
                hint.write_to(&mut peer).await.unwrap();
            }
            MetadataMessage::Data {
                piece: 0,
                total_size: metadata.len() as u64,
                block: metadata,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut peer)
            .await
            .unwrap();
        });
        while session.remote_metadata_size().is_none() {
            session.receive_next().await.unwrap();
        }
        assert_eq!(
            session.download_metadata(info_hash).await.unwrap(),
            expected
        );
        assert!(session.peer_piece_availability.is_none());
        assert!(session.remote_allowed_fast.is_empty());
        assert!(session.suggested_pieces.is_empty());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn metadata_fast_hints_still_require_negotiation_and_download_indices_are_checked() {
        for hint in [
            PeerMessage::AllowedFast { piece_index: 1 },
            PeerMessage::SuggestPiece { piece_index: 1 },
        ] {
            let (client, mut peer) = tokio::io::duplex(256);
            let mut session =
                PeerSession::new(client, PeerState::default(), 256, Duration::from_secs(1));
            session.defer_piece_availability = true;
            hint.write_to(&mut peer).await.unwrap();
            assert_eq!(
                session.receive_next().await.unwrap_err().to_string(),
                "peer sent a fast extension message without negotiation"
            );

            let (client, mut peer) = tokio::io::duplex(256);
            let mut session =
                PeerSession::new(client, PeerState::default(), 256, Duration::from_secs(1));
            session.enable_fast_extension();
            session.configure_piece_availability(1).unwrap();
            PeerMessage::HaveAll.write_to(&mut peer).await.unwrap();
            session.receive_next().await.unwrap();
            hint.write_to(&mut peer).await.unwrap();
            assert_eq!(
                session.receive_next().await.unwrap_err().to_string(),
                "fast extension piece index is out of range"
            );
        }
    }

    #[tokio::test]
    async fn peer_session_downloads_and_verifies_complete_metadata() {
        let (client, mut peer) = tokio::io::duplex(512);
        let mut session =
            PeerSession::new(client, PeerState::default(), 256, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        let metadata = b"d4:name5:hello7:privatei0ee".to_vec();
        let info_hash = Sha1::digest(&metadata).into();
        ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 6)]),
            metadata_size: Some(metadata.len() as u64),
        }
        .encode_message()
        .unwrap()
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        let peer_task = tokio::spawn({
            let metadata = metadata.clone();
            async move {
                assert_eq!(
                    PeerMessage::read_from(&mut peer, 256).await.unwrap(),
                    MetadataMessage::Request { piece: 0 }.encode(6)
                );
                MetadataMessage::Data {
                    piece: 0,
                    total_size: metadata.len() as u64,
                    block: metadata,
                }
                .encode(UT_METADATA_EXTENSION_ID)
                .write_to(&mut peer)
                .await
                .unwrap();
            }
        });

        assert_eq!(
            session.download_metadata(info_hash).await.unwrap(),
            metadata
        );
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn peer_session_metadata_download_rejects_wrong_magnet_hash() {
        let (client, mut peer) = tokio::io::duplex(256);
        let mut session =
            PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 8)]),
            metadata_size: Some(3),
        }
        .encode_message()
        .unwrap()
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        let peer_task = tokio::spawn(async move {
            PeerMessage::read_from(&mut peer, 128).await.unwrap();
            MetadataMessage::Data {
                piece: 0,
                total_size: 3,
                block: b"bad".to_vec(),
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut peer)
            .await
            .unwrap();
        });

        assert_eq!(
            session
                .download_metadata([0; 20])
                .await
                .unwrap_err()
                .to_string(),
            "downloaded metadata does not match the magnet info hash"
        );
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn peer_session_downloads_and_verifies_v2_piece_layer_hashes() {
        let piece_length = 16 * 1024_u64;
        let piece_hashes = (0_u8..4)
            .map(|byte| calculate_v2_piece_hash(&vec![byte; piece_length as usize], piece_length))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let file_length = piece_length * 4;
        let pieces_root =
            calculate_v2_root_from_piece_layer(&piece_hashes, file_length, piece_length).unwrap();
        let skeleton = MetainfoV2Skeleton {
            private: false,
            info: MetainfoV2Content {
                name: "v2".to_owned(),
                piece_length,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: file_length,
                    pieces_root: Some(pieces_root),
                }],
            },
        };
        let (client, mut peer) = tokio::io::duplex(1024);
        let mut session =
            PeerSession::new(client, PeerState::default(), 1024, Duration::from_secs(1));
        let expected_hashes = piece_hashes.clone();
        let peer_task = tokio::spawn(async move {
            let PeerMessage::HashRequest(request) =
                PeerMessage::read_from(&mut peer, 1024).await.unwrap()
            else {
                panic!("expected hash request")
            };
            assert_eq!(request.pieces_root, pieces_root);
            assert_eq!(request.base_layer, 0);
            assert_eq!(request.index, 0);
            assert_eq!(request.length, 4);
            assert_eq!(request.proof_layers, 0);
            PeerMessage::Hashes {
                request,
                hashes: expected_hashes,
            }
            .write_to(&mut peer)
            .await
            .unwrap();
        });

        let layers = session.download_v2_piece_layers(&skeleton).await.unwrap();

        peer_task.await.unwrap();
        assert_eq!(layers.get(&pieces_root), Some(&piece_hashes));
    }

    #[tokio::test]
    async fn hybrid_piece_layer_connection_uses_v2_wire_hash_and_capability() {
        let piece_length = 16 * 1024_u64;
        let piece_hashes = (0_u8..2)
            .map(|byte| calculate_v2_piece_hash(&vec![byte; piece_length as usize], piece_length))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let file_length = piece_length * 2;
        let pieces_root =
            calculate_v2_root_from_piece_layer(&piece_hashes, file_length, piece_length).unwrap();
        let skeleton = MetainfoV2Skeleton {
            private: false,
            info: MetainfoV2Content {
                name: "hybrid".to_owned(),
                piece_length,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: file_length,
                    pieces_root: Some(pieces_root),
                }],
            },
        };
        let v2_wire_info_hash = [0x52; 20];
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let expected_hashes = piece_hashes.clone();
        let remote = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = Handshake::read_from(&mut stream).await.unwrap();
            assert_eq!(request.info_hash, v2_wire_info_hash);
            assert!(request.supports_v2());
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: v2_wire_info_hash,
                peer_id: REMOTE_PEER_ID,
            };
            response.enable_v2();
            response.write_to(&mut stream).await.unwrap();
            PeerMessage::Bitfield { bytes: vec![0xc0] }
                .write_to(&mut stream)
                .await
                .unwrap();
            let PeerMessage::HashRequest(request) =
                PeerMessage::read_from(&mut stream, 1024).await.unwrap()
            else {
                panic!("expected hybrid hash request")
            };
            PeerMessage::Hashes {
                request,
                hashes: expected_hashes,
            }
            .write_to(&mut stream)
            .await
            .unwrap();
        });
        let peer = PeerInfo {
            peer_id: Some(REMOTE_PEER_ID),
            ip: address.ip().to_string(),
            port: address.port(),
        };

        let layers = download_hybrid_piece_layers_from_peer(
            &peer,
            v2_wire_info_hash,
            LOCAL_PEER_ID,
            &skeleton,
            1024,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        remote.await.unwrap();
        assert_eq!(layers.get(&pieces_root), Some(&piece_hashes));
    }

    #[tokio::test]
    async fn metadata_peer_connection_downloads_metadata_after_early_bitfield() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let metadata = b"d4:name5:hello7:privatei0ee".to_vec();
        let info_hash = Sha1::digest(&metadata).into();
        let peer_task = tokio::spawn({
            let metadata = metadata.clone();
            async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let local_handshake = Handshake::read_from(&mut stream).await.unwrap();
                let mut remote_handshake = Handshake {
                    reserved: [0; 8],
                    info_hash,
                    peer_id: REMOTE_PEER_ID,
                };
                remote_handshake.enable_extension_protocol();
                remote_handshake.write_to(&mut stream).await.unwrap();
                assert_eq!(local_handshake.info_hash, info_hash);
                PeerMessage::read_from(&mut stream, 256).await.unwrap();
                PeerMessage::Bitfield { bytes: vec![0x80] }
                    .write_to(&mut stream)
                    .await
                    .unwrap();
                ExtendedHandshake {
                    extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                    metadata_size: Some(metadata.len() as u64),
                }
                .encode_message()
                .unwrap()
                .write_to(&mut stream)
                .await
                .unwrap();
                assert_eq!(
                    PeerMessage::read_from(&mut stream, 256).await.unwrap(),
                    MetadataMessage::Request { piece: 0 }.encode(7)
                );
                MetadataMessage::Data {
                    piece: 0,
                    total_size: metadata.len() as u64,
                    block: metadata,
                }
                .encode(UT_METADATA_EXTENSION_ID)
                .write_to(&mut stream)
                .await
                .unwrap();
            }
        });
        let peer = PeerInfo {
            peer_id: Some(REMOTE_PEER_ID),
            ip: address.ip().to_string(),
            port: address.port(),
        };

        assert_eq!(
            download_metadata_from_peer(
                &peer,
                info_hash,
                LOCAL_PEER_ID,
                256,
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
            )
            .await
            .unwrap(),
            metadata
        );
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn metadata_peer_candidates_fall_back_after_failure() {
        let unsupported_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let unsupported_address = unsupported_listener.local_addr().unwrap();
        let working_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let working_address = working_listener.local_addr().unwrap();
        let metadata = b"d4:name5:hello7:privatei0ee".to_vec();
        let info_hash = Sha1::digest(&metadata).into();

        let unsupported_task = tokio::spawn(async move {
            let (mut stream, _) = unsupported_listener.accept().await.unwrap();
            Handshake::read_from(&mut stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash,
                peer_id: [3; 20],
            }
            .write_to(&mut stream)
            .await
            .unwrap();
        });
        let working_task = tokio::spawn({
            let metadata = metadata.clone();
            async move {
                let (mut stream, _) = working_listener.accept().await.unwrap();
                Handshake::read_from(&mut stream).await.unwrap();
                let mut handshake = Handshake {
                    reserved: [0; 8],
                    info_hash,
                    peer_id: [4; 20],
                };
                handshake.enable_extension_protocol();
                handshake.write_to(&mut stream).await.unwrap();
                PeerMessage::read_from(&mut stream, 256).await.unwrap();
                ExtendedHandshake {
                    extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 5)]),
                    metadata_size: Some(metadata.len() as u64),
                }
                .encode_message()
                .unwrap()
                .write_to(&mut stream)
                .await
                .unwrap();
                PeerMessage::read_from(&mut stream, 256).await.unwrap();
                MetadataMessage::Data {
                    piece: 0,
                    total_size: metadata.len() as u64,
                    block: metadata,
                }
                .encode(UT_METADATA_EXTENSION_ID)
                .write_to(&mut stream)
                .await
                .unwrap();
            }
        });
        let peers = vec![
            PeerInfo {
                peer_id: Some([3; 20]),
                ip: unsupported_address.ip().to_string(),
                port: unsupported_address.port(),
            },
            PeerInfo {
                peer_id: Some([4; 20]),
                ip: working_address.ip().to_string(),
                port: working_address.port(),
            },
        ];

        assert_eq!(
            download_metadata_from_candidates(
                &peers,
                info_hash,
                LOCAL_PEER_ID,
                256,
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
            )
            .await
            .unwrap(),
            metadata
        );
        unsupported_task.await.unwrap();
        working_task.await.unwrap();
    }

    #[tokio::test]
    async fn connector_metadata_candidates_do_not_wait_for_hanging_first_peer() {
        let hanging_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hanging_address = hanging_listener.local_addr().unwrap();
        let working_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let working_address = working_listener.local_addr().unwrap();
        let metadata = b"d4:name5:hello7:privatei0ee".to_vec();
        let info_hash = Sha1::digest(&metadata).into();

        let hanging_task = tokio::spawn(async move {
            let (mut stream, _) = hanging_listener.accept().await.unwrap();
            Handshake::read_from(&mut stream).await.unwrap();
            let mut byte = [0; 1];
            assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
        });
        let working_task = tokio::spawn({
            let metadata = metadata.clone();
            async move {
                let (mut stream, _) = working_listener.accept().await.unwrap();
                Handshake::read_from(&mut stream).await.unwrap();
                let mut handshake = Handshake {
                    reserved: [0; 8],
                    info_hash,
                    peer_id: [4; 20],
                };
                handshake.enable_extension_protocol();
                handshake.write_to(&mut stream).await.unwrap();
                PeerMessage::read_from(&mut stream, 256).await.unwrap();
                ExtendedHandshake {
                    extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 5)]),
                    metadata_size: Some(metadata.len() as u64),
                }
                .encode_message()
                .unwrap()
                .write_to(&mut stream)
                .await
                .unwrap();
                PeerMessage::read_from(&mut stream, 256).await.unwrap();
                MetadataMessage::Data {
                    piece: 0,
                    total_size: metadata.len() as u64,
                    block: metadata,
                }
                .encode(UT_METADATA_EXTENSION_ID)
                .write_to(&mut stream)
                .await
                .unwrap();
            }
        });
        let peers = vec![
            PeerInfo {
                peer_id: None,
                ip: hanging_address.ip().to_string(),
                port: hanging_address.port(),
            },
            PeerInfo {
                peer_id: Some([4; 20]),
                ip: "localhost".to_owned(),
                port: working_address.port(),
            },
        ];
        let connector = OutboundPeerConnector::tcp_only();

        let downloaded = tokio::time::timeout(
            Duration::from_secs(1),
            download_metadata_from_candidates_with_connector(
                &connector,
                &peers,
                info_hash,
                LOCAL_PEER_ID,
                256,
                Duration::from_secs(1),
                Duration::from_secs(5),
                Duration::from_secs(1),
            ),
        )
        .await
        .expect("working peer must not wait for the first peer's handshake timeout")
        .unwrap();

        assert_eq!(downloaded, metadata);
        tokio::time::timeout(Duration::from_secs(1), hanging_task)
            .await
            .expect("winning candidate must cancel the hanging peer task")
            .unwrap();
        working_task.await.unwrap();
    }

    #[tokio::test]
    async fn metadata_peer_candidates_require_at_least_one_peer() {
        assert_eq!(
            download_metadata_from_candidates(
                &[],
                [0; 20],
                LOCAL_PEER_ID,
                256,
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err()
            .to_string(),
            "no metadata peer candidates"
        );
    }

    #[test]
    fn candidate_failure_summary_is_bounded() {
        let mut summary = CandidateFailureSummary::default();
        for index in 0..12 {
            summary.push(
                &PeerInfo {
                    peer_id: None,
                    ip: "x".repeat(300),
                    port: 6_880 + index,
                },
                &"failure".repeat(100),
            );
        }

        assert_eq!(summary.entries.len(), MAX_CANDIDATE_FAILURE_SUMMARY_ENTRIES);
        assert_eq!(summary.omitted, 4);
        assert!(
            summary
                .entries
                .iter()
                .all(|entry| entry.chars().count() <= 390)
        );
        assert!(
            summary
                .render("all candidates failed")
                .contains("4 omitted")
        );
    }

    #[tokio::test]
    async fn candidate_scheduler_starts_at_most_eight_downloads() {
        let peers: Vec<_> = (0..10)
            .map(|index| PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".to_owned(),
                port: 6_880 + index,
            })
            .collect();
        let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let mut download = Box::pin(download_first_valid_candidate::<(), _>(
            &peers,
            "no candidates",
            "all candidates failed",
            {
                let release = Arc::clone(&release);
                move |peer| {
                    let started = started.clone();
                    let release = Arc::clone(&release);
                    Box::pin(async move {
                        started.send(peer.port).unwrap();
                        release.acquire().await.unwrap().forget();
                        Err("expected failure".to_owned())
                    })
                }
            },
        ));

        for _ in 0..MAX_CONCURRENT_CANDIDATE_DOWNLOADS {
            tokio::select! {
                start = starts.recv() => assert!(start.is_some()),
                result = &mut download => panic!("candidate scheduler ended early: {result:?}"),
            }
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(20), starts.recv())
                .await
                .is_err()
        );

        release.add_permits(MAX_CONCURRENT_CANDIDATE_DOWNLOADS);
        for _ in MAX_CONCURRENT_CANDIDATE_DOWNLOADS..peers.len() {
            tokio::select! {
                start = starts.recv() => assert!(start.is_some()),
                result = &mut download => panic!("candidate scheduler ended early: {result:?}"),
            }
        }
        release.add_permits(peers.len() - MAX_CONCURRENT_CANDIDATE_DOWNLOADS);
        assert!(
            download
                .await
                .unwrap_err()
                .to_string()
                .starts_with("all candidates failed:")
        );
    }

    #[tokio::test]
    async fn peer_session_connection_returns_while_peer_remains_choking() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = PeerInfo {
            peer_id: Some(REMOTE_PEER_ID),
            ip: "127.0.0.1".to_string(),
            port: listener.local_addr().unwrap().port(),
        };
        let mock = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            Handshake::read_from(&mut stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            let mut byte = [0; 1];
            assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
        });

        let (remote_handshake, session) = connect_peer_session(
            &peer,
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            &[false; 4],
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_millis(1),
        )
        .await
        .unwrap();
        assert_eq!(remote_handshake.peer_id, REMOTE_PEER_ID);

        assert!(!session.state.am_interested);
        assert!(session.state.peer_choking);
        drop(session);
        mock.await.unwrap();
    }

    #[tokio::test]
    async fn peer_session_connection_rejects_peer_id_not_returned_by_tracker() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = PeerInfo {
            peer_id: Some(REMOTE_PEER_ID),
            ip: "127.0.0.1".to_string(),
            port: listener.local_addr().unwrap().port(),
        };

        let mock = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            Handshake::read_from(&mut stream).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: [0x44; 20],
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            let mut byte = [0; 1];
            assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
        });

        let error = connect_peer_session(
            &peer,
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            &[],
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .err()
        .unwrap();

        mock.await.unwrap();
        assert_eq!(
            error.to_string(),
            "peer handshake peer id does not match tracker response"
        );
    }

    #[tokio::test]
    async fn peer_connection_timeout_returns_timed_out_error() {
        let error = await_io_with_timeout(
            std::future::pending::<std::io::Result<()>>(),
            Duration::from_millis(1),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(error.to_string(), "peer connection timed out");
    }

    #[tokio::test]
    async fn initial_exchange_times_out_waiting_for_handshake() {
        let (mut client, _mock_peer) = tokio::io::duplex(256);

        let error = exchange_handshake_and_unchoke(
            &mut client,
            INFO_HASH,
            LOCAL_PEER_ID,
            64,
            Duration::from_millis(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();

        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert_eq!(error.to_string(), "peer handshake timed out");
    }

    #[tokio::test]
    async fn initial_exchange_times_out_waiting_for_peer_message() {
        let (mut client, mut mock_peer) = tokio::io::duplex(256);
        Handshake {
            reserved: [0; 8],
            info_hash: INFO_HASH,
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        let error = exchange_handshake_and_unchoke(
            &mut client,
            INFO_HASH,
            LOCAL_PEER_ID,
            64,
            Duration::from_secs(1),
            Duration::from_millis(1),
        )
        .await
        .unwrap_err();

        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert_eq!(error.to_string(), "peer message timed out");
    }

    #[tokio::test]
    async fn mock_peer_exchanges_handshake_interested_and_unchoke() {
        let (mut client, mut mock_peer) = tokio::io::duplex(256);

        let mock = tokio::spawn(async move {
            let received_handshake = Handshake::read_from(&mut mock_peer).await.unwrap();
            assert_eq!(received_handshake.info_hash, INFO_HASH);
            assert_eq!(received_handshake.peer_id, LOCAL_PEER_ID);

            Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut mock_peer)
            .await
            .unwrap();

            assert_eq!(
                PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::KeepAlive
                .write_to(&mut mock_peer)
                .await
                .unwrap();
            PeerMessage::Unchoke.write_to(&mut mock_peer).await.unwrap();
        });

        let (remote_handshake, state, initial_bitfield) = exchange_handshake_and_unchoke(
            &mut client,
            INFO_HASH,
            LOCAL_PEER_ID,
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        mock.await.unwrap();
        assert_eq!(remote_handshake.peer_id, REMOTE_PEER_ID);
        assert_eq!(initial_bitfield, None);
        assert!(state.am_interested);
        assert!(!state.peer_choking);
    }

    #[tokio::test]
    async fn initial_exchange_rejects_wrong_info_hash() {
        let (mut client, mut mock_peer) = tokio::io::duplex(256);

        let mock = tokio::spawn(async move {
            Handshake::read_from(&mut mock_peer).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash: [0x22; 20],
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        });

        let error = exchange_handshake_and_unchoke(
            &mut client,
            INFO_HASH,
            LOCAL_PEER_ID,
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();

        mock.await.unwrap();
        assert_eq!(
            error.to_string(),
            "peer handshake info hash does not match torrent"
        );
    }

    #[tokio::test]
    async fn mock_peer_serves_requested_blocks_out_of_order() {
        let mut piece = vec![0x41; 16 * 1024];
        piece.extend_from_slice(b"tail");
        let info = MetainfoContent {
            name: "piece.bin".to_string(),
            piece_length: piece.len() as i64,
            pieces: vec![Sha1::digest(&piece).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(piece.len() as u64)),
        };
        let mut plan = PieceDownloadPlan::from_metainfo(&info, 0).unwrap();
        let (mut client, mut mock_peer) = tokio::io::duplex(32 * 1024);
        let expected_piece = piece.clone();

        let mock = tokio::spawn(async move {
            Handshake::read_from(&mut mock_peer).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut mock_peer)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Unchoke.write_to(&mut mock_peer).await.unwrap();

            let first_request = PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();
            let second_request = PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();
            assert_eq!(
                first_request,
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: 16 * 1024,
                }
            );
            assert_eq!(
                second_request,
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 16 * 1024,
                    length: 4,
                }
            );

            PeerMessage::Piece {
                piece_index: 0,
                begin: 16 * 1024,
                block: b"tail".to_vec(),
            }
            .write_to(&mut mock_peer)
            .await
            .unwrap();
            PeerMessage::KeepAlive
                .write_to(&mut mock_peer)
                .await
                .unwrap();
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: vec![0x41; 16 * 1024],
            }
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        });

        exchange_handshake_and_unchoke(
            &mut client,
            INFO_HASH,
            LOCAL_PEER_ID,
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let downloaded = download_piece(
            &mut client,
            &mut plan,
            16 * 1024 + 9,
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        mock.await.unwrap();
        assert_eq!(downloaded, expected_piece);
    }

    #[tokio::test]
    async fn keepalive_followed_by_closed_stream_returns_clean_close() {
        let (mut client, mut mock_peer) = tokio::io::duplex(4);
        PeerMessage::KeepAlive
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        drop(mock_peer);

        let error = read_non_keepalive(&mut client, 64, Duration::from_secs(1))
            .await
            .unwrap_err();

        assert_eq!(
            error.downcast_ref::<PeerMessageReadError>(),
            Some(&PeerMessageReadError::ConnectionClosed)
        );
    }

    #[tokio::test]
    async fn download_piece_rejects_corrupted_block() {
        let info = MetainfoContent {
            name: "piece.bin".to_string(),
            piece_length: 5,
            pieces: vec![Sha1::digest(b"hello").into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
        };
        let mut plan = PieceDownloadPlan::from_metainfo(&info, 0).unwrap();
        let (mut client, mut mock_peer) = tokio::io::duplex(64);

        let mock = tokio::spawn(async move {
            assert_eq!(
                PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: 5,
                }
            );
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: b"jello".to_vec(),
            }
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        });

        let error = download_piece(&mut client, &mut plan, 64, Duration::from_secs(1))
            .await
            .unwrap_err();

        mock.await.unwrap();
        assert_eq!(
            error.to_string(),
            "assembled piece hash does not match metainfo"
        );
    }

    #[tokio::test]
    async fn verified_piece_serves_requested_block() {
        let temp_dir = tempfile::tempdir().unwrap();
        tokio::fs::write(temp_dir.path().join("upload.bin"), b"hello")
            .await
            .unwrap();
        let file = upload_file_item(temp_dir.path(), true);

        let response = piece_response_for_request(
            &file,
            &PeerMessage::Request {
                piece_index: 0,
                begin: 1,
                length: 3,
            },
        )
        .await
        .unwrap();

        assert_eq!(
            response,
            PeerMessage::Piece {
                piece_index: 0,
                begin: 1,
                block: b"ell".to_vec(),
            }
        );
    }

    #[tokio::test]
    async fn upload_rejects_unverified_or_out_of_range_request() {
        let temp_dir = tempfile::tempdir().unwrap();
        tokio::fs::write(temp_dir.path().join("upload.bin"), b"hello")
            .await
            .unwrap();
        let unverified = upload_file_item(temp_dir.path(), false);
        assert_eq!(
            piece_response_for_request(
                &unverified,
                &PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: 5,
                },
            )
            .await
            .unwrap_err()
            .to_string(),
            "requested piece is not verified"
        );

        let verified = upload_file_item(temp_dir.path(), true);
        assert_eq!(
            piece_response_for_request(
                &verified,
                &PeerMessage::Request {
                    piece_index: 0,
                    begin: 4,
                    length: 2,
                },
            )
            .await
            .unwrap_err()
            .to_string(),
            "request block range exceeds piece"
        );
    }

    #[tokio::test]
    async fn upload_request_is_ignored_while_choking() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let (mut client, _mock_peer) = tokio::io::duplex(64);

        let sent = handle_upload_request(
            &mut client,
            &mut file,
            &PeerState::default(),
            &PeerMessage::Request {
                piece_index: 0,
                begin: 0,
                length: 5,
            },
        )
        .await
        .unwrap();

        assert!(!sent);
        assert_eq!(file.uploaded, 0);
        assert!(!temp_dir.path().join("upload.bin").exists());
    }

    #[tokio::test]
    async fn unchoked_upload_request_writes_piece_and_counts_bytes() {
        let temp_dir = tempfile::tempdir().unwrap();
        tokio::fs::write(temp_dir.path().join("upload.bin"), b"hello")
            .await
            .unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let (mut client, mut mock_peer) = tokio::io::duplex(64);

        let sent = handle_upload_request(
            &mut client,
            &mut file,
            &state,
            &PeerMessage::Request {
                piece_index: 0,
                begin: 1,
                length: 3,
            },
        )
        .await
        .unwrap();
        let response = PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();

        assert!(sent);
        assert_eq!(
            response,
            PeerMessage::Piece {
                piece_index: 0,
                begin: 1,
                block: b"ell".to_vec(),
            }
        );
        assert_eq!(file.uploaded, 3);
    }

    #[test]
    fn cancel_removes_only_matching_pending_upload_request() {
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let first = PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 16 * 1024,
        };
        let second = PeerMessage::Request {
            piece_index: 0,
            begin: 16 * 1024,
            length: 4,
        };
        let mut pending = PendingUploadRequests::default();
        pending.apply_message(&state, &first).unwrap();
        pending.apply_message(&state, &second).unwrap();

        pending
            .apply_message(
                &state,
                &PeerMessage::Cancel {
                    piece_index: 0,
                    begin: 0,
                    length: 16 * 1024,
                },
            )
            .unwrap();

        assert_eq!(pending.len(), 1);
        assert_eq!(pending.pop_next(), Some(second));
        assert!(pending.is_empty());
    }

    #[test]
    fn cancel_mismatch_and_choked_request_do_not_change_queue() {
        let unchoked = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let request = PeerMessage::Request {
            piece_index: 1,
            begin: 0,
            length: 4,
        };
        let mut pending = PendingUploadRequests::default();
        pending.apply_message(&unchoked, &request).unwrap();
        pending
            .apply_message(
                &unchoked,
                &PeerMessage::Cancel {
                    piece_index: 1,
                    begin: 1,
                    length: 3,
                },
            )
            .unwrap();
        pending
            .apply_message(
                &PeerState::default(),
                &PeerMessage::Request {
                    piece_index: 2,
                    begin: 0,
                    length: 4,
                },
            )
            .unwrap();

        assert_eq!(pending.len(), 1);
        assert_eq!(pending.pop_next(), Some(request));
    }

    #[test]
    fn upload_queue_accepts_16_kib_request_and_rejects_larger_block() {
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let mut pending = PendingUploadRequests::default();
        pending
            .apply_message(
                &state,
                &PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: BLOCK_LENGTH,
                },
            )
            .unwrap();

        let error = pending
            .apply_message(
                &state,
                &PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: BLOCK_LENGTH + 1,
                },
            )
            .unwrap_err();

        assert_eq!(error.to_string(), "request block length exceeds 16 KiB");
        assert_eq!(pending.len(), 1);
    }

    #[test]
    fn upload_queue_rejects_zero_length_request() {
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let mut pending = PendingUploadRequests::default();

        let error = pending
            .apply_message(
                &state,
                &PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: 0,
                },
            )
            .unwrap_err();

        assert_eq!(error.to_string(), "request block length must be positive");
        assert!(pending.is_empty());
    }

    #[tokio::test]
    async fn peer_session_rejects_zero_length_request_before_queueing() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 0,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        let error = session.receive_next().await.unwrap_err();

        assert_eq!(error.to_string(), "request block length must be positive");
        assert_eq!(session.pending_upload_count(), 0);
    }

    #[tokio::test]
    async fn peer_session_rejects_oversized_request_before_queueing() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: BLOCK_LENGTH + 1,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        let error = session.receive_next().await.unwrap_err();

        assert_eq!(error.to_string(), "request block length exceeds 16 KiB");
        assert_eq!(session.pending_upload_count(), 0);
    }

    #[tokio::test]
    async fn upload_receiver_routes_peer_messages_to_state_and_queue() {
        let (mut client, mut mock_peer) = tokio::io::duplex(128);
        let request = PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 5,
        };
        PeerMessage::Interested
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        request.write_to(&mut mock_peer).await.unwrap();
        PeerMessage::Cancel {
            piece_index: 0,
            begin: 0,
            length: 5,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        let mut state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let mut pending = PendingUploadRequests::default();

        let interested = receive_upload_message(
            &mut client,
            &mut state,
            &mut pending,
            64,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(interested, PeerMessage::Interested);
        assert!(state.peer_interested);
        assert!(pending.is_empty());

        let received_request = receive_upload_message(
            &mut client,
            &mut state,
            &mut pending,
            64,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(received_request, request);
        assert_eq!(pending.len(), 1);

        let cancel = receive_upload_message(
            &mut client,
            &mut state,
            &mut pending,
            64,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert!(matches!(cancel, PeerMessage::Cancel { .. }));
        assert!(pending.is_empty());
    }

    #[tokio::test]
    async fn upload_sender_writes_and_removes_queue_front() {
        let temp_dir = tempfile::tempdir().unwrap();
        tokio::fs::write(temp_dir.path().join("upload.bin"), b"hello")
            .await
            .unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let request = PeerMessage::Request {
            piece_index: 0,
            begin: 1,
            length: 3,
        };
        let mut pending = PendingUploadRequests::default();
        pending.apply_message(&state, &request).unwrap();
        let (mut client, mut mock_peer) = tokio::io::duplex(64);

        let sent = send_next_pending_upload(&mut client, &mut file, &state, &mut pending)
            .await
            .unwrap();
        let response = PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();

        assert!(sent);
        assert_eq!(
            response,
            PeerMessage::Piece {
                piece_index: 0,
                begin: 1,
                block: b"ell".to_vec(),
            }
        );
        assert!(pending.is_empty());
        assert_eq!(file.uploaded, 3);
    }

    #[tokio::test]
    async fn upload_sender_keeps_queue_while_choking() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let unchoked = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let mut pending = PendingUploadRequests::default();
        pending
            .apply_message(
                &unchoked,
                &PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: 5,
                },
            )
            .unwrap();
        let (mut client, _mock_peer) = tokio::io::duplex(64);

        let sent =
            send_next_pending_upload(&mut client, &mut file, &PeerState::default(), &mut pending)
                .await
                .unwrap();

        assert!(!sent);
        assert_eq!(pending.len(), 1);
        assert_eq!(file.uploaded, 0);
    }

    #[tokio::test]
    async fn upload_session_runs_until_peer_disconnects() {
        let temp_dir = tempfile::tempdir().unwrap();
        tokio::fs::write(temp_dir.path().join("upload.bin"), b"hello")
            .await
            .unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let mut state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let (mut client, mut mock_peer) = tokio::io::duplex(128);

        let peer = async move {
            PeerMessage::Interested
                .write_to(&mut mock_peer)
                .await
                .unwrap();
            PeerMessage::Request {
                piece_index: 0,
                begin: 1,
                length: 3,
            }
            .write_to(&mut mock_peer)
            .await
            .unwrap();
            let response = PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();
            assert_eq!(
                response,
                PeerMessage::Piece {
                    piece_index: 0,
                    begin: 1,
                    block: b"ell".to_vec(),
                }
            );
        };
        let session = run_upload_session(
            &mut client,
            &mut file,
            &mut state,
            64,
            Duration::from_secs(1),
        );

        let (sent_blocks, ()) = tokio::join!(session, peer);

        assert_eq!(sent_blocks.unwrap(), 1);
        assert!(state.peer_interested);
        assert_eq!(file.uploaded, 3);
    }

    #[tokio::test]
    async fn peer_session_is_single_reader_and_dispatches_messages() {
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        PeerMessage::Interested
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 5,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        PeerMessage::Cancel {
            piece_index: 0,
            begin: 0,
            length: 5,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        assert_eq!(
            session.receive_next().await.unwrap(),
            PeerMessage::Interested
        );
        assert!(session.state.peer_interested);
        assert_eq!(session.pending_upload_count(), 0);

        assert!(matches!(
            session.receive_next().await.unwrap(),
            PeerMessage::Request { .. }
        ));
        assert_eq!(session.pending_upload_count(), 1);

        assert!(matches!(
            session.receive_next().await.unwrap(),
            PeerMessage::Cancel { .. }
        ));
        assert_eq!(session.pending_upload_count(), 0);
    }

    #[tokio::test]
    async fn peer_session_routes_piece_to_active_download_plan() {
        let info = MetainfoContent {
            name: "piece.bin".to_string(),
            piece_length: 5,
            pieces: vec![Sha1::digest(b"hello").into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
        };
        let plan = PieceDownloadPlan::from_metainfo(&info, 0).unwrap();
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            am_interested: true,
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));

        session.start_piece_download(plan).await.unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Request {
                piece_index: 0,
                begin: 0,
                length: 5,
            }
        );
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        assert!(matches!(
            session.receive_next().await.unwrap(),
            PeerMessage::Piece { .. }
        ));
        assert_eq!(session.take_completed_piece(), Some(b"hello".to_vec()));
        assert_eq!(session.take_completed_piece(), None);
    }

    #[tokio::test]
    async fn peer_session_downloads_and_persists_a_v2_piece_through_claim_flow() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"hello v2";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut file = V2FileManager::new(
            V2FileItem::new(metainfo, [0x44; 32], temp_dir.path().to_path_buf()).unwrap(),
        );
        let mut claims = PieceClaims::new(&file.finished_pieces);
        let (client, mut mock_peer) = tokio::io::duplex(256);
        let state = PeerState {
            am_interested: true,
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 128, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();

        assert_eq!(
            session
                .start_next_v2_claimed_piece(&file, &mut claims)
                .await
                .unwrap(),
            Some(0)
        );
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 128).await.unwrap(),
            PeerMessage::Request {
                piece_index: 0,
                begin: 0,
                length: piece.len() as u32,
            }
        );
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: piece.to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        assert_eq!(
            session.persist_completed_v2_piece(&mut file).await.unwrap(),
            Some(0)
        );
        claims.complete(0).unwrap();
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("file.bin"))
                .await
                .unwrap(),
            piece
        );
        assert_eq!(file.verified_pieces, vec![true]);
        assert_eq!(file.left, 0);
    }

    #[tokio::test]
    async fn v2_claim_with_peer_counts_prefers_rarest_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        let first = b"first";
        let second = b"second";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![
                    MetainfoV2File {
                        path: vec!["first.bin".to_owned()],
                        length: first.len() as u64,
                        pieces_root: calculate_v2_file_root(first),
                    },
                    MetainfoV2File {
                        path: vec!["second.bin".to_owned()],
                        length: second.len() as u64,
                        pieces_root: calculate_v2_file_root(second),
                    },
                ],
            },
            piece_layers: Default::default(),
        };
        let file = V2FileItem::new(metainfo, [0x45; 32], temp_dir.path().to_path_buf()).unwrap();
        let mut claims = PieceClaims::new(&file.finished_pieces);
        let (client, mut mock_peer) = tokio::io::duplex(256);
        let state = PeerState {
            am_interested: true,
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 128, Duration::from_secs(1));
        session.configure_piece_availability(2).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1100_0000])
            .unwrap();

        assert_eq!(
            session
                .start_next_v2_claimed_piece_with_counts(&file, &mut claims, Some(&[2, 1]))
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 128).await.unwrap(),
            PeerMessage::Request {
                piece_index: 1,
                begin: 0,
                length: second.len() as u32,
            }
        );
    }

    #[tokio::test]
    async fn shared_v2_download_state_owns_claims_availability_and_completion_events() {
        let temp_dir = tempfile::tempdir().unwrap();
        let pieces = [b"first".as_slice(), b"second".as_slice()];
        let metainfo = MetainfoV2 {
            announce: String::new(),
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
        let mut file =
            V2FileItem::new(metainfo, [0x46; 32], temp_dir.path().to_path_buf()).unwrap();
        file.finished_pieces[0] = true;
        file.verified_pieces[0] = true;
        let mut shared = SharedV2DownloadState::new(V2FileManager::new(file));

        assert_eq!(shared.allocate_availability_id().unwrap(), 0);
        assert_eq!(shared.allocate_availability_id().unwrap(), 1);
        let mut peer = PeerPieceAvailability::new(2);
        peer.apply_bitfield(&[0b1100_0000]).unwrap();
        shared.update_peer_availability(0, &peer).unwrap();
        assert_eq!(shared.piece_availability_counts(), &[1, 1]);
        assert_eq!(
            shared
                .claims
                .claim_selected(&peer, &[true, true], Some(&[1, 1]))
                .unwrap(),
            Some(1)
        );

        let mut completed = shared.subscribe_completed_pieces();
        shared.publish_completed_piece(1);
        assert_eq!(completed.recv().await.unwrap(), 1);
    }

    async fn v2_upload_fixture(path: &std::path::Path) -> V2FileItem {
        let pieces = [b"first".as_slice(), b"second".as_slice()];
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "upload".to_owned(),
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
        let mut manager =
            V2FileManager::new(V2FileItem::new(metainfo, [0x72; 32], path.to_path_buf()).unwrap());
        for (index, piece) in pieces.iter().enumerate() {
            manager.verify_and_write_piece(index, piece).await.unwrap();
        }
        manager.file().clone()
    }

    #[tokio::test]
    async fn v2_upload_validates_file_boundaries_and_fast_rejections() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = v2_upload_fixture(directory.path()).await;
        let (stream, mut peer) = tokio::io::duplex(256);
        let mut session = PeerSession::new(
            stream,
            PeerState {
                am_choking: false,
                ..PeerState::default()
            },
            65536,
            Duration::from_secs(1),
        );
        session.enable_fast_extension();
        session.configure_piece_availability(2).unwrap();
        for (index, begin, length, expected) in [
            (1, 1, 3, Some(b"eco".to_vec())),
            (0, 4, 2, None),
            (2, 0, 1, None),
        ] {
            let request = PeerMessage::Request {
                piece_index: index,
                begin,
                length,
            };
            session.pending_uploads.requests.push_back(request.clone());
            assert_eq!(
                session.send_next_v2_upload(&mut file).await.unwrap(),
                expected.is_some()
            );
            let response = PeerMessage::read_from(&mut peer, 65536).await.unwrap();
            assert_eq!(
                response,
                match expected {
                    Some(block) => PeerMessage::Piece {
                        piece_index: index,
                        begin,
                        block
                    },
                    None => reject_for_request(&request).unwrap(),
                }
            );
            assert_eq!(session.pending_upload_count(), 0);
        }
        file.verified_pieces[0] = false;
        let request = PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 1,
        };
        session.pending_uploads.requests.push_back(request.clone());
        assert!(!session.send_next_v2_upload(&mut file).await.unwrap());
        assert_eq!(
            PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
            reject_for_request(&request).unwrap()
        );
        assert_eq!(file.uploaded, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn v2_upload_write_timeout_preserves_queue_and_counters() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = v2_upload_fixture(directory.path()).await;
        let (stream, _peer) = tokio::io::duplex(1);
        let mut session = PeerSession::new(
            stream,
            PeerState {
                am_choking: false,
                ..PeerState::default()
            },
            65536,
            Duration::from_secs(1),
        );
        session
            .pending_uploads
            .requests
            .push_back(PeerMessage::Request {
                piece_index: 0,
                begin: 0,
                length: 5,
            });
        let error = session.send_next_v2_upload(&mut file).await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert_eq!(file.uploaded, 0);
        assert_eq!(
            session
                .active_peer("127.0.0.1:6881".parse().unwrap(), [0; 20], "utp")
                .snapshot(1)
                .uploaded_bytes,
            0
        );
        assert_eq!(session.pending_upload_count(), 1);
    }

    #[tokio::test]
    async fn v2_upload_block_read_rejects_invalid_lengths_and_truncated_payload() {
        let directory = tempfile::tempdir().unwrap();
        let file = v2_upload_fixture(directory.path()).await;
        for (begin, length) in [(0, 0), (0, BLOCK_LENGTH + 1), (u32::MAX, 1)] {
            assert!(
                FileManager::read_v2_upload_block(&file, 0, begin, length)
                    .await
                    .is_err()
            );
        }
        tokio::fs::write(directory.path().join("0.bin"), b"f")
            .await
            .unwrap();
        let error = FileManager::read_v2_upload_block(&file, 0, 0, 5)
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }

    #[tokio::test]
    async fn v2_upload_reads_second_piece_at_its_file_offset() {
        let directory = tempfile::tempdir().unwrap();
        let payload = [vec![0x41; 16384], vec![0x42; 37]].concat();
        let root = calculate_v2_file_root(&payload).unwrap();
        let layer = payload
            .chunks(16384)
            .map(|piece| calculate_v2_piece_hash(piece, 16384).unwrap())
            .collect();
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "offset".into(),
                piece_length: 16384,
                files: vec![MetainfoV2File {
                    path: vec!["offset.bin".into()],
                    length: payload.len() as u64,
                    pieces_root: Some(root),
                }],
            },
            piece_layers: [(root, layer)].into(),
        };
        let mut manager = V2FileManager::new(
            V2FileItem::new(metainfo, [0x74; 32], directory.path().to_path_buf()).unwrap(),
        );
        for (index, piece) in payload.chunks(16384).enumerate() {
            manager.verify_and_write_piece(index, piece).await.unwrap();
        }
        assert_eq!(
            FileManager::read_v2_upload_block(manager.file(), 1, 7, 30)
                .await
                .unwrap(),
            vec![0x42; 30]
        );
        assert!(
            FileManager::read_v2_upload_block(manager.file(), 1, 7, 31)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn v2_upload_honors_choke_allowed_fast_and_super_seed_assignment() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = v2_upload_fixture(directory.path()).await;
        let (stream, mut peer) = tokio::io::duplex(128);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 65536, Duration::from_secs(1));
        session.enable_fast_extension();
        let request = PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 5,
        };
        session.pending_uploads.requests.push_back(request.clone());
        assert!(!session.send_next_v2_upload(&mut file).await.unwrap());
        assert_eq!(session.pending_upload_count(), 1);
        session.local_allowed_fast.insert(0);
        assert!(session.send_next_v2_upload(&mut file).await.unwrap());
        assert_eq!(
            PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: b"first".to_vec()
            }
        );
        session.super_seed_enabled = true;
        session.super_seed_piece = Some(1);
        session.pending_uploads.requests.push_back(request.clone());
        assert!(!session.send_next_v2_upload(&mut file).await.unwrap());
        assert_eq!(
            PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
            reject_for_request(&request).unwrap()
        );
        assert_eq!(file.uploaded, 5);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn v2_upload_block_read_rejects_leaf_and_parent_symlinks() {
        for parent in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            let mut file = v2_upload_fixture(directory.path()).await;
            tokio::fs::write(outside.path().join("data.bin"), b"first")
                .await
                .unwrap();
            if parent {
                std::os::unix::fs::symlink(outside.path(), directory.path().join("linked"))
                    .unwrap();
                file.metainfo.info.files[0].path = vec!["linked".into(), "data.bin".into()];
            } else {
                tokio::fs::remove_file(directory.path().join("0.bin"))
                    .await
                    .unwrap();
                std::os::unix::fs::symlink(
                    outside.path().join("data.bin"),
                    directory.path().join("0.bin"),
                )
                .unwrap();
            }
            assert!(
                FileManager::read_v2_upload_block(&file, 0, 0, 5)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("symlink")
            );
        }
    }

    #[tokio::test]
    async fn shared_v2_upload_serves_requests_while_downloading_and_super_seeding() {
        for super_seed in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let mut file = v2_upload_fixture(directory.path()).await;
            if !super_seed {
                file.verified_pieces[1] = false;
                file.finished_pieces[1] = false;
                file.left = 6;
            }
            let mut state = SharedV2DownloadState::new(V2FileManager::new(file));
            if super_seed {
                state.enable_super_seed().unwrap();
            }
            let shared = tokio::sync::Mutex::new(state);
            let (stream, mut peer) = tokio::io::duplex(64);
            let mut session =
                PeerSession::new(stream, PeerState::default(), 65536, Duration::from_secs(2));
            session.configure_piece_availability(2).unwrap();
            let (stop, shutdown) = tokio::sync::watch::channel(false);
            let runner = session.run_with_shared_v2_state(&shared, shutdown, 0);
            let remote = async {
                let initial = PeerMessage::read_from(&mut peer, 65536).await.unwrap();
                let index = if super_seed {
                    let PeerMessage::Have { piece_index } = initial else {
                        panic!("expected super-seed assignment")
                    };
                    piece_index
                } else {
                    assert_eq!(initial, PeerMessage::Interested);
                    assert_eq!(
                        PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
                        PeerMessage::Have { piece_index: 0 }
                    );
                    0
                };
                PeerMessage::Interested.write_to(&mut peer).await.unwrap();
                assert_eq!(
                    PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
                    PeerMessage::Unchoke
                );
                for _ in 0..2 {
                    PeerMessage::Request {
                        piece_index: index,
                        begin: 1,
                        length: 3,
                    }
                    .write_to(&mut peer)
                    .await
                    .unwrap();
                    assert_eq!(
                        PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
                        PeerMessage::Piece {
                            piece_index: index,
                            begin: 1,
                            block: if index == 0 {
                                b"irs".to_vec()
                            } else {
                                b"eco".to_vec()
                            }
                        }
                    );
                }
                stop.send_replace(true);
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(runner, remote)
            })
            .await
            .expect("v2 upload must answer requests");
            assert_eq!(result.unwrap().uploaded_blocks, 2);
            assert_eq!(shared.lock().await.file_manager.uploaded, 6);
        }
    }

    #[tokio::test]
    async fn shared_v2_sessions_claim_distinct_pieces_and_remove_availability() {
        let temp_dir = tempfile::tempdir().unwrap();
        let pieces = [b"first".as_slice(), b"second".as_slice()];
        let metainfo = MetainfoV2 {
            announce: String::new(),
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
        let file = V2FileItem::new(metainfo, [0x47; 32], temp_dir.path().to_path_buf()).unwrap();
        let shared = tokio::sync::Mutex::new(SharedV2DownloadState::new(V2FileManager::new(file)));
        let (first_stream, mut first_peer) = tokio::io::duplex(256);
        let (second_stream, mut second_peer) = tokio::io::duplex(256);
        let mut first = PeerSession::new(
            first_stream,
            PeerState::default(),
            128,
            Duration::from_secs(1),
        );
        let mut second = PeerSession::new(
            second_stream,
            PeerState::default(),
            128,
            Duration::from_secs(1),
        );
        for session in [&mut first, &mut second] {
            session.configure_piece_availability(2).unwrap();
            session
                .peer_piece_availability
                .as_mut()
                .unwrap()
                .apply_bitfield(&[0b1100_0000])
                .unwrap();
        }
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let first_run = first.run_with_shared_v2_state(&shared, shutdown.clone(), 0);
        let second_run = second.run_with_shared_v2_state(&shared, shutdown, 1);
        let peers = async {
            assert_eq!(
                PeerMessage::read_from(&mut first_peer, 128).await.unwrap(),
                PeerMessage::Interested
            );
            assert_eq!(
                PeerMessage::read_from(&mut second_peer, 128).await.unwrap(),
                PeerMessage::Interested
            );
            assert_eq!(shared.lock().await.piece_availability_counts(), &[2, 2]);
            PeerMessage::Unchoke
                .write_to(&mut first_peer)
                .await
                .unwrap();
            PeerMessage::Unchoke
                .write_to(&mut second_peer)
                .await
                .unwrap();
            let first_request = PeerMessage::read_from(&mut first_peer, 128).await.unwrap();
            let second_request = PeerMessage::read_from(&mut second_peer, 128).await.unwrap();
            let requested = match (first_request, second_request) {
                (
                    PeerMessage::Request { piece_index: a, .. },
                    PeerMessage::Request { piece_index: b, .. },
                ) => [a, b],
                messages => panic!("expected two requests, got {messages:?}"),
            };
            assert!(requested == [0, 1] || requested == [1, 0]);
            stop.send_replace(true);
        };

        let (first_result, second_result, ()) = tokio::join!(first_run, second_run, peers);
        assert!(first_result.is_ok());
        assert!(second_result.is_ok());
        let shared = shared.lock().await;
        assert_eq!(shared.piece_availability_counts(), &[0, 0]);
        assert_eq!(shared.claims.claim_count(0), Some(0));
        assert_eq!(shared.claims.claim_count(1), Some(0));
    }

    #[tokio::test]
    async fn shared_v2_endgame_cancels_loser_and_ignores_late_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"piece";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let file = V2FileItem::new(metainfo, [0x4b; 32], temp_dir.path().to_path_buf()).unwrap();
        let mut file_manager = V2FileManager::new(file);
        file_manager
            .enable_persistence(temp_dir.path().join(".rbittorrent"))
            .await
            .unwrap();
        let checkpoint_path = temp_dir
            .path()
            .join(".rbittorrent")
            .join(format!("{}.v2.json", file_manager.file().id));
        let shared = tokio::sync::Mutex::new(SharedV2DownloadState::new(file_manager));
        let (first_stream, mut first_peer) = tokio::io::duplex(128);
        let (second_stream, mut second_peer) = tokio::io::duplex(128);
        let mut first = PeerSession::new(
            first_stream,
            PeerState::default(),
            128,
            Duration::from_secs(1),
        );
        let mut second = PeerSession::new(
            second_stream,
            PeerState::default(),
            128,
            Duration::from_secs(1),
        );
        for session in [&mut first, &mut second] {
            session.configure_piece_availability(1).unwrap();
            session
                .peer_piece_availability
                .as_mut()
                .unwrap()
                .apply_bitfield(&[0b1000_0000])
                .unwrap();
        }
        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let checkpoint_guard = lock_v2_task_state_writes_for_test(&checkpoint_path)
            .await
            .unwrap();
        let first_run = first.run_with_shared_v2_state(&shared, shutdown.clone(), 0);
        let second_run = second.run_with_shared_v2_state(&shared, shutdown, 1);
        let peers = async {
            assert_eq!(
                PeerMessage::read_from(&mut first_peer, 128).await.unwrap(),
                PeerMessage::Interested
            );
            assert_eq!(
                PeerMessage::read_from(&mut second_peer, 128).await.unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Unchoke
                .write_to(&mut first_peer)
                .await
                .unwrap();
            assert!(matches!(
                PeerMessage::read_from(&mut first_peer, 128).await.unwrap(),
                PeerMessage::Request { piece_index: 0, .. }
            ));
            PeerMessage::Unchoke
                .write_to(&mut second_peer)
                .await
                .unwrap();
            assert!(matches!(
                PeerMessage::read_from(&mut second_peer, 128).await.unwrap(),
                PeerMessage::Request { piece_index: 0, .. }
            ));
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: piece.to_vec(),
            }
            .write_to(&mut first_peer)
            .await
            .unwrap();
            assert_eq!(
                tokio::time::timeout(
                    Duration::from_secs(1),
                    PeerMessage::read_from(&mut second_peer, 128),
                )
                .await
                .expect("endgame loser must be cancelled before checkpoint I/O completes")
                .unwrap(),
                PeerMessage::Cancel {
                    piece_index: 0,
                    begin: 0,
                    length: piece.len() as u32,
                }
            );
            drop(checkpoint_guard);
            assert_eq!(
                PeerMessage::read_from(&mut first_peer, 128).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: piece.to_vec(),
            }
            .write_to(&mut second_peer)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut second_peer, 128).await.unwrap(),
                PeerMessage::NotInterested
            );
            drop(first_peer);
            drop(second_peer);
        };

        let (first_result, second_result, ()) = tokio::join!(first_run, second_run, peers);
        let downloaded = [first_result.unwrap(), second_result.unwrap()]
            .into_iter()
            .map(|stats| stats.downloaded_pieces)
            .sum::<u64>();
        assert_eq!(downloaded, 1);
        let shared = shared.lock().await;
        assert_eq!(shared.file_manager.downloaded, piece.len() as u64);
        assert_eq!(shared.file_manager.left, 0);
        assert_eq!(shared.claims.claim_count(0), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn private_v2_generation_change_closes_session_and_removes_availability() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"piece";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let file = V2FileItem::new(metainfo, [0x48; 32], temp_dir.path().to_path_buf()).unwrap();
        let shared = tokio::sync::Mutex::new(SharedV2DownloadState::new(V2FileManager::new(file)));
        let (stream, peer) = tokio::io::duplex(64);
        let _peer = peer;
        let mut session =
            PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        session.set_tracker_generation(0);
        shared.lock().await.tracker_generation = 1;
        let (_stop, shutdown) = tokio::sync::watch::channel(false);

        let result = session.run_with_shared_v2_state(&shared, shutdown, 0).await;
        assert_eq!(
            result.unwrap_err().to_string(),
            "private tracker switched; closing v2 peer session"
        );
        assert_eq!(shared.lock().await.piece_availability_counts(), &[0]);
    }

    #[tokio::test]
    async fn shared_v2_session_removes_availability_when_initial_write_fails() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"piece";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let file = V2FileItem::new(metainfo, [0x48; 32], temp_dir.path().to_path_buf()).unwrap();
        let shared = tokio::sync::Mutex::new(SharedV2DownloadState::new(V2FileManager::new(file)));
        let (stream, peer) = tokio::io::duplex(64);
        drop(peer);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        let (_stop, shutdown) = tokio::sync::watch::channel(false);

        assert!(
            session
                .run_with_shared_v2_state(&shared, shutdown, 0)
                .await
                .is_err()
        );
        assert_eq!(shared.lock().await.piece_availability_counts(), &[0]);
    }

    #[tokio::test]
    async fn v2_peer_scheduler_enforces_concurrency_and_stops_active_session() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"piece";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let file = V2FileItem::new(metainfo, [0x49; 32], temp_dir.path().to_path_buf()).unwrap();
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedV2DownloadState::new(
            V2FileManager::new(file),
        )));
        let (ready_sender, ready_receiver) = tokio::sync::mpsc::channel(2);
        let mut peers = Vec::new();
        for (port, peer_id) in [(6201, REMOTE_PEER_ID), (6202, *b"-RB0001-REMOTE-PEER2")] {
            let (stream, peer) = tokio::io::duplex(64);
            peers.push(peer);
            let mut session =
                PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(1));
            session.configure_piece_availability(1).unwrap();
            session
                .peer_piece_availability
                .as_mut()
                .unwrap()
                .apply_bitfield(&[0b1000_0000])
                .unwrap();
            ready_sender
                .send((
                    format!("127.0.0.1:{port}").parse().unwrap(),
                    Handshake {
                        reserved: [0; 8],
                        info_hash: INFO_HASH,
                        peer_id,
                    },
                    session,
                ))
                .await
                .unwrap();
        }
        drop(ready_sender);
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let (active_sessions, mut active_count) = tokio::sync::watch::channel(0);
        let scheduler = run_v2_peer_sessions(
            ready_receiver,
            std::sync::Arc::clone(&shared),
            1,
            active_sessions,
            shutdown,
        );
        let peer = async {
            active_count.wait_for(|count| *count == 1).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut peers[0], 64).await.unwrap(),
                PeerMessage::Interested
            );
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(20),
                    PeerMessage::read_from(&mut peers[1], 64),
                )
                .await
                .is_err()
            );
            stop.send_replace(true);
        };

        let (results, ()) = tokio::join!(scheduler, peer);
        let results = results.unwrap();
        assert_eq!(results.len(), 1);
        assert!(results[0].result.is_ok());
        assert_eq!(*active_count.borrow(), 0);
        assert_eq!(shared.lock().await.piece_availability_counts(), &[0]);
    }

    #[tokio::test]
    async fn v2_peer_scheduler_rejects_zero_concurrency_limit() {
        let temp_dir = tempfile::tempdir().unwrap();
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "empty".to_owned(),
                piece_length: 16 * 1024,
                files: Vec::new(),
            },
            piece_layers: Default::default(),
        };
        let file = V2FileItem::new(metainfo, [0x4a; 32], temp_dir.path().to_path_buf()).unwrap();
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedV2DownloadState::new(
            V2FileManager::new(file),
        )));
        let (_ready_sender, ready_receiver) = tokio::sync::mpsc::channel::<(
            SocketAddr,
            Handshake,
            PeerSession<tokio::io::DuplexStream>,
        )>(1);
        let (active_sessions, _) = tokio::sync::watch::channel(0);
        let (_stop, shutdown) = tokio::sync::watch::channel(false);

        assert_eq!(
            run_v2_peer_sessions(ready_receiver, shared, 0, active_sessions, shutdown,)
                .await
                .unwrap_err(),
            "v2 peer session concurrency limit must be positive"
        );
    }

    #[tokio::test]
    async fn v2_stream_download_completes_handshake_piece_and_have_flow() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"stream v2";
        let full_hash = [0x52; 32];
        let wire_hash = crate::metainfo::Metainfo::truncate_v2_info_hash(full_hash);
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["stream.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut file = V2FileManager::new(
            V2FileItem::new(metainfo, full_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        let (client, mut peer) = tokio::io::duplex(1024);
        let remote = async {
            let received = Handshake::read_from(&mut peer).await.unwrap();
            assert_eq!(received.info_hash, wire_hash);
            assert!(received.supports_v2());
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: wire_hash,
                peer_id: REMOTE_PEER_ID,
            };
            response.enable_v2();
            response.write_to(&mut peer).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Bitfield {
                bytes: vec![0b1000_0000],
            }
            .write_to(&mut peer)
            .await
            .unwrap();
            PeerMessage::Unchoke.write_to(&mut peer).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: piece.len() as u32,
                }
            );
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: piece.to_vec(),
            }
            .write_to(&mut peer)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
        };
        let local = download_v2_stream(
            client,
            &mut file,
            V2PeerDownloadConfig {
                wire_info_hash: wire_hash,
                local_peer_id: LOCAL_PEER_ID,
                expected_peer_id: None,
                connection_timeout: Duration::from_secs(1),
                handshake_timeout: Duration::from_secs(1),
                message_timeout: Duration::from_secs(1),
                max_message_length: 1024,
            },
        );

        let (local, ()) = tokio::join!(local, remote);
        let (_, stats) = local.unwrap();
        assert_eq!(stats.downloaded_pieces, 1);
        assert_eq!(file.left, 0);
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("stream.bin"))
                .await
                .unwrap(),
            piece
        );
    }

    #[tokio::test]
    async fn v2_routed_inbound_peer_completes_real_tcp_download() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"inbound v2";
        let full_hash = [0x57; 32];
        let wire_hash = Metainfo::truncate_v2_info_hash(full_hash);
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["inbound.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut file = V2FileManager::new(
            V2FileItem::new(metainfo, full_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let remote = tokio::spawn(async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            let mut handshake = Handshake {
                reserved: [0; 8],
                info_hash: wire_hash,
                peer_id: REMOTE_PEER_ID,
            };
            handshake.enable_v2();
            handshake.write_to(&mut stream).await.unwrap();
            let response = Handshake::read_from(&mut stream).await.unwrap();
            assert!(response.supports_v2());
            assert_eq!(response.info_hash, wire_hash);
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
        let (mut stream, remote_address) = listener.accept().await.unwrap();
        let handshake = Handshake::read_from(&mut stream).await.unwrap();
        let routed = RoutedInboundPeer {
            stream: PeerTransport::Tcp(stream),
            remote_address,
            handshake,
        };

        let (_, _, stats) = download_v2_from_routed_peer(
            routed,
            &mut file,
            V2PeerDownloadConfig {
                wire_info_hash: wire_hash,
                local_peer_id: LOCAL_PEER_ID,
                expected_peer_id: Some(REMOTE_PEER_ID),
                connection_timeout: Duration::from_secs(1),
                handshake_timeout: Duration::from_secs(1),
                message_timeout: Duration::from_secs(1),
                max_message_length: 1024,
            },
            address.port(),
            None,
        )
        .await
        .unwrap();

        remote.await.unwrap();
        assert_eq!(stats.downloaded_pieces, 1);
        assert_eq!(file.left, 0);
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("inbound.bin"))
                .await
                .unwrap(),
            piece
        );
    }

    #[tokio::test]
    async fn v2_outbound_connector_completes_real_tcp_download() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"real tcp v2";
        let full_hash = [0x62; 32];
        let wire_hash = Metainfo::truncate_v2_info_hash(full_hash);
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["tcp.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut file = V2FileManager::new(
            V2FileItem::new(metainfo, full_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let remote = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let received = Handshake::read_from(&mut stream).await.unwrap();
            assert!(received.supports_v2());
            let mut response = Handshake {
                reserved: [0; 8],
                info_hash: wire_hash,
                peer_id: REMOTE_PEER_ID,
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

        let (_, stats) = download_v2_from_peer(
            &OutboundPeerConnector::tcp_only(),
            address,
            &mut file,
            V2PeerDownloadConfig {
                wire_info_hash: wire_hash,
                local_peer_id: LOCAL_PEER_ID,
                expected_peer_id: None,
                connection_timeout: Duration::from_secs(1),
                handshake_timeout: Duration::from_secs(1),
                message_timeout: Duration::from_secs(1),
                max_message_length: 1024,
            },
        )
        .await
        .unwrap();
        remote.await.unwrap();
        assert_eq!(stats.downloaded_pieces, 1);
        assert_eq!(file.left, 0);
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("tcp.bin"))
                .await
                .unwrap(),
            piece
        );
    }

    #[test]
    fn peer_session_restores_deferred_bitfield_after_configuration_error() {
        let (stream, _peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(1));
        session.initial_bitfield = Some(vec![0b1000_0000]);

        assert!(session.configure_piece_availability(0).is_err());
        session.configure_piece_availability(1).unwrap();
        assert!(
            session
                .peer_piece_availability
                .as_ref()
                .unwrap()
                .has_piece(0)
        );
    }

    #[tokio::test]
    async fn peer_session_ignores_late_block_for_different_piece() {
        let info = MetainfoContent {
            name: "pieces.bin".to_string(),
            piece_length: 5,
            pieces: vec![Sha1::digest(b"hello").into(), Sha1::digest(b"world").into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(10)),
        };
        let plan = PieceDownloadPlan::from_metainfo(&info, 1).unwrap();
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            am_interested: true,
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));

        session.start_piece_download(plan).await.unwrap();
        assert!(matches!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Request { piece_index: 1, .. }
        ));
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert!(session.take_completed_piece().is_none());

        PeerMessage::Piece {
            piece_index: 1,
            begin: 0,
            block: b"world".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(session.take_completed_piece(), Some(b"world".to_vec()));
    }

    #[tokio::test]
    async fn peer_session_starts_lowest_unfinished_piece_from_file_state() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        file.metainfo.info.pieces =
            vec![Sha1::digest(b"hello").into(), Sha1::digest(b"xyz").into()];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(8));
        file.total_size = 8;
        file.downloaded = 5;
        file.left = 3;
        file.selected_pieces = vec![false, true];
        file.finished_pieces = vec![true, false];
        file.verified_pieces = vec![true, false];
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));

        session.configure_piece_availability(2).unwrap();
        PeerMessage::Bitfield {
            bytes: vec![0b1100_0000],
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        assert!(matches!(
            session.receive_next().await.unwrap(),
            PeerMessage::Bitfield { .. }
        ));

        let selected = session.start_next_unfinished_piece(&file).await.unwrap();

        assert_eq!(selected, Some(1));
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Request {
                piece_index: 1,
                begin: 0,
                length: 3,
            }
        );
    }

    #[tokio::test]
    async fn peer_session_does_not_start_piece_when_file_is_complete() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let (client, _mock_peer) = tokio::io::duplex(64);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();

        assert_eq!(
            session.start_next_unfinished_piece(&file).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn peer_sessions_claim_different_pieces_and_release_failed_start() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.metainfo.info.pieces =
            vec![Sha1::digest(b"hello").into(), Sha1::digest(b"xyz").into()];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(8));
        file.selected_pieces = vec![true, true];
        file.finished_pieces = vec![false, false];
        file.verified_pieces = vec![false, false];
        let mut claims = PieceClaims::new(&file.finished_pieces);

        let (first_stream, mut first_peer) = tokio::io::duplex(128);
        let mut first = PeerSession::new(
            first_stream,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            64,
            Duration::from_secs(1),
        );
        first.configure_piece_availability(2).unwrap();
        PeerMessage::Bitfield {
            bytes: vec![0b1100_0000],
        }
        .write_to(&mut first_peer)
        .await
        .unwrap();
        first.receive_next().await.unwrap();

        let (second_stream, mut second_peer) = tokio::io::duplex(128);
        let mut second = PeerSession::new(
            second_stream,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            64,
            Duration::from_secs(1),
        );
        second.configure_piece_availability(2).unwrap();
        PeerMessage::Bitfield {
            bytes: vec![0b1100_0000],
        }
        .write_to(&mut second_peer)
        .await
        .unwrap();
        second.receive_next().await.unwrap();

        assert_eq!(
            first
                .start_next_claimed_piece(&file, &mut claims)
                .await
                .unwrap(),
            Some(0)
        );
        assert_eq!(
            second
                .start_next_claimed_piece(&file, &mut claims)
                .await
                .unwrap(),
            Some(1)
        );
        assert!(matches!(
            PeerMessage::read_from(&mut first_peer, 64).await.unwrap(),
            PeerMessage::Request { piece_index: 0, .. }
        ));
        assert!(matches!(
            PeerMessage::read_from(&mut second_peer, 64).await.unwrap(),
            PeerMessage::Request { piece_index: 1, .. }
        ));

        claims.release(0).unwrap();
        let (choked_stream, _choked_peer) = tokio::io::duplex(64);
        let mut choked = PeerSession::new(
            choked_stream,
            PeerState::default(),
            64,
            Duration::from_secs(1),
        );
        choked.configure_piece_availability(2).unwrap();
        choked
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        assert_eq!(
            choked
                .start_next_claimed_piece(&file, &mut claims)
                .await
                .unwrap_err()
                .to_string(),
            "cannot request piece while peer is choking"
        );
        assert_eq!(
            claims
                .claim_next(choked.peer_piece_availability.as_ref().unwrap())
                .unwrap(),
            Some(0)
        );
    }

    #[tokio::test]
    async fn peer_session_rejects_mismatched_finished_piece_count() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.finished_pieces.clear();
        let (client, _mock_peer) = tokio::io::duplex(64);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));

        let error = session
            .start_next_unfinished_piece(&file)
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "finished piece count does not match metainfo"
        );
    }

    #[tokio::test]
    async fn peer_session_routes_have_to_piece_availability() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), false);
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        PeerMessage::Have { piece_index: 0 }
            .write_to(&mut mock_peer)
            .await
            .unwrap();

        session.receive_next().await.unwrap();
        let selected = session.start_next_unfinished_piece(&file).await.unwrap();

        assert_eq!(selected, Some(0));
        assert!(matches!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Request { piece_index: 0, .. }
        ));
    }

    #[tokio::test]
    async fn peer_session_rejects_availability_message_before_configuration() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        PeerMessage::Have { piece_index: 0 }
            .write_to(&mut mock_peer)
            .await
            .unwrap();

        let error = session.receive_next().await.unwrap_err();

        assert_eq!(
            error.to_string(),
            "peer piece availability is not configured"
        );
    }

    #[tokio::test]
    async fn peer_telemetry_reads_client_and_live_control_state() {
        let (client, mut peer) = tokio::io::duplex(1024);
        let mut session =
            PeerSession::new(client, PeerState::default(), 1024, Duration::from_secs(1));
        PeerMessage::Extended {
            extension_id: 0,
            payload: b"d1:v8:qB/5.0\n\te".to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        PeerMessage::Unchoke.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        session.send(&PeerMessage::Interested).await.unwrap();
        let snapshot = session
            .active_peer("127.0.0.1:6881".parse().unwrap(), [0; 20], "tcp")
            .snapshot(1);
        assert_eq!(snapshot.client.as_deref(), Some("qB/5.0"));
        assert!(!snapshot.peer_choking);
        assert!(snapshot.am_interested);
        assert_eq!(snapshot.downloaded_bytes, 0);
    }

    #[tokio::test]
    async fn peer_session_accepts_bitfield_as_first_non_keepalive_message() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        PeerMessage::KeepAlive
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        let bitfield = PeerMessage::Bitfield {
            bytes: vec![0b1000_0000],
        };
        bitfield.write_to(&mut mock_peer).await.unwrap();

        assert_eq!(session.receive_next().await.unwrap(), bitfield);
        let snapshot = session
            .active_peer("127.0.0.1:6881".parse().unwrap(), [0; 20], "tcp")
            .snapshot(42);
        assert_eq!(
            (snapshot.available_pieces, snapshot.total_pieces),
            (Some(1), Some(1))
        );
        assert_eq!(snapshot.downloaded_bytes, 0);
        assert_eq!(snapshot.session_id, 42);
    }

    #[tokio::test]
    async fn peer_session_accepts_have_all_only_after_fast_negotiation_and_as_first_message() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        session.configure_piece_availability(3).unwrap();
        PeerMessage::HaveAll.write_to(&mut mock_peer).await.unwrap();
        assert_eq!(
            session.receive_next().await.unwrap_err().to_string(),
            "peer sent a fast extension message without negotiation"
        );

        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        session.enable_fast_extension();
        session.configure_piece_availability(3).unwrap();
        PeerMessage::HaveAll.write_to(&mut mock_peer).await.unwrap();
        assert_eq!(session.receive_next().await.unwrap(), PeerMessage::HaveAll);
        assert!((0..3).all(|index| {
            session
                .peer_piece_availability
                .as_ref()
                .unwrap()
                .has_piece(index)
        }));

        PeerMessage::HaveNone
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        assert_eq!(
            session.receive_next().await.unwrap_err().to_string(),
            "have all or have none must be the first peer message"
        );
    }

    #[tokio::test]
    async fn fast_peer_must_declare_availability_before_regular_messages() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        session.enable_fast_extension();
        session.configure_piece_availability(1).unwrap();
        PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 1,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        assert_eq!(
            session.receive_next().await.unwrap_err().to_string(),
            "fast peer must declare initial piece availability first"
        );
    }

    async fn assert_reject_retry_in_shared_loop(v2: bool) {
        let directory = tempfile::tempdir().unwrap();
        let data = vec![7u8; 32768];
        let mut file = upload_file_item(directory.path(), false);
        file.metainfo.info.piece_length = 32768;
        file.metainfo.info.pieces = vec![Sha1::digest(&data).into()];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(32768));
        file.total_size = 32768;
        file.left = 32768;
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "reject-v2".into(),
                piece_length: 32768,
                files: vec![MetainfoV2File {
                    path: vec!["data.bin".into()],
                    length: 32768,
                    pieces_root: calculate_v2_file_root(&data),
                }],
            },
            piece_layers: Default::default(),
        };
        let plan = if v2 {
            PieceDownloadPlan::from_v2_metainfo(&metainfo, 0).unwrap()
        } else {
            PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap()
        };
        let (stream, mut remote) = tokio::io::duplex(65536);
        let mut session = PeerSession::new(
            stream,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            65536,
            Duration::from_secs(60),
        );
        session.enable_fast_extension();
        session.configure_piece_availability(1).unwrap();
        PeerMessage::HaveAll.write_to(&mut remote).await.unwrap();
        session.receive_next().await.unwrap();
        session.start_piece_download(plan).await.unwrap();
        let _first = PeerMessage::read_from(&mut remote, 65536).await.unwrap();
        let second = PeerMessage::read_from(&mut remote, 65536).await.unwrap();
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: data[..16384].to_vec(),
        }
        .write_to(&mut remote)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        PeerMessage::RejectRequest {
            piece_index: 0,
            begin: 16384,
            length: 16384,
        }
        .write_to(&mut remote)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let peer = async move {
            let started = tokio::time::Instant::now();
            loop {
                let message = PeerMessage::read_from(&mut remote, 65536).await.unwrap();
                if matches!(message, PeerMessage::Request { .. }) {
                    assert_eq!(message, second);
                    assert!(started.elapsed() >= Duration::from_secs(1));
                    break;
                }
            }
            // Stop without further payload must cache the retained first block.
            stop.send_replace(true);
        };
        if v2 {
            let v2_file = V2FileItem::new(metainfo, [7; 32], directory.path().to_owned()).unwrap();
            let shared =
                tokio::sync::Mutex::new(SharedV2DownloadState::new(V2FileManager::new(v2_file)));
            let runner = session.run_with_shared_v2_state(&shared, shutdown, 0);
            let (result, ()) = tokio::join!(runner, peer);
            result.unwrap();
            assert_eq!(
                shared.lock().await.partial_downloads.pieces[&0].received_bytes(),
                16384
            );
        } else {
            let shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
            let runner = session.run_with_shared_state(&shared, None, shutdown);
            let (result, ()) = tokio::join!(runner, peer);
            result.unwrap();
            assert_eq!(
                shared.lock().await.partial_downloads.pieces[&0].received_bytes(),
                16384
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shared_v1_reject_retry_wakes_without_new_peer_messages() {
        tokio::time::timeout(
            Duration::from_secs(5),
            assert_reject_retry_in_shared_loop(false),
        )
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn shared_v2_reject_retry_wakes_without_new_peer_messages() {
        tokio::time::timeout(
            Duration::from_secs(5),
            assert_reject_retry_in_shared_loop(true),
        )
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn fast_reject_preserves_partial_and_resumes_only_missing_block() {
        let payload = vec![7u8; 32768];
        let info = MetainfoContent {
            name: "probe.bin".to_owned(),
            piece_length: 32768,
            pieces: vec![Sha1::digest(&payload).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(32768)),
        };
        let (client, mut peer) = tokio::io::duplex(65536);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            65536,
            Duration::from_secs(1),
        );
        session.enable_fast_extension();
        session.configure_piece_availability(1).unwrap();
        PeerMessage::HaveAll.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        session
            .start_piece_download(PieceDownloadPlan::from_metainfo(&info, 0).unwrap())
            .await
            .unwrap();
        let first = PeerMessage::read_from(&mut peer, 65536).await.unwrap();
        let second = PeerMessage::read_from(&mut peer, 65536).await.unwrap();
        let PeerMessage::Request {
            piece_index,
            begin,
            length,
        } = first
        else {
            panic!("request expected")
        };
        PeerMessage::Piece {
            piece_index,
            begin,
            block: payload[begin as usize..(begin + length) as usize].to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(
            session.active_download.as_ref().unwrap().received_bytes(),
            16384
        );
        let PeerMessage::Request {
            piece_index,
            begin,
            length,
        } = second
        else {
            panic!("request expected")
        };
        PeerMessage::Choke.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        PeerMessage::RejectRequest {
            piece_index,
            begin,
            length,
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(
            session.active_download.as_ref().unwrap().received_bytes(),
            16384
        );
        assert!(
            session
                .peer_piece_availability
                .as_ref()
                .unwrap()
                .has_piece(0)
        );
        assert!(session.sent_download_requests.is_empty());
        assert!(session.outstanding_fast_requests.is_empty());
        PeerMessage::Unchoke.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        session.fill_download_request_window().await.unwrap();
        assert!(session.sent_download_requests.is_empty());
        tokio::time::advance(Duration::from_secs(1)).await;
        session.fill_download_request_window().await.unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
            second
        );
        PeerMessage::Piece {
            piece_index,
            begin,
            block: payload[begin as usize..(begin + length) as usize].to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(session.completed_piece.as_ref().unwrap().1, payload);
        assert_eq!(session.accepted_payload_bytes, 32768);
        assert!(session.outstanding_fast_requests.is_empty());
    }

    #[tokio::test]
    async fn fast_peer_reject_keeps_active_piece_and_inventory() {
        let info = MetainfoContent {
            name: "download.bin".to_owned(),
            piece_length: 5,
            pieces: vec![Sha1::digest(b"hello").into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
        };
        let (client, mut peer) = tokio::io::duplex(128);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            64,
            Duration::from_secs(1),
        );
        session.enable_fast_extension();
        session.configure_piece_availability(1).unwrap();
        PeerMessage::HaveAll.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        session
            .start_piece_download(PieceDownloadPlan::from_metainfo(&info, 0).unwrap())
            .await
            .unwrap();
        let request = PeerMessage::read_from(&mut peer, 64).await.unwrap();
        let PeerMessage::Request {
            piece_index,
            begin,
            length,
        } = request
        else {
            panic!("expected request")
        };
        PeerMessage::RejectRequest {
            piece_index,
            begin,
            length,
        }
        .write_to(&mut peer)
        .await
        .unwrap();

        assert!(matches!(
            session.receive_next().await.unwrap(),
            PeerMessage::RejectRequest { .. }
        ));
        assert!(session.active_download.is_some());
        assert!(session.rejected_retry_at.is_some());
        assert!(
            session
                .peer_piece_availability
                .as_ref()
                .unwrap()
                .has_piece(0)
        );
    }

    #[tokio::test]
    async fn fast_choked_peer_rejects_regular_request_but_serves_allowed_fast_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        tokio::fs::write(temp_dir.path().join("upload.bin"), b"hello")
            .await
            .unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let (client, mut peer) = tokio::io::duplex(256);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        session.enable_fast_extension();
        session.configure_piece_availability(1).unwrap();
        PeerMessage::HaveNone.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();

        let request = PeerMessage::Request {
            piece_index: 0,
            begin: 1,
            length: 3,
        };
        request.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut peer, 64).await.unwrap(),
            PeerMessage::RejectRequest {
                piece_index: 0,
                begin: 1,
                length: 3,
            }
        );

        session.local_allowed_fast.insert(0);
        request.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(session.pending_upload_count(), 1);
        assert!(session.send_next_upload(&mut file).await.unwrap());
        assert_eq!(
            PeerMessage::read_from(&mut peer, 64).await.unwrap(),
            PeerMessage::Piece {
                piece_index: 0,
                begin: 1,
                block: b"ell".to_vec(),
            }
        );
    }

    #[tokio::test]
    async fn fast_choke_rejects_every_queued_upload_request() {
        let (client, mut peer) = tokio::io::duplex(256);
        let mut session = PeerSession::new(
            client,
            PeerState {
                am_choking: false,
                ..PeerState::default()
            },
            64,
            Duration::from_secs(1),
        );
        session.enable_fast_extension();
        session.configure_piece_availability(1).unwrap();
        PeerMessage::HaveNone.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        let request = PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 5,
        };
        request.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();

        session.send(&PeerMessage::Choke).await.unwrap();

        assert_eq!(
            PeerMessage::read_from(&mut peer, 64).await.unwrap(),
            PeerMessage::Choke
        );
        assert_eq!(
            PeerMessage::read_from(&mut peer, 64).await.unwrap(),
            PeerMessage::RejectRequest {
                piece_index: 0,
                begin: 0,
                length: 5,
            }
        );
        assert_eq!(session.pending_upload_count(), 0);
    }

    #[tokio::test]
    async fn fast_choke_keeps_queued_allowed_fast_request() {
        let (client, mut peer) = tokio::io::duplex(128);
        let mut session = PeerSession::new(
            client,
            PeerState {
                am_choking: false,
                ..PeerState::default()
            },
            64,
            Duration::from_secs(1),
        );
        session.enable_fast_extension();
        session.configure_piece_availability(1).unwrap();
        session.local_allowed_fast.insert(0);
        PeerMessage::HaveNone.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 5,
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        session.send(&PeerMessage::Choke).await.unwrap();

        assert_eq!(
            PeerMessage::read_from(&mut peer, 64).await.unwrap(),
            PeerMessage::Choke
        );
        assert_eq!(session.pending_upload_count(), 1);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(10),
                PeerMessage::read_from(&mut peer, 64),
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn fast_peer_rejects_unsolicited_piece_response() {
        let (client, mut peer) = tokio::io::duplex(128);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        session.enable_fast_extension();
        session.configure_piece_availability(1).unwrap();
        PeerMessage::HaveNone.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();

        assert_eq!(
            session.receive_next().await.unwrap_err().to_string(),
            "fast peer responded to a request that was not outstanding"
        );
    }

    #[tokio::test]
    async fn fast_unchoke_does_not_reissue_outstanding_requests() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(directory.path(), false);
        let (client, mut peer) = tokio::io::duplex(1024);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                am_interested: true,
                ..PeerState::default()
            },
            1024,
            Duration::from_secs(1),
        );
        session.enable_fast_extension();
        session.configure_piece_availability(1).unwrap();
        PeerMessage::HaveAll.write_to(&mut peer).await.unwrap();
        session.receive_next().await.unwrap();
        session
            .start_piece_download(PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap())
            .await
            .unwrap();
        assert!(matches!(
            PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
            PeerMessage::Request { .. }
        ));
        PeerMessage::Unchoke.write_to(&mut peer).await.unwrap();
        session.process_next(&mut file).await.unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_millis(20),
                PeerMessage::read_from(&mut peer, 1024)
            )
            .await
            .is_err(),
            "Fast unchoke must not duplicate a still-outstanding Request"
        );
        assert_eq!(session.outstanding_fast_requests.len(), 1);
        assert_eq!(session.snub_tracker.outstanding_requests(), 1);
    }

    #[tokio::test]
    async fn fast_suggest_piece_is_preferred_over_normal_piece_order() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.metainfo.info.pieces = vec![Sha1::digest(b"hello").into(); 2];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(10));
        file.total_size = 10;
        file.left = 10;
        file.selected_pieces = vec![true; 2];
        file.finished_pieces = vec![false; 2];
        file.verified_pieces = vec![false; 2];
        let (client, mut peer) = tokio::io::duplex(256);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            64,
            Duration::from_secs(1),
        );
        session.enable_fast_extension();
        session.configure_piece_availability(2).unwrap();
        PeerMessage::HaveAll.write_to(&mut peer).await.unwrap();
        PeerMessage::SuggestPiece { piece_index: 1 }
            .write_to(&mut peer)
            .await
            .unwrap();
        session.receive_next().await.unwrap();
        session.receive_next().await.unwrap();

        assert_eq!(
            session.start_next_unfinished_piece(&file).await.unwrap(),
            Some(1)
        );
        assert!(matches!(
            PeerMessage::read_from(&mut peer, 64).await.unwrap(),
            PeerMessage::Request { piece_index: 1, .. }
        ));
    }

    #[tokio::test]
    async fn tcp_peer_session_negotiates_fast_and_sends_initial_allowed_set() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer_task = tokio::spawn(async move {
            let (mut stream, remote_address) = listener.accept().await.unwrap();
            let local_handshake = Handshake::read_from(&mut stream).await.unwrap();
            assert!(local_handshake.supports_fast_extension());
            let mut remote_handshake = Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            };
            remote_handshake.enable_fast_extension();
            remote_handshake.write_to(&mut stream).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 64).await.unwrap(),
                PeerMessage::HaveNone
            );
            let mut received = Vec::new();
            for _ in 0..DEFAULT_ALLOWED_FAST_COUNT {
                let PeerMessage::AllowedFast { piece_index } =
                    PeerMessage::read_from(&mut stream, 64).await.unwrap()
                else {
                    panic!("expected allowed-fast message")
                };
                received.push(piece_index);
            }
            assert_eq!(
                received,
                generate_allowed_fast_set(
                    INFO_HASH,
                    match remote_address.ip() {
                        IpAddr::V4(ip) => ip,
                        IpAddr::V6(_) => panic!("expected IPv4 loopback"),
                    },
                    16,
                    DEFAULT_ALLOWED_FAST_COUNT,
                )
                .unwrap()
            );
        });
        let peer = PeerInfo {
            peer_id: Some(REMOTE_PEER_ID),
            ip: address.ip().to_string(),
            port: address.port(),
        };

        let (handshake, session) = connect_peer_session_with_policy(
            &peer,
            INFO_HASH,
            LOCAL_PEER_ID,
            None,
            None,
            None,
            false,
            false,
            &[false; 16],
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert!(handshake.supports_fast_extension());
        assert_eq!(session.local_allowed_fast.len(), DEFAULT_ALLOWED_FAST_COUNT);
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn initial_inventory_accepts_control_preamble_but_not_duplicates() {
        for (fast, inventory) in [
            (false, PeerMessage::Bitfield { bytes: vec![0x80] }),
            (true, PeerMessage::Bitfield { bytes: vec![0x80] }),
            (true, PeerMessage::HaveAll),
            (true, PeerMessage::HaveNone),
        ] {
            let (client, mut peer) = tokio::io::duplex(128);
            let mut session =
                PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
            if fast {
                session.enable_fast_extension();
            }
            session.configure_piece_availability(1).unwrap();
            for message in [
                PeerMessage::Choke,
                PeerMessage::Unchoke,
                PeerMessage::Interested,
                PeerMessage::NotInterested,
            ] {
                message.write_to(&mut peer).await.unwrap();
                assert_eq!(session.receive_next().await.unwrap(), message);
            }
            inventory.write_to(&mut peer).await.unwrap();
            assert_eq!(session.receive_next().await.unwrap(), inventory);
            inventory.write_to(&mut peer).await.unwrap();
            assert!(session.receive_next().await.is_err());
        }
    }

    #[tokio::test]
    async fn shared_wire_block_updates_speed_before_piece_is_complete() {
        let directory = tempfile::tempdir().unwrap();
        let payload = vec![7u8; 32768];
        let mut file = upload_file_item(directory.path(), false);
        file.metainfo.info.piece_length = 32768;
        file.metainfo.info.pieces = vec![Sha1::digest(&payload).into()];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(32768));
        file.total_size = 32768;
        file.downloaded = 0;
        file.left = 32768;
        file.status = FileDownloadStatus::Downloading;
        let shared = tokio::sync::Mutex::new(SharedDownloadState::from_file_manager(
            FileManager::new(file),
        ));
        let (client, mut peer) = tokio::io::duplex(65536);
        let mut session =
            PeerSession::new(client, PeerState::default(), 65536, Duration::from_secs(3));
        session.configure_piece_availability(1).unwrap();
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let remote = async {
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut peer)
                .await
                .unwrap();
            PeerMessage::Unchoke.write_to(&mut peer).await.unwrap();
            loop {
                if let PeerMessage::Request {
                    piece_index,
                    begin,
                    length,
                } = PeerMessage::read_from(&mut peer, 65536).await.unwrap()
                {
                    assert_eq!(length, 16384);
                    PeerMessage::Piece {
                        piece_index,
                        begin,
                        block: vec![7; length as usize],
                    }
                    .write_to(&mut peer)
                    .await
                    .unwrap();
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(1_100)).await;
            let mut state = shared.lock().await;
            assert_eq!(state.file_manager.downloaded, 0);
            assert!(!state.file_manager.finished_pieces[0]);
            assert!(state.sample_transfer_rates().0 > 0);
            drop(state);
            stop.send(true).unwrap();
        };
        let (result, ()) = tokio::join!(
            session.run_with_shared_state(&shared, None, shutdown),
            remote
        );
        assert_eq!(result.unwrap().downloaded_pieces, 0);
    }

    #[tokio::test]
    async fn initial_inventory_accepts_dht_port_preamble() {
        for (fast, inventory) in [
            (false, PeerMessage::Bitfield { bytes: vec![0x80] }),
            (true, PeerMessage::Bitfield { bytes: vec![0x80] }),
            (true, PeerMessage::HaveAll),
            (true, PeerMessage::HaveNone),
        ] {
            let (client, mut peer) = tokio::io::duplex(128);
            let mut session =
                PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(1));
            if fast {
                session.enable_fast_extension();
            }
            session.configure_piece_availability(1).unwrap();
            let port = PeerMessage::Port { port: 49001 };
            port.write_to(&mut peer).await.unwrap();
            assert_eq!(session.receive_next().await.unwrap(), port);
            assert_eq!(session.received_dht_ports.pop_front(), Some(49001));
            inventory.write_to(&mut peer).await.unwrap();
            assert_eq!(session.receive_next().await.unwrap(), inventory);
            inventory.write_to(&mut peer).await.unwrap();
            assert!(session.receive_next().await.is_err());
        }
    }

    #[tokio::test]
    async fn peer_session_rejects_bitfield_after_have() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        PeerMessage::Have { piece_index: 0 }
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        PeerMessage::Bitfield {
            bytes: vec![0b1000_0000],
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        let error = session.receive_next().await.unwrap_err();

        assert_eq!(error.to_string(), "bitfield must be the first peer message");
    }

    #[tokio::test]
    async fn peer_session_only_sends_bitfield_as_first_non_keepalive_message() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));

        session.send(&PeerMessage::KeepAlive).await.unwrap();
        session
            .send(&PeerMessage::Bitfield {
                bytes: vec![0b1000_0000],
            })
            .await
            .unwrap();
        assert_eq!(
            session
                .send(&PeerMessage::Bitfield {
                    bytes: vec![0b1000_0000],
                })
                .await
                .unwrap_err()
                .to_string(),
            "bitfield must be the first sent peer message"
        );
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::KeepAlive
        );
        assert!(matches!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Bitfield { .. }
        ));

        let (client, _mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        session.send(&PeerMessage::Interested).await.unwrap();
        assert_eq!(
            session
                .send(&PeerMessage::Bitfield { bytes: vec![0] })
                .await
                .unwrap_err()
                .to_string(),
            "bitfield must be the first sent peer message"
        );
    }

    #[tokio::test]
    async fn peer_session_becomes_interested_and_requests_available_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        PeerMessage::Have { piece_index: 0 }
            .write_to(&mut mock_peer)
            .await
            .unwrap();

        session.process_next(&mut file).await.unwrap();

        assert!(session.state.am_interested);
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Interested
        );
        assert!(matches!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Request { piece_index: 0, .. }
        ));
    }

    #[tokio::test]
    async fn peer_session_becomes_not_interested_when_no_piece_is_needed() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let state = PeerState {
            am_interested: true,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        PeerMessage::Have { piece_index: 0 }
            .write_to(&mut mock_peer)
            .await
            .unwrap();

        session.process_next(&mut file).await.unwrap();

        assert!(!session.state.am_interested);
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::NotInterested
        );
    }

    #[tokio::test]
    async fn peer_session_rejects_start_while_choked_and_ignores_piece_without_plan() {
        let info = MetainfoContent {
            name: "piece.bin".to_string(),
            piece_length: 5,
            pieces: vec![Sha1::digest(b"hello").into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
        };
        let plan = PieceDownloadPlan::from_metainfo(&info, 0).unwrap();
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        assert_eq!(
            session
                .start_piece_download(plan)
                .await
                .unwrap_err()
                .to_string(),
            "cannot request piece while peer is choking"
        );

        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        assert_eq!(
            session.receive_next().await.unwrap(),
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: b"hello".to_vec(),
            }
        );
        assert!(session.take_completed_piece().is_none());
    }

    #[tokio::test]
    async fn peer_session_receives_and_sends_upload_on_owned_stream() {
        let temp_dir = tempfile::tempdir().unwrap();
        tokio::fs::write(temp_dir.path().join("upload.bin"), b"hello")
            .await
            .unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        PeerMessage::Request {
            piece_index: 0,
            begin: 1,
            length: 3,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        session.receive_next().await.unwrap();
        assert_eq!(session.pending_upload_count(), 1);
        assert!(session.send_next_upload(&mut file).await.unwrap());
        let response = PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();

        assert_eq!(
            response,
            PeerMessage::Piece {
                piece_index: 0,
                begin: 1,
                block: b"ell".to_vec(),
            }
        );
        assert_eq!(session.pending_upload_count(), 0);
        assert_eq!(file.uploaded, 3);
        let snapshot = session
            .active_peer("127.0.0.1:6881".parse().unwrap(), [0; 20], "tcp")
            .snapshot(1);
        assert_eq!(snapshot.uploaded_bytes, 3);
        assert_eq!(snapshot.downloaded_bytes, 0);
        assert!(!snapshot.am_choking);
    }

    #[tokio::test]
    async fn peer_session_discards_queued_uploads_after_local_choke() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 5,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();

        session.send(&PeerMessage::Choke).await.unwrap();
        assert!(!session.send_next_upload(&mut file).await.unwrap());

        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Choke
        );
        assert_eq!(session.pending_upload_count(), 0);
        assert_eq!(file.uploaded, 0);
    }

    #[tokio::test]
    async fn peer_session_keeps_upload_queue_when_choke_write_fails() {
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 5,
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        drop(mock_peer);

        session.send(&PeerMessage::Choke).await.unwrap_err();

        assert!(!session.state.am_choking);
        assert_eq!(session.pending_upload_count(), 1);
    }

    #[tokio::test]
    async fn peer_session_processes_inbound_request_and_upload_in_one_step() {
        let temp_dir = tempfile::tempdir().unwrap();
        tokio::fs::write(temp_dir.path().join("upload.bin"), b"hello")
            .await
            .unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        let request = PeerMessage::Request {
            piece_index: 0,
            begin: 1,
            length: 3,
        };
        request.write_to(&mut mock_peer).await.unwrap();

        let (received, downloaded, uploaded) = session.process_next(&mut file).await.unwrap();
        let response = PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();

        assert_eq!(received, request);
        assert!(!downloaded);
        assert!(uploaded);
        assert_eq!(
            response,
            PeerMessage::Piece {
                piece_index: 0,
                begin: 1,
                block: b"ell".to_vec(),
            }
        );
        assert_eq!(session.pending_upload_count(), 0);
        assert_eq!(file.uploaded, 3);
    }

    #[tokio::test]
    async fn peer_session_unchokes_interested_peer_and_rechokes_when_interest_ends() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));

        PeerMessage::Interested
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        session.process_next(&mut file).await.unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Unchoke
        );
        assert!(!session.state.am_choking);

        PeerMessage::NotInterested
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        session.process_next(&mut file).await.unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Choke
        );
        assert!(session.state.am_choking);
    }

    #[tokio::test]
    async fn peer_session_process_step_does_not_upload_while_choking() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        let request = PeerMessage::Request {
            piece_index: 0,
            begin: 0,
            length: 5,
        };
        request.write_to(&mut mock_peer).await.unwrap();

        let (received, downloaded, uploaded) = session.process_next(&mut file).await.unwrap();

        assert_eq!(received, request);
        assert!(!downloaded);
        assert!(!uploaded);
        assert_eq!(session.pending_upload_count(), 0);
        assert_eq!(file.uploaded, 0);
    }

    #[tokio::test]
    async fn peer_session_process_step_persists_completed_download_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.status = FileDownloadStatus::Downloading;
        file.downloaded = 0;
        file.left = 5;
        let plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        session.start_piece_download(plan).await.unwrap();
        PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        let (_message, downloaded, uploaded) = session.process_next(&mut file).await.unwrap();

        assert!(downloaded);
        assert!(!uploaded);
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Have { piece_index: 0 }
        );
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("upload.bin"))
                .await
                .unwrap(),
            b"hello"
        );
        assert_eq!(file.finished_pieces, vec![true]);
        assert_eq!(file.verified_pieces, vec![true]);
        assert_eq!(file.downloaded, 5);
        assert_eq!(file.left, 0);
        assert_eq!(file.status, FileDownloadStatus::Completed);
        assert_eq!(session.take_completed_piece(), None);
    }

    #[tokio::test]
    async fn claimed_process_step_completes_claim_only_after_piece_is_persisted() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.status = FileDownloadStatus::Downloading;
        file.downloaded = 0;
        file.left = 5;
        let mut claims = PieceClaims::new(&file.finished_pieces);
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            64,
            Duration::from_secs(1),
        );
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        assert_eq!(
            session
                .start_next_claimed_piece(&file, &mut claims)
                .await
                .unwrap(),
            Some(0)
        );
        PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        let message = session.receive_next().await.unwrap();
        let (downloaded, uploaded) = session
            .process_received_with_claims(&message, &mut file, &mut claims)
            .await
            .unwrap();

        assert!(downloaded);
        assert!(!uploaded);
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Have { piece_index: 0 }
        );
        assert_eq!(file.finished_pieces, vec![true]);
        assert_eq!(
            claims
                .claim_next(session.peer_piece_availability.as_ref().unwrap())
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn shared_session_uses_hybrid_hash_plan_before_persisting_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.status = FileDownloadStatus::Downloading;
        file.downloaded = 0;
        file.left = 5;
        let v2 = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "upload.bin".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["upload.bin".to_owned()],
                    length: 5,
                    pieces_root: calculate_v2_file_root(b"hello"),
                }],
            },
            piece_layers: BTreeMap::new(),
        };
        let mut claims = PieceClaims::new(&file.finished_pieces);
        let (client, mut mock_peer) = tokio::io::duplex(256);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        PeerMessage::Unchoke.write_to(&mut mock_peer).await.unwrap();

        let message = session.receive_next().await.unwrap();
        session
            .process_received_with_claims_and_v2(
                &message,
                &mut file,
                &mut claims,
                Some(&v2),
                Some(&[1]),
                None,
                true,
            )
            .await
            .unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Interested
        );
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Request {
                piece_index: 0,
                begin: 0,
                length: 5,
            }
        );
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        let message = session.receive_next().await.unwrap();
        let (downloaded, _) = session
            .process_received_with_claims_and_v2(
                &message,
                &mut file,
                &mut claims,
                Some(&v2),
                Some(&[1]),
                None,
                true,
            )
            .await
            .unwrap();

        assert!(downloaded);
        assert_eq!(file.finished_pieces, vec![true]);
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("upload.bin"))
                .await
                .unwrap(),
            b"hello"
        );
    }

    #[tokio::test]
    async fn claimed_session_releases_active_piece_when_peer_disconnects() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.status = FileDownloadStatus::Downloading;
        file.downloaded = 0;
        file.left = 5;
        let mut claims = PieceClaims::new(&file.finished_pieces);
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            64,
            Duration::from_secs(1),
        );
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        assert_eq!(
            session
                .start_next_claimed_piece(&file, &mut claims)
                .await
                .unwrap(),
            Some(0)
        );
        PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();
        drop(mock_peer);

        let stats = session
            .run_with_claims(&mut file, &mut claims)
            .await
            .unwrap();

        assert_eq!(stats, PeerSessionStats::default());
        assert_eq!(
            claims
                .claim_next(session.peer_piece_availability.as_ref().unwrap())
                .unwrap(),
            Some(0)
        );
    }

    #[tokio::test]
    async fn shared_download_state_is_not_locked_while_waiting_for_peer_message() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), false);
        let shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
        let (client, mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));

        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let runner = session.run_with_shared_state(&shared, None, shutdown);
        let probe = async {
            tokio::task::yield_now().await;
            let guard = tokio::time::timeout(Duration::from_millis(50), shared.lock())
                .await
                .expect("shared state must remain unlocked during peer receive");
            drop(guard);
            drop(mock_peer);
        };

        let (result, ()) = tokio::join!(runner, probe);

        assert_eq!(result.unwrap(), PeerSessionStats::default());
    }

    #[tokio::test]
    async fn pex_tick_does_not_cancel_partially_read_peer_frame() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(3));
        session.configure_piece_availability(1).unwrap();
        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let encoded = PeerMessage::Have { piece_index: 0 }.encode();

        let runner = session.run_with_shared_state_and_pex(
            &shared,
            None,
            None,
            shutdown,
            Some(("127.0.0.1:6881".parse().unwrap(), PexPeerRegistry::new())),
            0,
        );
        let peer = async {
            mock_peer.write_all(&encoded[..2]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(1_100)).await;
            mock_peer.write_all(&encoded[2..]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
            drop(mock_peer);
        };

        let (result, ()) = tokio::join!(runner, peer);

        assert_eq!(
            result.unwrap(),
            PeerSessionStats {
                received_messages: 1,
                downloaded_pieces: 0,
                uploaded_blocks: 0,
            }
        );
    }

    #[tokio::test]
    async fn shared_session_loop_automatically_serves_metadata_request() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), false);
        let (transfer_stats, _) = tokio::sync::watch::channel(TrackerTransferStats {
            downloaded: 0,
            uploaded: 0,
            left: 5,
        });
        let shared = tokio::sync::Mutex::new(SharedDownloadState::new_with_transfer_stats(
            file,
            Some(std::sync::Arc::from(b"raw-info".as_slice())),
            None,
            transfer_stats,
        ));
        let (client, mut mock_peer) = tokio::io::duplex(1024);
        let mut session =
            PeerSession::new(client, PeerState::default(), 256, Duration::from_secs(1));
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);

        let runner = session.run_with_shared_state(&shared, None, shutdown);
        let peer = async {
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: None,
            }
            .encode_message()
            .unwrap()
            .write_to(&mut mock_peer)
            .await
            .unwrap();
            MetadataMessage::Request { piece: 0 }
                .encode(UT_METADATA_EXTENSION_ID)
                .write_to(&mut mock_peer)
                .await
                .unwrap();

            let response = PeerMessage::read_from(&mut mock_peer, 256).await.unwrap();
            assert_eq!(
                MetadataMessage::decode(&response, 7).unwrap(),
                Some(MetadataMessage::Data {
                    piece: 0,
                    total_size: 8,
                    block: b"raw-info".to_vec(),
                })
            );
            shutdown_sender.send(true).unwrap();
        };

        let (result, ()) = tokio::join!(runner, peer);

        assert_eq!(result.unwrap().received_messages, 2);
    }

    #[tokio::test]
    async fn shared_session_loop_saves_state_after_verified_piece_is_persisted() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.status = FileDownloadStatus::Downloading;
        file.downloaded = 0;
        file.left = 5;
        let file_manager = std::sync::Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));
        let shared = tokio::sync::Mutex::new(SharedDownloadState {
            claims: PieceClaims::new(&file.finished_pieces),
            piece_availability: PieceAvailabilityCounts::new(file.finished_pieces.len()),
            next_availability_id: 0,
            completed_pieces: tokio::sync::broadcast::channel(64).0,
            file_manager: FileManager::new(file),
            hybrid_v2_metainfo: None,
            hybrid_v2_wire_info_hash: None,
            verified_metadata: None,
            runtime_data_manager: Some(std::sync::Arc::clone(&file_manager)),
            transfer_stats: None,
            active_sessions: None,
            active_peers: BTreeMap::new(),
            transfer_rates: TransferRateSampler::new(0, 0, 0, 0),
            discovery_telemetry: Default::default(),
            piece_commit_lock: std::sync::Arc::new(PieceCommitLocks::default()),
            partial_downloads: PartialPieceCache::default(),
            last_download_block_at: tokio::time::Instant::now(),
            upload_slots: UploadSlotRegistry::new(REGULAR_UPLOAD_SLOT_COUNT).unwrap(),
            super_seed: None,
            tex_trackers: None,
        });
        let (client, mut mock_peer) = tokio::io::duplex(1024);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            256,
            Duration::from_secs(1),
        );
        session.set_supply_cache(
            file_manager.clone(),
            [4; 20],
            PeerInfo {
                ip: "127.0.0.1".into(),
                port: 6881,
                peer_id: None,
            },
        );
        assert!(file_manager.load_peers([4; 20]).await.unwrap().is_empty());
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        {
            let mut state = shared.lock().await;
            let SharedDownloadState {
                file_manager,
                claims,
                ..
            } = &mut *state;
            assert_eq!(
                session
                    .start_next_claimed_piece(file_manager, claims)
                    .await
                    .unwrap(),
                Some(0)
            );
        }
        PeerMessage::read_from(&mut mock_peer, 256).await.unwrap();
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        let (_stop, shutdown) = tokio::sync::watch::channel(false);

        let peer = tokio::spawn(async move {
            loop {
                if PeerMessage::read_from(&mut mock_peer, 256).await.unwrap()
                    == (PeerMessage::Have { piece_index: 0 })
                {
                    break;
                }
            }
            drop(mock_peer);
        });
        let result = session
            .run_with_shared_state(&shared, None, shutdown)
            .await
            .unwrap();
        peer.await.unwrap();

        assert_eq!(result.downloaded_pieces, 1);
        let cached = file_manager.load_peers([4; 20]).await.unwrap();
        assert_eq!(cached.len(), 1);
        assert!(cached[0].last_verified_at.is_some());

        let mut restored_manager = RuntimeDataManager::new(file_manager.data_path.clone());
        restored_manager.load_data().await.unwrap();
        let restored = restored_manager.files.get("upload").unwrap();
        assert_eq!(restored.finished_pieces, vec![true]);
        assert_eq!(restored.verified_pieces, vec![true]);
        assert_eq!(restored.downloaded, 5);
        assert_eq!(restored.left, 0);
    }

    fn unverified_v2_commit_fixture(path: &std::path::Path) -> V2FileManager {
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "commit".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["payload.bin".to_owned()],
                    length: 5,
                    pieces_root: calculate_v2_file_root(b"hello"),
                }],
            },
            piece_layers: Default::default(),
        };
        V2FileManager::new(V2FileItem::new(metainfo, [0x74; 32], path.to_path_buf()).unwrap())
    }

    #[tokio::test]
    async fn payload_receipt_rejects_corruption_and_preserves_retry_bytes_in_both_versions() {
        let directory = tempfile::tempdir().unwrap();
        let mut v1 = upload_file_item(directory.path(), false);
        v1.downloaded = 0;
        v1.left = 5;
        let mut v2 = unverified_v2_commit_fixture(directory.path());
        let expected = Some((0, b"wrong".to_vec(), 5));
        let mut completed = expected.clone();
        assert!(
            piece_commit::persist_v1(&mut completed, &mut v1)
                .await
                .is_err()
        );
        assert_eq!(completed, expected);
        assert_eq!(v1.verified_pieces, vec![false]);
        assert_eq!((v1.downloaded, v1.left), (0, 5));
        assert!(!directory.path().join("upload.bin").exists());
        assert!(
            piece_commit::persist_v2(&mut completed, &mut v2, false)
                .await
                .is_err()
        );
        assert_eq!(completed, expected);
        assert_eq!(v2.verified_pieces, vec![false]);
        assert_eq!((v2.downloaded, v2.left), (0, 5));
        assert!(!directory.path().join("payload.bin").exists());
    }

    #[tokio::test]
    async fn payload_receipt_does_not_acknowledge_v2_checkpoint_persistence() {
        let directory = tempfile::tempdir().unwrap();
        let state_directory = directory.path().join("state");
        let mut manager = unverified_v2_commit_fixture(directory.path());
        manager.enable_persistence(&state_directory).await.unwrap();
        let checkpoint = state_directory.join(format!("{}.v2.json", manager.id));
        let mut completed = Some((0, b"hello".to_vec(), 5));
        let receipt = piece_commit::persist_v2(&mut completed, &mut manager, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.index(), 0);
        assert_eq!(receipt.completed_bytes(), 5);
        assert!(completed.is_none());
        assert_eq!(
            tokio::fs::read(directory.path().join("payload.bin"))
                .await
                .unwrap(),
            b"hello"
        );
        assert_eq!(manager.verified_pieces, vec![true]);
        assert!(
            !checkpoint.exists(),
            "payload receipt must not claim checkpoint persistence"
        );
        manager.persist_state().await.unwrap();
        let saved: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(checkpoint).await.unwrap()).unwrap();
        assert_eq!(saved["verified_pieces"], serde_json::json!([true]));
    }

    #[tokio::test]
    async fn payload_v2_public_commit_still_requires_checkpoint_success() {
        let directory = tempfile::tempdir().unwrap();
        let state_directory = directory.path().join("state");
        let mut manager = unverified_v2_commit_fixture(directory.path());
        manager.enable_persistence(&state_directory).await.unwrap();
        tokio::fs::write(&state_directory, b"blocks checkpoint directory")
            .await
            .unwrap();
        let (stream, _) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 256, Duration::from_secs(1));
        session.completed_piece = Some((0, b"hello".to_vec(), 5));
        assert!(
            session
                .persist_completed_v2_piece(&mut manager)
                .await
                .is_err()
        );
        assert_eq!(session.completed_piece, Some((0, b"hello".to_vec(), 5)));
        // Payload verification already succeeded; the public operation still
        // reports the independent checkpoint failure rather than returning an ack.
        assert_eq!(manager.verified_pieces, vec![true]);
        assert_eq!(
            tokio::fs::read(directory.path().join("payload.bin"))
                .await
                .unwrap(),
            b"hello"
        );
    }

    #[tokio::test]
    async fn payload_shared_layout_failure_preserves_retry_bytes_and_success_accounting() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(directory.path(), false);
        file.downloaded = 0;
        file.left = 5;
        let path = directory.path().join("upload.bin");
        tokio::fs::write(&path, b"xxxxxxxxxx").await.unwrap();
        let mut state = SharedDownloadState::new(file);
        let mut available = PeerPieceAvailability::new(1);
        available.apply_have_all();
        state
            .claims
            .claim_next_selected(&available, &[true])
            .unwrap();
        let mut completions = state.completed_pieces.subscribe();
        let shared = tokio::sync::Mutex::new(state);
        let (stream, _) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 256, Duration::from_secs(1));
        session.completed_piece = Some((0, b"hello".to_vec(), 5));

        let error = session.persist_shared_piece(&shared).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("managed payload exceeds expected length")
        );
        assert_eq!(
            tokio::fs::read(&path).await.unwrap(),
            b"helloxxxxx",
            "verified bytes were written before final layout validation failed"
        );
        assert_eq!(
            shared.lock().await.file_manager.verified_pieces,
            vec![false]
        );
        assert!(matches!(
            completions.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        assert_eq!(session.committed_payload_bytes, 0);
        assert_eq!(session.completed_piece, Some((0, b"hello".to_vec(), 5)));

        tokio::fs::write(&path, b"hello").await.unwrap();
        assert_eq!(
            session.persist_shared_piece(&shared).await.unwrap(),
            Some(0)
        );
        assert_eq!(completions.try_recv().unwrap(), 0);
        assert!(session.completed_piece.is_none());
        assert_eq!(session.committed_payload_bytes, 5);
        session.completed_piece = Some((0, b"hello".to_vec(), 5));
        assert_eq!(session.persist_shared_piece(&shared).await.unwrap(), None);
        assert_eq!(session.committed_payload_bytes, 5);
        let state = shared.lock().await;
        assert_eq!(state.file_manager.verified_pieces, vec![true]);
        assert_eq!(
            (state.file_manager.downloaded, state.file_manager.left),
            (5, 0)
        );
        assert!(matches!(
            completions.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn payload_shared_v2_layout_failure_preserves_retry_bytes_and_success_accounting() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = unverified_v2_commit_fixture(directory.path());
        file.metainfo.info.files.push(MetainfoV2File {
            path: vec!["empty.bin".into()],
            length: 0,
            pieces_root: None,
        });
        let blocked = directory.path().join("empty.bin");
        tokio::fs::create_dir(&blocked).await.unwrap();
        let mut state = SharedV2DownloadState::new(file);
        let mut available = PeerPieceAvailability::new(1);
        available.apply_have_all();
        state
            .claims
            .claim_next_selected(&available, &[true])
            .unwrap();
        let shared = tokio::sync::Mutex::new(state);
        let (stream, _) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 256, Duration::from_secs(1));
        session.completed_piece = Some((0, b"hello".to_vec(), 5));
        assert!(session.persist_shared_v2_piece(&shared).await.is_err());
        assert_eq!(
            tokio::fs::read(directory.path().join("payload.bin"))
                .await
                .unwrap(),
            b"hello"
        );
        assert_eq!(
            shared.lock().await.file_manager.verified_pieces,
            vec![false]
        );
        assert_eq!(session.completed_piece, Some((0, b"hello".to_vec(), 5)));
        assert_eq!(session.committed_payload_bytes, 0);

        tokio::fs::remove_dir(&blocked).await.unwrap();
        assert_eq!(
            session.persist_shared_v2_piece(&shared).await.unwrap(),
            Some(0)
        );
        assert_eq!(tokio::fs::metadata(&blocked).await.unwrap().len(), 0);
        assert!(session.completed_piece.is_none());
        assert_eq!(session.committed_payload_bytes, 5);
        session.completed_piece = Some((0, b"hello".to_vec(), 5));
        assert_eq!(
            session.persist_shared_v2_piece(&shared).await.unwrap(),
            None
        );
        assert_eq!(session.committed_payload_bytes, 5);
        let state = shared.lock().await;
        assert_eq!(state.file_manager.verified_pieces, vec![true]);
        assert_eq!(
            (state.file_manager.downloaded, state.file_manager.left),
            (5, 0)
        );
    }

    #[tokio::test]
    async fn payload_shared_v2_late_layout_failure_preserves_receipt_and_retry_accounting() {
        let directory = tempfile::tempdir().unwrap();
        let mut metainfo = unverified_v2_commit_fixture(directory.path())
            .metainfo
            .clone();
        metainfo.info.files.push(MetainfoV2File {
            path: vec!["second.bin".into()],
            length: 5,
            pieces_root: calculate_v2_file_root(b"world"),
        });
        metainfo.info.files.push(MetainfoV2File {
            path: vec!["empty.bin".into()],
            length: 0,
            pieces_root: None,
        });
        let file = V2FileManager::new(
            V2FileItem::new(metainfo, [0x75; 32], directory.path().to_path_buf()).unwrap(),
        );
        let mut snapshot = file.checkpoint_copy();
        let mut completed = Some((1, b"world".to_vec(), 5));
        // This snapshot still sees the other piece as missing, so persisting this
        // piece cannot yet attempt the torrent's final empty-file layout.
        let receipt = piece_commit::persist_v2(&mut completed, &mut snapshot, false)
            .await
            .unwrap()
            .unwrap();
        assert!(completed.is_none());
        assert_eq!(
            tokio::fs::read(directory.path().join("second.bin"))
                .await
                .unwrap(),
            b"world"
        );
        let mut state = SharedV2DownloadState::new(file);
        // Model another lane publishing its piece while this lane writes payload.
        tokio::fs::write(directory.path().join("payload.bin"), b"hello")
            .await
            .unwrap();
        state.file_manager.finished_pieces[0] = true;
        state.file_manager.verified_pieces[0] = true;
        state.file_manager.downloaded = 5;
        state.file_manager.left = 5;
        let mut available = PeerPieceAvailability::new(2);
        available.apply_have_all();
        assert_eq!(
            state
                .claims
                .claim_next_selected(&available, &[true; 2])
                .unwrap(),
            Some(0)
        );
        state.claims.complete(0).unwrap();
        assert_eq!(
            state
                .claims
                .claim_next_selected(&available, &[true; 2])
                .unwrap(),
            Some(1)
        );
        let locks = state.piece_commit_lock.clone();
        let lane = locks.lock(1).await;
        let mut completions = state.completed_pieces.subscribe();
        let shared = tokio::sync::Mutex::new(state);
        let blocked = directory.path().join("empty.bin");
        tokio::fs::create_dir(&blocked).await.unwrap();
        let (stream, _) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 256, Duration::from_secs(1));
        assert!(
            session
                .finish_shared_v2_commit(&shared, &snapshot, receipt)
                .await
                .is_err()
        );
        assert_eq!(session.completed_piece, Some((1, b"world".to_vec(), 5)));
        assert_eq!(session.committed_payload_bytes, 0);
        assert_eq!(
            shared.lock().await.file_manager.verified_pieces,
            vec![true, false]
        );
        assert!(matches!(
            completions.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        drop(lane);

        tokio::fs::remove_dir(&blocked).await.unwrap();
        assert_eq!(
            session.persist_shared_v2_piece(&shared).await.unwrap(),
            Some(1)
        );
        assert_eq!(session.committed_payload_bytes, 5);
        assert!(session.completed_piece.is_none());
        assert_eq!(completions.try_recv().unwrap(), 1);
        session.completed_piece = Some((1, b"world".to_vec(), 5));
        assert_eq!(
            session.persist_shared_v2_piece(&shared).await.unwrap(),
            None
        );
        assert_eq!(session.committed_payload_bytes, 5);
        let state = shared.lock().await;
        assert_eq!(state.file_manager.verified_pieces, vec![true, true]);
        assert_eq!(
            (state.file_manager.downloaded, state.file_manager.left),
            (10, 0)
        );
        assert!(matches!(
            completions.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn payload_v2_commit_wait_is_unlocked_and_duplicate_completion_is_idempotent() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = SharedV2DownloadState::new(unverified_v2_commit_fixture(directory.path()));
        let mut available = PeerPieceAvailability::new(1);
        available.apply_have_all();
        state
            .claims
            .claim_next_selected(&available, &[true])
            .unwrap();
        let commit = state.piece_commit_lock.clone();
        let gate = commit.lock(0).await;
        let shared = tokio::sync::Mutex::new(state);
        let (stream, _) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 256, Duration::from_secs(1));
        session.completed_piece = Some((0, b"hello".to_vec(), 5));
        let mut save = Box::pin(session.persist_shared_v2_piece(&shared));
        assert!(futures_util::poll!(save.as_mut()).is_pending());
        assert!(shared.try_lock().is_ok());
        drop(gate);
        assert_eq!(save.await.unwrap(), Some(0));
        session.completed_piece = Some((0, b"hello".to_vec(), 5));
        assert_eq!(
            session.persist_shared_v2_piece(&shared).await.unwrap(),
            None
        );
        let state = shared.lock().await;
        assert_eq!(state.file_manager.verified_pieces, vec![true]);
        assert_eq!(state.file_manager.downloaded, 5);
        assert_eq!(state.file_manager.left, 0);
    }

    #[tokio::test]
    async fn payload_commit_wait_is_unlocked_and_duplicate_completion_is_idempotent() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(directory.path(), false);
        file.downloaded = 0;
        file.left = 5;
        file.status = FileDownloadStatus::Downloading;
        let mut state = SharedDownloadState::new(file);
        let mut available = PeerPieceAvailability::new(1);
        available.apply_have_all();
        state
            .claims
            .claim_next_selected(&available, &[true])
            .unwrap();
        let commit = state.piece_commit_lock.clone();
        let gate = commit.lock(0).await;
        let shared = tokio::sync::Mutex::new(state);
        let (stream, _peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 256, Duration::from_secs(1));
        session.completed_piece = Some((0, b"hello".to_vec(), 5));
        let mut save = Box::pin(session.persist_shared_piece(&shared));
        assert!(futures_util::poll!(save.as_mut()).is_pending());
        assert!(shared.try_lock().is_ok());
        drop(gate);
        assert_eq!(save.await.unwrap(), Some(0));
        session.completed_piece = Some((0, b"hello".to_vec(), 5));
        assert_eq!(session.persist_shared_piece(&shared).await.unwrap(), None);
        let state = shared.lock().await;
        assert_eq!(state.file_manager.verified_pieces, vec![true]);
        assert_eq!(state.file_manager.downloaded, 5);
    }

    #[tokio::test]
    async fn distinct_piece_commits_do_not_queue_behind_a_blocked_piece() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(directory.path(), false);
        file.metainfo
            .info
            .pieces
            .push(Sha1::digest(b"world").into());
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(10));
        file.total_size = 10;
        file.left = 10;
        file.downloaded = 0;
        file.finished_pieces = vec![false; 2];
        file.verified_pieces = vec![false; 2];
        file.selected_pieces = vec![true; 2];
        let mut state = SharedDownloadState::new(file);
        let mut availability = PeerPieceAvailability::new(2);
        availability.apply_have_all();
        state
            .claims
            .claim_next_selected(&availability, &[true; 2])
            .unwrap();
        state
            .claims
            .claim_next_selected(&availability, &[true; 2])
            .unwrap();
        let commits = state.piece_commit_lock.clone();
        let gate = commits.lock(0).await;
        let shared = tokio::sync::Mutex::new(state);
        let (stream, _) = tokio::io::duplex(64);
        let mut second =
            PeerSession::new(stream, PeerState::default(), 256, Duration::from_secs(1));
        second.completed_piece = Some((1, b"world".to_vec(), 5));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), second.persist_shared_piece(&shared))
                .await
                .expect("another piece must not wait for piece zero")
                .unwrap(),
            Some(1)
        );
        drop(gate);
        let (stream, _) = tokio::io::duplex(64);
        let mut first = PeerSession::new(stream, PeerState::default(), 256, Duration::from_secs(1));
        first.completed_piece = Some((0, b"hello".to_vec(), 5));
        first.persist_shared_piece(&shared).await.unwrap();
        let state = shared.lock().await;
        assert_eq!(state.file_manager.downloaded, 10);
        assert_eq!(state.file_manager.left, 0);
        assert_eq!(state.file_manager.verified_pieces, vec![true; 2]);
        assert_eq!(
            tokio::fs::read(directory.path().join("upload.bin"))
                .await
                .unwrap(),
            b"helloworld"
        );
    }

    #[test]
    fn partial_cache_discards_hash_failed_complete_piece() {
        let directory = tempfile::tempdir().unwrap();
        let file = upload_file_item(directory.path(), false);
        let mut plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
        assert!(
            plan.apply_piece_message(&PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: b"wrong".to_vec(),
            })
            .is_err()
        );
        let mut cache = PartialPieceCache::default();
        cache.insert(plan);
        assert!(cache.pieces.is_empty());
    }

    #[tokio::test]
    async fn partial_piece_v2_scheduler_persists_and_restores_unverified_blocks() {
        let directory = tempfile::tempdir().unwrap();
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "partial-v2".into(),
                piece_length: 32768,
                files: vec![MetainfoV2File {
                    path: vec!["data.bin".into()],
                    length: 32768,
                    pieces_root: calculate_v2_file_root(&vec![7; 32768]),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut plan = PieceDownloadPlan::from_v2_metainfo(&metainfo, 0).unwrap();
        plan.apply_piece_message(&PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: vec![7; 16384],
        })
        .unwrap();
        let file = V2FileItem::new(metainfo.clone(), [7; 32], directory.path().to_owned()).unwrap();
        let store = PartialPieceStore::new(directory.path().to_owned(), &file.id);
        let mut state = SharedV2DownloadState::new(V2FileManager::new(file));
        state.partial_downloads.insert(plan);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(state));
        let (_sender, receiver) = tokio::sync::mpsc::channel(1);
        let (active, _) = tokio::sync::watch::channel(0);
        let (_stop, shutdown) = tokio::sync::watch::channel(true);
        run_v2_peer_sessions::<tokio::io::DuplexStream>(
            receiver,
            std::sync::Arc::clone(&shared),
            1,
            active,
            shutdown,
        )
        .await
        .unwrap();
        assert_eq!(
            shared.lock().await.file_manager.finished_pieces,
            vec![false]
        );
        let mut fresh = PieceDownloadPlan::from_v2_metainfo(&metainfo, 0).unwrap();
        store.restore(&mut fresh).await.unwrap();
        assert_eq!(fresh.received_bytes(), 16384);
        assert_eq!(fresh.pending_requests().len(), 1);
    }

    #[tokio::test]
    async fn partial_piece_write_failure_is_not_hidden_by_service_shutdown() {
        use crate::task_manager::{TorrentTaskManager, TorrentTaskStatus};
        let directory = tempfile::tempdir().unwrap();
        tokio::fs::write(directory.path().join(".rbittorrent"), b"obstruction")
            .await
            .unwrap();
        let mut file = upload_file_item(directory.path(), false);
        file.metainfo.info.piece_length = 32768;
        file.metainfo.info.pieces = vec![[1; 20]];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(32768));
        let mut plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
        plan.apply_piece_message(&PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: vec![7; 16384],
        })
        .unwrap();
        let manager = TorrentTaskManager::new();
        manager
            .start(
                "partial".into(),
                FileManager::new(file),
                move |shared, stop| async move {
                    shared.lock().await.partial_downloads.insert(plan);
                    let mut shutdown = stop.subscribe();
                    if !*shutdown.borrow() {
                        shutdown.changed().await.unwrap();
                    }
                    let (_sender, receiver) = tokio::sync::mpsc::channel(1);
                    let (active, _) = tokio::sync::watch::channel(0);
                    run_peer_sessions::<tokio::io::DuplexStream>(
                        receiver, shared, 1, active, None, None, None, shutdown,
                    )
                    .await
                    .map(|_| ())
                },
            )
            .await
            .unwrap();
        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
        tokio::time::timeout(Duration::from_secs(3), manager.wait_for_all_terminal())
            .await
            .unwrap();
        assert!(
            matches!(&manager.list().await[0].status, TorrentTaskStatus::Failed { error }
            if error.contains("partial piece persistence failed"))
        );
    }

    #[tokio::test]
    async fn partial_piece_active_session_shutdown_restores_only_received_block() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(directory.path(), false);
        file.metainfo.info.piece_length = 32768;
        file.metainfo.info.pieces = vec![Sha1::digest(vec![7; 32768]).into()];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(32768));
        file.total_size = 32768;
        file.left = 32768;
        let fresh = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
        let store = PartialPieceStore::new(directory.path().to_owned(), &file.id);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file)));
        let initial = shared.lock().await.last_download_block_at;
        let (stream, mut peer) = tokio::io::duplex(65536);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 65536, Duration::from_secs(2));
        session.configure_piece_availability(1).unwrap();
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        sender
            .send((
                "127.0.0.1:6001".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: REMOTE_PEER_ID,
                },
                session,
            ))
            .await
            .unwrap();
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let (active, _) = tokio::sync::watch::channel(0);
        let scheduler = run_peer_sessions(
            receiver,
            std::sync::Arc::clone(&shared),
            1,
            active,
            None,
            None,
            None,
            shutdown,
        );
        let remote = async {
            PeerMessage::Bitfield { bytes: vec![0x80] }
                .write_to(&mut peer)
                .await
                .unwrap();
            PeerMessage::Unchoke.write_to(&mut peer).await.unwrap();
            loop {
                if matches!(
                    PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
                    PeerMessage::Request { begin: 0, .. }
                ) {
                    break;
                }
            }
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: vec![7; 16384],
            }
            .write_to(&mut peer)
            .await
            .unwrap();
            while shared.lock().await.last_download_block_at == initial {
                tokio::task::yield_now().await;
            }
            stop.send(true).unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(scheduler, remote)
        })
        .await
        .unwrap();
        result.unwrap();
        assert_eq!(
            shared.lock().await.file_manager.finished_pieces,
            vec![false]
        );
        assert!(!directory.path().join("upload.bin").exists());
        let mut restored = fresh;
        store.restore(&mut restored).await.unwrap();
        assert_eq!(restored.received_bytes(), 16384);
        assert_eq!(
            restored.pending_requests(),
            vec![PeerMessage::Request {
                piece_index: 0,
                begin: 16384,
                length: 16384,
            }]
        );
    }

    #[tokio::test]
    async fn partial_piece_shutdown_keeps_inflight_plans_above_runtime_cache_limit() {
        let directory = tempfile::tempdir().unwrap();
        let store = PartialPieceStore::new(directory.path().to_owned(), "hash");
        let (_stop, shutdown) = tokio::sync::watch::channel(true);
        let mut cache = PartialPieceCache {
            store: Some(store.clone()),
            shutdown: Some(shutdown),
            ..Default::default()
        };
        let info = MetainfoContent {
            name: "large".into(),
            piece_length: 16 * 1024 * 1024,
            pieces: vec![[1; 20]; 3],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(48 * 1024 * 1024)),
        };
        for piece_index in 0..3 {
            let mut plan = PieceDownloadPlan::from_metainfo(&info, piece_index).unwrap();
            plan.apply_piece_message(&PeerMessage::Piece {
                piece_index,
                begin: 0,
                block: vec![7; 16384],
            })
            .unwrap();
            cache.insert(plan);
        }
        assert_eq!(cache.pieces.len(), 3);
        persist_partial_cache(cache).await.unwrap();
        for index in 0..3 {
            let mut fresh = PieceDownloadPlan::from_metainfo(&info, index).unwrap();
            store.restore(&mut fresh).await.unwrap();
            assert_eq!(fresh.received_bytes(), 16384);
            assert_eq!(fresh.pending_requests().len(), 1023);
        }
    }

    #[tokio::test]
    async fn partial_piece_shutdown_persists_cached_blocks() {
        let directory = tempfile::tempdir().unwrap();
        let data = vec![7; 32768];
        let mut file = upload_file_item(directory.path(), false);
        file.metainfo.info.piece_length = 32768;
        file.metainfo.info.pieces = vec![Sha1::digest(&data).into()];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(32768));
        let mut plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
        plan.apply_piece_message(&PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: data[..16384].to_vec(),
        })
        .unwrap();
        let mut state = SharedDownloadState::new(file);
        state.partial_downloads.insert(plan);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(state));
        let (_sender, receiver) = tokio::sync::mpsc::channel(1);
        let (active, _) = tokio::sync::watch::channel(0);
        let (_stop, shutdown) = tokio::sync::watch::channel(true);
        run_peer_sessions::<tokio::io::DuplexStream>(
            receiver, shared, 1, active, None, None, None, shutdown,
        )
        .await
        .unwrap();
        assert!(
            directory
                .path()
                .join(".rbittorrent/partial-pieces")
                .is_dir()
        );
    }

    #[tokio::test]
    async fn disconnected_partial_piece_is_reused_without_requesting_received_blocks() {
        let directory = tempfile::tempdir().unwrap();
        let data = vec![7; 32768];
        let mut file = upload_file_item(directory.path(), false);
        file.metainfo.info.piece_length = 32768;
        file.metainfo.info.pieces = vec![Sha1::digest(&data).into()];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(32768));
        file.total_size = 32768;
        file.left = 32768;
        file.downloaded = 0;
        let mut state = SharedDownloadState::new(file);
        let (stream, _peer) = tokio::io::duplex(1024);
        let mut first = PeerSession::new(
            stream,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            65536,
            Duration::from_secs(1),
        );
        first.configure_piece_availability(1).unwrap();
        first
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_have_all();
        state
            .piece_availability
            .update_peer(0, first.peer_piece_availability.as_ref().unwrap())
            .unwrap();
        let mut plan = first
            .plan_next_claimed_piece_with_counts(&state.file_manager, &mut state.claims, Some(&[1]))
            .unwrap()
            .unwrap();
        plan.apply_piece_message(&PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: data[..16384].to_vec(),
        })
        .unwrap();
        first.active_download = Some(plan);
        first.cache_and_release_v1(&mut state).unwrap();
        assert_eq!(state.claims.claim_count(0), Some(0));
        let shared = tokio::sync::Mutex::new(state);
        let (stream, _peer) = tokio::io::duplex(1024);
        let mut next = PeerSession::new(
            stream,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            65536,
            Duration::from_secs(1),
        );
        next.configure_piece_availability(1).unwrap();
        next.peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_have_all();
        next.schedule_after_external_completion(&shared)
            .await
            .unwrap();
        assert_eq!(
            next.sent_download_requests
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            vec![(0, 16384, 16384)]
        );
        assert_eq!(
            next.active_download.as_ref().unwrap().received_bytes(),
            16384
        );
    }

    #[tokio::test]
    async fn shared_pipeline_requests_two_pieces_and_cancels_only_the_completed_one() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(directory.path(), false);
        file.metainfo
            .info
            .pieces
            .push(Sha1::digest(b"world").into());
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(10));
        file.total_size = 10;
        file.left = 10;
        file.downloaded = 0;
        file.finished_pieces = vec![false; 2];
        file.verified_pieces = vec![false; 2];
        file.selected_pieces = vec![true; 2];
        let shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
        let (stream, mut peer) = tokio::io::duplex(1024);
        let mut session = PeerSession::new(
            stream,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            256,
            Duration::from_secs(1),
        );
        session.configure_piece_availability(2).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_have_all();
        shared
            .lock()
            .await
            .piece_availability
            .update_peer(0, session.peer_piece_availability.as_ref().unwrap())
            .unwrap();
        session.remote_request_limit = 1;
        session
            .schedule_after_external_completion(&shared)
            .await
            .unwrap();
        assert_eq!(session.sent_download_requests.len(), 1);
        assert!(session.prefetched_download.is_some());
        session.remote_request_limit = 2;
        session.fill_download_request_window().await.unwrap();
        assert_eq!(
            session.sent_download_requests.len(),
            2,
            "second piece must be requested before first completes"
        );
        assert!(
            session
                .cancel_active_download_if_completed(0)
                .await
                .unwrap()
        );
        assert_eq!(
            session
                .sent_download_requests
                .keys()
                .map(|key| key.0)
                .collect::<Vec<_>>(),
            vec![1]
        );
        PeerMessage::Piece {
            piece_index: 1,
            begin: 0,
            block: b"world".to_vec(),
        }
        .write_to(&mut peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(session.completed_piece.as_ref().unwrap().0, 1);
        assert_eq!(
            session.persist_shared_piece(&shared).await.unwrap(),
            Some(1)
        );
    }

    #[tokio::test]
    async fn real_utp_upload_v1_and_v2_survive_pipelined_requests_and_backpressure() {
        for v2 in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let payload: Vec<u8> = (0..128 * 1024).map(|i| (i % 251) as u8).collect();
            tokio::fs::write(directory.path().join("upload.bin"), &payload)
                .await
                .unwrap();
            let mut file = upload_file_item(directory.path(), true);
            file.metainfo.info.piece_length = payload.len() as i64;
            file.metainfo.info.pieces = vec![Sha1::digest(&payload).into()];
            file.metainfo.info.file_info =
                MetainfoFile::File(MetainfoFileInfo::new(payload.len() as u64));
            file.total_size = payload.len() as u64;
            file.downloaded = payload.len() as u64;
            let v1_shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
            let metainfo = MetainfoV2 {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoV2Content {
                    name: "upload".to_owned(),
                    piece_length: payload.len() as u64,
                    files: vec![MetainfoV2File {
                        path: vec!["upload.bin".to_owned()],
                        length: payload.len() as u64,
                        pieces_root: calculate_v2_file_root(&payload),
                    }],
                },
                piece_layers: Default::default(),
            };
            let mut file =
                V2FileItem::new(metainfo, [0x73; 32], directory.path().to_path_buf()).unwrap();
            file.left = 0;
            file.downloaded = payload.len() as u64;
            file.finished_pieces[0] = true;
            file.verified_pieces[0] = true;
            let mut state = SharedV2DownloadState::new(V2FileManager::new(file));
            state.enable_super_seed().unwrap();
            let v2_shared = tokio::sync::Mutex::new(state);
            let server = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
            let client = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
            let address = server.local_addr().unwrap();
            let (server_handle, mut incoming, server_task) = spawn_utp_listener(server.clone());
            let (client_handle, _incoming, client_task) = spawn_utp_listener(client.clone());
            let accept = async {
                let registered = accept_via_listener(&server, &server_handle, &mut incoming, 4096)
                    .await
                    .unwrap();
                registered_session_into_stream(
                    server.clone(),
                    server_handle.clone(),
                    registered,
                    4096,
                )
            };
            let (stream, peer) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(
                    accept,
                    connect_stream_via_listener(client, client_handle.clone(), address, 4096)
                )
            })
            .await
            .unwrap();
            let mut peer = peer.unwrap();
            let mut session =
                PeerSession::new(stream, PeerState::default(), 65536, Duration::from_secs(5));
            session.configure_piece_availability(1).unwrap();
            let (stop, shutdown) = tokio::sync::watch::channel(false);
            let runner = async {
                if v2 {
                    session
                        .run_with_shared_v2_state(&v2_shared, shutdown, 0)
                        .await
                } else {
                    session
                        .run_with_shared_state(&v1_shared, None, shutdown)
                        .await
                }
            };
            let remote = async {
                // Initiator DATA also completes the passive uTP handshake.
                PeerMessage::Interested.write_to(&mut peer).await.unwrap();
                assert_eq!(
                    PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
                    PeerMessage::Have { piece_index: 0 }
                );
                assert_eq!(
                    PeerMessage::read_from(&mut peer, 65536).await.unwrap(),
                    PeerMessage::Unchoke
                );
                // Both directions exceed the uTP application and driver buffers.
                // Do not read any Piece until every request/control frame is sent.
                for begin in (0..payload.len()).step_by(16384) {
                    PeerMessage::Request {
                        piece_index: 0,
                        begin: begin as u32,
                        length: 16384,
                    }
                    .write_to(&mut peer)
                    .await
                    .unwrap();
                    peer.write_all(&vec![0; 32 * 1024]).await.unwrap(); // keepalives
                }
                assert!(v1_shared.try_lock().is_ok());
                assert!(v2_shared.try_lock().is_ok());
                let mut received = Vec::new();
                for begin in (0..payload.len()).step_by(16384) {
                    let message = PeerMessage::read_from(&mut peer, 65536).await.unwrap();
                    let PeerMessage::Piece {
                        piece_index: 0,
                        begin: offset,
                        block,
                    } = message
                    else {
                        panic!("expected uploaded Piece")
                    };
                    assert_eq!(offset, begin as u32);
                    received.extend(block);
                }
                assert_eq!(received, payload);
                stop.send_replace(true);
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
                tokio::join!(runner, remote)
            })
            .await
            .expect("uTP upload must make bidirectional progress");
            assert_eq!(result.unwrap().uploaded_blocks, 8);
            let uploaded = if v2 {
                v2_shared.lock().await.file_manager.uploaded
            } else {
                v1_shared.lock().await.file_manager.uploaded
            };
            assert_eq!(uploaded, payload.len() as u64);
            drop(session);
            drop(peer);
            server_handle.shutdown().await.unwrap();
            client_handle.shutdown().await.unwrap();
            server_task.await.unwrap();
            client_task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn upload_write_drains_inbound_bytes_without_reordering_frames() {
        let (stream, mut peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 65536, Duration::from_secs(1));
        let incoming = PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: vec![0x42; 16384],
        }
        .encode();
        let expected = incoming.clone();
        let remote = tokio::spawn(async move {
            peer.write_all(&incoming).await.unwrap();
            let outgoing = PeerMessage::read_from(&mut peer, 65536).await.unwrap();
            assert!(
                matches!(outgoing, PeerMessage::Piece { block, .. } if block == vec![0x41; 16384])
            );
        });
        session
            .write_wire(&PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: vec![0x41; 16384],
            })
            .await
            .unwrap();
        remote.await.unwrap();
        assert_eq!(session.receive_buffer, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_wire_write_has_a_bounded_deadline() {
        let (stream, _peer) = tokio::io::duplex(1);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 256, Duration::from_secs(1));
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            session.send(&PeerMessage::Interested),
        )
        .await;
        assert!(
            result.is_ok(),
            "wire write must time out before an outer task has to abort it"
        );
        let error = result.unwrap().unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert!(error.to_string().contains("message_id=Some(2)"));
        assert!(error.to_string().contains("frame_bytes=5"));
        assert!(error.to_string().contains("timeout_ms=1000"));
    }

    #[tokio::test]
    async fn blocked_request_write_does_not_hold_shared_download_state() {
        let directory = tempfile::tempdir().unwrap();
        let file = upload_file_item(directory.path(), false);
        let shared = tokio::sync::Mutex::new(SharedDownloadState::new(file));
        let (stream, _blocked_peer) = tokio::io::duplex(1);
        let mut session = PeerSession::new(
            stream,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            256,
            Duration::from_secs(1),
        );
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0x80])
            .unwrap();
        let mut schedule = Box::pin(session.schedule_after_external_completion(&shared));
        assert!(futures_util::poll!(schedule.as_mut()).is_pending());
        assert!(
            shared.try_lock().is_ok(),
            "a blocked network write must not own torrent state"
        );
    }

    #[tokio::test]
    async fn shared_v1_state_is_unlocked_while_completed_piece_checkpoint_waits() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.status = FileDownloadStatus::Downloading;
        file.downloaded = 0;
        file.left = 5;
        let runtime_data_manager = std::sync::Arc::new(RuntimeDataManager::new(
            temp_dir
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        ));
        let mut state = SharedDownloadState::new(file);
        state.runtime_data_manager = Some(runtime_data_manager);
        let mut completed = state.completed_pieces.subscribe();
        let shared = tokio::sync::Mutex::new(state);
        let (client, mut mock_peer) = tokio::io::duplex(1024);
        let mut session = PeerSession::new(
            client,
            PeerState {
                peer_choking: false,
                ..PeerState::default()
            },
            256,
            Duration::from_secs(1),
        );
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        {
            let mut state = shared.lock().await;
            let SharedDownloadState {
                file_manager,
                claims,
                ..
            } = &mut *state;
            assert_eq!(
                session
                    .start_next_claimed_piece(file_manager, claims)
                    .await
                    .unwrap(),
                Some(0)
            );
        }
        assert!(matches!(
            PeerMessage::read_from(&mut mock_peer, 256).await.unwrap(),
            PeerMessage::Request { piece_index: 0, .. }
        ));
        let checkpoint_guard = lock_task_state_writes_for_test().await;
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        let (_stop, shutdown) = tokio::sync::watch::channel(false);

        let runner = session.run_with_shared_state(&shared, None, shutdown);
        let peer_and_probe = async {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), completed.recv())
                    .await
                    .expect("piece completion must reach the checkpoint boundary")
                    .unwrap(),
                0
            );
            let state = tokio::time::timeout(Duration::from_millis(100), shared.lock())
                .await
                .expect("checkpoint I/O must not hold the shared download state");
            assert_eq!(state.file_manager.verified_pieces, vec![true]);
            drop(state);
            drop(checkpoint_guard);
            loop {
                if PeerMessage::read_from(&mut mock_peer, 256).await.unwrap()
                    == (PeerMessage::Have { piece_index: 0 })
                {
                    break;
                }
            }
            drop(mock_peer);
        };

        let (result, ()) = tokio::join!(runner, peer_and_probe);
        assert_eq!(result.unwrap().downloaded_pieces, 1);
    }

    #[tokio::test]
    async fn shared_v2_state_is_unlocked_while_completed_piece_checkpoint_waits() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"v2 piece";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut file_manager = V2FileManager::new(
            V2FileItem::new(metainfo, [0x5a; 32], temp_dir.path().to_path_buf()).unwrap(),
        );
        file_manager
            .enable_persistence(temp_dir.path().join(".rbittorrent"))
            .await
            .unwrap();
        let checkpoint_path = temp_dir
            .path()
            .join(".rbittorrent")
            .join(format!("{}.v2.json", file_manager.file().id));
        let state = SharedV2DownloadState::new(file_manager);
        let mut completed = state.subscribe_completed_pieces();
        let shared = tokio::sync::Mutex::new(state);
        let (client, mut mock_peer) = tokio::io::duplex(1024);
        let mut session =
            PeerSession::new(client, PeerState::default(), 256, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        let checkpoint_guard = lock_v2_task_state_writes_for_test(&checkpoint_path)
            .await
            .unwrap();
        let (_stop, shutdown) = tokio::sync::watch::channel(false);

        let runner = session.run_with_shared_v2_state(&shared, shutdown, 0);
        let peer_and_probe = async {
            assert_eq!(
                PeerMessage::read_from(&mut mock_peer, 256).await.unwrap(),
                PeerMessage::Interested
            );
            PeerMessage::Unchoke.write_to(&mut mock_peer).await.unwrap();
            assert!(matches!(
                PeerMessage::read_from(&mut mock_peer, 256).await.unwrap(),
                PeerMessage::Request { piece_index: 0, .. }
            ));
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: piece.to_vec(),
            }
            .write_to(&mut mock_peer)
            .await
            .unwrap();

            let state = tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if let Ok(state) = shared.try_lock()
                        && state.file_manager.verified_pieces == [true]
                    {
                        break state;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("checkpoint I/O must not hold the shared v2 download state");
            drop(state);
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), completed.recv())
                    .await
                    .expect("endgame completion must be published before checkpoint I/O")
                    .unwrap(),
                0
            );
            drop(checkpoint_guard);
            assert_eq!(
                PeerMessage::read_from(&mut mock_peer, 256).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            drop(mock_peer);
        };

        let (result, ()) = tokio::join!(runner, peer_and_probe);
        assert_eq!(result.unwrap().downloaded_pieces, 1);
    }

    #[tokio::test]
    async fn session_admission_permit_is_released_only_when_session_drops() {
        let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let permit = std::sync::Arc::clone(&slots).acquire_owned().await.unwrap();
        let (stream, _peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(1));
        session.set_admission_permit(permit);

        assert_eq!(slots.available_permits(), 0);
        drop(session);
        assert_eq!(slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn peer_session_scheduler_runs_a_responsive_peer_while_another_is_silent() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file)));
        let (accepted_sender, accepted_receiver) = tokio::sync::mpsc::channel(2);
        let (silent_stream, silent_peer) = tokio::io::duplex(64);
        let silent_session = PeerSession::new(
            silent_stream,
            PeerState::default(),
            64,
            Duration::from_secs(1),
        );
        accepted_sender
            .send((
                "127.0.0.1:6001".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: REMOTE_PEER_ID,
                },
                silent_session,
            ))
            .await
            .unwrap();
        let (responsive_stream, mut responsive_peer) = tokio::io::duplex(64);
        let responsive_session = PeerSession::new(
            responsive_stream,
            PeerState::default(),
            64,
            Duration::from_secs(1),
        );
        accepted_sender
            .send((
                "127.0.0.1:6002".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: *b"-RB0001-REMOTE-PEER2",
                },
                responsive_session,
            ))
            .await
            .unwrap();
        drop(accepted_sender);

        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let (active_sessions, mut active_session_count) = tokio::sync::watch::channel(0);
        let scheduler = run_peer_sessions(
            accepted_receiver,
            std::sync::Arc::clone(&shared),
            2,
            active_sessions,
            None,
            None,
            None,
            shutdown,
        );
        let peers = async {
            active_session_count
                .wait_for(|count| *count == 2)
                .await
                .unwrap();
            PeerMessage::Interested
                .write_to(&mut responsive_peer)
                .await
                .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut responsive_peer, 64)
                    .await
                    .unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            let response = tokio::time::timeout(
                Duration::from_millis(50),
                PeerMessage::read_from(&mut responsive_peer, 64),
            )
            .await
            .expect("responsive peer must not wait for silent peer")
            .unwrap();
            assert_eq!(response, PeerMessage::Unchoke);
            drop(responsive_peer);
            drop(silent_peer);
        };

        let (results, ()) = tokio::join!(scheduler, peers);
        let results = results.unwrap();

        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|result| result.result.is_ok()));
        assert_eq!(*active_session_count.borrow(), 0);
    }

    #[tokio::test]
    async fn peer_session_scheduler_claims_the_rarest_piece_and_removes_disconnected_counts() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.metainfo.info.pieces = vec![
            Sha1::digest(b"aaaaa").into(),
            Sha1::digest(b"bbbbb").into(),
            Sha1::digest(b"ccccc").into(),
        ];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(15));
        file.total_size = 15;
        file.downloaded = 0;
        file.left = 15;
        file.status = FileDownloadStatus::Downloading;
        file.selected_pieces = vec![true; 3];
        file.finished_pieces = vec![false; 3];
        file.verified_pieces = vec![false; 3];
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file)));
        let (accepted_sender, accepted_receiver) = tokio::sync::mpsc::channel(2);

        let (first_stream, first_peer) = tokio::io::duplex(256);
        let mut first_session = PeerSession::new(
            first_stream,
            PeerState::default(),
            256,
            Duration::from_secs(1),
        );
        first_session.configure_piece_availability(3).unwrap();
        first_session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1010_0000])
            .unwrap();
        accepted_sender
            .send((
                "127.0.0.1:6001".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: REMOTE_PEER_ID,
                },
                first_session,
            ))
            .await
            .unwrap();

        let (second_stream, mut second_peer) = tokio::io::duplex(256);
        let mut second_session = PeerSession::new(
            second_stream,
            PeerState::default(),
            256,
            Duration::from_secs(1),
        );
        second_session.configure_piece_availability(3).unwrap();
        second_session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1110_0000])
            .unwrap();
        accepted_sender
            .send((
                "127.0.0.1:6002".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: *b"-RB0001-REMOTE-PEER2",
                },
                second_session,
            ))
            .await
            .unwrap();
        drop(accepted_sender);

        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let (active_sessions, _) = tokio::sync::watch::channel(0);
        let scheduler = run_peer_sessions(
            accepted_receiver,
            std::sync::Arc::clone(&shared),
            2,
            active_sessions,
            None,
            None,
            None,
            shutdown,
        );
        let peers = async {
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if shared.lock().await.piece_availability.counts() == [2, 1, 2] {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("both initial bitfields must be registered");
            PeerMessage::Have { piece_index: 1 }
                .write_to(&mut second_peer)
                .await
                .unwrap();
            PeerMessage::Have { piece_index: 1 }
                .write_to(&mut second_peer)
                .await
                .unwrap();
            PeerMessage::Unchoke
                .write_to(&mut second_peer)
                .await
                .unwrap();
            loop {
                if matches!(
                    PeerMessage::read_from(&mut second_peer, 256).await.unwrap(),
                    PeerMessage::Request { piece_index: 1, .. }
                ) {
                    break;
                }
            }
            drop(first_peer);
            drop(second_peer);
        };

        let (results, ()) = tokio::join!(scheduler, peers);
        assert_eq!(results.unwrap().len(), 2);
        assert_eq!(shared.lock().await.piece_availability.counts(), &[0, 0, 0]);
    }

    #[tokio::test]
    async fn endgame_duplicate_is_cancelled_after_the_first_valid_piece_wins() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.status = FileDownloadStatus::Downloading;
        file.downloaded = 0;
        file.left = 5;
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file)));
        let (accepted_sender, accepted_receiver) = tokio::sync::mpsc::channel(2);

        let (first_stream, mut first_peer) = tokio::io::duplex(256);
        let mut first_session = PeerSession::new(
            first_stream,
            PeerState::default(),
            256,
            Duration::from_secs(1),
        );
        first_session.configure_piece_availability(1).unwrap();
        first_session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        accepted_sender
            .send((
                "127.0.0.1:6101".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: REMOTE_PEER_ID,
                },
                first_session,
            ))
            .await
            .unwrap();

        let (second_stream, mut second_peer) = tokio::io::duplex(256);
        let mut second_session = PeerSession::new(
            second_stream,
            PeerState::default(),
            256,
            Duration::from_secs(1),
        );
        second_session.configure_piece_availability(1).unwrap();
        second_session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        accepted_sender
            .send((
                "127.0.0.1:6102".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: *b"-RB0001-REMOTE-PEER2",
                },
                second_session,
            ))
            .await
            .unwrap();
        drop(accepted_sender);

        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let (active_sessions, _) = tokio::sync::watch::channel(0);
        let scheduler = run_peer_sessions(
            accepted_receiver,
            std::sync::Arc::clone(&shared),
            2,
            active_sessions,
            None,
            None,
            None,
            shutdown,
        );
        let peers = async {
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if shared.lock().await.piece_availability.counts() == [2] {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("both peers must register availability");

            PeerMessage::Unchoke
                .write_to(&mut first_peer)
                .await
                .unwrap();
            loop {
                if matches!(
                    PeerMessage::read_from(&mut first_peer, 256).await.unwrap(),
                    PeerMessage::Request { piece_index: 0, .. }
                ) {
                    break;
                }
            }
            PeerMessage::Unchoke
                .write_to(&mut second_peer)
                .await
                .unwrap();
            loop {
                if matches!(
                    PeerMessage::read_from(&mut second_peer, 256).await.unwrap(),
                    PeerMessage::Request { piece_index: 0, .. }
                ) {
                    break;
                }
            }

            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: b"hello".to_vec(),
            }
            .write_to(&mut first_peer)
            .await
            .unwrap();
            loop {
                if PeerMessage::read_from(&mut first_peer, 256).await.unwrap()
                    == (PeerMessage::Have { piece_index: 0 })
                {
                    break;
                }
            }
            assert_eq!(
                PeerMessage::read_from(&mut second_peer, 256).await.unwrap(),
                PeerMessage::Cancel {
                    piece_index: 0,
                    begin: 0,
                    length: 5
                }
            );

            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: b"hello".to_vec(),
            }
            .write_to(&mut second_peer)
            .await
            .unwrap();
            loop {
                if PeerMessage::read_from(&mut second_peer, 256).await.unwrap()
                    == PeerMessage::NotInterested
                {
                    break;
                }
            }
            drop(first_peer);
            drop(second_peer);
        };

        let (results, ()) = tokio::join!(scheduler, peers);
        let results = results.unwrap();
        assert_eq!(
            results
                .iter()
                .filter_map(|result| result.result.as_ref().ok())
                .map(|stats| stats.downloaded_pieces)
                .sum::<u64>(),
            1
        );
        assert_eq!(
            results
                .iter()
                .find(|result| result.remote_address.port() == 6102)
                .unwrap()
                .result
                .as_ref()
                .unwrap()
                .received_messages,
            2
        );
        let shared = shared.lock().await;
        assert_eq!(shared.file_manager.downloaded, 5);
        assert_eq!(shared.file_manager.left, 0);
        assert_eq!(shared.claims.claim_count(0), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn peer_session_scheduler_announces_new_connection_to_existing_peer() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file)));
        let (accepted_sender, accepted_receiver) = tokio::sync::mpsc::channel(2);
        let (first_stream, mut first_peer) = tokio::io::duplex(4096);
        let first_address = "127.0.0.1:6001".parse().unwrap();
        accepted_sender
            .send((
                first_address,
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: REMOTE_PEER_ID,
                },
                PeerSession::new(
                    first_stream,
                    PeerState::default(),
                    4096,
                    Duration::from_secs(120),
                ),
            ))
            .await
            .unwrap();

        let (second_stream, mut second_peer) = tokio::io::duplex(4096);
        let second_address = "127.0.0.1:6002".parse().unwrap();
        accepted_sender
            .send((
                second_address,
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: *b"-RB0001-REMOTE-PEER2",
                },
                PeerSession::new(
                    second_stream,
                    PeerState::default(),
                    4096,
                    Duration::from_secs(120),
                ),
            ))
            .await
            .unwrap();
        drop(accepted_sender);

        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let (active_sessions, mut active_session_count) = tokio::sync::watch::channel(0);
        let scheduler = run_peer_sessions(
            accepted_receiver,
            shared,
            2,
            active_sessions,
            None,
            None,
            None,
            shutdown,
        );
        let peers = async {
            for (peer, listen_port) in [(&mut first_peer, 7001), (&mut second_peer, 7002)] {
                ExtendedHandshake {
                    extensions: BTreeMap::from([(b"ut_pex".to_vec(), 9)]),
                    metadata_size: None,
                }
                .encode_message_with_listen_port(Some(listen_port))
                .unwrap()
                .write_to(peer)
                .await
                .unwrap();
            }

            assert_eq!(
                PeerMessage::read_from(&mut first_peer, 4096).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            let message = tokio::time::timeout(
                Duration::from_secs(1),
                PeerMessage::read_from(&mut first_peer, 4096),
            )
            .await
            .unwrap()
            .unwrap();
            let pex = PexMessage::decode(&message, 9, true).unwrap();
            let second_pex_address: SocketAddr = "127.0.0.1:7002".parse().unwrap();
            assert_eq!(SocketAddr::V4(pex.added[0].address), second_pex_address);
            assert_ne!(SocketAddr::V4(pex.added[0].address), second_address);
            assert_eq!(pex.added[0].flags, 0);

            drop(second_peer);
            active_session_count
                .wait_for(|count| *count == 1)
                .await
                .unwrap();

            tokio::time::advance(Duration::from_secs(58)).await;
            tokio::task::yield_now().await;
            let early = tokio::time::timeout(
                Duration::ZERO,
                PeerMessage::read_from(&mut first_peer, 4096),
            )
            .await;
            assert!(early.is_err(), "unexpected early PEX frame: {early:?}");

            tokio::time::advance(Duration::from_secs(2)).await;
            tokio::task::yield_now().await;
            let message = PeerMessage::read_from(&mut first_peer, 4096).await.unwrap();
            let pex = PexMessage::decode(&message, 9, false).unwrap();
            assert_eq!(
                pex.dropped,
                vec![match second_pex_address {
                    SocketAddr::V4(address) => address,
                    SocketAddr::V6(_) => unreachable!(),
                }]
            );

            drop(first_peer);
        };

        let (results, ()) = tokio::join!(scheduler, peers);
        assert_eq!(results.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn peer_session_scheduler_rotates_optimistic_upload_slot_on_wire() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.status = FileDownloadStatus::Init;
        file.downloaded = 0;
        file.left = file.total_size;
        let mut state = SharedDownloadState::new(file);
        state.upload_slots = UploadSlotRegistry::new(1).unwrap();
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(state));
        let (accepted_sender, accepted_receiver) = tokio::sync::mpsc::channel(3);
        let mut peers = Vec::new();
        for (offset, peer_id) in [
            *b"-RB0001-UPLOAD-PEER1",
            *b"-RB0001-UPLOAD-PEER2",
            *b"-RB0001-UPLOAD-PEER3",
        ]
        .into_iter()
        .enumerate()
        {
            let (stream, peer) = tokio::io::duplex(128);
            accepted_sender
                .send((
                    SocketAddr::from(([127, 0, 0, 1], 6201 + u16::try_from(offset).unwrap())),
                    Handshake {
                        reserved: [0; 8],
                        info_hash: INFO_HASH,
                        peer_id,
                    },
                    PeerSession::new(stream, PeerState::default(), 128, Duration::from_secs(120)),
                ))
                .await
                .unwrap();
            peers.push(peer);
        }

        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let (active_sessions, mut active_session_count) = tokio::sync::watch::channel(0);
        let scheduler = run_peer_sessions(
            accepted_receiver,
            std::sync::Arc::clone(&shared),
            3,
            active_sessions,
            None,
            None,
            None,
            shutdown,
        );
        let peer_flow = async {
            for peer in &mut peers {
                PeerMessage::Interested.write_to(peer).await.unwrap();
            }
            active_session_count
                .wait_for(|count| *count == 3)
                .await
                .unwrap();

            assert_eq!(
                PeerMessage::read_from(&mut peers[0], 128).await.unwrap(),
                PeerMessage::Unchoke
            );
            assert_eq!(
                PeerMessage::read_from(&mut peers[1], 128).await.unwrap(),
                PeerMessage::Unchoke
            );
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if shared.lock().await.upload_slots.interested_count() == 3 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(
                tokio::time::timeout(Duration::ZERO, PeerMessage::read_from(&mut peers[2], 128),)
                    .await
                    .is_err()
            );

            for _ in 0..3 {
                shared.lock().await.upload_slots.tick();
                tokio::task::yield_now().await;
            }
            assert_eq!(
                shared.lock().await.upload_slots.selected_session_ids(),
                vec![0, 2]
            );
            assert_eq!(
                read_non_keepalive(&mut peers[1], 128, Duration::from_secs(1))
                    .await
                    .unwrap(),
                PeerMessage::Choke
            );
            assert_eq!(
                read_non_keepalive(&mut peers[2], 128, Duration::from_secs(1))
                    .await
                    .unwrap(),
                PeerMessage::Unchoke
            );
            stop.send_replace(true);
        };

        let (results, ()) = tokio::join!(scheduler, peer_flow);
        assert_eq!(results.unwrap().len(), 3);
        assert!(
            shared
                .lock()
                .await
                .upload_slots
                .selected_session_ids()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn completed_torrent_rotates_seeding_upload_slots_on_wire() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let mut state = SharedDownloadState::new(file);
        state.upload_slots = UploadSlotRegistry::new(1).unwrap();
        state.upload_slots.set_mode(UploadSlotMode::Seeding);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(state));
        let (accepted_sender, accepted_receiver) = tokio::sync::mpsc::channel(3);
        let mut peers = Vec::new();
        for (offset, peer_id) in [
            *b"-RB0001-SEED-PEER001",
            *b"-RB0001-SEED-PEER002",
            *b"-RB0001-SEED-PEER003",
        ]
        .into_iter()
        .enumerate()
        {
            let (stream, peer) = tokio::io::duplex(128);
            accepted_sender
                .send((
                    SocketAddr::from(([127, 0, 0, 1], 6301 + u16::try_from(offset).unwrap())),
                    Handshake {
                        reserved: [0; 8],
                        info_hash: INFO_HASH,
                        peer_id,
                    },
                    PeerSession::new(stream, PeerState::default(), 128, Duration::from_secs(120)),
                ))
                .await
                .unwrap();
            peers.push(peer);
        }

        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let (active_sessions, mut active_session_count) = tokio::sync::watch::channel(0);
        let scheduler = run_peer_sessions(
            accepted_receiver,
            std::sync::Arc::clone(&shared),
            3,
            active_sessions,
            None,
            None,
            None,
            shutdown,
        );
        let peer_flow = async {
            for peer in &mut peers {
                PeerMessage::Interested.write_to(peer).await.unwrap();
            }
            active_session_count
                .wait_for(|count| *count == 3)
                .await
                .unwrap();
            for peer in &mut peers {
                assert_eq!(
                    PeerMessage::read_from(peer, 128).await.unwrap(),
                    PeerMessage::Have { piece_index: 0 }
                );
            }
            assert_eq!(
                PeerMessage::read_from(&mut peers[0], 128).await.unwrap(),
                PeerMessage::Unchoke
            );
            assert_eq!(
                PeerMessage::read_from(&mut peers[1], 128).await.unwrap(),
                PeerMessage::Unchoke
            );
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if shared.lock().await.upload_slots.interested_count() == 3 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(
                tokio::time::timeout(Duration::ZERO, PeerMessage::read_from(&mut peers[2], 128),)
                    .await
                    .is_err()
            );

            for _ in 0..3 {
                shared.lock().await.upload_slots.tick();
                tokio::task::yield_now().await;
            }
            assert_eq!(
                shared.lock().await.upload_slots.selected_session_ids(),
                vec![1, 2]
            );
            assert_eq!(
                read_non_keepalive(&mut peers[0], 128, Duration::from_secs(1))
                    .await
                    .unwrap(),
                PeerMessage::Choke
            );
            assert_eq!(
                read_non_keepalive(&mut peers[2], 128, Duration::from_secs(1))
                    .await
                    .unwrap(),
                PeerMessage::Unchoke
            );
            drop(accepted_sender);
            stop.send_replace(true);
        };

        let (results, ()) = tokio::join!(scheduler, peer_flow);
        assert_eq!(results.unwrap().len(), 3);
        assert!(
            shared
                .lock()
                .await
                .upload_slots
                .selected_session_ids()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn peer_session_scheduler_waits_for_a_free_concurrency_slot() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file)));
        let (accepted_sender, accepted_receiver) = tokio::sync::mpsc::channel(2);
        let (first_stream, first_peer) = tokio::io::duplex(64);
        accepted_sender
            .send((
                "127.0.0.1:6001".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: REMOTE_PEER_ID,
                },
                PeerSession::new(
                    first_stream,
                    PeerState::default(),
                    64,
                    Duration::from_secs(1),
                ),
            ))
            .await
            .unwrap();
        let (second_stream, mut second_peer) = tokio::io::duplex(64);
        accepted_sender
            .send((
                "127.0.0.1:6002".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: *b"-RB0001-REMOTE-PEER2",
                },
                PeerSession::new(
                    second_stream,
                    PeerState::default(),
                    64,
                    Duration::from_secs(1),
                ),
            ))
            .await
            .unwrap();
        drop(accepted_sender);

        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let (active_sessions, _) = tokio::sync::watch::channel(0);
        let scheduler = run_peer_sessions(
            accepted_receiver,
            shared,
            1,
            active_sessions,
            None,
            None,
            None,
            shutdown,
        );
        let peers = async {
            PeerMessage::Interested
                .write_to(&mut second_peer)
                .await
                .unwrap();
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(20),
                    PeerMessage::read_from(&mut second_peer, 64),
                )
                .await
                .is_err()
            );
            drop(first_peer);
            assert_eq!(
                PeerMessage::read_from(&mut second_peer, 64).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
            assert_eq!(
                tokio::time::timeout(
                    Duration::from_millis(100),
                    PeerMessage::read_from(&mut second_peer, 64),
                )
                .await
                .unwrap()
                .unwrap(),
                PeerMessage::Unchoke
            );
            drop(second_peer);
        };

        let (results, ()) = tokio::join!(scheduler, peers);

        assert_eq!(results.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn peer_scheduler_reports_empty_downloads_but_not_seeding_as_failures() {
        for seeding in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let mut file = upload_file_item(directory.path(), seeding);
            if !seeding {
                file.left = 5;
                file.downloaded = 0;
                file.status = FileDownloadStatus::Downloading;
            }
            let shared =
                std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file)));
            let mut pool = crate::peer::durable_candidates::DurableCandidates::open(
                directory.path().join("queue.sqlite"),
                false,
                1,
            )
            .await
            .unwrap();
            let endpoint = PeerInfo {
                ip: "127.0.0.1".into(),
                port: 6881,
                peer_id: None,
            };
            let now = tokio::time::Instant::now();
            pool.insert_batch(vec![(endpoint.clone(), false, false)], now)
                .await
                .unwrap();
            pool.failed(&endpoint, now, Some(Duration::ZERO))
                .await
                .unwrap();
            let (_, lease) = pool.take_ready(now).await.unwrap().unwrap();
            pool.connected(&endpoint);
            let (stream, remote) = tokio::io::duplex(256);
            let mut session =
                PeerSession::new(stream, PeerState::default(), 256, Duration::from_secs(1));
            session.configure_piece_availability(1).unwrap();
            session.set_endpoint_lease(lease);
            drop(remote);
            let (sender, receiver) = tokio::sync::mpsc::channel(1);
            sender
                .send((
                    "127.0.0.1:6881".parse().unwrap(),
                    Handshake {
                        reserved: [0; 8],
                        info_hash: INFO_HASH,
                        peer_id: REMOTE_PEER_ID,
                    },
                    session,
                ))
                .await
                .unwrap();
            drop(sender);
            let (active, _) = tokio::sync::watch::channel(0);
            let (_stop, shutdown) = tokio::sync::watch::channel(false);
            let results =
                run_peer_sessions(receiver, shared, 1, active, None, None, None, shutdown)
                    .await
                    .unwrap();
            assert_eq!(results.len(), 1);
            let now = tokio::time::Instant::now();
            pool.reap(now).await.unwrap();
            let delay = if seeding { 30 } else { 60 };
            assert!(
                pool.take_ready(now + Duration::from_secs(delay - 1))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                pool.take_ready(now + Duration::from_secs(delay))
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[tokio::test]
    async fn peer_session_scheduler_rejects_zero_concurrency_limit() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file)));
        let (_sender, receiver) = tokio::sync::mpsc::channel::<(
            SocketAddr,
            Handshake,
            PeerSession<tokio::io::DuplexStream>,
        )>(1);

        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let (active_sessions, _) = tokio::sync::watch::channel(0);
        let error = run_peer_sessions(
            receiver,
            shared,
            0,
            active_sessions,
            None,
            None,
            None,
            shutdown,
        )
        .await
        .unwrap_err();

        assert_eq!(error, "peer session concurrency limit must be positive");
    }

    async fn assert_private_tracker_shutdown_race(
        change_generation: bool,
        close_shutdown: bool,
        cleanup_fails: bool,
    ) {
        let (generation, mut generation_updates) = tokio::sync::watch::channel(0_u64);
        let (stop, mut shutdown) = tokio::sync::watch::channel(false);
        if change_generation {
            generation.send_replace(1);
        } else {
            drop(generation);
        }
        if close_shutdown {
            drop(stop);
        } else {
            stop.send_replace(true);
        }
        // Both notifications are ready before selection. Deliberately select
        // generation first instead of relying on Tokio's randomized branch order.
        assert!(generation_updates.has_changed().unwrap_or(true));
        assert!(shutdown.has_changed().unwrap_or(true));
        let (graceful_stop, mut graceful_shutdown) = tokio::sync::watch::channel(false);
        let (entered, entered_cleanup) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let run = async move {
            graceful_shutdown.changed().await.unwrap();
            assert!(*graceful_shutdown.borrow());
            entered.send(()).unwrap();
            released.await.unwrap();
            if cleanup_fails {
                Err("checkpoint cleanup failed".to_string())
            } else {
                Ok(PeerSessionStats::default())
            }
        };
        let finish = async {
            tokio::select! {
                biased;
                changed = generation_updates.changed() => {
                    assert!(changed.is_err() || *generation_updates.borrow() == 1);
                    finish_private_tracker_session(&shutdown, &graceful_stop, run).await
                }
                _ = shutdown.changed() => panic!("generation branch must be selected first"),
            }
        };
        tokio::pin!(finish);
        tokio::select! {
            biased;
            result = &mut finish => panic!("returned before cleanup was released: {result:?}"),
            entered = entered_cleanup => entered.unwrap(),
        }
        release.send(()).unwrap();
        let result = finish.await;
        if cleanup_fails {
            assert_eq!(result.unwrap_err(), "checkpoint cleanup failed");
        } else {
            assert_eq!(result.unwrap(), PeerSessionStats::default());
        }
    }

    #[tokio::test]
    async fn private_tracker_shutdown_generation_close_awaits_cleanup() {
        assert_private_tracker_shutdown_race(false, false, false).await;
    }

    #[tokio::test]
    async fn private_tracker_shutdown_generation_change_awaits_cleanup() {
        assert_private_tracker_shutdown_race(true, false, false).await;
    }

    #[tokio::test]
    async fn private_tracker_shutdown_closed_sender_awaits_cleanup() {
        assert_private_tracker_shutdown_race(false, true, false).await;
    }

    #[tokio::test]
    async fn private_tracker_shutdown_preserves_cleanup_error() {
        assert_private_tracker_shutdown_race(false, false, true).await;
    }

    #[tokio::test]
    async fn private_tracker_generation_close_without_shutdown_is_failure() {
        let (generation, mut generation_updates) = tokio::sync::watch::channel(0_u64);
        drop(generation);
        assert!(generation_updates.changed().await.is_err());
        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let (graceful_stop, mut graceful_shutdown) = tokio::sync::watch::channel(false);
        let run = async move {
            graceful_shutdown.changed().await.unwrap();
            assert!(*graceful_shutdown.borrow());
            Ok(PeerSessionStats::default())
        };
        assert_eq!(
            finish_private_tracker_session(&shutdown, &graceful_stop, run)
                .await
                .unwrap_err(),
            "private tracker switched; closing peer session"
        );
    }

    #[tokio::test]
    async fn private_tracker_generation_change_before_shutdown_remains_failure() {
        let (generation, mut generation_updates) = tokio::sync::watch::channel(0_u64);
        generation.send_replace(1);
        generation_updates.changed().await.unwrap();
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let (graceful_stop, mut graceful_shutdown) = tokio::sync::watch::channel(false);
        let (entered, entered_cleanup) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let run = async move {
            graceful_shutdown.changed().await.unwrap();
            assert!(*graceful_shutdown.borrow());
            entered.send(()).unwrap();
            released.await.unwrap();
            Ok(PeerSessionStats::default())
        };
        let finish = finish_private_tracker_session(&shutdown, &graceful_stop, run);
        tokio::pin!(finish);
        tokio::select! {
            biased;
            result = &mut finish => panic!("returned before cleanup was released: {result:?}"),
            entered = entered_cleanup => entered.unwrap(),
        }
        stop.send_replace(true);
        release.send(()).unwrap();
        assert_eq!(
            finish.await.unwrap_err(),
            "private tracker switched; closing peer session"
        );
    }

    #[tokio::test]
    async fn private_tracker_generation_change_closes_existing_session() {
        let temp_dir = tempfile::tempdir().unwrap();
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(
            upload_file_item(temp_dir.path(), true),
        )));
        let (client, _peer) = tokio::io::duplex(128);
        let mut session =
            PeerSession::new(client, PeerState::default(), 128, Duration::from_secs(10));
        session.configure_piece_availability(1).unwrap();
        session
            .peer_piece_availability
            .as_mut()
            .unwrap()
            .apply_bitfield(&[0b1000_0000])
            .unwrap();
        let (accepted_sender, accepted_receiver) = tokio::sync::mpsc::channel(1);
        accepted_sender
            .send((
                "192.0.2.1:6881".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: REMOTE_PEER_ID,
                },
                session,
            ))
            .await
            .unwrap();
        drop(accepted_sender);
        let (generation, generation_updates) = tokio::sync::watch::channel(0_u64);
        let (active_sessions, mut active_count) = tokio::sync::watch::channel(0);
        let (_stop, shutdown) = tokio::sync::watch::channel(false);

        let scheduler = run_peer_sessions(
            accepted_receiver,
            std::sync::Arc::clone(&shared),
            1,
            active_sessions,
            None,
            None,
            Some(generation_updates),
            shutdown,
        );
        let switch = async {
            active_count.changed().await.unwrap();
            assert_eq!(*active_count.borrow(), 1);
            generation.send_replace(1);
        };
        let (result, ()) = tokio::join!(scheduler, switch);
        let sessions = result.unwrap();

        assert_eq!(sessions.len(), 1);
        assert_eq!(
            sessions[0].result.as_ref().unwrap_err(),
            "private tracker switched; closing peer session"
        );
        assert_eq!(shared.lock().await.piece_availability.counts(), &[0]);
    }

    #[tokio::test]
    async fn peer_session_scheduler_stops_a_silent_active_session() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file)));
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let (stream, _peer) = tokio::io::duplex(64);
        sender
            .send((
                "127.0.0.1:6001".parse().unwrap(),
                Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: REMOTE_PEER_ID,
                },
                PeerSession::new(stream, PeerState::default(), 64, Duration::from_secs(1)),
            ))
            .await
            .unwrap();
        let (stop, shutdown) = tokio::sync::watch::channel(false);

        let (active_sessions, _) = tokio::sync::watch::channel(0);
        let scheduler = run_peer_sessions(
            receiver,
            shared,
            1,
            active_sessions,
            None,
            None,
            None,
            shutdown,
        );
        let stopper = async {
            tokio::task::yield_now().await;
            stop.send(true).unwrap();
        };
        let (results, ()) = tokio::join!(scheduler, stopper);

        let results = results.unwrap();
        assert!(results.len() <= 1);
        assert!(results.iter().all(|result| result.result.is_ok()));
    }

    #[tokio::test]
    async fn inbound_peer_service_connects_accept_and_scheduler_lifecycles() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let temp_dir = tempfile::tempdir().unwrap();
        let file = upload_file_item(temp_dir.path(), true);
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let service = run_inbound_peer_service(
            &listener,
            INFO_HASH,
            LOCAL_PEER_ID,
            file,
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            2,
            Vec::new(),
            shutdown,
        );
        let peer = async {
            let mut stream = TcpStream::connect(address).await.unwrap();
            Handshake {
                reserved: [0; 8],
                info_hash: INFO_HASH,
                peer_id: REMOTE_PEER_ID,
            }
            .write_to(&mut stream)
            .await
            .unwrap();
            assert_eq!(
                Handshake::read_from(&mut stream).await.unwrap().peer_id,
                LOCAL_PEER_ID
            );
            assert!(matches!(
                PeerMessage::read_from(&mut stream, 64).await.unwrap(),
                PeerMessage::Bitfield { .. }
            ));
            PeerMessage::Interested.write_to(&mut stream).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut stream, 64).await.unwrap(),
                PeerMessage::Unchoke
            );
            stop.send(true).unwrap();
        };

        let (result, ()) = tokio::join!(service, peer);
        let result = result.unwrap();

        assert_eq!(result.accepted_count, 1);
        assert_eq!(result.sessions.len(), 1);
        assert_eq!(result.sessions[0].remote_peer_id, REMOTE_PEER_ID);
        assert!(result.sessions[0].result.is_ok());
    }

    #[tokio::test]
    async fn peer_session_starts_next_available_piece_after_persisting() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.metainfo.info.pieces =
            vec![Sha1::digest(b"hello").into(), Sha1::digest(b"xyz").into()];
        file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(8));
        file.status = FileDownloadStatus::Downloading;
        file.total_size = 8;
        file.downloaded = 0;
        file.left = 8;
        file.selected_pieces = vec![true, true];
        file.finished_pieces = vec![false, false];
        file.verified_pieces = vec![false, false];
        let (client, mut mock_peer) = tokio::io::duplex(256);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        session.configure_piece_availability(2).unwrap();
        PeerMessage::Bitfield {
            bytes: vec![0b1100_0000],
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert_eq!(
            session.start_next_unfinished_piece(&file).await.unwrap(),
            Some(0)
        );
        assert!(matches!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Request { piece_index: 0, .. }
        ));
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        let (_message, downloaded, _uploaded) = session.process_next(&mut file).await.unwrap();

        assert!(downloaded);
        assert_eq!(file.finished_pieces, vec![true, false]);
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Have { piece_index: 0 }
        );
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Interested
        );
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Request {
                piece_index: 1,
                begin: 0,
                length: 3,
            }
        );
    }

    #[tokio::test]
    async fn peer_session_resends_only_missing_requests_after_unchoke() {
        let mut piece = vec![0x41; crate::peer::block::BLOCK_LENGTH as usize];
        piece.extend_from_slice(b"end");
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.metainfo.info.piece_length = i64::try_from(piece.len()).unwrap();
        file.metainfo.info.pieces = vec![Sha1::digest(&piece).into()];
        file.metainfo.info.file_info =
            MetainfoFile::File(MetainfoFileInfo::new(piece.len() as u64));
        file.total_size = piece.len() as u64;
        file.left = piece.len() as u64;
        let plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
        let (client, mut mock_peer) = tokio::io::duplex(64 * 1024);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64 * 1024, Duration::from_secs(1));
        session.start_piece_download(plan).await.unwrap();
        let first_request = PeerMessage::read_from(&mut mock_peer, 64 * 1024)
            .await
            .unwrap();
        let second_request = PeerMessage::read_from(&mut mock_peer, 64 * 1024)
            .await
            .unwrap();
        assert!(matches!(
            first_request,
            PeerMessage::Request { begin: 0, .. }
        ));
        assert!(matches!(
            second_request,
            PeerMessage::Request {
                begin: crate::peer::block::BLOCK_LENGTH,
                ..
            }
        ));
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: vec![0x41; crate::peer::block::BLOCK_LENGTH as usize],
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.process_next(&mut file).await.unwrap();

        PeerMessage::Choke.write_to(&mut mock_peer).await.unwrap();
        session.process_next(&mut file).await.unwrap();
        assert!(session.state.peer_choking);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(1),
                PeerMessage::read_from(&mut mock_peer, 64 * 1024),
            )
            .await
            .is_err()
        );

        PeerMessage::Unchoke.write_to(&mut mock_peer).await.unwrap();
        session.process_next(&mut file).await.unwrap();

        assert!(!session.state.peer_choking);
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64 * 1024)
                .await
                .unwrap(),
            second_request
        );
        assert_eq!(session.snub_tracker.outstanding_requests(), 1);
    }

    #[tokio::test]
    async fn peer_supply_feedback_requires_requested_valid_blocks() {
        for (wrong_index, corrupt, neutral, expected_delay) in [
            (true, false, false, 60),
            (false, false, false, 30),
            (false, true, false, 60),
            (true, false, true, 30),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let manager = std::sync::Arc::new(RuntimeDataManager::new(
                directory.path().join("files.json").to_string_lossy().into(),
            ));
            let mut pool = crate::peer::durable_candidates::DurableCandidates::open(
                directory.path().join("queue.sqlite"),
                false,
                1,
            )
            .await
            .unwrap();
            let endpoint = PeerInfo {
                ip: "127.0.0.1".into(),
                port: 6881,
                peer_id: None,
            };
            let now = tokio::time::Instant::now();
            pool.insert_batch(vec![(endpoint.clone(), false, false)], now)
                .await
                .unwrap();
            pool.failed(&endpoint, now, Some(Duration::ZERO))
                .await
                .unwrap();
            let (_, lease) = pool.take_ready(now).await.unwrap().unwrap();
            pool.connected(&endpoint);
            let bytes = vec![0x41; crate::peer::block::BLOCK_LENGTH as usize + 1];
            let info = MetainfoContent {
                name: "supply.bin".into(),
                piece_length: bytes.len() as i64,
                pieces: vec![Sha1::digest(&bytes).into()],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(bytes.len() as u64)),
            };
            let (client, mut remote) = tokio::io::duplex(64 * 1024);
            let mut session = PeerSession::new(
                client,
                PeerState {
                    peer_choking: false,
                    ..PeerState::default()
                },
                64 * 1024,
                Duration::from_secs(1),
            );
            session.set_endpoint_lease(lease);
            session.set_supply_cache(manager.clone(), [4; 20], endpoint);
            session
                .start_piece_download(PieceDownloadPlan::from_metainfo(&info, 0).unwrap())
                .await
                .unwrap();
            for _ in 0..2 {
                PeerMessage::read_from(&mut remote, 64 * 1024)
                    .await
                    .unwrap();
            }
            PeerMessage::Piece {
                piece_index: u32::from(wrong_index),
                begin: 0,
                block: bytes[..bytes.len() - 1].to_vec(),
            }
            .write_to(&mut remote)
            .await
            .unwrap();
            session.receive_next().await.unwrap();
            if corrupt {
                PeerMessage::Piece {
                    piece_index: 0,
                    begin: (bytes.len() - 1) as u32,
                    block: vec![0x42],
                }
                .write_to(&mut remote)
                .await
                .unwrap();
                assert!(session.receive_next().await.is_err());
            }
            // Partial and bad pieces must never be promoted in the disk cache.
            assert!(manager.load_peers([4; 20]).await.unwrap().is_empty());
            session.finish_peer_attempt(neutral).await.unwrap();
            drop(session);
            let now = tokio::time::Instant::now();
            pool.reap(now).await.unwrap();
            assert!(
                pool.take_ready(now + Duration::from_secs(expected_delay - 1))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                pool.take_ready(now + Duration::from_secs(expected_delay))
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[tokio::test]
    async fn peer_session_snubbing_tracks_only_new_piece_blocks_and_recovers_on_progress() {
        let mut piece = vec![0x41; crate::peer::block::BLOCK_LENGTH as usize];
        piece.extend_from_slice(b"end");
        let info = MetainfoContent {
            name: "snub.bin".to_string(),
            piece_length: i64::try_from(piece.len()).unwrap(),
            pieces: vec![Sha1::digest(&piece).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(piece.len() as u64)),
        };
        let plan = PieceDownloadPlan::from_metainfo(&info, 0).unwrap();
        let (client, mut mock_peer) = tokio::io::duplex(64 * 1024);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64 * 1024, Duration::from_secs(1));
        let requested_at = tokio::time::Instant::now();
        session.start_piece_download(plan).await.unwrap();
        for _ in 0..2 {
            assert!(matches!(
                PeerMessage::read_from(&mut mock_peer, 64 * 1024)
                    .await
                    .unwrap(),
                PeerMessage::Request { .. }
            ));
        }
        assert_eq!(session.snub_tracker.outstanding_requests(), 2);
        assert!(session.is_snubbed_at(requested_at + Duration::from_secs(61)));

        PeerMessage::Piece {
            piece_index: 1,
            begin: 0,
            block: vec![0x41; crate::peer::block::BLOCK_LENGTH as usize],
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert!(!session.accepted_piece_block);
        assert_eq!(session.snub_tracker.outstanding_requests(), 2);

        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: vec![0x41; crate::peer::block::BLOCK_LENGTH as usize],
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert!(session.accepted_piece_block);
        assert_eq!(session.snub_tracker.outstanding_requests(), 1);
        assert!(!session.is_snubbed_at(tokio::time::Instant::now()));

        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: vec![0x41; crate::peer::block::BLOCK_LENGTH as usize],
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();
        session.receive_next().await.unwrap();
        assert!(!session.accepted_piece_block);
        assert_eq!(session.snub_tracker.outstanding_requests(), 1);
    }

    #[tokio::test]
    async fn peer_session_starts_available_piece_when_idle_peer_unchokes() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        PeerMessage::Have { piece_index: 0 }
            .write_to(&mut mock_peer)
            .await
            .unwrap();
        session.receive_next().await.unwrap();
        PeerMessage::Unchoke.write_to(&mut mock_peer).await.unwrap();

        session.process_next(&mut file).await.unwrap();

        assert!(!session.state.peer_choking);
        assert_eq!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Interested
        );
        assert!(matches!(
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
            PeerMessage::Request { piece_index: 0, .. }
        ));
    }

    #[tokio::test]
    async fn peer_session_keeps_completed_piece_when_persisting_fails() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.dir_path = None;
        file.status = FileDownloadStatus::Downloading;
        file.downloaded = 0;
        file.left = 5;
        let plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        session.start_piece_download(plan).await.unwrap();
        PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"hello".to_vec(),
        }
        .write_to(&mut mock_peer)
        .await
        .unwrap();

        let error = session.process_next(&mut file).await.unwrap_err();

        assert_eq!(error.to_string(), "dir path is none");
        assert_eq!(session.take_completed_piece(), Some(b"hello".to_vec()));
        assert_eq!(file.finished_pieces, vec![false]);
        assert_eq!(file.verified_pieces, vec![false]);
        assert_eq!(file.downloaded, 0);
        assert_eq!(file.left, 5);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(1),
                PeerMessage::read_from(&mut mock_peer, 64),
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn peer_session_run_returns_stats_after_peer_disconnects() {
        let temp_dir = tempfile::tempdir().unwrap();
        tokio::fs::write(temp_dir.path().join("upload.bin"), b"hello")
            .await
            .unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let state = PeerState {
            am_choking: false,
            ..PeerState::default()
        };
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));

        let peer = async move {
            PeerMessage::Interested
                .write_to(&mut mock_peer)
                .await
                .unwrap();
            PeerMessage::Request {
                piece_index: 0,
                begin: 1,
                length: 3,
            }
            .write_to(&mut mock_peer)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
                PeerMessage::Piece {
                    piece_index: 0,
                    begin: 1,
                    block: b"ell".to_vec(),
                }
            );
        };
        let run = session.run(&mut file);

        let (stats, ()) = tokio::join!(run, peer);

        assert_eq!(
            stats.unwrap(),
            PeerSessionStats {
                received_messages: 2,
                downloaded_pieces: 0,
                uploaded_blocks: 1,
            }
        );
        assert!(session.state.peer_interested);
        assert_eq!(file.uploaded, 3);
    }

    #[tokio::test]
    async fn peer_session_run_counts_persisted_download_pieces() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), false);
        file.status = FileDownloadStatus::Downloading;
        file.downloaded = 0;
        file.left = 5;
        let plan = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
        let (client, mut mock_peer) = tokio::io::duplex(128);
        let state = PeerState {
            peer_choking: false,
            ..PeerState::default()
        };
        let mut session = PeerSession::new(client, state, 64, Duration::from_secs(1));
        session.configure_piece_availability(1).unwrap();
        session.start_piece_download(plan).await.unwrap();

        let peer = async move {
            PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();
            PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: b"hello".to_vec(),
            }
            .write_to(&mut mock_peer)
            .await
            .unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
                PeerMessage::Have { piece_index: 0 }
            );
        };
        let run = session.run(&mut file);

        let (stats, ()) = tokio::join!(run, peer);

        assert_eq!(
            stats.unwrap(),
            PeerSessionStats {
                received_messages: 1,
                downloaded_pieces: 1,
                uploaded_blocks: 0,
            }
        );
        assert_eq!(file.downloaded, 5);
        assert_eq!(file.left, 0);
        assert_eq!(file.status, FileDownloadStatus::Completed);
    }

    #[tokio::test]
    async fn peer_session_probes_once_with_keepalive_before_idle_timeout() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_millis(20));

        let exchange = async {
            let receive = session.receive_next();
            let peer = async {
                assert_eq!(
                    PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
                    PeerMessage::KeepAlive
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            let (error, ()) = tokio::join!(async { receive.await.unwrap_err() }, peer);
            error
        };
        let error = tokio::time::timeout(Duration::from_millis(200), exchange)
            .await
            .expect("idle probe and second timeout must complete");

        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert_eq!(error.to_string(), "peer message timed out");
    }

    #[tokio::test]
    async fn peer_session_continues_after_idle_probe_gets_a_response() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_millis(20));

        let exchange = async {
            let receive = session.receive_next();
            let peer = async {
                assert_eq!(
                    PeerMessage::read_from(&mut mock_peer, 64).await.unwrap(),
                    PeerMessage::KeepAlive
                );
                PeerMessage::KeepAlive
                    .write_to(&mut mock_peer)
                    .await
                    .unwrap();
                PeerMessage::Unchoke.write_to(&mut mock_peer).await.unwrap();
            };
            let (message, ()) = tokio::join!(receive, peer);
            message.unwrap()
        };
        let message = tokio::time::timeout(Duration::from_millis(200), exchange)
            .await
            .expect("peer response after idle probe must resume the session");

        assert_eq!(message, PeerMessage::Unchoke);
    }

    #[tokio::test]
    async fn peer_session_does_not_insert_keepalive_into_partial_frame() {
        let (client, mut mock_peer) = tokio::io::duplex(64);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_millis(20));
        mock_peer.write_all(&[0, 0]).await.unwrap();

        let error = session.receive_next().await.unwrap_err();

        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert!(
            tokio::time::timeout(
                Duration::from_millis(20),
                PeerMessage::read_from(&mut mock_peer, 64),
            )
            .await
            .is_err(),
            "partial frame timeout must not write a keepalive"
        );
    }

    #[tokio::test]
    async fn peer_session_run_propagates_message_timeout() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let (client, _mock_peer) = tokio::io::duplex(128);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_millis(1));

        let error = session.run(&mut file).await.unwrap_err();

        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert_eq!(error.to_string(), "peer message timed out");
    }

    #[tokio::test]
    async fn peer_session_run_rejects_truncated_message_frame() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = upload_file_item(temp_dir.path(), true);
        let (client, mut mock_peer) = tokio::io::duplex(4);
        let mut session =
            PeerSession::new(client, PeerState::default(), 64, Duration::from_secs(1));
        mock_peer.write_all(&[0, 0]).await.unwrap();
        drop(mock_peer);

        let error = session.run(&mut file).await.unwrap_err();

        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
        assert!(error.to_string().contains("buffered_bytes=2"));
        assert!(error.to_string().contains("declared_length=None"));
    }

    #[tokio::test]
    async fn peer_session_truncated_piece_reports_lengths_without_payload() {
        let (client, mut peer) = tokio::io::duplex(16397);
        let mut session =
            PeerSession::new(client, PeerState::default(), 32768, Duration::from_secs(1));
        let mut frame = vec![0x61; 10573];
        frame[..4].copy_from_slice(&16393u32.to_be_bytes());
        frame[4] = 7;
        peer.write_all(&frame).await.unwrap();
        drop(peer);
        let error = session.receive_next().await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
        let message = error.to_string();
        assert!(message.contains("buffered_bytes=10573"));
        assert!(message.contains("declared_length=Some(16393)"));
        assert!(message.contains("message_id=Some(7)"));
        assert!(!message.contains("aaaa"));
    }

    #[tokio::test]
    async fn inventory_new_inbound_connections_sample_current_verified_pieces() {
        for routed_mode in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let shared = std::sync::Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(
                upload_file_item(directory.path(), false),
            )));
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let address = listener.local_addr().unwrap();
            let (routed_sender, mut routed) = tokio::sync::mpsc::channel(2);
            let (accepted_sender, mut accepted) = tokio::sync::mpsc::channel(2);
            let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(2));
            let (stop, shutdown) = tokio::sync::watch::channel(false);
            let server_shared = shared.clone();
            let server = tokio::spawn(async move {
                if routed_mode {
                    accept_routed_peer_sessions_until_shutdown(
                        &mut routed,
                        INFO_HASH,
                        LOCAL_PEER_ID,
                        None,
                        address.port(),
                        None,
                        false,
                        false,
                        server_shared.as_ref(),
                        1024,
                        Duration::from_secs(2),
                        accepted_sender,
                        slots,
                        None,
                        shutdown,
                    )
                    .await
                    .unwrap()
                } else {
                    accept_peer_sessions_until_shutdown(
                        &listener,
                        INFO_HASH,
                        LOCAL_PEER_ID,
                        None,
                        None,
                        false,
                        false,
                        server_shared.as_ref(),
                        1024,
                        Duration::from_secs(2),
                        Duration::from_secs(2),
                        accepted_sender,
                        slots,
                        None,
                        shutdown,
                    )
                    .await
                    .unwrap()
                }
            });
            for complete in [false, true] {
                shared.lock().await.file_manager.verified_pieces[0] = complete;
                let mut handshake = Handshake {
                    reserved: [0; 8],
                    info_hash: INFO_HASH,
                    peer_id: REMOTE_PEER_ID,
                };
                handshake.enable_fast_extension();
                // Routed streams already have the peer handshake consumed by the shared router.
                let mut peer = if routed_mode {
                    let route_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
                    let client = TcpStream::connect(route_listener.local_addr().unwrap())
                        .await
                        .unwrap();
                    let (stream, remote_address) = route_listener.accept().await.unwrap();
                    routed_sender
                        .send(RoutedInboundPeer {
                            stream: stream.into(),
                            remote_address,
                            handshake,
                        })
                        .await
                        .unwrap();
                    client
                } else {
                    let mut client = TcpStream::connect(address).await.unwrap();
                    handshake.write_to(&mut client).await.unwrap();
                    client
                };
                Handshake::read_from(&mut peer).await.unwrap();
                assert_eq!(
                    PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
                    if complete {
                        PeerMessage::HaveAll
                    } else {
                        PeerMessage::HaveNone
                    }
                );
                let (_, _, session) = accepted.recv().await.unwrap();
                assert_eq!(session.announced_pieces, vec![complete]);
                drop(session);
            }
            stop.send_replace(true);
            assert_eq!(server.await.unwrap(), 2);
        }
    }

    #[tokio::test]
    async fn inventory_existing_peer_catches_up_and_uploads_after_external_completion() {
        for completed_before_start in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            std::fs::write(directory.path().join("upload.bin"), b"hello").unwrap();
            let shared = tokio::sync::Mutex::new(SharedDownloadState::new(upload_file_item(
                directory.path(),
                completed_before_start,
            )));
            let (stream, mut peer) = tokio::io::duplex(1024);
            let mut session =
                PeerSession::new(stream, PeerState::default(), 1024, Duration::from_secs(2));
            session.configure_piece_availability(1).unwrap();
            session.announced_pieces = vec![false]; // Handshake advertised an empty inventory.
            let (stop, shutdown) = tokio::sync::watch::channel(false);
            let remote = async {
                if !completed_before_start {
                    loop {
                        if shared.lock().await.completed_pieces.receiver_count() > 0 {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                    let mut state = shared.lock().await;
                    state.file_manager.verified_pieces[0] = true;
                    state.file_manager.finished_pieces[0] = true;
                    // Overflow the bounded broadcast; a lagged receiver must reconcile inventory.
                    for _ in 0..4096 {
                        let _ = state.completed_pieces.send(0);
                    }
                }
                assert_eq!(
                    PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
                    PeerMessage::Have { piece_index: 0 }
                );
                PeerMessage::Interested.write_to(&mut peer).await.unwrap();
                // No duplicate Have may precede the upload response.
                assert_eq!(
                    PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
                    PeerMessage::Unchoke
                );
                PeerMessage::Request {
                    piece_index: 0,
                    begin: 0,
                    length: 5,
                }
                .write_to(&mut peer)
                .await
                .unwrap();
                assert_eq!(
                    PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
                    PeerMessage::Piece {
                        piece_index: 0,
                        begin: 0,
                        block: b"hello".to_vec()
                    }
                );
                stop.send_replace(true);
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(
                    session.run_with_shared_state(&shared, None, shutdown),
                    remote
                )
            })
            .await
            .unwrap();
            assert_eq!(result.unwrap().uploaded_blocks, 1);
        }
    }

    #[tokio::test]
    async fn inventory_v2_existing_peer_receives_external_have() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = v2_upload_fixture(directory.path()).await;
        file.verified_pieces.fill(false);
        let shared = tokio::sync::Mutex::new(SharedV2DownloadState::new(V2FileManager::new(file)));
        let (stream, mut peer) = tokio::io::duplex(1024);
        let mut session =
            PeerSession::new(stream, PeerState::default(), 1024, Duration::from_secs(2));
        session.configure_piece_availability(2).unwrap();
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let remote = async {
            loop {
                if shared.lock().await.completed_pieces.receiver_count() > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
            {
                let mut state = shared.lock().await;
                state.file_manager.verified_pieces[1] = true;
                state.publish_completed_piece(1);
            }
            assert_eq!(
                PeerMessage::read_from(&mut peer, 1024).await.unwrap(),
                PeerMessage::Have { piece_index: 1 }
            );
            stop.send_replace(true);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                session.run_with_shared_v2_state(&shared, shutdown, 0),
                remote
            )
        })
        .await
        .unwrap();
        result.unwrap();
    }

    fn upload_file_item(path: &std::path::Path, verified: bool) -> FileItem {
        FileItem {
            id: "upload".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "upload.bin".to_string(),
                    piece_length: 5,
                    pieces: vec![Sha1::digest(b"hello").into()],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(path.to_string_lossy().into_owned()),
            status: FileDownloadStatus::Completed,
            total_size: 5,
            downloaded: 5,
            uploaded: 0,
            left: 0,
            selected_pieces: vec![true],
            finished_pieces: vec![verified],
            verified_pieces: vec![verified],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        }
    }
}
