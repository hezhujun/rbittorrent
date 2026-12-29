use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::future::Future;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{
    SinkExt,
    stream::{FuturesUnordered, StreamExt},
};
use reqwest::Client;
use tokio::sync::Mutex as AsyncMutex;
use url::Url;
use urlencoding;

use crate::bencode::BencodeValue;
use crate::bittorrent_value::BittorrentValue;
use crate::tracker::local_discovery::{HickoryLocalTrackerResolver, discover_local_trackers};
pub use crate::tracker::redaction::{redact_tracker_error_text, redact_tracker_url};
use crate::tracker::registry::TrackerRegistry;
use crate::tracker::request_param::{
    TrackerAnnouncementEvent, TrackerRequestParam, TrackerTransferStats,
};
use crate::tracker::response::{TrackerResponse, TrackerResponseSuccessInfo};
use crate::tracker::udp::{
    DefaultUdpTrackerClient, SourceBoundUdpTrackerClients, SourceBoundUdpTrackerResult,
};

const HTTP_TRACKER_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_TRACKER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_TRACKER_TOTAL_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_TRACKER_RESPONSE_BYTES: usize = 256 * 1024;
const UDP_TRACKER_TOTAL_TIMEOUT: Duration = Duration::from_secs(30);
const MAGNET_TRACKER_ENDPOINT_BUDGET: Duration = Duration::from_secs(3);
const MAGNET_TRACKER_MAX_IN_FLIGHT: usize = 16;
const MAGNET_TRACKER_ROUND_BUDGET: Duration = Duration::from_secs(20);
const WEBTORRENT_SESSION_QUEUE: usize = 20;
const WEBTORRENT_TRACKER_TIMEOUT: Duration = Duration::from_secs(15);
#[cfg(not(test))]
const WEBTORRENT_OFFERS_PER_ANNOUNCE: usize = crate::tracker::webtorrent::DEFAULT_NUMWANT;
#[cfg(test)]
const WEBTORRENT_OFFERS_PER_ANNOUNCE: usize = 1;

/// Why a public candidate round stopped delivering peer batches.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PublicTrackerPeerDelivery {
    Complete,
    Deadline,
    Shutdown,
    ReceiverClosed,
}

/// The aggregate retains every observed usable candidate, including an unsent tail.
/// `delivered_peers` is exactly the prefix already accepted by the batch channel.
#[derive(Debug)]
pub struct PublicTrackerPeerRound {
    pub response: Option<(String, TrackerResponse)>,
    pub delivered_peers: usize,
    pub delivery: PublicTrackerPeerDelivery,
}

struct PublicTrackerPeerSink<'a> {
    peers: &'a tokio::sync::mpsc::Sender<Vec<crate::tracker::response::PeerInfo>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
}

async fn public_peer_shutdown(shutdown: &mut tokio::sync::watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() || shutdown.changed().await.is_err() {
            return;
        }
    }
}

pub struct NegotiatedWebTorrentPeer {
    pub peer_id: [u8; 20],
    pub transport: crate::peer::transport::PeerTransport,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TrackerProtocol {
    Http,
    Udp,
    WebSocket,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrackerAttemptFailure {
    Deferred,
    Failed,
}

enum TrackerCandidateFailure {
    Rejected(String),
    Request(String),
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TrackerTelemetrySource {
    Torrent,
    Public,
    Tex,
    Local,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TrackerTelemetryStatus {
    NotContacted,
    Updating,
    Working,
    Empty,
    CoolingDown,
    Rejected,
    Failed,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct TrackerTelemetryEntry {
    pub url: String,
    pub source: TrackerTelemetrySource,
    pub tier: Option<usize>,
    pub status: TrackerTelemetryStatus,
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    pub downloaded: Option<u32>,
    pub returned_peers: Option<usize>,
    pub next_announce_at: Option<u64>,
    pub message: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct DiscoveryTelemetryEntry {
    pub status: Option<&'static str>,
    pub returned: Option<usize>,
    pub observations: u64,
    pub verified: u64,
    pub observed_at: Option<u64>,
    generation: u64,
}

pub struct DiscoveryAttempt {
    telemetry: TrackerTelemetry,
    source: &'static str,
    generation: u64,
    completed: bool,
}

impl DiscoveryAttempt {
    pub fn finish(mut self, returned: Option<usize>) {
        self.telemetry.update_discovery(self.source, |entry| {
            if entry.generation == self.generation {
                entry.status = Some(match returned {
                    Some(0) => "empty",
                    Some(_) => "working",
                    None => "failed",
                });
                entry.returned = returned;
                entry.observations = entry
                    .observations
                    .saturating_add(returned.unwrap_or(0) as u64);
                entry.observed_at = Some(discovery_timestamp());
            }
        });
        self.completed = true;
    }
}

impl Drop for DiscoveryAttempt {
    fn drop(&mut self) {
        if !self.completed {
            self.telemetry.update_discovery(self.source, |entry| {
                if entry.generation == self.generation {
                    entry.status = Some("enabled");
                }
            });
        }
    }
}

fn discovery_timestamp() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Clone, Default)]
pub struct TrackerTelemetry {
    entries: Arc<std::sync::Mutex<std::collections::BTreeMap<String, TrackerTelemetryEntry>>>,
    discovery: Arc<std::sync::Mutex<std::collections::BTreeMap<&'static str, bool>>>,
    attempts: Arc<std::sync::Mutex<HashMap<String, Arc<()>>>>,
    discovery_results:
        Arc<std::sync::Mutex<std::collections::BTreeMap<&'static str, DiscoveryTelemetryEntry>>>,
}

struct TrackerAttemptGuard {
    telemetry: TrackerTelemetry,
    tracker: String,
    previous: TrackerTelemetryStatus,
    token: Arc<()>,
}

impl Drop for TrackerAttemptGuard {
    fn drop(&mut self) {
        let mut attempts = self
            .telemetry
            .attempts
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if !attempts
            .get(&self.tracker)
            .is_some_and(|token| Arc::ptr_eq(token, &self.token))
        {
            return;
        }
        attempts.remove(&self.tracker);
        self.telemetry.update(&self.tracker, |entry| {
            if entry.status == TrackerTelemetryStatus::Updating {
                entry.status = self.previous;
                entry.message =
                    Some("Tracker request cancelled or round budget expired".to_owned());
            }
        });
    }
}

impl TrackerTelemetry {
    fn update_discovery(
        &self,
        source: &'static str,
        update: impl FnOnce(&mut DiscoveryTelemetryEntry),
    ) {
        if !matches!(source, "dht" | "pex" | "lsd" | "tex") {
            return;
        }
        let mut results = self
            .discovery_results
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        update(results.entry(source).or_default());
    }

    pub fn begin_discovery(&self, source: &'static str) -> DiscoveryAttempt {
        let mut generation = 0;
        self.update_discovery(source, |entry| {
            entry.generation = entry.generation.wrapping_add(1);
            generation = entry.generation;
            entry.status = Some("updating");
        });
        DiscoveryAttempt {
            telemetry: self.clone(),
            source,
            generation,
            completed: false,
        }
    }

    pub fn record_discovery(&self, source: &'static str, returned: usize) {
        self.begin_discovery(source).finish(Some(returned));
    }

    pub fn record_verified_tex(&self) {
        self.update_discovery("tex", |entry| {
            entry.verified = entry.verified.saturating_add(1)
        });
    }

    pub fn discovery_result(&self, source: &'static str) -> DiscoveryTelemetryEntry {
        self.discovery_results
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(source)
            .cloned()
            .unwrap_or_default()
    }

    pub fn configure(&self, tiers: &[Vec<String>], public_trackers: &HashSet<String>) {
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        for (tier, trackers) in tiers.iter().enumerate() {
            for tracker in trackers {
                let source = if public_trackers.contains(tracker) {
                    TrackerTelemetrySource::Public
                } else {
                    TrackerTelemetrySource::Torrent
                };
                let entry =
                    entries
                        .entry(tracker.clone())
                        .or_insert_with(|| TrackerTelemetryEntry {
                            url: tracker.clone(),
                            source,
                            tier: Some(tier),
                            status: TrackerTelemetryStatus::NotContacted,
                            seeders: None,
                            leechers: None,
                            downloaded: None,
                            returned_peers: None,
                            next_announce_at: None,
                            message: None,
                        });
                entry.source = source;
                entry.tier = Some(tier);
            }
        }
    }

    pub fn snapshot(&self) -> Vec<TrackerTelemetryEntry> {
        self.entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect()
    }

    pub fn set_source(&self, tracker: &str, source: TrackerTelemetrySource) {
        self.update(tracker, |entry| entry.source = source);
    }

    pub fn configure_discovery(&self, dht: bool, pex: bool, lsd: bool, tex: bool) {
        *self.discovery.lock().unwrap_or_else(|p| p.into_inner()) =
            std::collections::BTreeMap::from([
                ("dht", dht),
                ("pex", pex),
                ("lsd", lsd),
                ("tex", tex),
            ]);
    }

    pub fn discovery_snapshot(&self) -> Vec<(&'static str, bool)> {
        self.discovery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(source, enabled)| (*source, *enabled))
            .collect()
    }

    fn update(&self, tracker: &str, update: impl FnOnce(&mut TrackerTelemetryEntry)) {
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        let entry = entries
            .entry(tracker.to_owned())
            .or_insert_with(|| TrackerTelemetryEntry {
                url: tracker.to_owned(),
                source: TrackerTelemetrySource::Torrent,
                tier: None,
                status: TrackerTelemetryStatus::NotContacted,
                seeders: None,
                leechers: None,
                downloaded: None,
                returned_peers: None,
                next_announce_at: None,
                message: None,
            });
        update(entry);
    }

    fn updating(&self, tracker: &str) -> TrackerAttemptGuard {
        let token = Arc::new(());
        let mut attempts = self.attempts.lock().unwrap_or_else(|p| p.into_inner());
        let mut previous = TrackerTelemetryStatus::NotContacted;
        self.update(tracker, |entry| {
            if entry.status != TrackerTelemetryStatus::Updating {
                previous = entry.status;
            }
            entry.status = TrackerTelemetryStatus::Updating;
            entry.message = None;
        });
        attempts.insert(tracker.to_owned(), token.clone());
        TrackerAttemptGuard {
            telemetry: self.clone(),
            tracker: tracker.to_owned(),
            previous,
            token,
        }
    }

    fn cooling_down(&self, tracker: &str) {
        self.update(tracker, |entry| {
            entry.status = TrackerTelemetryStatus::CoolingDown
        });
    }

    fn success(&self, tracker: &str, success: &TrackerResponseSuccessInfo) {
        let now = unix_timestamp_now();
        self.update(tracker, |entry| {
            entry.status = if success.peers.iter().any(tracker_peer_is_usable) {
                TrackerTelemetryStatus::Working
            } else {
                TrackerTelemetryStatus::Empty
            };
            entry.seeders = success.complete;
            entry.leechers = success.incomplete;
            entry.downloaded = success.downloaded;
            entry.returned_peers = Some(success.peers.len());
            entry.next_announce_at = u64::try_from(success.interval)
                .ok()
                .map(|interval| now.saturating_add(interval));
            entry.message = None;
        });
    }

    fn failure(&self, tracker: &str, status: TrackerTelemetryStatus, message: String) {
        self.update(tracker, |entry| {
            entry.status = status;
            entry.message = Some(message);
        });
    }
}

fn unix_timestamp_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Debug)]
struct MagnetTrackerCandidate {
    order: usize,
    tier_index: usize,
    tracker_index: usize,
    tracker: String,
}

enum MagnetTrackerAttempt {
    Success {
        candidate: MagnetTrackerCandidate,
        success: TrackerResponseSuccessInfo,
        started: bool,
    },
    Failure {
        order: usize,
        error: String,
    },
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct TrackerSessionKey {
    info_hash: [u8; 20],
    peer_id: [u8; 20],
}

impl TrackerSessionKey {
    fn from_request(request: &TrackerRequestParam) -> Self {
        Self {
            info_hash: request.info_hash,
            peer_id: request.peer_id,
        }
    }
}

#[derive(Clone)]
struct StartedTrackerSession {
    request: TrackerRequestParam,
    source_ips: Vec<IpAddr>,
    trackers: HashSet<String>,
}

fn tracker_peer_is_usable(peer: &crate::tracker::response::PeerInfo) -> bool {
    if peer.port == 0 {
        return false;
    }
    match peer.ip.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => !ip.is_unspecified() && !ip.is_broadcast() && !ip.is_multicast(),
        Ok(IpAddr::V6(ip)) => !ip.is_unspecified() && !ip.is_multicast(),
        Err(_) => true,
    }
}

fn successful_tracker_response(
    response: Result<TrackerResponse, Box<dyn Error>>,
) -> Result<TrackerResponseSuccessInfo, TrackerCandidateFailure> {
    match response {
        Ok(TrackerResponse::Success(success)) => Ok(success),
        Ok(TrackerResponse::Failed(failure)) => {
            Err(TrackerCandidateFailure::Rejected(failure.fail_reason))
        }
        Err(error) => Err(TrackerCandidateFailure::Request(error.to_string())),
    }
}

pub fn tracker_protocol(tracker: &str) -> Result<TrackerProtocol, Box<dyn Error>> {
    match Url::parse(tracker)?.scheme() {
        "http" | "https" => Ok(TrackerProtocol::Http),
        "udp" => Ok(TrackerProtocol::Udp),
        "ws" | "wss" => Ok(TrackerProtocol::WebSocket),
        _ => Err("tracker URL scheme must be http, https, udp, ws, or wss".into()),
    }
}

pub fn next_announce_delay(
    response: &TrackerResponse,
) -> Result<Duration, Box<dyn std::error::Error>> {
    let TrackerResponse::Success(success) = response else {
        return Err("failed tracker response has no announce interval".into());
    };
    let seconds = u64::try_from(success.interval)
        .map_err(|_| "tracker announce interval must be positive")?;
    if seconds == 0 {
        return Err("tracker announce interval must be positive".into());
    }
    Ok(Duration::from_secs(seconds))
}

fn merge_source_bound_udp_results(
    results: Vec<SourceBoundUdpTrackerResult>,
) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
    merge_source_bound_results(
        results
            .into_iter()
            .map(|result| (result.source_ip, result.response)),
        "source-bound UDP announce requires at least one source IP",
    )
}

fn merge_source_bound_results(
    results: impl IntoIterator<Item = (IpAddr, Result<TrackerResponse, String>)>,
    empty_error: &'static str,
) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
    let mut interval = None;
    let mut peers = Vec::new();
    let mut known_peers = HashSet::new();
    let mut external_ip = None;
    let mut conflicting_external_ip = false;
    let mut complete = None;
    let mut incomplete = None;
    let mut downloaded = None;
    let mut errors = Vec::new();
    for (source_ip, response) in results {
        match response {
            Ok(TrackerResponse::Success(success)) => {
                complete = max_optional_count(complete, success.complete);
                incomplete = max_optional_count(incomplete, success.incomplete);
                downloaded = max_optional_count(downloaded, success.downloaded);
                interval = Some(interval.map_or(success.interval, |current: i64| {
                    current.min(success.interval)
                }));
                if let Some(observed) = success.external_ip {
                    if external_ip.is_some_and(|current| current != observed) {
                        conflicting_external_ip = true;
                    } else {
                        external_ip = Some(observed);
                    }
                }
                peers.extend(
                    success
                        .peers
                        .into_iter()
                        .filter(|peer| known_peers.insert((peer.ip.clone(), peer.port))),
                );
            }
            Ok(TrackerResponse::Failed(failure)) => errors.push(format!(
                "source {} rejected announce: {}",
                source_ip, failure.fail_reason
            )),
            Err(error) => errors.push(format!("source {source_ip} failed: {error}")),
        }
    }
    match interval {
        Some(interval) => Ok(TrackerResponse::Success(TrackerResponseSuccessInfo {
            interval,
            peers,
            complete,
            incomplete,
            downloaded,
            external_ip: (!conflicting_external_ip).then_some(external_ip).flatten(),
        })),
        None => Err(if errors.is_empty() {
            empty_error.into()
        } else {
            errors.join("; ").into()
        }),
    }
}

fn max_optional_count(left: Option<u32>, right: Option<u32>) -> Option<u32> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (left, right) => left.or(right),
    }
}

pub trait TrackerHttpClient {
    fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send;

    fn get_from(
        &self,
        _url: Url,
        _source_ip: IpAddr,
    ) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
        async move { Err("HTTP tracker source bind is not implemented by this client".into()) }
    }
}

pub trait TrackerSleeper {
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send;
}

pub struct TokioTrackerSleeper;

impl TrackerSleeper for TokioTrackerSleeper {
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(duration)
    }
}

pub struct ReqwestTrackerHttpClient {
    client: std::sync::OnceLock<Client>,
}

fn tracker_http_client_builder() -> reqwest::ClientBuilder {
    Client::builder()
        .connect_timeout(HTTP_TRACKER_CONNECT_TIMEOUT)
        .read_timeout(HTTP_TRACKER_READ_TIMEOUT)
        .timeout(HTTP_TRACKER_TOTAL_TIMEOUT)
}

fn default_tracker_http_client() -> Client {
    tracker_http_client_builder()
        .build()
        .expect("static tracker HTTP client settings must be valid")
}

async fn read_tracker_http_response(
    response: Result<reqwest::Response, reqwest::Error>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut response = response.map_err(reqwest::Error::without_url)?;
    response = response
        .error_for_status()
        .map_err(reqwest::Error::without_url)?;
    if response
        .content_length()
        .is_some_and(|length| length > MAX_TRACKER_RESPONSE_BYTES as u64)
    {
        return Err(
            format!("tracker response body exceeds {MAX_TRACKER_RESPONSE_BYTES} bytes").into(),
        );
    }
    let mut body = Vec::with_capacity(
        response
            .content_length()
            .and_then(|length| usize::try_from(length).ok())
            .unwrap_or_default(),
    );
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(reqwest::Error::without_url)?
    {
        if body.len().saturating_add(chunk.len()) > MAX_TRACKER_RESPONSE_BYTES {
            return Err(format!(
                "tracker response body exceeds {MAX_TRACKER_RESPONSE_BYTES} bytes"
            )
            .into());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

impl TrackerHttpClient for ReqwestTrackerHttpClient {
    fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
        let client = self.client.get_or_init(default_tracker_http_client).clone();
        async move { read_tracker_http_response(client.get(url).send().await).await }
    }

    async fn get_from(&self, url: Url, source_ip: IpAddr) -> Result<Vec<u8>, Box<dyn Error>> {
        let client = tracker_http_client_builder()
            .no_proxy()
            .local_address(source_ip)
            .build()?;
        read_tracker_http_response(client.get(url).send().await).await
    }
}

pub struct TrackerManager<C = ReqwestTrackerHttpClient> {
    http_client: C,
    announce_key: u32,
    udp_clients: AsyncMutex<HashMap<String, Arc<AsyncMutex<DefaultUdpTrackerClient>>>>,
    source_bound_udp_clients: AsyncMutex<SourceBoundUdpTrackerClients>,
    successful_tracker_registry: std::sync::OnceLock<Arc<TrackerRegistry>>,
    runtime_retry_after: AsyncMutex<HashMap<String, (u32, tokio::time::Instant)>>,
    local_tracker_discovery: AtomicBool,
    local_tracker_resolver: std::sync::OnceLock<HickoryLocalTrackerResolver>,
    local_trackers: AsyncMutex<Vec<String>>,
    started_tracker_sessions: std::sync::Mutex<HashMap<TrackerSessionKey, StartedTrackerSession>>,
    local_discovered_ips: AsyncMutex<HashSet<IpAddr>>,
    webtorrent_session_sender: tokio::sync::mpsc::Sender<NegotiatedWebTorrentPeer>,
    webtorrent_session_receiver:
        AsyncMutex<Option<tokio::sync::mpsc::Receiver<NegotiatedWebTorrentPeer>>>,
    webtorrent_tasks:
        std::sync::Mutex<HashMap<(TrackerSessionKey, String), tokio::task::JoinHandle<()>>>,
    telemetry: TrackerTelemetry,
}

impl TrackerManager<ReqwestTrackerHttpClient> {
    pub fn new() -> Self {
        let announce_key = rand::random();
        let (webtorrent_session_sender, webtorrent_session_receiver) =
            tokio::sync::mpsc::channel(WEBTORRENT_SESSION_QUEUE);
        Self {
            http_client: ReqwestTrackerHttpClient {
                client: std::sync::OnceLock::new(),
            },
            announce_key,
            udp_clients: AsyncMutex::new(HashMap::new()),
            source_bound_udp_clients: AsyncMutex::new(SourceBoundUdpTrackerClients::with_key(
                announce_key,
            )),
            successful_tracker_registry: std::sync::OnceLock::new(),
            runtime_retry_after: AsyncMutex::new(HashMap::new()),
            local_tracker_discovery: AtomicBool::new(false),
            local_tracker_resolver: std::sync::OnceLock::new(),
            local_trackers: AsyncMutex::new(Vec::new()),
            started_tracker_sessions: std::sync::Mutex::new(HashMap::new()),
            local_discovered_ips: AsyncMutex::new(HashSet::new()),
            webtorrent_session_sender,
            webtorrent_session_receiver: AsyncMutex::new(Some(webtorrent_session_receiver)),
            webtorrent_tasks: std::sync::Mutex::new(HashMap::new()),
            telemetry: TrackerTelemetry::default(),
        }
    }
}

impl Default for TrackerManager<ReqwestTrackerHttpClient> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: TrackerHttpClient> TrackerManager<C> {
    pub fn telemetry(&self) -> TrackerTelemetry {
        self.telemetry.clone()
    }

    pub fn with_client(http_client: C) -> Self {
        let announce_key = rand::random();
        let (webtorrent_session_sender, webtorrent_session_receiver) =
            tokio::sync::mpsc::channel(WEBTORRENT_SESSION_QUEUE);
        Self {
            http_client,
            announce_key,
            udp_clients: AsyncMutex::new(HashMap::new()),
            source_bound_udp_clients: AsyncMutex::new(SourceBoundUdpTrackerClients::with_key(
                announce_key,
            )),
            successful_tracker_registry: std::sync::OnceLock::new(),
            runtime_retry_after: AsyncMutex::new(HashMap::new()),
            local_tracker_discovery: AtomicBool::new(false),
            local_tracker_resolver: std::sync::OnceLock::new(),
            local_trackers: AsyncMutex::new(Vec::new()),
            started_tracker_sessions: std::sync::Mutex::new(HashMap::new()),
            local_discovered_ips: AsyncMutex::new(HashSet::new()),
            webtorrent_session_sender,
            webtorrent_session_receiver: AsyncMutex::new(Some(webtorrent_session_receiver)),
            webtorrent_tasks: std::sync::Mutex::new(HashMap::new()),
            telemetry: TrackerTelemetry::default(),
        }
    }

    pub async fn take_webtorrent_sessions(
        &self,
    ) -> Option<tokio::sync::mpsc::Receiver<NegotiatedWebTorrentPeer>> {
        self.webtorrent_session_receiver.lock().await.take()
    }

    fn tracker_was_started(&self, request: &TrackerRequestParam, tracker: &str) -> bool {
        self.started_tracker_sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&TrackerSessionKey::from_request(request))
            .is_some_and(|session| session.trackers.contains(tracker))
    }

    fn register_started_tracker(
        &self,
        request: &TrackerRequestParam,
        source_ips: Option<&[IpAddr]>,
        tracker: &str,
    ) {
        if request.event == Some(TrackerAnnouncementEvent::Stopped) {
            return;
        }
        let key = TrackerSessionKey::from_request(request);
        let mut sessions = self
            .started_tracker_sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let session = sessions
            .entry(key)
            .or_insert_with(|| StartedTrackerSession {
                request: request.clone(),
                source_ips: source_ips.unwrap_or_default().to_vec(),
                trackers: HashSet::new(),
            });
        session.request = request.clone();
        session.source_ips = source_ips.unwrap_or_default().to_vec();
        session.trackers.insert(tracker.to_owned());
    }

    #[cfg(test)]
    fn enable_local_tracker_discovery(&self) {
        self.local_tracker_discovery.store(true, Ordering::Relaxed);
    }

    pub fn configure_local_tracker_discovery(&self, enabled: bool, private: bool) {
        self.local_tracker_discovery
            .store(enabled && !private, Ordering::Relaxed);
    }

    pub async fn announce_discovered_local_trackers(
        &self,
        external_ip: Option<IpAddr>,
        request: &TrackerRequestParam,
        source_ips: &[IpAddr],
    ) -> Vec<crate::tracker::response::PeerInfo> {
        if let Some(external_ip) = external_ip {
            self.discover_local_trackers_for(external_ip).await;
        }
        self.announce_local_trackers(request, (!source_ips.is_empty()).then_some(source_ips))
            .await
            .into_iter()
            .flat_map(|(_, success)| success.peers)
            .collect()
    }

    pub fn attach_successful_tracker_registry(
        &self,
        registry: Arc<TrackerRegistry>,
    ) -> Result<(), &'static str> {
        self.successful_tracker_registry
            .set(registry)
            .map_err(|_| "successful tracker registry is already attached")
    }

    async fn record_successful_tracker(&self, tracker: &str) {
        self.runtime_retry_after.lock().await.remove(tracker);
        let Some(registry) = self.successful_tracker_registry.get() else {
            return;
        };
        let successful_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_secs());
        if let Err(error) = registry.record_success(tracker, successful_at).await {
            tracing::warn!(tracker = %redact_tracker_url(tracker), %error, "successful tracker could not be persisted");
        }
    }

    async fn record_successful_lifecycle_tracker(&self, tracker: &str) {
        if !self
            .local_trackers
            .lock()
            .await
            .iter()
            .any(|local| local == tracker)
        {
            self.record_successful_tracker(tracker).await;
        }
    }

    async fn tracker_is_retryable(&self, tracker: &str) -> bool {
        let now = unix_time_now();
        if self
            .runtime_retry_after
            .lock()
            .await
            .get(tracker)
            .is_some_and(|(_, retry_after)| *retry_after > tokio::time::Instant::now())
        {
            tracing::debug!(tracker = %redact_tracker_url(tracker), "tracker is in runtime health backoff");
            return false;
        }
        let Some(registry) = self.successful_tracker_registry.get() else {
            return true;
        };
        match registry.retry_after(tracker).await {
            Ok(Some(retry_after)) if retry_after > now => {
                tracing::debug!(tracker = %redact_tracker_url(tracker), retry_after, "tracker is in health backoff");
                false
            }
            Ok(_) => true,
            Err(error) => {
                tracing::warn!(tracker = %redact_tracker_url(tracker), %error, "tracker health could not be read; attempting candidate");
                true
            }
        }
    }

    async fn record_failed_tracker(&self, tracker: &str) {
        let now = unix_time_now();
        // Service managers do not need a disk registry to enforce endpoint health.
        // Keep the in-memory history bounded, including URLs that never succeeded.
        {
            let mut health = self.runtime_retry_after.lock().await;
            if !health.contains_key(tracker)
                && health.len() >= 4096
                && let Some(oldest) = health
                    .iter()
                    .min_by_key(|(_, (_, until))| *until)
                    .map(|(url, _)| url.clone())
            {
                health.remove(&oldest);
            }
            let failures = health
                .get(tracker)
                .map_or(1, |(count, _)| count.saturating_add(1));
            let delay = crate::tracker::registry::retry_delay(failures);
            let until = tokio::time::Instant::now() + Duration::from_secs(delay);
            health.insert(tracker.to_owned(), (failures, until));
            tracing::debug!(tracker = %redact_tracker_url(tracker), failures, retry_after_seconds = delay, "tracker runtime health backoff updated");
        }
        if let Some(registry) = self.successful_tracker_registry.get()
            && let Err(error) = registry.record_failure(tracker, now).await
        {
            tracing::warn!(tracker = %redact_tracker_url(tracker), %error, "tracker failure could not be persisted; runtime backoff retained");
        }
    }

    pub async fn udp_client_for_tracker(
        &self,
        tracker: &str,
    ) -> Arc<AsyncMutex<DefaultUdpTrackerClient>> {
        let mut clients = self.udp_clients.lock().await;
        Arc::clone(
            clients
                .entry(tracker.to_string())
                .or_insert_with(|| Arc::new(AsyncMutex::new(DefaultUdpTrackerClient::new()))),
        )
    }

    pub async fn request(
        &self,
        tracker: &str,
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let protocol =
            tracker_protocol(tracker).map_err(|error| std::io::Error::other(error.to_string()))?;
        match protocol {
            TrackerProtocol::Http => self.request_http(tracker, request).await,
            TrackerProtocol::Udp => tokio::time::timeout(UDP_TRACKER_TOTAL_TIMEOUT, async {
                let mut wait = crate::network_budget::TrackerLocalWait::start();
                let client = self.udp_client_for_tracker(tracker).await;
                let mut client = client.lock().await;
                wait.completed();
                client.request(tracker, request).await
            })
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "UDP tracker request timed out after {} seconds",
                        UDP_TRACKER_TOTAL_TIMEOUT.as_secs()
                    ),
                )
            })?,
            TrackerProtocol::WebSocket => tokio::time::timeout(
                WEBTORRENT_TRACKER_TIMEOUT,
                Box::pin(self.request_websocket(tracker, request)),
            )
            .await
            .map_err(|_| "WebTorrent tracker request timed out")?,
        }
    }

    async fn request_websocket(
        &self,
        tracker: &str,
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let key = (TrackerSessionKey::from_request(request), tracker.to_owned());
        // Stop local negotiation even if the tracker is offline or its final
        // announcement times out. A successful response is not a cleanup guard.
        if request.event == Some(TrackerAnnouncementEvent::Stopped)
            && let Some(previous) = self
                .webtorrent_tasks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&key)
        {
            previous.abort();
        }
        let _permit = crate::network_budget::tracker_permit(request).await?;
        let stage =
            crate::pipeline_timing::StageTimer::start(request.info_hash, "tracker_websocket");
        let result = async {
            let mut answers = tokio::task::JoinSet::new();
            let (mut socket, _) = tokio::time::timeout(
                WEBTORRENT_TRACKER_TIMEOUT,
                tokio_tungstenite::connect_async(tracker),
            )
            .await
            .map_err(|_| "WebTorrent tracker connection timed out")??;
            let wants_peers = request.event != Some(TrackerAnnouncementEvent::Stopped);
            let mut pending_offers = HashMap::new();
            if wants_peers {
                let mut offers = FuturesUnordered::new();
                for _ in 0..WEBTORRENT_OFFERS_PER_ANNOUNCE {
                    offers.push(crate::tracker::webtorrent::create_offer());
                }
                while let Some(offer) = offers.next().await {
                    pending_offers.insert(
                        rand::random::<[u8; 20]>(),
                        offer.map_err(|error| error.to_string())?,
                    );
                }
            }
            let descriptions = pending_offers
                .iter()
                .map(|(offer_id, offer)| (*offer_id, offer.description.clone()))
                .collect::<Vec<_>>();
            socket
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    crate::tracker::webtorrent::announce_message(request, &descriptions)
                        .to_string()
                        .into(),
                ))
                .await?;
            loop {
                while answers.try_join_next().is_some() {}
                let message = tokio::time::timeout(WEBTORRENT_TRACKER_TIMEOUT, socket.next())
                    .await
                    .map_err(|_| "WebTorrent tracker response timed out")?
                    .ok_or("WebTorrent tracker closed before responding")??;
                let tokio_tungstenite::tungstenite::Message::Text(text) = message else {
                    continue;
                };
                let parsed = crate::tracker::webtorrent::parse_message(&text)
                    .map_err(|error| error.to_string())?;
                match parsed {
                    crate::tracker::webtorrent::WebTorrentTrackerMessage::Interval {
                        interval_seconds,
                        complete,
                        incomplete,
                    } => {
                        if wants_peers {
                            let sender = self.webtorrent_session_sender.clone();
                            let key =
                                (TrackerSessionKey::from_request(request), tracker.to_owned());
                            let worker_request = request.clone();
                            let task = tokio::spawn(async move {
                                continue_webtorrent_session(
                                    socket,
                                    worker_request,
                                    pending_offers,
                                    answers,
                                    sender,
                                )
                                .await;
                            });
                            if let Some(previous) = self
                                .webtorrent_tasks
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .insert(key, task)
                            {
                                previous.abort();
                            }
                        } else if let Some(previous) = self
                            .webtorrent_tasks
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .remove(&(TrackerSessionKey::from_request(request), tracker.to_owned()))
                        {
                            previous.abort();
                        }
                        return Ok(TrackerResponse::Success(TrackerResponseSuccessInfo {
                            interval: i64::try_from(interval_seconds)?,
                            peers: Vec::new(),
                            complete: complete.and_then(|count| u32::try_from(count).ok()),
                            incomplete: incomplete.and_then(|count| u32::try_from(count).ok()),
                            downloaded: None,
                            external_ip: None,
                        }));
                    }
                    crate::tracker::webtorrent::WebTorrentTrackerMessage::Failure(fail_reason) => {
                        return Ok(TrackerResponse::Failed(
                            crate::tracker::response::TrackerResponseFailInfo { fail_reason },
                        ));
                    }
                    crate::tracker::webtorrent::WebTorrentTrackerMessage::Answer {
                        peer_id,
                        offer_id: answer_id,
                        answer,
                    } => {
                        let offer = pending_offers
                            .remove(&answer_id)
                            .ok_or("WebTorrent tracker returned an unknown or duplicate answer")?;
                        let transport = offer
                            .accept_answer(answer)
                            .await
                            .map_err(|error| error.to_string())?;
                        self.webtorrent_session_sender
                            .send(NegotiatedWebTorrentPeer { peer_id, transport })
                            .await
                            .map_err(|_| "WebTorrent peer receiver is closed")?;
                    }
                    crate::tracker::webtorrent::WebTorrentTrackerMessage::Offer {
                        peer_id,
                        offer_id,
                        offer,
                    } => {
                        if answers.len() >= WEBTORRENT_OFFERS_PER_ANNOUNCE {
                            continue;
                        }
                        let pending_answer = crate::tracker::webtorrent::accept_offer(offer)
                            .await
                            .map_err(|error| error.to_string())?;
                        socket
                            .send(tokio_tungstenite::tungstenite::Message::Text(
                                crate::tracker::webtorrent::answer_message(
                                    request,
                                    peer_id,
                                    offer_id,
                                    &pending_answer.description,
                                )
                                .to_string()
                                .into(),
                            ))
                            .await?;
                        spawn_webtorrent_answer(
                            &mut answers,
                            pending_answer,
                            peer_id,
                            self.webtorrent_session_sender.clone(),
                        );
                    }
                }
            }
        }
        .await;
        stage.finish(result.is_ok());
        result
    }

    pub async fn request_udp_from_sources(
        &self,
        tracker: &str,
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
    ) -> Result<Vec<SourceBoundUdpTrackerResult>, Box<dyn std::error::Error>> {
        if tracker_protocol(tracker)? != TrackerProtocol::Udp {
            return Err("source-bound tracker requests require a UDP tracker URL".into());
        }
        let mut wait = crate::network_budget::TrackerLocalWait::start();
        let clients = self
            .source_bound_udp_clients
            .lock()
            .await
            .clients_for(tracker, source_ips);
        wait.completed();
        tokio::time::timeout(
            UDP_TRACKER_TOTAL_TIMEOUT,
            SourceBoundUdpTrackerClients::request_clients(tracker, clients, request),
        )
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "source-bound UDP tracker request timed out after {} seconds",
                    UDP_TRACKER_TOTAL_TIMEOUT.as_secs()
                ),
            )
            .into()
        })
    }

    pub async fn request_http(
        &self,
        tracker: &str,
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let _permit = crate::network_budget::tracker_permit(request).await?;
        let stage = crate::pipeline_timing::StageTimer::start(request.info_hash, "tracker_http");
        let result = async {
            let mut url = Url::parse(tracker)?;
            request.append_to_url(&mut url)?;

            let raw_data = self.http_client.get(url).await?;
            let data_bc = BencodeValue::decode(&raw_data)?;
            let data_value = BittorrentValue::from(data_bc);
            let resp = TrackerResponse::try_from(data_value)?;
            Ok(resp)
        }
        .await;
        stage.finish(result.is_ok());
        result
    }

    pub async fn request_http_from_source(
        &self,
        tracker: &str,
        source_ip: IpAddr,
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let _permit = crate::network_budget::tracker_permit(request).await?;
        let stage = crate::pipeline_timing::StageTimer::start(request.info_hash, "tracker_http");
        let result = async {
            let mut url = Url::parse(tracker)?;
            request.append_to_url(&mut url)?;
            url.query_pairs_mut()
                .append_pair("key", &self.announce_key.to_string());

            let raw_data = self.http_client.get_from(url, source_ip).await?;
            let data_bc = BencodeValue::decode(&raw_data)?;
            let data_value = BittorrentValue::from(data_bc);
            TrackerResponse::try_from(data_value)
        }
        .await;
        stage.finish(result.is_ok());
        result
    }

    pub async fn request_http_from_sources(
        &self,
        tracker: &str,
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let mut known_sources = HashSet::new();
        let mut results = Vec::new();
        for source_ip in source_ips
            .iter()
            .copied()
            .filter(|source_ip| known_sources.insert(*source_ip))
        {
            let response = self
                .request_http_from_source(tracker, source_ip, request)
                .await
                .map_err(|error| error.to_string());
            results.push((source_ip, response));
        }
        merge_source_bound_results(
            results,
            "source-bound HTTP announce requires at least one source IP",
        )
    }

    pub async fn request_tiers(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        self.request_tiers_inner(tiers, request, started_trackers, None)
            .await
    }

    pub async fn request_magnet_bootstrap_tiers(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        Box::pin(self.request_magnet_bootstrap_tiers_inner(
            tiers,
            request,
            started_trackers,
            None,
            true,
        ))
        .await
    }

    /// Collects public discovery candidates without treating an address as proof
    /// of connectivity. Network concurrency and the returned peer set are bounded.
    pub async fn request_public_tiers_for_peers(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        Box::pin(self.request_public_peer_round(tiers, request, started_trackers, None, None))
            .await?
            .response
            .ok_or_else(|| "public tracker round returned no response".into())
    }

    pub async fn request_public_tiers_for_peers_from_sources(
        &self,
        tiers: &mut [Vec<String>],
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        Box::pin(self.request_public_peer_round(
            tiers,
            request,
            started_trackers,
            Some(source_ips),
            None,
        ))
        .await?
        .response
        .ok_or_else(|| "public tracker round returned no response".into())
    }

    /// Streams at most 128 candidates per batch, using the round's 19-second
    /// deadline for both tracker requests and channel backpressure. On early exit,
    /// the response retains the undelivered suffix after `delivered_peers`.
    pub async fn request_public_tiers_for_peers_streaming(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
        source_ips: Option<&[IpAddr]>,
        peers: &tokio::sync::mpsc::Sender<Vec<crate::tracker::response::PeerInfo>>,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<PublicTrackerPeerRound, Box<dyn Error>> {
        Box::pin(self.request_public_peer_round(
            tiers,
            request,
            started_trackers,
            source_ips,
            Some(PublicTrackerPeerSink { peers, shutdown }),
        ))
        .await
    }

    async fn request_public_peer_round(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
        source_ips: Option<&[IpAddr]>,
        mut sink: Option<PublicTrackerPeerSink<'_>>,
    ) -> Result<PublicTrackerPeerRound, Box<dyn Error>> {
        const MAX_PEERS: usize = 4096;
        // Leave room for callers' 20-second cancellation boundary so completed
        // responses survive a round containing endpoints that never respond.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(19);
        if sink
            .as_ref()
            .is_some_and(|sink| *sink.shutdown.borrow() || sink.shutdown.has_changed().is_err())
        {
            return Ok(PublicTrackerPeerRound {
                response: None,
                delivered_peers: 0,
                delivery: PublicTrackerPeerDelivery::Shutdown,
            });
        }
        let mut seen = HashSet::new();
        let candidates = tiers
            .iter()
            .enumerate()
            .flat_map(|(tier_index, tier)| {
                tier.iter()
                    .enumerate()
                    .map(move |(tracker_index, tracker)| {
                        (tier_index, tracker_index, tracker.clone())
                    })
            })
            .filter(|(_, _, tracker)| seen.insert(tracker.clone()))
            .enumerate()
            .map(
                |(order, (tier_index, tracker_index, tracker))| MagnetTrackerCandidate {
                    order,
                    tier_index,
                    tracker_index,
                    tracker,
                },
            )
            .collect::<Vec<_>>();
        let mut candidates = candidates.into_iter();
        let mut in_flight = FuturesUnordered::new();
        for candidate in candidates.by_ref().take(MAGNET_TRACKER_MAX_IN_FLIGHT) {
            let started = started_trackers.contains(&candidate.tracker);
            in_flight.push(
                self.request_magnet_tracker_candidate(candidate, request, started, source_ips),
            );
        }
        let mut merged: Option<(String, TrackerResponseSuccessInfo)> = None;
        let mut endpoints = HashSet::new();
        let mut last_error = None;
        let mut delivered_peers = 0;
        let mut delivery = PublicTrackerPeerDelivery::Complete;
        'round: loop {
            let next = if let Some(sink) = &mut sink {
                tokio::select! {
                    biased;
                    _ = public_peer_shutdown(&mut sink.shutdown) => {
                        delivery = PublicTrackerPeerDelivery::Shutdown;
                        break;
                    }
                    _ = sink.peers.closed() => {
                        delivery = PublicTrackerPeerDelivery::ReceiverClosed;
                        break;
                    }
                    attempt = tokio::time::timeout_at(deadline, in_flight.next()) => attempt,
                }
            } else {
                tokio::time::timeout_at(deadline, in_flight.next()).await
            };
            let attempt = match next {
                Ok(Some(attempt)) => attempt,
                Ok(None) => break,
                Err(_) => {
                    delivery = PublicTrackerPeerDelivery::Deadline;
                    break;
                }
            };
            match attempt {
                MagnetTrackerAttempt::Success {
                    candidate,
                    mut success,
                    started,
                } => {
                    if started {
                        started_trackers.insert(candidate.tracker.clone());
                    }
                    success.peers.retain(|peer| {
                        tracker_peer_is_usable(peer)
                            && peer.peer_id != Some(request.peer_id)
                            && !(peer.port == request.port
                                && success
                                    .external_ip
                                    .is_some_and(|ip| peer.ip.parse::<IpAddr>() == Ok(ip)))
                            && endpoints.len() < MAX_PEERS
                            && endpoints.insert((peer.ip.clone(), peer.port))
                    });
                    if let Some((selected, previous)) = &mut merged {
                        if previous.peers.is_empty() && !success.peers.is_empty() {
                            *selected = candidate.tracker;
                        }
                        previous.peers.extend(success.peers);
                        // Counts belong to individual trackers, not the union.
                        previous.complete = None;
                        previous.incomplete = None;
                        previous.downloaded = None;
                        if previous.external_ip != success.external_ip {
                            previous.external_ip = None;
                        }
                        previous.interval = previous.interval.max(success.interval);
                    } else {
                        merged = Some((candidate.tracker, success));
                    }
                    if let (Some(sink), Some((_, success))) = (&mut sink, &merged) {
                        for batch in success.peers[delivered_peers..].chunks(128) {
                            crate::pipeline_timing::event(
                                request.info_hash,
                                "candidates_ready",
                                None,
                                batch.len() as u64,
                            );
                            let permit = tokio::select! {
                                biased;
                                _ = public_peer_shutdown(&mut sink.shutdown) => {
                                    delivery = PublicTrackerPeerDelivery::Shutdown;
                                    break 'round;
                                }
                                _ = tokio::time::sleep_until(deadline) => {
                                    delivery = PublicTrackerPeerDelivery::Deadline;
                                    break 'round;
                                }
                                permit = sink.peers.reserve() => {
                                    match permit {
                                        Ok(permit) => permit,
                                        Err(_) => {
                                            delivery = PublicTrackerPeerDelivery::ReceiverClosed;
                                            break 'round;
                                        }
                                    }
                                }
                            };
                            // A concurrent stop can become visible after select chose
                            // the ready permit. Do not enqueue after observing it.
                            if *sink.shutdown.borrow() || sink.shutdown.has_changed().is_err() {
                                delivery = PublicTrackerPeerDelivery::Shutdown;
                                break 'round;
                            }
                            permit.send(batch.to_vec());
                            crate::pipeline_timing::event(
                                request.info_hash,
                                "candidates_delivered",
                                None,
                                batch.len() as u64,
                            );
                            delivered_peers += batch.len();
                        }
                    }
                }
                MagnetTrackerAttempt::Failure { error, .. } => last_error = Some(error),
            }
            if let Some(candidate) = candidates.next() {
                let started = started_trackers.contains(&candidate.tracker);
                in_flight.push(
                    self.request_magnet_tracker_candidate(candidate, request, started, source_ips),
                );
            }
        }
        if merged.is_none()
            && !matches!(
                delivery,
                PublicTrackerPeerDelivery::Shutdown | PublicTrackerPeerDelivery::ReceiverClosed
            )
        {
            return Err(last_error
                .unwrap_or_else(|| "public tracker round returned no response".to_owned())
                .into());
        }
        Ok(PublicTrackerPeerRound {
            response: merged.map(|(tracker, success)| (tracker, TrackerResponse::Success(success))),
            delivered_peers,
            delivery,
        })
    }

    async fn request_magnet_periodic_tiers(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        Box::pin(self.request_magnet_bootstrap_tiers_inner(
            tiers,
            request,
            started_trackers,
            None,
            false,
        ))
        .await
    }

    pub async fn request_tiers_from_sources(
        &self,
        tiers: &mut [Vec<String>],
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        self.request_tiers_inner(tiers, request, started_trackers, Some(source_ips))
            .await
    }

    pub async fn request_magnet_bootstrap_tiers_from_sources(
        &self,
        tiers: &mut [Vec<String>],
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        Box::pin(self.request_magnet_bootstrap_tiers_inner(
            tiers,
            request,
            started_trackers,
            Some(source_ips),
            true,
        ))
        .await
    }

    async fn request_magnet_periodic_tiers_from_sources(
        &self,
        tiers: &mut [Vec<String>],
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        Box::pin(self.request_magnet_bootstrap_tiers_inner(
            tiers,
            request,
            started_trackers,
            Some(source_ips),
            false,
        ))
        .await
    }

    async fn discover_local_trackers_for(&self, external_ip: IpAddr) {
        if !self.local_tracker_discovery.load(Ordering::Relaxed)
            || !self.local_discovered_ips.lock().await.insert(external_ip)
        {
            return;
        }
        if self.local_tracker_resolver.get().is_none() {
            match HickoryLocalTrackerResolver::from_system_config() {
                Ok(resolver) => {
                    let _ = self.local_tracker_resolver.set(resolver);
                }
                Err(error) => {
                    tracing::warn!(%error, "local tracker DNS resolver could not be initialized");
                    return;
                }
            }
        }
        let Some(resolver) = self.local_tracker_resolver.get() else {
            return;
        };
        match discover_local_trackers(resolver, external_ip).await {
            Ok(discovered) => {
                let mut trackers = self.local_trackers.lock().await;
                for tracker in discovered {
                    if !trackers.contains(&tracker) {
                        tracing::info!(tracker = %redact_tracker_url(&tracker), %external_ip, "BEP 22/25 local tracker discovered");
                        trackers.push(tracker);
                    }
                }
            }
            Err(error) => tracing::debug!(%external_ip, %error, "BEP 22/25 discovery failed"),
        }
    }

    async fn announce_local_trackers(
        &self,
        request: &TrackerRequestParam,
        source_ips: Option<&[IpAddr]>,
    ) -> Vec<(String, TrackerResponseSuccessInfo)> {
        if !self.local_tracker_discovery.load(Ordering::Relaxed) {
            return Vec::new();
        }
        let trackers = self.local_trackers.lock().await.clone();
        let mut successes = Vec::new();
        for tracker in trackers {
            self.telemetry.update(&tracker, |entry| {
                entry.source = TrackerTelemetrySource::Local;
                entry.tier = None;
            });
            let _attempt = self.telemetry.updating(&tracker);
            let mut local_request = request.clone();
            if matches!(
                request.event,
                None | Some(TrackerAnnouncementEvent::Started | TrackerAnnouncementEvent::Paused)
            ) {
                local_request.event = if request.event == Some(TrackerAnnouncementEvent::Paused) {
                    Some(TrackerAnnouncementEvent::Paused)
                } else if self.tracker_was_started(request, &tracker) {
                    None
                } else {
                    Some(TrackerAnnouncementEvent::Started)
                };
            }
            let response = match source_ips {
                Some(source_ips) => {
                    self.request_http_from_sources(&tracker, source_ips, &local_request)
                        .await
                }
                None => self.request(&tracker, &local_request).await,
            };
            match successful_tracker_response(response) {
                Ok(success) => {
                    self.telemetry.success(&tracker, &success);
                    self.register_started_tracker(&local_request, source_ips, &tracker);
                    successes.push((tracker, success));
                }
                Err(error) => {
                    let (status, message) = match error {
                        TrackerCandidateFailure::Rejected(message) => {
                            (TrackerTelemetryStatus::Rejected, message)
                        }
                        TrackerCandidateFailure::Request(message) => {
                            (TrackerTelemetryStatus::Failed, message)
                        }
                    };
                    self.telemetry.failure(
                        &tracker,
                        status,
                        redact_tracker_error_text(&message, &tracker),
                    );
                    tracing::debug!(tracker = %redact_tracker_url(&tracker), "local tracker announce failed")
                }
            }
        }
        successes
    }

    #[cfg(test)]
    async fn request_periodic_tiers(
        &self,
        tiers: &mut [Vec<String>],
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        self.request_periodic_tiers_with_mode(tiers, source_ips, request, started_trackers, false)
            .await
    }

    async fn request_periodic_tiers_with_mode(
        &self,
        tiers: &mut [Vec<String>],
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
        magnet_tracker_lifecycle: bool,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        if magnet_tracker_lifecycle {
            let request_trackers = async {
                if source_ips.is_empty() {
                    self.request_magnet_periodic_tiers(tiers, request, started_trackers)
                        .await
                } else {
                    self.request_magnet_periodic_tiers_from_sources(
                        tiers,
                        source_ips,
                        request,
                        started_trackers,
                    )
                    .await
                }
            };
            tokio::time::timeout(MAGNET_TRACKER_ROUND_BUDGET, request_trackers)
                .await
                .map_err(|_| {
                    Box::<dyn std::error::Error>::from(format!(
                        "magnet periodic tracker round exceeded its {} second budget",
                        MAGNET_TRACKER_ROUND_BUDGET.as_secs()
                    ))
                })?
        } else if source_ips.is_empty() {
            self.request_tiers(tiers, request, started_trackers).await
        } else {
            self.request_tiers_from_sources(tiers, source_ips, request, started_trackers)
                .await
        }
    }

    #[tracing::instrument(skip_all, fields(wire_info_hash = %hex::encode(request.info_hash)))]
    async fn request_tiers_inner(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
        source_ips: Option<&[IpAddr]>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        // Keep the tier transport futures out of the enclosing task startup layout.
        let last_error =
            match Box::pin(self.try_tiers(tiers, request, started_trackers, source_ips)).await {
                Ok((tracker, success)) => return Ok((tracker, TrackerResponse::Success(success))),
                Err((_, error)) => error,
            };

        let mut local = self
            .announce_local_trackers(request, source_ips)
            .await
            .into_iter();
        if let Some((tracker, mut success)) = local.next() {
            for (_, additional) in local {
                success.interval = success.interval.min(additional.interval);
                let mut known = success
                    .peers
                    .iter()
                    .map(|peer| (peer.ip.clone(), peer.port))
                    .collect::<HashSet<_>>();
                success.peers.extend(
                    additional
                        .peers
                        .into_iter()
                        .filter(|peer| known.insert((peer.ip.clone(), peer.port))),
                );
            }
            return Ok((tracker, TrackerResponse::Success(success)));
        }

        Err(last_error.into())
    }

    /// A successful local fallback cannot verify a peer-supplied URL.
    pub(crate) async fn request_tex_candidate(
        &self,
        tracker: &str,
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponseSuccessInfo, TrackerAttemptFailure> {
        self.telemetry
            .set_source(tracker, TrackerTelemetrySource::Tex);
        Box::pin(self.try_tiers(
            &mut [vec![tracker.to_owned()]],
            request,
            &mut HashSet::new(),
            None,
        ))
        .await
        .map(|(_, success)| success)
        .map_err(|(kind, _)| kind)
    }

    async fn try_tiers(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
        source_ips: Option<&[IpAddr]>,
    ) -> Result<(String, TrackerResponseSuccessInfo), (TrackerAttemptFailure, String)> {
        let mut last_error = None;
        for tier in tiers.iter_mut() {
            for tracker_index in 0..tier.len() {
                let tracker = tier[tracker_index].clone();
                let tracker_label = redact_tracker_url(&tracker);
                if !self.tracker_is_retryable(&tracker).await {
                    self.telemetry.cooling_down(&tracker);
                    last_error = Some((
                        TrackerAttemptFailure::Deferred,
                        format!("tracker {tracker_label} is waiting for health retry"),
                    ));
                    continue;
                }
                let _attempt = self.telemetry.updating(&tracker);
                let mut candidate_request = request.clone();
                if matches!(
                    request.event,
                    None | Some(TrackerAnnouncementEvent::Started)
                        | Some(TrackerAnnouncementEvent::Paused)
                ) {
                    candidate_request.event =
                        if request.event == Some(TrackerAnnouncementEvent::Paused) {
                            Some(TrackerAnnouncementEvent::Paused)
                        } else if started_trackers.contains(&tracker)
                            || self.tracker_was_started(request, &tracker)
                        {
                            None
                        } else {
                            Some(TrackerAnnouncementEvent::Started)
                        };
                }
                let admission = crate::network_budget::TrackerAdmission::default();
                let request_result = admission
                    .observe(async {
                        match source_ips {
                            Some(source_ips) => match tracker_protocol(&tracker)
                                .map_err(|error| std::io::Error::other(error.to_string()))
                            {
                                Ok(TrackerProtocol::Udp) => match self
                                    .request_udp_from_sources(
                                        &tracker,
                                        source_ips,
                                        &candidate_request,
                                    )
                                    .await
                                {
                                    Ok(results) => merge_source_bound_udp_results(results),
                                    Err(error) => Err(error),
                                },
                                Ok(TrackerProtocol::Http) => {
                                    self.request_http_from_sources(
                                        &tracker,
                                        source_ips,
                                        &candidate_request,
                                    )
                                    .await
                                }
                                Ok(TrackerProtocol::WebSocket) => {
                                    self.request(&tracker, &candidate_request).await
                                }
                                Err(error) => Err(Box::<dyn std::error::Error>::from(error)),
                            },
                            None => self.request(&tracker, &candidate_request).await,
                        }
                    })
                    .await;
                let mut success = match successful_tracker_response(request_result) {
                    Ok(success) => success,
                    Err(TrackerCandidateFailure::Rejected(reason)) => {
                        let reason = redact_tracker_error_text(&reason, &tracker);
                        self.telemetry.failure(
                            &tracker,
                            TrackerTelemetryStatus::Rejected,
                            reason.clone(),
                        );
                        tracing::warn!(
                            tracker = %tracker_label,
                            %reason,
                            "tracker candidate rejected announce"
                        );
                        last_error = Some((
                            TrackerAttemptFailure::Failed,
                            format!("tracker {tracker_label} rejected announce: {reason}"),
                        ));
                        continue;
                    }
                    Err(TrackerCandidateFailure::Request(error)) => {
                        let error = redact_tracker_error_text(&error, &tracker);
                        self.telemetry.failure(
                            &tracker,
                            TrackerTelemetryStatus::Failed,
                            error.clone(),
                        );
                        tracing::warn!(
                            tracker = %tracker_label,
                            %error,
                            "tracker candidate request failed"
                        );
                        let kind = if admission.local_wait_interrupted() {
                            TrackerAttemptFailure::Deferred
                        } else {
                            TrackerAttemptFailure::Failed
                        };
                        last_error = Some((
                            kind,
                            format!("tracker {tracker_label} request failed: {error}"),
                        ));
                        if candidate_request.event != Some(TrackerAnnouncementEvent::Stopped)
                            && kind == TrackerAttemptFailure::Failed
                        {
                            self.record_failed_tracker(&tracker).await;
                        }
                        continue;
                    }
                };
                self.telemetry.success(&tracker, &success);
                if matches!(
                    candidate_request.event,
                    Some(TrackerAnnouncementEvent::Started | TrackerAnnouncementEvent::Paused)
                ) {
                    started_trackers.insert(tracker.clone());
                }
                self.register_started_tracker(&candidate_request, source_ips, &tracker);
                if let Some(external_ip) = success.external_ip {
                    tracing::info!(tracker = %tracker_label, %external_ip, "tracker observed external IP");
                    self.discover_local_trackers_for(external_ip).await;
                }
                for (_, local) in self
                    .announce_local_trackers(&candidate_request, source_ips)
                    .await
                {
                    success.interval = success.interval.min(local.interval);
                    let mut known = success
                        .peers
                        .iter()
                        .map(|peer| (peer.ip.clone(), peer.port))
                        .collect::<HashSet<_>>();
                    success.peers.extend(
                        local
                            .peers
                            .into_iter()
                            .filter(|peer| known.insert((peer.ip.clone(), peer.port))),
                    );
                }
                self.record_successful_tracker(&tracker).await;
                tier.remove(tracker_index);
                tier.insert(0, tracker.clone());
                return Ok((tracker, success));
            }
        }

        Err(last_error.unwrap_or_else(|| {
            (
                TrackerAttemptFailure::Deferred,
                "torrent has no tracker URL".to_owned(),
            )
        }))
    }

    /// Races magnet trackers in tier order with a bounded sliding window.
    ///
    /// Tier order controls which endpoints enter the window first. The first
    /// completed response containing a usable peer wins, and is promoted only
    /// inside its original tier. If every response is empty, the earliest
    /// successful endpoint in the original tier order is used as the fallback.
    async fn request_magnet_bootstrap_tiers_inner(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
        source_ips: Option<&[IpAddr]>,
        require_usable_peers: bool,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        let initially_started = started_trackers.clone();
        let mut seen = HashSet::new();
        let mut candidate_list = Vec::new();
        for (tier_index, tier) in tiers.iter().enumerate() {
            for (tracker_index, tracker) in tier.iter().enumerate() {
                if seen.insert(tracker.clone()) {
                    candidate_list.push(MagnetTrackerCandidate {
                        order: candidate_list.len(),
                        tier_index,
                        tracker_index,
                        tracker: tracker.clone(),
                    });
                }
            }
        }
        let mut candidates = candidate_list.into_iter();
        let mut in_flight = FuturesUnordered::new();
        for _ in 0..MAGNET_TRACKER_MAX_IN_FLIGHT {
            let Some(candidate) = candidates.next() else {
                break;
            };
            let was_started = initially_started.contains(&candidate.tracker);
            in_flight.push(self.request_magnet_tracker_candidate(
                candidate,
                request,
                was_started,
                source_ips,
            ));
        }

        let mut empty_success = None::<(usize, String, TrackerResponse)>;
        let mut last_error = None::<(usize, String)>;
        while let Some(attempt) = in_flight.next().await {
            match attempt {
                MagnetTrackerAttempt::Success {
                    candidate,
                    success,
                    started,
                } => {
                    if started {
                        started_trackers.insert(candidate.tracker.clone());
                    }
                    if !require_usable_peers || success.peers.iter().any(tracker_peer_is_usable) {
                        let tier = &mut tiers[candidate.tier_index];
                        let current_index = tier
                            .get(candidate.tracker_index)
                            .filter(|tracker| *tracker == &candidate.tracker)
                            .map(|_| candidate.tracker_index)
                            .or_else(|| {
                                tier.iter()
                                    .position(|tracker| tracker == &candidate.tracker)
                            });
                        if let Some(current_index) = current_index {
                            let tracker = tier.remove(current_index);
                            tier.insert(0, tracker);
                        }
                        return Ok((candidate.tracker, TrackerResponse::Success(success)));
                    }

                    tracing::debug!(
                        tracker = %redact_tracker_url(&candidate.tracker),
                        "tracker returned no usable peers; trying the next magnet tracker tier"
                    );
                    let fallback = (
                        candidate.order,
                        candidate.tracker,
                        TrackerResponse::Success(success),
                    );
                    if empty_success
                        .as_ref()
                        .is_none_or(|(order, _, _)| fallback.0 < *order)
                    {
                        empty_success = Some(fallback);
                    }
                }
                MagnetTrackerAttempt::Failure { order, error } => {
                    if last_error
                        .as_ref()
                        .is_none_or(|(previous_order, _)| order >= *previous_order)
                    {
                        last_error = Some((order, error));
                    }
                }
            }

            if let Some(candidate) = candidates.next() {
                let was_started = initially_started.contains(&candidate.tracker);
                in_flight.push(self.request_magnet_tracker_candidate(
                    candidate,
                    request,
                    was_started,
                    source_ips,
                ));
            }
        }

        let mut local = self
            .announce_local_trackers(request, source_ips)
            .await
            .into_iter();
        if let Some((tracker, mut success)) = local.next() {
            for (_, additional) in local {
                success.interval = success.interval.min(additional.interval);
                let mut known = success
                    .peers
                    .iter()
                    .map(|peer| (peer.ip.clone(), peer.port))
                    .collect::<HashSet<_>>();
                success.peers.extend(
                    additional
                        .peers
                        .into_iter()
                        .filter(|peer| known.insert((peer.ip.clone(), peer.port))),
                );
            }
            return Ok((tracker, TrackerResponse::Success(success)));
        }

        if let Some((_, tracker, response)) = empty_success {
            return Ok((tracker, response));
        }

        Err(last_error
            .map(|(_, error)| error)
            .unwrap_or_else(|| "torrent has no tracker URL".to_owned())
            .into())
    }

    #[tracing::instrument(skip_all, fields(wire_info_hash = %hex::encode(request.info_hash)))]
    async fn request_magnet_tracker_candidate(
        &self,
        candidate: MagnetTrackerCandidate,
        request: &TrackerRequestParam,
        initially_started: bool,
        source_ips: Option<&[IpAddr]>,
    ) -> MagnetTrackerAttempt {
        let tracker_label = redact_tracker_url(&candidate.tracker);
        if !self.tracker_is_retryable(&candidate.tracker).await {
            self.telemetry.cooling_down(&candidate.tracker);
            return MagnetTrackerAttempt::Failure {
                order: candidate.order,
                error: format!("tracker {tracker_label} is waiting for health retry"),
            };
        }
        let _attempt = self.telemetry.updating(&candidate.tracker);

        let mut candidate_request = request.clone();
        if matches!(
            request.event,
            None | Some(TrackerAnnouncementEvent::Started | TrackerAnnouncementEvent::Paused)
        ) {
            candidate_request.event = if request.event == Some(TrackerAnnouncementEvent::Paused) {
                Some(TrackerAnnouncementEvent::Paused)
            } else if initially_started || self.tracker_was_started(request, &candidate.tracker) {
                None
            } else {
                Some(TrackerAnnouncementEvent::Started)
            };
        }

        let admission = crate::network_budget::TrackerAdmission::default();
        let response = {
            let request_result = admission
                .observe(tokio::time::timeout(
                    MAGNET_TRACKER_ENDPOINT_BUDGET,
                    async {
                        match source_ips {
                            Some(source_ips) => match tracker_protocol(&candidate.tracker)
                                .map_err(|error| std::io::Error::other(error.to_string()))
                            {
                                Ok(TrackerProtocol::Udp) => self
                                    .request_udp_from_sources(
                                        &candidate.tracker,
                                        source_ips,
                                        &candidate_request,
                                    )
                                    .await
                                    .and_then(merge_source_bound_udp_results),
                                Ok(TrackerProtocol::Http) => {
                                    self.request_http_from_sources(
                                        &candidate.tracker,
                                        source_ips,
                                        &candidate_request,
                                    )
                                    .await
                                }
                                Ok(TrackerProtocol::WebSocket) => {
                                    self.request(&candidate.tracker, &candidate_request).await
                                }
                                Err(error) => Err(Box::<dyn std::error::Error>::from(error)),
                            },
                            None => self.request(&candidate.tracker, &candidate_request).await,
                        }
                    },
                ))
                .await;
            match request_result {
                Ok(response) => successful_tracker_response(response),
                Err(_) => Err(TrackerCandidateFailure::Request(format!(
                    "request timed out after {} seconds",
                    MAGNET_TRACKER_ENDPOINT_BUDGET.as_secs()
                ))),
            }
        };
        let success = match response {
            Ok(success) => success,
            Err(TrackerCandidateFailure::Rejected(reason)) => {
                let reason = redact_tracker_error_text(&reason, &candidate.tracker);
                self.telemetry.failure(
                    &candidate.tracker,
                    TrackerTelemetryStatus::Rejected,
                    reason.clone(),
                );
                tracing::warn!(
                    tracker = %tracker_label,
                    %reason,
                    "tracker candidate rejected announce"
                );
                return MagnetTrackerAttempt::Failure {
                    order: candidate.order,
                    error: format!("tracker {tracker_label} rejected announce: {reason}"),
                };
            }
            Err(TrackerCandidateFailure::Request(error)) => {
                let error = redact_tracker_error_text(&error, &candidate.tracker);
                self.telemetry.failure(
                    &candidate.tracker,
                    TrackerTelemetryStatus::Failed,
                    error.clone(),
                );
                tracing::warn!(
                    tracker = %tracker_label,
                    %error,
                    "tracker candidate request failed"
                );
                let failure = MagnetTrackerAttempt::Failure {
                    order: candidate.order,
                    error: format!("tracker {tracker_label} request failed: {error}"),
                };
                if candidate_request.event != Some(TrackerAnnouncementEvent::Stopped)
                    && !admission.local_wait_interrupted()
                {
                    self.record_failed_tracker(&candidate.tracker).await;
                }
                return failure;
            }
        };
        self.telemetry.success(&candidate.tracker, &success);

        let started = matches!(
            candidate_request.event,
            Some(TrackerAnnouncementEvent::Started | TrackerAnnouncementEvent::Paused)
        );
        self.register_started_tracker(&candidate_request, source_ips, &candidate.tracker);
        self.record_successful_tracker(&candidate.tracker).await;

        MagnetTrackerAttempt::Success {
            candidate,
            success,
            started,
        }
    }

    pub async fn request_after_interval<S: TrackerSleeper>(
        &self,
        tracker: &str,
        request: &TrackerRequestParam,
        previous_response: &TrackerResponse,
        sleeper: &S,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        sleeper.sleep(next_announce_delay(previous_response)?).await;
        let mut periodic_request = request.clone();
        periodic_request.event = (request.event == Some(TrackerAnnouncementEvent::Paused))
            .then_some(TrackerAnnouncementEvent::Paused);
        let _attempt = self.telemetry.updating(tracker);
        let response = self.request(tracker, &periodic_request).await;
        match &response {
            Ok(TrackerResponse::Success(success)) => self.telemetry.success(tracker, success),
            Ok(TrackerResponse::Failed(failure)) => self.telemetry.failure(
                tracker,
                TrackerTelemetryStatus::Rejected,
                redact_tracker_error_text(&failure.fail_reason, tracker),
            ),
            Err(error) => self.telemetry.failure(
                tracker,
                TrackerTelemetryStatus::Failed,
                redact_tracker_error_text(&error.to_string(), tracker),
            ),
        }
        response
    }

    #[tracing::instrument(skip_all, fields(wire_info_hash = %hex::encode(request.info_hash)))]
    async fn request_event_to_started_trackers(
        &self,
        tiers: &mut [Vec<String>],
        started_trackers: &mut HashSet<String>,
        source_ips: Option<&[IpAddr]>,
        request: &TrackerRequestParam,
        event: TrackerAnnouncementEvent,
    ) -> Result<Option<(String, TrackerResponse)>, Box<dyn std::error::Error>> {
        let explicit_started = if event == TrackerAnnouncementEvent::Stopped {
            std::mem::take(started_trackers)
        } else {
            started_trackers.clone()
        };
        let key = TrackerSessionKey::from_request(request);
        let registered_started = {
            let mut sessions = self
                .started_tracker_sessions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if event == TrackerAnnouncementEvent::Stopped {
                sessions
                    .remove(&key)
                    .map_or_else(HashSet::new, |session| session.trackers)
            } else if let Some(session) = sessions.get_mut(&key) {
                session.request = request.clone();
                session.source_ips = source_ips.unwrap_or_default().to_vec();
                session.trackers.extend(explicit_started.iter().cloned());
                session.trackers.clone()
            } else if explicit_started.is_empty() {
                HashSet::new()
            } else {
                sessions.insert(
                    key,
                    StartedTrackerSession {
                        request: request.clone(),
                        source_ips: source_ips.unwrap_or_default().to_vec(),
                        trackers: explicit_started.clone(),
                    },
                );
                explicit_started.clone()
            }
        };
        let mut eligible = explicit_started;
        eligible.extend(registered_started);
        let mut seen = HashSet::new();
        let mut eligible_trackers = tiers
            .iter()
            .flatten()
            .filter(|tracker| eligible.remove(*tracker) && seen.insert((*tracker).clone()))
            .cloned()
            .collect::<Vec<_>>();
        let mut outside_tiers = eligible.into_iter().collect::<Vec<_>>();
        outside_tiers.sort_unstable();
        eligible_trackers.extend(outside_tiers);
        if eligible_trackers.is_empty() {
            return Ok(None);
        }

        let mut event_request = request.clone();
        event_request.event = Some(event);
        let requests = eligible_trackers.into_iter().map(|tracker| {
            let event_request = event_request.clone();
            async move {
                let _attempt = self.telemetry.updating(&tracker);
                let admission = crate::network_budget::TrackerAdmission::default();
                let request_result = admission
                    .observe(async {
                        match source_ips {
                            Some(source_ips) => {
                                match tracker_protocol(&tracker).map_err(|error| error.to_string())
                                {
                                    Ok(TrackerProtocol::Udp) => self
                                        .request_udp_from_sources(
                                            &tracker,
                                            source_ips,
                                            &event_request,
                                        )
                                        .await
                                        .and_then(merge_source_bound_udp_results),
                                    Ok(TrackerProtocol::Http) => {
                                        self.request_http_from_sources(
                                            &tracker,
                                            source_ips,
                                            &event_request,
                                        )
                                        .await
                                    }
                                    Ok(TrackerProtocol::WebSocket) => {
                                        self.request(&tracker, &event_request).await
                                    }
                                    Err(error) => Err(std::io::Error::other(error).into()),
                                }
                            }
                            None => self.request(&tracker, &event_request).await,
                        }
                    })
                    .await;
                (
                    tracker,
                    successful_tracker_response(request_result),
                    _attempt,
                    admission,
                )
            }
        });
        let request_results = futures_util::future::join_all(requests).await;

        let mut first_success = None;
        let mut last_error = None;
        for (tracker, response, _attempt, admission) in request_results {
            match response {
                Ok(success) => {
                    self.telemetry.success(&tracker, &success);
                    self.record_successful_lifecycle_tracker(&tracker).await;
                    first_success.get_or_insert((tracker, TrackerResponse::Success(success)));
                }
                Err(TrackerCandidateFailure::Rejected(reason)) => {
                    let tracker_label = redact_tracker_url(&tracker);
                    let reason = redact_tracker_error_text(&reason, &tracker);
                    self.telemetry.failure(
                        &tracker,
                        TrackerTelemetryStatus::Rejected,
                        reason.clone(),
                    );
                    tracing::warn!(
                        tracker = %tracker_label,
                        %reason,
                        event = event.as_str(),
                        "tracker lifecycle event was rejected"
                    );
                    last_error = Some(format!(
                        "tracker {tracker_label} rejected {} announce: {reason}",
                        event.as_str()
                    ));
                }
                Err(TrackerCandidateFailure::Request(error)) => {
                    let tracker_label = redact_tracker_url(&tracker);
                    let error = redact_tracker_error_text(&error, &tracker);
                    self.telemetry
                        .failure(&tracker, TrackerTelemetryStatus::Failed, error.clone());
                    tracing::warn!(
                        tracker = %tracker_label,
                        %error,
                        event = event.as_str(),
                        "tracker lifecycle event request failed"
                    );
                    last_error = Some(format!(
                        "tracker {tracker_label} {} request failed: {error}",
                        event.as_str()
                    ));
                    if event != TrackerAnnouncementEvent::Stopped
                        && !admission.local_wait_interrupted()
                    {
                        self.record_failed_tracker(&tracker).await;
                    }
                }
            }
        }
        let Some((tracker, response)) = first_success else {
            return Err(last_error
                .unwrap_or_else(|| {
                    format!("all started trackers failed {} announce", event.as_str())
                })
                .into());
        };
        for tier in tiers {
            if let Some(index) = tier.iter().position(|candidate| candidate == &tracker) {
                let tracker = tier.remove(index);
                tier.insert(0, tracker);
                break;
            }
        }
        Ok(Some((tracker, response)))
    }

    pub async fn request_completed(
        &self,
        tiers: &mut [Vec<String>],
        started_trackers: &mut HashSet<String>,
        request: &TrackerRequestParam,
        stats: TrackerTransferStats,
    ) -> Result<Option<(String, TrackerResponse)>, Box<dyn std::error::Error>> {
        let mut completed_request = request.clone();
        completed_request.update_transfer_stats(stats);
        let event = if request.event == Some(TrackerAnnouncementEvent::Paused) {
            TrackerAnnouncementEvent::Paused
        } else {
            TrackerAnnouncementEvent::Completed
        };
        self.request_event_to_started_trackers(
            tiers,
            started_trackers,
            None,
            &completed_request,
            event,
        )
        .await
    }

    pub async fn request_completed_from_sources(
        &self,
        tiers: &mut [Vec<String>],
        started_trackers: &mut HashSet<String>,
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
        stats: TrackerTransferStats,
    ) -> Result<Option<(String, TrackerResponse)>, Box<dyn std::error::Error>> {
        let mut completed_request = request.clone();
        completed_request.update_transfer_stats(stats);
        let event = if request.event == Some(TrackerAnnouncementEvent::Paused) {
            TrackerAnnouncementEvent::Paused
        } else {
            TrackerAnnouncementEvent::Completed
        };
        self.request_event_to_started_trackers(
            tiers,
            started_trackers,
            Some(source_ips),
            &completed_request,
            event,
        )
        .await
    }

    pub async fn request_stopped(
        &self,
        tiers: &mut [Vec<String>],
        started_trackers: &mut HashSet<String>,
        request: &TrackerRequestParam,
        stats: TrackerTransferStats,
    ) -> Result<Option<(String, TrackerResponse)>, Box<dyn std::error::Error>> {
        let mut stopped_request = request.clone();
        stopped_request.update_transfer_stats(stats);
        self.request_event_to_started_trackers(
            tiers,
            started_trackers,
            None,
            &stopped_request,
            TrackerAnnouncementEvent::Stopped,
        )
        .await
    }

    pub async fn request_stopped_from_sources(
        &self,
        tiers: &mut [Vec<String>],
        started_trackers: &mut HashSet<String>,
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
        stats: TrackerTransferStats,
    ) -> Result<Option<(String, TrackerResponse)>, Box<dyn std::error::Error>> {
        let mut stopped_request = request.clone();
        stopped_request.update_transfer_stats(stats);
        self.request_event_to_started_trackers(
            tiers,
            started_trackers,
            Some(source_ips),
            &stopped_request,
            TrackerAnnouncementEvent::Stopped,
        )
        .await
    }

    pub async fn request_registered_stopped(
        &self,
        info_hash: [u8; 20],
        peer_id: [u8; 20],
    ) -> Result<Option<(String, TrackerResponse)>, Box<dyn std::error::Error>> {
        let key = TrackerSessionKey { info_hash, peer_id };
        let session = {
            let mut sessions = self
                .started_tracker_sessions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            sessions.remove(&key)
        };
        let Some(session) = session else {
            return Ok(None);
        };
        let mut started_trackers = session.trackers;
        let mut tiers = Vec::<Vec<String>>::new();
        self.request_event_to_started_trackers(
            &mut tiers,
            &mut started_trackers,
            (!session.source_ips.is_empty()).then_some(session.source_ips.as_slice()),
            &session.request,
            TrackerAnnouncementEvent::Stopped,
        )
        .await
    }

    pub async fn request_with_event(
        &self,
        tracker: &str,
        request: &TrackerRequestParam,
        event: TrackerAnnouncementEvent,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let mut event_request = request.clone();
        event_request.event = Some(event);
        self.request(tracker, &event_request).await
    }

    // Keep lifecycle state and async signals explicit: each has distinct ownership,
    // update, and shutdown semantics inside the announce loop.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_periodic_announces<S: TrackerSleeper>(
        &self,
        tracker_tiers: Vec<Vec<String>>,
        started_trackers: HashSet<String>,
        source_ips: Vec<IpAddr>,
        request: &TrackerRequestParam,
        latest_response: TrackerResponse,
        sleeper: &S,
        transfer_stats: tokio::sync::watch::Receiver<TrackerTransferStats>,
        peer_observations: Option<
            tokio::sync::mpsc::UnboundedSender<(String, Vec<crate::tracker::response::PeerInfo>)>,
        >,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        self.run_periodic_announces_with_magnet_mode(
            tracker_tiers,
            started_trackers,
            source_ips,
            request,
            latest_response,
            false,
            sleeper,
            transfer_stats,
            peer_observations,
            shutdown,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run_periodic_announces_with_magnet_mode<S: TrackerSleeper>(
        &self,
        mut tracker_tiers: Vec<Vec<String>>,
        mut started_trackers: HashSet<String>,
        source_ips: Vec<IpAddr>,
        request: &TrackerRequestParam,
        mut latest_response: TrackerResponse,
        magnet_tracker_lifecycle: bool,
        sleeper: &S,
        mut transfer_stats: tokio::sync::watch::Receiver<TrackerTransferStats>,
        peer_observations: Option<
            tokio::sync::mpsc::UnboundedSender<(String, Vec<crate::tracker::response::PeerInfo>)>,
        >,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let mut periodic_request = request.clone();
        periodic_request.event = None;
        let mut completed_announced = request.left == 0;
        let mut stats_open = true;
        let mut announce_loop_error = None;
        'announce: loop {
            periodic_request.update_transfer_stats(*transfer_stats.borrow());
            if *shutdown.borrow() {
                break;
            }
            let delay =
                match next_announce_delay(&latest_response).map_err(|error| error.to_string()) {
                    Ok(delay) => delay,
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            "periodic tracker schedule failed; waiting for shutdown before cleanup"
                        );
                        announce_loop_error = Some(error);
                        while !*shutdown.borrow() {
                            if shutdown.changed().await.is_err() {
                                break;
                            }
                        }
                        break 'announce;
                    }
                };
            let wait = sleeper.sleep(delay);
            tokio::pin!(wait);
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            break 'announce;
                        }
                    }
                    changed = transfer_stats.changed(), if stats_open => {
                        if changed.is_err() {
                            stats_open = false;
                            continue;
                        }
                        let stats = *transfer_stats.borrow();
                        periodic_request.update_transfer_stats(stats);
                        if stats.left == 0 && !completed_announced {
                            let completed_result = if source_ips.is_empty() {
                                self.request_completed(
                                    &mut tracker_tiers,
                                    &mut started_trackers,
                                    &periodic_request,
                                    stats,
                                )
                                .await
                            } else {
                                self.request_completed_from_sources(
                                    &mut tracker_tiers,
                                    &mut started_trackers,
                                    &source_ips,
                                    &periodic_request,
                                    stats,
                                )
                                .await
                            };
                            match completed_result {
                                Ok(Some((tracker, response))) => {
                                    completed_announced = true;
                                    if let (Some(observations), TrackerResponse::Success(success)) =
                                        (&peer_observations, &response)
                                    {
                                        let _ = observations.send((tracker, success.peers.clone()));
                                    }
                                    latest_response = response;
                                }
                                Ok(None) => completed_announced = true,
                                Err(error) => tracing::warn!(%error, "completed tracker announce failed"),
                            }
                        }
                    }
                    _ = &mut wait => {
                        let periodic_result = self
                            .request_periodic_tiers_with_mode(
                                &mut tracker_tiers,
                                &source_ips,
                                &periodic_request,
                                &mut started_trackers,
                                magnet_tracker_lifecycle,
                            )
                            .await;
                        match periodic_result {
                            Ok((tracker, response)) => {
                                if let (
                                    Some(observations),
                                    TrackerResponse::Success(success),
                                ) = (&peer_observations, &response)
                                {
                                    let _ = observations.send((tracker, success.peers.clone()));
                                }
                                latest_response = response;
                            }
                            Err(error) => {
                                let error = error.to_string();
                                tracing::warn!(
                                    %error,
                                    "periodic tracker announce round failed; retrying after the previous interval"
                                );
                            }
                        }
                        break;
                    }
                }
            }
        }

        let stats = *transfer_stats.borrow();
        periodic_request.update_transfer_stats(stats);
        if stats.left == 0 && !completed_announced {
            let completed_result = if source_ips.is_empty() {
                self.request_completed(
                    &mut tracker_tiers,
                    &mut started_trackers,
                    &periodic_request,
                    stats,
                )
                .await
            } else {
                self.request_completed_from_sources(
                    &mut tracker_tiers,
                    &mut started_trackers,
                    &source_ips,
                    &periodic_request,
                    stats,
                )
                .await
            };
            match completed_result {
                Ok(Some((tracker, response))) => {
                    if let (Some(observations), TrackerResponse::Success(success)) =
                        (&peer_observations, &response)
                    {
                        let _ = observations.send((tracker, success.peers.clone()));
                    }
                    latest_response = response;
                }
                Ok(None) => {}
                Err(error) => tracing::warn!(%error, "completed tracker announce failed"),
            }
        }
        if let Err(error) = self
            .request_event_to_started_trackers(
                &mut tracker_tiers,
                &mut started_trackers,
                (!source_ips.is_empty()).then_some(source_ips.as_slice()),
                &periodic_request,
                TrackerAnnouncementEvent::Stopped,
            )
            .await
        {
            tracing::warn!(%error, "stopped tracker announce failed");
        }
        match announce_loop_error {
            Some(error) => Err(error.into()),
            None => Ok(latest_response),
        }
    }
}

impl<C> Drop for TrackerManager<C> {
    fn drop(&mut self) {
        for (_, task) in self
            .webtorrent_tasks
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .drain()
        {
            task.abort();
        }
    }
}

async fn continue_webtorrent_session(
    mut socket: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    request: TrackerRequestParam,
    mut pending_offers: HashMap<[u8; 20], crate::tracker::webtorrent::PendingOffer>,
    mut answers: tokio::task::JoinSet<()>,
    sender: tokio::sync::mpsc::Sender<NegotiatedWebTorrentPeer>,
) {
    let offer_deadline =
        tokio::time::Instant::now() + crate::tracker::webtorrent::NEGOTIATION_TIMEOUT;
    loop {
        let message = tokio::select! {
            _ = tokio::time::sleep_until(offer_deadline), if !pending_offers.is_empty() => {
                pending_offers.clear();
                continue;
            }
            _ = answers.join_next(), if !answers.is_empty() => { continue; }
            message = socket.next() => message,
        };
        let Some(Ok(message)) = message else {
            break;
        };
        let text = match message {
            tokio_tungstenite::tungstenite::Message::Text(text) => text,
            tokio_tungstenite::tungstenite::Message::Close(_) => break,
            _ => continue,
        };
        let Ok(parsed) = crate::tracker::webtorrent::parse_message(&text) else {
            continue;
        };
        match parsed {
            crate::tracker::webtorrent::WebTorrentTrackerMessage::Answer {
                peer_id,
                offer_id: answer_id,
                answer,
            } => {
                let Some(offer) = pending_offers.remove(&answer_id) else {
                    continue;
                };
                let Ok(transport) = offer.accept_answer(answer).await else {
                    continue;
                };
                if sender
                    .send(NegotiatedWebTorrentPeer { peer_id, transport })
                    .await
                    .is_err()
                {
                    return;
                }
            }
            crate::tracker::webtorrent::WebTorrentTrackerMessage::Offer {
                peer_id,
                offer_id,
                offer,
            } => {
                if answers.len() >= WEBTORRENT_OFFERS_PER_ANNOUNCE {
                    continue;
                }
                let Ok(Ok(pending_answer)) = tokio::time::timeout(
                    crate::tracker::webtorrent::NEGOTIATION_TIMEOUT,
                    crate::tracker::webtorrent::accept_offer(offer),
                )
                .await
                else {
                    continue;
                };
                if socket
                    .send(tokio_tungstenite::tungstenite::Message::Text(
                        crate::tracker::webtorrent::answer_message(
                            &request,
                            peer_id,
                            offer_id,
                            &pending_answer.description,
                        )
                        .to_string()
                        .into(),
                    ))
                    .await
                    .is_err()
                {
                    return;
                }
                spawn_webtorrent_answer(&mut answers, pending_answer, peer_id, sender.clone());
            }
            crate::tracker::webtorrent::WebTorrentTrackerMessage::Failure(reason) => {
                tracing::debug!(%reason, "WebTorrent tracker session failed");
                return;
            }
            _ => {}
        }
    }
}

fn spawn_webtorrent_answer(
    answers: &mut tokio::task::JoinSet<()>,
    pending_answer: crate::tracker::webtorrent::PendingAnswer,
    peer_id: [u8; 20],
    sender: tokio::sync::mpsc::Sender<NegotiatedWebTorrentPeer>,
) {
    answers.spawn(async move {
        let _ = tokio::time::timeout(
            crate::tracker::webtorrent::NEGOTIATION_TIMEOUT,
            async move {
                let transport = match pending_answer.wait_transport().await {
                    Ok(transport) => transport,
                    Err(_) => return,
                };
                let _ = sender
                    .send(NegotiatedWebTorrentPeer { peer_id, transport })
                    .await;
            },
        )
        .await;
    });
}

fn unix_time_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

impl TrackerRequestParam {
    fn append_to_url(&self, url: &mut Url) -> Result<(), Box<dyn std::error::Error>> {
        if self.port == 0 {
            return Err("tracker announce port must be greater than zero".into());
        }

        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("port", &self.port.to_string())
                .append_pair("uploaded", &self.uploaded.to_string())
                .append_pair("downloaded", &self.downloaded.to_string())
                .append_pair("left", &self.left.to_string())
                .append_pair("compact", "1");

            if let Some(ip) = self.ip.as_ref().filter(|ip| !ip.is_empty()) {
                query.append_pair("ip", ip);
            }

            if let Some(event) = self.event.as_ref() {
                query.append_pair("event", event.as_str());
            }
        }

        let mut query = url.query().unwrap_or_default().to_string();
        if !query.is_empty() {
            query.push('&');
        }
        query.push_str("info_hash=");
        query.push_str(&urlencoding::encode_binary(&self.info_hash));
        query.push_str("&peer_id=");
        query.push_str(&urlencoding::encode_binary(&self.peer_id));
        url.set_query(Some(&query));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::io::{self, Write};
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

    struct CapturedLogWriter(Arc<Mutex<Vec<u8>>>);

    impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for CapturedLogs {
        type Writer = CapturedLogWriter;

        fn make_writer(&'writer self) -> Self::Writer {
            CapturedLogWriter(Arc::clone(&self.0))
        }
    }

    impl Write for CapturedLogWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn tracker_protocol_recognizes_http_udp_and_webtorrent() {
        assert_eq!(
            tracker_protocol("http://tracker.example/announce").unwrap(),
            TrackerProtocol::Http
        );
        assert_eq!(
            tracker_protocol("https://tracker.example/announce").unwrap(),
            TrackerProtocol::Http
        );
        assert_eq!(
            tracker_protocol("udp://tracker.example:6969/announce").unwrap(),
            TrackerProtocol::Udp
        );
        assert_eq!(
            tracker_protocol("wss://tracker.example/announce").unwrap(),
            TrackerProtocol::WebSocket
        );
    }

    #[tokio::test]
    async fn websocket_cancelled_announce_releases_offers() {
        use crate::tracker::webtorrent::tests::{assert_candidates_released, candidate_addresses};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker = format!("ws://{}", listener.local_addr().unwrap());
        let (offered, received) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let message = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let value: serde_json::Value = serde_json::from_str(&message).unwrap();
            let sdp = value["offers"][0]["offer"]["sdp"]
                .as_str()
                .unwrap()
                .to_owned();
            offered
                .send(candidate_addresses(
                    &crate::tracker::webtorrent::SignalDescription {
                        kind: "offer".into(),
                        sdp,
                    },
                ))
                .unwrap();
            // Deliberately never send the interval response.
            let _ = socket.next().await;
        });
        let manager = TrackerManager::new();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut announcing = Box::pin(manager.request(&tracker, &request));
        let addresses = tokio::select! {
            addresses = received => addresses.unwrap(),
            result = &mut announcing => panic!("announce ended prematurely: {result:?}"),
        };
        drop(announcing);
        assert_candidates_released(&addresses).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn websocket_stop_releases_offers_even_when_tracker_is_offline() {
        use crate::tracker::webtorrent::tests::{assert_candidates_released, candidate_addresses};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker = format!("ws://{}", listener.local_addr().unwrap());
        let (offered, received) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(listener);
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let message = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let value: serde_json::Value = serde_json::from_str(&message).unwrap();
            let sdp = value["offers"][0]["offer"]["sdp"]
                .as_str()
                .unwrap()
                .to_owned();
            offered
                .send(candidate_addresses(
                    &crate::tracker::webtorrent::SignalDescription {
                        kind: "offer".into(),
                        sdp,
                    },
                ))
                .unwrap();
            socket
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    r#"{"action":"announce","interval":120}"#.into(),
                ))
                .await
                .unwrap();
            let _ = socket.next().await;
        });
        let manager = TrackerManager::new();
        let mut request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        manager.request(&tracker, &request).await.unwrap();
        let addresses = received.await.unwrap();
        request.event = Some(TrackerAnnouncementEvent::Stopped);
        assert!(manager.request(&tracker, &request).await.is_err());
        assert_candidates_released(&addresses).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn websocket_unanswered_offers_expire_while_tracker_stays_connected() {
        use crate::tracker::webtorrent::tests::{assert_candidates_released, candidate_addresses};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker = format!("ws://{}", listener.local_addr().unwrap());
        let (offered, received) = tokio::sync::oneshot::channel();
        let (finish, finished) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let message = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let value: serde_json::Value = serde_json::from_str(&message).unwrap();
            let sdp = value["offers"][0]["offer"]["sdp"]
                .as_str()
                .unwrap()
                .to_owned();
            offered
                .send(candidate_addresses(
                    &crate::tracker::webtorrent::SignalDescription {
                        kind: "offer".into(),
                        sdp,
                    },
                ))
                .unwrap();
            socket
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    r#"{"action":"announce","interval":120}"#.into(),
                ))
                .await
                .unwrap();
            let _ = finished.await;
            drop(socket);
        });
        let manager = TrackerManager::new();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        manager.request(&tracker, &request).await.unwrap();
        let addresses = received.await.unwrap();
        tokio::task::yield_now().await;
        tokio::time::pause();
        tokio::time::advance(
            crate::tracker::webtorrent::NEGOTIATION_TIMEOUT + Duration::from_secs(1),
        )
        .await;
        tokio::task::yield_now().await;
        tokio::time::resume();
        assert_candidates_released(&addresses).await;
        assert!(
            manager
                .webtorrent_tasks
                .lock()
                .unwrap()
                .values()
                .all(|task| !task.is_finished())
        );
        let _ = finish.send(());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn websocket_tracker_sends_announce_and_reads_interval() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let message = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let value: serde_json::Value = serde_json::from_str(&message).unwrap();
            assert_eq!(value["action"], "announce");
            assert_eq!(value["event"], "started");
            socket
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    r#"{"action":"announce","interval":120,"complete":1,"incomplete":2}"#.into(),
                ))
                .await
                .unwrap();
        });
        let manager = TrackerManager::new();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let response = manager
            .request(&format!("ws://{address}"), &request)
            .await
            .unwrap();
        assert_eq!(
            next_announce_delay(&response).unwrap(),
            Duration::from_secs(120)
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn websocket_tracker_relays_a_webtorrent_data_channel() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (established, both_ready) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (first_stream, _) = listener.accept().await.unwrap();
            let (second_stream, _) = listener.accept().await.unwrap();
            let mut first = tokio_tungstenite::accept_async(first_stream).await.unwrap();
            let mut second = tokio_tungstenite::accept_async(second_stream)
                .await
                .unwrap();
            let first_announce: serde_json::Value =
                serde_json::from_str(&first.next().await.unwrap().unwrap().into_text().unwrap())
                    .unwrap();
            let second_announce: serde_json::Value =
                serde_json::from_str(&second.next().await.unwrap().unwrap().into_text().unwrap())
                    .unwrap();
            let interval = tokio_tungstenite::tungstenite::Message::Text(
                r#"{"action":"announce","interval":120}"#.into(),
            );
            first.send(interval.clone()).await.unwrap();
            second.send(interval).await.unwrap();

            let offered = &first_announce["offers"][0];
            second
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    serde_json::json!({
                        "action": "announce",
                        "peer_id": first_announce["peer_id"],
                        "offer_id": offered["offer_id"],
                        "offer": offered["offer"],
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            let answer: serde_json::Value =
                serde_json::from_str(&second.next().await.unwrap().unwrap().into_text().unwrap())
                    .unwrap();
            assert_eq!(answer["to_peer_id"], first_announce["peer_id"]);
            first
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    serde_json::json!({
                        "action": "announce",
                        "peer_id": second_announce["peer_id"],
                        "offer_id": answer["offer_id"],
                        "answer": answer["answer"],
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            // Closing signaling cancels outstanding answers. Keep the fixture
            // alive until both transports have actually been delivered.
            let _ = both_ready.await;
        });

        let first = TrackerManager::new();
        let second = TrackerManager::new();
        let mut first_peers = first.take_webtorrent_sessions().await.unwrap();
        let mut second_peers = second.take_webtorrent_sessions().await.unwrap();
        let request = |peer_id| TrackerRequestParam {
            info_hash: [7; 20],
            peer_id,
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let tracker = format!("ws://{address}");
        let first_request = request([1; 20]);
        let second_request = request([2; 20]);
        let (first_response, second_response) = tokio::join!(
            first.request(&tracker, &first_request),
            second.request(&tracker, &second_request)
        );
        first_response.unwrap();
        second_response.unwrap();
        let first_peer = tokio::time::timeout(Duration::from_secs(10), first_peers.recv())
            .await
            .unwrap()
            .unwrap();
        let second_peer = tokio::time::timeout(Duration::from_secs(10), second_peers.recv())
            .await
            .unwrap()
            .unwrap();
        established.send(()).unwrap();
        assert_eq!(first_peer.peer_id, [2; 20]);
        assert_eq!(second_peer.peer_id, [1; 20]);
        let establish = |transport, expected_peer_id, local_peer_id| {
            crate::peer::session::establish_outbound_peer_session_with_policy(
                transport,
                Some(expected_peer_id),
                [7; 20],
                local_peer_id,
                None,
                Some(6881),
                None,
                true,
                false,
                &[],
                1024 * 1024,
                Duration::from_secs(5),
                Duration::from_secs(5),
            )
        };
        let (first_session, second_session) = tokio::join!(
            establish(first_peer.transport, [2; 20], [1; 20]),
            establish(second_peer.transport, [1; 20], [2; 20])
        );
        assert_eq!(first_session.unwrap().0.peer_id, [2; 20]);
        assert_eq!(second_session.unwrap().0.peer_id, [1; 20]);
        server.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn udp_tracker_request_has_total_budget_including_client_lock() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let tracker = "udp://127.0.0.1:6969/private/passkey?token=secret";
            let manager = TrackerManager::new();
            let client = manager.udp_client_for_tracker(tracker).await;
            let _held = client.lock().await;
            let request = TrackerRequestParam {
                info_hash: [1; 20],
                peer_id: [2; 20],
                ip: None,
                port: 6881,
                uploaded: 0,
                downloaded: 0,
                left: 1,
                event: Some(TrackerAnnouncementEvent::Started),
            };
            let started = tokio::time::Instant::now();

            let error = manager
                .request(tracker, &request)
                .await
                .unwrap_err()
                .to_string();

            assert_eq!(started.elapsed(), UDP_TRACKER_TOTAL_TIMEOUT);
            assert!(error.contains("timed out after 30 seconds"));
            assert!(!error.contains("passkey"));
            assert!(!error.contains("secret"));
        })
        .await;
    }

    #[tokio::test]
    async fn tracker_rejection_redacts_echoed_secret_but_keeps_reason() {
        let tracker =
            "https://alice:password@tracker.example/private/passkey?token=very-secret#fragment";
        let reason = format!("authorization failed for {tracker}");
        let response = format!("d14:failure reason{}:{}e", reason.len(), reason);
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: response.into_bytes(),
        });
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut tiers = [vec![tracker.to_owned()]];

        let error = manager
            .request_tiers(&mut tiers, &request, &mut HashSet::new())
            .await
            .unwrap_err()
            .to_string();

        assert!(error.contains("authorization failed"));
        for secret in ["alice", "password", "private", "passkey", "very-secret"] {
            assert!(!error.contains(secret));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn tracker_rejection_redacts_partial_secret_echoes_in_error_and_log() {
        let tracker = "https://alice%2Bops:password%2Fvalue@tracker.example/api/team/passkey%2Fdecoded/announce?token=query%2Fdecoded";
        let reason = "authorization failed for passkey%2Fdecoded, passkey/decoded, query%2Fdecoded, and query/decoded; quota expired";
        let response = format!("d14:failure reason{}:{}e", reason.len(), reason);
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: response.into_bytes(),
        });
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut tiers = [vec![tracker.to_owned()]];
        let captured = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(captured.clone())
            .finish();
        let subscriber_guard = tracing::subscriber::set_default(subscriber);

        let error = manager
            .request_tiers(&mut tiers, &request, &mut HashSet::new())
            .await
            .unwrap_err()
            .to_string();
        drop(subscriber_guard);
        let rendered = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();

        for output in [&error, &rendered] {
            assert!(output.contains("authorization failed"));
            assert!(output.contains("quota expired"));
            for secret in [
                "passkey%2Fdecoded",
                "passkey/decoded",
                "query%2Fdecoded",
                "query/decoded",
            ] {
                assert!(!output.contains(secret), "leaked {secret} in {output}");
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn tracker_transport_error_redacts_partial_secret_echoes_in_error_and_log() {
        let tracker = "https://alice%2Bops:password%2Fvalue@tracker.example/api/team/passkey%2Fdecoded/announce?token=query%2Fdecoded";
        let message = "transport refused alice+ops, password/value, passkey%2Fdecoded, passkey/decoded, query%2Fdecoded, and query/decoded; connection reset";
        let manager = TrackerManager::with_client(TieredTrackerHttpClient {
            responses: Mutex::new(VecDeque::from([Err(message)])),
            urls: Arc::new(Mutex::new(Vec::new())),
        });
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut tiers = [vec![tracker.to_owned()]];
        let captured = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(captured.clone())
            .finish();
        let subscriber_guard = tracing::subscriber::set_default(subscriber);

        let error = manager
            .request_tiers(&mut tiers, &request, &mut HashSet::new())
            .await
            .unwrap_err()
            .to_string();
        drop(subscriber_guard);
        let rendered = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();

        for output in [&error, &rendered] {
            assert!(output.contains("transport refused"));
            assert!(output.contains("connection reset"));
            for secret in [
                "alice+ops",
                "password/value",
                "passkey%2Fdecoded",
                "passkey/decoded",
                "query%2Fdecoded",
                "query/decoded",
            ] {
                assert!(!output.contains(secret), "leaked {secret} in {output}");
            }
        }
    }

    #[test]
    fn bep21_partial_seed_http_announce_uses_paused_event() {
        let mut request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 10,
            left: 0,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        request.mark_partial_seed(true);
        let mut url = Url::parse("https://tracker.example/announce").unwrap();
        request.append_to_url(&mut url).unwrap();
        assert!(
            url.query_pairs()
                .any(|(key, value)| key == "event" && value == "paused")
        );
    }

    #[test]
    fn tracker_protocol_rejects_unknown_or_invalid_url() {
        assert!(tracker_protocol("ftp://tracker.example/announce").is_err());
        assert!(tracker_protocol("not a URL").is_err());
    }

    struct MockTrackerHttpClient {
        response: Vec<u8>,
    }

    impl TrackerHttpClient for MockTrackerHttpClient {
        async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            Ok(self.response.clone())
        }
    }

    struct RecordingTrackerHttpClient {
        response: Vec<u8>,
        urls: Arc<Mutex<Vec<Url>>>,
    }

    struct BlockingFirstTrackerHttpClient {
        urls: Arc<Mutex<Vec<Url>>>,
        release_first: Arc<tokio::sync::Notify>,
    }

    struct BlockingStoppedTrackerHttpClient {
        urls: Arc<Mutex<Vec<Url>>>,
        stopped_started: Arc<tokio::sync::Notify>,
        release_stopped: Arc<tokio::sync::Notify>,
    }

    struct FailingTrackerHttpClient {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TrackerHttpClient for FailingTrackerHttpClient {
        async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err("tracker transport failed".into())
        }
    }

    struct SourceAwareTrackerHttpClient {
        requests: Arc<Mutex<Vec<(IpAddr, Url)>>>,
    }

    impl TrackerHttpClient for SourceAwareTrackerHttpClient {
        async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            Err("default HTTP path is not expected".into())
        }

        fn get_from(
            &self,
            url: Url,
            source_ip: IpAddr,
        ) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            self.requests.lock().unwrap().push((source_ip, url));
            async move {
                let IpAddr::V4(source_ip) = source_ip else {
                    return Err("IPv6 source is offline".into());
                };
                let interval = match source_ip.octets()[3] {
                    1 => 1800,
                    2 => 900,
                    _ => return Err("source is offline".into()),
                };
                let mut response = format!("d8:intervali{interval}e5:peers6:").into_bytes();
                response.extend_from_slice(&[192, 0, 2, 10, 0x1a, 0xe1]);
                response.push(b'e');
                Ok(response)
            }
        }
    }

    impl TrackerHttpClient for RecordingTrackerHttpClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let response = self.response.clone();
            let urls = Arc::clone(&self.urls);
            async move {
                urls.lock().unwrap().push(url);
                Ok(response)
            }
        }
    }

    impl TrackerHttpClient for BlockingFirstTrackerHttpClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let urls = Arc::clone(&self.urls);
            let release_first = Arc::clone(&self.release_first);
            async move {
                let blocks = url.host_str() == Some("first-started");
                urls.lock().unwrap().push(url);
                if blocks {
                    release_first.notified().await;
                }
                Ok(b"d8:intervali30e5:peerslee".to_vec())
            }
        }
    }

    impl TrackerHttpClient for BlockingStoppedTrackerHttpClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let urls = Arc::clone(&self.urls);
            let stopped_started = Arc::clone(&self.stopped_started);
            let release_stopped = Arc::clone(&self.release_stopped);
            async move {
                let is_stopped = url
                    .query_pairs()
                    .any(|(key, value)| key == "event" && value == "stopped");
                urls.lock().unwrap().push(url);
                if is_stopped {
                    stopped_started.notify_one();
                    release_stopped.notified().await;
                }
                Ok(b"d8:intervali30e5:peerslee".to_vec())
            }
        }
    }

    struct TieredTrackerHttpClient {
        responses: Mutex<VecDeque<Result<Vec<u8>, &'static str>>>,
        urls: Arc<Mutex<Vec<Url>>>,
    }

    struct ActiveTrackerRequest {
        active: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Drop for ActiveTrackerRequest {
        fn drop(&mut self) {
            self.active
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    struct LateWinnerTrackerHttpClient {
        winner_index: usize,
        pending_before_winner: bool,
        started_calls: Arc<Mutex<Vec<usize>>>,
        stopped_calls: Arc<Mutex<Vec<usize>>>,
        active: Arc<std::sync::atomic::AtomicUsize>,
        max_active: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TrackerHttpClient for LateWinnerTrackerHttpClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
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
            let pending_before_winner = self.pending_before_winner;
            let started_calls = Arc::clone(&self.started_calls);
            let stopped_calls = Arc::clone(&self.stopped_calls);
            let active = Arc::clone(&self.active);
            let max_active = Arc::clone(&self.max_active);
            async move {
                if event.as_deref() == Some("stopped") {
                    stopped_calls.lock().unwrap().push(tracker_index);
                    return Ok(b"d8:intervali60e5:peers0:e".to_vec());
                }
                started_calls.lock().unwrap().push(tracker_index);
                let active_count = active.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                max_active.fetch_max(active_count, std::sync::atomic::Ordering::SeqCst);
                let _active_request = ActiveTrackerRequest { active };
                if tracker_index == winner_index {
                    return Ok([
                        b"d8:intervali60e5:peers6:".as_slice(),
                        &[192, 0, 2, 58, 0x1a, 0xe1],
                        b"e",
                    ]
                    .concat());
                }
                if !pending_before_winner && tracker_index < winner_index {
                    return Ok(b"d8:intervali60e5:peers0:e".to_vec());
                }
                std::future::pending::<Result<Vec<u8>, Box<dyn Error>>>().await
            }
        }
    }

    struct OutOfOrderEmptyTrackerHttpClient;

    struct DelayedPublicTrackerHttpClient {
        active: Arc<std::sync::atomic::AtomicUsize>,
        max_active: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct FirstEmptyThenPendingTrackerHttpClient;

    struct WinnerThenBoundedFallbackTrackerHttpClient {
        first_winner_returned: std::sync::atomic::AtomicBool,
    }

    impl TrackerHttpClient for OutOfOrderEmptyTrackerHttpClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let is_first = url.host_str() == Some("first-empty.example");
            async move {
                if is_first {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    Ok(b"d8:intervali111e5:peers0:e".to_vec())
                } else {
                    Ok(b"d8:intervali222e5:peers0:e".to_vec())
                }
            }
        }
    }

    impl TrackerHttpClient for DelayedPublicTrackerHttpClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let tracker_index = url
                .host_str()
                .and_then(|host| host.strip_prefix("tracker-"))
                .and_then(|host| host.strip_suffix(".example"))
                .and_then(|index| index.parse::<usize>().ok())
                .unwrap();
            let active = Arc::clone(&self.active);
            let max_active = Arc::clone(&self.max_active);
            async move {
                let active_count = active.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                max_active.fetch_max(active_count, std::sync::atomic::Ordering::SeqCst);
                let _active_request = ActiveTrackerRequest { active };
                if tracker_index <= 16 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    return Ok(b"d8:intervali60e5:peers0:e".to_vec());
                }
                if tracker_index == 18 {
                    return Ok([
                        b"d8:intervali60e5:peers6:".as_slice(),
                        &[192, 0, 2, 18, 0x1a, 0xe1],
                        b"e",
                    ]
                    .concat());
                }
                Ok(b"d8:intervali60e5:peers0:e".to_vec())
            }
        }
    }

    impl TrackerHttpClient for FirstEmptyThenPendingTrackerHttpClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let is_first = url.host_str() == Some("tracker-1.example");
            async move {
                if is_first {
                    Ok(b"d8:intervali45e5:peers0:e".to_vec())
                } else {
                    std::future::pending::<Result<Vec<u8>, Box<dyn Error>>>().await
                }
            }
        }
    }

    impl TrackerHttpClient for WinnerThenBoundedFallbackTrackerHttpClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let tracker_index = url
                .host_str()
                .and_then(|host| host.strip_prefix("tracker-"))
                .and_then(|host| host.strip_suffix(".example"))
                .and_then(|index| index.parse::<usize>().ok())
                .expect("test tracker host must contain its index");
            let first_winner = tracker_index == 1
                && !self
                    .first_winner_returned
                    .swap(true, std::sync::atomic::Ordering::SeqCst);
            async move {
                if first_winner || tracker_index == 58 {
                    return Ok([
                        b"d8:intervali60e5:peers6:".as_slice(),
                        &[192, 0, 2, u8::try_from(tracker_index).unwrap(), 0x1a, 0xe1],
                        b"e",
                    ]
                    .concat());
                }
                std::future::pending::<Result<Vec<u8>, Box<dyn Error>>>().await
            }
        }
    }

    fn indexed_tracker_tiers(count: usize) -> Vec<Vec<String>> {
        (1..=count)
            .map(|index| vec![format!("http://tracker-{index}.example/announce")])
            .collect()
    }

    fn magnet_started_request() -> TrackerRequestParam {
        TrackerRequestParam {
            info_hash: [91; 20],
            peer_id: [92; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn magnet_bootstrap_attempts_tracker_58_with_at_most_16_in_flight() {
        exercise_tracker_58_window().await;
    }

    #[tokio::test]
    async fn magnet_bootstrap_window_is_independent_of_unrelated_process_admission() {
        const MARKER: &str = "RBITTORRENT_TRACKER_WINDOW_ADMISSION_CHILD";
        let full_name = concat!(
            module_path!(),
            "::magnet_bootstrap_window_is_independent_of_unrelated_process_admission"
        );
        let (_, test_name) = full_name.split_once("::").unwrap();
        if std::env::var(MARKER).ok().as_deref() == Some(test_name) {
            // Keep every same-key process slot occupied throughout the fixture.
            // This deterministically models unrelated tests sharing its wire hash.
            let mut held = Vec::new();
            for _ in 0..16 {
                held.push(
                    crate::network_budget::process()
                        .tracker
                        .acquire(magnet_started_request().info_hash)
                        .await,
                );
            }
            tokio::time::pause();
            exercise_tracker_58_window().await;
            drop(held);
            return;
        }

        // Only the child pauses time. The parent enforces a real process deadline
        // and never consumes global permits belonging to neighboring libtests.
        use tokio::io::AsyncReadExt;
        let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
            .env(MARKER, test_name)
            .kill_on_drop(true)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = command.spawn().unwrap();
        async fn capture<R: tokio::io::AsyncRead + Unpin>(
            mut reader: R,
            bytes: Arc<std::sync::Mutex<Vec<u8>>>,
        ) -> std::io::Result<()> {
            let mut buffer = [0_u8; 4096];
            loop {
                let length = reader.read(&mut buffer).await?;
                if length == 0 {
                    return Ok(());
                }
                bytes.lock().unwrap().extend_from_slice(&buffer[..length]);
            }
        }
        async fn finish_capture(mut task: tokio::task::JoinHandle<std::io::Result<()>>) -> String {
            match tokio::time::timeout(std::time::Duration::from_secs(2), &mut task).await {
                Ok(result) => format!("{result:?}"),
                Err(_) => {
                    task.abort();
                    let _ = task.await;
                    "capture deadline exceeded; partial output retained".to_owned()
                }
            }
        }
        let stdout_bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let stderr_bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let stdout_task = tokio::spawn(capture(
            child.stdout.take().unwrap(),
            Arc::clone(&stdout_bytes),
        ));
        let stderr_task = tokio::spawn(capture(
            child.stderr.take().unwrap(),
            Arc::clone(&stderr_bytes),
        ));
        let waited = tokio::time::timeout(std::time::Duration::from_secs(20), child.wait()).await;
        let reap = if waited.is_err() {
            let killed = child.start_kill();
            let reaped =
                tokio::time::timeout(std::time::Duration::from_secs(5), child.wait()).await;
            Some(format!("kill={killed:?}, reap={reaped:?}"))
        } else {
            None
        };
        let (stdout_read, stderr_read) =
            tokio::join!(finish_capture(stdout_task), finish_capture(stderr_task),);
        let stdout = String::from_utf8_lossy(&stdout_bytes.lock().unwrap()).into_owned();
        let stderr = String::from_utf8_lossy(&stderr_bytes.lock().unwrap()).into_owned();
        let status = waited
            .unwrap_or_else(|_| {
                panic!(
                    "isolated tracker window regression exceeded its process deadline; {reap:?}; \
                     stdout read={stdout_read:?}, stderr read={stderr_read:?}: {stdout}\n{stderr}"
                )
            })
            .unwrap_or_else(|error| panic!("child wait failed: {error}: {stdout}\n{stderr}"));
        assert!(
            status.success(),
            "child failed; stdout read={stdout_read:?}, stderr read={stderr_read:?}: {stdout}\n{stderr}"
        );
        assert!(
            stdout.contains("1 passed"),
            "exact child filter did not run its regression: {stdout}\n{stderr}"
        );
    }

    async fn exercise_tracker_58_window() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let started_calls = Arc::new(Mutex::new(Vec::new()));
            let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let max_active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let manager = TrackerManager::with_client(LateWinnerTrackerHttpClient {
                winner_index: 58,
                pending_before_winner: true,
                started_calls: Arc::clone(&started_calls),
                stopped_calls: Arc::new(Mutex::new(Vec::new())),
                active: Arc::clone(&active),
                max_active: Arc::clone(&max_active),
            });
            let mut tiers = indexed_tracker_tiers(64);
            let mut started = HashSet::new();
            let request = magnet_started_request();
            let began = tokio::time::Instant::now();

            let (selected, response) = tokio::time::timeout(
                Duration::from_secs(20),
                manager.request_magnet_bootstrap_tiers(&mut tiers, &request, &mut started),
            )
            .await
            .expect("tracker 58 must be reached within the magnet budget")
            .unwrap_or_else(|error| {
                panic!(
                    "tracker 58 failed: {error}; started={:?}, max_active={}, active={}, elapsed={:?}",
                    started_calls.lock().unwrap(),
                    max_active.load(std::sync::atomic::Ordering::SeqCst),
                    active.load(std::sync::atomic::Ordering::SeqCst),
                    began.elapsed(),
                )
            });

            assert_eq!(selected, "http://tracker-58.example/announce");
            assert!(matches!(response, TrackerResponse::Success(_)));
            assert!(started.contains(&selected));
            assert!(started_calls.lock().unwrap().contains(&58));
            assert!(began.elapsed() >= Duration::from_secs(9));
            assert!(began.elapsed() < Duration::from_secs(12));
            assert_eq!(max_active.load(std::sync::atomic::Ordering::SeqCst), 16);
            assert_eq!(active.load(std::sync::atomic::Ordering::SeqCst), 0);
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn magnet_bootstrap_refills_window_after_three_second_endpoint_timeout() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let started_calls = Arc::new(Mutex::new(Vec::new()));
            let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let max_active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let manager = TrackerManager::with_client(LateWinnerTrackerHttpClient {
                winner_index: 17,
                pending_before_winner: true,
                started_calls: Arc::clone(&started_calls),
                stopped_calls: Arc::new(Mutex::new(Vec::new())),
                active,
                max_active,
            });
            let mut tiers = indexed_tracker_tiers(17);
            let request = magnet_started_request();
            let began = tokio::time::Instant::now();

            let (selected, _) = manager
                .request_magnet_bootstrap_tiers(&mut tiers, &request, &mut HashSet::new())
                .await
                .unwrap();

            assert_eq!(selected, "http://tracker-17.example/announce");
            assert_eq!(began.elapsed(), Duration::from_secs(3));
            assert!(started_calls.lock().unwrap().contains(&17));
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn magnet_bootstrap_uses_earliest_ordered_empty_success_as_fallback() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let manager = TrackerManager::with_client(OutOfOrderEmptyTrackerHttpClient);
            let first = "http://first-empty.example/announce".to_owned();
            let second = "http://second-empty.example/announce".to_owned();
            let mut tiers = vec![vec![first.clone()], vec![second]];
            let request = magnet_started_request();

            let (selected, response) = manager
                .request_magnet_bootstrap_tiers(&mut tiers, &request, &mut HashSet::new())
                .await
                .unwrap();

            assert_eq!(selected, first);
            let TrackerResponse::Success(success) = response else {
                panic!("expected empty tracker success")
            };
            assert_eq!(success.interval, 111);
            assert!(success.peers.is_empty());
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn periodic_magnet_round_accepts_real_empty_success_without_waiting_for_pending_peers() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let manager = TrackerManager::with_client(FirstEmptyThenPendingTrackerHttpClient);
            let mut tiers = indexed_tracker_tiers(64);
            let request = magnet_started_request();
            let began = tokio::time::Instant::now();

            let (_, response) = tokio::time::timeout(
                Duration::from_secs(1),
                manager.request_periodic_tiers_with_mode(
                    &mut tiers,
                    &[],
                    &request,
                    &mut HashSet::new(),
                    true,
                ),
            )
            .await
            .expect("a real empty success is sufficient for a periodic announce")
            .unwrap();

            let TrackerResponse::Success(success) = response else {
                panic!("expected periodic tracker success")
            };
            assert_eq!(success.interval, 45);
            assert!(success.peers.is_empty());
            assert!(began.elapsed() < Duration::from_secs(1));
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn non_magnet_periodic_round_preserves_sequential_tier_order() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let manager = TrackerManager::with_client(OutOfOrderEmptyTrackerHttpClient);
            let first = "http://first-empty.example/announce".to_owned();
            let mut tiers = vec![
                vec![first.clone()],
                vec!["http://second-empty.example/announce".to_owned()],
            ];
            let request = magnet_started_request();
            let began = tokio::time::Instant::now();

            let (selected, _) = manager
                .request_periodic_tiers_with_mode(
                    &mut tiers,
                    &[],
                    &request,
                    &mut HashSet::new(),
                    false,
                )
                .await
                .unwrap();

            assert_eq!(selected, first);
            assert_eq!(began.elapsed(), Duration::from_secs(2));
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn magnet_replenishment_falls_back_within_budget_after_previous_winner_stalls() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let manager = TrackerManager::with_client(WinnerThenBoundedFallbackTrackerHttpClient {
                first_winner_returned: std::sync::atomic::AtomicBool::new(false),
            });
            let mut tiers = indexed_tracker_tiers(64);
            let request = magnet_started_request();
            let mut started = HashSet::new();

            let (first, _) = manager
                .request_magnet_bootstrap_tiers(&mut tiers, &request, &mut started)
                .await
                .unwrap();
            assert_eq!(first, "http://tracker-1.example/announce");

            let began = tokio::time::Instant::now();
            let (fallback, response) = tokio::time::timeout(
                MAGNET_TRACKER_ROUND_BUDGET,
                manager.request_magnet_bootstrap_tiers(&mut tiers, &request, &mut started),
            )
            .await
            .expect("magnet replenishment must retain a bounded fallback")
            .unwrap();

            assert_eq!(fallback, "http://tracker-58.example/announce");
            assert!(matches!(response, TrackerResponse::Success(_)));
            assert!(began.elapsed() >= Duration::from_secs(9));
            assert!(began.elapsed() < Duration::from_secs(12));
        })
        .await;
    }

    #[tokio::test]
    async fn magnet_successful_started_trackers_are_registered_for_stopped() {
        let stopped_calls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(LateWinnerTrackerHttpClient {
            winner_index: 5,
            pending_before_winner: false,
            started_calls: Arc::new(Mutex::new(Vec::new())),
            stopped_calls: Arc::clone(&stopped_calls),
            active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            max_active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        });
        let mut tiers = indexed_tracker_tiers(5);
        let mut started = HashSet::new();
        let request = magnet_started_request();

        manager
            .request_magnet_bootstrap_tiers(&mut tiers, &request, &mut started)
            .await
            .unwrap();
        manager
            .request_registered_stopped(request.info_hash, request.peer_id)
            .await
            .unwrap();

        assert_eq!(started.len(), 5);
        let stopped = stopped_calls
            .lock()
            .unwrap()
            .iter()
            .copied()
            .collect::<HashSet<_>>();
        assert_eq!(stopped, HashSet::from([1, 2, 3, 4, 5]));
    }

    #[tokio::test]
    async fn source_bound_magnet_bootstrap_never_uses_default_http_path() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(SourceAwareTrackerHttpClient {
            requests: Arc::clone(&requests),
        });
        let tracker = "http://source-bound.example/announce".to_owned();
        let mut tiers = vec![vec![tracker.clone()]];
        let mut started = HashSet::new();
        let request = magnet_started_request();
        let source_ips = [
            "192.0.2.1".parse().unwrap(),
            "192.0.2.2".parse().unwrap(),
            "192.0.2.3".parse().unwrap(),
        ];

        let (selected, response) = manager
            .request_magnet_bootstrap_tiers_from_sources(
                &mut tiers,
                &source_ips,
                &request,
                &mut started,
            )
            .await
            .unwrap();

        assert_eq!(selected, tracker);
        assert!(started.contains(&selected));
        assert!(matches!(response, TrackerResponse::Success(_)));
        assert_eq!(requests.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn source_bound_udp_magnet_race_is_not_blocked_by_another_endpoint() {
        let stalled_tracker = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let stalled_address = stalled_tracker.local_addr().unwrap();
        let (stalled_seen_sender, stalled_seen_receiver) = tokio::sync::oneshot::channel();
        let stalled_server = tokio::spawn(async move {
            let mut packet = [0_u8; 98];
            stalled_tracker.recv_from(&mut packet).await.unwrap();
            let _ = stalled_seen_sender.send(());
            std::future::pending::<()>().await;
        });

        let responsive_tracker = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let responsive_address = responsive_tracker.local_addr().unwrap();
        let responsive_server = tokio::spawn(async move {
            let mut packet = [0_u8; 98];
            let (_, connect_client) = responsive_tracker.recv_from(&mut packet).await.unwrap();
            let mut connect_response = [0_u8; 16];
            connect_response[4..8].copy_from_slice(&packet[12..16]);
            connect_response[8..16].copy_from_slice(&7_u64.to_be_bytes());
            responsive_tracker
                .send_to(&connect_response, connect_client)
                .await
                .unwrap();

            let (announce_length, announce_client) =
                responsive_tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(announce_length, 98);
            let transaction_id = packet[12..16].to_vec();
            let response = [
                1_u32.to_be_bytes().as_slice(),
                transaction_id.as_slice(),
                30_u32.to_be_bytes().as_slice(),
                0_u32.to_be_bytes().as_slice(),
                1_u32.to_be_bytes().as_slice(),
                &[127, 0, 0, 1, 0x1a, 0xe1],
            ]
            .concat();
            responsive_tracker
                .send_to(&response, announce_client)
                .await
                .unwrap();
        });

        let manager = Arc::new(TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        }));
        let stalled_url = format!("udp://{stalled_address}/announce");
        let responsive_url = format!("udp://{responsive_address}/announce");
        let source_ip = "127.0.0.1".parse().unwrap();
        let request = magnet_started_request();
        let blocking_manager = Arc::clone(&manager);
        let blocking_url = stalled_url.clone();
        let blocking_request = request.clone();
        let blocking_request_task = tokio::spawn(async move {
            let _ = blocking_manager
                .request_udp_from_sources(&blocking_url, &[source_ip], &blocking_request)
                .await;
        });
        stalled_seen_receiver.await.unwrap();

        let mut tiers = vec![vec![stalled_url, responsive_url.clone()]];
        let mut started = HashSet::new();
        let (selected, response) = tokio::time::timeout(
            Duration::from_secs(2),
            manager.request_magnet_bootstrap_tiers_from_sources(
                &mut tiers,
                &[source_ip],
                &request,
                &mut started,
            ),
        )
        .await
        .expect("an in-flight UDP request must not block a different tracker endpoint")
        .unwrap();

        blocking_request_task.abort();
        stalled_server.abort();
        responsive_server.await.unwrap();
        assert_eq!(selected, responsive_url);
        assert!(started.contains(&selected));
        assert!(matches!(
            response,
            TrackerResponse::Success(TrackerResponseSuccessInfo { peers, .. }) if !peers.is_empty()
        ));
    }

    #[tokio::test]
    async fn magnet_bootstrap_continues_after_success_without_usable_peers() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(TieredTrackerHttpClient {
            responses: Mutex::new(VecDeque::from([
                Ok(b"d8:intervali60e5:peers0:e".to_vec()),
                Ok([
                    b"d8:intervali60e5:peers6:".as_slice(),
                    &[192, 0, 2, 7, 0x1a, 0xe1],
                    b"e",
                ]
                .concat()),
            ])),
            urls: Arc::clone(&urls),
        });
        let mut tiers = vec![
            vec!["https://empty.example/announce".to_owned()],
            vec!["https://peer.example/announce".to_owned()],
        ];
        let mut started = HashSet::new();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };

        let (selected, response) = manager
            .request_magnet_bootstrap_tiers(&mut tiers, &request, &mut started)
            .await
            .unwrap();

        assert_eq!(selected, "https://peer.example/announce");
        assert_eq!(urls.lock().unwrap().len(), 2);
        assert!(started.contains("https://empty.example/announce"));
        assert!(started.contains("https://peer.example/announce"));
        let TrackerResponse::Success(success) = response else {
            panic!("expected tracker success")
        };
        assert_eq!(success.peers.len(), 1);
    }

    #[tokio::test]
    async fn public_tracker_discovery_skips_empty_success_and_bounds_parallelism() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let max_active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let manager = TrackerManager::with_client(DelayedPublicTrackerHttpClient {
                active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                max_active: Arc::clone(&max_active),
            });
            let mut tiers = vec![
                (1..=32)
                    .map(|index| format!("http://tracker-{index}.example/announce"))
                    .collect(),
            ];
            let mut started = HashSet::new();
            let began = tokio::time::Instant::now();

            let (selected, response) = tokio::time::timeout(
                Duration::from_secs(1),
                manager.request_public_tiers_for_peers(
                    &mut tiers,
                    &magnet_started_request(),
                    &mut started,
                ),
            )
            .await
            .expect("public tracker discovery should not wait serially for empty responses")
            .unwrap();

            assert_eq!(selected, "http://tracker-18.example/announce");
            assert!(matches!(
                response,
                TrackerResponse::Success(TrackerResponseSuccessInfo { peers, .. }) if !peers.is_empty()
            ));
            assert!(began.elapsed() < Duration::from_secs(1));
            assert_eq!(max_active.load(std::sync::atomic::Ordering::SeqCst), 16);
        })
        .await;
    }

    fn streaming_response(endpoints: &[[u8; 6]]) -> Vec<u8> {
        let mut response = format!("d8:intervali60e5:peers{}:", endpoints.len() * 6).into_bytes();
        for endpoint in endpoints {
            response.extend_from_slice(endpoint);
        }
        response.push(b'e');
        response
    }

    struct StreamingSlowTrackerClient {
        slow_started: Arc<tokio::sync::Notify>,
    }

    impl TrackerHttpClient for StreamingSlowTrackerClient {
        async fn get(&self, url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            if url.host_str() == Some("slow.example") {
                self.slow_started.notify_one();
                std::future::pending().await
            } else {
                self.slow_started.notified().await;
                Ok(streaming_response(&[[192, 0, 2, 1, 0x1a, 0xe1]]))
            }
        }
    }

    fn streaming_summary(result: &PublicTrackerPeerRound) -> &TrackerResponseSuccessInfo {
        match &result
            .response
            .as_ref()
            .expect("observed response retained")
            .1
        {
            TrackerResponse::Success(success) => success,
            _ => panic!("expected success"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn public_streaming_delivers_before_slow_tracker_finishes() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let manager = TrackerManager::with_client(StreamingSlowTrackerClient {
                slow_started: Arc::new(tokio::sync::Notify::new()),
            });
            let mut tiers = vec![vec![
                "http://slow.example/announce".to_owned(),
                "http://fast.example/announce".to_owned(),
            ]];
            let request = magnet_started_request();
            let mut started = HashSet::new();
            let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
            let (shutdown, cancellation) = tokio::sync::watch::channel(false);
            let round = manager.request_public_tiers_for_peers_streaming(
                &mut tiers,
                &request,
                &mut started,
                None,
                &sender,
                cancellation,
            );
            tokio::pin!(round);
            let first = tokio::select! {
                batch = receiver.recv() => batch.unwrap(),
                result = &mut round => panic!("round finished before delivery: {result:?}"),
                _ = tokio::time::sleep(Duration::from_millis(100)) => panic!("fast peer waited for slow tracker"),
            };
            assert_eq!(first[0].ip, "192.0.2.1");
            assert!(futures_util::poll!(round.as_mut()).is_pending());
            shutdown.send(true).unwrap();
            let result = tokio::time::timeout(Duration::from_millis(1), round)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result.delivery, PublicTrackerPeerDelivery::Shutdown);
            assert_eq!(result.delivered_peers, 1);
            assert_eq!(streaming_summary(&result).peers, first);
            assert!(
                manager
                    .telemetry
                    .snapshot()
                    .iter()
                    .all(|item| item.status != TrackerTelemetryStatus::Updating)
            );
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn public_streaming_full_queue_deadline_retains_unsent_tail() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let manager = TrackerManager::with_client(MockTrackerHttpClient {
                response: streaming_response(
                    &(1..=255)
                        .map(|last| [192, 0, 2, last, 0x1a, 0xe1])
                        .collect::<Vec<_>>(),
                ),
            });
            let mut tiers = vec![vec!["http://tracker.example/announce".to_owned()]];
            let request = magnet_started_request();
            let mut started = HashSet::new();
            let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
            let (_shutdown, cancellation) = tokio::sync::watch::channel(false);
            let now = tokio::time::Instant::now();
            let result = tokio::time::timeout(
                Duration::from_secs(20),
                manager.request_public_tiers_for_peers_streaming(
                    &mut tiers,
                    &request,
                    &mut started,
                    None,
                    &sender,
                    cancellation,
                ),
            )
            .await
            .expect("send shares round deadline")
            .unwrap();
            assert_eq!(result.delivery, PublicTrackerPeerDelivery::Deadline);
            assert_eq!(now.elapsed(), Duration::from_secs(19));
            assert_eq!(result.delivered_peers, 128);
            let first = receiver.recv().await.unwrap();
            assert_eq!(first, streaming_summary(&result).peers[..128]);
            assert_eq!(streaming_summary(&result).peers.len(), 255);
            assert_eq!(started.len(), 1);
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn public_streaming_full_queue_shutdown_retains_observed_candidates() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let manager = TrackerManager::with_client(MockTrackerHttpClient {
                response: streaming_response(&[[192, 0, 2, 1, 0x1a, 0xe1]]),
            });
            let mut tiers = vec![vec!["http://tracker.example/announce".to_owned()]];
            let request = magnet_started_request();
            let mut started = HashSet::new();
            let (sender, _receiver) = tokio::sync::mpsc::channel(1);
            sender.send(Vec::new()).await.unwrap();
            let (shutdown, cancellation) = tokio::sync::watch::channel(false);
            let round = manager.request_public_tiers_for_peers_streaming(
                &mut tiers,
                &request,
                &mut started,
                None,
                &sender,
                cancellation,
            );
            tokio::pin!(round);
            assert!(futures_util::poll!(round.as_mut()).is_pending());
            shutdown.send(true).unwrap();
            let result = tokio::time::timeout(Duration::from_millis(1), round)
                .await
                .expect("backpressure is cancellable")
                .unwrap();
            assert_eq!(result.delivery, PublicTrackerPeerDelivery::Shutdown);
            assert_eq!(result.delivered_peers, 0);
            assert_eq!(streaming_summary(&result).peers.len(), 1);
        })
        .await;
    }

    #[tokio::test]
    async fn public_streaming_closed_receiver_is_explicit_and_retains_candidates() {
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: streaming_response(&[[192, 0, 2, 1, 0x1a, 0xe1]]),
        });
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        sender.send(Vec::new()).await.unwrap();
        let (_shutdown, cancellation) = tokio::sync::watch::channel(false);
        let mut tiers = vec![vec!["http://tracker.example/announce".to_owned()]];
        let request = magnet_started_request();
        let mut started = HashSet::new();
        let round = manager.request_public_tiers_for_peers_streaming(
            &mut tiers,
            &request,
            &mut started,
            None,
            &sender,
            cancellation,
        );
        tokio::pin!(round);
        assert!(futures_util::poll!(round.as_mut()).is_pending());
        drop(receiver);
        let result = round.await.unwrap();
        assert_eq!(result.delivery, PublicTrackerPeerDelivery::ReceiverClosed);
        assert_eq!(result.delivered_peers, 0);
        assert_eq!(streaming_summary(&result).peers.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn public_streaming_closed_receiver_cancels_pending_empty_round() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let manager = TrackerManager::with_client(FirstEmptyThenPendingTrackerHttpClient);
            let (sender, receiver) = tokio::sync::mpsc::channel(1);
            let (_shutdown, cancellation) = tokio::sync::watch::channel(false);
            let mut tiers = indexed_tracker_tiers(256);
            let request = magnet_started_request();
            let mut started = HashSet::new();
            let round = manager.request_public_tiers_for_peers_streaming(
                &mut tiers,
                &request,
                &mut started,
                None,
                &sender,
                cancellation,
            );
            tokio::pin!(round);
            assert!(futures_util::poll!(round.as_mut()).is_pending());
            drop(receiver);
            let result = tokio::time::timeout(Duration::from_millis(1), round)
                .await
                .expect("receiver close cancels slow requests")
                .unwrap();
            assert_eq!(result.delivery, PublicTrackerPeerDelivery::ReceiverClosed);
            assert_eq!(result.delivered_peers, 0);
            assert!(streaming_summary(&result).peers.is_empty());
            assert!(
                manager
                    .telemetry
                    .snapshot()
                    .iter()
                    .all(|item| item.status != TrackerTelemetryStatus::Updating)
            );
        })
        .await;
    }

    #[tokio::test]
    async fn public_streaming_bounds_batches_and_round_candidate_count() {
        let endpoints = (0_u16..4200)
            .map(|index| [192, 0, (index / 256) as u8, (index % 256) as u8, 0x1a, 0xe1])
            .collect::<Vec<_>>();
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: streaming_response(&endpoints),
        });
        let (sender, mut receiver) = tokio::sync::mpsc::channel(64);
        let (_shutdown, cancellation) = tokio::sync::watch::channel(false);
        let result = manager
            .request_public_tiers_for_peers_streaming(
                &mut [vec!["http://tracker.example/announce".to_owned()]],
                &magnet_started_request(),
                &mut HashSet::new(),
                None,
                &sender,
                cancellation,
            )
            .await
            .unwrap();
        assert_eq!(result.delivery, PublicTrackerPeerDelivery::Complete);
        assert_eq!(result.delivered_peers, 4096);
        let mut delivered = Vec::new();
        while let Ok(batch) = receiver.try_recv() {
            assert!(!batch.is_empty() && batch.len() <= 128);
            delivered.extend(batch);
        }
        assert_eq!(delivered, streaming_summary(&result).peers);
    }

    #[tokio::test]
    async fn public_streaming_already_shutdown_does_not_announce() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let manager = TrackerManager::with_client(FailingTrackerHttpClient {
            calls: Arc::clone(&calls),
        });
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        let (_shutdown, cancellation) = tokio::sync::watch::channel(true);
        let result = manager
            .request_public_tiers_for_peers_streaming(
                &mut [vec!["http://tracker.example/announce".to_owned()]],
                &magnet_started_request(),
                &mut HashSet::new(),
                None,
                &sender,
                cancellation,
            )
            .await
            .unwrap();
        assert_eq!(result.delivery, PublicTrackerPeerDelivery::Shutdown);
        assert!(result.response.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn public_streaming_filters_and_deduplicates_across_batches() {
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: streaming_response(&[
                [192, 0, 2, 1, 0x1a, 0xe1],
                [0, 0, 0, 0, 0x1a, 0xe1],
                [192, 0, 2, 1, 0x1a, 0xe1],
            ]),
        });
        let (sender, mut receiver) = tokio::sync::mpsc::channel(4);
        let (_shutdown, cancellation) = tokio::sync::watch::channel(false);
        let result = manager
            .request_public_tiers_for_peers_streaming(
                &mut [vec![
                    "http://one.example/announce".to_owned(),
                    "http://two.example/announce".to_owned(),
                ]],
                &magnet_started_request(),
                &mut HashSet::new(),
                None,
                &sender,
                cancellation,
            )
            .await
            .unwrap();
        assert_eq!(result.delivery, PublicTrackerPeerDelivery::Complete);
        assert_eq!(result.delivered_peers, 1);
        assert_eq!(
            receiver.recv().await.unwrap(),
            streaming_summary(&result).peers
        );
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn public_streaming_source_bound_announces_never_use_default_http() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(SourceAwareTrackerHttpClient {
            requests: Arc::clone(&requests),
        });
        let (sender, mut receiver) = tokio::sync::mpsc::channel(4);
        let (_shutdown, cancellation) = tokio::sync::watch::channel(false);
        let sources = ["192.0.2.1".parse().unwrap(), "192.0.2.2".parse().unwrap()];
        let result = manager
            .request_public_tiers_for_peers_streaming(
                &mut [vec!["http://tracker.example/announce".to_owned()]],
                &magnet_started_request(),
                &mut HashSet::new(),
                Some(&sources),
                &sender,
                cancellation,
            )
            .await
            .unwrap();
        assert_eq!(result.delivery, PublicTrackerPeerDelivery::Complete);
        assert_eq!(result.delivered_peers, 1);
        assert_eq!(
            receiver.recv().await.unwrap(),
            streaming_summary(&result).peers
        );
        assert_eq!(requests.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn public_discovery_merges_later_tracker_peers_and_deduplicates() {
        let response = |last| {
            [
                b"d8:intervali60e5:peers6:".as_slice(),
                &[192, 0, 2, last, 0x1a, 0xe1],
                b"e",
            ]
            .concat()
        };
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(TieredTrackerHttpClient {
            responses: Mutex::new(VecDeque::from([
                Ok(response(1)),
                Ok(response(2)),
                Ok(response(1)),
            ])),
            urls: Arc::clone(&urls),
        });
        let mut tiers = vec![vec![
            "http://a.example/announce".into(),
            "http://b.example/announce".into(),
            "http://c.example/announce".into(),
        ]];
        let mut started = HashSet::new();
        let (_, response) = manager
            .request_public_tiers_for_peers(&mut tiers, &magnet_started_request(), &mut started)
            .await
            .unwrap();
        let TrackerResponse::Success(success) = response else {
            panic!("expected success")
        };
        assert_eq!(success.peers.len(), 2);
        assert_eq!(urls.lock().unwrap().len(), 3);
        assert_eq!(started.len(), 3);
    }

    #[tokio::test]
    async fn public_discovery_filters_exact_observed_self_but_keeps_other_nat_port() {
        let response = [
            b"d11:external ip4:".as_slice(),
            &[192, 0, 2, 1],
            b"8:intervali60e5:peers12:",
            &[192, 0, 2, 1, 0x1a, 0xe1, 192, 0, 2, 1, 0x1a, 0xe2],
            b"e",
        ]
        .concat();
        let manager = TrackerManager::with_client(MockTrackerHttpClient { response });
        let mut tiers = vec![vec!["http://a.example/announce".into()]];
        let (_, response) = manager
            .request_public_tiers_for_peers(
                &mut tiers,
                &magnet_started_request(),
                &mut HashSet::new(),
            )
            .await
            .unwrap();
        let TrackerResponse::Success(success) = response else {
            panic!("expected success")
        };
        assert_eq!(success.peers.len(), 1);
        assert_eq!(success.peers[0].port, 6882);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_tracker_round_clears_updating_state() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let manager = TrackerManager::with_client(FirstEmptyThenPendingTrackerHttpClient);
            let mut tiers = vec![vec!["http://tracker-2.example/announce".into()]];
            let request = magnet_started_request();
            let mut started = HashSet::new();
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(20),
                    manager.request_magnet_bootstrap_tiers(&mut tiers, &request, &mut started)
                )
                .await
                .is_err()
            );
            let entries = manager.telemetry.snapshot();
            assert_eq!(entries[0].status, TrackerTelemetryStatus::NotContacted);
            assert!(entries[0].message.as_ref().unwrap().contains("cancelled"));
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn public_discovery_budget_keeps_completed_response_and_cancels_pending() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let manager = TrackerManager::with_client(FirstEmptyThenPendingTrackerHttpClient);
            let mut tiers = indexed_tracker_tiers(256);
            let began = tokio::time::Instant::now();
            let (_, response) = manager
                .request_public_tiers_for_peers(
                    &mut tiers,
                    &magnet_started_request(),
                    &mut HashSet::new(),
                )
                .await
                .unwrap();
            assert!(matches!(response, TrackerResponse::Success(_)));
            assert_eq!(began.elapsed(), Duration::from_secs(19));
            assert!(
                manager
                    .telemetry
                    .snapshot()
                    .iter()
                    .all(|entry| entry.status != TrackerTelemetryStatus::Updating)
            );
        })
        .await;
    }

    #[tokio::test]
    async fn reqwest_tracker_error_does_not_echo_secret_url() {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
        });
        let client = ReqwestTrackerHttpClient {
            client: std::sync::OnceLock::new(),
        };
        let url = Url::parse(&format!(
            "http://{address}/private-passkey/announce?token=very-secret"
        ))
        .unwrap();

        let error = client.get(url).await.unwrap_err().to_string();

        server.await.unwrap();
        assert!(!error.contains("private-passkey"));
        assert!(!error.contains("very-secret"));
    }

    #[tokio::test]
    async fn reqwest_tracker_rejects_declared_oversized_response_without_reading_it() {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request).await.unwrap();
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                MAX_TRACKER_RESPONSE_BYTES + 1
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
        });
        let client = ReqwestTrackerHttpClient {
            client: std::sync::OnceLock::new(),
        };
        let url = Url::parse(&format!("http://{address}/announce")).unwrap();

        let error = client.get(url).await.unwrap_err().to_string();

        server.await.unwrap();
        assert!(error.contains("response body exceeds"));
    }

    impl TrackerHttpClient for TieredTrackerHttpClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            self.urls.lock().unwrap().push(url);
            let response = self.responses.lock().unwrap().pop_front().unwrap();
            async move { response.map_err(|message| std::io::Error::other(message).into()) }
        }
    }

    struct RecordingTrackerSleeper {
        durations: Arc<Mutex<Vec<Duration>>>,
    }

    #[tokio::test]
    async fn bep22_enabled_manager_announces_to_local_tracker_without_registering_it() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali1800e5:peers0:e".to_vec(),
            urls: Arc::clone(&urls),
        });
        manager.enable_local_tracker_discovery();
        manager
            .local_trackers
            .lock()
            .await
            .push("http://local.example:6969/announce".to_owned());
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut tiers = vec![vec!["https://public.example/announce".to_owned()]];
        manager
            .request_tiers(&mut tiers, &request, &mut HashSet::new())
            .await
            .unwrap();

        let urls = urls.lock().unwrap();
        assert_eq!(urls.len(), 2);
        assert_eq!(urls[0].host_str(), Some("public.example"));
        assert_eq!(urls[1].host_str(), Some("local.example"));
        assert!(
            urls[1]
                .query_pairs()
                .any(|(key, value)| { key == "event" && value == "started" })
        );
        assert!(manager.successful_tracker_registry.get().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn tex_probe_distinguishes_local_fallback_cooldown_and_rejection() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let urls = Arc::new(Mutex::new(Vec::new()));
            let manager = TrackerManager::with_client(TieredTrackerHttpClient {
                responses: Mutex::new(VecDeque::from([
                    Err("unavailable"),
                    Ok(b"d14:failure reason4:busye".to_vec()),
                    Ok(b"d8:intervali900e5:peers0:e".to_vec()),
                ])),
                urls: Arc::clone(&urls),
            });
            manager.enable_local_tracker_discovery();
            manager
                .local_trackers
                .lock()
                .await
                .push("http://local.example:6969/announce".to_owned());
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
            let url = "https://tex.example/announce";
            assert!(matches!(
                manager.request_tex_candidate(url, &request).await,
                Err(TrackerAttemptFailure::Failed)
            ));
            assert!(matches!(
                manager.request_tex_candidate(url, &request).await,
                Err(TrackerAttemptFailure::Deferred)
            ));
            assert_eq!(urls.lock().unwrap().len(), 1);
            tokio::time::advance(Duration::from_secs(60)).await;
            assert!(matches!(
                manager.request_tex_candidate(url, &request).await,
                Err(TrackerAttemptFailure::Failed)
            ));
            assert_eq!(urls.lock().unwrap().len(), 2);
            assert!(
                urls.lock()
                    .unwrap()
                    .iter()
                    .all(|u| u.host_str() == Some("tex.example"))
            );
        })
        .await;
    }

    #[tokio::test]
    async fn bep22_cached_local_tracker_survives_public_tracker_failure() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(TieredTrackerHttpClient {
            responses: Mutex::new(VecDeque::from([
                Err("public unavailable"),
                Ok(b"d8:intervali900e5:peers0:e".to_vec()),
            ])),
            urls: Arc::clone(&urls),
        });
        manager.enable_local_tracker_discovery();
        manager
            .local_trackers
            .lock()
            .await
            .push("http://local.example:6969/announce".to_owned());
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut tiers = vec![vec!["https://public.example/announce".to_owned()]];

        let (selected, response) = manager
            .request_tiers(&mut tiers, &request, &mut HashSet::new())
            .await
            .unwrap();
        assert_eq!(selected, "http://local.example:6969/announce");
        assert!(matches!(response, TrackerResponse::Success(_)));
        assert_eq!(urls.lock().unwrap().len(), 2);
    }

    #[test]
    fn bep22_private_torrent_cannot_enable_local_discovery() {
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        });
        manager.configure_local_tracker_discovery(true, true);
        assert!(!manager.local_tracker_discovery.load(Ordering::Relaxed));
        manager.configure_local_tracker_discovery(true, false);
        assert!(manager.local_tracker_discovery.load(Ordering::Relaxed));
    }

    impl TrackerSleeper for RecordingTrackerSleeper {
        fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
            let durations = Arc::clone(&self.durations);
            async move {
                durations.lock().unwrap().push(duration);
            }
        }
    }

    struct StoppingTrackerSleeper {
        durations: Arc<Mutex<Vec<Duration>>>,
        stop_after: usize,
        shutdown: tokio::sync::watch::Sender<bool>,
    }

    struct CompletingTrackerSleeper {
        calls: Arc<Mutex<u64>>,
        transfer_stats: tokio::sync::watch::Sender<TrackerTransferStats>,
        shutdown: tokio::sync::watch::Sender<bool>,
    }

    struct UdpCompletingTrackerSleeper {
        transfer_stats: tokio::sync::watch::Sender<TrackerTransferStats>,
    }

    impl TrackerSleeper for UdpCompletingTrackerSleeper {
        fn sleep(&self, _duration: Duration) -> impl Future<Output = ()> + Send {
            let transfer_stats = self.transfer_stats.clone();
            async move {
                let _ = transfer_stats.send(TrackerTransferStats {
                    downloaded: 5,
                    uploaded: 2,
                    left: 0,
                });
                std::future::pending::<()>().await;
            }
        }
    }

    impl TrackerSleeper for CompletingTrackerSleeper {
        fn sleep(&self, _duration: Duration) -> impl Future<Output = ()> + Send {
            let calls = Arc::clone(&self.calls);
            let transfer_stats = self.transfer_stats.clone();
            let shutdown = self.shutdown.clone();
            async move {
                let call = {
                    let mut calls = calls.lock().unwrap();
                    *calls += 1;
                    *calls
                };
                if call == 1 {
                    let _ = transfer_stats.send(TrackerTransferStats {
                        downloaded: 5,
                        uploaded: 2,
                        left: 0,
                    });
                } else {
                    let _ = shutdown.send(true);
                    std::future::pending::<()>().await;
                }
            }
        }
    }

    impl TrackerSleeper for StoppingTrackerSleeper {
        fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
            let durations = Arc::clone(&self.durations);
            let stop_after = self.stop_after;
            let shutdown = self.shutdown.clone();
            async move {
                let should_stop = {
                    let mut durations = durations.lock().unwrap();
                    durations.push(duration);
                    durations.len() >= stop_after
                };
                if should_stop {
                    let _ = shutdown.send(true);
                    std::future::pending::<()>().await;
                }
            }
        }
    }

    #[tokio::test]
    async fn test_tracker_manager_accepts_mock_http_client() {
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: b"d14:failure reason10:mock errore".to_vec(),
        });
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };

        let response = manager
            .request("http://tracker.example/announce", &request)
            .await
            .unwrap();
        let direct_http_response = manager
            .request_http("http://tracker.example/announce", &request)
            .await
            .unwrap();

        assert_eq!(
            response,
            TrackerResponse::Failed(crate::tracker::response::TrackerResponseFailInfo {
                fail_reason: "mock error".to_string(),
            })
        );
        assert_eq!(response, direct_http_response);
    }

    #[tokio::test]
    async fn successful_tier_announce_is_recorded_when_registry_is_attached() {
        let directory = tempfile::tempdir().unwrap();
        let registry = Arc::new(TrackerRegistry::new(directory.path().join("trackers.json")));
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: b"d8:intervali60e5:peers0:e".to_vec(),
        });
        manager
            .attach_successful_tracker_registry(registry.clone())
            .unwrap();
        let tracker = "https://tracker.example/announce".to_owned();
        let mut tiers = vec![vec![tracker.clone()]];
        let mut started = HashSet::new();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };

        manager
            .request_tiers(&mut tiers, &request, &mut started)
            .await
            .unwrap();

        let saved = registry.load().await.unwrap();
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].url, tracker);
        assert!(saved[0].last_successful_at > 0);
    }

    #[tokio::test]
    async fn service_tracker_failures_back_off_without_a_registry() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let manager = TrackerManager::with_client(FailingTrackerHttpClient {
            calls: calls.clone(),
        });
        let tracker = "https://tracker.example/announce".to_owned();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        for _ in 0..2 {
            assert!(
                manager
                    .request_tiers(&mut [vec![tracker.clone()]], &request, &mut HashSet::new())
                    .await
                    .is_err()
            );
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let first = manager.runtime_retry_after.lock().await[&tracker];
        manager.record_failed_tracker(&tracker).await;
        let second = manager.runtime_retry_after.lock().await[&tracker];
        assert_eq!((first.0, second.0), (1, 2));
        assert!(second.1 >= first.1 + Duration::from_secs(60));
        manager.record_successful_tracker(&tracker).await;
        assert!(manager.tracker_is_retryable(&tracker).await);
        assert!(manager.runtime_retry_after.lock().await.is_empty());
    }

    #[tokio::test]
    async fn unverified_static_tracker_failure_enters_runtime_backoff_without_becoming_saved() {
        let directory = tempfile::tempdir().unwrap();
        let registry = Arc::new(TrackerRegistry::new(directory.path().join("trackers.json")));
        let tracker = "https://tracker.example/announce".to_owned();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let manager = TrackerManager::with_client(FailingTrackerHttpClient {
            calls: calls.clone(),
        });
        manager
            .attach_successful_tracker_registry(registry.clone())
            .unwrap();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };

        for _ in 0..2 {
            assert!(
                manager
                    .request_tiers(&mut [vec![tracker.clone()]], &request, &mut HashSet::new())
                    .await
                    .is_err()
            );
        }

        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(registry.load().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn stopped_transport_failure_does_not_reduce_tracker_health() {
        let directory = tempfile::tempdir().unwrap();
        let registry = Arc::new(TrackerRegistry::new(directory.path().join("trackers.json")));
        let tracker = "https://tracker.example/announce".to_owned();
        registry
            .record_success(&tracker, unix_time_now())
            .await
            .unwrap();
        let manager = TrackerManager::with_client(FailingTrackerHttpClient {
            calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        });
        manager
            .attach_successful_tracker_registry(registry.clone())
            .unwrap();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: Some(TrackerAnnouncementEvent::Stopped),
        };

        assert!(
            manager
                .request_tiers(&mut [vec![tracker]], &request, &mut HashSet::new())
                .await
                .is_err()
        );
        let saved = registry.load().await.unwrap();
        assert_eq!(saved[0].consecutive_failures, 0);
        assert_eq!(saved[0].retry_after, 0);
    }

    #[tokio::test]
    async fn explicit_tracker_rejection_does_not_reduce_endpoint_health() {
        let directory = tempfile::tempdir().unwrap();
        let registry = Arc::new(TrackerRegistry::new(directory.path().join("trackers.json")));
        let tracker = "https://tracker.example/announce".to_owned();
        registry
            .record_success(&tracker, unix_time_now())
            .await
            .unwrap();
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: b"d14:failure reason14:not registerede".to_vec(),
        });
        manager
            .attach_successful_tracker_registry(registry.clone())
            .unwrap();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };

        assert!(
            manager
                .request_tiers(&mut [vec![tracker]], &request, &mut HashSet::new())
                .await
                .is_err()
        );
        let saved = registry.load().await.unwrap();
        assert_eq!(saved[0].consecutive_failures, 0);
        assert_eq!(saved[0].retry_after, 0);
    }

    #[tokio::test]
    async fn reqwest_client_announces_to_ipv6_http_tracker() {
        let listener = tokio::net::TcpListener::bind((Ipv6Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let tracker_address = listener.local_addr().unwrap();
        let tracker_task = tokio::spawn(async move {
            let (mut stream, remote_address) = listener.accept().await.unwrap();
            assert!(remote_address.is_ipv6());

            let mut request = Vec::new();
            let mut buffer = [0; 1024];
            loop {
                let length = stream.read(&mut buffer).await.unwrap();
                if length == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..length]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let request = String::from_utf8_lossy(&request);
            assert!(request.starts_with("GET /announce?"));
            assert!(request.contains("event=started"));
            assert!(request.contains("port=6881"));

            let body = b"d8:intervali1800e5:peers6:\x7f\x00\x00\x01\x1a\xe1e";
            BencodeValue::decode(body).unwrap();
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        });
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let tracker_url = format!(
            "http://[{0}]:{1}/announce",
            Ipv6Addr::LOCALHOST,
            tracker_address.port()
        );

        let client = ReqwestTrackerHttpClient {
            client: std::sync::OnceLock::from(Client::builder().no_proxy().build().unwrap()),
        };
        let response = TrackerManager::with_client(client)
            .request(&tracker_url, &request)
            .await
            .unwrap();
        tracker_task.await.unwrap();

        let TrackerResponse::Success(success) = response else {
            panic!("expected successful tracker response");
        };
        assert_eq!(success.interval, 1800);
        assert_eq!(
            success.peers,
            vec![crate::tracker::response::PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".to_string(),
                port: 6881,
            }]
        );
    }

    #[tokio::test]
    async fn reqwest_client_binds_ipv6_source_for_http_tracker() {
        let listener = tokio::net::TcpListener::bind((Ipv6Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let tracker_address = listener.local_addr().unwrap();
        let tracker_task = tokio::spawn(async move {
            let (mut stream, remote_address) = listener.accept().await.unwrap();
            assert_eq!(remote_address.ip(), IpAddr::V6(Ipv6Addr::LOCALHOST));

            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            loop {
                let length = stream.read(&mut buffer).await.unwrap();
                request.extend_from_slice(&buffer[..length]);
                if length == 0 || request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            assert!(String::from_utf8_lossy(&request).starts_with("GET /announce?"));

            let body = b"d8:intervali30e5:peers0:6:peers60:e";
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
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
        let tracker_url = format!(
            "http://[{}]:{}/announce",
            Ipv6Addr::LOCALHOST,
            tracker_address.port()
        );

        let response = TrackerManager::new()
            .request_http_from_source(&tracker_url, IpAddr::V6(Ipv6Addr::LOCALHOST), &request)
            .await
            .unwrap();

        tracker_task.await.unwrap();
        assert_eq!(
            response,
            TrackerResponse::Success(TrackerResponseSuccessInfo {
                interval: 30,
                external_ip: None,
                peers: Vec::new(),
                ..Default::default()
            })
        );
    }

    #[tokio::test]
    async fn tracker_manager_reuses_udp_client_per_url_and_isolates_trackers() {
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        });

        let first = manager
            .udp_client_for_tracker("udp://tracker-a.example:6969/announce")
            .await;
        let first_again = manager
            .udp_client_for_tracker("udp://tracker-a.example:6969/announce")
            .await;
        let second = manager
            .udp_client_for_tracker("udp://tracker-b.example:6969/announce")
            .await;

        assert!(Arc::ptr_eq(&first, &first_again));
        assert!(!Arc::ptr_eq(&first, &second));
        assert_eq!(manager.udp_clients.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn tracker_manager_exposes_source_bound_udp_batch_only_for_udp_urls() {
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        });
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };

        assert!(
            manager
                .request_udp_from_sources("udp://127.0.0.1:6969/announce", &[], &request)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            manager
                .request_udp_from_sources("http://tracker.example/announce", &[], &request)
                .await
                .is_err()
        );
    }

    #[test]
    fn source_bound_udp_results_merge_successes_and_preserve_partial_failure() {
        let peer = crate::tracker::response::PeerInfo {
            peer_id: None,
            ip: "192.0.2.10".to_string(),
            port: 6881,
        };
        let results = vec![
            SourceBoundUdpTrackerResult {
                source_ip: "192.0.2.1".parse().unwrap(),
                response: Ok(TrackerResponse::Success(TrackerResponseSuccessInfo {
                    interval: 1800,
                    external_ip: None,
                    peers: vec![peer.clone()],
                    ..Default::default()
                })),
            },
            SourceBoundUdpTrackerResult {
                source_ip: "192.0.2.2".parse().unwrap(),
                response: Ok(TrackerResponse::Success(TrackerResponseSuccessInfo {
                    interval: 900,
                    external_ip: None,
                    peers: vec![peer],
                    ..Default::default()
                })),
            },
            SourceBoundUdpTrackerResult {
                source_ip: "192.0.2.3".parse().unwrap(),
                response: Err("unreachable".to_string()),
            },
        ];

        assert_eq!(
            merge_source_bound_udp_results(results).unwrap(),
            TrackerResponse::Success(TrackerResponseSuccessInfo {
                interval: 900,
                external_ip: None,
                peers: vec![crate::tracker::response::PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.10".to_string(),
                    port: 6881,
                }],
                ..Default::default()
            })
        );
        assert!(merge_source_bound_udp_results(Vec::new()).is_err());
    }

    #[test]
    fn bep24_source_bound_merge_keeps_only_unambiguous_external_ip() {
        let response = |external_ip| {
            Ok(TrackerResponse::Success(TrackerResponseSuccessInfo {
                interval: 1800,
                peers: Vec::new(),
                external_ip,
                ..Default::default()
            }))
        };
        let first_source = "192.0.2.1".parse().unwrap();
        let second_source = "192.0.2.2".parse().unwrap();
        let observed = "203.0.113.7".parse().unwrap();

        let TrackerResponse::Success(agreed) = merge_source_bound_results(
            [
                (first_source, response(Some(observed))),
                (second_source, response(Some(observed))),
            ],
            "missing",
        )
        .unwrap() else {
            panic!("expected successful tracker response");
        };
        assert_eq!(agreed.external_ip, Some(observed));

        let TrackerResponse::Success(conflicting) = merge_source_bound_results(
            [
                (first_source, response(Some(observed))),
                (
                    second_source,
                    response(Some("198.51.100.9".parse().unwrap())),
                ),
            ],
            "missing",
        )
        .unwrap() else {
            panic!("expected successful tracker response");
        };
        assert_eq!(conflicting.external_ip, None);
    }

    #[tokio::test]
    async fn http_tiers_merge_sources_deduplicate_and_preserve_partial_success() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(SourceAwareTrackerHttpClient {
            requests: Arc::clone(&requests),
        });
        let tracker_url = "http://tracker.example/announce".to_string();
        let mut tiers = vec![vec![tracker_url.clone()]];
        let mut started_trackers = HashSet::new();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };

        let (tracker, response) = manager
            .request_tiers_from_sources(
                &mut tiers,
                &[
                    "192.0.2.1".parse().unwrap(),
                    "192.0.2.2".parse().unwrap(),
                    "192.0.2.1".parse().unwrap(),
                    "192.0.2.3".parse().unwrap(),
                ],
                &request,
                &mut started_trackers,
            )
            .await
            .unwrap();

        assert_eq!(tracker, tracker_url);
        assert!(started_trackers.contains(&tracker));
        assert_eq!(
            response,
            TrackerResponse::Success(TrackerResponseSuccessInfo {
                interval: 900,
                external_ip: None,
                peers: vec![crate::tracker::response::PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.10".to_string(),
                    port: 6881,
                }],
                ..Default::default()
            })
        );
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests
                .iter()
                .map(|(source_ip, _)| *source_ip)
                .collect::<Vec<_>>(),
            vec![
                "192.0.2.1".parse::<IpAddr>().unwrap(),
                "192.0.2.2".parse::<IpAddr>().unwrap(),
                "192.0.2.3".parse::<IpAddr>().unwrap(),
            ]
        );
        assert!(requests.iter().all(|(_, url)| {
            url.query_pairs()
                .any(|(key, value)| key == "event" && value == "started")
        }));
        let keys = requests
            .iter()
            .map(|(_, url)| {
                url.query_pairs()
                    .find(|(name, _)| name == "key")
                    .map(|(_, value)| value.into_owned())
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(keys.iter().all(|key| key == &keys[0]));
        keys[0].parse::<u32>().unwrap();
    }

    #[tokio::test]
    async fn periodic_tiers_use_configured_udp_source_ip() {
        let tracker = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let tracker_address = tracker.local_addr().unwrap();
        let mock_tracker = tokio::spawn(async move {
            let mut packet = [0_u8; 98];
            let (connect_length, connect_client) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(connect_length, 16);
            assert_eq!(connect_client.ip(), "127.0.0.1".parse::<IpAddr>().unwrap());

            let mut connect_response = [0_u8; 16];
            connect_response[4..8].copy_from_slice(&packet[12..16]);
            connect_response[8..16].copy_from_slice(&7_u64.to_be_bytes());
            tracker
                .send_to(&connect_response, connect_client)
                .await
                .unwrap();

            let (announce_length, announce_client) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(announce_length, 98);
            assert_eq!(announce_client.ip(), connect_client.ip());
            assert_eq!(&packet[80..84], &0_u32.to_be_bytes());

            let mut announce_response = [0_u8; 20];
            announce_response[3] = 1;
            announce_response[4..8].copy_from_slice(&packet[12..16]);
            announce_response[8..12].copy_from_slice(&30_u32.to_be_bytes());
            tracker
                .send_to(&announce_response, announce_client)
                .await
                .unwrap();
        });
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        });
        let tracker_url = format!("udp://{tracker_address}/announce");
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 3,
            downloaded: 4,
            left: 5,
            event: None,
        };
        let mut tiers = vec![vec![tracker_url.clone()]];
        let mut started_trackers = HashSet::from([tracker_url]);

        let (_, response) = tokio::time::timeout(
            Duration::from_secs(1),
            manager.request_periodic_tiers(
                &mut tiers,
                &["127.0.0.1".parse().unwrap()],
                &request,
                &mut started_trackers,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(
            response,
            TrackerResponse::Success(TrackerResponseSuccessInfo {
                interval: 30,
                external_ip: None,
                peers: Vec::new(),
                complete: Some(0),
                incomplete: Some(0),
                ..Default::default()
            })
        );
        mock_tracker.await.unwrap();
    }

    #[tokio::test]
    async fn completed_announce_uses_configured_udp_source_and_latest_stats() {
        let tracker = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let tracker_address = tracker.local_addr().unwrap();
        let mock_tracker = tokio::spawn(async move {
            let mut packet = [0_u8; 98];
            let (connect_length, connect_client) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(connect_length, 16);
            assert_eq!(connect_client.ip(), "127.0.0.1".parse::<IpAddr>().unwrap());

            let mut connect_response = [0_u8; 16];
            connect_response[4..8].copy_from_slice(&packet[12..16]);
            connect_response[8..16].copy_from_slice(&7_u64.to_be_bytes());
            tracker
                .send_to(&connect_response, connect_client)
                .await
                .unwrap();

            let (announce_length, announce_client) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(announce_length, 98);
            assert_eq!(announce_client.ip(), connect_client.ip());
            assert_eq!(&packet[56..64], &5_u64.to_be_bytes());
            assert_eq!(&packet[64..72], &0_u64.to_be_bytes());
            assert_eq!(&packet[72..80], &2_u64.to_be_bytes());
            assert_eq!(&packet[80..84], &1_u32.to_be_bytes());

            let mut announce_response = [0_u8; 20];
            announce_response[3] = 1;
            announce_response[4..8].copy_from_slice(&packet[12..16]);
            announce_response[8..12].copy_from_slice(&30_u32.to_be_bytes());
            tracker
                .send_to(&announce_response, announce_client)
                .await
                .unwrap();
        });
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        });
        let tracker_url = format!("udp://{tracker_address}/announce");
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 5,
            event: None,
        };
        let mut tiers = vec![vec![tracker_url.clone()]];
        let mut started_trackers = HashSet::from([tracker_url]);

        let result = tokio::time::timeout(
            Duration::from_secs(1),
            manager.request_completed_from_sources(
                &mut tiers,
                &mut started_trackers,
                &["127.0.0.1".parse().unwrap()],
                &request,
                TrackerTransferStats {
                    downloaded: 5,
                    uploaded: 2,
                    left: 0,
                },
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert!(matches!(result, Some((_, TrackerResponse::Success(_)))));
        mock_tracker.await.unwrap();
    }

    #[tokio::test]
    async fn stopped_announce_uses_configured_udp_source_and_latest_stats() {
        let tracker = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let tracker_address = tracker.local_addr().unwrap();
        let mock_tracker = tokio::spawn(async move {
            let mut packet = [0_u8; 98];
            let (connect_length, connect_client) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(connect_length, 16);
            assert_eq!(connect_client.ip(), "127.0.0.1".parse::<IpAddr>().unwrap());

            let mut connect_response = [0_u8; 16];
            connect_response[4..8].copy_from_slice(&packet[12..16]);
            connect_response[8..16].copy_from_slice(&7_u64.to_be_bytes());
            tracker
                .send_to(&connect_response, connect_client)
                .await
                .unwrap();

            let (announce_length, announce_client) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(announce_length, 98);
            assert_eq!(announce_client.ip(), connect_client.ip());
            assert_eq!(&packet[56..64], &5_u64.to_be_bytes());
            assert_eq!(&packet[64..72], &3_u64.to_be_bytes());
            assert_eq!(&packet[72..80], &2_u64.to_be_bytes());
            assert_eq!(&packet[80..84], &3_u32.to_be_bytes());

            let mut announce_response = [0_u8; 20];
            announce_response[3] = 1;
            announce_response[4..8].copy_from_slice(&packet[12..16]);
            announce_response[8..12].copy_from_slice(&30_u32.to_be_bytes());
            tracker
                .send_to(&announce_response, announce_client)
                .await
                .unwrap();
        });
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        });
        let tracker_url = format!("udp://{tracker_address}/announce");
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 5,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let (_shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(true);

        let response = tokio::time::timeout(
            Duration::from_secs(1),
            manager.run_periodic_announces(
                vec![vec![tracker_url.clone()]],
                HashSet::from([tracker_url]),
                vec!["127.0.0.1".parse().unwrap()],
                &request,
                TrackerResponse::Success(TrackerResponseSuccessInfo {
                    interval: 30,
                    external_ip: None,
                    peers: Vec::new(),
                    ..Default::default()
                }),
                &TokioTrackerSleeper,
                tokio::sync::watch::channel(TrackerTransferStats {
                    downloaded: 5,
                    uploaded: 2,
                    left: 3,
                })
                .1,
                None,
                shutdown_receiver,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert!(matches!(response, TrackerResponse::Success(_)));
        mock_tracker.await.unwrap();
    }

    #[tokio::test]
    async fn tracker_manager_dispatches_udp_request_to_local_tracker() {
        let tracker = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let tracker_address = tracker.local_addr().unwrap();
        let mock_tracker = tokio::spawn(async move {
            let mut connect_request = [0; 16];
            let (connect_length, connect_client) =
                tracker.recv_from(&mut connect_request).await.unwrap();
            assert_eq!(connect_length, 16);
            assert_eq!(&connect_request[8..12], &0_u32.to_be_bytes());
            let mut connect_response = [0; 16];
            connect_response[4..8].copy_from_slice(&connect_request[12..16]);
            connect_response[8..16].copy_from_slice(&0x0123_4567_89ab_cdef_u64.to_be_bytes());
            tracker
                .send_to(&connect_response, connect_client)
                .await
                .unwrap();

            let mut announce_request = [0; 98];
            let (announce_length, announce_client) =
                tracker.recv_from(&mut announce_request).await.unwrap();
            assert_eq!(announce_length, 98);
            assert_eq!(
                &announce_request[0..8],
                &0x0123_4567_89ab_cdef_u64.to_be_bytes()
            );
            assert_eq!(&announce_request[8..12], &1_u32.to_be_bytes());
            let mut announce_response = [0; 20];
            announce_response[3] = 1;
            announce_response[4..8].copy_from_slice(&announce_request[12..16]);
            announce_response[8..12].copy_from_slice(&1800_u32.to_be_bytes());
            tracker
                .send_to(&announce_response, announce_client)
                .await
                .unwrap();
        });
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        });
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 3,
            downloaded: 4,
            left: 5,
            event: Some(TrackerAnnouncementEvent::Started),
        };

        let response = tokio::time::timeout(
            Duration::from_secs(1),
            manager.request(&format!("udp://{tracker_address}/announce"), &request),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(
            response,
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 1800,
                external_ip: None,
                peers: Vec::new(),
                complete: Some(0),
                incomplete: Some(0),
                ..Default::default()
            })
        );
        mock_tracker.await.unwrap();
    }

    #[tokio::test]
    async fn mixed_tracker_tier_falls_back_from_http_error_to_udp_success() {
        let udp_tracker = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let udp_address = udp_tracker.local_addr().unwrap();
        let mock_udp_tracker = tokio::spawn(async move {
            let mut connect_request = [0; 16];
            let (_, connect_client) = udp_tracker.recv_from(&mut connect_request).await.unwrap();
            let mut connect_response = [0; 16];
            connect_response[4..8].copy_from_slice(&connect_request[12..16]);
            connect_response[8..16].copy_from_slice(&7_u64.to_be_bytes());
            udp_tracker
                .send_to(&connect_response, connect_client)
                .await
                .unwrap();

            let mut announce_request = [0; 98];
            let (_, announce_client) = udp_tracker.recv_from(&mut announce_request).await.unwrap();
            assert_eq!(&announce_request[80..84], &2_u32.to_be_bytes());
            let mut announce_response = [0; 20];
            announce_response[3] = 1;
            announce_response[4..8].copy_from_slice(&announce_request[12..16]);
            announce_response[8..12].copy_from_slice(&30_u32.to_be_bytes());
            udp_tracker
                .send_to(&announce_response, announce_client)
                .await
                .unwrap();
        });
        let attempted_http_urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(TieredTrackerHttpClient {
            responses: Mutex::new(VecDeque::from([Err("HTTP tracker offline")])),
            urls: Arc::clone(&attempted_http_urls),
        });
        let http_url = "http://offline.example/announce".to_string();
        let udp_url = format!("udp://{udp_address}/announce");
        let mut tiers = vec![vec![http_url.clone(), udp_url.clone()]];
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut started_trackers = HashSet::new();

        let (successful_tracker, response) = tokio::time::timeout(
            Duration::from_secs(1),
            manager.request_tiers(&mut tiers, &request, &mut started_trackers),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(successful_tracker, udp_url);
        assert!(matches!(response, TrackerResponse::Success(_)));
        assert_eq!(tiers[0], vec![udp_url.clone(), http_url]);
        assert!(started_trackers.contains(&udp_url));
        assert_eq!(attempted_http_urls.lock().unwrap().len(), 1);
        mock_udp_tracker.await.unwrap();
    }

    #[tokio::test]
    async fn udp_tracker_lifecycle_sends_started_completed_and_stopped_with_latest_stats() {
        let udp_tracker = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let udp_address = udp_tracker.local_addr().unwrap();
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let mock_shutdown = shutdown_sender.clone();
        let mock_udp_tracker = tokio::spawn(async move {
            let mut packet = [0_u8; 98];
            for expected_event in [2_u32, 1, 3] {
                let (_, connect_client) = udp_tracker.recv_from(&mut packet).await.unwrap();
                let mut connect_response = [0_u8; 16];
                connect_response[4..8].copy_from_slice(&packet[12..16]);
                connect_response[8..16].copy_from_slice(&7_u64.to_be_bytes());
                udp_tracker
                    .send_to(&connect_response, connect_client)
                    .await
                    .unwrap();

                let (length, client) = udp_tracker.recv_from(&mut packet).await.unwrap();
                assert_eq!(length, 98);
                assert_eq!(client, connect_client);
                assert_eq!(&packet[80..84], &expected_event.to_be_bytes());
                if expected_event != 2 {
                    assert_eq!(&packet[56..64], &5_u64.to_be_bytes());
                    assert_eq!(&packet[64..72], &0_u64.to_be_bytes());
                    assert_eq!(&packet[72..80], &2_u64.to_be_bytes());
                }

                let mut response = [0_u8; 20];
                response[3] = 1;
                response[4..8].copy_from_slice(&packet[12..16]);
                response[8..12].copy_from_slice(&30_u32.to_be_bytes());
                udp_tracker.send_to(&response, client).await.unwrap();
                if expected_event == 1 {
                    let _ = mock_shutdown.send(true);
                }
            }
        });
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        });
        let tracker_url = format!("udp://{udp_address}/announce");
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 5,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut tiers = vec![vec![tracker_url.clone()]];
        let mut started_trackers = HashSet::new();
        let (_, initial_response) = manager
            .request_tiers(&mut tiers, &request, &mut started_trackers)
            .await
            .unwrap();
        let (stats_sender, stats_receiver) = tokio::sync::watch::channel(TrackerTransferStats {
            downloaded: 0,
            uploaded: 0,
            left: 5,
        });
        let sleeper = UdpCompletingTrackerSleeper {
            transfer_stats: stats_sender,
        };

        tokio::time::timeout(
            Duration::from_secs(1),
            manager.run_periodic_announces(
                tiers,
                started_trackers,
                Vec::new(),
                &request,
                initial_response,
                &sleeper,
                stats_receiver,
                None,
                shutdown_receiver,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        mock_udp_tracker.await.unwrap();
    }

    #[tokio::test]
    async fn request_tiers_tries_every_tracker_in_tier_order_until_success() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(TieredTrackerHttpClient {
            responses: Mutex::new(VecDeque::from([
                Err("offline"),
                Ok(b"d14:failure reason8:rejectede".to_vec()),
                Ok(b"d8:intervali30e5:peerslee".to_vec()),
            ])),
            urls: Arc::clone(&urls),
        });
        let mut tiers = vec![
            vec![
                "http://first/announce".to_string(),
                "http://second/announce".to_string(),
            ],
            vec!["http://backup/announce".to_string()],
        ];
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };

        let (tracker, response) = manager
            .request_tiers(&mut tiers, &request, &mut HashSet::new())
            .await
            .unwrap();

        assert_eq!(tracker, "http://backup/announce");
        assert!(matches!(response, TrackerResponse::Success(_)));
        assert_eq!(
            urls.lock()
                .unwrap()
                .iter()
                .map(|url| url.host_str().unwrap().to_string())
                .collect::<Vec<_>>(),
            vec!["first", "second", "backup"]
        );
        assert_eq!(
            tiers[0],
            vec!["http://first/announce", "http://second/announce"]
        );
        assert_eq!(tiers[1], vec!["http://backup/announce"]);
    }

    #[tokio::test]
    async fn request_tiers_rejects_empty_tracker_candidates() {
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        });
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };

        let error = manager
            .request_tiers(&mut [], &request, &mut HashSet::new())
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "torrent has no tracker URL");
    }

    #[tokio::test]
    async fn request_tiers_moves_successful_tracker_to_front_of_its_tier() {
        let manager = TrackerManager::with_client(TieredTrackerHttpClient {
            responses: Mutex::new(VecDeque::from([
                Err("offline"),
                Ok(b"d8:intervali30e5:peerslee".to_vec()),
            ])),
            urls: Arc::new(Mutex::new(Vec::new())),
        });
        let mut tiers = vec![
            vec![
                "http://first/announce".to_string(),
                "http://winner/announce".to_string(),
                "http://untried/announce".to_string(),
            ],
            vec!["http://backup/announce".to_string()],
        ];
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };

        manager
            .request_tiers(&mut tiers, &request, &mut HashSet::new())
            .await
            .unwrap();

        assert_eq!(
            tiers,
            vec![
                vec![
                    "http://winner/announce".to_string(),
                    "http://first/announce".to_string(),
                    "http://untried/announce".to_string(),
                ],
                vec!["http://backup/announce".to_string()],
            ]
        );
    }

    #[test]
    fn test_next_announce_delay_uses_success_interval() {
        let response =
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 120,
                external_ip: None,
                peers: Vec::new(),
                ..Default::default()
            });

        assert_eq!(
            next_announce_delay(&response).unwrap(),
            Duration::from_secs(120)
        );
    }

    #[test]
    fn test_next_announce_delay_rejects_failed_or_non_positive_response() {
        let failed = TrackerResponse::Failed(crate::tracker::response::TrackerResponseFailInfo {
            fail_reason: "unavailable".to_string(),
        });
        assert_eq!(
            next_announce_delay(&failed).unwrap_err().to_string(),
            "failed tracker response has no announce interval"
        );

        for interval in [0, -1] {
            let invalid =
                TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                    interval,
                    peers: Vec::new(),
                    external_ip: None,
                    ..Default::default()
                });
            assert_eq!(
                next_announce_delay(&invalid).unwrap_err().to_string(),
                "tracker announce interval must be positive"
            );
        }
    }

    #[tokio::test]
    async fn periodic_invalid_interval_waits_for_shutdown_then_stops_registered_trackers() {
        for interval in [0, -1] {
            let urls = Arc::new(Mutex::new(Vec::new()));
            let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
                response: b"d8:intervali30e5:peerslee".to_vec(),
                urls: Arc::clone(&urls),
            });
            let tracker = "http://tracker.example/announce".to_string();
            let request = TrackerRequestParam {
                info_hash: [1; 20],
                peer_id: [2; 20],
                ip: None,
                port: 6881,
                uploaded: 0,
                downloaded: 0,
                left: 1,
                event: Some(TrackerAnnouncementEvent::Started),
            };
            let mut tiers = vec![vec![tracker.clone()]];
            let mut started_trackers = HashSet::new();
            manager
                .request_tiers(&mut tiers, &request, &mut started_trackers)
                .await
                .unwrap();
            assert!(started_trackers.contains(&tracker));
            let initial_response = TrackerResponse::Success(TrackerResponseSuccessInfo {
                interval,
                peers: Vec::new(),
                external_ip: None,
                ..Default::default()
            });
            let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
            let sleeper = RecordingTrackerSleeper {
                durations: Arc::new(Mutex::new(Vec::new())),
            };
            let periodic = manager.run_periodic_announces(
                tiers,
                HashSet::new(),
                Vec::new(),
                &request,
                initial_response,
                &sleeper,
                tokio::sync::watch::channel(TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                })
                .1,
                None,
                shutdown_receiver,
            );
            tokio::pin!(periodic);

            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut periodic)
                    .await
                    .is_err(),
                "invalid interval {interval} ended the tracker lifecycle before shutdown"
            );
            assert_eq!(urls.lock().unwrap().len(), 1);

            shutdown_sender.send(true).unwrap();
            let error = tokio::time::timeout(Duration::from_secs(1), &mut periodic)
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                "tracker announce interval must be positive"
            );
            let events = urls
                .lock()
                .unwrap()
                .iter()
                .map(|url| {
                    url.query_pairs()
                        .find(|(key, _)| key == "event")
                        .map(|(_, value)| value.into_owned())
                })
                .collect::<Vec<_>>();
            assert_eq!(
                events,
                vec![Some("started".to_string()), Some("stopped".to_string())]
            );
        }
    }

    #[tokio::test]
    async fn test_request_after_interval_waits_then_reannounces_once() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(crate::tracker::request_param::TrackerAnnouncementEvent::Started),
        };
        let previous =
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 15,
                external_ip: None,
                peers: Vec::new(),
                ..Default::default()
            });
        let durations = Arc::new(Mutex::new(Vec::new()));
        let sleeper = RecordingTrackerSleeper {
            durations: Arc::clone(&durations),
        };

        let response = manager
            .request_after_interval(
                "http://tracker.example/announce",
                &request,
                &previous,
                &sleeper,
            )
            .await
            .unwrap();

        assert_eq!(*durations.lock().unwrap(), vec![Duration::from_secs(15)]);
        assert!(matches!(response, TrackerResponse::Success(_)));
        assert_eq!(
            request.event,
            Some(crate::tracker::request_param::TrackerAnnouncementEvent::Started)
        );
        let urls = urls.lock().unwrap();
        assert_eq!(urls.len(), 1);
        assert!(!urls[0].query_pairs().any(|(key, _value)| key == "event"));
    }

    #[tokio::test]
    async fn test_request_after_interval_rejects_failure_without_waiting() {
        let manager = TrackerManager::with_client(MockTrackerHttpClient {
            response: Vec::new(),
        });
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let previous = TrackerResponse::Failed(crate::tracker::response::TrackerResponseFailInfo {
            fail_reason: "unavailable".to_string(),
        });
        let durations = Arc::new(Mutex::new(Vec::new()));
        let sleeper = RecordingTrackerSleeper {
            durations: Arc::clone(&durations),
        };

        let error = manager
            .request_after_interval(
                "http://tracker.example/announce",
                &request,
                &previous,
                &sleeper,
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "failed tracker response has no announce interval"
        );
        assert!(durations.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_request_with_event_overrides_only_request_copy() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };

        manager
            .request_with_event(
                "http://tracker.example/announce",
                &request,
                TrackerAnnouncementEvent::Stopped,
            )
            .await
            .unwrap();

        assert_eq!(request.event, Some(TrackerAnnouncementEvent::Started));
        let urls = urls.lock().unwrap();
        assert_eq!(urls.len(), 1);
        assert!(
            urls[0]
                .query_pairs()
                .any(|(key, value)| { key == "event" && value == "stopped" })
        );
    }

    #[tokio::test]
    async fn test_periodic_announces_use_latest_interval_and_stop_during_wait() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let initial_response =
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 15,
                external_ip: None,
                peers: Vec::new(),
                ..Default::default()
            });
        let durations = Arc::new(Mutex::new(Vec::new()));
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let sleeper = StoppingTrackerSleeper {
            durations: Arc::clone(&durations),
            stop_after: 2,
            shutdown: shutdown_sender,
        };
        let (observations, mut observed) = tokio::sync::mpsc::unbounded_channel();

        let latest = manager
            .run_periodic_announces(
                vec![vec!["http://tracker.example/announce".to_string()]],
                HashSet::from(["http://tracker.example/announce".to_string()]),
                Vec::new(),
                &request,
                initial_response,
                &sleeper,
                tokio::sync::watch::channel(TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                })
                .1,
                Some(observations),
                shutdown_receiver,
            )
            .await
            .unwrap();

        assert_eq!(
            *durations.lock().unwrap(),
            vec![Duration::from_secs(15), Duration::from_secs(30)]
        );
        let urls = urls.lock().unwrap();
        assert_eq!(urls.len(), 2);
        assert_eq!(
            observed.try_recv().unwrap(),
            ("http://tracker.example/announce".to_string(), Vec::new())
        );
        assert!(
            urls[1]
                .query_pairs()
                .any(|(key, value)| key == "event" && value == "stopped")
        );
        assert!(matches!(
            latest,
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 30,
                external_ip: None,
                ..
            })
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn periodic_announce_transport_failure_retries_and_later_recovers() {
        crate::network_budget::with_isolated_tracker_budget(async {
            let urls = Arc::new(Mutex::new(Vec::new()));
            let manager = TrackerManager::with_client(TieredTrackerHttpClient {
                responses: Mutex::new(VecDeque::from([
                    Err("temporary transport outage"),
                    Ok(b"d8:intervali20e5:peerslee".to_vec()),
                    Ok(b"d8:intervali20e5:peerslee".to_vec()),
                ])),
                urls: Arc::clone(&urls),
            });
            let request = TrackerRequestParam {
                info_hash: [0; 20],
                peer_id: [0; 20],
                ip: None,
                port: 6881,
                uploaded: 0,
                downloaded: 0,
                left: 1,
                event: Some(TrackerAnnouncementEvent::Started),
            };
            let initial_response = TrackerResponse::Success(TrackerResponseSuccessInfo {
                interval: 10,
                external_ip: None,
                peers: Vec::new(),
                ..Default::default()
            });
            let durations = Arc::new(Mutex::new(Vec::new()));
            let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
            struct AdvancingSleeper(StoppingTrackerSleeper);
            impl TrackerSleeper for AdvancingSleeper {
                async fn sleep(&self, duration: Duration) {
                    tokio::time::sleep(duration).await;
                    self.0.sleep(duration).await;
                }
            }
            let sleeper = AdvancingSleeper(StoppingTrackerSleeper {
                durations: Arc::clone(&durations),
                stop_after: 8,
                shutdown: shutdown_sender,
            });

            let latest = manager
                .run_periodic_announces(
                    vec![vec!["http://tracker.example/announce".to_string()]],
                    HashSet::from(["http://tracker.example/announce".to_string()]),
                    Vec::new(),
                    &request,
                    initial_response,
                    &sleeper,
                    tokio::sync::watch::channel(TrackerTransferStats {
                        downloaded: 0,
                        uploaded: 0,
                        left: 1,
                    })
                    .1,
                    None,
                    shutdown_receiver,
                )
                .await
                .unwrap();

            assert_eq!(
                *durations.lock().unwrap(),
                [
                    vec![Duration::from_secs(10); 7],
                    vec![Duration::from_secs(20)]
                ]
                .concat()
            );
            let urls = urls.lock().unwrap();
            assert_eq!(urls.len(), 3);
            assert_eq!(
                urls.iter()
                    .map(|url| {
                        url.query_pairs()
                            .find(|(key, _)| key == "event")
                            .map(|(_, value)| value.into_owned())
                    })
                    .collect::<Vec<_>>(),
                vec![None, None, Some("stopped".to_string())]
            );
            assert!(matches!(
                latest,
                TrackerResponse::Success(TrackerResponseSuccessInfo { interval: 20, .. })
            ));
        })
        .await;
    }

    #[tokio::test]
    async fn periodic_announces_reuse_promoted_tracker_tier_order() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(TieredTrackerHttpClient {
            responses: Mutex::new(VecDeque::from([
                Err("first tracker offline"),
                Ok(b"d8:intervali20e5:peerslee".to_vec()),
                Ok(b"d8:intervali30e5:peerslee".to_vec()),
                Ok(b"d8:intervali30e5:peerslee".to_vec()),
                Ok(b"d8:intervali30e5:peerslee".to_vec()),
            ])),
            urls: Arc::clone(&urls),
        });
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let initial_response =
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 10,
                external_ip: None,
                peers: Vec::new(),
                ..Default::default()
            });
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let sleeper = StoppingTrackerSleeper {
            durations: Arc::new(Mutex::new(Vec::new())),
            stop_after: 3,
            shutdown: shutdown_sender,
        };

        let latest = manager
            .run_periodic_announces(
                vec![vec![
                    "http://first/announce".to_string(),
                    "http://winner/announce".to_string(),
                ]],
                HashSet::from(["http://first/announce".to_string()]),
                Vec::new(),
                &request,
                initial_response,
                &sleeper,
                tokio::sync::watch::channel(TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                })
                .1,
                None,
                shutdown_receiver,
            )
            .await
            .unwrap();

        assert_eq!(
            urls.lock()
                .unwrap()
                .iter()
                .map(|url| url.host_str().unwrap().to_string())
                .collect::<Vec<_>>(),
            vec!["first", "winner", "winner", "winner", "first"]
        );
        let urls = urls.lock().unwrap();
        let events = urls
            .iter()
            .map(|url| {
                url.query_pairs()
                    .find(|(key, _)| key == "event")
                    .map(|(_, value)| value.into_owned())
            })
            .collect::<Vec<_>>();
        assert_eq!(
            events,
            vec![
                None,
                Some("started".to_string()),
                None,
                Some("stopped".to_string()),
                Some("stopped".to_string()),
            ]
        );
        assert!(matches!(
            latest,
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 30,
                external_ip: None,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn periodic_tracker_switch_observes_only_new_tracker_peers() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let mut new_tracker_response = b"d8:intervali30e5:peers6:".to_vec();
        new_tracker_response.extend_from_slice(&[192, 0, 2, 20, 0x1a, 0xe1]);
        new_tracker_response.push(b'e');
        let manager = TrackerManager::with_client(TieredTrackerHttpClient {
            responses: Mutex::new(VecDeque::from([
                Err("old tracker offline"),
                Ok(new_tracker_response),
                Ok(b"d8:intervali30e5:peerslee".to_vec()),
                Ok(b"d8:intervali30e5:peerslee".to_vec()),
            ])),
            urls: Arc::clone(&urls),
        });
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let initial_response =
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 10,
                external_ip: None,
                peers: vec![crate::tracker::response::PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.10".to_string(),
                    port: 6881,
                }],
                ..Default::default()
            });
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let sleeper = StoppingTrackerSleeper {
            durations: Arc::new(Mutex::new(Vec::new())),
            stop_after: 2,
            shutdown: shutdown_sender,
        };
        let (observations, mut observed) = tokio::sync::mpsc::unbounded_channel();

        manager
            .run_periodic_announces(
                vec![vec![
                    "http://old/announce".to_string(),
                    "http://new/announce".to_string(),
                ]],
                HashSet::from(["http://old/announce".to_string()]),
                Vec::new(),
                &request,
                initial_response,
                &sleeper,
                tokio::sync::watch::channel(TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                })
                .1,
                Some(observations),
                shutdown_receiver,
            )
            .await
            .unwrap();

        assert_eq!(
            observed.try_recv().unwrap(),
            (
                "http://new/announce".to_string(),
                vec![crate::tracker::response::PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.20".to_string(),
                    port: 6881,
                }]
            )
        );
        assert!(observed.try_recv().is_err());
        assert_eq!(
            urls.lock()
                .unwrap()
                .iter()
                .map(|url| url.host_str().unwrap().to_string())
                .collect::<Vec<_>>(),
            vec!["old", "new", "new", "old"]
        );
    }

    #[tokio::test]
    async fn periodic_tracker_sends_completed_once_when_completion_signal_changes() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 5,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let initial_response =
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 10,
                external_ip: None,
                peers: Vec::new(),
                ..Default::default()
            });
        let (transfer_stats_sender, transfer_stats_receiver) =
            tokio::sync::watch::channel(TrackerTransferStats {
                downloaded: 0,
                uploaded: 0,
                left: 5,
            });
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let sleeper = CompletingTrackerSleeper {
            calls: Arc::new(Mutex::new(0)),
            transfer_stats: transfer_stats_sender,
            shutdown: shutdown_sender,
        };

        manager
            .run_periodic_announces(
                vec![vec!["http://active/announce".to_string()]],
                HashSet::from(["http://active/announce".to_string()]),
                Vec::new(),
                &request,
                initial_response,
                &sleeper,
                transfer_stats_receiver,
                None,
                shutdown_receiver,
            )
            .await
            .unwrap();

        let events = urls
            .lock()
            .unwrap()
            .iter()
            .map(|url| {
                url.query_pairs()
                    .find(|(key, _)| key == "event")
                    .map(|(_, value)| value.into_owned())
            })
            .collect::<Vec<_>>();
        assert_eq!(
            events,
            vec![
                None,
                Some("completed".to_string()),
                Some("stopped".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn shutdown_with_zero_left_announces_completed_before_stopped() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 5,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let initial_response =
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 10,
                external_ip: None,
                peers: Vec::new(),
                ..Default::default()
            });
        let stats_receiver = tokio::sync::watch::channel(TrackerTransferStats {
            downloaded: 5,
            uploaded: 0,
            left: 0,
        })
        .1;
        let shutdown_receiver = tokio::sync::watch::channel(true).1;
        let sleeper = RecordingTrackerSleeper {
            durations: Arc::new(Mutex::new(Vec::new())),
        };

        manager
            .run_periodic_announces(
                vec![vec!["http://active/announce".to_string()]],
                HashSet::from(["http://active/announce".to_string()]),
                Vec::new(),
                &request,
                initial_response,
                &sleeper,
                stats_receiver,
                None,
                shutdown_receiver,
            )
            .await
            .unwrap();

        let events = urls
            .lock()
            .unwrap()
            .iter()
            .map(|url| {
                url.query_pairs()
                    .find(|(key, _)| key == "event")
                    .map(|(_, value)| value.into_owned())
            })
            .collect::<Vec<_>>();
        assert_eq!(
            events,
            vec![Some("completed".to_string()), Some("stopped".to_string()),]
        );
    }

    #[tokio::test]
    async fn stopped_announce_skips_trackers_that_never_started_successfully() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let mut tiers = vec![vec![
            "http://never-started/announce".to_string(),
            "http://active/announce".to_string(),
        ]];
        let mut started = HashSet::from(["http://active/announce".to_string()]);
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };

        manager
            .request_event_to_started_trackers(
                &mut tiers,
                &mut started,
                None,
                &request,
                TrackerAnnouncementEvent::Stopped,
            )
            .await
            .unwrap();

        let urls = urls.lock().unwrap();
        assert_eq!(urls.len(), 1);
        assert_eq!(urls[0].host_str(), Some("active"));
        assert!(
            urls[0]
                .query_pairs()
                .any(|(key, value)| key == "event" && value == "stopped")
        );
    }

    #[tokio::test]
    async fn stopped_announce_is_broadcast_to_every_started_tracker() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let first = "http://first-started/announce".to_owned();
        let second = "http://second-started/announce".to_owned();
        let mut tiers = vec![vec![first.clone()], vec![second.clone()]];
        let mut started = HashSet::from([first, second]);
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };

        manager
            .request_stopped(
                &mut tiers,
                &mut started,
                &request,
                TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                },
            )
            .await
            .unwrap();

        let urls = urls.lock().unwrap();
        assert_eq!(urls.len(), 2);
        assert_eq!(urls[0].host_str(), Some("first-started"));
        assert_eq!(urls[1].host_str(), Some("second-started"));
        assert!(urls.iter().all(|url| {
            url.query_pairs()
                .any(|(key, value)| key == "event" && value == "stopped")
        }));
    }

    #[tokio::test]
    async fn stopped_announces_start_concurrently_when_one_tracker_hangs() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let release_first = Arc::new(tokio::sync::Notify::new());
        let manager = Arc::new(TrackerManager::with_client(
            BlockingFirstTrackerHttpClient {
                urls: Arc::clone(&urls),
                release_first: Arc::clone(&release_first),
            },
        ));
        let first = "http://first-started/announce".to_owned();
        let second = "http://second-started/announce".to_owned();
        let mut tiers = vec![vec![first.clone()], vec![second.clone()]];
        let mut started = HashSet::from([first, second]);
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let announce = tokio::spawn(async move {
            manager
                .request_stopped(
                    &mut tiers,
                    &mut started,
                    &request,
                    TrackerTransferStats {
                        downloaded: 0,
                        uploaded: 0,
                        left: 1,
                    },
                )
                .await
                .map_err(|error| error.to_string())
        });

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if urls.lock().unwrap().len() == 2 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the second stopped announce should not wait for the first tracker");
        release_first.notify_one();
        announce.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn started_registry_broadcasts_tex_and_local_trackers_outside_caller_sets() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let tex = "http://tex-candidate/announce".to_owned();
        let local = "http://local-discovery/announce".to_owned();
        let request = TrackerRequestParam {
            info_hash: [7; 20],
            peer_id: [8; 20],
            ip: None,
            port: 6881,
            uploaded: 1,
            downloaded: 2,
            left: 3,
            event: None,
        };

        manager
            .request_tiers(&mut [vec![tex.clone()]], &request, &mut HashSet::new())
            .await
            .unwrap();
        manager.enable_local_tracker_discovery();
        manager.local_trackers.lock().await.push(local.clone());
        manager
            .announce_discovered_local_trackers(None, &request, &[])
            .await;
        urls.lock().unwrap().clear();

        manager
            .request_completed(
                &mut [],
                &mut HashSet::new(),
                &request,
                TrackerTransferStats {
                    downloaded: 3,
                    uploaded: 1,
                    left: 0,
                },
            )
            .await
            .unwrap();

        let completed_hosts = urls
            .lock()
            .unwrap()
            .iter()
            .filter(|url| {
                url.query_pairs()
                    .any(|(key, value)| key == "event" && value == "completed")
            })
            .map(|url| url.host_str().unwrap().to_owned())
            .collect::<HashSet<_>>();
        assert_eq!(
            completed_hosts,
            HashSet::from(["tex-candidate".to_owned(), "local-discovery".to_owned()])
        );
        urls.lock().unwrap().clear();

        manager
            .request_stopped(
                &mut [],
                &mut HashSet::new(),
                &request,
                TrackerTransferStats {
                    downloaded: 3,
                    uploaded: 1,
                    left: 0,
                },
            )
            .await
            .unwrap();

        let stopped_hosts = urls
            .lock()
            .unwrap()
            .iter()
            .filter(|url| {
                url.query_pairs()
                    .any(|(key, value)| key == "event" && value == "stopped")
            })
            .map(|url| url.host_str().unwrap().to_owned())
            .collect::<HashSet<_>>();
        assert_eq!(
            stopped_hosts,
            HashSet::from(["tex-candidate".to_owned(), "local-discovery".to_owned()])
        );
    }

    #[tokio::test]
    async fn local_tracker_lifecycle_events_do_not_enter_global_registry() {
        let directory = tempfile::tempdir().unwrap();
        let registry = Arc::new(TrackerRegistry::new(directory.path().join("trackers.json")));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::new(Mutex::new(Vec::new())),
        });
        manager
            .attach_successful_tracker_registry(Arc::clone(&registry))
            .unwrap();
        manager.enable_local_tracker_discovery();
        manager
            .local_trackers
            .lock()
            .await
            .push("http://local-only/announce".to_owned());
        let request = TrackerRequestParam {
            info_hash: [19; 20],
            peer_id: [20; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        manager
            .announce_discovered_local_trackers(None, &request, &[])
            .await;

        manager
            .request_completed(
                &mut [],
                &mut HashSet::new(),
                &request,
                TrackerTransferStats {
                    downloaded: 1,
                    uploaded: 0,
                    left: 0,
                },
            )
            .await
            .unwrap();
        manager
            .request_stopped(
                &mut [],
                &mut HashSet::new(),
                &request,
                TrackerTransferStats {
                    downloaded: 1,
                    uploaded: 0,
                    left: 0,
                },
            )
            .await
            .unwrap();

        assert!(registry.load().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn started_registry_prevents_duplicate_started_across_local_sets() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let tracker = "http://shared-candidate/announce".to_owned();
        let request = TrackerRequestParam {
            info_hash: [9; 20],
            peer_id: [10; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };

        for _ in 0..2 {
            manager
                .request_tiers(&mut [vec![tracker.clone()]], &request, &mut HashSet::new())
                .await
                .unwrap();
        }

        let urls = urls.lock().unwrap();
        assert_eq!(urls.len(), 2);
        assert!(
            urls[0]
                .query_pairs()
                .any(|(key, value)| key == "event" && value == "started")
        );
        assert!(!urls[1].query_pairs().any(|(key, _)| key == "event"));
    }

    #[tokio::test]
    async fn started_registry_isolated_by_info_hash_and_peer_id() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let first_tracker = "http://first-session/announce".to_owned();
        let second_tracker = "http://second-session/announce".to_owned();
        let first_request = TrackerRequestParam {
            info_hash: [11; 20],
            peer_id: [12; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let second_request = TrackerRequestParam {
            info_hash: [13; 20],
            peer_id: [14; 20],
            ..first_request.clone()
        };

        manager
            .request_tiers(
                &mut [vec![first_tracker]],
                &first_request,
                &mut HashSet::new(),
            )
            .await
            .unwrap();
        manager
            .request_tiers(
                &mut [vec![second_tracker]],
                &second_request,
                &mut HashSet::new(),
            )
            .await
            .unwrap();
        urls.lock().unwrap().clear();

        manager
            .request_stopped(
                &mut [],
                &mut HashSet::new(),
                &first_request,
                TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                },
            )
            .await
            .unwrap();
        assert_eq!(urls.lock().unwrap()[0].host_str(), Some("first-session"));
        urls.lock().unwrap().clear();

        manager
            .request_stopped(
                &mut [],
                &mut HashSet::new(),
                &second_request,
                TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                },
            )
            .await
            .unwrap();
        assert_eq!(urls.lock().unwrap()[0].host_str(), Some("second-session"));
    }

    #[tokio::test]
    async fn cancelled_stopped_announce_does_not_leave_registered_session() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let stopped_started = Arc::new(tokio::sync::Notify::new());
        let manager = TrackerManager::with_client(BlockingStoppedTrackerHttpClient {
            urls: Arc::clone(&urls),
            stopped_started: Arc::clone(&stopped_started),
            release_stopped: Arc::new(tokio::sync::Notify::new()),
        });
        let tracker = "http://blocking-stopped/announce".to_owned();
        let request = TrackerRequestParam {
            info_hash: [15; 20],
            peer_id: [16; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        manager
            .request_tiers(&mut [vec![tracker]], &request, &mut HashSet::new())
            .await
            .unwrap();
        urls.lock().unwrap().clear();

        let calls_after_cancel = {
            let mut first_started = HashSet::new();
            let first_stopped = manager.request_stopped(
                &mut [],
                &mut first_started,
                &request,
                TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                },
            );
            tokio::pin!(first_stopped);
            tokio::select! {
                _ = stopped_started.notified() => {}
                result = &mut first_stopped => panic!("stopped request unexpectedly finished: {result:?}"),
            }
            urls.lock().unwrap().len()
        };

        assert!(
            manager
                .telemetry
                .snapshot()
                .iter()
                .all(|entry| entry.status != TrackerTelemetryStatus::Updating)
        );

        let second = manager
            .request_stopped(
                &mut [],
                &mut HashSet::new(),
                &request,
                TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                },
            )
            .await
            .unwrap();

        assert!(second.is_none());
        assert_eq!(urls.lock().unwrap().len(), calls_after_cancel);
    }

    #[tokio::test]
    async fn registered_stopped_uses_latest_request_and_remembers_source_ips() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(SourceAwareTrackerHttpClient {
            requests: Arc::clone(&requests),
        });
        let tracker = "http://source-bound/announce".to_owned();
        let source_ips = [
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)),
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2)),
        ];
        let mut request = TrackerRequestParam {
            info_hash: [17; 20],
            peer_id: [18; 20],
            ip: None,
            port: 6881,
            uploaded: 1,
            downloaded: 2,
            left: 30,
            event: None,
        };
        manager
            .request_tiers_from_sources(
                &mut [vec![tracker.clone()]],
                &source_ips,
                &request,
                &mut HashSet::new(),
            )
            .await
            .unwrap();
        request.uploaded = 11;
        request.downloaded = 22;
        request.left = 3;
        manager
            .request_tiers_from_sources(
                &mut [vec![tracker]],
                &source_ips,
                &request,
                &mut HashSet::new(),
            )
            .await
            .unwrap();
        requests.lock().unwrap().clear();

        manager
            .request_registered_stopped(request.info_hash, request.peer_id)
            .await
            .unwrap();

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests
                .iter()
                .map(|(source, _)| *source)
                .collect::<HashSet<_>>(),
            HashSet::from(source_ips)
        );
        for (_, url) in requests.iter() {
            let pairs = url.query_pairs().collect::<HashMap<_, _>>();
            assert_eq!(pairs.get("event").map(AsRef::as_ref), Some("stopped"));
            assert_eq!(pairs.get("uploaded").map(AsRef::as_ref), Some("11"));
            assert_eq!(pairs.get("downloaded").map(AsRef::as_ref), Some("22"));
            assert_eq!(pairs.get("left").map(AsRef::as_ref), Some("3"));
        }
    }

    #[tokio::test]
    async fn completed_announce_uses_started_tracker_with_zero_left() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerHttpClient {
            response: b"d8:intervali30e5:peerslee".to_vec(),
            urls: Arc::clone(&urls),
        });
        let mut tiers = vec![vec![
            "http://never-started/announce".to_string(),
            "http://active/announce".to_string(),
        ]];
        let mut started = HashSet::from(["http://active/announce".to_string()]);
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 10,
            left: 5,
            event: None,
        };

        manager
            .request_completed(
                &mut tiers,
                &mut started,
                &request,
                TrackerTransferStats {
                    downloaded: 10,
                    uploaded: 0,
                    left: 0,
                },
            )
            .await
            .unwrap();

        let urls = urls.lock().unwrap();
        assert_eq!(urls.len(), 1);
        assert_eq!(urls[0].host_str(), Some("active"));
        let query = urls[0]
            .query_pairs()
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(
            query.get("event").map(|value| value.as_ref()),
            Some("completed")
        );
        assert_eq!(query.get("left").map(|value| value.as_ref()), Some("0"));
        assert_eq!(
            query.get("downloaded").map(|value| value.as_ref()),
            Some("10")
        );
    }

    #[tokio::test]
    async fn source_bound_partial_seed_completion_keeps_paused_for_all_started_trackers() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(SourceAwareTrackerHttpClient {
            requests: Arc::clone(&requests),
        });
        let first = "http://first-active/announce".to_string();
        let second = "http://second-active/announce".to_string();
        let mut tiers = vec![vec![first.clone(), second.clone()]];
        let mut started = HashSet::from([first, second]);
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 10,
            left: 0,
            event: Some(TrackerAnnouncementEvent::Paused),
        };

        manager
            .request_completed_from_sources(
                &mut tiers,
                &mut started,
                &["192.0.2.1".parse().unwrap()],
                &request,
                TrackerTransferStats {
                    downloaded: 10,
                    uploaded: 0,
                    left: 0,
                },
            )
            .await
            .unwrap();

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests
                .iter()
                .map(|(_, url)| url.host_str().unwrap().to_owned())
                .collect::<HashSet<_>>(),
            HashSet::from(["first-active".to_owned(), "second-active".to_owned()])
        );
        for (_, url) in requests.iter() {
            let query = url.query_pairs().collect::<HashMap<_, _>>();
            assert_eq!(
                query.get("event").map(|value| value.as_ref()),
                Some("paused")
            );
            assert_eq!(query.get("left").map(|value| value.as_ref()), Some("0"));
        }
    }

    #[test]
    fn test_tracker_binary_query_params_are_encoded_once() {
        let mut info_hash = [b'a'; 20];
        info_hash[..4].copy_from_slice(&[0x00, 0xff, b' ', b'%']);
        let mut peer_id = [b'b'; 20];
        peer_id[..4].copy_from_slice(&[0x00, 0xff, b' ', b'%']);
        let request = TrackerRequestParam {
            info_hash,
            peer_id,
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let mut url = Url::parse("http://tracker.example/announce?passkey=abc").unwrap();

        request.append_to_url(&mut url).unwrap();

        let query = url.query().unwrap();
        assert!(query.contains("passkey=abc"));
        assert!(query.contains("info_hash=%00%FF%20%25"));
        assert!(query.contains("peer_id=%00%FF%20%25"));
        assert!(!query.contains("%2500"));
        assert!(!query.contains("%25FF"));
    }

    #[test]
    fn test_tracker_announce_rejects_zero_port() {
        let request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 0,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let mut url = Url::parse("http://tracker.example/announce").unwrap();

        let result = request.append_to_url(&mut url);

        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err().to_string(),
            "tracker announce port must be greater than zero"
        );
        assert!(url.query().is_none());
    }

    #[tokio::test]
    async fn test_tracker_announce_uses_bound_peer_listener_port() {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let listener_port = listener.local_addr().unwrap().port();
        let mut request = TrackerRequestParam {
            info_hash: [0; 20],
            peer_id: [0; 20],
            ip: None,
            port: 0,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(crate::tracker::request_param::TrackerAnnouncementEvent::Started),
        };
        request.set_port_from_listener(&listener).unwrap();
        let mut url = Url::parse("http://tracker.example/announce").unwrap();

        request.append_to_url(&mut url).unwrap();

        assert_ne!(listener_port, 0);
        assert_eq!(request.port, listener_port);
        assert!(
            url.query_pairs()
                .any(|(key, value)| { key == "port" && value == listener_port.to_string() })
        );
    }

    #[test]
    fn test_tracker_announce_event_query_values() {
        let cases = [
            (
                Some(crate::tracker::request_param::TrackerAnnouncementEvent::Started),
                Some("started"),
            ),
            (
                Some(crate::tracker::request_param::TrackerAnnouncementEvent::Completed),
                Some("completed"),
            ),
            (
                Some(crate::tracker::request_param::TrackerAnnouncementEvent::Stopped),
                Some("stopped"),
            ),
            (None, None),
        ];

        for (event, expected) in cases {
            let request = TrackerRequestParam {
                info_hash: [0; 20],
                peer_id: [0; 20],
                ip: None,
                port: 6881,
                uploaded: 0,
                downloaded: 0,
                left: 1,
                event,
            };
            let mut url = Url::parse("http://tracker.example/announce").unwrap();

            request.append_to_url(&mut url).unwrap();

            let actual = url
                .query_pairs()
                .find(|(key, _)| key == "event")
                .map(|(_, value)| value.into_owned());
            assert_eq!(actual.as_deref(), expected);
        }
    }

    #[test]
    fn test_tracker_announce_optional_ip_query_value() {
        let cases = [
            (None, None),
            (Some(String::new()), None),
            (Some("2001:db8::1".to_string()), Some("2001:db8::1")),
            (
                Some("peer.example.com".to_string()),
                Some("peer.example.com"),
            ),
        ];

        for (ip, expected) in cases {
            let request = TrackerRequestParam {
                info_hash: [0; 20],
                peer_id: [0; 20],
                ip,
                port: 6881,
                uploaded: 0,
                downloaded: 0,
                left: 1,
                event: None,
            };
            let mut url = Url::parse("http://tracker.example/announce").unwrap();

            request.append_to_url(&mut url).unwrap();

            let actual = url
                .query_pairs()
                .find(|(key, _)| key == "ip")
                .map(|(_, value)| value.into_owned());
            assert_eq!(actual.as_deref(), expected);
        }
    }
}
#[test]
fn tracker_telemetry_preserves_source_swarm_counts_and_unknown_values() {
    let telemetry = TrackerTelemetry::default();
    let public = "udp://public.example:80/announce".to_owned();
    let original = "https://torrent.example/announce".to_owned();
    telemetry.configure(
        &[vec![public.clone()], vec![original.clone()]],
        &HashSet::from([public.clone()]),
    );
    telemetry.success(
        &public,
        &TrackerResponseSuccessInfo {
            interval: 60,
            peers: vec![crate::tracker::response::PeerInfo {
                peer_id: None,
                ip: "192.0.2.10".to_owned(),
                port: 6881,
            }],
            complete: Some(12),
            incomplete: Some(34),
            downloaded: Some(56),
            external_ip: None,
        },
    );
    telemetry.success(
        &original,
        &TrackerResponseSuccessInfo {
            interval: 120,
            ..Default::default()
        },
    );

    let entries = telemetry.snapshot();
    let public = entries.iter().find(|entry| entry.url == public).unwrap();
    assert_eq!(public.source, TrackerTelemetrySource::Public);
    assert_eq!(public.tier, Some(0));
    assert_eq!(public.status, TrackerTelemetryStatus::Working);
    assert_eq!(
        (public.seeders, public.leechers, public.downloaded),
        (Some(12), Some(34), Some(56))
    );
    assert_eq!(public.returned_peers, Some(1));
    assert!(public.next_announce_at.is_some());

    let original = entries.iter().find(|entry| entry.url == original).unwrap();
    assert_eq!(original.status, TrackerTelemetryStatus::Empty);
    assert_eq!((original.seeders, original.leechers), (None, None));
    assert_eq!(original.returned_peers, Some(0));
}

#[cfg(test)]
mod discovery_telemetry_tests {
    use super::*;

    #[test]
    fn results_distinguish_unqueried_empty_failed_and_cancelled() {
        let telemetry = TrackerTelemetry::default();
        assert_eq!(telemetry.discovery_result("dht").returned, None);
        telemetry.record_discovery("dht", 14);
        assert_eq!(telemetry.discovery_result("dht").returned, Some(14));
        let old = telemetry.begin_discovery("dht");
        telemetry.record_discovery("dht", 0);
        drop(old);
        assert_eq!(telemetry.discovery_result("dht").status, Some("empty"));
        telemetry.begin_discovery("dht").finish(None);
        assert_eq!(telemetry.discovery_result("dht").status, Some("failed"));
        drop(telemetry.begin_discovery("dht"));
        assert_ne!(telemetry.discovery_result("dht").status, Some("updating"));
        assert_eq!(telemetry.discovery_result("dht").observations, 14);
        assert!(telemetry.discovery_result("dht").observed_at.is_some());
    }

    #[test]
    fn extension_results_are_task_scoped_and_reconfiguration_preserves_results() {
        let first = TrackerTelemetry::default();
        let second = TrackerTelemetry::default();
        for source in ["pex", "lsd", "tex"] {
            first.record_discovery(source, 3);
        }
        first.record_verified_tex();
        first.configure_discovery(true, true, true, true);
        assert_eq!(first.discovery_result("tex").verified, 1);
        assert_eq!(first.discovery_result("pex").returned, Some(3));
        assert_eq!(second.discovery_result("pex").returned, None);
    }
    #[tokio::test]
    async fn udp_client_wait_does_not_cool_healthy_tracker_in_isolated_process() {
        const MARKER: &str = "RBITTORRENT_UDP_WAIT_HEALTH_CHILD";
        let full_name = concat!(
            module_path!(),
            "::udp_client_wait_does_not_cool_healthy_tracker_in_isolated_process"
        );
        let (_, name) = full_name.split_once("::").unwrap();
        if std::env::var(MARKER).ok().as_deref() == Some(name) {
            tokio::time::timeout(
                Duration::from_secs(12),
                Box::pin(exercise_udp_client_wait_health()),
            )
            .await
            .expect("UDP health fixture deadline");
            return;
        }
        let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", name, "--nocapture", "--test-threads=1"])
            .env(MARKER, name)
            .kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(20), command.output())
            .await
            .expect("UDP child deadline")
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "child failed: {stdout}\n{stderr}");
        assert!(
            stdout.contains("1 passed"),
            "exact child test missing: {stdout}\n{stderr}"
        );
    }

    async fn exercise_udp_client_wait_health() {
        use std::net::Ipv4Addr;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        struct AbortUdp(tokio::task::JoinHandle<()>);
        impl Drop for AbortUdp {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let socket = tokio::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let tracker = format!("udp://{}/announce", socket.local_addr().unwrap());
        let packets = Arc::new(AtomicUsize::new(0));
        let malformed = Arc::new(AtomicBool::new(false));
        let count = packets.clone();
        let fail = malformed.clone();
        let _server = AbortUdp(tokio::spawn(async move {
            let mut buffer = [0; 2048];
            loop {
                let (length, source) = socket.recv_from(&mut buffer).await.unwrap();
                assert!(length >= 16);
                count.fetch_add(1, Ordering::SeqCst);
                let action = u32::from_be_bytes(buffer[8..12].try_into().unwrap());
                let mut response = Vec::new();
                response.extend_from_slice(&action.to_be_bytes());
                response.extend_from_slice(&buffer[12..16]);
                match action {
                    0 => response.extend_from_slice(&0x1122_u64.to_be_bytes()),
                    1 if !fail.load(Ordering::SeqCst) => {
                        response.extend_from_slice(&30_u32.to_be_bytes());
                        response.extend_from_slice(&0_u32.to_be_bytes());
                        response.extend_from_slice(&0_u32.to_be_bytes());
                    }
                    1 => {} // Matched transaction but truncated announce response.
                    _ => panic!("unexpected tracker action {action}"),
                }
                socket.send_to(&response, source).await.unwrap();
            }
        }));
        let root = tempfile::tempdir().unwrap();
        let registry = Arc::new(TrackerRegistry::new(root.path().join("health.json")));
        registry
            .record_success(&tracker, unix_time_now())
            .await
            .unwrap();
        let initial = registry.load().await.unwrap();
        let manager = TrackerManager::new();
        manager
            .attach_successful_tracker_registry(registry.clone())
            .unwrap();
        let ordinary_client = manager.udp_client_for_tracker(&tracker).await;
        let source_ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let source_client = manager
            .source_bound_udp_clients
            .lock()
            .await
            .client_for(&tracker, source_ip);
        let ordinary_guard = ordinary_client.lock().await;
        let source_guard = source_client.lock().await;
        let request = TrackerRequestParam {
            info_hash: [0x38; 20],
            peer_id: [0x39; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let mut ordinary_tiers = [vec![tracker.clone()]];
        let mut source_tiers = [vec![tracker.clone()]];
        let mut ordinary_started = HashSet::new();
        let mut source_started = HashSet::new();
        let sources = [source_ip];
        let (ordinary, source) = tokio::join!(
            Box::pin(manager.request_public_tiers_for_peers(
                &mut ordinary_tiers,
                &request,
                &mut ordinary_started
            )),
            Box::pin(manager.request_public_tiers_for_peers_from_sources(
                &mut source_tiers,
                &sources,
                &request,
                &mut source_started
            )),
        );
        for result in [ordinary, source] {
            let error = result.unwrap_err().to_string();
            assert!(error.contains("timed out"), "{error}");
        }
        assert_eq!(packets.load(Ordering::SeqCst), 0);
        assert_eq!(registry.load().await.unwrap(), initial);
        assert!(manager.runtime_retry_after.lock().await.is_empty());
        drop((ordinary_guard, source_guard));
        Box::pin(manager.request_public_tiers_for_peers(
            &mut ordinary_tiers,
            &request,
            &mut ordinary_started,
        ))
        .await
        .unwrap();
        Box::pin(manager.request_public_tiers_for_peers_from_sources(
            &mut source_tiers,
            &sources,
            &request,
            &mut source_started,
        ))
        .await
        .unwrap();
        assert_eq!(
            packets.load(Ordering::SeqCst),
            4,
            "both unlocked clients must really connect and announce"
        );
        malformed.store(true, Ordering::SeqCst);
        assert!(
            Box::pin(manager.request_public_tiers_for_peers(
                &mut ordinary_tiers,
                &request,
                &mut ordinary_started
            ))
            .await
            .is_err()
        );
        let received = packets.load(Ordering::SeqCst);
        assert!(received > 4);
        assert_eq!(registry.load().await.unwrap()[0].consecutive_failures, 1);
        assert!(
            Box::pin(manager.request_public_tiers_for_peers(
                &mut ordinary_tiers,
                &request,
                &mut ordinary_started
            ))
            .await
            .is_err()
        );
        assert_eq!(
            packets.load(Ordering::SeqCst),
            received,
            "real UDP failure still enters cooldown"
        );
    }
}
