use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::future::Future;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::Client;
use tokio::sync::Mutex as AsyncMutex;
use url::Url;
use urlencoding;

use crate::bencode::BencodeValue;
use crate::bittorrent_value::BittorrentValue;
use crate::tracker::local_discovery::{HickoryLocalTrackerResolver, discover_local_trackers};
use crate::tracker::registry::TrackerRegistry;
use crate::tracker::request_param::{
    TrackerAnnouncementEvent, TrackerRequestParam, TrackerTransferStats,
};
use crate::tracker::response::{TrackerResponse, TrackerResponseSuccessInfo};
use crate::tracker::udp::{
    DefaultUdpTrackerClient, SourceBoundUdpTrackerClients, SourceBoundUdpTrackerResult,
};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TrackerProtocol {
    Http,
    Udp,
}

enum TrackerCandidateFailure {
    Rejected(String),
    Request(String),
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
        _ => Err("tracker URL scheme must be http, https, or udp".into()),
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
    let mut errors = Vec::new();
    for (source_ip, response) in results {
        match response {
            Ok(TrackerResponse::Success(success)) => {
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
            external_ip: (!conflicting_external_ip).then_some(external_ip).flatten(),
        })),
        None => Err(if errors.is_empty() {
            empty_error.into()
        } else {
            errors.join("; ").into()
        }),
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

impl TrackerHttpClient for ReqwestTrackerHttpClient {
    fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
        let client = self.client.get_or_init(Client::new).clone();
        async move {
            let response = client.get(url).send().await?;
            Ok(response.bytes().await?.to_vec())
        }
    }

    async fn get_from(&self, url: Url, source_ip: IpAddr) -> Result<Vec<u8>, Box<dyn Error>> {
        let client = Client::builder()
            .no_proxy()
            .local_address(source_ip)
            .build()?;
        let response = client.get(url).send().await?;
        Ok(response.bytes().await?.to_vec())
    }
}

pub struct TrackerManager<C = ReqwestTrackerHttpClient> {
    http_client: C,
    announce_key: u32,
    udp_clients: AsyncMutex<HashMap<String, Arc<AsyncMutex<DefaultUdpTrackerClient>>>>,
    source_bound_udp_clients: AsyncMutex<SourceBoundUdpTrackerClients>,
    successful_tracker_registry: std::sync::OnceLock<Arc<TrackerRegistry>>,
    runtime_retry_after: AsyncMutex<HashMap<String, u64>>,
    local_tracker_discovery: AtomicBool,
    local_tracker_resolver: std::sync::OnceLock<HickoryLocalTrackerResolver>,
    local_trackers: AsyncMutex<Vec<String>>,
    local_started_trackers: AsyncMutex<HashSet<String>>,
    local_discovered_ips: AsyncMutex<HashSet<IpAddr>>,
}

impl TrackerManager<ReqwestTrackerHttpClient> {
    pub fn new() -> Self {
        let announce_key = rand::random();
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
            local_started_trackers: AsyncMutex::new(HashSet::new()),
            local_discovered_ips: AsyncMutex::new(HashSet::new()),
        }
    }
}

impl Default for TrackerManager<ReqwestTrackerHttpClient> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: TrackerHttpClient> TrackerManager<C> {
    pub fn with_client(http_client: C) -> Self {
        let announce_key = rand::random();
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
            local_started_trackers: AsyncMutex::new(HashSet::new()),
            local_discovered_ips: AsyncMutex::new(HashSet::new()),
        }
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
            tracing::warn!(tracker, %error, "successful tracker could not be persisted");
        }
    }

    async fn tracker_is_retryable(&self, tracker: &str) -> bool {
        let Some(registry) = self.successful_tracker_registry.get() else {
            return true;
        };
        let now = unix_time_now();
        if self
            .runtime_retry_after
            .lock()
            .await
            .get(tracker)
            .is_some_and(|retry_after| *retry_after > now)
        {
            tracing::debug!(tracker, "tracker is in runtime health backoff");
            return false;
        }
        match registry.retry_after(tracker).await {
            Ok(Some(retry_after)) if retry_after > now => {
                tracing::debug!(tracker, retry_after, "tracker is in health backoff");
                false
            }
            Ok(_) => true,
            Err(error) => {
                tracing::warn!(tracker, %error, "tracker health could not be read; attempting candidate");
                true
            }
        }
    }

    async fn record_failed_tracker(&self, tracker: &str) {
        let Some(registry) = self.successful_tracker_registry.get() else {
            return;
        };
        let now = unix_time_now();
        let retry_after = match registry.record_failure(tracker, now).await {
            Ok(retry_after) => retry_after,
            Err(error) => {
                tracing::warn!(tracker, %error, "tracker failure could not be persisted");
                now.saturating_add(60)
            }
        };
        self.runtime_retry_after
            .lock()
            .await
            .insert(tracker.to_owned(), retry_after);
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
            TrackerProtocol::Udp => {
                let client = self.udp_client_for_tracker(tracker).await;
                client.lock().await.request(tracker, request).await
            }
        }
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
        Ok(self
            .source_bound_udp_clients
            .lock()
            .await
            .request_all(tracker, source_ips, request)
            .await)
    }

    pub async fn request_http(
        &self,
        tracker: &str,
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let mut url = Url::parse(tracker)?;
        request.append_to_url(&mut url)?;

        let raw_data = self.http_client.get(url).await?;
        let data_bc = BencodeValue::decode(&raw_data)?;
        let data_value = BittorrentValue::from(data_bc);
        let resp = TrackerResponse::try_from(data_value)?;
        Ok(resp)
    }

    pub async fn request_http_from_source(
        &self,
        tracker: &str,
        source_ip: IpAddr,
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let mut url = Url::parse(tracker)?;
        request.append_to_url(&mut url)?;
        url.query_pairs_mut()
            .append_pair("key", &self.announce_key.to_string());

        let raw_data = self.http_client.get_from(url, source_ip).await?;
        let data_bc = BencodeValue::decode(&raw_data)?;
        let data_value = BittorrentValue::from(data_bc);
        TrackerResponse::try_from(data_value)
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
                        tracing::info!(%tracker, %external_ip, "BEP 22/25 local tracker discovered");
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
            let mut local_request = request.clone();
            if matches!(
                request.event,
                None | Some(TrackerAnnouncementEvent::Started | TrackerAnnouncementEvent::Paused)
            ) {
                local_request.event = if request.event == Some(TrackerAnnouncementEvent::Paused) {
                    Some(TrackerAnnouncementEvent::Paused)
                } else if self.local_started_trackers.lock().await.contains(&tracker) {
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
                    if matches!(
                        local_request.event,
                        Some(TrackerAnnouncementEvent::Started | TrackerAnnouncementEvent::Paused)
                    ) {
                        self.local_started_trackers
                            .lock()
                            .await
                            .insert(tracker.clone());
                    }
                    successes.push((tracker, success));
                }
                Err(_) => tracing::debug!(%tracker, "local tracker announce failed"),
            }
        }
        successes
    }

    async fn request_periodic_tiers(
        &self,
        tiers: &mut [Vec<String>],
        source_ips: &[IpAddr],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        if source_ips.is_empty() {
            self.request_tiers(tiers, request, started_trackers).await
        } else {
            self.request_tiers_from_sources(tiers, source_ips, request, started_trackers)
                .await
        }
    }

    async fn request_tiers_inner(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
        source_ips: Option<&[IpAddr]>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        let mut last_error = None;
        for tier in tiers.iter_mut() {
            for tracker_index in 0..tier.len() {
                let tracker = tier[tracker_index].clone();
                if !self.tracker_is_retryable(&tracker).await {
                    last_error = Some(format!("tracker {tracker} is waiting for health retry"));
                    continue;
                }
                let mut candidate_request = request.clone();
                if matches!(
                    request.event,
                    None | Some(TrackerAnnouncementEvent::Started)
                        | Some(TrackerAnnouncementEvent::Paused)
                ) {
                    candidate_request.event =
                        if request.event == Some(TrackerAnnouncementEvent::Paused) {
                            Some(TrackerAnnouncementEvent::Paused)
                        } else if started_trackers.contains(&tracker) {
                            None
                        } else {
                            Some(TrackerAnnouncementEvent::Started)
                        };
                }
                let request_result = match source_ips {
                    Some(source_ips) => match tracker_protocol(&tracker)
                        .map_err(|error| std::io::Error::other(error.to_string()))
                    {
                        Ok(TrackerProtocol::Udp) => match self
                            .request_udp_from_sources(&tracker, source_ips, &candidate_request)
                            .await
                        {
                            Ok(results) => merge_source_bound_udp_results(results),
                            Err(error) => Err(error),
                        },
                        Ok(TrackerProtocol::Http) => {
                            self.request_http_from_sources(&tracker, source_ips, &candidate_request)
                                .await
                        }
                        Err(error) => Err(Box::<dyn std::error::Error>::from(error)),
                    },
                    None => self.request(&tracker, &candidate_request).await,
                };
                let mut success = match successful_tracker_response(request_result) {
                    Ok(success) => success,
                    Err(TrackerCandidateFailure::Rejected(reason)) => {
                        tracing::warn!(
                            tracker = %tracker,
                            %reason,
                            "tracker candidate rejected announce"
                        );
                        last_error = Some(format!("tracker {tracker} rejected announce: {reason}"));
                        continue;
                    }
                    Err(TrackerCandidateFailure::Request(error)) => {
                        tracing::warn!(
                            tracker = %tracker,
                            %error,
                            "tracker candidate request failed"
                        );
                        last_error = Some(format!("tracker {tracker} request failed: {error}"));
                        if candidate_request.event != Some(TrackerAnnouncementEvent::Stopped) {
                            self.record_failed_tracker(&tracker).await;
                        }
                        continue;
                    }
                };
                if matches!(
                    candidate_request.event,
                    Some(TrackerAnnouncementEvent::Started | TrackerAnnouncementEvent::Paused)
                ) {
                    started_trackers.insert(tracker.clone());
                }
                if let Some(external_ip) = success.external_ip {
                    tracing::info!(tracker = %tracker, %external_ip, "tracker observed external IP");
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
                tier.remove(tracker_index);
                tier.insert(0, tracker.clone());
                self.record_successful_tracker(&tracker).await;
                return Ok((tracker, TrackerResponse::Success(success)));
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

        Err(last_error
            .unwrap_or_else(|| "torrent has no tracker URL".to_string())
            .into())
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
        self.request(tracker, &periodic_request).await
    }

    async fn request_event_to_started_trackers(
        &self,
        tiers: &mut [Vec<String>],
        started_trackers: &mut HashSet<String>,
        source_ips: Option<&[IpAddr]>,
        request: &TrackerRequestParam,
        event: TrackerAnnouncementEvent,
    ) -> Result<Option<(String, TrackerResponse)>, Box<dyn std::error::Error>> {
        let mut eligible_tiers = tiers
            .iter()
            .map(|tier| {
                tier.iter()
                    .filter(|tracker| started_trackers.contains(*tracker))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        if eligible_tiers.iter().all(Vec::is_empty) {
            return Ok(None);
        }

        let mut event_request = request.clone();
        event_request.event = Some(event);
        let (tracker, response) = self
            .request_tiers_inner(
                &mut eligible_tiers,
                &event_request,
                started_trackers,
                source_ips,
            )
            .await?;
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
        self.request_event_to_started_trackers(
            tiers,
            started_trackers,
            None,
            &completed_request,
            TrackerAnnouncementEvent::Completed,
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
        self.request_event_to_started_trackers(
            tiers,
            started_trackers,
            Some(source_ips),
            &completed_request,
            TrackerAnnouncementEvent::Completed,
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
        mut tracker_tiers: Vec<Vec<String>>,
        mut started_trackers: HashSet<String>,
        source_ips: Vec<IpAddr>,
        request: &TrackerRequestParam,
        mut latest_response: TrackerResponse,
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
        'announce: loop {
            periodic_request.update_transfer_stats(*transfer_stats.borrow());
            if *shutdown.borrow() {
                break;
            }
            let delay = next_announce_delay(&latest_response)?;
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
                            completed_announced = true;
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
                    }
                    _ = &mut wait => {
                        let (tracker, response) = self
                            .request_periodic_tiers(
                                &mut tracker_tiers,
                                &source_ips,
                                &periodic_request,
                                &mut started_trackers,
                            )
                            .await?;
                        if let (Some(observations), TrackerResponse::Success(success)) =
                            (&peer_observations, &response)
                        {
                            let _ = observations.send((tracker, success.peers.clone()));
                        }
                        latest_response = response;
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
        Ok(latest_response)
    }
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
    use std::net::Ipv6Addr;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn tracker_protocol_recognizes_http_https_and_udp() {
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

    struct TieredTrackerHttpClient {
        responses: Mutex<VecDeque<Result<Vec<u8>, &'static str>>>,
        urls: Arc<Mutex<Vec<Url>>>,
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
                })),
            },
            SourceBoundUdpTrackerResult {
                source_ip: "192.0.2.2".parse().unwrap(),
                response: Ok(TrackerResponse::Success(TrackerResponseSuccessInfo {
                    interval: 900,
                    external_ip: None,
                    peers: vec![peer],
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
            let (_, connect_client) = udp_tracker.recv_from(&mut packet).await.unwrap();
            let mut connect_response = [0_u8; 16];
            connect_response[4..8].copy_from_slice(&packet[12..16]);
            connect_response[8..16].copy_from_slice(&7_u64.to_be_bytes());
            udp_tracker
                .send_to(&connect_response, connect_client)
                .await
                .unwrap();

            for expected_event in [2_u32, 1, 3] {
                let (length, client) = udp_tracker.recv_from(&mut packet).await.unwrap();
                assert_eq!(length, 98);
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
                });
            assert_eq!(
                next_announce_delay(&invalid).unwrap_err().to_string(),
                "tracker announce interval must be positive"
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

    #[tokio::test]
    async fn periodic_announces_reuse_promoted_tracker_tier_order() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(TieredTrackerHttpClient {
            responses: Mutex::new(VecDeque::from([
                Err("first tracker offline"),
                Ok(b"d8:intervali20e5:peerslee".to_vec()),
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
            vec!["first", "winner", "winner", "winner"]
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
            vec!["old", "new", "new"]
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
