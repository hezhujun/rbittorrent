use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use tokio::sync::Mutex as AsyncMutex;
use url::Url;
use urlencoding;

use crate::bencode::BencodeValue;
use crate::bittorrent_value::BittorrentValue;
use crate::tracker::request_param::{
    TrackerAnnouncementEvent, TrackerRequestParam, TrackerTransferStats,
};
use crate::tracker::response::TrackerResponse;
use crate::tracker::udp::DefaultUdpTrackerClient;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TrackerProtocol {
    Http,
    Udp,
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

pub trait TrackerHttpClient {
    fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send;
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
}

pub struct TrackerManager<C = ReqwestTrackerHttpClient> {
    http_client: C,
    udp_clients: AsyncMutex<HashMap<String, Arc<AsyncMutex<DefaultUdpTrackerClient>>>>,
}

impl TrackerManager<ReqwestTrackerHttpClient> {
    pub fn new() -> Self {
        Self {
            http_client: ReqwestTrackerHttpClient {
                client: std::sync::OnceLock::new(),
            },
            udp_clients: AsyncMutex::new(HashMap::new()),
        }
    }
}

impl<C: TrackerHttpClient> TrackerManager<C> {
    pub fn with_client(http_client: C) -> Self {
        Self {
            http_client,
            udp_clients: AsyncMutex::new(HashMap::new()),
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
            TrackerProtocol::Udp => {
                let client = self.udp_client_for_tracker(tracker).await;
                client.lock().await.request(tracker, request).await
            }
        }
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
        let data_value = BittorrentValue::try_from(data_bc)?;
        let resp = TrackerResponse::try_from(data_value)?;
        Ok(resp)
    }

    pub async fn request_tiers(
        &self,
        tiers: &mut [Vec<String>],
        request: &TrackerRequestParam,
        started_trackers: &mut HashSet<String>,
    ) -> Result<(String, TrackerResponse), Box<dyn std::error::Error>> {
        let mut last_error = None;
        for tier_index in 0..tiers.len() {
            for tracker_index in 0..tiers[tier_index].len() {
                let tracker = tiers[tier_index][tracker_index].clone();
                let mut candidate_request = request.clone();
                if matches!(
                    request.event,
                    None | Some(TrackerAnnouncementEvent::Started)
                ) {
                    candidate_request.event = if started_trackers.contains(&tracker) {
                        None
                    } else {
                        Some(TrackerAnnouncementEvent::Started)
                    };
                }
                match self.request(&tracker, &candidate_request).await {
                    Ok(response @ TrackerResponse::Success(_)) => {
                        if candidate_request.event == Some(TrackerAnnouncementEvent::Started) {
                            started_trackers.insert(tracker.clone());
                        }
                        tiers[tier_index].remove(tracker_index);
                        tiers[tier_index].insert(0, tracker.clone());
                        return Ok((tracker, response));
                    }
                    Ok(TrackerResponse::Failed(failure)) => {
                        tracing::warn!(
                            tracker = %tracker,
                            reason = %failure.fail_reason,
                            "tracker candidate rejected announce"
                        );
                        last_error = Some(format!(
                            "tracker {tracker} rejected announce: {}",
                            failure.fail_reason
                        ));
                    }
                    Err(error) => {
                        tracing::warn!(
                            tracker = %tracker,
                            %error,
                            "tracker candidate request failed"
                        );
                        last_error = Some(format!("tracker {tracker} request failed: {error}"));
                    }
                }
            }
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
        periodic_request.event = None;
        self.request(tracker, &periodic_request).await
    }

    async fn request_event_to_started_trackers(
        &self,
        tiers: &mut [Vec<String>],
        started_trackers: &mut HashSet<String>,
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
            .request_tiers(&mut eligible_tiers, &event_request, started_trackers)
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

    pub async fn run_periodic_announces<S: TrackerSleeper>(
        &self,
        mut tracker_tiers: Vec<Vec<String>>,
        mut started_trackers: HashSet<String>,
        request: &TrackerRequestParam,
        mut latest_response: TrackerResponse,
        sleeper: &S,
        mut transfer_stats: tokio::sync::watch::Receiver<TrackerTransferStats>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let mut periodic_request = request.clone();
        periodic_request.event = None;
        let mut completed_announced = request.left == 0;
        let mut stats_open = true;
        loop {
            periodic_request.update_transfer_stats(*transfer_stats.borrow());
            if *shutdown.borrow() {
                if let Err(error) = self
                    .request_event_to_started_trackers(
                        &mut tracker_tiers,
                        &mut started_trackers,
                        &periodic_request,
                        TrackerAnnouncementEvent::Stopped,
                    )
                    .await
                {
                    tracing::warn!(%error, "stopped tracker announce failed");
                }
                return Ok(latest_response);
            }
            let delay = next_announce_delay(&latest_response)?;
            let wait = sleeper.sleep(delay);
            tokio::pin!(wait);
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            periodic_request.update_transfer_stats(*transfer_stats.borrow());
                            if let Err(error) = self
                                .request_event_to_started_trackers(
                                    &mut tracker_tiers,
                                    &mut started_trackers,
                                    &periodic_request,
                                    TrackerAnnouncementEvent::Stopped,
                                )
                                .await
                            {
                                tracing::warn!(%error, "stopped tracker announce failed");
                            }
                            return Ok(latest_response);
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
                            match self
                                .request_completed(
                                    &mut tracker_tiers,
                                    &mut started_trackers,
                                    &periodic_request,
                                    stats,
                                )
                                .await
                            {
                                Ok(Some((_tracker, response))) => latest_response = response,
                                Ok(None) => {}
                                Err(error) => tracing::warn!(%error, "completed tracker announce failed"),
                            }
                        }
                    }
                    _ = &mut wait => {
                        (_, latest_response) = self
                            .request_tiers(
                                &mut tracker_tiers,
                                &periodic_request,
                                &mut started_trackers,
                            )
                            .await?;
                        break;
                    }
                }
            }
        }
    }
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
    use std::sync::{Arc, Mutex};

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
    fn tracker_protocol_rejects_unknown_or_invalid_url() {
        assert!(tracker_protocol("ftp://tracker.example/announce").is_err());
        assert!(tracker_protocol("not a URL").is_err());
    }

    struct MockTrackerHttpClient {
        response: Vec<u8>,
    }

    impl TrackerHttpClient for MockTrackerHttpClient {
        fn get(&self, _url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            async move { Ok(self.response.clone()) }
        }
    }

    struct RecordingTrackerHttpClient {
        response: Vec<u8>,
        urls: Arc<Mutex<Vec<Url>>>,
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
                &request,
                initial_response,
                &sleeper,
                stats_receiver,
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
                peers: Vec::new(),
            });
        let durations = Arc::new(Mutex::new(Vec::new()));
        let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
        let sleeper = StoppingTrackerSleeper {
            durations: Arc::clone(&durations),
            stop_after: 2,
            shutdown: shutdown_sender,
        };

        let latest = manager
            .run_periodic_announces(
                vec![vec!["http://tracker.example/announce".to_string()]],
                HashSet::from(["http://tracker.example/announce".to_string()]),
                &request,
                initial_response,
                &sleeper,
                tokio::sync::watch::channel(TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                })
                .1,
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
        assert!(
            urls[1]
                .query_pairs()
                .any(|(key, value)| key == "event" && value == "stopped")
        );
        assert!(matches!(
            latest,
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 30,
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
                &request,
                initial_response,
                &sleeper,
                tokio::sync::watch::channel(TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                })
                .1,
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
                ..
            })
        ));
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
                &request,
                initial_response,
                &sleeper,
                transfer_stats_receiver,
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
