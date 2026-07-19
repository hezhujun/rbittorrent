use std::error::Error;
use std::future::Future;
use std::time::Duration;

use reqwest::Client;
use url::Url;
use urlencoding;

use crate::bencode::BencodeValue;
use crate::bittorrent_value::BittorrentValue;
use crate::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use crate::tracker::response::TrackerResponse;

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
    client: Client,
}

impl TrackerHttpClient for ReqwestTrackerHttpClient {
    fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
        async move {
            let response = self.client.get(url).send().await?;
            Ok(response.bytes().await?.to_vec())
        }
    }
}

pub struct TrackerManager<C = ReqwestTrackerHttpClient> {
    pub tracker_client: C,
}

impl TrackerManager<ReqwestTrackerHttpClient> {
    pub fn new() -> Self {
        Self {
            tracker_client: ReqwestTrackerHttpClient {
                client: Client::new(),
            },
        }
    }
}

impl<C: TrackerHttpClient> TrackerManager<C> {
    pub fn with_client(tracker_client: C) -> Self {
        Self { tracker_client }
    }

    pub async fn request(
        &self,
        tracker: &str,
        request: &TrackerRequestParam,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let mut url = Url::parse(tracker)?;
        request.append_to_url(&mut url)?;

        let raw_data = self.tracker_client.get(url).await?;
        let data_bc = BencodeValue::decode(&raw_data)?;
        let data_value = BittorrentValue::try_from(data_bc)?;
        let resp = TrackerResponse::try_from(data_value)?;
        Ok(resp)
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
        tracker: &str,
        request: &TrackerRequestParam,
        mut latest_response: TrackerResponse,
        sleeper: &S,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<TrackerResponse, Box<dyn std::error::Error>> {
        let mut periodic_request = request.clone();
        periodic_request.event = None;
        loop {
            if *shutdown.borrow() {
                return Ok(latest_response);
            }
            let delay = next_announce_delay(&latest_response)?;
            tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(latest_response);
                    }
                }
                _ = sleeper.sleep(delay) => {
                    latest_response = self.request(tracker, &periodic_request).await?;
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
    use std::sync::{Arc, Mutex};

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

        assert_eq!(
            response,
            TrackerResponse::Failed(crate::tracker::response::TrackerResponseFailInfo {
                fail_reason: "mock error".to_string(),
            })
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
                "http://tracker.example/announce",
                &request,
                initial_response,
                &sleeper,
                shutdown_receiver,
            )
            .await
            .unwrap();

        assert_eq!(
            *durations.lock().unwrap(),
            vec![Duration::from_secs(15), Duration::from_secs(30)]
        );
        assert_eq!(urls.lock().unwrap().len(), 1);
        assert!(matches!(
            latest,
            TrackerResponse::Success(crate::tracker::response::TrackerResponseSuccessInfo {
                interval: 30,
                ..
            })
        ));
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
