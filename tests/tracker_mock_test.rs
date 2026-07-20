use std::collections::{BTreeMap, HashSet};
use std::error::Error;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rbittorrent::bencode::BencodeValue;
use rbittorrent::bittorrent_value::BittorrentValue;
use rbittorrent::metainfo::Metainfo;
use rbittorrent::peer::session::connect_to_peer;
use rbittorrent::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use rbittorrent::tracker::response::TrackerResponse;
use rbittorrent::tracker::tracker_manager::{TrackerHttpClient, TrackerManager};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use url::Url;

struct RecordingMockHttpClient {
    requested_url: Arc<Mutex<Option<Url>>>,
    response: Vec<u8>,
}

struct Bep12FallbackMockHttpClient {
    requested_urls: Arc<Mutex<Vec<Url>>>,
    success_response: Vec<u8>,
}

impl TrackerHttpClient for Bep12FallbackMockHttpClient {
    fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
        let fails = url.host_str() == Some("primary.invalid");
        self.requested_urls.lock().unwrap().push(url);
        let response = self.success_response.clone();
        async move {
            if fails {
                Err(std::io::Error::other("primary tracker offline").into())
            } else {
                Ok(response)
            }
        }
    }
}

impl TrackerHttpClient for RecordingMockHttpClient {
    fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
        async move {
            *self.requested_url.lock().unwrap() = Some(url);
            Ok(self.response.clone())
        }
    }
}

#[tokio::test]
async fn tracker_announce_builds_url_and_parses_peer_response() {
    let remote_peer_id = *b"-RB0001-REMOTE-PEER1";
    let peer = BencodeValue::Dict(BTreeMap::from([
        (b"ip".to_vec(), BencodeValue::String(b"127.0.0.1".to_vec())),
        (
            b"peer id".to_vec(),
            BencodeValue::String(remote_peer_id.to_vec()),
        ),
        (b"port".to_vec(), BencodeValue::Integer(6881)),
    ]));
    let tracker_response = BencodeValue::Dict(BTreeMap::from([
        (b"interval".to_vec(), BencodeValue::Integer(1800)),
        (b"peers".to_vec(), BencodeValue::List(vec![peer])),
    ]))
    .encode();
    let requested_url = Arc::new(Mutex::new(None));
    let manager = TrackerManager::with_client(RecordingMockHttpClient {
        requested_url: Arc::clone(&requested_url),
        response: tracker_response,
    });

    let mut info_hash = [b'a'; 20];
    info_hash[..4].copy_from_slice(&[0x00, 0xff, b' ', b'%']);
    let mut peer_id = [b'b'; 20];
    peer_id[..4].copy_from_slice(&[0x00, 0xff, b' ', b'%']);
    let request = TrackerRequestParam {
        info_hash,
        peer_id,
        ip: None,
        port: 6882,
        uploaded: 10,
        downloaded: 20,
        left: 30,
        event: Some(TrackerAnnouncementEvent::Started),
    };

    let response = manager
        .request("http://tracker.example/announce?passkey=secret", &request)
        .await
        .unwrap();

    let requested_url = requested_url.lock().unwrap().clone().unwrap();
    let raw_query = requested_url.query().unwrap();
    assert!(raw_query.contains("passkey=secret"));
    assert!(raw_query.contains("info_hash=%00%FF%20%25"));
    assert!(raw_query.contains("peer_id=%00%FF%20%25"));
    assert!(!raw_query.contains("%2500"));

    let query_pairs: BTreeMap<_, _> = requested_url.query_pairs().into_owned().collect();
    assert_eq!(query_pairs.get("port").map(String::as_str), Some("6882"));
    assert_eq!(query_pairs.get("uploaded").map(String::as_str), Some("10"));
    assert_eq!(
        query_pairs.get("downloaded").map(String::as_str),
        Some("20")
    );
    assert_eq!(query_pairs.get("left").map(String::as_str), Some("30"));
    assert_eq!(query_pairs.get("compact").map(String::as_str), Some("1"));
    assert_eq!(
        query_pairs.get("event").map(String::as_str),
        Some("started")
    );

    let TrackerResponse::Success(success) = response else {
        panic!("expected successful tracker response");
    };
    assert_eq!(success.interval, 1800);
    assert_eq!(success.peers.len(), 1);
    assert_eq!(success.peers[0].peer_id, Some(remote_peer_id));
    assert_eq!(success.peers[0].ip, "127.0.0.1");
    assert_eq!(success.peers[0].port, 6881);
}

#[tokio::test]
async fn tracker_announce_requests_and_parses_compact_peers() {
    let tracker_response = BencodeValue::Dict(BTreeMap::from([
        (b"interval".to_vec(), BencodeValue::Integer(1800)),
        (
            b"peers".to_vec(),
            BencodeValue::String(vec![127, 0, 0, 1, 0x1a, 0xe1]),
        ),
    ]))
    .encode();
    let requested_url = Arc::new(Mutex::new(None));
    let manager = TrackerManager::with_client(RecordingMockHttpClient {
        requested_url: Arc::clone(&requested_url),
        response: tracker_response,
    });
    let request = TrackerRequestParam {
        info_hash: [0x11; 20],
        peer_id: *b"-RB0001-LOCAL--PEER1",
        ip: None,
        port: 6882,
        uploaded: 0,
        downloaded: 0,
        left: 5,
        event: Some(TrackerAnnouncementEvent::Started),
    };

    let response = manager
        .request("http://tracker.example/announce", &request)
        .await
        .unwrap();

    let requested_url = requested_url.lock().unwrap().clone().unwrap();
    assert!(
        requested_url
            .query_pairs()
            .any(|(key, value)| key == "compact" && value == "1")
    );
    let TrackerResponse::Success(success) = response else {
        panic!("expected successful tracker response");
    };
    assert_eq!(success.peers.len(), 1);
    assert_eq!(success.peers[0].peer_id, None);
    assert_eq!(success.peers[0].ip, "127.0.0.1");
    assert_eq!(success.peers[0].port, 6881);
}

#[tokio::test]
async fn bep12_metainfo_falls_back_across_tiers_and_promotes_successful_tracker() {
    let encoded_metainfo = BencodeValue::Dict(BTreeMap::from([
        (
            b"announce".to_vec(),
            BencodeValue::String(b"http://ignored.invalid/announce".to_vec()),
        ),
        (
            b"announce-list".to_vec(),
            BencodeValue::List(vec![
                BencodeValue::List(vec![BencodeValue::String(
                    b"http://primary.invalid/announce".to_vec(),
                )]),
                BencodeValue::List(vec![BencodeValue::String(
                    b"http://backup.test/announce".to_vec(),
                )]),
            ]),
        ),
        (
            b"info".to_vec(),
            BencodeValue::Dict(BTreeMap::from([
                (b"length".to_vec(), BencodeValue::Integer(1)),
                (
                    b"name".to_vec(),
                    BencodeValue::String(b"fixture.bin".to_vec()),
                ),
                (b"piece length".to_vec(), BencodeValue::Integer(1)),
                (b"pieces".to_vec(), BencodeValue::String(vec![0; 20])),
            ])),
        ),
    ]))
    .encode();
    let metainfo = Metainfo::try_from(
        BittorrentValue::try_from(BencodeValue::decode(&encoded_metainfo).unwrap()).unwrap(),
    )
    .unwrap();
    let mut tiers = metainfo.tracker_tiers();
    let tracker_response = BencodeValue::Dict(BTreeMap::from([
        (b"interval".to_vec(), BencodeValue::Integer(30)),
        (
            b"peers".to_vec(),
            BencodeValue::String(vec![127, 0, 0, 1, 0x1a, 0xe1]),
        ),
    ]))
    .encode();
    let requested_urls = Arc::new(Mutex::new(Vec::new()));
    let manager = TrackerManager::with_client(Bep12FallbackMockHttpClient {
        requested_urls: Arc::clone(&requested_urls),
        success_response: tracker_response,
    });
    let request = TrackerRequestParam {
        info_hash: [0x11; 20],
        peer_id: *b"-RB0001-LOCAL--PEER1",
        ip: None,
        port: 6882,
        uploaded: 0,
        downloaded: 0,
        left: 1,
        event: Some(TrackerAnnouncementEvent::Started),
    };
    let mut started_trackers = HashSet::new();

    let (selected, response) = manager
        .request_tiers(&mut tiers, &request, &mut started_trackers)
        .await
        .unwrap();

    assert_eq!(selected, "http://backup.test/announce");
    let requested_urls = requested_urls.lock().unwrap();
    assert_eq!(
        requested_urls
            .iter()
            .map(|url| url.host_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["primary.invalid", "backup.test"]
    );
    assert!(requested_urls.iter().all(|url| {
        url.query_pairs()
            .any(|(key, value)| key == "event" && value == "started")
    }));
    assert!(started_trackers.contains("http://backup.test/announce"));
    assert!(!started_trackers.contains("http://primary.invalid/announce"));
    assert_eq!(tiers[1][0], "http://backup.test/announce");
    let TrackerResponse::Success(success) = response else {
        panic!("backup tracker must return a successful response");
    };
    assert_eq!(success.peers[0].ip, "127.0.0.1");
    assert_eq!(success.peers[0].port, 6881);
}

#[tokio::test]
async fn tracker_response_peer_connects_to_local_tcp_listener() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let peer_port = listener.local_addr().unwrap().port();
    let remote_peer_id = *b"-RB0001-REMOTE-PEER1";
    let peer = BencodeValue::Dict(BTreeMap::from([
        (b"ip".to_vec(), BencodeValue::String(b"127.0.0.1".to_vec())),
        (
            b"peer id".to_vec(),
            BencodeValue::String(remote_peer_id.to_vec()),
        ),
        (
            b"port".to_vec(),
            BencodeValue::Integer(i64::from(peer_port)),
        ),
    ]));
    let tracker_response = BencodeValue::Dict(BTreeMap::from([
        (b"interval".to_vec(), BencodeValue::Integer(1800)),
        (b"peers".to_vec(), BencodeValue::List(vec![peer])),
    ]))
    .encode();
    let manager = TrackerManager::with_client(RecordingMockHttpClient {
        requested_url: Arc::new(Mutex::new(None)),
        response: tracker_response,
    });
    let request = TrackerRequestParam {
        info_hash: [0x11; 20],
        peer_id: *b"-RB0001-LOCAL--PEER1",
        ip: None,
        port: 6882,
        uploaded: 0,
        downloaded: 0,
        left: 5,
        event: Some(TrackerAnnouncementEvent::Started),
    };

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket.write_all(&[0x2a]).await.unwrap();
    });
    let response = manager
        .request("http://tracker.example/announce", &request)
        .await
        .unwrap();
    let TrackerResponse::Success(success) = response else {
        panic!("expected successful tracker response");
    };
    let mut stream = connect_to_peer(&success.peers[0], Duration::from_secs(1))
        .await
        .unwrap();
    let mut marker = [0; 1];
    stream.read_exact(&mut marker).await.unwrap();

    server.await.unwrap();
    assert_eq!(marker, [0x2a]);
    assert_eq!(success.peers[0].peer_id, Some(remote_peer_id));
    assert_eq!(success.peers[0].port, peer_port);
}
