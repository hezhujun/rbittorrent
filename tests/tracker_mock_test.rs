use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::sync::Mutex;
use std::time::Duration;

use rbittorrent::bencode::BencodeValue;
use rbittorrent::peer::session::connect_to_peer;
use rbittorrent::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use rbittorrent::tracker::response::TrackerResponse;
use rbittorrent::tracker::tracker_manager::{TrackerHttpClient, TrackerManager};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use url::Url;

struct RecordingMockHttpClient {
    requested_url: Mutex<Option<Url>>,
    response: Vec<u8>,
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
    let manager = TrackerManager::with_client(RecordingMockHttpClient {
        requested_url: Mutex::new(None),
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

    let requested_url = manager
        .tracker_client
        .requested_url
        .lock()
        .unwrap()
        .clone()
        .unwrap();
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
    let manager = TrackerManager::with_client(RecordingMockHttpClient {
        requested_url: Mutex::new(None),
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

    let requested_url = manager
        .tracker_client
        .requested_url
        .lock()
        .unwrap()
        .clone()
        .unwrap();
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
        requested_url: Mutex::new(None),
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
