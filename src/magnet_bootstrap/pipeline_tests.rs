use super::*;
use crate::peer::{
    extension::ExtendedHandshake, handshake::Handshake, message::PeerMessage,
    metadata::MetadataMessage,
};
use sha1::{Digest, Sha1};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, sync::Notify};
use url::Url;

struct PipelineClient {
    peer: PeerInfo,
    bad_connected: Arc<Notify>,
    events: Arc<Mutex<Vec<(String, String)>>>,
}
impl TrackerHttpClient for PipelineClient {
    async fn get(&self, url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
        let host = url.host_str().unwrap().to_owned();
        let event = url
            .query_pairs()
            .find(|(key, _)| key == "event")
            .unwrap()
            .1
            .into_owned();
        self.events
            .lock()
            .unwrap()
            .push((host.clone(), event.clone()));
        if event == "stopped" {
            return Ok(b"d8:intervali30e5:peers0:e".to_vec());
        }
        if host == "later.example" {
            std::future::pending::<()>().await;
        }
        self.bad_connected.notified().await;
        let mut response = b"d8:intervali30e5:peers6:".to_vec();
        response.extend([127, 0, 0, 1]);
        response.extend(self.peer.port.to_be_bytes());
        response.push(b'e');
        Ok(response)
    }
}

#[tokio::test]
async fn pipeline_tracker_peer_finishes_while_existing_peer_is_gated() {
    pipeline_fixture(false, false).await;
}
#[tokio::test]
async fn pipeline_cancel_preserves_pending_claims_and_started_cleanup_for_resume() {
    pipeline_fixture(false, true).await;
}
#[tokio::test]
async fn pipeline_private_metadata_stops_public_fallback_and_cancels_other_work() {
    pipeline_fixture(true, false).await;
}

async fn pipeline_fixture(private: bool, cancel: bool) {
    let raw = if private {
        b"d6:lengthi3e4:name5:hello12:piece lengthi3e6:pieces20:123456789012345678907:privatei1ee"
            .to_vec()
    } else {
        b"d6:lengthi3e4:name5:hello12:piece lengthi3e6:pieces20:12345678901234567890e".to_vec()
    };
    let hash = Sha1::digest(&raw).into();
    let bad = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let initial = PeerInfo {
        peer_id: None,
        ip: "127.0.0.1".into(),
        port: bad.local_addr().unwrap().port(),
    };
    let good = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let supplier = PeerInfo {
        peer_id: None,
        ip: "127.0.0.1".into(),
        port: good.local_addr().unwrap().port(),
    };
    let bad_connected = Arc::new(Notify::new());
    let bad_signal = bad_connected.clone();
    let bad_worker = tokio::spawn(async move {
        let (_stream, _) = bad.accept().await.unwrap();
        bad_signal.notify_one();
        std::future::pending::<()>().await;
    });
    let requested = Arc::new(Notify::new());
    let signal = requested.clone();
    let bytes = raw.clone();
    let good_worker = tokio::spawn(async move {
        for attempt in 0..if cancel { 2 } else { 1 } {
            let (mut stream, _) = good.accept().await.unwrap();
            Handshake::read_from(&mut stream).await.unwrap();
            let mut handshake = Handshake {
                reserved: [0; 8],
                info_hash: hash,
                peer_id: [8; 20],
            };
            handshake.enable_extension_protocol();
            handshake.write_to(&mut stream).await.unwrap();
            PeerMessage::read_from(&mut stream, 4096).await.unwrap();
            ExtendedHandshake {
                extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
                metadata_size: Some(bytes.len() as u64),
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
            signal.notify_one();
            if cancel && attempt == 0 {
                use tokio::io::AsyncReadExt;
                assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
                continue;
            }
            MetadataMessage::Data {
                piece: 0,
                total_size: bytes.len() as u64,
                block: bytes.clone(),
            }
            .encode(1)
            .write_to(&mut stream)
            .await
            .unwrap();
        }
    });
    let events = Arc::new(Mutex::new(Vec::new()));
    let manager = TrackerManager::with_client(PipelineClient {
        peer: supplier.clone(),
        bad_connected: bad_connected.clone(),
        events: events.clone(),
    });
    let mut magnet =
        MagnetLink::parse(&format!("magnet:?xt=urn:btih:{}", hex::encode(hash))).unwrap();
    magnet.trackers = vec![
        "http://first.example/announce".into(),
        "http://later.example/announce".into(),
    ];
    let directory = tempfile::tempdir().unwrap();
    let files = RuntimeDataManager::new(
        directory
            .path()
            .join("files.json")
            .to_string_lossy()
            .into_owned(),
    );
    let connector = OutboundPeerConnector::tcp_only();
    let execute = || {
        Box::pin(bootstrap_metadata_sweep(
            &magnet,
            &manager,
            &files,
            &connector,
            vec![initial.clone()],
            None,
            [3; 20],
            6881,
            4096,
            Duration::from_secs(10),
            Duration::from_secs(10),
            Duration::from_secs(10),
            private,
        ))
    };
    let mut run = execute();
    if cancel {
        tokio::select! {
            _ = requested.notified() => {},
            result = &mut run => panic!("metadata must remain gated: {:?}",result.err()),
            _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("Tracker candidate blocked behind existing peer"),
        }
        drop(run);
        assert!(files.load_metadata(hash).await.unwrap().is_none());
        let sweep = sweep::Sweep::open(
            files
                .metadata_path(hash)
                .with_extension("metadata-sweep.sqlite"),
            vec![],
            vec![],
            serde_json::to_string(&(magnet.trackers.clone(), Vec::<String>::new())).unwrap(),
        )
        .await
        .unwrap();
        let pending = sweep.peers().await.unwrap();
        assert!(
            pending
                .iter()
                .any(|(_, peer, origin)| peer.port == supplier.port
                    && origin.as_deref() == Some("http://first.example/announce"))
        );
        assert!(pending.iter().any(|(_, peer, _)| peer.port == initial.port));
        assert_eq!(
            sweep.tracker().await.unwrap().unwrap().1,
            "http://later.example/announce"
        );
        crate::torrent_runner::announce_registered_stopped_bounded(&manager, hash, [3; 20]).await;
        assert!(
            events
                .lock()
                .unwrap()
                .contains(&("first.example".into(), "stopped".into()))
        );
        // Re-establish the supplier's Started lifecycle on the resumed handoff.
        bad_connected.notify_one();
        run = execute();
    }
    let outcome = tokio::time::timeout(Duration::from_secs(2), run).await;
    bad_worker.abort();
    let _ = bad_worker.await;
    if outcome.is_err() {
        good_worker.abort();
    }
    let result =
        outcome.expect("gated peer must not prevent Tracker discovery and metadata completion");
    good_worker.await.unwrap();
    if private {
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("private metadata requires an explicit tracker")
        );
        assert!(files.load_peers(hash).await.unwrap().is_empty());
    } else {
        let result = result.unwrap();
        assert_eq!(result.raw_info, raw);
        assert!(
            result
                .tracker_announce
                .unwrap()
                .started_trackers
                .contains("http://first.example/announce")
        );
        assert!(
            files
                .load_peers(hash)
                .await
                .unwrap()
                .iter()
                .any(|p| p.peer.port == supplier.port)
        );
    }
    assert_eq!(files.load_metadata(hash).await.unwrap().unwrap(), raw);
    crate::torrent_runner::announce_registered_stopped_bounded(&manager, hash, [3; 20]).await;
    assert!(
        events
            .lock()
            .unwrap()
            .contains(&("first.example".into(), "stopped".into()))
    );
}
#[tokio::test]
async fn pipeline_deadline_preserves_inflight_peer_and_tracker_cursors() {
    struct GatedTracker(Arc<Notify>);
    impl TrackerHttpClient for GatedTracker {
        async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            self.0.notify_one();
            std::future::pending().await
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = PeerInfo {
        peer_id: None,
        ip: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
    };
    let handshake_seen = Arc::new(Notify::new());
    let signal = handshake_seen.clone();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        Handshake::read_from(&mut stream).await.unwrap();
        signal.notify_one();
        std::future::pending::<()>().await;
    });
    let tracker_entered = Arc::new(Notify::new());
    let manager = TrackerManager::with_client(GatedTracker(tracker_entered.clone()));
    let mut magnet =
        MagnetLink::parse(&format!("magnet:?xt=urn:btih:{}", hex::encode([9; 20]))).unwrap();
    magnet.trackers = vec!["http://deadline.example/announce".into()];
    let directory = tempfile::tempdir().unwrap();
    let files = RuntimeDataManager::new(
        directory
            .path()
            .join("files.json")
            .to_string_lossy()
            .into_owned(),
    );
    let connector = OutboundPeerConnector::tcp_only();
    let mut run = Box::pin(bootstrap_metadata_sweep(
        &magnet,
        &manager,
        &files,
        &connector,
        vec![peer.clone()],
        None,
        [3; 20],
        6881,
        4096,
        Duration::from_secs(120),
        Duration::from_secs(120),
        Duration::from_secs(120),
        false,
    ));
    tokio::select! {
        _ = async {tokio::join!(handshake_seen.notified(),tracker_entered.notified());} => {},
        result = &mut run => panic!("both network operations should be pending: {:?}",result.err()),
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("fixture did not enter both gates"),
    }
    // SQLite setup and actual network admission completed under real time. Only
    // now advance the clock, without polling the sweep, so all local deadlines
    // become ready together. The overall slice deadline takes precedence.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    let error = tokio::time::timeout(Duration::from_secs(2), run)
        .await
        .unwrap()
        .unwrap_err();
    server.abort();
    let _ = server.await;
    assert_eq!(
        error.downcast_ref::<MetadataContinuation>(),
        Some(&MetadataContinuation::ActivePeers)
    );
    assert!(
        files
            .load_metadata(magnet.info_hash)
            .await
            .unwrap()
            .is_none()
    );
    let reopened = sweep::Sweep::open(
        files
            .metadata_path(magnet.info_hash)
            .with_extension("metadata-sweep.sqlite"),
        vec![],
        vec![],
        serde_json::to_string(&(magnet.trackers.clone(), Vec::<String>::new())).unwrap(),
    )
    .await
    .unwrap();
    let pending = reopened.peers().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].1.port, peer.port);
    assert_eq!(
        reopened.tracker().await.unwrap().unwrap().1,
        magnet.trackers[0]
    );
}
