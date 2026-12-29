use super::*;
use crate::dht::compact::CompactNode;
use crate::dht::krpc::KrpcMessage;
use crate::dht::runtime::spawn_dht_runtime;
use crate::file_manager::V2FileItem;
use crate::metainfo::{MetainfoV2, MetainfoV2Content, MetainfoV2File, calculate_v2_file_root};
use crate::peer::handshake::Handshake;
use crate::peer::message::PeerMessage;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Mutex;
use tokio::net::{TcpListener, UdpSocket};

struct AbortFixture<T>(tokio::task::JoinHandle<T>);
impl<T> Drop for AbortFixture<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct EarlyBadTracker {
    dht_started: Arc<tokio::sync::Notify>,
    wait_for_dht: bool,
    peer: SocketAddr,
    events: Arc<Mutex<Vec<String>>>,
}
impl TrackerHttpClient for EarlyBadTracker {
    async fn get(&self, url: url::Url) -> Result<Vec<u8>, Box<dyn Error>> {
        let event = url
            .query_pairs()
            .find(|(key, _)| key == "event")
            .map(|(_, value)| value.into_owned())
            .unwrap_or_default();
        self.events.lock().unwrap().push(event.clone());
        if event == "started" && self.wait_for_dht {
            self.dht_started.notified().await;
        }
        let SocketAddr::V4(peer) = self.peer else {
            unreachable!()
        };
        Ok([
            b"d8:intervali60e5:peers6:".as_slice(),
            &peer.ip().octets(),
            &peer.port().to_be_bytes(),
            b"e",
        ]
        .concat())
    }
}

/// The first tracker peer is unusable. Its actual TCP accept opens the DHT gate;
/// only the later DHT peer can provide and verify the payload.
#[derive(Clone, Copy)]
enum SourceScenario {
    LateDht,
    FastTracker,
    Private,
}

async fn assert_v2_source_stream(scenario: SourceScenario) {
    let late_dht = matches!(scenario, SourceScenario::LateDht);
    let private = matches!(scenario, SourceScenario::Private);
    let directory = tempfile::tempdir().unwrap();
    let payload = b"late v2 source";
    let full_hash = [0x7b; 32];
    let wire_hash = TorrentIdentity::V2(full_hash).wire_info_hash();
    let good = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let SocketAddr::V4(good_address) = good.local_addr().unwrap() else {
        unreachable!()
    };
    let bad = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let bad_address = bad.local_addr().unwrap();
    let (bad_seen, mut bad_connected) = tokio::sync::watch::channel(false);
    let (dht_release, mut dht_released) = tokio::sync::watch::channel(false);
    let release_after_bad_peer = dht_release.clone();
    let _bad_seed = AbortFixture(tokio::spawn(async move {
        let (stream, _) = bad.accept().await.unwrap();
        bad_seen.send_replace(true);
        release_after_bad_peer.send_replace(true);
        drop(stream);
    }));
    let _good_seed = AbortFixture(tokio::spawn(async move {
        let (mut stream, _) = good.accept().await.unwrap();
        let handshake = Handshake::read_from(&mut stream).await.unwrap();
        assert_eq!(handshake.info_hash, wire_hash);
        let mut response = Handshake {
            reserved: [0; 8],
            info_hash: wire_hash,
            peer_id: *b"-RB0001-V2-LATE-SEED",
        };
        response.enable_v2();
        response.write_to(&mut stream).await.unwrap();
        PeerMessage::Bitfield { bytes: vec![0x80] }
            .write_to(&mut stream)
            .await
            .unwrap();
        PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
        loop {
            let message = PeerMessage::read_from(&mut stream, 1024)
                .await
                .map_err(|error| error.to_string());
            match message {
                Ok(PeerMessage::Request {
                    piece_index,
                    begin,
                    length,
                }) => {
                    assert_eq!((piece_index, begin, length), (0, 0, payload.len() as u32));
                    PeerMessage::Piece {
                        piece_index,
                        begin,
                        block: payload.to_vec(),
                    }
                    .write_to(&mut stream)
                    .await
                    .unwrap();
                }
                Ok(PeerMessage::Have { piece_index: 0 }) | Err(_) => break,
                _ => {}
            }
        }
    }));
    let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let seed_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let SocketAddr::V4(seed_address) = seed_socket.local_addr().unwrap() else {
        unreachable!()
    };
    let seed_id = [0x7c; 20];
    let dht_started = Arc::new(tokio::sync::Notify::new());
    let query_seen = Arc::clone(&dht_started);
    let dht_queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed_dht_queries = Arc::clone(&dht_queries);
    let _dht_seed = AbortFixture(tokio::spawn(async move {
        let mut buffer = [0_u8; 2048];
        loop {
            let (length, source) = seed_socket.recv_from(&mut buffer).await.unwrap();
            let response = match KrpcMessage::decode(&buffer[..length]).unwrap() {
                KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                    KrpcMessage::FindNodeResponse {
                        transaction_id,
                        node_id: seed_id,
                        families: crate::dht::krpc::NodeWant::IPV4,
                        nodes: Vec::new(),
                        nodes6: Vec::new(),
                    }
                }
                KrpcMessage::GetPeersQuery {
                    transaction_id,
                    info_hash,
                    ..
                } => {
                    assert_eq!(info_hash, wire_hash);
                    observed_dht_queries.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    query_seen.notify_one();
                    dht_released.wait_for(|ready| *ready).await.unwrap();
                    KrpcMessage::GetPeersResponseValues {
                        transaction_id,
                        node_id: seed_id,
                        token: b"late".to_vec(),
                        values: vec![good_address],
                        values6: Vec::new(),
                    }
                }
                KrpcMessage::AnnouncePeerQuery {
                    transaction_id,
                    info_hash,
                    token,
                    ..
                } => {
                    assert_eq!(info_hash, wire_hash);
                    assert_eq!(token, b"late");
                    KrpcMessage::announce_peer_response(transaction_id, seed_id)
                }
                message => panic!("unexpected DHT request: {message:?}"),
            };
            seed_socket
                .send_to(&response.encode().unwrap(), source)
                .await
                .unwrap();
        }
    }));
    let (dht, runtime) = spawn_dht_runtime(
        actor_socket,
        [0x7d; 20],
        vec![CompactNode {
            id: seed_id,
            address: seed_address,
        }],
        Duration::from_secs(2),
    );
    let _runtime = AbortFixture(runtime);
    let tracker_url = "http://first.example/announce".to_owned();
    let events = Arc::new(Mutex::new(Vec::new()));
    let tracker = TrackerManager::with_client(EarlyBadTracker {
        dht_started,
        wait_for_dht: !private,
        peer: if late_dht {
            bad_address
        } else {
            SocketAddr::V4(good_address)
        },
        events: Arc::clone(&events),
    });
    let metainfo = MetainfoV2 {
        announce: tracker_url.clone(),
        announce_list: None,
        nodes: None,
        private,
        info: MetainfoV2Content {
            name: "late-source".to_owned(),
            piece_length: 16 * 1024,
            files: vec![MetainfoV2File {
                path: vec!["late.bin".to_owned()],
                length: payload.len() as u64,
                pieces_root: calculate_v2_file_root(payload),
            }],
        },
        piece_layers: Default::default(),
    };
    let mut file_manager = V2FileManager::new(
        V2FileItem::new(metainfo, full_hash, directory.path().to_path_buf()).unwrap(),
    );
    file_manager
        .enable_persistence(directory.path().join(".rbittorrent"))
        .await
        .unwrap();
    let prepared = PreparedV2Torrent {
        identity: TorrentIdentity::V2(full_hash),
        file_manager,
        tracker_tiers: vec![vec![tracker_url]],
        verified_metadata: Vec::new(),
        initial_peers: Vec::new(),
        started_trackers: HashSet::new(),
        bootstrap_tracker: None,
        static_peer_endpoints: HashSet::new(),
        magnet_tracker_bootstrap: true,
    };
    let shared = Arc::new(tokio::sync::Mutex::new(SharedV2DownloadState::new(
        prepared.file_manager.checkpoint_copy(),
    )));
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let connector = OutboundPeerConnector::tcp_only();
    let run = Box::pin(run_prepared_v2_torrent_with_shared_state(
        prepared,
        Arc::clone(&shared),
        stopped,
        false,
        &tracker,
        Some(&dht),
        None,
        &connector,
        *b"-RB0001-V2-LATE-SELF",
        6881,
        &[],
        Duration::from_secs(1),
        Duration::from_secs(1),
        Duration::from_secs(5),
        1024,
    ));
    let observe = async {
        let result = tokio::time::timeout(Duration::from_secs(3), async {
            if late_dht {
                bad_connected.wait_for(|seen| *seen).await.unwrap();
            }
            loop {
                if shared.lock().await.file_manager.left == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        stop.send_replace(true);
        result
    };
    let (result, observed) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(run, observe)
    })
    .await
    .expect("runner must clean up after the test deadline");
    result.unwrap();
    assert!(
        events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "stopped")
    );
    observed.expect(
        "source stream must verify the payload without dropping or waiting for unrelated sources",
    );
    if private {
        assert_eq!(
            dht_queries.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "private torrents must never request DHT peers"
        );
    } else if !late_dht {
        assert!(
            !*dht_release.borrow(),
            "fast tracker must finish and clean up while DHT remains gated"
        );
        assert!(dht_queries.load(std::sync::atomic::Ordering::SeqCst) > 0);
    }
    dht_release.send_replace(true);
    assert_eq!(
        tokio::fs::read(directory.path().join("late.bin"))
            .await
            .unwrap(),
        payload
    );
    let checkpoint = directory
        .path()
        .join(".rbittorrent")
        .join(format!("{}.v2.json", hex::encode(full_hash)));
    assert!(tokio::fs::try_exists(checkpoint).await.unwrap());
}

#[tokio::test]
async fn v2_stream_keeps_late_dht_after_first_bad_tracker_peer() {
    assert_v2_source_stream(SourceScenario::LateDht).await;
}

#[tokio::test]
async fn v2_stream_fast_tracker_download_cancels_pending_dht_and_stops_tracker() {
    assert_v2_source_stream(SourceScenario::FastTracker).await;
}

#[tokio::test]
async fn v2_stream_private_download_uses_tracker_without_querying_dht() {
    assert_v2_source_stream(SourceScenario::Private).await;
}

struct FixedTrackerResponse {
    fail: bool,
}
impl TrackerHttpClient for FixedTrackerResponse {
    async fn get(&self, _url: url::Url) -> Result<Vec<u8>, Box<dyn Error>> {
        if self.fail {
            Err("fixture tracker failed".into())
        } else {
            Ok(b"d8:intervali60e5:peers0:e".to_vec())
        }
    }
}

fn v2_discovery_fixture(root: &std::path::Path) -> Arc<tokio::sync::Mutex<SharedV2DownloadState>> {
    let metainfo = MetainfoV2 {
        announce: "http://fixture.example/announce".to_owned(),
        announce_list: None,
        nodes: None,
        private: false,
        info: MetainfoV2Content {
            name: "empty".to_owned(),
            piece_length: 16 * 1024,
            files: vec![MetainfoV2File {
                path: vec!["x".to_owned()],
                length: 1,
                pieces_root: calculate_v2_file_root(b"x"),
            }],
        },
        piece_layers: Default::default(),
    };
    Arc::new(tokio::sync::Mutex::new(SharedV2DownloadState::new(
        V2FileManager::new(V2FileItem::new(metainfo, [0x18; 32], root.to_path_buf()).unwrap()),
    )))
}

struct TexSequence(Arc<std::sync::atomic::AtomicUsize>);

impl TrackerHttpClient for TexSequence {
    async fn get(&self, url: url::Url) -> Result<Vec<u8>, Box<dyn Error>> {
        assert_eq!(url.host_str(), Some("tex.example"));
        let n = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        match n {
            0 => Ok(b"d14:failure reason4:busye".to_vec()),
            1 => Ok(b"d8:intervali60e5:peers6:\x7f\x00\x00\x01\x1a\xe1e".to_vec()),
            _ => panic!("promoted candidate probed again"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn v2_tex_stream_retries_rejected_candidate_and_delivers_once() {
    crate::network_budget::with_isolated_tracker_budget(async {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let root = tempfile::tempdir().unwrap();
        let shared = v2_discovery_fixture(root.path());
        let candidate = "https://tex.example/announce";
        let message = crate::peer::tex::TexMessage {
            added: vec![candidate.to_owned()],
        };
        {
            let mut state = shared.lock().await;
            state.configure_tex_trackers(true, []);
            state.inject_tex_for_test(message.clone());
            assert!(state.next_tex_probe().is_none());
            state.configure_tex_trackers(false, []);
            state.inject_tex_for_test(message);
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let tracker = TrackerManager::with_client(TexSequence(Arc::clone(&calls)));
        let request = TrackerRequestParam {
            info_hash: [0x18; 20],
            peer_id: [0x19; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        for (wait, expected_calls, delivered) in [(0, 1, 0), (30, 1, 0), (30, 2, 1), (60, 2, 0)] {
            tokio::time::advance(Duration::from_secs(wait)).await;
            let (sender, mut received) = tokio::sync::mpsc::channel(1);
            let result = stream_v2_public_discovery_round(
                &tracker,
                None,
                TorrentIdentity::V2([0x18; 32]),
                6881,
                &[],
                Arc::clone(&shared),
                V2PublicDiscoveryInput {
                    tiers: Vec::new(),
                    started: HashSet::new(),
                    bootstrap: None,
                    request: request.clone(),
                    initial: false,
                    magnet: false,
                },
                sender,
            )
            .await;
            assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
            assert!(result.tex_error.is_none());
            assert_eq!(result.delivered, delivered);
            if delivered == 1 {
                let peers = received.recv().await.unwrap().peers;
                assert_eq!(peers.len(), 1);
                assert_eq!(peers[0].port, 6881);
            }
            assert!(received.try_recv().is_err());
            assert_eq!(
                shared.lock().await.tex_verified_trackers().len(),
                usize::from(expected_calls == 2)
            );
        }
    })
    .await;
}

#[tokio::test]
async fn v2_stream_empty_success_and_failure_do_not_claim_usable_peers() {
    for fail in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let shared = v2_discovery_fixture(root.path());
        let tracker = TrackerManager::with_client(FixedTrackerResponse { fail });
        let (sender, mut received) = tokio::sync::mpsc::channel(1);
        let result = stream_v2_public_discovery_round(
            &tracker,
            None,
            TorrentIdentity::V2([0x18; 32]),
            6881,
            &[],
            shared,
            V2PublicDiscoveryInput {
                tiers: vec![vec!["http://fixture.example/announce".to_owned()]],
                started: HashSet::new(),
                bootstrap: None,
                request: TrackerRequestParam {
                    info_hash: [0x18; 20],
                    peer_id: [0x19; 20],
                    ip: None,
                    port: 6881,
                    uploaded: 0,
                    downloaded: 0,
                    left: 1,
                    event: Some(TrackerAnnouncementEvent::Started),
                },
                initial: true,
                magnet: false,
            },
            sender,
        )
        .await;
        assert_eq!(result.delivered, 0);
        assert_eq!(result.tracker_error.is_some(), fail);
        if fail {
            assert!(
                result
                    .tracker_error
                    .unwrap()
                    .contains("fixture tracker failed")
            );
            assert!(result.started.is_empty());
            assert!(received.try_recv().is_err());
        } else {
            assert_eq!(result.started.len(), 1);
            assert!(received.recv().await.unwrap().peers.is_empty());
        }
    }
}

fn ordered_discovery_peers() -> Vec<PeerInfo> {
    (0..257)
        .map(|index| PeerInfo {
            peer_id: None,
            ip: "127.0.0.1".to_owned(),
            port: 10_000 + index,
        })
        .collect()
}

#[tokio::test]
async fn v2_stream_backpressure_preserves_all_257_peers_in_order() {
    let peers = ordered_discovery_peers();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let mut send = Box::pin(send_v2_discovery_batch(
        &sender,
        [0x26; 20],
        Some("http://fixture.example/announce"),
        &peers,
    ));
    let mut accepted = Vec::new();
    for expected in [&peers[..128], &peers[128..256]] {
        // Poll to the full capacity-one channel, rather than relying on scheduling.
        assert!(futures_util::poll!(send.as_mut()).is_pending());
        assert_eq!(sender.capacity(), 0);
        let batch = receiver.try_recv().unwrap();
        assert_eq!(
            batch.tracker.as_deref(),
            Some("http://fixture.example/announce")
        );
        assert_eq!(batch.peers, expected);
        accepted.extend(batch.peers);
    }
    assert!(matches!(
        futures_util::poll!(send.as_mut()),
        std::task::Poll::Ready(Ok(()))
    ));
    drop(send);
    drop(sender);
    let tail = receiver.try_recv().unwrap();
    assert_eq!(tail.peers, peers[256..]);
    accepted.extend(tail.peers);
    assert_eq!(accepted, peers);
    assert!(matches!(
        receiver.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));
}

#[tokio::test]
async fn v2_stream_cancelled_backpressure_drains_only_accepted_batch() {
    let peers = ordered_discovery_peers();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let mut send = Box::pin(send_v2_discovery_batch(&sender, [0x27; 20], None, &peers));
    // The first batch is accepted; the second send is pending on channel capacity.
    assert!(futures_util::poll!(send.as_mut()).is_pending());
    assert_eq!(sender.capacity(), 0);
    drop(send);
    receiver.close();
    drop(sender);
    let accepted = tokio::time::timeout(Duration::from_secs(1), async {
        let mut accepted = Vec::new();
        while let Some(batch) = receiver.recv().await {
            accepted.extend(batch.peers);
        }
        accepted
    })
    .await
    .expect("cancelled producer must leave no pending sender or reservation");
    // Cancellation retains only already accepted candidates. The unsent suffix
    // is not durable; this test does not claim persistence for a dropped round.
    assert_eq!(accepted, peers[..128]);
}
