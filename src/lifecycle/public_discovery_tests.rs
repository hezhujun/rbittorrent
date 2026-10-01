use super::*;
use crate::file_manager::FileDownloadStatus;
use crate::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
use crate::peer::message::PeerMessage;
use crate::tracker::response::TrackerResponseSuccessInfo;
use once_cell::sync::OnceCell;
use sha1::{Digest, Sha1};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

const FAST: &str = "http://fast.example/announce";
const SLOW: &str = "http://slow.example/announce";

#[derive(Clone)]
struct Client {
    peer: Option<std::net::SocketAddr>,
    fail: bool,
    started: Arc<tokio::sync::Notify>,
    slow_entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    slow_finished: Arc<AtomicBool>,
    events: Arc<Mutex<Vec<(String, String)>>>,
}
impl Client {
    fn new(peer: Option<std::net::SocketAddr>) -> Self {
        Self {
            peer,
            fail: false,
            started: Arc::default(),
            slow_entered: Arc::default(),
            release: Arc::default(),
            slow_finished: Arc::default(),
            events: Arc::default(),
        }
    }
}
impl TrackerHttpClient for Client {
    fn get(
        &self,
        url: url::Url,
    ) -> impl std::future::Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
        let client = self.clone();
        async move {
            let host = url.host_str().unwrap().to_owned();
            let event = url
                .query_pairs()
                .find(|(key, _)| key == "event")
                .map(|(_, value)| value.into_owned())
                .unwrap_or_default();
            client
                .events
                .lock()
                .unwrap()
                .push((host.clone(), event.clone()));
            if event == "stopped" || event == "completed" {
                return Ok(response(None));
            }
            client.started.notify_one();
            if client.fail {
                return Err(std::io::Error::other("all public trackers failed").into());
            }
            if host == "slow.example" {
                client.slow_entered.notify_one();
                client.release.notified().await;
                client.slow_finished.store(true, Ordering::SeqCst);
                Ok(response(None))
            } else {
                Ok(response(client.peer))
            }
        }
    }
}
fn response(peer: Option<std::net::SocketAddr>) -> Vec<u8> {
    let Some(peer) = peer else {
        return b"d8:intervali30e5:peers0:e".to_vec();
    };
    let std::net::IpAddr::V4(ip) = peer.ip() else {
        panic!("IPv4 fixture");
    };
    let mut bytes = b"d8:intervali30e5:peers6:".to_vec();
    bytes.extend_from_slice(&ip.octets());
    bytes.extend_from_slice(&peer.port().to_be_bytes());
    bytes.push(b'e');
    bytes
}
fn request() -> TrackerRequestParam {
    TrackerRequestParam {
        info_hash: [0x21; 20],
        peer_id: [0x22; 20],
        ip: None,
        port: 6881,
        uploaded: 0,
        downloaded: 0,
        left: 1,
        event: Some(crate::tracker::request_param::TrackerAnnouncementEvent::Started),
    }
}
fn file(root: &std::path::Path, private: bool) -> FileItem {
    FileItem {
        id: "public-stream".into(),
        metainfo: Metainfo {
            announce: FAST.into(),
            announce_list: None,
            nodes: None,
            private,
            info: MetainfoContent {
                name: "stream.bin".into(),
                piece_length: 1,
                pieces: vec![Sha1::digest(b"x").into()],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
            },
        },
        metainfo_file_path: None,
        dir_path: Some(root.to_string_lossy().into_owned()),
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
    }
}
struct Pending;
impl TrackerSleeper for Pending {
    fn sleep(&self, _: Duration) -> impl std::future::Future<Output = ()> + Send {
        std::future::pending()
    }
}
#[allow(clippy::too_many_arguments)]
async fn run(
    root: &std::path::Path,
    manager: &TrackerManager<Client>,
    private: bool,
    selected: Option<String>,
    tiers: Vec<Vec<String>>,
    fail: bool,
    shared: Option<Arc<tokio::sync::Mutex<SharedDownloadState>>>,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<Bep03LifecycleResult, Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut request = request();
    request.port = listener.local_addr().unwrap().port();
    let started = selected.iter().cloned().collect();
    run_bep03_lifecycle_with_public_bootstrap_policy(
        Arc::new(RuntimeDataManager::new(
            root.join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        )),
        OutboundPeerConnector::tcp_only(),
        Vec::new(),
        manager,
        &Pending,
        tiers,
        started,
        Vec::new(),
        &request,
        selected,
        false,
        true,
        TrackerResponse::Success(TrackerResponseSuccessInfo {
            interval: 30,
            ..Default::default()
        }),
        &listener,
        None,
        request.info_hash,
        request.peer_id,
        None,
        None,
        None,
        None,
        None,
        file(root, private),
        shared,
        1024,
        Duration::from_secs(1),
        Duration::from_secs(5),
        1,
        2,
        Duration::from_secs(1),
        shutdown,
        fail,
    )
    .await
}
fn tiers() -> Vec<Vec<String>> {
    vec![vec![FAST.into()], vec![SLOW.into()]]
}

#[tokio::test]
async fn public_bootstrap_downloads_before_slow_tracker_finishes_and_cleans_up() {
    let root = tempfile::tempdir().unwrap();
    let seed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::new(Some(seed.local_addr().unwrap()));
    let manager = TrackerManager::with_client(client.clone());
    let seed_task = tokio::spawn(async move {
        let (mut stream, _) = seed.accept().await.unwrap();
        let handshake = Handshake::read_from(&mut stream).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: handshake.info_hash,
            peer_id: [0x23; 20],
        }
        .write_to(&mut stream)
        .await
        .unwrap();
        PeerMessage::Bitfield { bytes: vec![0x80] }
            .write_to(&mut stream)
            .await
            .unwrap();
        PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
        loop {
            let message = PeerMessage::read_from(&mut stream, 1024)
                .await
                .map_err(|error| error.to_string());
            let Ok(message) = message else {
                break;
            };
            if let PeerMessage::Request {
                piece_index,
                begin,
                length,
            } = message
            {
                assert_eq!((piece_index, begin, length), (0, 0, 1));
                PeerMessage::Piece {
                    piece_index,
                    begin,
                    block: b"x".to_vec(),
                }
                .write_to(&mut stream)
                .await
                .unwrap();
            }
        }
    });
    let shared = Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(file(
        root.path(),
        false,
    ))));
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let driver = async {
        client.slow_entered.notified().await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if shared.lock().await.file_manager.verified_pieces[0] {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("fast tracker candidate must download before slow HTTP finishes");
        assert_eq!(
            tokio::fs::read(root.path().join("stream.bin"))
                .await
                .unwrap(),
            b"x"
        );
        assert!(!client.slow_finished.load(Ordering::SeqCst));
        shutdown.send_replace(true);
    };
    let lifecycle = run(
        root.path(),
        &manager,
        false,
        None,
        tiers(),
        true,
        Some(shared.clone()),
        shutdown.clone(),
    );
    let (result, ()) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(lifecycle, driver)
    })
    .await
    .unwrap();
    result.unwrap();
    seed_task.await.unwrap();
    assert!(
        shared
            .lock()
            .await
            .tex_verified_trackers()
            .contains(&FAST.to_owned())
    );
    assert!(
        client
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|(host, event)| host == "fast.example" && event == "stopped")
    );
}

#[tokio::test]
async fn public_refill_delivers_first_batch_before_round_and_does_not_repeat_it() {
    let client = Client::new(Some("127.0.0.1:6883".parse().unwrap()));
    let manager = TrackerManager::with_client(client.clone());
    let (active_sender, active) = tokio::sync::watch::channel(1);
    let (batches, mut received) = tokio::sync::mpsc::channel(1);
    let (shutdown, stop) = tokio::sync::watch::channel(false);
    let watcher = watch_tracker_peer_replenishment_with_mode(
        &manager,
        tiers(),
        Default::default(),
        request(),
        Vec::new(),
        false,
        true,
        active,
        None,
        2,
        Duration::from_secs(30),
        batches,
        None,
        stop,
    );
    let driver = async {
        active_sender.send_replace(0);
        client.slow_entered.notified().await;
        let batch = tokio::time::timeout(Duration::from_secs(1), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].port, 6883);
        assert!(!client.slow_finished.load(Ordering::SeqCst));
        client.release.notify_one();
        assert!(
            tokio::time::timeout(Duration::from_millis(60), received.recv())
                .await
                .is_err(),
            "aggregate must not be redelivered"
        );
        assert!(client.slow_finished.load(Ordering::SeqCst));
        shutdown.send_replace(true);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(watcher, driver)
    })
    .await
    .unwrap();
    result.unwrap();
}

#[tokio::test]
async fn public_refill_full_queue_stops_without_waiting_for_tracker_deadline() {
    let client = Client::new(Some("127.0.0.1:6883".parse().unwrap()));
    let manager = TrackerManager::with_client(client.clone());
    let (active_sender, active) = tokio::sync::watch::channel(1);
    let (batches, _received) = tokio::sync::mpsc::channel(1);
    batches.send(Vec::new()).await.unwrap();
    let (shutdown, stop) = tokio::sync::watch::channel(false);
    let watcher = watch_tracker_peer_replenishment_with_mode(
        &manager,
        tiers(),
        Default::default(),
        request(),
        Vec::new(),
        false,
        true,
        active,
        None,
        2,
        Duration::from_secs(30),
        batches,
        None,
        stop,
    );
    let driver = async {
        active_sender.send_replace(0);
        client.started.notified().await;
        shutdown.send_replace(true);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(watcher, driver)
    })
    .await
    .unwrap();
    result.unwrap();
}

#[tokio::test]
async fn public_bootstrap_failure_policy_keeps_error_and_local_discovery_fallback() {
    for empty in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let mut client = Client::new(None);
        client.fail = true;
        let manager = TrackerManager::with_client(client.clone());
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let requested_tiers = if empty { Vec::new() } else { tiers() };
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            run(
                root.path(),
                &manager,
                false,
                None,
                requested_tiers.clone(),
                true,
                None,
                shutdown.clone(),
            ),
        )
        .await
        .unwrap()
        .err()
        .expect("initial failure must propagate");
        assert!(*shutdown.borrow());
        assert!(error.to_string().contains(if empty {
            "no response"
        } else {
            "all public trackers failed"
        }));
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let mut lifecycle = Box::pin(run(
            root.path(),
            &manager,
            false,
            None,
            requested_tiers,
            false,
            None,
            shutdown.clone(),
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(40), &mut lifecycle)
                .await
                .is_err(),
            "local discovery must remain active"
        );
        shutdown.send_replace(true);
        lifecycle.await.unwrap();
    }
}

#[tokio::test]
async fn private_lifecycle_does_not_start_public_discovery_even_when_flag_is_set() {
    let root = tempfile::tempdir().unwrap();
    let client = Client::new(None);
    let manager = TrackerManager::with_client(client.clone());
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let error = run(
        root.path(),
        &manager,
        true,
        None,
        tiers(),
        true,
        None,
        shutdown.clone(),
    )
    .await
    .err()
    .expect("private torrent still requires a selected tracker");
    assert!(
        error
            .to_string()
            .contains("private torrent has no selected tracker")
    );
    assert!(client.events.lock().unwrap().is_empty());
    let mut lifecycle = Box::pin(run(
        root.path(),
        &manager,
        true,
        Some(FAST.into()),
        tiers(),
        true,
        None,
        shutdown.clone(),
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut lifecycle)
            .await
            .is_err()
    );
    assert!(client.events.lock().unwrap().is_empty());
    shutdown.send_replace(true);
    lifecycle.await.unwrap();
    assert!(
        client
            .events
            .lock()
            .unwrap()
            .iter()
            .all(|(host, event)| host == "fast.example" && event == "stopped")
    );
}

#[tokio::test(start_paused = true)]
async fn public_deadline_tail_is_delivered_once_in_bounded_batches() {
    struct ManyPeers(Arc<tokio::sync::Notify>);
    impl TrackerHttpClient for ManyPeers {
        async fn get(&self, _: url::Url) -> Result<Vec<u8>, Box<dyn Error>> {
            self.0.notify_one();
            let mut bytes = b"d8:intervali30e5:peers1800:".to_vec();
            for port in 7000_u16..7300 {
                bytes.extend_from_slice(&[192, 0, 2, 1]);
                bytes.extend_from_slice(&port.to_be_bytes());
            }
            bytes.push(b'e');
            Ok(bytes)
        }
    }
    let started = Arc::new(tokio::sync::Notify::new());
    let manager = TrackerManager::with_client(ManyPeers(started.clone()));
    let (batches, mut received) = tokio::sync::mpsc::channel(1);
    batches.send(Vec::new()).await.unwrap();
    let (_shutdown, mut stop) = tokio::sync::watch::channel(false);
    let mut tiers = vec![vec![FAST.into()]];
    let mut trackers = Default::default();
    let request = request();
    let operation = request_public_tracker_tiers_streaming(
        &manager,
        &mut tiers,
        &mut trackers,
        &request,
        &[],
        &batches,
        &mut stop,
    );
    let driver = async {
        started.notified().await;
        tokio::time::advance(Duration::from_secs(20)).await;
        assert!(received.recv().await.unwrap().is_empty());
        let mut ports = Vec::new();
        while ports.len() < 300 {
            let batch = received.recv().await.unwrap();
            assert!(!batch.is_empty() && batch.len() <= 128);
            ports.extend(batch.into_iter().map(|peer| peer.port));
        }
        assert_eq!(ports, (7000_u16..7300).collect::<Vec<_>>());
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(25), async {
        tokio::join!(operation, driver)
    })
    .await
    .unwrap();
    let (_, response) = result.unwrap().unwrap();
    assert!(matches!(response,TrackerResponse::Success(success) if success.peers.len()==300));
    assert!(received.try_recv().is_err());
}

#[test]
fn public_announce_merge_preserves_tex_candidates_and_source_accounting() {
    use crate::peer::tex::TexMessage;
    let root = tempfile::tempdir().unwrap();
    let mut shared = SharedDownloadState::new(file(root.path(), false));
    shared.merge_announced_trackers([FAST]);
    assert!(
        shared.tex_verified_trackers().is_empty(),
        "merge must not enable TEX"
    );
    shared.configure_tex_trackers(false, []);
    shared
        .promote_tex_tracker("https://tex-success.example/announce")
        .unwrap();
    let pending = "https://pending.example/announce";
    shared.receive_tex(
        7,
        TexMessage {
            added: vec![pending.into()],
        },
    );
    shared.merge_announced_trackers([FAST, "invalid tracker"]);
    assert_eq!(shared.take_tex_candidates(), vec![pending.to_owned()]);
    let verified = shared.tex_verified_trackers();
    assert!(verified.contains(&FAST.to_owned()));
    assert!(verified.contains(&"https://tex-success.example/announce".to_owned()));
    assert_eq!(
        shared.discovery_telemetry.discovery_result("tex").verified,
        1
    );
    let mut private = SharedDownloadState::new(file(root.path(), true));
    private.configure_tex_trackers(true, []);
    private.receive_tex(
        7,
        TexMessage {
            added: vec![pending.into()],
        },
    );
    private.merge_announced_trackers([FAST]);
    assert!(private.tex_verified_trackers().is_empty());
    assert!(private.take_tex_candidates().is_empty());
    assert_eq!(
        private.discovery_telemetry.discovery_result("tex").verified,
        0
    );
}
#[tokio::test(start_paused = true)]
async fn public_refill_closed_queue_is_terminal_unless_already_shutting_down() {
    for already_stopping in [false, true] {
        let client = Client::new(None);
        let manager = TrackerManager::with_client(client.clone());
        let (_active_sender, active) = tokio::sync::watch::channel(0);
        let (batches, received) = tokio::sync::mpsc::channel(1);
        drop(received);
        let (_shutdown, stop) = tokio::sync::watch::channel(already_stopping);
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            watch_tracker_peer_replenishment_with_mode(
                &manager,
                tiers(),
                Default::default(),
                request(),
                Vec::new(),
                false,
                true,
                active,
                None,
                2,
                Duration::from_secs(1),
                batches,
                None,
                stop,
            ),
        )
        .await
        .expect("closed peer queue must not remain in replenishment retry loop");
        if already_stopping {
            result.unwrap();
        } else {
            assert_eq!(
                result.unwrap_err().to_string(),
                "outbound peer batch receiver is closed"
            );
        }
        assert!(client.events.lock().unwrap().is_empty());
    }
}
#[tokio::test]
async fn public_producer_error_waits_for_registered_stopped_cleanup() {
    struct CleanupClient {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        events: Arc<Mutex<Vec<String>>>,
    }
    impl TrackerHttpClient for CleanupClient {
        async fn get(&self, url: url::Url) -> Result<Vec<u8>, Box<dyn Error>> {
            let event = url
                .query_pairs()
                .find(|(key, _)| key == "event")
                .map(|(_, value)| value.into_owned())
                .unwrap_or_default();
            self.events.lock().unwrap().push(event.clone());
            if event == "stopped" {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(response(None))
        }
    }
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let events = Arc::new(Mutex::new(Vec::new()));
    let manager = TrackerManager::with_client(CleanupClient {
        entered: entered.clone(),
        release: release.clone(),
        events: events.clone(),
    });
    let request = request();
    let mut tiers = vec![vec![FAST.to_owned()]];
    let mut started = Default::default();
    let (_, initial) = manager
        .request_tiers(&mut tiers, &request, &mut started)
        .await
        .unwrap();
    assert_eq!(*events.lock().unwrap(), ["started"]);
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let (_stats_sender, stats) = tokio::sync::watch::channel(TrackerTransferStats {
        downloaded: 0,
        uploaded: 0,
        left: 1,
    });
    let fallback = clone_tracker_response(&initial);
    let periodic = async {
        Ok(supervise_periodic_tracker(
            manager.run_periodic_announces_with_magnet_mode(
                tiers,
                started,
                Vec::new(),
                &request,
                initial,
                false,
                &Pending,
                stats,
                None,
                shutdown.subscribe(),
            ),
            fallback,
            shutdown.subscribe(),
            Duration::from_secs(5),
        )
        .await)
    };
    let mut tex_stop = shutdown.subscribe();
    let tex = async {
        tex_stop.wait_for(|stop| *stop).await.unwrap();
        Ok(())
    };
    let finished = Arc::new(AtomicBool::new(false));
    let supervised = async {
        let result = supervise_tracker_workers(
            periodic,
            async { Err("candidate producer failed".to_owned()) },
            tex,
            &shutdown,
        )
        .await;
        finished.store(true, Ordering::SeqCst);
        result
    };
    let driver = async {
        entered.notified().await;
        assert!(*shutdown.borrow());
        assert!(
            !finished.load(Ordering::SeqCst),
            "error must not abandon in-flight Stopped"
        );
        release.notify_one();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(supervised, driver)
    })
    .await
    .unwrap();
    assert_eq!(result.err().unwrap(), "candidate producer failed");
    assert_eq!(*events.lock().unwrap(), ["started", "stopped"]);
}
