use super::*;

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

// A closed input is not a force-cancellation request: every already accepted
// session keeps its admission permit until protocol and persistence cleanup ends.
async fn assert_closed_input_joins_accepted_session(v2: bool) {
    use crate::file_manager::{FileDownloadStatus, V2FileItem, V2FileManager};
    use crate::metainfo::{
        Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo, MetainfoV2, MetainfoV2Content,
    };
    use crate::peer::state::PeerState;
    use std::sync::Arc;
    use tokio::sync::{Mutex, Semaphore, mpsc, watch};

    let directory = tempfile::tempdir().unwrap();
    let shared = Arc::new(Mutex::new(SharedDownloadState::new(FileItem {
        id: "empty-scheduler".into(),
        metainfo: Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "empty".into(),
                piece_length: 16384,
                pieces: Vec::new(),
                file_info: MetainfoFile::File(MetainfoFileInfo::new(0)),
            },
        },
        metainfo_file_path: None,
        dir_path: Some(directory.path().to_string_lossy().into_owned()),
        status: FileDownloadStatus::Completed,
        total_size: 0,
        downloaded: 0,
        uploaded: 0,
        left: 0,
        selected_pieces: Vec::new(),
        finished_pieces: Vec::new(),
        verified_pieces: Vec::new(),
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: Default::default(),
    })));
    let shared_v2 = Arc::new(Mutex::new(SharedV2DownloadState::new(V2FileManager::new(
        V2FileItem::new(
            MetainfoV2 {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoV2Content {
                    name: "empty".into(),
                    piece_length: 16384,
                    files: Vec::new(),
                },
                piece_layers: Default::default(),
            },
            [0x49; 32],
            directory.path().to_path_buf(),
        )
        .unwrap(),
    ))));
    let slots = Arc::new(Semaphore::new(1));
    let (stream, remote) = tokio::io::duplex(512);
    let mut session = PeerSession::new(stream, PeerState::default(), 512, Duration::from_secs(60));
    session.configure_piece_availability(0).unwrap();
    session.set_admission_permit(Arc::clone(&slots).acquire_owned().await.unwrap());
    let (sender, receiver) = mpsc::channel(1);
    sender
        .send((
            "127.0.0.1:6881".parse().unwrap(),
            Handshake {
                reserved: [0; 8],
                info_hash: [0x11; 20],
                peer_id: [0x22; 20],
            },
            session,
        ))
        .await
        .unwrap();
    drop(sender);
    let (_stop, shutdown) = watch::channel(false);
    let (active, mut active_count) = watch::channel(0);
    let mut scheduler = Box::pin(async {
        if v2 {
            run_v2_peer_sessions(receiver, Arc::clone(&shared_v2), 2, active, shutdown).await
        } else {
            run_peer_sessions(
                receiver,
                Arc::clone(&shared),
                2,
                active,
                None,
                None,
                None,
                shutdown,
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            result = &mut scheduler => panic!("scheduler returned with a live accepted peer: {result:?}"),
            observed = active_count.wait_for(|count| *count == 1) => { observed.unwrap(); }
        }
    }).await.unwrap();
    assert!(futures_util::poll!(scheduler.as_mut()).is_pending());
    assert_eq!(slots.available_permits(), 0);
    drop(remote);
    let results = tokio::time::timeout(Duration::from_secs(5), scheduler)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(*active_count.borrow(), 0);
    assert_eq!(slots.available_permits(), 1);
    assert_eq!(shared.lock().await.active_peer_count(), 0);
    assert_eq!(shared_v2.lock().await.active_peer_count(), 0);
}

#[tokio::test]
async fn v1_closed_input_joins_accepted_session_and_releases_its_permit() {
    assert_closed_input_joins_accepted_session(false).await;
}

#[tokio::test]
async fn v2_closed_input_joins_accepted_session_and_releases_its_permit() {
    assert_closed_input_joins_accepted_session(true).await;
}
