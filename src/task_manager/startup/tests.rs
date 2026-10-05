use super::*;
use crate::peer::inbound::SharedPeerListener;
use crate::task_manager::tests::file_manager;
use std::time::Duration;

const DEADLINE: Duration = Duration::from_secs(5);

async fn listener() -> SharedPeerListener {
    SharedPeerListener::bind("127.0.0.1".parse().unwrap(), &[0], Duration::from_secs(1))
        .await
        .unwrap()
}

#[tokio::test]
async fn metadata_cancel_drops_locked_preparation_before_draining_attempt() {
    tokio::time::timeout(DEADLINE, async {
        let manager = TorrentTaskManager::new();
        let listener = listener().await;
        let hash = [0x81; 20];
        let (ready, registered) = tokio::sync::oneshot::channel();
        let ready = Arc::new(Mutex::new(Some(ready)));
        manager
            .add_pending_coordinated_for_generation(
                "pending".into(),
                "pending".into(),
                TorrentTaskSourceType::TorrentFile,
                Some(false),
                "pending.torrent".into(),
                None,
                None,
                {
                    let listener = listener.clone();
                    move |_, _, _, attempt| {
                        let listener = listener.clone();
                        let ready = Arc::clone(&ready);
                        async move {
                            let resources = attempt.resources();
                            let _inbound = resources.register_listener(listener, hash, 1).await?;
                            let ready = ready.lock().await.take().unwrap();
                            // Same resource lock the real prepare future borrows. A
                            // dropped Pin<&mut F> would leave this lock held forever.
                            resources.hold_attempt_for_test(ready).await;
                            unreachable!()
                        }
                    }
                },
            )
            .await
            .unwrap();
        registered.await.unwrap();
        manager.stop("pending").await.unwrap();
        manager.wait_for_terminal("pending").await;
        let (_inbound, token) = listener.register_owned(hash, 1).await.unwrap();
        listener.unregister_owned(&token).await;
        assert_eq!(
            manager.get("pending").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
    })
    .await
    .expect("cancelled preparation must release its lock before cleanup");
}

#[tokio::test]
async fn metadata_cancel_after_transfer_leaves_routes_to_running_owner() {
    tokio::time::timeout(DEADLINE, async {
        let manager = TorrentTaskManager::new();
        let listener = listener().await;
        let hash = [0x82; 20];
        let (ready, transferred) = tokio::sync::oneshot::channel();
        let ready = Arc::new(Mutex::new(Some(ready)));
        let release = Arc::new(tokio::sync::Notify::new());
        manager
            .add_pending_coordinated_for_generation(
                "pending".into(),
                "pending".into(),
                TorrentTaskSourceType::TorrentFile,
                Some(false),
                "pending.torrent".into(),
                None,
                None,
                {
                    let listener = listener.clone();
                    let release = Arc::clone(&release);
                    move |manager, _, shutdown, attempt| {
                        let listener = listener.clone();
                        let ready = Arc::clone(&ready);
                        let release = Arc::clone(&release);
                        async move {
                            let inbound = attempt
                                .resources()
                                .register_listener(listener, hash, 1)
                                .await?;
                            let running = attempt.clone();
                            manager
                                .start_shared(
                                    "actual".into(),
                                    Arc::new(Mutex::new(SharedDownloadState::from_file_manager(
                                        file_manager("actual"),
                                    ))),
                                    shutdown,
                                    TorrentTaskSourceType::TorrentFile,
                                    None,
                                    None,
                                    None,
                                    move |_, shutdown| async move {
                                        running
                                            .finish_running(async move {
                                                let mut cancelled = shutdown.subscribe();
                                                cancelled.wait_for(|value| *value).await.unwrap();
                                                release.notified().await;
                                                drop(inbound);
                                                Ok(())
                                            })
                                            .await
                                    },
                                )
                                .await?;
                            // Same synchronous boundary as production: no await
                            // between successful registration and ownership transfer.
                            attempt.transfer_to_running();
                            ready.lock().await.take().unwrap().send(()).unwrap();
                            // Simulate cancellation at a later metadata handoff await.
                            std::future::pending::<Result<PrepareOutcome<String>, String>>().await
                        }
                    }
                },
            )
            .await
            .unwrap();
        transferred.await.unwrap();
        manager.stop("pending").await.unwrap();
        manager.wait_for_terminal("pending").await;
        assert!(
            listener.register_owned(hash, 1).await.is_err(),
            "outer cleanup must not revoke running registration"
        );
        release.notify_one();
        manager.wait_for_terminal("actual").await;
        let (_inbound, token) = listener.register_owned(hash, 1).await.unwrap();
        listener.unregister_owned(&token).await;
    })
    .await
    .expect("ownership transfer must not strand either worker");
}

#[tokio::test]
async fn running_panic_cleans_routes_before_original_failure_publication() {
    tokio::time::timeout(DEADLINE, async {
        let manager = TorrentTaskManager::new();
        let listener = listener().await;
        let attempt = StartupAttempt::default();
        let hash = [0x83; 20];
        let inbound = attempt
            .resources()
            .register_listener(listener.clone(), hash, 1)
            .await
            .unwrap();
        let running = attempt.clone();
        let (shutdown, _) = watch::channel(false);
        manager
            .start_shared(
                "panic".into(),
                Arc::new(Mutex::new(SharedDownloadState::from_file_manager(
                    file_manager("panic"),
                ))),
                shutdown,
                TorrentTaskSourceType::Unknown,
                None,
                None,
                None,
                move |_, _| async move {
                    running
                        .finish_running(async move {
                            let _inbound = inbound;
                            panic!("owned runtime panic");
                        })
                        .await
                },
            )
            .await
            .unwrap();
        attempt.transfer_to_running();
        manager.wait_for_terminal("panic").await;
        assert_eq!(
            manager.get("panic").await.unwrap().status,
            TorrentTaskStatus::Failed {
                error: "download worker panicked".into()
            }
        );
        let (_inbound, token) = listener.register_owned(hash, 1).await.unwrap();
        listener.unregister_owned(&token).await;
    })
    .await
    .expect("panic cleanup must finish before the terminal state");
}
