mod app;
mod application;
mod auth;
mod collector;
mod config;
mod dht;
mod discovery;
mod error;
mod managed_sources;
mod public_trackers;
mod state;
mod torrents;

#[cfg(all(test, unix))]
mod recovery_tests;

#[cfg(test)]
mod contract_tests;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("rbittorrent=info")),
        )
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
    let config = config::parse_arguments(std::env::args().skip(1), &std::env::current_dir()?)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    let download_directory = config::prepare_download_directory(&config.download_directory).await?;
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let torrent_manager =
        rbittorrent::task_manager::TorrentTaskManager::with_pending_task_store(&download_directory);
    let pool =
        rbittorrent::dht::shared::SharedDhtPool::new(config.dht_listen, config.dht_bootstrap)
            .with_routing_cache(
                download_directory
                    .join(".rbittorrent/files.json")
                    .to_string_lossy()
                    .into_owned(),
            );
    torrent_manager.configure_shared_dht(pool.clone()).await;
    let dht = dht::ServiceDht::new(pool.clone());
    let collector = collector::CollectorManager::with_pool(
        download_directory.clone(),
        pool,
        torrent_manager.network_services(),
        torrent_manager.discovery_policy(),
    )
    .await
    .map_err(std::io::Error::other)?;
    let auth = auth::AuthState::load(&download_directory, config.auth_password).await?;
    let mut state = state::AppState::new(torrent_manager.clone(), download_directory);
    state.auth = auth;
    state.dht = Some(dht.clone());
    state.collector = Some(collector.clone());
    let settings = state.load_settings().await?;
    state.restore_tasks().restore_inventory().await?;
    let restored_ids: Vec<_> = torrent_manager
        .list()
        .await
        .into_iter()
        .map(|task| task.id)
        .collect();
    tracing::info!(task_count = restored_ids.len(), task_ids = ?restored_ids, "restored service task inventory");
    collector
        .set_running(config.enable_discovery)
        .await
        .map_err(std::io::Error::other)?;
    for (id, error) in state
        .restore_tasks()
        .resume_interrupted(settings.auto_resume_interrupted)
        .await
    {
        eprintln!("failed to restore interrupted torrent task {id}: {error}");
    }
    state.restore_tasks().cleanup_orphaned_uploads().await?;
    let (harvest_stop, mut harvest_cancel) = tokio::sync::watch::channel(false);
    let harvest_state = state.clone();
    let harvest = tokio::spawn(async move {
        loop {
            if *harvest_cancel.borrow() {
                break;
            }
            if let Err(error) = harvest_state.collect_discovered_trackers().await {
                tracing::warn!(%error, "failed to persist discovered public trackers");
            }
            if *harvest_cancel.borrow() {
                break;
            }
            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {},
                _ = harvest_cancel.changed() => {},
            }
        }
    });
    let (http_stop, http_stopped) = tokio::sync::oneshot::channel();
    let shutdown = tokio::spawn(shutdown_signal(
        torrent_manager,
        state.clone(),
        collector.clone(),
        dht.clone(),
        harvest_stop,
        http_stop,
    ));
    let (draining, drain_started) = tokio::sync::oneshot::channel();
    let server = axum::serve(listener, app::router(state))
        .with_graceful_shutdown(async {
            let _ = http_stopped.await;
            let _ = draining.send(());
        })
        .into_future();
    tokio::pin!(server);
    let result = tokio::select! {
        result = &mut server => result,
        _ = drain_started => {
            match tokio::time::timeout(std::time::Duration::from_secs(5), &mut server).await {
                Ok(result) => result,
                Err(_) => {
                    tracing::warn!("HTTP drain deadline reached; waiting only for service cleanup");
                    Ok(())
                }
            }
        }
    };
    // HTTP clients cannot extend shutdown indefinitely. Download persistence still
    // owns its independent lifetime and must finish before the runtime exits.
    shutdown.await?;
    harvest.await?;
    result?;
    Ok(())
}

async fn shutdown_signal(
    torrent_manager: rbittorrent::task_manager::TorrentTaskManager,
    state: state::AppState,
    collector: collector::CollectorManager,
    dht: dht::ServiceDht,
    harvest_stop: tokio::sync::watch::Sender<bool>,
    http_stop: tokio::sync::oneshot::Sender<()>,
) {
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to register SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        _ = terminate => {},
    }
    tracing::info!("service shutdown requested; stopping HTTP admission");
    state.close_settings_updates();
    let _ = harvest_stop.send(true);
    let _ = http_stop.send(());
    tokio::join!(
        shutdown_components(
            &torrent_manager,
            collector.shutdown(),
            state.drain_settings_updates(),
        ),
        dht.shutdown(),
    );
}

async fn shutdown_components(
    torrent_manager: &rbittorrent::task_manager::TorrentTaskManager,
    collector_shutdown: impl std::future::Future<Output = ()>,
    settings_shutdown: impl std::future::Future<Output = Vec<String>>,
) {
    let downloads = async {
        tracing::info!("stopping download tasks");
        for (id, error) in torrent_manager.stop_all_for_service_shutdown().await {
            tracing::error!(task_id = %id, %error, "failed to stop torrent task");
        }
        // Partial-piece writes finish after peer sessions return their in-flight plans.
        torrent_manager.wait_for_all_terminal().await;
        tracing::info!("download tasks stopped and checkpoints finished");
    };
    let collector = async {
        tracing::info!("stopping discovery collector");
        collector_shutdown.await;
        tracing::info!("discovery collector stopped");
    };
    let settings = async {
        let errors = settings_shutdown.await;
        if !errors.is_empty() {
            // Validation errors may contain tracker credentials; retain detailed
            // errors for the requesting client without copying them into logs.
            tracing::warn!(
                failed_updates = errors.len(),
                "settings transactions failed during shutdown"
            );
        }
        tracing::info!("settings transactions finished");
    };
    let cleanup = async {
        tokio::join!(downloads, collector, settings);
    };
    tokio::pin!(cleanup);
    loop {
        tokio::select! {
            _ = &mut cleanup => break,
            _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => {
                tracing::warn!("service shutdown still waiting for task, collector or settings cleanup");
            }
        }
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;
    use rbittorrent::{
        file_manager::{FileDownloadStatus, FileItem, FileManager},
        metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo},
        task_manager::{TorrentTaskManager, TorrentTaskStatus},
        task_stop_store::TorrentTaskStopReason,
    };

    #[tokio::test]
    async fn slow_collector_and_settings_do_not_delay_download_cancellation() {
        let manager = TorrentTaskManager::new();
        let file = FileManager::new(FileItem {
            id: "task".into(),
            metainfo: Metainfo {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "task.bin".into(),
                    piece_length: 1,
                    pieces: vec![[0; 20]],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            },
            metainfo_file_path: None,
            dir_path: None,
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
            piece_to_files_map: Default::default(),
        });
        manager
            .start("task".into(), file, |_, shutdown| async move {
                let mut cancel = shutdown.subscribe();
                cancel
                    .wait_for(|stop| *stop)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(())
            })
            .await
            .unwrap();
        let (release, blocked_collector) = tokio::sync::oneshot::channel::<()>();
        let (release_settings, blocked_settings) = tokio::sync::oneshot::channel::<()>();
        let shutdown = tokio::spawn({
            let manager = manager.clone();
            async move {
                shutdown_components(
                    &manager,
                    async {
                        let _ = blocked_collector.await;
                    },
                    async {
                        let _ = blocked_settings.await;
                        Vec::new()
                    },
                )
                .await;
            }
        });
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            manager.wait_for_terminal("task"),
        )
        .await
        .expect("downloads must stop even while collector shutdown is blocked");
        assert_eq!(
            manager.get("task").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        assert_eq!(
            manager.stop_reason("task").await,
            Some(TorrentTaskStopReason::ServiceShutdown)
        );
        assert!(!shutdown.is_finished());
        release.send(()).unwrap();
        tokio::task::yield_now().await;
        assert!(
            !shutdown.is_finished(),
            "accepted settings still own their lifetime"
        );
        release_settings.send(()).unwrap();
        shutdown.await.unwrap();
    }
}
