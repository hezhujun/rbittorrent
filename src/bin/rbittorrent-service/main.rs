mod app;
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
        torrent_manager.clone(),
    )
    .await
    .map_err(std::io::Error::other)?;
    let auth = auth::AuthState::load(&download_directory, config.auth_password).await?;
    let mut state = state::AppState::new(torrent_manager.clone(), download_directory);
    state.auth = auth;
    state.dht = Some(dht.clone());
    state.collector = Some(collector.clone());
    let settings = state.load_settings().await?;
    state.restore_managed_tasks().await?;
    torrent_manager
        .restore_pending_tasks()
        .await
        .map_err(std::io::Error::other)?;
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
    if settings.auto_resume_interrupted {
        for (id, error) in torrent_manager
            .restart_interrupted(state.download_directory.clone())
            .await
        {
            eprintln!("failed to restore interrupted torrent task {id}: {error}");
        }
    }
    state.managed_sources.cleanup_orphaned_uploads().await?;
    let (harvest_stop, mut harvest_cancel) = tokio::sync::watch::channel(false);
    let harvest_state = state.clone();
    let harvest = tokio::spawn(async move {
        loop {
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
    let result = axum::serve(listener, app::router(state))
        .with_graceful_shutdown(shutdown_signal(torrent_manager, collector.clone()))
        .await;
    collector.shutdown().await;
    dht.shutdown().await;
    let _ = harvest_stop.send(true);
    harvest.await?;
    result?;
    Ok(())
}

async fn shutdown_signal(
    torrent_manager: rbittorrent::task_manager::TorrentTaskManager,
    collector: collector::CollectorManager,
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
    collector.shutdown().await;
    for (id, error) in torrent_manager.stop_all_for_service_shutdown().await {
        eprintln!("failed to stop torrent task {id}: {error}");
    }
    // Partial-piece writes finish after peer sessions return their in-flight plans.
    torrent_manager.wait_for_all_terminal().await;
}
