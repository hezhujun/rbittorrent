mod app;
mod config;
mod discovery;
mod error;
mod managed_sources;
mod public_trackers;
mod state;
mod torrents;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = config::parse_arguments(std::env::args().skip(1), &std::env::current_dir()?)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    let download_directory = config::prepare_download_directory(&config.download_directory).await?;
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let mut dht =
        discovery::RunningDht::start(&download_directory, config.dht_listen, config.dht_bootstrap)
            .await
            .map_err(std::io::Error::other)?;
    let torrent_manager =
        rbittorrent::task_manager::TorrentTaskManager::with_pending_task_store(&download_directory)
            .using_dht_runtime(dht.state.runtime.clone());
    let mut state = state::AppState::new(torrent_manager.clone(), download_directory);
    state.discovery = Some(dht.state.clone());
    let settings = state.load_settings().await?;
    state.restore_managed_tasks().await?;
    torrent_manager
        .restore_pending_tasks()
        .await
        .map_err(std::io::Error::other)?;
    dht.start_workers(torrent_manager.clone())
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
    let result = axum::serve(listener, app::router(state))
        .with_graceful_shutdown(shutdown_signal(torrent_manager, dht.shutdown_handle()))
        .await;
    dht.stop().await;
    result?;
    Ok(())
}

async fn shutdown_signal(
    torrent_manager: rbittorrent::task_manager::TorrentTaskManager,
    discovery_shutdown: tokio::sync::watch::Sender<bool>,
) {
    let _ = tokio::signal::ctrl_c().await;
    discovery_shutdown.send_replace(true);
    for (id, error) in torrent_manager.stop_all_for_service_shutdown().await {
        eprintln!("failed to stop torrent task {id}: {error}");
    }
    if tokio::time::timeout(
        std::time::Duration::from_secs(15),
        torrent_manager.wait_for_all_terminal(),
    )
    .await
    .is_err()
    {
        eprintln!("timed out waiting for torrent tasks to stop");
    }
}
