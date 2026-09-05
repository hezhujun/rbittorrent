use rbittorrent::torrent_runner::{
    prepare_torrent_with_dht_and_tracker_sources, run_prepared_torrent,
};
use rbittorrent::tracker::public_list::append_public_tracker_tier;
use std::path::PathBuf;
use tokio::sync::watch;

use crate::dht_options::DhtOptions;
use crate::peer_network::PeerNetworkOptions;
use crate::port_mapping::{open_if_enabled, run_with_mapping};

pub(crate) async fn run_v1_cli(
    source: String,
    download_directory: PathBuf,
    dht: DhtOptions,
    network: PeerNetworkOptions,
    shutdown: watch::Sender<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut prepared = prepare_torrent_with_dht_and_tracker_sources(
        source,
        download_directory,
        dht.into_runtime_config().await?,
        network.tracker_source_ips,
    )
    .await?;
    let private = prepared
        .input
        .shared_state
        .lock()
        .await
        .file_manager
        .file()
        .metainfo
        .private;
    let added = append_public_tracker_tier(
        &mut prepared.input.tracker_tiers,
        &network.public_trackers,
        private,
    );
    if added > 0 {
        tracing::info!(added, "public tracker fallback tier added");
    }
    prepared
        .input
        .tracker
        .configure_local_tracker_discovery(network.local_tracker_discovery, private);
    if !private {
        network
            .tracker_registry
            .record_successes_now(prepared.input.started_trackers.iter())
            .await;
        prepared
            .input
            .tracker
            .attach_successful_tracker_registry(network.tracker_registry.clone())?;
    }
    prepared.input.outbound_connector = prepared
        .input
        .outbound_connector
        .with_mse(network.mse_enabled);
    if network.super_seed_enabled {
        prepared
            .input
            .shared_state
            .lock()
            .await
            .enable_super_seed()?;
    }
    let mapping = open_if_enabled(network.port_mapping, prepared.listener_address.port()).await;
    let result = run_with_mapping(mapping, run_prepared_torrent(prepared, shutdown)).await;
    let result = result?;
    println!("info hash: {}", hex::encode(result.info_hash));
    println!("peer listener: {}", result.listener_address);
    let peer_service = result.peer_service;
    let outbound_failures = result.outbound_failures;

    let file = &peer_service.shared.lock().await.file_manager;
    println!(
        "stopped: downloaded {}/{} bytes, verified {}/{} pieces",
        file.downloaded,
        file.total_size,
        file.verified_pieces
            .iter()
            .filter(|verified| **verified)
            .count(),
        file.verified_pieces.len()
    );
    tracing::info!(
        downloaded = file.downloaded,
        total_size = file.total_size,
        verified_pieces = file
            .verified_pieces
            .iter()
            .filter(|verified| **verified)
            .count(),
        total_pieces = file.verified_pieces.len(),
        "download stopped"
    );
    for failure in outbound_failures {
        eprintln!(
            "peer {}:{} failed: {}",
            failure.peer.ip, failure.peer.port, failure.error
        );
    }
    Ok(())
}
