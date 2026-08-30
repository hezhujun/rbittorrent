use std::path::PathBuf;
use std::time::Duration;

use rbittorrent::dht::bootstrap::DhtBootstrapHost;
use rbittorrent::dht::compact::CompactNode6;
use rbittorrent::torrent_runner::{
    DhtRuntimeConfig, prepare_torrent_with_dht_and_tracker_sources, run_prepared_torrent,
};
use tokio::net::UdpSocket;
use tokio::sync::watch;

use crate::port_mapping::{PortMappingOptions, open_if_enabled, run_with_mapping};

pub(crate) struct V1PeerNetworkOptions {
    pub(crate) tracker_source_ips: Vec<std::net::IpAddr>,
    pub(crate) port_mapping: PortMappingOptions,
    pub(crate) mse_enabled: bool,
}

pub(crate) async fn run_v1_cli(
    source: String,
    download_directory: PathBuf,
    dht_seeds6: Vec<CompactNode6>,
    dht_bootstrap_hosts: Vec<DhtBootstrapHost>,
    network: V1PeerNetworkOptions,
    shutdown: watch::Sender<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut prepared = if dht_seeds6.is_empty() && dht_bootstrap_hosts.is_empty() {
        rbittorrent::torrent_runner::prepare_torrent_with_tracker_sources(
            source,
            download_directory,
            network.tracker_source_ips,
        )
        .await?
    } else {
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        prepare_torrent_with_dht_and_tracker_sources(
            source,
            download_directory,
            Some(DhtRuntimeConfig {
                socket,
                seeds: Vec::new(),
                seeds6: dht_seeds6,
                bootstrap_hosts: dht_bootstrap_hosts,
                query_timeout: Duration::from_secs(5),
            }),
            network.tracker_source_ips,
        )
        .await?
    };
    prepared.input.outbound_connector = prepared
        .input
        .outbound_connector
        .with_mse(network.mse_enabled);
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
