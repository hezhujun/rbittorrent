use std::path::Path;
use std::time::Duration;

use rbittorrent::dht::bootstrap::DhtBootstrapHost;
use rbittorrent::dht::compact::CompactNode6;
use rbittorrent::magnet::V2MagnetLink;
use rbittorrent::peer::session::SharedPeerListener;
use rbittorrent::peer::transport::{OutboundPeerConnector, SharedUtpService};
use rbittorrent::torrent_runner::{
    DhtRuntimeConfig, create_peer_id, prepare_v2_magnet, prepare_v2_torrent_file,
    run_prepared_v2_torrent, spawn_v2_dht_runtime,
};
use rbittorrent::tracker::tracker_manager::TrackerManager;
use tokio::net::UdpSocket;
use tokio::sync::watch;

use crate::port_mapping::{PortMappingOptions, open_if_enabled, run_with_mapping};

pub(crate) struct V2PeerNetworkOptions<'a> {
    pub(crate) tracker_source_ips: &'a [std::net::IpAddr],
    pub(crate) port_mapping: PortMappingOptions,
    pub(crate) mse_enabled: bool,
}

pub(crate) async fn run_v2_cli(
    source: &str,
    magnet: Option<&V2MagnetLink>,
    download_directory: &Path,
    dht_seeds6: Vec<CompactNode6>,
    dht_bootstrap_hosts: Vec<DhtBootstrapHost>,
    network: V2PeerNetworkOptions<'_>,
    shutdown: watch::Sender<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = SharedPeerListener::bind(
        "0.0.0.0".parse()?,
        &[6881, 6882, 6883, 0],
        Duration::from_secs(15),
    )
    .await?;
    let listener_address = listener.local_addr()?;
    let mapping = open_if_enabled(network.port_mapping, listener_address.port()).await;
    let utp = SharedUtpService::bind_with_inbound_router(
        listener_address,
        listener.router(),
        listener.handshake_timeout(),
        1024 * 1024,
    )
    .await?;
    let connector =
        OutboundPeerConnector::utp_then_tcp(utp, 1024 * 1024).with_mse(network.mse_enabled);
    let tracker = TrackerManager::new();
    let local_peer_id = create_peer_id();
    let (dht_handle, dht_task) = if dht_seeds6.is_empty() && dht_bootstrap_hosts.is_empty() {
        (None, None)
    } else {
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        let (handle, task) = spawn_v2_dht_runtime(
            DhtRuntimeConfig {
                socket,
                seeds: Vec::new(),
                seeds6: dht_seeds6,
                bootstrap_hosts: dht_bootstrap_hosts,
                query_timeout: Duration::from_secs(5),
            },
            local_peer_id,
        )
        .await?;
        (Some(handle), Some(task))
    };
    let prepared = match magnet {
        Some(magnet) => {
            prepare_v2_magnet(
                magnet,
                download_directory,
                &tracker,
                dht_handle.as_ref(),
                local_peer_id,
                listener_address.port(),
                network.tracker_source_ips,
                Duration::from_secs(15),
                Duration::from_secs(10),
                Duration::from_secs(60),
                1024 * 1024,
            )
            .await?
        }
        None => prepare_v2_torrent_file(source, download_directory).await?,
    };
    let wire_info_hash = prepared.identity.wire_info_hash();
    let mut routed_inbound = listener.register(wire_info_hash, 20).await?;
    let mut shutdown_receiver = shutdown.subscribe();
    let download = async {
        let download = run_prepared_v2_torrent(
            prepared,
            &tracker,
            dht_handle.as_ref(),
            Some(&mut routed_inbound),
            &connector,
            local_peer_id,
            listener_address.port(),
            network.tracker_source_ips,
            Duration::from_secs(15),
            Duration::from_secs(10),
            Duration::from_secs(60),
            1024 * 1024,
        );
        tokio::pin!(download);
        tokio::select! {
            result = &mut download => result,
            changed = shutdown_receiver.changed() => {
                let _ = changed;
                Err("v2 download interrupted".into())
            }
        }
    };
    let result = run_with_mapping(mapping, download).await;
    listener.unregister(&wire_info_hash).await;
    drop(dht_handle);
    if let Some(task) = dht_task {
        task.await?;
    }
    let result = result?;
    println!("info hash: {}", result.identity.persistent_id());
    println!("peer listener: {listener_address}");
    println!("selected tracker: {}", result.selected_tracker);
    println!(
        "completed: downloaded {}/{} bytes, verified {}/{} pieces",
        result.file_manager.downloaded,
        result.file_manager.total_size,
        result
            .file_manager
            .verified_pieces
            .iter()
            .filter(|verified| **verified)
            .count(),
        result.file_manager.verified_pieces.len()
    );
    for failure in result.outbound_failures {
        eprintln!(
            "peer {}:{} failed: {}",
            failure.peer.ip, failure.peer.port, failure.error
        );
    }
    Ok(())
}
