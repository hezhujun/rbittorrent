use std::path::Path;
use std::time::Duration;

use rbittorrent::magnet::V2MagnetLink;
use rbittorrent::peer::session::SharedPeerListener;
use rbittorrent::peer::transport::{OutboundPeerConnector, SharedUtpService};
use rbittorrent::torrent_runner::{
    create_peer_id, prepare_v2_magnet, prepare_v2_torrent_file,
    run_prepared_v2_torrent_with_super_seed, spawn_v2_dht_runtime,
};
use rbittorrent::tracker::public_list::append_public_tracker_tier;
use rbittorrent::tracker::tracker_manager::TrackerManager;
use tokio::sync::watch;

use crate::dht_options::DhtOptions;
use crate::peer_network::PeerNetworkOptions;
use crate::port_mapping::{open_if_enabled, run_with_mapping};

pub(crate) async fn run_v2_cli(
    source: &str,
    magnet: Option<&V2MagnetLink>,
    download_directory: &Path,
    dht: DhtOptions,
    network: PeerNetworkOptions,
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
    let (dht_handle, dht_task) = if let Some(config) = dht.into_runtime_config().await? {
        let (handle, task) = spawn_v2_dht_runtime(config, local_peer_id).await?;
        (Some(handle), Some(task))
    } else {
        (None, None)
    };
    let mut prepared = match magnet {
        Some(magnet) => {
            prepare_v2_magnet(
                magnet,
                download_directory,
                &tracker,
                dht_handle.as_ref(),
                local_peer_id,
                listener_address.port(),
                &network.tracker_source_ips,
                Duration::from_secs(15),
                Duration::from_secs(10),
                Duration::from_secs(60),
                1024 * 1024,
            )
            .await?
        }
        None => prepare_v2_torrent_file(source, download_directory).await?,
    };
    let private = prepared.file_manager.file().metainfo.private;
    let added = append_public_tracker_tier(
        &mut prepared.tracker_tiers,
        &network.public_trackers,
        private,
    );
    if added > 0 {
        tracing::info!(added, "public tracker fallback tier added");
    }
    tracker.configure_local_tracker_discovery(network.local_tracker_discovery, private);
    if !private {
        network
            .tracker_registry
            .record_successes_now(prepared.started_trackers.iter())
            .await;
        tracker.attach_successful_tracker_registry(network.tracker_registry.clone())?;
    }
    let wire_info_hash = prepared.identity.wire_info_hash();
    let mut routed_inbound = listener.register(wire_info_hash, 20).await?;
    let mut shutdown_receiver = shutdown.subscribe();
    let download = async {
        let download = run_prepared_v2_torrent_with_super_seed(
            prepared,
            network.super_seed_enabled,
            &tracker,
            dht_handle.as_ref(),
            Some(&mut routed_inbound),
            &connector,
            local_peer_id,
            listener_address.port(),
            &network.tracker_source_ips,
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
