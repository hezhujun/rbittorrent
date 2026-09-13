use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rbittorrent::magnet::V2MagnetLink;
use rbittorrent::peer::session::SharedPeerListener;
use rbittorrent::peer::transport::{OutboundPeerConnector, SharedUtpService};
use rbittorrent::torrent_runner::{
    TrackerPreparationCleanup, create_peer_id, prepare_v2_magnet_with_connector,
    prepare_v2_torrent_file, run_prepared_v2_torrent_with_super_seed_and_shutdown,
    spawn_v2_dht_runtime,
};
use rbittorrent::tracker::public_list::append_public_tracker_tier;
use rbittorrent::tracker::tracker_manager::TrackerManager;
use rbittorrent::tracker::tracker_manager::redact_tracker_url;
use tokio::sync::watch;

use crate::app::run_until_shutdown;
use crate::dht_options::DhtOptions;
use crate::peer_network::PeerNetworkOptions;
use crate::port_mapping::{open_if_enabled, run_with_mapping};
use crate::v1_cli::print_outbound_failures;

pub(crate) async fn run_v2_cli(
    source: &str,
    magnet: Option<&V2MagnetLink>,
    download_directory: &Path,
    dht: DhtOptions,
    network: PeerNetworkOptions,
    shutdown: watch::Sender<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    let tracker = Arc::new(TrackerManager::new());
    let local_peer_id = create_peer_id();
    let cleanup = magnet.map(|magnet| {
        TrackerPreparationCleanup::new(Arc::clone(&tracker), magnet.wire_info_hash(), local_peer_id)
    });
    let prepare_tracker = Arc::clone(&tracker);
    let tracker_source_ips = network.tracker_source_ips.clone();
    let mse_enabled = network.mse_enabled;
    let preparation = async move {
        let listener = SharedPeerListener::bind(
            "0.0.0.0".parse()?,
            &[6881, 6882, 6883, 0],
            Duration::from_secs(15),
        )
        .await?;
        let listener_address = listener.local_addr()?;
        let utp = SharedUtpService::bind_with_inbound_router(
            listener_address,
            listener.router(),
            listener.handshake_timeout(),
            1024 * 1024,
        )
        .await?;
        let connector = OutboundPeerConnector::utp_then_tcp(utp, 1024 * 1024).with_mse(mse_enabled);
        let (dht_handle, dht_task) = if let Some(config) = dht.into_runtime_config().await? {
            let (handle, task) = spawn_v2_dht_runtime(config, local_peer_id).await?;
            (Some(handle), Some(task))
        } else {
            (None, None)
        };
        let prepared = match magnet {
            Some(magnet) => {
                prepare_v2_magnet_with_connector(
                    magnet,
                    &connector,
                    download_directory,
                    &prepare_tracker,
                    dht_handle.as_ref(),
                    local_peer_id,
                    listener_address.port(),
                    &tracker_source_ips,
                    Duration::from_secs(15),
                    Duration::from_secs(10),
                    Duration::from_secs(60),
                    1024 * 1024,
                )
                .await?
            }
            None => prepare_v2_torrent_file(source, download_directory).await?,
        };
        Ok::<_, Box<dyn std::error::Error>>((
            listener,
            listener_address,
            connector,
            dht_handle,
            dht_task,
            prepared,
        ))
    };
    let preparation = match run_until_shutdown(preparation, shutdown.subscribe()).await {
        None => {
            if let Some(cleanup) = &cleanup {
                cleanup.cleanup().await;
            }
            println!("stopped during preparation");
            return Ok(());
        }
        Some(Ok(preparation)) => preparation,
        Some(Err(error)) => {
            let error = error.to_string();
            if let Some(cleanup) = &cleanup {
                cleanup.cleanup().await;
            }
            return Err(std::io::Error::other(error).into());
        }
    };
    let (listener, listener_address, connector, dht_handle, dht_task, mut prepared) = preparation;
    let setup = async {
        let private = prepared.file_manager.file().metainfo.private;
        let added = append_public_tracker_tier(
            &mut prepared.tracker_tiers,
            &network.public_trackers,
            private,
        );
        if added > 0 {
            tracing::info!(added, "public tracker fallback tier added");
            prepared.magnet_tracker_bootstrap = true;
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
        let routed_inbound = listener.register(wire_info_hash, 20).await?;
        Ok::<_, Box<dyn std::error::Error>>((prepared, wire_info_hash, routed_inbound))
    }
    .await;
    let (prepared, wire_info_hash, mut routed_inbound) = match setup {
        Ok(setup) => setup,
        Err(error) => {
            let error = error.to_string();
            if let Some(cleanup) = &cleanup {
                cleanup.cleanup().await;
            }
            return Err(std::io::Error::other(error).into());
        }
    };
    let mapping = open_if_enabled(network.port_mapping, listener_address.port()).await;
    let download = async {
        run_prepared_v2_torrent_with_super_seed_and_shutdown(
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
            shutdown.subscribe(),
        )
        .await
    };
    let result = run_with_mapping(mapping, download).await;
    listener.unregister(&wire_info_hash).await;
    let result = match result {
        Ok(result) => Ok(result),
        Err(error) => {
            let error = error.to_string();
            if let Some(cleanup) = &cleanup {
                cleanup.cleanup().await;
            }
            Err::<_, Box<dyn std::error::Error>>(std::io::Error::other(error).into())
        }
    };
    drop(dht_handle);
    if let Some(task) = dht_task {
        task.await?;
    }
    let result = result?;
    println!("info hash: {}", result.identity.persistent_id());
    println!("peer listener: {listener_address}");
    println!(
        "selected tracker: {}",
        redact_tracker_url(&result.selected_tracker)
    );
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
    print_outbound_failures(&result.outbound_failures);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbittorrent::tracker::registry::TrackerRegistry;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn spawn_tracker_for_cancelled_preparation(
        peer: std::net::SocketAddr,
    ) -> (
        String,
        tokio::sync::oneshot::Receiver<()>,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let (started, started_receiver) = tokio::sync::oneshot::channel();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let task = tokio::spawn(async move {
            let mut started = Some(started);
            for index in 0..2 {
                let (mut stream, _) =
                    tokio::time::timeout(std::time::Duration::from_secs(3), listener.accept())
                        .await
                        .expect("tracker request should arrive")
                        .unwrap();
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1024];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    let length = stream.read(&mut buffer).await.unwrap();
                    if length == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..length]);
                }
                recorded
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&request).into_owned());
                let std::net::SocketAddr::V4(peer) = peer else {
                    panic!("test tracker peer must be IPv4")
                };
                let port = peer.port().to_be_bytes();
                let body = [
                    b"d8:intervali60e5:peers6:".as_slice(),
                    &[
                        peer.ip().octets()[0],
                        peer.ip().octets()[1],
                        peer.ip().octets()[2],
                        peer.ip().octets()[3],
                        port[0],
                        port[1],
                    ],
                    b"e",
                ]
                .concat();
                let headers = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(headers.as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
                stream.shutdown().await.unwrap();
                if index == 0 {
                    started.take().unwrap().send(()).unwrap();
                }
            }
        });
        (
            format!("http://{address}/announce"),
            started_receiver,
            requests,
            task,
        )
    }

    #[tokio::test]
    async fn pre_signalled_shutdown_exits_before_v2_preparation() {
        let directory = tempfile::tempdir().unwrap();
        let (shutdown, _shutdown_receiver) = watch::channel(false);
        shutdown.send(true).unwrap();
        let network = PeerNetworkOptions {
            tracker_source_ips: Vec::new(),
            public_trackers: Vec::new(),
            tracker_registry: std::sync::Arc::new(TrackerRegistry::new(
                directory.path().join("trackers.json"),
            )),
            local_tracker_discovery: false,
            port_mapping: crate::port_mapping::PortMappingOptions {
                upnp_enabled: false,
                nat_pmp_enabled: false,
                pcp_enabled: false,
            },
            mse_enabled: false,
            super_seed_enabled: false,
        };

        run_v2_cli(
            "missing.torrent",
            None,
            directory.path(),
            DhtOptions {
                seeds6: Vec::new(),
                bootstrap_hosts: Vec::new(),
            },
            network,
            shutdown,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn ctrl_c_after_started_announce_cleans_up_v2_preparation() {
        let directory = tempfile::tempdir().unwrap();
        let unavailable_peer = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let peer_address = unavailable_peer.local_addr().unwrap();
        let (tracker_url, started, requests, tracker_task) =
            spawn_tracker_for_cancelled_preparation(peer_address).await;
        let source = format!(
            "magnet:?xt=urn:btmh:1220{}&tr={}",
            hex::encode([0x72; 32]),
            urlencoding::encode(&tracker_url)
        );
        let magnet = V2MagnetLink::parse(&source).unwrap();
        let (shutdown, _shutdown_receiver) = watch::channel(false);
        let stop = {
            let shutdown = shutdown.clone();
            async move {
                started.await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                shutdown.send_replace(true);
            }
        };
        let network = PeerNetworkOptions {
            tracker_source_ips: Vec::new(),
            public_trackers: Vec::new(),
            tracker_registry: Arc::new(TrackerRegistry::new(
                directory.path().join("trackers.json"),
            )),
            local_tracker_discovery: false,
            port_mapping: crate::port_mapping::PortMappingOptions {
                upnp_enabled: false,
                nat_pmp_enabled: false,
                pcp_enabled: false,
            },
            mse_enabled: false,
            super_seed_enabled: false,
        };
        let run = Box::pin(run_v2_cli(
            &source,
            Some(&magnet),
            directory.path(),
            DhtOptions {
                seeds6: Vec::new(),
                bootstrap_hosts: Vec::new(),
            },
            network,
            shutdown,
        ));

        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(4), async {
            tokio::join!(run, stop)
        })
        .await
        .expect("Ctrl-C cleanup should stay within the shutdown grace");

        result.unwrap();
        tracker_task.await.unwrap();
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].contains("event=started"));
        assert!(requests[1].contains("event=stopped"));
    }
}
