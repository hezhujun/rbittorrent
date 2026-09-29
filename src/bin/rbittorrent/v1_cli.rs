use rbittorrent::torrent_runner::{
    PreparationContext, TrackerPreparationCleanup, create_peer_id, run_prepared_torrent,
};
use rbittorrent::tracker::public_list::append_public_tracker_tier;
use rbittorrent::tracker::tracker_manager::TrackerManager;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::watch;

use crate::app::run_until_shutdown;
use crate::dht_options::DhtOptions;
use crate::peer_network::PeerNetworkOptions;
use crate::port_mapping::{open_if_enabled, run_with_mapping};

pub(crate) const MAX_DISPLAYED_OUTBOUND_FAILURES: usize = 20;

pub(crate) struct OutboundFailureSummary {
    displayed: Vec<String>,
    omitted: usize,
}

pub(crate) fn summarize_outbound_failures(
    failures: &[rbittorrent::lifecycle::OutboundPeerFailure],
) -> OutboundFailureSummary {
    let displayed = failures
        .iter()
        .take(MAX_DISPLAYED_OUTBOUND_FAILURES)
        .map(|failure| {
            format!(
                "peer {}:{} failed: {}",
                failure.peer.ip, failure.peer.port, failure.error
            )
        })
        .collect::<Vec<_>>();
    OutboundFailureSummary {
        displayed,
        omitted: failures
            .len()
            .saturating_sub(MAX_DISPLAYED_OUTBOUND_FAILURES),
    }
}

pub(crate) fn print_outbound_failures(failures: &[rbittorrent::lifecycle::OutboundPeerFailure]) {
    if failures.is_empty() {
        return;
    }
    let summary = summarize_outbound_failures(failures);
    eprintln!("outbound peer failures: {} total", failures.len());
    for line in summary.displayed {
        eprintln!("{line}");
    }
    if summary.omitted > 0 {
        eprintln!("... {} additional peer failures omitted", summary.omitted);
    }
}

pub(crate) async fn run_v1_cli(
    source: String,
    download_directory: PathBuf,
    dht: DhtOptions,
    network: PeerNetworkOptions,
    shutdown: watch::Sender<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    let tracker_source_ips = network.tracker_source_ips.clone();
    let tracker = Arc::new(TrackerManager::new());
    let local_peer_id = create_peer_id();
    let cleanup =
        TrackerPreparationCleanup::for_source(&source, Arc::clone(&tracker), local_peer_id)?;
    let prepare_tracker = Arc::clone(&tracker);
    let mse_enabled = network.mse_enabled;
    let preparation = async move {
        let outcome = PreparationContext::new(prepare_tracker, local_peer_id)
            .with_dht_config(dht.into_runtime_config().await?)
            .with_tracker_source_ips(tracker_source_ips)
            .with_mse(mse_enabled)
            .prepare(source, download_directory)
            .await?;
        Ok::<_, Box<dyn std::error::Error>>(outcome.into_result()?)
    };
    let mut prepared = match run_until_shutdown(preparation, shutdown.subscribe()).await {
        None => {
            if let Some(cleanup) = &cleanup {
                cleanup.cleanup().await;
            }
            println!("stopped during preparation");
            return Ok(());
        }
        Some(Ok(prepared)) => prepared,
        Some(Err(error)) => {
            let error = error.to_string();
            if let Some(cleanup) = &cleanup {
                cleanup.cleanup().await;
            }
            return Err(std::io::Error::other(error).into());
        }
    };
    let setup = async {
        let private = {
            let shared = prepared.input.shared_state.lock().await;
            shared.file_manager.file().metainfo.private
        };
        let added = append_public_tracker_tier(
            &mut prepared.input.tracker_tiers,
            &network.public_trackers,
            private,
        );
        if added > 0 {
            tracing::info!(added, "public tracker fallback tier added");
            prepared.input.public_tracker_discovery = true;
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
        if network.super_seed_enabled {
            prepared
                .input
                .shared_state
                .lock()
                .await
                .enable_super_seed()?;
        }
        Ok::<_, Box<dyn std::error::Error>>(prepared)
    }
    .await;
    let prepared = match setup {
        Ok(prepared) => prepared,
        Err(error) => {
            let error = error.to_string();
            if let Some(cleanup) = &cleanup {
                cleanup.cleanup().await;
            }
            return Err(std::io::Error::other(error).into());
        }
    };
    let mapping = open_if_enabled(network.port_mapping, prepared.listener_address.port()).await;
    let result = run_with_mapping(mapping, run_prepared_torrent(prepared, shutdown)).await;
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            let error = error.to_string();
            if let Some(cleanup) = &cleanup {
                cleanup.cleanup().await;
            }
            return Err(std::io::Error::other(error).into());
        }
    };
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
    print_outbound_failures(&outbound_failures);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbittorrent::lifecycle::OutboundPeerFailure;
    use rbittorrent::tracker::registry::TrackerRegistry;
    use rbittorrent::tracker::response::PeerInfo;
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

    #[test]
    fn outbound_failure_summary_is_bounded() {
        let failures = (0..25)
            .map(|index| OutboundPeerFailure {
                peer: PeerInfo {
                    peer_id: None,
                    ip: format!("192.0.2.{index}"),
                    port: 6881,
                },
                error: format!("failure {index}"),
            })
            .collect::<Vec<_>>();

        let summary = summarize_outbound_failures(&failures);

        assert_eq!(summary.displayed.len(), MAX_DISPLAYED_OUTBOUND_FAILURES);
        assert_eq!(summary.omitted, 5);
        assert!(summary.displayed[0].contains("192.0.2.0:6881"));
    }

    #[tokio::test]
    async fn ctrl_c_after_started_announce_cleans_up_v1_preparation() {
        let directory = tempfile::tempdir().unwrap();
        let unavailable_peer = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let peer_address = unavailable_peer.local_addr().unwrap();
        let (tracker_url, started, requests, tracker_task) =
            spawn_tracker_for_cancelled_preparation(peer_address).await;
        let source = format!(
            "magnet:?xt=urn:btih:{}&tr={}",
            hex::encode([0x71; 20]),
            urlencoding::encode(&tracker_url)
        );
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
        let run = Box::pin(run_v1_cli(
            source,
            directory.path().join("download"),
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
