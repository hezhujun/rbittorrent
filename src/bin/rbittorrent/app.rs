use rbittorrent::dht::bootstrap::{DhtBootstrapHost, default_dht_bootstrap_hosts};
use rbittorrent::logging;
use rbittorrent::torrent_runner::{redact_source_error_text, redact_source_for_log};
use rbittorrent::tracker::public_list::{
    ReqwestPublicTrackerListClient, download_public_tracker_list,
};
use rbittorrent::tracker::registry::TrackerRegistry;

use crate::cli::CliArguments;
use crate::dht_options::DhtOptions;
use crate::peer_network::PeerNetworkOptions;
use crate::port_mapping::PortMappingOptions;
use crate::source::{CliSource, classify};
use crate::v1_cli::run_v1_cli;
use crate::v2_cli::run_v2_cli;

pub(crate) async fn run_until_shutdown<F>(
    future: F,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Option<F::Output>
where
    F: std::future::Future,
{
    if *shutdown.borrow() {
        return None;
    }
    tokio::select! {
        biased;
        () = async {
            loop {
                if *shutdown.borrow() {
                    return;
                }
                if shutdown.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        } => None,
        result = future => Some(result),
    }
}

pub(crate) async fn run(arguments: CliArguments) -> Result<(), Box<dyn std::error::Error>> {
    tokio::fs::create_dir_all(&arguments.download_directory).await?;
    let _log_guard = logging::init(&arguments.download_directory)?;
    let tracker_registry = std::sync::Arc::new(TrackerRegistry::new(
        arguments
            .download_directory
            .join(".rbittorrent/trackers.json"),
    ));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs());
    let mut public_trackers = match tracker_registry.load_available(now).await {
        Ok(saved) => saved.into_iter().map(|tracker| tracker.url).collect(),
        Err(error) => {
            tracing::warn!(%error, "saved tracker registry could not be loaded; starting empty");
            Vec::new()
        }
    };
    let external_trackers = match arguments.public_tracker_list.as_deref() {
        Some(source) => match download_public_tracker_list(
            &ReqwestPublicTrackerListClient::default(),
            source,
            std::time::Duration::from_secs(15),
        )
        .await
        {
            Ok(trackers) => {
                tracing::info!(
                    source = %redact_source_for_log(source),
                    trackers = trackers.len(),
                    "public tracker list loaded"
                );
                trackers
            }
            Err(error) => {
                let error = redact_source_error_text(&error.to_string(), source);
                tracing::warn!(source = %redact_source_for_log(source), %error, "public tracker list unavailable; continuing without it");
                Vec::new()
            }
        },
        None => Vec::new(),
    };
    public_trackers.extend(external_trackers);
    let source = arguments.source;
    let result = run_download(
        source.clone(),
        arguments.download_directory,
        DhtOptions {
            seeds6: arguments.dht_seeds6,
            bootstrap_hosts: resolve_bootstrap_hosts(
                arguments.dht_bootstrap_enabled,
                arguments.dht_bootstrap_hosts,
            ),
        },
        PeerNetworkOptions {
            tracker_source_ips: arguments.tracker_source_ips,
            public_trackers,
            tracker_registry,
            local_tracker_discovery: arguments.local_tracker_discovery,
            port_mapping: PortMappingOptions {
                upnp_enabled: arguments.upnp_enabled,
                nat_pmp_enabled: arguments.nat_pmp_enabled,
                pcp_enabled: arguments.pcp_enabled,
            },
            mse_enabled: arguments.mse_enabled,
            super_seed_enabled: arguments.super_seed_enabled,
        },
    )
    .await;
    if let Err(error) = &result {
        let error = redact_source_error_text(&error.to_string(), &source);
        tracing::error!(%error, "download stopped with fatal error");
    }
    result
}

fn resolve_bootstrap_hosts(
    enabled: bool,
    explicit: Vec<DhtBootstrapHost>,
) -> Vec<DhtBootstrapHost> {
    if !enabled {
        Vec::new()
    } else if explicit.is_empty() {
        default_dht_bootstrap_hosts()
    } else {
        explicit
    }
}

async fn run_download(
    source: String,
    download_directory: std::path::PathBuf,
    dht: DhtOptions,
    network: PeerNetworkOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    println!("source: {}", redact_source_for_log(&source));
    println!("download directory: {}", download_directory.display());

    let (shutdown, _) = tokio::sync::watch::channel(false);
    let ctrl_c_shutdown = shutdown.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = ctrl_c_shutdown.send(true);
        }
    });

    println!("download started; press Ctrl-C to stop");
    let Some(source_kind) = run_until_shutdown(classify(&source), shutdown.subscribe()).await
    else {
        println!("stopped during source inspection");
        return Ok(());
    };
    let source_kind = source_kind?;
    if let CliSource::V2Torrent | CliSource::V2Magnet(_) = &source_kind {
        let v2_magnet = match &source_kind {
            CliSource::V2Magnet(magnet) => Some(magnet),
            CliSource::V2Torrent => None,
            CliSource::V1Compatible => unreachable!(),
        };
        return run_v2_cli(
            &source,
            v2_magnet,
            &download_directory,
            dht,
            network,
            shutdown,
        )
        .await;
    }
    run_v1_cli(source, download_directory, dht, network, shutdown).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_resolution_preserves_disable_default_and_explicit_semantics() {
        let explicit = DhtBootstrapHost::new("router.example", 6881).unwrap();

        assert!(resolve_bootstrap_hosts(false, Vec::new()).is_empty());
        assert_eq!(
            resolve_bootstrap_hosts(true, vec![explicit.clone()]),
            vec![explicit]
        );
        assert_eq!(
            resolve_bootstrap_hosts(true, Vec::new()),
            default_dht_bootstrap_hosts()
        );
    }

    #[tokio::test]
    async fn preparation_wait_is_cancelled_by_shutdown() {
        let (shutdown, receiver) = tokio::sync::watch::channel(false);
        shutdown.send(true).unwrap();

        let result = run_until_shutdown(std::future::pending::<()>(), receiver).await;

        assert_eq!(result, None);
    }
}
