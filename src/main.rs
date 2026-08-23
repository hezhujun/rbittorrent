use std::path::PathBuf;
use std::time::Duration;

use rbittorrent::dht::bootstrap::{DhtBootstrapHost, default_dht_bootstrap_hosts};
use rbittorrent::dht::compact::CompactNode6;
use rbittorrent::logging;
use rbittorrent::torrent_runner::{
    DhtRuntimeConfig, prepare_torrent_with_dht_and_tracker_sources, run_prepared_torrent,
    run_torrent_with_tracker_sources,
};
use tokio::net::UdpSocket;

#[derive(Debug, Eq, PartialEq)]
struct CliArguments {
    source: String,
    download_directory: PathBuf,
    dht_seeds6: Vec<CompactNode6>,
    dht_bootstrap_hosts: Vec<DhtBootstrapHost>,
    dht_bootstrap_enabled: bool,
    tracker_source_ips: Vec<std::net::IpAddr>,
}

const USAGE: &str = "usage: rbittorrent <torrent-file|magnet-uri> <download-directory> [--dht-bootstrap <host:port>]... [--no-dht-bootstrap] [--dht-seed6 <40-hex-node-id>@[IPv6]:port]... [--tracker-source <IP>]...";

fn parse_arguments(mut arguments: impl Iterator<Item = String>) -> Result<CliArguments, String> {
    let source = arguments.next().ok_or(USAGE)?;
    let download_directory = arguments.next().ok_or(USAGE)?;
    let mut dht_seeds6 = Vec::new();
    let mut dht_bootstrap_hosts = Vec::new();
    let mut dht_bootstrap_enabled = true;
    let mut tracker_source_ips = Vec::new();
    while let Some(flag) = arguments.next() {
        match flag.as_str() {
            "--no-dht-bootstrap" => dht_bootstrap_enabled = false,
            "--dht-bootstrap" => {
                dht_bootstrap_hosts.push(parse_dht_bootstrap_host(&arguments.next().ok_or(USAGE)?)?)
            }
            "--dht-seed6" => dht_seeds6.push(parse_dht_seed6(&arguments.next().ok_or(USAGE)?)?),
            "--tracker-source" => {
                tracker_source_ips.push(parse_tracker_source(&arguments.next().ok_or(USAGE)?)?)
            }
            _ => return Err(USAGE.to_owned()),
        }
    }
    if !dht_bootstrap_enabled && !dht_bootstrap_hosts.is_empty() {
        return Err("--no-dht-bootstrap cannot be combined with --dht-bootstrap".to_owned());
    }
    Ok(CliArguments {
        source,
        download_directory: download_directory.into(),
        dht_seeds6,
        dht_bootstrap_hosts,
        dht_bootstrap_enabled,
        tracker_source_ips,
    })
}

fn parse_dht_bootstrap_host(encoded: &str) -> Result<DhtBootstrapHost, String> {
    let (host, port) = encoded
        .rsplit_once(':')
        .ok_or_else(|| "DHT bootstrap endpoint must be host:port".to_owned())?;
    if host.contains(':') || host.starts_with('[') || host.ends_with(']') {
        return Err("DHT bootstrap endpoint currently supports only hostnames or IPv4".to_owned());
    }
    let port = port
        .parse::<u16>()
        .map_err(|_| "DHT bootstrap port must be a non-zero u16".to_owned())?;
    DhtBootstrapHost::new(host, port).map_err(str::to_owned)
}

fn parse_tracker_source(encoded: &str) -> Result<std::net::IpAddr, String> {
    let ip = encoded
        .parse::<std::net::IpAddr>()
        .map_err(|_| "tracker source must be an IPv4 or IPv6 address without a port".to_owned())?;
    let is_broadcast = matches!(ip, std::net::IpAddr::V4(ip) if ip.is_broadcast());
    if ip.is_unspecified() || ip.is_multicast() || is_broadcast {
        return Err("tracker source must be a specified unicast IP address".to_owned());
    }
    Ok(ip)
}

fn parse_dht_seed6(encoded: &str) -> Result<CompactNode6, String> {
    let (node_id, address) = encoded
        .split_once('@')
        .ok_or_else(|| "IPv6 DHT seed must be <40-hex-node-id>@[IPv6]:port".to_owned())?;
    let node_id = hex::decode(node_id)
        .map_err(|_| "IPv6 DHT seed node ID must be 40 hexadecimal digits".to_owned())?;
    let id: [u8; 20] = node_id
        .try_into()
        .map_err(|_| "IPv6 DHT seed node ID must be exactly 20 bytes".to_owned())?;
    let address = address
        .parse::<std::net::SocketAddrV6>()
        .map_err(|_| "IPv6 DHT seed address must be [IPv6]:port".to_owned())?;
    if address.port() == 0 {
        return Err("IPv6 DHT seed port must be non-zero".to_owned());
    }
    Ok(CompactNode6 { id, address })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = parse_arguments(std::env::args().skip(1))?;
    let source = arguments.source;
    let download_directory = arguments.download_directory;
    let tracker_source_ips = arguments.tracker_source_ips;
    let dht_bootstrap_hosts = if !arguments.dht_bootstrap_enabled {
        Vec::new()
    } else if arguments.dht_bootstrap_hosts.is_empty() {
        default_dht_bootstrap_hosts()
    } else {
        arguments.dht_bootstrap_hosts
    };
    tokio::fs::create_dir_all(&download_directory).await?;
    let _log_guard = logging::init(&download_directory)?;
    if let Err(error) = run(
        source,
        download_directory,
        arguments.dht_seeds6,
        dht_bootstrap_hosts,
        tracker_source_ips,
    )
    .await
    {
        tracing::error!(%error, "download stopped with fatal error");
        return Err(error);
    }
    Ok(())
}

async fn run(
    source: String,
    download_directory: PathBuf,
    dht_seeds6: Vec<CompactNode6>,
    dht_bootstrap_hosts: Vec<DhtBootstrapHost>,
    tracker_source_ips: Vec<std::net::IpAddr>,
) -> Result<(), Box<dyn std::error::Error>> {
    println!("source: {source}");
    println!("download directory: {}", download_directory.display());

    let (shutdown, _) = tokio::sync::watch::channel(false);
    let ctrl_c_shutdown = shutdown.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = ctrl_c_shutdown.send(true);
        }
    });

    println!("download started; press Ctrl-C to stop");
    let result = if dht_seeds6.is_empty() && dht_bootstrap_hosts.is_empty() {
        run_torrent_with_tracker_sources(source, download_directory, tracker_source_ips, shutdown)
            .await?
    } else {
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        let prepared = prepare_torrent_with_dht_and_tracker_sources(
            source,
            download_directory,
            Some(DhtRuntimeConfig {
                socket,
                seeds: Vec::new(),
                seeds6: dht_seeds6,
                bootstrap_hosts: dht_bootstrap_hosts,
                query_timeout: Duration::from_secs(5),
            }),
            tracker_source_ips,
        )
        .await?;
        run_prepared_torrent(prepared, shutdown).await?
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
    for failure in outbound_failures {
        eprintln!(
            "peer {}:{} failed: {}",
            failure.peer.ip, failure.peer.port, failure.error
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_requires_source_and_download_directory() {
        assert!(parse_arguments(["test.torrent".to_string()].into_iter()).is_err());
        assert!(
            parse_arguments(
                ["test.torrent", "downloads", "extra"]
                    .map(str::to_string)
                    .into_iter()
            )
            .is_err()
        );
        assert_eq!(
            parse_arguments(
                ["test.torrent", "downloads"]
                    .map(str::to_string)
                    .into_iter()
            )
            .unwrap(),
            CliArguments {
                source: "test.torrent".to_string(),
                download_directory: PathBuf::from("downloads"),
                dht_seeds6: Vec::new(),
                dht_bootstrap_hosts: Vec::new(),
                dht_bootstrap_enabled: true,
                tracker_source_ips: Vec::new(),
            }
        );
        assert_eq!(
            parse_arguments(
                ["magnet:?xt=urn:btih:hash", "downloads"]
                    .map(str::to_string)
                    .into_iter()
            )
            .unwrap(),
            CliArguments {
                source: "magnet:?xt=urn:btih:hash".to_string(),
                download_directory: PathBuf::from("downloads"),
                dht_seeds6: Vec::new(),
                dht_bootstrap_hosts: Vec::new(),
                dht_bootstrap_enabled: true,
                tracker_source_ips: Vec::new(),
            }
        );
    }

    #[test]
    fn command_parses_repeated_explicit_ipv6_dht_seeds() {
        let first = format!("{}@[::1]:6881", "01".repeat(20));
        let second = format!("{}@[2001:db8::2]:6882", "02".repeat(20));

        let parsed = parse_arguments(
            [
                "magnet:?xt=urn:btih:hash".to_owned(),
                "downloads".to_owned(),
                "--dht-seed6".to_owned(),
                first,
                "--dht-seed6".to_owned(),
                second,
            ]
            .into_iter(),
        )
        .unwrap();

        assert_eq!(parsed.dht_seeds6.len(), 2);
        assert_eq!(parsed.dht_seeds6[0].id, [1; 20]);
        assert_eq!(parsed.dht_seeds6[0].address.port(), 6881);
        assert_eq!(parsed.dht_seeds6[1].id, [2; 20]);
        assert_eq!(parsed.dht_seeds6[1].address.port(), 6882);
    }

    #[test]
    fn command_rejects_malformed_ipv6_dht_seeds() {
        for seed in [
            "missing-at-sign",
            "01@[::1]:6881",
            "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz@[::1]:6881",
            "0101010101010101010101010101010101010101@127.0.0.1:6881",
            "0101010101010101010101010101010101010101@[::1]:0",
        ] {
            assert!(parse_dht_seed6(seed).is_err(), "accepted {seed}");
        }
    }

    #[test]
    fn command_parses_bootstrap_overrides_and_explicit_disable() {
        let parsed = parse_arguments(
            [
                "magnet:?xt=urn:btih:hash",
                "downloads",
                "--dht-bootstrap",
                "router.example:6881",
                "--dht-bootstrap",
                "192.0.2.1:6882",
            ]
            .map(str::to_owned)
            .into_iter(),
        )
        .unwrap();
        assert!(parsed.dht_bootstrap_enabled);
        assert_eq!(
            parsed.dht_bootstrap_hosts,
            [
                DhtBootstrapHost::new("router.example", 6881).unwrap(),
                DhtBootstrapHost::new("192.0.2.1", 6882).unwrap(),
            ]
        );

        let disabled = parse_arguments(
            ["test.torrent", "downloads", "--no-dht-bootstrap"]
                .map(str::to_owned)
                .into_iter(),
        )
        .unwrap();
        assert!(!disabled.dht_bootstrap_enabled);
        assert!(disabled.dht_bootstrap_hosts.is_empty());
    }

    #[test]
    fn command_rejects_invalid_or_conflicting_bootstrap_options() {
        for endpoint in [
            "missing-port",
            ":6881",
            "router.example:0",
            "router.example:65536",
            "[2001:db8::1]:6881",
        ] {
            assert!(
                parse_dht_bootstrap_host(endpoint).is_err(),
                "accepted {endpoint}"
            );
        }
        assert!(
            parse_arguments(
                [
                    "test.torrent",
                    "downloads",
                    "--no-dht-bootstrap",
                    "--dht-bootstrap",
                    "router.example:6881",
                ]
                .map(str::to_owned)
                .into_iter(),
            )
            .is_err()
        );
    }

    #[test]
    fn command_parses_repeated_tracker_sources_alongside_dht_seed() {
        let seed = format!("{}@[::1]:6881", "01".repeat(20));
        let parsed = parse_arguments(
            [
                "magnet:?xt=urn:btih:hash".to_owned(),
                "downloads".to_owned(),
                "--tracker-source".to_owned(),
                "192.0.2.10".to_owned(),
                "--dht-seed6".to_owned(),
                seed,
                "--tracker-source".to_owned(),
                "2001:db8::10".to_owned(),
            ]
            .into_iter(),
        )
        .unwrap();

        assert_eq!(parsed.dht_seeds6.len(), 1);
        assert_eq!(
            parsed.tracker_source_ips,
            vec![
                "192.0.2.10".parse::<std::net::IpAddr>().unwrap(),
                "2001:db8::10".parse::<std::net::IpAddr>().unwrap(),
            ]
        );
    }

    #[test]
    fn command_rejects_invalid_tracker_sources() {
        for source in [
            "tracker.example",
            "127.0.0.1:6881",
            "0.0.0.0",
            "::",
            "224.0.0.1",
            "ff02::1",
            "255.255.255.255",
        ] {
            assert!(parse_tracker_source(source).is_err(), "accepted {source}");
        }
    }
}
