use std::path::PathBuf;
use std::time::Duration;

use rbittorrent::dht::compact::CompactNode6;
use rbittorrent::logging;
use rbittorrent::torrent_runner::{
    DhtRuntimeConfig, prepare_torrent_with_dht, run_prepared_torrent, run_torrent,
};
use tokio::net::UdpSocket;

#[derive(Debug, Eq, PartialEq)]
struct CliArguments {
    source: String,
    download_directory: PathBuf,
    dht_seeds6: Vec<CompactNode6>,
}

const USAGE: &str = "usage: rbittorrent <torrent-file|magnet-uri> <download-directory> [--dht-seed6 <40-hex-node-id>@[IPv6]:port]...";

fn parse_arguments(mut arguments: impl Iterator<Item = String>) -> Result<CliArguments, String> {
    let source = arguments.next().ok_or(USAGE)?;
    let download_directory = arguments.next().ok_or(USAGE)?;
    let mut dht_seeds6 = Vec::new();
    while let Some(flag) = arguments.next() {
        if flag != "--dht-seed6" {
            return Err(USAGE.to_owned());
        }
        let encoded = arguments.next().ok_or(USAGE)?;
        dht_seeds6.push(parse_dht_seed6(&encoded)?);
    }
    Ok(CliArguments {
        source,
        download_directory: download_directory.into(),
        dht_seeds6,
    })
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
    tokio::fs::create_dir_all(&download_directory).await?;
    let _log_guard = logging::init(&download_directory)?;
    if let Err(error) = run(source, download_directory, arguments.dht_seeds6).await {
        tracing::error!(%error, "download stopped with fatal error");
        return Err(error);
    }
    Ok(())
}

async fn run(
    source: String,
    download_directory: PathBuf,
    dht_seeds6: Vec<CompactNode6>,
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
    let result = if dht_seeds6.is_empty() {
        run_torrent(source, download_directory, shutdown).await?
    } else {
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        let prepared = prepare_torrent_with_dht(
            source,
            download_directory,
            Some(DhtRuntimeConfig {
                socket,
                seeds: Vec::new(),
                seeds6: dht_seeds6,
                query_timeout: Duration::from_secs(5),
            }),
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
}
