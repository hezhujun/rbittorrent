use std::path::PathBuf;

use rbittorrent::logging;
use rbittorrent::torrent_runner::run_torrent;

fn parse_arguments(
    mut arguments: impl Iterator<Item = String>,
) -> Result<(String, PathBuf), String> {
    let source = arguments
        .next()
        .ok_or("usage: rbittorrent <torrent-file|magnet-uri> <download-directory>")?;
    let download_directory = arguments
        .next()
        .ok_or("usage: rbittorrent <torrent-file|magnet-uri> <download-directory>")?;
    if arguments.next().is_some() {
        return Err(
            "usage: rbittorrent <torrent-file|magnet-uri> <download-directory>".to_string(),
        );
    }
    Ok((source, download_directory.into()))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (source, download_directory) = parse_arguments(std::env::args().skip(1))?;
    tokio::fs::create_dir_all(&download_directory).await?;
    let _log_guard = logging::init(&download_directory)?;
    if let Err(error) = run(source, download_directory).await {
        tracing::error!(%error, "download stopped with fatal error");
        return Err(error);
    }
    Ok(())
}

async fn run(
    source: String,
    download_directory: PathBuf,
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
    let result = run_torrent(source, download_directory, shutdown).await?;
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
    fn command_requires_exactly_torrent_and_download_directory() {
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
            ("test.torrent".to_string(), PathBuf::from("downloads"))
        );
        assert_eq!(
            parse_arguments(
                ["magnet:?xt=urn:btih:hash", "downloads"]
                    .map(str::to_string)
                    .into_iter()
            )
            .unwrap(),
            (
                "magnet:?xt=urn:btih:hash".to_string(),
                PathBuf::from("downloads")
            )
        );
    }
}
