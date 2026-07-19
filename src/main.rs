use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use once_cell::sync::OnceCell;
use rbittorrent::bencode::BencodeValue;
use rbittorrent::bittorrent_value::BittorrentValue;
use rbittorrent::file_manager::{FileDownloadStatus, FileItem};
use rbittorrent::lifecycle::run_bep03_lifecycle;
use rbittorrent::logging;
use rbittorrent::metainfo::{Metainfo, MetainfoFile};
use rbittorrent::peer::session::bind_peer_listener;
use rbittorrent::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use rbittorrent::tracker::response::TrackerResponse;
use rbittorrent::tracker::tracker_manager::{TokioTrackerSleeper, TrackerManager};
use sha1::{Digest, Sha1};

const MAX_MESSAGE_LENGTH: usize = 1024 * 1024;
const MAX_INBOUND_SESSIONS: usize = 20;
const MAX_OUTBOUND_SESSIONS: usize = 40;

fn parse_arguments(
    mut arguments: impl Iterator<Item = String>,
) -> Result<(PathBuf, PathBuf), String> {
    let torrent_path = arguments
        .next()
        .ok_or("usage: rbittorrent <torrent-file> <download-directory>")?;
    let download_directory = arguments
        .next()
        .ok_or("usage: rbittorrent <torrent-file> <download-directory>")?;
    if arguments.next().is_some() {
        return Err("usage: rbittorrent <torrent-file> <download-directory>".to_string());
    }
    Ok((torrent_path.into(), download_directory.into()))
}

fn total_size(metainfo: &Metainfo) -> u64 {
    match &metainfo.info.file_info {
        MetainfoFile::File(file) => file.length,
        MetainfoFile::Directory(directory) => directory.files.iter().map(|file| file.length).sum(),
    }
}

fn create_file_item(
    torrent_path: &std::path::Path,
    download_directory: &std::path::Path,
    metainfo: Metainfo,
    info_hash: [u8; 20],
) -> FileItem {
    let total_size = total_size(&metainfo);
    let piece_count = metainfo.info.pieces.len();
    FileItem {
        id: hex::encode(info_hash),
        metainfo,
        metainfo_file_path: Some(torrent_path.to_string_lossy().into_owned()),
        dir_path: Some(download_directory.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size,
        downloaded: 0,
        uploaded: 0,
        left: total_size,
        finished_pieces: vec![false; piece_count],
        verified_pieces: vec![false; piece_count],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    }
}

fn create_peer_id() -> [u8; 20] {
    let seed = format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let digest = Sha1::digest(seed.as_bytes());
    let random_suffix = hex::encode(digest);
    let mut peer_id = [0; 20];
    peer_id[..8].copy_from_slice(b"-RB0001-");
    peer_id[8..].copy_from_slice(&random_suffix.as_bytes()[..12]);
    peer_id
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (torrent_path, download_directory) = parse_arguments(std::env::args().skip(1))?;
    tokio::fs::create_dir_all(&download_directory).await?;
    let _log_guard = logging::init(&download_directory)?;
    if let Err(error) = run(torrent_path, download_directory).await {
        tracing::error!(%error, "download stopped with fatal error");
        return Err(error);
    }
    Ok(())
}

async fn run(
    torrent_path: PathBuf,
    download_directory: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    tracing::info!(
        torrent = %torrent_path.display(),
        download_directory = %download_directory.display(),
        "download starting"
    );
    let encoded = tokio::fs::read(&torrent_path).await?;
    let info_hash = Metainfo::calculate_info_hash(&encoded)?;
    let metainfo = Metainfo::try_from(BittorrentValue::try_from(BencodeValue::decode(&encoded)?)?)?;
    let mut tracker_tiers = metainfo.tracker_tiers();
    let file = create_file_item(&torrent_path, &download_directory, metainfo, info_hash);

    let listener = bind_peer_listener("0.0.0.0".parse()?, &[6881, 6882, 6883, 0]).await?;
    let local_peer_id = create_peer_id();
    let mut tracker_request = TrackerRequestParam {
        info_hash,
        peer_id: local_peer_id,
        ip: None,
        port: 0,
        uploaded: 0,
        downloaded: 0,
        left: file.left,
        event: Some(TrackerAnnouncementEvent::Started),
    };
    tracker_request.set_port_from_listener(&listener)?;

    println!("torrent: {}", torrent_path.display());
    println!("download directory: {}", download_directory.display());
    println!("info hash: {}", hex::encode(info_hash));
    println!("peer listener: {}", listener.local_addr()?);
    tracing::info!(
        info_hash = %hex::encode(info_hash),
        peer_listener = %listener.local_addr()?,
        "torrent initialized"
    );

    let tracker = TrackerManager::new();
    let mut started_trackers = std::collections::HashSet::new();
    let (tracker_url, initial_response) = tracker
        .request_tiers(&mut tracker_tiers, &tracker_request, &mut started_trackers)
        .await?;
    tracing::info!(tracker = %tracker_url, "selected tracker for initial announce");
    if let TrackerResponse::Success(success) = &initial_response {
        tracing::info!(
            interval = success.interval,
            peers = success.peers.len(),
            "initial tracker announce succeeded"
        );
    }

    let (shutdown, _) = tokio::sync::watch::channel(false);
    let ctrl_c_shutdown = shutdown.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = ctrl_c_shutdown.send(true);
        }
    });

    println!("download started; press Ctrl-C to stop");
    let result = run_bep03_lifecycle(
        &tracker,
        &TokioTrackerSleeper,
        tracker_tiers,
        started_trackers,
        &tracker_request,
        initial_response,
        &listener,
        info_hash,
        local_peer_id,
        file,
        MAX_MESSAGE_LENGTH,
        Duration::from_secs(15),
        Duration::from_secs(60),
        MAX_INBOUND_SESSIONS,
        MAX_OUTBOUND_SESSIONS,
        Duration::from_secs(10),
        shutdown,
    )
    .await?;

    let file = &result.peer_service.shared.lock().await.file;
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
    for failure in result.outbound_failures {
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
    use rbittorrent::metainfo::{MetainfoContent, MetainfoFileInfo};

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
            (PathBuf::from("test.torrent"), PathBuf::from("downloads"))
        );
    }

    #[test]
    fn file_item_starts_with_all_pieces_unfinished() {
        let metainfo = Metainfo {
            announce: "http://tracker.example/announce".to_string(),
            announce_list: None,
            info: MetainfoContent {
                name: "file.bin".to_string(),
                piece_length: 4,
                pieces: vec![[1; 20], [2; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo { length: 7 }),
            },
        };

        let file = create_file_item(
            std::path::Path::new("file.torrent"),
            std::path::Path::new("downloads"),
            metainfo,
            [3; 20],
        );

        assert_eq!(file.total_size, 7);
        assert_eq!(file.left, 7);
        assert_eq!(file.finished_pieces, vec![false, false]);
        assert_eq!(file.verified_pieces, vec![false, false]);
    }

    #[test]
    fn generated_peer_id_is_twenty_printable_ascii_bytes() {
        let peer_id = create_peer_id();

        assert_eq!(&peer_id[..8], b"-RB0001-");
        assert!(peer_id.iter().all(u8::is_ascii_graphic));
        assert!(peer_id[8..].iter().all(u8::is_ascii_hexdigit));
    }
}
