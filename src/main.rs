use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use once_cell::sync::OnceCell;
use rbittorrent::bencode::BencodeValue;
use rbittorrent::bittorrent_value::BittorrentValue;
use rbittorrent::file_manager::{FileDownloadStatus, FileItem, FileManager};
use rbittorrent::lifecycle::{run_bep03_lifecycle, run_static_peer_lifecycle};
use rbittorrent::logging;
use rbittorrent::magnet::MagnetLink;
use rbittorrent::magnet_bootstrap::bootstrap_magnet;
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

fn total_size(metainfo: &Metainfo) -> u64 {
    match &metainfo.info.file_info {
        MetainfoFile::File(file) => file.length,
        MetainfoFile::Directory(directory) => directory.files.iter().map(|file| file.length).sum(),
    }
}

fn create_file_item(
    torrent_path: Option<&std::path::Path>,
    download_directory: &std::path::Path,
    metainfo: Metainfo,
    info_hash: [u8; 20],
    selected_pieces: Vec<bool>,
) -> FileItem {
    let total_size = total_size(&metainfo);
    let piece_count = metainfo.info.pieces.len();
    let mut file = FileItem {
        id: hex::encode(info_hash),
        metainfo,
        metainfo_file_path: torrent_path.map(|path| path.to_string_lossy().into_owned()),
        dir_path: Some(download_directory.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size,
        downloaded: 0,
        uploaded: 0,
        left: total_size,
        selected_pieces,
        finished_pieces: vec![false; piece_count],
        verified_pieces: vec![false; piece_count],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    };
    file.refresh_selection_progress();
    file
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
    tracing::info!(
        source = %source,
        download_directory = %download_directory.display(),
        "download starting"
    );
    let listener = bind_peer_listener("0.0.0.0".parse()?, &[6881, 6882, 6883, 0]).await?;
    let local_peer_id = create_peer_id();
    let tracker = TrackerManager::new();
    let mut file_manager = FileManager::new(
        download_directory
            .join(".rbittorrent/files.json")
            .to_string_lossy()
            .into_owned(),
    );
    file_manager.load_data().await?;
    let (
        metainfo,
        info_hash,
        verified_metadata,
        torrent_path,
        mut tracker_tiers,
        mut started_trackers,
        bootstrap_response,
        static_peers,
        selected_pieces,
    ) = if source.starts_with("magnet:") {
        let magnet = MagnetLink::parse(&source)?;
        let bootstrap = bootstrap_magnet(
            &magnet,
            &tracker,
            &file_manager,
            local_peer_id,
            listener.local_addr()?.port(),
            MAX_MESSAGE_LENGTH,
            Duration::from_secs(15),
            Duration::from_secs(10),
            Duration::from_secs(60),
        )
        .await?;
        let selected_pieces = magnet.selected_piece_mask(&bootstrap.metainfo.info)?;
        let (tracker_tiers, started_trackers, response, static_peers) =
            match bootstrap.tracker_announce {
                Some(announce) => (
                    announce.tracker_tiers,
                    announce.started_trackers,
                    Some(announce.response),
                    Vec::new(),
                ),
                None => (
                    Vec::new(),
                    std::collections::HashSet::new(),
                    None,
                    bootstrap.peer_candidates,
                ),
            };
        (
            bootstrap.metainfo,
            magnet.info_hash,
            Some(bootstrap.raw_info),
            None,
            tracker_tiers,
            started_trackers,
            response,
            static_peers,
            selected_pieces,
        )
    } else {
        let torrent_path = PathBuf::from(&source);
        let encoded = tokio::fs::read(&torrent_path).await?;
        let info_hash = Metainfo::calculate_info_hash(&encoded)?;
        let (info_start, info_end) = BencodeValue::location_value(&encoded, b"info")?;
        let verified_metadata = encoded[info_start..info_end].to_vec();
        let metainfo =
            Metainfo::try_from(BittorrentValue::try_from(BencodeValue::decode(&encoded)?)?)?;
        let tracker_tiers = metainfo.tracker_tiers();
        let selected_pieces = vec![true; metainfo.info.pieces.len()];
        (
            metainfo,
            info_hash,
            Some(verified_metadata),
            Some(torrent_path),
            tracker_tiers,
            std::collections::HashSet::new(),
            None,
            Vec::new(),
            selected_pieces,
        )
    };
    let file = create_file_item(
        torrent_path.as_deref(),
        &download_directory,
        metainfo,
        info_hash,
        selected_pieces,
    );
    let file_id = file.id.clone();
    file_manager.add_file(file).await?;
    let file = file_manager
        .files
        .remove(&file_id)
        .ok_or("file manager did not retain the download task")?;
    let file_manager = std::sync::Arc::new(file_manager);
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

    println!("source: {source}");
    println!("download directory: {}", download_directory.display());
    println!("info hash: {}", hex::encode(info_hash));
    println!("peer listener: {}", listener.local_addr()?);
    tracing::info!(
        info_hash = %hex::encode(info_hash),
        peer_listener = %listener.local_addr()?,
        "torrent initialized"
    );

    let initial_response = match (bootstrap_response, static_peers.is_empty()) {
        (Some(response), _) => Some(response),
        (None, true) => {
            let (tracker_url, response) = tracker
                .request_tiers(&mut tracker_tiers, &tracker_request, &mut started_trackers)
                .await?;
            tracing::info!(tracker = %tracker_url, "selected tracker for initial announce");
            Some(response)
        }
        (None, false) => None,
    };
    if let Some(TrackerResponse::Success(success)) = &initial_response {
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
    let (peer_service, outbound_failures) = match initial_response {
        Some(initial_response) => {
            let result = run_bep03_lifecycle(
                std::sync::Arc::clone(&file_manager),
                &tracker,
                &TokioTrackerSleeper,
                tracker_tiers,
                started_trackers,
                &tracker_request,
                initial_response,
                &listener,
                info_hash,
                local_peer_id,
                verified_metadata,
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
            (result.peer_service, result.outbound_failures)
        }
        None => {
            let result = run_static_peer_lifecycle(
                std::sync::Arc::clone(&file_manager),
                static_peers,
                &listener,
                info_hash,
                local_peer_id,
                verified_metadata,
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
            (result.peer_service, result.outbound_failures)
        }
    };

    let file = &peer_service.shared.lock().await.file;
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
            Some(std::path::Path::new("file.torrent")),
            std::path::Path::new("downloads"),
            metainfo,
            [3; 20],
            vec![true, true],
        );

        assert_eq!(file.total_size, 7);
        assert_eq!(file.left, 7);
        assert_eq!(file.selected_pieces, vec![true, true]);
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
