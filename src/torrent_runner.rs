use std::collections::HashSet;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use once_cell::sync::OnceCell;
use sha1::{Digest, Sha1};
use tokio::net::TcpListener;

use crate::bencode::BencodeValue;
use crate::bittorrent_value::BittorrentValue;
use crate::file_manager::{FileDownloadStatus, FileItem, FileManager, RuntimeDataManager};
use crate::lifecycle::{OutboundPeerFailure, run_bep03_lifecycle, run_static_peer_lifecycle};
use crate::magnet::MagnetLink;
use crate::magnet_bootstrap::bootstrap_magnet;
use crate::metainfo::{Metainfo, MetainfoFile};
use crate::peer::session::PeerServiceResult;
use crate::peer::session::{SharedDownloadState, bind_peer_listener};
use crate::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use crate::tracker::response::{PeerInfo, TrackerResponse};
use crate::tracker::tracker_manager::{TokioTrackerSleeper, TrackerManager};

pub struct TorrentTaskInput {
    pub runtime_data_manager: Arc<RuntimeDataManager>,
    pub tracker: TrackerManager,
    pub tracker_tiers: Vec<Vec<String>>,
    pub started_trackers: HashSet<String>,
    pub bootstrap_response: Option<TrackerResponse>,
    pub static_peers: Vec<PeerInfo>,
    pub listener: TcpListener,
    pub info_hash: [u8; 20],
    pub local_peer_id: [u8; 20],
    pub verified_metadata: Option<Vec<u8>>,
    pub shared_state: Arc<tokio::sync::Mutex<SharedDownloadState>>,
}

pub struct TorrentTaskResult {
    pub info_hash: [u8; 20],
    pub listener_address: std::net::SocketAddr,
    pub peer_service: PeerServiceResult,
    pub outbound_failures: Vec<OutboundPeerFailure>,
}

pub struct PreparedTorrent {
    pub input: TorrentTaskInput,
    pub listener_address: std::net::SocketAddr,
}

pub async fn run_torrent(
    source: String,
    download_directory: PathBuf,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<TorrentTaskResult, Box<dyn Error>> {
    let prepared = prepare_torrent(source, download_directory).await?;
    run_prepared_torrent(prepared, shutdown).await
}

pub async fn prepare_torrent(
    source: String,
    download_directory: PathBuf,
) -> Result<PreparedTorrent, Box<dyn Error>> {
    tracing::info!(
        source = %source,
        download_directory = %download_directory.display(),
        "download starting"
    );
    tokio::fs::create_dir_all(&download_directory).await?;
    let listener = bind_peer_listener("0.0.0.0".parse()?, &[6881, 6882, 6883, 0]).await?;
    let listener_address = listener.local_addr()?;
    let local_peer_id = create_peer_id();
    let tracker = TrackerManager::new();
    let mut runtime_data_manager = RuntimeDataManager::new(
        download_directory
            .join(".rbittorrent/files.json")
            .to_string_lossy()
            .into_owned(),
    );
    runtime_data_manager.load_data().await?;

    let (
        metainfo,
        info_hash,
        verified_metadata,
        torrent_path,
        tracker_tiers,
        started_trackers,
        bootstrap_response,
        static_peers,
        selected_pieces,
    ) = if source.starts_with("magnet:") {
        let magnet = MagnetLink::parse(&source)?;
        let bootstrap = bootstrap_magnet(
            &magnet,
            &tracker,
            &runtime_data_manager,
            local_peer_id,
            listener_address.port(),
            1024 * 1024,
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
                None => (Vec::new(), HashSet::new(), None, bootstrap.peer_candidates),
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
            HashSet::new(),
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
    runtime_data_manager.add_file(file).await?;
    let file = runtime_data_manager
        .files
        .remove(&file_id)
        .ok_or("runtime data manager did not retain the download task")?;
    let shared_state = Arc::new(tokio::sync::Mutex::new(
        SharedDownloadState::from_file_manager(FileManager::new(file)),
    ));
    let runtime_data_manager = Arc::new(runtime_data_manager);

    tracing::info!(
        info_hash = %hex::encode(info_hash),
        peer_listener = %listener_address,
        "torrent initialized"
    );
    Ok(PreparedTorrent {
        input: TorrentTaskInput {
            runtime_data_manager,
            tracker,
            tracker_tiers,
            started_trackers,
            bootstrap_response,
            static_peers,
            listener,
            info_hash,
            local_peer_id,
            verified_metadata,
            shared_state,
        },
        listener_address,
    })
}

pub async fn run_prepared_torrent(
    prepared: PreparedTorrent,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<TorrentTaskResult, Box<dyn Error>> {
    let listener_address = prepared.listener_address;
    let mut result = run_torrent_task(prepared.input, shutdown).await?;
    result.listener_address = listener_address;
    Ok(result)
}

pub async fn run_torrent_task(
    mut input: TorrentTaskInput,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<TorrentTaskResult, Box<dyn Error>> {
    let file = input.shared_state.lock().await.file_manager.file().clone();
    let mut tracker_request = TrackerRequestParam {
        info_hash: input.info_hash,
        peer_id: input.local_peer_id,
        ip: None,
        port: 0,
        uploaded: 0,
        downloaded: 0,
        left: file.left,
        event: Some(TrackerAnnouncementEvent::Started),
    };
    tracker_request.set_port_from_listener(&input.listener)?;

    let initial_response = match (input.bootstrap_response, input.static_peers.is_empty()) {
        (Some(response), _) => Some(response),
        (None, true) => {
            let (tracker_url, response) = input
                .tracker
                .request_tiers(
                    &mut input.tracker_tiers,
                    &tracker_request,
                    &mut input.started_trackers,
                )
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

    let (peer_service, outbound_failures) = match initial_response {
        Some(initial_response) => {
            let result = run_bep03_lifecycle(
                input.runtime_data_manager,
                &input.tracker,
                &TokioTrackerSleeper,
                input.tracker_tiers,
                input.started_trackers,
                &tracker_request,
                initial_response,
                &input.listener,
                input.info_hash,
                input.local_peer_id,
                input.verified_metadata,
                file,
                Some(Arc::clone(&input.shared_state)),
                1024 * 1024,
                Duration::from_secs(15),
                Duration::from_secs(60),
                20,
                40,
                Duration::from_secs(10),
                shutdown,
            )
            .await?;
            (result.peer_service, result.outbound_failures)
        }
        None => {
            let result = run_static_peer_lifecycle(
                input.runtime_data_manager,
                input.static_peers,
                &input.listener,
                input.info_hash,
                input.local_peer_id,
                input.verified_metadata,
                file,
                Some(Arc::clone(&input.shared_state)),
                1024 * 1024,
                Duration::from_secs(15),
                Duration::from_secs(60),
                20,
                40,
                Duration::from_secs(10),
                shutdown,
            )
            .await?;
            (result.peer_service, result.outbound_failures)
        }
    };

    Ok(TorrentTaskResult {
        info_hash: input.info_hash,
        listener_address: input.listener.local_addr()?,
        peer_service,
        outbound_failures,
    })
}

fn total_size(metainfo: &Metainfo) -> u64 {
    match &metainfo.info.file_info {
        MetainfoFile::File(file) => file.length,
        MetainfoFile::Directory(directory) => directory.files.iter().map(|file| file.length).sum(),
    }
}

fn create_file_item(
    torrent_path: Option<&Path>,
    download_directory: &Path,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::{MetainfoContent, MetainfoFileInfo};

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
            Some(Path::new("file.torrent")),
            Path::new("downloads"),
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
