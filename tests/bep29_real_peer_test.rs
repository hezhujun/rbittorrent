use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use once_cell::sync::OnceCell;
use rbittorrent::bencode::BencodeValue;
use rbittorrent::bittorrent_value::BittorrentValue;
use rbittorrent::file_manager::{FileDownloadStatus, FileItem};
use rbittorrent::magnet::MagnetLink;
use rbittorrent::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
use rbittorrent::peer::handshake::Handshake;
use rbittorrent::peer::session::{PeerSession, establish_outbound_peer_session_with_policy};
use rbittorrent::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use rbittorrent::tracker::response::TrackerResponse;
use rbittorrent::tracker::tracker_manager::TrackerManager;
use rbittorrent::utp::{
    UtpListenerHandle, UtpStream, connect_stream_via_listener, spawn_utp_listener,
};
use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};

const LOCAL_PEER_ID: [u8; 20] = *b"-RB0001-WEBTORRENT01";
const UTP_RECEIVE_WINDOW: u32 = 1024 * 1024;
const MAX_PEER_MESSAGE_LENGTH: usize = 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(4);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const MESSAGE_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_TRACKER_PEERS_TO_TRY: usize = 40;

fn required_path(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("{name} must be set"))
}

fn configured_peer() -> Option<SocketAddr> {
    std::env::var("BEP29_REAL_PEER").ok().map(|peer| {
        peer.parse()
            .expect("BEP29_REAL_PEER must be an IP socket address")
    })
}

async fn load_real_metainfo() -> (PathBuf, Metainfo, [u8; 20]) {
    if let Some(torrent_path) = std::env::var_os("BEP29_REAL_TORRENT").map(PathBuf::from) {
        let torrent_bytes = tokio::fs::read(&torrent_path)
            .await
            .expect("read real torrent");
        let info_hash =
            Metainfo::calculate_info_hash(&torrent_bytes).expect("calculate raw info hash");
        let metainfo = Metainfo::try_from(BittorrentValue::from(
            BencodeValue::decode(&torrent_bytes).expect("decode real torrent"),
        ))
        .expect("parse real torrent metainfo");
        return (torrent_path, metainfo, info_hash);
    }

    let magnet_path = required_path("BEP29_REAL_MAGNET_FILE");
    let metadata_path = required_path("BEP29_REAL_METADATA");
    let magnet_uri = tokio::fs::read_to_string(&magnet_path)
        .await
        .expect("read real magnet file");
    let magnet = MagnetLink::parse(magnet_uri.trim()).expect("parse real magnet URI");
    let raw_info = tokio::fs::read(&metadata_path)
        .await
        .expect("read cached raw info metadata");
    let metainfo = magnet
        .metainfo_from_metadata(&raw_info)
        .expect("metadata must match magnet info hash");
    (magnet_path, metainfo, magnet.info_hash)
}

fn total_length(metainfo: &Metainfo) -> u64 {
    match &metainfo.info.file_info {
        MetainfoFile::File(file) => file.length,
        MetainfoFile::Directory(directory) => directory.files.iter().map(|file| file.length).sum(),
    }
}

fn download_file(metainfo: Metainfo, torrent_path: &Path, output: &Path) -> FileItem {
    let total_size = total_length(&metainfo);
    let piece_count = metainfo.info.pieces.len();
    FileItem {
        id: "bep29-real-utp-peer".to_string(),
        metainfo,
        metainfo_file_path: Some(torrent_path.to_string_lossy().into_owned()),
        dir_path: Some(output.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size,
        downloaded: 0,
        uploaded: 0,
        left: total_size,
        selected_pieces: vec![true; piece_count],
        finished_pieces: vec![false; piece_count],
        verified_pieces: vec![false; piece_count],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    }
}

async fn restore_verified_single_file(
    file: &mut FileItem,
) -> Result<u64, Box<dyn std::error::Error>> {
    let MetainfoFile::File(_) = &file.metainfo.info.file_info else {
        return Err("real uTP resume currently requires a single-file torrent".into());
    };
    let path = file
        .get_file_absolute_path(0)
        .ok_or("single-file torrent output path is missing")?;
    let mut existing = match tokio::fs::File::open(&path).await {
        Ok(existing) => existing,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let existing_length = existing.metadata().await?.len();
    if existing_length > file.total_size {
        return Err(format!(
            "existing download is larger than the torrent: {} > {}",
            existing_length, file.total_size
        )
        .into());
    }

    let piece_length =
        usize::try_from(file.metainfo.info.piece_length).map_err(|_| "invalid piece length")?;
    let mut piece = vec![0_u8; piece_length];
    let mut verified_bytes = 0_u64;
    let mut offset = 0_u64;
    for (piece_index, expected_hash) in file.metainfo.info.pieces.iter().enumerate() {
        let length = usize::try_from((file.total_size - offset).min(u64::try_from(piece_length)?))?;
        if offset + u64::try_from(length)? > existing_length {
            break;
        }
        existing.read_exact(&mut piece[..length]).await?;
        let actual_hash: [u8; 20] = Sha1::digest(&piece[..length]).into();
        if actual_hash == *expected_hash {
            file.finished_pieces[piece_index] = true;
            file.verified_pieces[piece_index] = true;
            verified_bytes = verified_bytes
                .checked_add(u64::try_from(length)?)
                .ok_or("verified byte count overflow")?;
        }
        offset = offset
            .checked_add(u64::try_from(length)?)
            .ok_or("piece offset overflow")?;
    }

    if existing_length != 0 && verified_bytes == 0 {
        return Err("existing target contains no hash-verified torrent pieces".into());
    }
    file.downloaded = verified_bytes;
    file.left = file
        .total_size
        .checked_sub(verified_bytes)
        .ok_or("verified bytes exceed torrent length")?;
    file.status = if file.left == 0 {
        FileDownloadStatus::Completed
    } else if verified_bytes == 0 {
        FileDownloadStatus::Init
    } else {
        FileDownloadStatus::Downloading
    };
    Ok(verified_bytes)
}

async fn connect_utp_candidates(
    socket: Arc<UdpSocket>,
    listener: &UtpListenerHandle,
    candidates: &[SocketAddr],
    info_hash: [u8; 20],
    local_verified_pieces: &[bool],
) -> Option<(SocketAddr, Handshake, PeerSession<UtpStream>)> {
    for (index, remote) in candidates.iter().copied().enumerate() {
        eprintln!("trying uTP candidate {}: {remote}", index + 1);
        let stream = match tokio::time::timeout(
            CONNECT_TIMEOUT,
            connect_stream_via_listener(
                Arc::clone(&socket),
                listener.clone(),
                remote,
                UTP_RECEIVE_WINDOW,
            ),
        )
        .await
        {
            Ok(Ok(stream)) => stream,
            Ok(Err(error)) => {
                eprintln!("uTP candidate {remote} failed: {error}");
                continue;
            }
            Err(_) => {
                eprintln!("uTP candidate {remote} timed out");
                continue;
            }
        };
        match establish_outbound_peer_session_with_policy(
            stream,
            None,
            info_hash,
            LOCAL_PEER_ID,
            None,
            None,
            None,
            false,
            false,
            local_verified_pieces,
            MAX_PEER_MESSAGE_LENGTH,
            HANDSHAKE_TIMEOUT,
            MESSAGE_TIMEOUT,
        )
        .await
        {
            Ok((remote_handshake, session)) => {
                return Some((remote, remote_handshake, session));
            }
            Err(error) => eprintln!("BitTorrent handshake with {remote} failed: {error}"),
        }
    }
    None
}

async fn verify_single_file(file: &FileItem) {
    let path = file
        .get_file_absolute_path(0)
        .expect("single-file torrent output path");
    let metadata = tokio::fs::metadata(&path)
        .await
        .expect("read downloaded file metadata");
    assert_eq!(metadata.len(), file.total_size, "downloaded file size");

    let mut downloaded = tokio::fs::File::open(&path)
        .await
        .expect("open downloaded file for verification");
    let piece_length =
        usize::try_from(file.metainfo.info.piece_length).expect("positive piece length fits usize");
    let mut buffer = vec![0_u8; piece_length];
    let started = Instant::now();
    for (piece_index, expected_hash) in file.metainfo.info.pieces.iter().enumerate() {
        let offset = u64::try_from(piece_index).unwrap() * u64::try_from(piece_length).unwrap();
        let remaining = file.total_size - offset;
        let length = usize::try_from(remaining.min(u64::try_from(piece_length).unwrap())).unwrap();
        downloaded
            .read_exact(&mut buffer[..length])
            .await
            .unwrap_or_else(|error| panic!("read piece {piece_index}: {error}"));
        let actual_hash: [u8; 20] = Sha1::digest(&buffer[..length]).into();
        assert_eq!(actual_hash, *expected_hash, "piece {piece_index} hash");
    }
    eprintln!(
        "verified {} pieces from disk in {:.1}s: {}",
        file.metainfo.info.pieces.len(),
        started.elapsed().as_secs_f64(),
        path.display()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires BEP29_REAL_TORRENT and BEP29_REAL_OUTPUT; optional BEP29_REAL_PEER"]
async fn downloads_complete_torrent_from_real_peer_over_utp() {
    let output = required_path("BEP29_REAL_OUTPUT");
    let configured_peer = configured_peer();
    let (metainfo_path, metainfo, info_hash) = load_real_metainfo().await;
    let target = output.join(&metainfo.info.name);
    tokio::fs::create_dir_all(&output)
        .await
        .expect("create real download output directory");
    let mut file = download_file(metainfo, &metainfo_path, &output);
    let restored_bytes = restore_verified_single_file(&mut file)
        .await
        .expect("scan existing target for verified pieces");

    eprintln!(
        "preparing real uTP download: configured_peer={configured_peer:?}, info_hash={}, pieces={}, bytes={}, restored_bytes={}, output={}",
        hex::encode(info_hash),
        file.metainfo.info.pieces.len(),
        file.total_size,
        restored_bytes,
        target.display()
    );
    if file.left == 0 {
        verify_single_file(&file).await;
        eprintln!("existing real uTP download is already complete");
        return;
    }

    let socket = Arc::new(
        UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))
            .await
            .expect("bind rbittorrent uTP socket"),
    );
    let (listener, _incoming_syn, listener_task) = spawn_utp_listener(Arc::clone(&socket));
    let local_port = socket.local_addr().expect("uTP socket address").port();
    let mut candidates = configured_peer.into_iter().collect::<Vec<_>>();
    let tracker_tiers = file.metainfo.tracker_tiers();
    let discover_trackers = configured_peer.is_none()
        || std::env::var("BEP29_REAL_DISCOVER_TRACKERS").as_deref() == Ok("1");
    if discover_trackers && !tracker_tiers.is_empty() {
        let request = TrackerRequestParam {
            info_hash,
            peer_id: LOCAL_PEER_ID,
            ip: None,
            port: local_port,
            uploaded: 0,
            downloaded: file.downloaded,
            left: file.left,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let manager = TrackerManager::new();
        let mut announced = HashSet::new();
        for tracker in tracker_tiers.into_iter().flatten() {
            if !announced.insert(tracker.clone()) {
                continue;
            }
            match tokio::time::timeout(Duration::from_secs(30), manager.request(&tracker, &request))
                .await
            {
                Ok(Ok(TrackerResponse::Success(response))) => {
                    let returned = response.peers.len();
                    let mut discovered_v4 = 0_usize;
                    let mut returned_v6 = 0_usize;
                    for peer in response.peers {
                        let Ok(ip) = peer.ip.parse::<IpAddr>() else {
                            continue;
                        };
                        if ip.is_ipv6() {
                            returned_v6 += 1;
                            continue;
                        }
                        if peer.port == 0 {
                            continue;
                        }
                        let candidate = SocketAddr::new(ip, peer.port);
                        if !candidates.contains(&candidate) {
                            candidates.push(candidate);
                            discovered_v4 += 1;
                        }
                    }
                    eprintln!(
                        "tracker returned {returned} peers ({discovered_v4} new IPv4, {returned_v6} IPv6): {tracker}"
                    );
                }
                Ok(Ok(TrackerResponse::Failed(failure))) => {
                    eprintln!(
                        "tracker rejected announce ({tracker}): {}",
                        failure.fail_reason
                    );
                }
                Ok(Err(error)) => eprintln!("tracker announce failed ({tracker}): {error}"),
                Err(_) => eprintln!("tracker announce timed out: {tracker}"),
            }
        }
    }
    assert!(!candidates.is_empty(), "no real peer candidates available");

    candidates.truncate(MAX_TRACKER_PEERS_TO_TRY + usize::from(configured_peer.is_some()));
    let local_verified_pieces = file.verified_pieces.clone();
    let connected = connect_utp_candidates(
        Arc::clone(&socket),
        &listener,
        &candidates,
        info_hash,
        &local_verified_pieces,
    )
    .await;
    let (mut remote, remote_handshake, mut session) = match connected {
        Some(connected) => connected,
        None => {
            if let Some(remote) = configured_peer {
                eprintln!("no uTP BitTorrent session; trying TCP handshake control: {remote}");
                match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(remote)).await {
                    Ok(Ok(stream)) => {
                        match establish_outbound_peer_session_with_policy(
                            stream,
                            None,
                            info_hash,
                            LOCAL_PEER_ID,
                            None,
                            None,
                            None,
                            false,
                            false,
                            &local_verified_pieces,
                            MAX_PEER_MESSAGE_LENGTH,
                            HANDSHAKE_TIMEOUT,
                            MESSAGE_TIMEOUT,
                        )
                        .await
                        {
                            Ok(_) => panic!(
                                "TCP BitTorrent handshake succeeded while uTP BitTorrent handshake failed"
                            ),
                            Err(error) => {
                                panic!("both uTP and TCP BitTorrent handshakes failed: {error}")
                            }
                        }
                    }
                    Ok(Err(error)) => panic!("no uTP session and TCP connect failed: {error}"),
                    Err(_) => panic!("no uTP session and TCP connect timed out"),
                }
            }
            panic!("no candidate completed uTP and BitTorrent handshakes");
        }
    };
    eprintln!(
        "BitTorrent handshake complete over uTP: peer={remote}, remote_peer_id={}",
        hex::encode(remote_handshake.peer_id)
    );

    let started = Instant::now();
    let mut last_report = Instant::now();
    let mut last_downloaded = file.downloaded;
    let mut reconnect_count = 0_u32;
    while file.left != 0 {
        let (_, downloaded_piece, _) = match session.process_next(&mut file).await {
            Ok(processed) => processed,
            Err(error) => {
                reconnect_count = reconnect_count.saturating_add(1);
                eprintln!(
                    "uTP peer session ended before completion (attempt {reconnect_count}): {error}; verified_bytes={}, left={}",
                    file.downloaded, file.left
                );
                let mut old_stream = session.into_inner();
                let _ = tokio::time::timeout(Duration::from_secs(2), old_stream.shutdown()).await;
                drop(old_stream);

                loop {
                    let delay_seconds = u64::from(1_u32 << reconnect_count.min(5));
                    eprintln!("retrying uTP peer connection in {delay_seconds}s");
                    tokio::time::sleep(Duration::from_secs(delay_seconds)).await;
                    if let Some((new_remote, new_handshake, new_session)) = connect_utp_candidates(
                        Arc::clone(&socket),
                        &listener,
                        &candidates,
                        info_hash,
                        &file.verified_pieces,
                    )
                    .await
                    {
                        remote = new_remote;
                        session = new_session;
                        eprintln!(
                            "BitTorrent session reconnected over uTP: peer={remote}, remote_peer_id={}",
                            hex::encode(new_handshake.peer_id)
                        );
                        break;
                    }
                    reconnect_count = reconnect_count.saturating_add(1);
                }
                continue;
            }
        };
        if downloaded_piece && (last_report.elapsed() >= Duration::from_secs(5) || file.left == 0) {
            let elapsed = started.elapsed().as_secs_f64().max(0.001);
            let interval = last_report.elapsed().as_secs_f64().max(0.001);
            let interval_bytes = file.downloaded.saturating_sub(last_downloaded);
            eprintln!(
                "progress: {:.2}% ({}/{}) average={:.2} MiB/s recent={:.2} MiB/s",
                (file.downloaded as f64 * 100.0) / file.total_size as f64,
                file.downloaded,
                file.total_size,
                file.downloaded as f64 / elapsed / (1024.0 * 1024.0),
                interval_bytes as f64 / interval / (1024.0 * 1024.0),
            );
            last_downloaded = file.downloaded;
            last_report = Instant::now();
        }
    }

    assert_eq!(file.status, FileDownloadStatus::Completed);
    assert_eq!(file.downloaded, file.total_size);
    assert!(file.finished_pieces.iter().all(|finished| *finished));
    assert!(file.verified_pieces.iter().all(|verified| *verified));
    verify_single_file(&file).await;

    let mut stream = session.into_inner();
    if let Err(error) = stream.shutdown().await {
        eprintln!("uTP byte stream was already closed after completion: {error}");
    }
    drop(stream);
    tokio::time::sleep(Duration::from_millis(750)).await;
    listener.shutdown().await.expect("stop uTP listener");
    listener_task.await.expect("join uTP listener");
}

#[tokio::test]
async fn resume_scan_restores_only_complete_hash_verified_pieces() {
    let first = b"good";
    let second = b"okay";
    let last = b"xy";
    let metainfo = Metainfo {
        announce: String::new(),
        announce_list: None,
        nodes: None,
        private: false,
        info: MetainfoContent {
            name: "partial.bin".to_string(),
            piece_length: 4,
            pieces: vec![
                Sha1::digest(first).into(),
                Sha1::digest(second).into(),
                Sha1::digest(last).into(),
            ],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(10)),
        },
    };
    let output = tempfile::tempdir().unwrap();
    tokio::fs::write(output.path().join("partial.bin"), b"goodnopez")
        .await
        .unwrap();
    let mut file = download_file(metainfo, Path::new("fixture.torrent"), output.path());

    let restored = restore_verified_single_file(&mut file).await.unwrap();

    assert_eq!(restored, 4);
    assert_eq!(file.downloaded, 4);
    assert_eq!(file.left, 6);
    assert_eq!(file.finished_pieces, vec![true, false, false]);
    assert_eq!(file.verified_pieces, vec![true, false, false]);
    assert_eq!(file.status, FileDownloadStatus::Downloading);
}
