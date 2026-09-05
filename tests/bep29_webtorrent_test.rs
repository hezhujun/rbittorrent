use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use once_cell::sync::OnceCell;
use rbittorrent::bencode::BencodeValue;
use rbittorrent::bittorrent_value::BittorrentValue;
use rbittorrent::file_manager::{FileDownloadStatus, FileItem, RuntimeDataManager};
use rbittorrent::lifecycle::run_static_peer_lifecycle;
use rbittorrent::metainfo::{Metainfo, MetainfoFile};
use rbittorrent::peer::session::SharedDownloadState;
use rbittorrent::peer::transport::{OutboundPeerConnector, SharedUtpService};
use rbittorrent::tracker::response::PeerInfo;
use serde::Deserialize;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::net::TcpListener;
use tokio::process::{Child, ChildStdout, Command};

const LOCAL_PEER_ID: [u8; 20] = *b"-RB0001-WEBTORRENT01";
const UTP_RECEIVE_WINDOW: u32 = 1024 * 1024;
const MAX_PEER_MESSAGE_LENGTH: usize = 1024 * 1024;
const LAB_TIMEOUT: Duration = Duration::from_secs(30);

struct ToolProcess(Child);

impl Drop for ToolProcess {
    fn drop(&mut self) {
        let _ = self.0.start_kill();
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadyEvent {
    event: String,
    torrent_path: PathBuf,
    source_path: PathBuf,
    port: u16,
    info_hash: String,
    sha256: String,
    size: u64,
    utp_support: bool,
}

#[derive(Debug, Deserialize)]
struct WireEvent {
    event: String,
    #[serde(rename = "type")]
    wire_type: String,
    address: String,
}

async fn read_lab_event(lines: &mut Lines<BufReader<ChildStdout>>) -> Value {
    let line = tokio::time::timeout(LAB_TIMEOUT, lines.next_line())
        .await
        .expect("WebTorrent lab did not emit an event before the timeout")
        .expect("read WebTorrent lab stdout")
        .expect("WebTorrent lab exited before emitting the expected event");
    serde_json::from_str(&line)
        .unwrap_or_else(|error| panic!("WebTorrent lab emitted invalid JSON ({error}): {line}"))
}

fn total_length(metainfo: &Metainfo) -> u64 {
    match &metainfo.info.file_info {
        MetainfoFile::File(file) => file.length,
        MetainfoFile::Directory(directory) => directory.files.iter().map(|file| file.length).sum(),
    }
}

fn download_file(metainfo: Metainfo, torrent_path: PathBuf, output: PathBuf) -> FileItem {
    let total_size = total_length(&metainfo);
    let piece_count = metainfo.info.pieces.len();
    FileItem {
        id: "bep29-webtorrent-utp".to_string(),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires local Node WebTorrent with utp-native"]
async fn webtorrent_seeds_complete_file_to_rbittorrent_over_utp() {
    let project = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let script = project.join("tools/bep29-lab/seed-utp.mjs");
    let webtorrent = project.join("tools/bep03-lab/node_modules/webtorrent/index.js");
    assert!(script.is_file(), "missing {}", script.display());
    assert!(
        webtorrent.is_file(),
        "missing local WebTorrent dependency at {}",
        webtorrent.display()
    );

    let lab_directory = tempfile::tempdir().expect("create WebTorrent lab directory");
    let download_directory = tempfile::tempdir().expect("create download directory");
    let mut child = Command::new("node")
        .arg(&script)
        .arg(lab_directory.path())
        .env("BEP29_LAB_TIMEOUT_MS", "60000")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("start WebTorrent uTP seeder");
    let stdout = child.stdout.take().expect("capture WebTorrent stdout");
    let mut lines = BufReader::new(stdout).lines();
    let mut child = ToolProcess(child);

    let ready: ReadyEvent = serde_json::from_value(read_lab_event(&mut lines).await)
        .expect("decode WebTorrent ready event");
    assert_eq!(ready.event, "ready");
    assert!(ready.utp_support, "WebTorrent must load utp-native");
    assert_eq!(ready.sha256.len(), 64, "fixture SHA-256 must be present");

    let torrent_bytes = tokio::fs::read(&ready.torrent_path)
        .await
        .expect("read generated torrent");
    let info_hash = Metainfo::calculate_info_hash(&torrent_bytes).expect("calculate raw info hash");
    assert_eq!(hex::encode(info_hash), ready.info_hash);
    let metainfo = Metainfo::try_from(BittorrentValue::from(
        BencodeValue::decode(&torrent_bytes).expect("decode generated torrent"),
    ))
    .expect("parse generated torrent metainfo");
    assert_eq!(total_length(&metainfo), ready.size);
    assert_eq!(metainfo.info.pieces.len(), 5);

    let file = download_file(
        metainfo,
        ready.torrent_path.clone(),
        download_directory.path().to_path_buf(),
    );
    let shared_state = Arc::new(tokio::sync::Mutex::new(SharedDownloadState::new(
        file.clone(),
    )));
    let runtime_data_manager = Arc::new(RuntimeDataManager::new(
        download_directory
            .path()
            .join(".rbittorrent/files.json")
            .to_string_lossy()
            .into_owned(),
    ));
    let tcp_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind lifecycle TCP listener");
    let utp_service = SharedUtpService::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind shared rbittorrent uTP service");
    let connector = OutboundPeerConnector::utp_only(utp_service.clone(), UTP_RECEIVE_WINDOW);
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let lifecycle = run_static_peer_lifecycle(
        runtime_data_manager,
        connector,
        vec![PeerInfo {
            peer_id: None,
            ip: Ipv4Addr::LOCALHOST.to_string(),
            port: ready.port,
        }],
        &tcp_listener,
        None,
        info_hash,
        LOCAL_PEER_ID,
        None,
        None,
        None,
        None,
        None,
        file,
        Some(Arc::clone(&shared_state)),
        MAX_PEER_MESSAGE_LENGTH,
        Duration::from_secs(5),
        Duration::from_secs(5),
        1,
        1,
        Duration::from_secs(5),
        shutdown.clone(),
    );
    let wait_for_completion = async {
        loop {
            if shared_state.lock().await.file_manager.file().left == 0 {
                shutdown.send(true).unwrap();
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let (result, ()) = tokio::time::timeout(LAB_TIMEOUT, async {
        tokio::join!(lifecycle, wait_for_completion)
    })
    .await
    .expect("full WebTorrent uTP lifecycle download timed out");
    let result = result.expect("run static peer lifecycle over uTP");
    assert!(result.outbound_failures.is_empty());
    let file = result
        .peer_service
        .shared
        .lock()
        .await
        .file_manager
        .file()
        .clone();

    assert_eq!(file.status, FileDownloadStatus::Completed);
    assert_eq!(file.downloaded, ready.size);
    assert_eq!(file.left, 0);
    assert!(file.finished_pieces.iter().all(|finished| *finished));
    assert!(file.verified_pieces.iter().all(|verified| *verified));

    let source = tokio::fs::read(&ready.source_path)
        .await
        .expect("read WebTorrent source fixture");
    let downloaded = tokio::fs::read(download_directory.path().join(&file.metainfo.info.name))
        .await
        .expect("read rbittorrent download");
    assert_eq!(u64::try_from(downloaded.len()).unwrap(), ready.size);
    assert_eq!(downloaded, source, "downloaded bytes must match exactly");

    let wire: WireEvent = serde_json::from_value(read_lab_event(&mut lines).await)
        .expect("decode WebTorrent wire event");
    assert_eq!(wire.event, "wire");
    assert_eq!(wire.wire_type, "utpIncoming");
    assert!(wire.address.starts_with("127.0.0.1:"));

    utp_service.shutdown().await.expect("stop uTP service");
    child.0.kill().await.expect("stop WebTorrent seeder");
}
