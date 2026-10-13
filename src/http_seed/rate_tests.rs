use super::*;
use crate::file_manager::FileDownloadStatus;
use crate::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
use crate::transfer_limits::TransferLimiter;
use sha1::{Digest, Sha1};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

pub(crate) struct SeedServer {
    pub(crate) url: String,
    pub(crate) ranges: Arc<Mutex<Vec<(usize, usize)>>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for SeedServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) async fn serve(payload: Vec<u8>, ranges: bool) -> SeedServer {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&requests);
    let task = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                let mut bytes = [0; 1024];
                let length = socket.read(&mut bytes).await.unwrap();
                assert!(length > 0 && request.len() + length <= 8192);
                request.extend_from_slice(&bytes[..length]);
            }
            let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
            let (start, end) = if ranges {
                let range = request
                    .lines()
                    .find_map(|line| line.strip_prefix("range: bytes="))
                    .unwrap();
                let (start, end) = range.split_once('-').unwrap();
                (
                    start.parse::<usize>().unwrap(),
                    end.parse::<usize>().unwrap(),
                )
            } else {
                assert!(request.starts_with("get /seed?info_hash="));
                (0, payload.len() - 1)
            };
            recorded.lock().unwrap().push((start, end));
            assert!(start <= end && end < payload.len());
            let range_header = if ranges {
                format!("Content-Range: bytes {start}-{end}/{}\r\n", payload.len())
            } else {
                String::new()
            };
            let status = if ranges {
                "206 Partial Content"
            } else {
                "200 OK"
            };
            let headers = format!(
                "HTTP/1.1 {status}\r\n{range_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
                end - start + 1
            );
            socket.write_all(headers.as_bytes()).await.unwrap();
            socket.write_all(&payload[start..=end]).await.unwrap();
        }
    });
    SeedServer {
        url: format!("http://{address}/seed"),
        ranges: requests,
        task,
    }
}

pub(crate) fn file(root: &Path, pieces: &[&[u8]]) -> FileItem {
    let size = pieces.iter().map(|piece| piece.len() as u64).sum();
    FileItem {
        id: "limited-seed".into(),
        metainfo: Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "payload.bin".into(),
                piece_length: pieces[0].len() as i64,
                pieces: pieces
                    .iter()
                    .map(|piece| Sha1::digest(piece).into())
                    .collect(),
                file_info: MetainfoFile::File(MetainfoFileInfo::new(size)),
            },
        },
        metainfo_file_path: None,
        dir_path: Some(root.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size: size,
        downloaded: 0,
        uploaded: 0,
        left: size,
        selected_pieces: vec![true; pieces.len()],
        finished_pieces: vec![false; pieces.len()],
        verified_pieces: vec![false; pieces.len()],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: Default::default(),
    }
}

pub(crate) async fn waiting(limiter: &RateLimiter) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while limiter.waiting_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("seed must receive its body and wait for quota");
}

#[tokio::test]
async fn http_seed_quota_wait_exceeding_network_budget_can_be_released_dynamically() {
    let payload = vec![0x17; 1024];
    let server = serve(payload.clone(), false).await;
    let root = tempfile::tempdir().unwrap();
    let mut file = file(root.path(), &[&payload]);
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    limits
        .download()
        .acquire(MAX_BURST_BYTES)
        .await
        .unwrap()
        .commit();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let urls = [server.url.clone()];
    let mut download = Box::pin(download_from_http_seeds_inner(
        &client,
        &urls,
        [0x17; 20],
        &mut file,
        None,
        SeedDownloadOptions {
            checkpoint: None,
            shutdown: None,
            limiter: limits.download(),
        },
    ));
    tokio::select! {
        result = &mut download => panic!("exhausted quota completed early: {result:?}"),
        () = waiting(limits.download()) => {},
    }
    tokio::time::pause();
    tokio::time::advance(SEED_NETWORK_TIMEOUT + Duration::from_secs(1)).await;
    assert!(futures_util::poll!(&mut download).is_pending());
    limits.set_limits(0, 0).unwrap();
    tokio::time::resume();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), &mut download)
            .await
            .unwrap()
            .unwrap(),
        1
    );
    drop(download);
    assert_eq!(
        tokio::fs::read(root.path().join("payload.bin"))
            .await
            .unwrap(),
        payload
    );
    assert_eq!(file.verified_pieces, [true]);
    assert_eq!(limits.download().waiting_count(), 0);
}

#[tokio::test]
async fn http_seed_stop_removes_quota_wait_without_publishing_or_checkpointing() {
    let payload = vec![0x17; 1024];
    let server = serve(payload.clone(), false).await;
    let root = tempfile::tempdir().unwrap();
    let mut file = file(root.path(), &[&payload]);
    let state_path = root.path().join("state/files.json");
    let manager = RuntimeDataManager::new(state_path.to_string_lossy().into_owned());
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    limits
        .download()
        .acquire(MAX_BURST_BYTES)
        .await
        .unwrap()
        .commit();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let urls = [server.url.clone()];
    let mut download = Box::pin(download_from_http_seeds_inner(
        &client,
        &urls,
        [0x17; 20],
        &mut file,
        None,
        SeedDownloadOptions {
            checkpoint: Some(&manager),
            shutdown: Some(&shutdown),
            limiter: limits.download(),
        },
    ));
    tokio::select! {
        result = &mut download => panic!("exhausted quota completed early: {result:?}"),
        () = waiting(limits.download()) => {},
    }
    stop.send_replace(true);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), &mut download)
            .await
            .unwrap()
            .unwrap(),
        0
    );
    drop(download);
    assert_eq!(file.verified_pieces, [false]);
    assert_eq!(file.downloaded, 0);
    assert_eq!(limits.download().waiting_count(), 0);
    assert!(!root.path().join("payload.bin").exists());
    assert!(!state_path.exists());
}

#[tokio::test(start_paused = true)]
async fn network_budget_accumulates_reads_but_excludes_quota_waits() {
    let mut budget = SeedNetworkBudget::new();
    budget
        .read(async {
            tokio::time::sleep(Duration::from_secs(20)).await;
            Ok::<_, reqwest::Error>(())
        })
        .await
        .unwrap();
    // Time spent outside network operations (such as local quota) is not charged.
    tokio::time::sleep(Duration::from_secs(40)).await;
    let start = tokio::time::Instant::now();
    let result = budget
        .read(async {
            tokio::time::sleep(Duration::from_secs(11)).await;
            Ok::<_, reqwest::Error>(())
        })
        .await;
    assert_eq!(
        result.unwrap_err().to_string(),
        "seed network request timed out"
    );
    assert_eq!(start.elapsed(), Duration::from_secs(10));
}
