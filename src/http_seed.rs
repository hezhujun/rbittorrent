use std::error::Error;
use std::fmt::Write;
use std::time::Duration;

use crate::bencode::BencodeValue;
use crate::file_manager::{FileItem, FileManager, RuntimeDataManager};
use crate::logging::redact_url_origin;
use crate::metainfo::MetainfoV2;
use crate::peer::download::PieceDownloadPlan;
use crate::peer::message::PeerMessage;
use crate::transfer_limits::{MAX_BURST_BYTES, RateLimiter, global_limiter};

#[derive(Debug, Eq, PartialEq)]
pub enum HttpSeedResponse {
    Piece(Vec<u8>),
    RetryAfter(Duration),
}

pub fn parse_http_seed_urls(encoded_metainfo: &[u8]) -> Result<Vec<String>, Box<dyn Error>> {
    let BencodeValue::Dict(mut metainfo) = BencodeValue::decode(encoded_metainfo)? else {
        return Err("metainfo must be a dictionary".into());
    };
    let Some(value) = metainfo.remove(b"httpseeds".as_slice()) else {
        return Ok(Vec::new());
    };
    let BencodeValue::List(urls) = value else {
        return Err("httpseeds must be a list".into());
    };
    urls.into_iter()
        .map(|url| {
            let BencodeValue::String(url) = url else {
                return Err("each httpseeds entry must be a byte string".into());
            };
            let url = String::from_utf8(url)?;
            validate_http_seed_url(&url)?;
            Ok(url)
        })
        .collect()
}

fn validate_http_seed_url(seed_url: &str) -> Result<(), Box<dyn Error>> {
    let url = url::Url::parse(seed_url)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("HTTP seed URL must use http or https".into());
    }
    if url.host().is_none() {
        return Err("HTTP seed URL must contain a host".into());
    }
    if url.fragment().is_some() {
        return Err("HTTP seed URL must not contain a fragment".into());
    }
    Ok(())
}

pub fn build_http_seed_url(
    base_url: &str,
    info_hash: [u8; 20],
    piece_index: u32,
) -> Result<url::Url, Box<dyn Error>> {
    validate_http_seed_url(base_url)?;
    let mut url = url::Url::parse(base_url)?;

    let mut query = url.query().unwrap_or_default().to_owned();
    if !query.is_empty() {
        query.push('&');
    }
    write!(
        query,
        "info_hash={}&piece={piece_index}",
        urlencoding::encode_binary(&info_hash)
    )?;
    url.set_query(Some(&query));
    Ok(url)
}

pub(crate) const SEED_NETWORK_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) struct SeedDownloadOptions<'a> {
    pub(crate) checkpoint: Option<&'a RuntimeDataManager>,
    pub(crate) shutdown: Option<&'a tokio::sync::watch::Receiver<bool>>,
    pub(crate) limiter: &'a RateLimiter,
}

/// A piece's original network budget, excluding time waiting for local quota.
/// The seed loop's shutdown future separately covers both kinds of waiting.
pub(crate) struct SeedNetworkBudget {
    remaining: Duration,
}

impl SeedNetworkBudget {
    pub(crate) fn new() -> Self {
        Self {
            remaining: SEED_NETWORK_TIMEOUT,
        }
    }

    pub(crate) async fn read<T>(
        &mut self,
        network: impl std::future::Future<Output = Result<T, reqwest::Error>>,
    ) -> Result<T, Box<dyn Error>> {
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(self.remaining, network).await;
        self.remaining = self.remaining.saturating_sub(started.elapsed());
        match result {
            Ok(result) => result.map_err(|error| error.without_url().into()),
            Err(_) => Err("seed network request timed out".into()),
        }
    }
}

/// reqwest may already hold a transport chunk in memory. Hand its payload to
/// the assembler in bounded units, and finish charging that chunk before
/// polling the next one. This limits application payload, not TCP/TLS buffers.
pub(crate) async fn read_seed_body(
    mut response: reqwest::Response,
    limit: usize,
    overflow_message: &'static str,
    budget: &mut SeedNetworkBudget,
    limiter: Option<&RateLimiter>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut body = Vec::new();
    loop {
        let chunk = budget.read(response.chunk()).await?;
        let Some(chunk) = chunk else {
            break;
        };
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(overflow_message.into());
        }
        for block in chunk.chunks(MAX_BURST_BYTES as usize) {
            let permit = match limiter {
                Some(limiter) => Some(limiter.acquire(block.len() as u64).await?),
                None => None,
            };
            body.extend_from_slice(block);
            if let Some(permit) = permit {
                permit.commit();
            }
        }
    }
    Ok(body)
}

pub(crate) fn seed_shutdown_requested(
    shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
) -> bool {
    shutdown.is_some_and(|stop| *stop.borrow())
}

/// Only wrap network reads or retry sleeps here, never payload/checkpoint I/O.
/// Returning None asks the seed loop to preserve and return its current snapshot.
pub(crate) async fn wait_for_seed_network<T>(
    network: impl std::future::Future<Output = Result<T, Box<dyn Error>>>,
    shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
) -> Result<Option<T>, String> {
    wait_for_seed_shutdown(
        async {
            match tokio::time::timeout(SEED_NETWORK_TIMEOUT, network).await {
                Ok(result) => result,
                Err(_) => Err("seed network request timed out".into()),
            }
        },
        shutdown,
    )
    .await
}

pub(crate) async fn wait_for_seed_shutdown<T>(
    network: impl std::future::Future<Output = Result<T, Box<dyn Error>>>,
    shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
) -> Result<Option<T>, String> {
    let cancelled = async {
        if let Some(mut stop) = shutdown.cloned() {
            loop {
                if *stop.borrow_and_update() {
                    return;
                }
                if stop.changed().await.is_err() {
                    break;
                }
            }
        }
        std::future::pending::<()>().await;
    };
    tokio::select! {
        biased;
        () = cancelled => Ok(None),
        result = network => result.map(Some).map_err(|error| error.to_string()),
    }
}

#[cfg(test)]
async fn fetch_piece(
    client: &reqwest::Client,
    url: url::Url,
    expected_length: usize,
) -> Result<HttpSeedResponse, Box<dyn Error>> {
    let limits = crate::transfer_limits::TransferLimiter::default();
    fetch_piece_limited(client, url, expected_length, limits.download()).await
}

async fn fetch_piece_limited(
    client: &reqwest::Client,
    url: url::Url,
    expected_length: usize,
    limiter: &RateLimiter,
) -> Result<HttpSeedResponse, Box<dyn Error>> {
    let mut budget = SeedNetworkBudget::new();
    let response = budget.read(client.get(url).send()).await?;
    if response.content_length().is_some_and(|length| {
        usize::try_from(length).map_or(true, |length| length > expected_length.max(32))
    }) {
        return Err("HTTP seed response exceeds its expected body limit".into());
    }
    let status = response.status().as_u16();
    let limit = if status == 503 { 32 } else { expected_length };
    // Retry/status bodies are control messages, not downloaded piece payload.
    let body = read_seed_body(
        response,
        limit,
        "HTTP seed response exceeds its expected body limit",
        &mut budget,
        (status == 200).then_some(limiter),
    )
    .await?;
    classify_http_seed_response(status, body, expected_length)
}

pub(crate) fn verify_http_seed_piece(
    file: &FileItem,
    hybrid_v2: Option<&MetainfoV2>,
    piece_index: u32,
    piece: Vec<u8>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut plan = match hybrid_v2 {
        Some(v2) => PieceDownloadPlan::from_hybrid_metainfo(&file.metainfo.info, v2, piece_index)?,
        None => PieceDownloadPlan::from_metainfo(&file.metainfo.info, piece_index)?,
    };
    let mut verified_piece = None;
    for (block_index, block) in piece.chunks(16 * 1024).enumerate() {
        verified_piece = plan.apply_piece_message(&PeerMessage::Piece {
            piece_index,
            begin: u32::try_from(block_index * 16 * 1024)?,
            block: block.to_vec(),
        })?;
    }
    verified_piece.ok_or_else(|| "HTTP seed piece assembly did not complete".into())
}

pub async fn download_from_http_seeds(
    client: &reqwest::Client,
    seed_urls: &[String],
    info_hash: [u8; 20],
    file: &mut FileItem,
    hybrid_v2: Option<&MetainfoV2>,
) -> Result<usize, Box<dyn Error>> {
    download_from_http_seeds_inner(
        client,
        seed_urls,
        info_hash,
        file,
        hybrid_v2,
        SeedDownloadOptions {
            checkpoint: None,
            shutdown: None,
            limiter: global_limiter().download(),
        },
    )
    .await
}

pub(crate) async fn download_from_http_seeds_with_checkpoint(
    client: &reqwest::Client,
    seed_urls: &[String],
    info_hash: [u8; 20],
    file: &mut FileItem,
    hybrid_v2: Option<&MetainfoV2>,
    runtime_data_manager: &RuntimeDataManager,
    shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
) -> Result<usize, Box<dyn Error>> {
    download_from_http_seeds_inner(
        client,
        seed_urls,
        info_hash,
        file,
        hybrid_v2,
        SeedDownloadOptions {
            checkpoint: Some(runtime_data_manager),
            shutdown,
            limiter: global_limiter().download(),
        },
    )
    .await
}

async fn download_from_http_seeds_inner(
    client: &reqwest::Client,
    seed_urls: &[String],
    info_hash: [u8; 20],
    file: &mut FileItem,
    hybrid_v2: Option<&MetainfoV2>,
    options: SeedDownloadOptions<'_>,
) -> Result<usize, Box<dyn Error>> {
    let SeedDownloadOptions {
        checkpoint: runtime_data_manager,
        shutdown,
        limiter,
    } = options;
    let mut completed = 0;
    for piece_index in 0..file.finished_pieces.len() {
        if seed_shutdown_requested(shutdown) {
            return Ok(completed);
        }
        if !file.selected_pieces[piece_index] || file.finished_pieces[piece_index] {
            continue;
        }
        let piece_index_wire = u32::try_from(piece_index)?;
        let plan = match hybrid_v2 {
            Some(v2) => {
                PieceDownloadPlan::from_hybrid_metainfo(&file.metainfo.info, v2, piece_index_wire)?
            }
            None => PieceDownloadPlan::from_metainfo(&file.metainfo.info, piece_index_wire)?,
        };
        let expected_length = usize::try_from(plan.piece_length)?;
        let mut downloaded = None;
        for seed_url in seed_urls {
            for attempt in 0..3 {
                let url = build_http_seed_url(seed_url, info_hash, piece_index_wire)?;
                let response = match wait_for_seed_shutdown(
                    fetch_piece_limited(client, url, expected_length, limiter),
                    shutdown,
                )
                .await
                {
                    Ok(Some(response)) => Ok(response),
                    Ok(None) => return Ok(completed),
                    Err(error) => Err(error),
                };
                match response {
                    Ok(HttpSeedResponse::Piece(piece)) => {
                        match verify_http_seed_piece(file, hybrid_v2, piece_index_wire, piece) {
                            Ok(piece) => {
                                downloaded = Some(piece);
                                break;
                            }
                            Err(error) => {
                                tracing::debug!(%error, seed = %redact_url_origin(seed_url), piece_index, "HTTP seed returned an invalid piece")
                            }
                        }
                    }
                    Ok(HttpSeedResponse::RetryAfter(delay)) if attempt < 2 => {
                        // A server's RetryAfter is a minimum: skip excessive delays,
                        // never retry sooner than requested during preparation.
                        if delay >= SEED_NETWORK_TIMEOUT {
                            break;
                        }
                        if wait_for_seed_network(
                            async {
                                tokio::time::sleep(delay).await;
                                Ok(())
                            },
                            shutdown,
                        )
                        .await?
                        .is_none()
                        {
                            return Ok(completed);
                        }
                    }
                    Ok(HttpSeedResponse::RetryAfter(_)) => break,
                    Err(error) => {
                        tracing::debug!(%error, seed = %redact_url_origin(seed_url), piece_index, "HTTP seed request failed");
                        break;
                    }
                }
            }
            if downloaded.is_some() {
                break;
            }
        }
        let Some(piece) = downloaded else {
            continue;
        };
        if seed_shutdown_requested(shutdown) {
            return Ok(completed);
        }
        // Once payload mutation starts, finish its checkpoint ACK before observing
        // cancellation again. The caller retains this exact in-memory snapshot.
        crate::traffic::record(piece.len() as u64, 0);
        FileManager::verify_and_write_piece(file, u64::from(piece_index_wire), &piece).await?;
        if let Some(runtime_data_manager) = runtime_data_manager {
            runtime_data_manager.save_file_state(file).await?;
        }
        completed += 1;
    }
    Ok(completed)
}

pub fn classify_http_seed_response(
    status: u16,
    body: Vec<u8>,
    expected_piece_length: usize,
) -> Result<HttpSeedResponse, Box<dyn Error>> {
    match status {
        200 if body.len() == expected_piece_length => Ok(HttpSeedResponse::Piece(body)),
        200 => Err(format!(
            "HTTP seed returned {} bytes for a {expected_piece_length}-byte piece",
            body.len()
        )
        .into()),
        503 => {
            let retry_seconds = std::str::from_utf8(&body)?
                .trim()
                .parse::<u64>()
                .map_err(|_| "HTTP seed 503 body must be an ASCII integer")?;
            if retry_seconds == 0 {
                return Err("HTTP seed retry delay must be greater than zero".into());
            }
            Ok(HttpSeedResponse::RetryAfter(Duration::from_secs(
                retry_seconds,
            )))
        }
        _ => Err(format!("HTTP seed returned unexpected status {status}").into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bittorrent_value::BittorrentValue;
    use crate::file_manager::FileDownloadStatus;
    use crate::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
    use once_cell::sync::OnceCell;
    use sha1::{Digest, Sha1};
    use std::collections::BTreeMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn metadata_parses_http_seed_list_and_rejects_wrong_shapes() {
        let encoded = BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([
            (
                "httpseeds".to_owned(),
                BittorrentValue::List(vec![
                    BittorrentValue::String("https://one.example/seed".to_owned()),
                    BittorrentValue::Bytes(b"http://two.example/seed".to_vec()),
                ]),
            ),
            ("info".to_owned(), BittorrentValue::Dict(BTreeMap::new())),
        ])))
        .encode();
        assert_eq!(
            parse_http_seed_urls(&encoded).unwrap(),
            [
                "https://one.example/seed".to_owned(),
                "http://two.example/seed".to_owned()
            ]
        );

        let invalid = BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([(
            "httpseeds".to_owned(),
            BittorrentValue::String("https://not-a-list.example".to_owned()),
        )])))
        .encode();
        assert!(parse_http_seed_urls(&invalid).is_err());
    }

    #[test]
    fn request_url_preserves_raw_hash_piece_and_existing_query() {
        let mut info_hash = [0_u8; 20];
        info_hash[..5].copy_from_slice(&[0, b'A', b'&', 0xff, b' ']);

        let url = build_http_seed_url(
            "https://seed.example/download?token=abc%2Fdef",
            info_hash,
            3,
        )
        .unwrap();

        assert_eq!(
            url.as_str(),
            "https://seed.example/download?token=abc%2Fdef&info_hash=%00A%26%FF%20%00%00%00%00%00%00%00%00%00%00%00%00%00%00%00&piece=3"
        );
    }

    #[test]
    fn request_url_rejects_non_http_and_fragment_urls() {
        assert_eq!(
            build_http_seed_url("ftp://seed.example/file", [1; 20], 0)
                .unwrap_err()
                .to_string(),
            "HTTP seed URL must use http or https"
        );
        assert_eq!(
            build_http_seed_url("https://seed.example/file#part", [1; 20], 0)
                .unwrap_err()
                .to_string(),
            "HTTP seed URL must not contain a fragment"
        );
    }

    #[tokio::test]
    async fn transport_errors_do_not_expose_http_seed_credentials_or_query() {
        let secret = "signed-http-seed-token";
        let url = url::Url::parse(&format!(
            "ftp://user:password@seed.example/file?passkey={secret}"
        ))
        .unwrap();

        let error = fetch_piece(&reqwest::Client::new(), url, 1)
            .await
            .unwrap_err();
        let rendered = format!("{error:?}");

        assert!(!rendered.contains(secret), "leaked token in {rendered}");
        assert!(
            !rendered.contains("password"),
            "leaked password in {rendered}"
        );
        assert!(!rendered.contains("passkey"), "leaked query in {rendered}");
    }

    #[test]
    fn response_accepts_exact_piece_and_server_retry_delay() {
        assert_eq!(
            classify_http_seed_response(200, b"piece".to_vec(), 5).unwrap(),
            HttpSeedResponse::Piece(b"piece".to_vec())
        );
        assert_eq!(
            classify_http_seed_response(503, b" 30\n".to_vec(), 5).unwrap(),
            HttpSeedResponse::RetryAfter(Duration::from_secs(30))
        );
    }

    #[test]
    fn response_rejects_wrong_length_delay_and_status() {
        assert!(classify_http_seed_response(200, b"short".to_vec(), 6).is_err());
        assert!(classify_http_seed_response(503, b"0".to_vec(), 6).is_err());
        assert!(classify_http_seed_response(503, b"later".to_vec(), 6).is_err());
        assert!(classify_http_seed_response(404, Vec::new(), 6).is_err());
    }

    #[tokio::test]
    async fn real_http_seed_download_verifies_and_writes_piece() {
        let piece = b"HTTP seed piece";
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let length = stream.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..length]);
            assert!(request.starts_with("GET /seed?info_hash="));
            assert!(request.contains("&piece=0 HTTP/1.1"));
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        piece.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            stream.write_all(piece).await.unwrap();
        });
        let temp_dir = tempfile::tempdir().unwrap();
        let metainfo = Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "http-seed.bin".to_owned(),
                piece_length: piece.len() as i64,
                pieces: vec![Sha1::digest(piece).into()],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(piece.len() as u64)),
            },
        };
        let mut file = FileItem {
            id: "http-seed".to_owned(),
            metainfo,
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: piece.len() as u64,
            downloaded: 0,
            uploaded: 0,
            left: piece.len() as u64,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };

        assert_eq!(
            download_from_http_seeds(
                &reqwest::Client::new(),
                &[format!("http://{address}/seed")],
                [0x17; 20],
                &mut file,
                None,
            )
            .await
            .unwrap(),
            1
        );
        server.await.unwrap();
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("http-seed.bin"))
                .await
                .unwrap(),
            piece
        );
        assert_eq!(file.left, 0);
        assert_eq!(file.verified_pieces, vec![true]);
    }

    #[tokio::test]
    async fn checkpoint_is_saved_before_the_next_http_seed_piece_can_block() {
        let pieces = [b"first".as_slice(), b"later".as_slice()];
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let second_request_seen = std::sync::Arc::new(tokio::sync::Notify::new());
        let release_second_request = std::sync::Arc::new(tokio::sync::Notify::new());
        let server = {
            let second_request_seen = std::sync::Arc::clone(&second_request_seen);
            let release_second_request = std::sync::Arc::clone(&release_second_request);
            tokio::spawn(async move {
                for (piece_index, piece) in pieces.into_iter().enumerate() {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut request = vec![0; 4096];
                    let length = stream.read(&mut request).await.unwrap();
                    let request = String::from_utf8_lossy(&request[..length]);
                    assert!(request.contains(&format!("piece={piece_index}")));
                    if piece_index == 1 {
                        second_request_seen.notify_one();
                        release_second_request.notified().await;
                    }
                    let _ = stream
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                piece.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                    let _ = stream.write_all(piece).await;
                }
            })
        };
        let temp_dir = tempfile::tempdir().unwrap();
        let metainfo = Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "checkpoint-http-seed.bin".to_owned(),
                piece_length: pieces[0].len() as i64,
                pieces: pieces
                    .iter()
                    .map(|piece| Sha1::digest(piece).into())
                    .collect(),
                file_info: MetainfoFile::File(MetainfoFileInfo::new(
                    pieces.iter().map(|piece| piece.len() as u64).sum(),
                )),
            },
        };
        let mut file = FileItem {
            id: "checkpoint-http-seed".to_owned(),
            metainfo,
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 10,
            downloaded: 0,
            uploaded: 0,
            left: 10,
            selected_pieces: vec![true; 2],
            finished_pieces: vec![false; 2],
            verified_pieces: vec![false; 2],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let state_path = temp_dir.path().join(".rbittorrent/files.json");
        let runtime_data_manager =
            crate::file_manager::RuntimeDataManager::new(state_path.to_string_lossy().into_owned());
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let seed_urls = [format!("http://{address}/seed")];

        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let mut download = Box::pin(download_from_http_seeds_with_checkpoint(
            &client,
            &seed_urls,
            [0x71; 20],
            &mut file,
            None,
            &runtime_data_manager,
            Some(&shutdown),
        ));
        tokio::select! {
            () = second_request_seen.notified() => {}
            result = &mut download => panic!("second piece unexpectedly finished: {result:?}"),
        }
        stop.send_replace(true);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), &mut download)
                .await
                .unwrap()
                .unwrap(),
            1
        );
        drop(download);
        assert_eq!(file.verified_pieces, vec![true, false]);
        assert_eq!(file.downloaded, 5);

        let mut restored =
            crate::file_manager::RuntimeDataManager::new(state_path.to_string_lossy().into_owned());
        restored.load_data().await.unwrap();
        let restored = restored.files.get("checkpoint-http-seed").unwrap();
        assert_eq!(restored.finished_pieces, vec![true, false]);
        assert_eq!(restored.verified_pieces, vec![true, false]);
        assert_eq!(restored.left, 5);

        release_second_request.notify_one();
        server.await.unwrap();
    }
    fn cancellable_seed_file(root: &std::path::Path) -> FileItem {
        FileItem {
            id: "cancellable-http-seed".to_owned(),
            metainfo: Metainfo {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "cancellable.bin".to_owned(),
                    piece_length: 5,
                    pieces: vec![Sha1::digest(b"hello").into()],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(root.to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 5,
            downloaded: 0,
            uploaded: 0,
            left: 5,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        }
    }

    #[tokio::test]
    async fn seed_shutdown_interrupts_silent_headers_and_partial_body() {
        for partial_body in [false, true] {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (entered, seen) = tokio::sync::oneshot::channel();
            let (release, wait) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                assert!(socket.read(&mut request).await.unwrap() > 0);
                if partial_body {
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nh")
                        .await
                        .unwrap();
                }
                entered.send(()).unwrap();
                wait.await.unwrap();
            });
            let (stop, shutdown) = tokio::sync::watch::channel(false);
            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let url = url::Url::parse(&format!("http://{address}/seed")).unwrap();
            let mut fetch = Box::pin(wait_for_seed_network(
                fetch_piece(&client, url, 5),
                Some(&shutdown),
            ));
            tokio::select! {
                result = &mut fetch => panic!("response should remain blocked: {result:?}"),
                result = tokio::time::timeout(Duration::from_secs(2), seen) => { result.unwrap().unwrap(); }
            }
            stop.send_replace(true);
            assert!(
                tokio::time::timeout(Duration::from_secs(2), fetch)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_none()
            );
            release.send(()).unwrap();
            server.await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn seed_network_deadline_and_closed_false_signal_are_bounded() {
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        drop(stop);
        let start = tokio::time::Instant::now();
        let result = wait_for_seed_network(
            std::future::pending::<Result<(), Box<dyn Error>>>(),
            Some(&shutdown),
        )
        .await;
        assert_eq!(result.unwrap_err(), "seed network request timed out");
        assert_eq!(start.elapsed(), SEED_NETWORK_TIMEOUT);
    }

    #[tokio::test]
    async fn seed_shutdown_keeps_payload_checkpoint_ack_owned() {
        let root = tempfile::tempdir().unwrap();
        let mut file = cancellable_seed_file(root.path());
        let state_path = root.path().join("state/files.json");
        let manager = RuntimeDataManager::new(state_path.to_string_lossy().into_owned());
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            assert!(socket.read(&mut request).await.unwrap() > 0);
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello",
                )
                .await
                .unwrap();
        });
        let gate = crate::file_manager::lock_task_state_writes_for_test().await;
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let urls = [format!("http://{address}/seed")];
        let mut download = Box::pin(download_from_http_seeds_with_checkpoint(
            &client,
            &urls,
            [0x71; 20],
            &mut file,
            None,
            &manager,
            Some(&shutdown),
        ));
        let payload_written = async {
            loop {
                if tokio::fs::read(root.path().join("cancellable.bin"))
                    .await
                    .ok()
                    .as_deref()
                    == Some(b"hello")
                {
                    return;
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            result = &mut download => panic!("checkpoint gate must prevent ACK: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(2), payload_written) => result.unwrap(),
        }
        stop.send_replace(true);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut download)
                .await
                .is_err(),
            "cancellation must not drop an in-progress payload/checkpoint transaction"
        );
        drop(gate);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), &mut download)
                .await
                .unwrap()
                .unwrap(),
            1
        );
        drop(download);
        server.await.unwrap();
        assert_eq!(file.verified_pieces, vec![true]);
        let mut restored = RuntimeDataManager::new(state_path.to_string_lossy().into_owned());
        restored.load_data().await.unwrap();
        assert_eq!(restored.files[&file.id].verified_pieces, vec![true]);
        assert_eq!(restored.files[&file.id].downloaded, 5);
    }

    #[tokio::test]
    async fn seed_excessive_retry_after_does_not_block_preparation() {
        let root = tempfile::tempdir().unwrap();
        let mut file = cancellable_seed_file(root.path());
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            assert!(socket.read(&mut request).await.unwrap() > 0);
            socket.write_all(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 5\r\nConnection: close\r\n\r\n99999").await.unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(2),
                download_from_http_seeds(
                    &client,
                    &[format!("http://{address}/seed")],
                    [0x71; 20],
                    &mut file,
                    None,
                )
            )
            .await
            .unwrap()
            .unwrap(),
            0
        );
        server.await.unwrap();
        assert_eq!(file.verified_pieces, vec![false]);
        assert!(!root.path().join("cancellable.bin").exists());
    }
}

#[cfg(test)]
pub(crate) mod rate_tests;
