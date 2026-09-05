use std::collections::HashSet;
use std::error::Error;

use crate::bencode::BencodeValue;
use crate::file_manager::{FileItem, FileManager};
use crate::http_seed::verify_http_seed_piece;
use crate::metainfo::{MetainfoFile, MetainfoV2};

pub fn parse_web_seed_urls(encoded_metainfo: &[u8]) -> Result<Vec<String>, Box<dyn Error>> {
    let BencodeValue::Dict(mut metainfo) = BencodeValue::decode(encoded_metainfo)? else {
        return Err("metainfo must be a dictionary".into());
    };
    let Some(value) = metainfo.remove(b"url-list".as_slice()) else {
        return Ok(Vec::new());
    };
    let urls = match value {
        BencodeValue::String(url) => vec![url],
        BencodeValue::List(urls) => urls
            .into_iter()
            .map(|url| match url {
                BencodeValue::String(url) => Ok(url),
                _ => Err("each url-list entry must be a byte string"),
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => return Err("url-list must be a byte string or list".into()),
    };

    urls.into_iter().try_fold(Vec::new(), |mut supported, url| {
        let url = String::from_utf8(url)?;
        let parsed = url::Url::parse(&url)?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Ok(supported);
        }
        validate_web_seed_url(&parsed)?;
        supported.push(url);
        Ok(supported)
    })
}

fn validate_web_seed_url(url: &url::Url) -> Result<(), Box<dyn Error>> {
    if url.host().is_none() {
        return Err("web seed URL must contain a host".into());
    }
    if url.fragment().is_some() {
        return Err("web seed URL must not contain a fragment".into());
    }
    Ok(())
}

pub fn build_web_seed_file_url(
    base_url: &str,
    torrent_name: &str,
    file_path: &[String],
    multi_file: bool,
) -> Result<url::Url, Box<dyn Error>> {
    let mut url = url::Url::parse(base_url)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("web seed URL must use http or https".into());
    }
    validate_web_seed_url(&url)?;

    if !multi_file && !url.path().ends_with('/') {
        if !file_path.is_empty() {
            return Err("single-file web seed must not have a file path".into());
        }
        return Ok(url);
    }

    let mut segments = url
        .path_segments_mut()
        .map_err(|_| "web seed URL cannot be a base URL")?;
    segments.pop_if_empty().push(torrent_name);
    for component in file_path {
        segments.push(component);
    }
    drop(segments);
    Ok(url)
}

fn parse_content_range(value: &str) -> Result<(u64, u64), Box<dyn Error>> {
    let range = value
        .strip_prefix("bytes ")
        .ok_or("web seed Content-Range must use bytes")?;
    let (range, total) = range
        .split_once('/')
        .ok_or("web seed Content-Range is malformed")?;
    let (start, end) = range
        .split_once('-')
        .ok_or("web seed Content-Range is malformed")?;
    let start = start.parse::<u64>()?;
    let end = end.parse::<u64>()?;
    if end < start {
        return Err("web seed Content-Range end precedes start".into());
    }
    if total != "*" && total.parse::<u64>()? <= end {
        return Err("web seed Content-Range exceeds file length".into());
    }
    Ok((start, end))
}

async fn fetch_web_seed_range(
    client: &reqwest::Client,
    url: url::Url,
    start: u64,
    length: u64,
) -> Result<Vec<u8>, Box<dyn Error>> {
    if length == 0 {
        return Ok(Vec::new());
    }
    let end = start
        .checked_add(length - 1)
        .ok_or("web seed byte range overflow")?;
    let response = client
        .get(url)
        .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
        .send()
        .await?;
    if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
        return Err(format!(
            "web seed returned status {}, expected 206",
            response.status().as_u16()
        )
        .into());
    }
    let content_range = response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .ok_or("web seed response is missing Content-Range")?
        .to_str()?;
    if parse_content_range(content_range)? != (start, end) {
        return Err("web seed returned the wrong Content-Range".into());
    }
    if response
        .content_length()
        .is_some_and(|actual| actual != length)
    {
        return Err("web seed returned the wrong Content-Length".into());
    }
    let expected_length = usize::try_from(length)?;
    let mut response = response;
    let mut body = Vec::with_capacity(expected_length);
    while let Some(chunk) = response.chunk().await? {
        if body.len().saturating_add(chunk.len()) > expected_length {
            return Err("web seed response exceeds the requested range".into());
        }
        body.extend_from_slice(&chunk);
    }
    if body.len() != expected_length {
        return Err("web seed response is shorter than the requested range".into());
    }
    Ok(body)
}

async fn fetch_web_seed_piece(
    client: &reqwest::Client,
    base_url: &str,
    file: &FileItem,
    piece_index: usize,
) -> Result<(Vec<u8>, u64), Box<dyn Error>> {
    file.init_piece_to_files_map();
    let chunks = file
        .piece_to_files_map
        .get()
        .and_then(|map| map.get(&(piece_index as u64)))
        .ok_or("piece index out of range")?;
    let multi_file = matches!(file.metainfo.info.file_info, MetainfoFile::Directory(_));
    let mut piece = Vec::new();
    let mut downloaded = 0_u64;
    for chunk in chunks {
        let (path, padding) = match &file.metainfo.info.file_info {
            MetainfoFile::File(_) => (&[][..], false),
            MetainfoFile::Directory(directory) => {
                let entry = directory
                    .files
                    .get(chunk.file_index())
                    .ok_or("web seed file index out of range")?;
                (entry.path.as_slice(), entry.attributes.padding)
            }
        };
        if padding {
            piece.resize(
                piece
                    .len()
                    .checked_add(usize::try_from(chunk.length())?)
                    .ok_or("web seed piece length overflow")?,
                0,
            );
            continue;
        }
        let url = build_web_seed_file_url(base_url, &file.metainfo.info.name, path, multi_file)?;
        let bytes = fetch_web_seed_range(client, url, chunk.file_offset(), chunk.length()).await?;
        downloaded = downloaded
            .checked_add(chunk.length())
            .ok_or("web seed downloaded byte count overflow")?;
        piece.extend_from_slice(&bytes);
    }
    Ok((piece, downloaded))
}

pub async fn download_from_web_seeds(
    client: &reqwest::Client,
    seed_urls: &[String],
    file: &mut FileItem,
    hybrid_v2: Option<&MetainfoV2>,
) -> Result<usize, Box<dyn Error>> {
    let mut discarded = HashSet::new();
    let mut completed = 0;
    for piece_index in 0..file.finished_pieces.len() {
        if !file.selected_pieces[piece_index] || file.finished_pieces[piece_index] {
            continue;
        }
        for seed_url in seed_urls {
            if discarded.contains(seed_url) {
                continue;
            }
            let (piece, downloaded_bytes) = match fetch_web_seed_piece(
                client,
                seed_url,
                file,
                piece_index,
            )
            .await
            {
                Ok(piece) => piece,
                Err(error) => {
                    tracing::debug!(%error, seed = %seed_url, piece_index, "web seed range request failed");
                    continue;
                }
            };
            let piece_index_wire = u32::try_from(piece_index)?;
            let piece = match verify_http_seed_piece(file, hybrid_v2, piece_index_wire, piece) {
                Ok(piece) => piece,
                Err(error) => {
                    discarded.insert(seed_url.clone());
                    tracing::warn!(%error, seed = %seed_url, piece_index, "discarding web seed after piece hash failure");
                    continue;
                }
            };
            FileManager::verify_and_write_piece_with_downloaded_bytes(
                file,
                u64::from(piece_index_wire),
                &piece,
                downloaded_bytes,
            )
            .await?;
            completed += 1;
            break;
        }
    }
    Ok(completed)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::bittorrent_value::BittorrentValue;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn metadata_accepts_single_or_list_and_ignores_unsupported_protocols() {
        let single = BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([(
            "url-list".to_owned(),
            BittorrentValue::Bytes(b"https://seed.example/file.bin".to_vec()),
        )])))
        .encode();
        assert_eq!(
            parse_web_seed_urls(&single).unwrap(),
            ["https://seed.example/file.bin"]
        );

        let list = BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([(
            "url-list".to_owned(),
            BittorrentValue::List(vec![
                BittorrentValue::String("ftp://seed.example/file.bin".to_owned()),
                BittorrentValue::String("http://seed.example/file.bin".to_owned()),
            ]),
        )])))
        .encode();
        assert_eq!(
            parse_web_seed_urls(&list).unwrap(),
            ["http://seed.example/file.bin"]
        );
    }

    #[test]
    fn metadata_rejects_wrong_shapes_and_invalid_http_urls() {
        let wrong_shape = BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([(
            "url-list".to_owned(),
            BittorrentValue::Integer(1),
        )])))
        .encode();
        assert!(parse_web_seed_urls(&wrong_shape).is_err());

        let fragment = BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([(
            "url-list".to_owned(),
            BittorrentValue::String("https://seed.example/file#part".to_owned()),
        )])))
        .encode();
        assert_eq!(
            parse_web_seed_urls(&fragment).unwrap_err().to_string(),
            "web seed URL must not contain a fragment"
        );
    }

    #[test]
    fn single_file_url_uses_complete_url_or_appends_name_to_directory() {
        assert_eq!(
            build_web_seed_file_url(
                "https://seed.example/download/file.bin?token=one",
                "ignored.bin",
                &[],
                false,
            )
            .unwrap()
            .as_str(),
            "https://seed.example/download/file.bin?token=one"
        );
        assert_eq!(
            build_web_seed_file_url(
                "https://seed.example/download/",
                "space name.bin",
                &[],
                false,
            )
            .unwrap()
            .as_str(),
            "https://seed.example/download/space%20name.bin"
        );
    }

    #[test]
    fn multi_file_url_appends_torrent_name_and_file_path() {
        assert_eq!(
            build_web_seed_file_url(
                "https://seed.example/pub/",
                "release",
                &["docs".to_owned(), "read me.txt".to_owned()],
                true,
            )
            .unwrap()
            .as_str(),
            "https://seed.example/pub/release/docs/read%20me.txt"
        );
    }

    #[test]
    fn content_range_requires_exact_valid_byte_interval() {
        assert_eq!(parse_content_range("bytes 10-19/100").unwrap(), (10, 19));
        assert!(parse_content_range("items 10-19/100").is_err());
        assert!(parse_content_range("bytes 19-10/100").is_err());
        assert!(parse_content_range("bytes 10-19/19").is_err());
    }

    #[tokio::test]
    async fn range_request_requires_matching_206_response() {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let length = stream.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..length]);
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains("range: bytes=2-5\r\n")
            );
            stream
                .write_all(
                    b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 2-5/8\r\nContent-Length: 4\r\nConnection: close\r\n\r\ncdef",
                )
                .await
                .unwrap();
        });
        let body = fetch_web_seed_range(
            &reqwest::Client::builder().no_proxy().build().unwrap(),
            url::Url::parse(&format!("http://{address}/file")).unwrap(),
            2,
            4,
        )
        .await
        .unwrap();
        server.await.unwrap();
        assert_eq!(body, b"cdef");
    }
}
