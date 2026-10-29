//! Read-only, single-hash Tracker statistics. Callers supply an overall timeout.
use crate::bencode::BencodeValue;
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScrapeCounts {
    pub seeders: u32,
    pub leechers: Option<u32>,
}

/// Unsupported endpoints, missing counts and invalid replies remain unknown.
/// No announce is sent, so inspecting statistics never registers a fake peer.
pub async fn scrape(
    client: &reqwest::Client,
    tracker: &str,
    hash: [u8; 20],
) -> Option<ScrapeCounts> {
    let url = Url::parse(tracker).ok()?;
    match url.scheme() {
        "http" | "https" => http_scrape(client, url, hash).await,
        "udp" => udp_scrape(url, hash).await,
        _ => None,
    }
}

fn scrape_url(mut url: Url, hash: [u8; 20]) -> Option<Url> {
    let path = url.path();
    let (parent, last) = path.rsplit_once('/')?;
    let suffix = last.strip_prefix("announce")?;
    let path = format!("{parent}/scrape{suffix}");
    url.set_path(&path);
    url.set_fragment(None);
    // Encode every byte, including ASCII delimiters and non-UTF8 hashes.
    let encoded: String = hash.iter().map(|byte| format!("%{byte:02X}")).collect();
    let query = match url.query() {
        Some(query) if !query.is_empty() => format!("{query}&info_hash={encoded}"),
        _ => format!("info_hash={encoded}"),
    };
    url.set_query(Some(&query));
    Some(url)
}

async fn http_scrape(client: &reqwest::Client, url: Url, hash: [u8; 20]) -> Option<ScrapeCounts> {
    let mut response = client.get(scrape_url(url, hash)?).send().await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    const LIMIT: usize = 256 * 1024;
    if response
        .content_length()
        .is_some_and(|size| size > LIMIT as u64)
    {
        return None;
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if chunk.len() > LIMIT.saturating_sub(bytes.len()) {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    parse_http_counts(&bytes, hash)
}

fn parse_http_counts(bytes: &[u8], hash: [u8; 20]) -> Option<ScrapeCounts> {
    let BencodeValue::Dict(mut root) = BencodeValue::decode(bytes).ok()? else {
        return None;
    };
    if root.contains_key(b"failure reason".as_slice()) {
        return None;
    }
    let BencodeValue::Dict(mut files) = root.remove(b"files".as_slice())? else {
        return None;
    };
    let BencodeValue::Dict(counts) = files.remove(hash.as_slice())? else {
        return None;
    };
    let count = |key: &[u8]| match counts.get(key) {
        Some(BencodeValue::Integer(value)) => u32::try_from(*value).ok(),
        _ => None,
    };
    Some(ScrapeCounts {
        seeders: count(b"complete")?,
        leechers: count(b"incomplete"),
    })
}

async fn udp_scrape(url: Url, hash: [u8; 20]) -> Option<ScrapeCounts> {
    // BEP 41 passkey URL extensions are announce-only; do not silently omit them.
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || !matches!(url.path(), "" | "/" | "/announce" | "/announce/")
    {
        return None;
    }
    let host = url.host_str()?.trim_matches(['[', ']']);
    let address = tokio::net::lookup_host((host, url.port()?))
        .await
        .ok()?
        .next()?;
    let socket = tokio::net::UdpSocket::bind(if address.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    })
    .await
    .ok()?;
    socket.connect(address).await.ok()?;
    let connect_id: u32 = rand::random();
    let mut request = Vec::from(super::udp::UDP_TRACKER_PROTOCOL_ID.to_be_bytes());
    request.extend_from_slice(&0u32.to_be_bytes());
    request.extend_from_slice(&connect_id.to_be_bytes());
    socket.send(&request).await.ok()?;
    let mut buffer = [0u8; 2048];
    let size = receive(&socket, &mut buffer, connect_id, 0).await?;
    if size < 16 {
        return None;
    }
    let scrape_id: u32 = rand::random();
    let mut request = buffer[8..16].to_vec();
    request.extend_from_slice(&2u32.to_be_bytes());
    request.extend_from_slice(&scrape_id.to_be_bytes());
    request.extend_from_slice(&hash);
    socket.send(&request).await.ok()?;
    let size = receive(&socket, &mut buffer, scrape_id, 2).await?;
    if size != 20 {
        return None;
    }
    Some(ScrapeCounts {
        seeders: u32::from_be_bytes(buffer[8..12].try_into().ok()?),
        leechers: Some(u32::from_be_bytes(buffer[16..20].try_into().ok()?)),
    })
}

async fn receive(
    socket: &tokio::net::UdpSocket,
    buffer: &mut [u8],
    id: u32,
    action: u32,
) -> Option<usize> {
    loop {
        let size = socket.recv(buffer).await.ok()?;
        if size < 8 || buffer[4..8] != id.to_be_bytes() {
            continue;
        }
        return (buffer[..4] == action.to_be_bytes()).then_some(size);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode::BencodeValue as B;
    use std::{collections::BTreeMap, time::Duration};

    fn body(hash: [u8; 20], complete: B) -> Vec<u8> {
        B::Dict(BTreeMap::from([(
            b"files".to_vec(),
            B::Dict(BTreeMap::from([(
                hash.to_vec(),
                B::Dict(BTreeMap::from([
                    (b"complete".to_vec(), complete),
                    (b"incomplete".to_vec(), B::Integer(4)),
                ])),
            )])),
        )]))
        .encode()
    }

    #[test]
    fn scrape_url_preserves_suffix_and_query_and_encodes_raw_hash() {
        let url = scrape_url(
            Url::parse("https://tracker.example/path/announce.php?key=secret").unwrap(),
            [0xff; 20],
        )
        .unwrap();
        assert_eq!(url.path(), "/path/scrape.php");
        assert_eq!(
            url.query().unwrap(),
            format!("key=secret&info_hash={}", "%FF".repeat(20))
        );
        assert!(
            scrape_url(
                Url::parse("https://tracker.example/other").unwrap(),
                [0; 20]
            )
            .is_none()
        );
    }

    #[test]
    fn http_counts_require_exact_hash_and_valid_seeder_count_including_zero() {
        for count in [0, 12, u32::MAX as i64] {
            assert_eq!(
                parse_http_counts(&body([255; 20], B::Integer(count)), [255; 20]),
                Some(ScrapeCounts {
                    seeders: count as u32,
                    leechers: Some(4)
                })
            );
        }
        for count in [
            B::Integer(-1),
            B::Integer(u32::MAX as i64 + 1),
            B::String(b"12".to_vec()),
        ] {
            assert!(parse_http_counts(&body([1; 20], count), [1; 20]).is_none());
        }
        assert!(parse_http_counts(&body([1; 20], B::Integer(8)), [2; 20]).is_none());
        assert!(parse_http_counts(b"d5:filesdee", [1; 20]).is_none());
    }

    #[tokio::test]
    async fn http_request_is_scrape_only_and_rejects_oversized_reply() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for oversized in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buffer = [0; 4096];
                let n = socket.read(&mut buffer).await.unwrap();
                let request = String::from_utf8_lossy(&buffer[..n]);
                assert!(request.starts_with("GET /scrape?info_hash="));
                assert!(!request.contains("peer_id="));
                let body = body([1; 20], B::Integer(0));
                let length = if oversized { 262145 } else { body.len() };
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
                if !oversized {
                    socket.write_all(&body).await.unwrap();
                }
            });
            let result = scrape(
                &reqwest::Client::new(),
                &format!("http://{addr}/announce"),
                [1; 20],
            )
            .await;
            assert_eq!(result.map(|c| c.seeders), (!oversized).then_some(0));
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn udp_scrape_matches_transactions_ignores_stale_and_keeps_socket() {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = server.local_addr().unwrap();
        let responder = tokio::spawn(async move {
            let mut buffer = [0; 128];
            let (n, source) = server.recv_from(&mut buffer).await.unwrap();
            assert_eq!(n, 16);
            assert_eq!(
                &buffer[..8],
                &super::super::udp::UDP_TRACKER_PROTOCOL_ID.to_be_bytes()
            );
            let mut response = 0u32.to_be_bytes().to_vec();
            response.extend_from_slice(&buffer[12..16]);
            response.extend_from_slice(&123u64.to_be_bytes());
            server.send_to(&response, source).await.unwrap();
            let (n, next_source) = server.recv_from(&mut buffer).await.unwrap();
            assert_eq!(source, next_source);
            assert_eq!(n, 36);
            assert_eq!(&buffer[..8], &123u64.to_be_bytes());
            assert_eq!(&buffer[8..12], &2u32.to_be_bytes());
            assert_eq!(&buffer[16..36], &[7; 20]);
            let transaction = buffer[12..16].to_vec();
            let mut stale = 2u32.to_be_bytes().to_vec();
            stale.extend_from_slice(&[0; 4]);
            stale.extend_from_slice(&[0; 12]);
            if transaction != [0; 4] {
                server.send_to(&stale, source).await.unwrap();
            }
            let mut response = 2u32.to_be_bytes().to_vec();
            response.extend_from_slice(&transaction);
            for count in [9u32, 100, 3] {
                response.extend_from_slice(&count.to_be_bytes());
            }
            server.send_to(&response, source).await.unwrap();
        });
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            scrape(
                &reqwest::Client::new(),
                &format!("udp://{address}/announce"),
                [7; 20],
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            result,
            Some(ScrapeCounts {
                seeders: 9,
                leechers: Some(3)
            })
        );
        responder.await.unwrap();
    }
}
