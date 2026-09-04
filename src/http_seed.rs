use std::error::Error;
use std::fmt::Write;
use std::time::Duration;

#[derive(Debug, Eq, PartialEq)]
pub enum HttpSeedResponse {
    Piece(Vec<u8>),
    RetryAfter(Duration),
}

pub fn build_http_seed_url(
    base_url: &str,
    info_hash: [u8; 20],
    piece_index: u32,
) -> Result<url::Url, Box<dyn Error>> {
    let mut url = url::Url::parse(base_url)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("HTTP seed URL must use http or https".into());
    }
    if url.host().is_none() {
        return Err("HTTP seed URL must contain a host".into());
    }
    if url.fragment().is_some() {
        return Err("HTTP seed URL must not contain a fragment".into());
    }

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
}
