use std::collections::HashSet;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use url::Url;

pub const MAX_PUBLIC_TRACKER_LIST_BYTES: usize = 256 * 1024;
pub const MAX_TRACKER_URL_BYTES: usize = 2 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicTrackerListError {
    InvalidUtf8,
    ListTooLarge,
}

impl fmt::Display for PublicTrackerListError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUtf8 => formatter.write_str("public tracker list must be UTF-8"),
            Self::ListTooLarge => formatter.write_str("public tracker list exceeds the size limit"),
        }
    }
}

impl Error for PublicTrackerListError {}

pub trait PublicTrackerListClient {
    fn get_limited(
        &self,
        url: Url,
        max_bytes: usize,
    ) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send;
}

pub struct ReqwestPublicTrackerListClient {
    client: reqwest::Client,
}

impl Default for ReqwestPublicTrackerListClient {
    fn default() -> Self {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::custom(|attempt| {
                if attempt.url().scheme() == "https" {
                    attempt.follow()
                } else {
                    attempt.stop()
                }
            }))
            .build()
            .expect("reqwest client configuration must be valid");
        Self { client }
    }
}

impl PublicTrackerListClient for ReqwestPublicTrackerListClient {
    async fn get_limited(&self, url: Url, max_bytes: usize) -> Result<Vec<u8>, Box<dyn Error>> {
        let response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if !response.status().is_success() || response.url().scheme() != "https" {
            return Err(
                format!("public tracker list request returned {}", response.status()).into(),
            );
        }
        if response
            .content_length()
            .is_some_and(|length| usize::try_from(length).map_or(true, |length| length > max_bytes))
        {
            return Err(PublicTrackerListError::ListTooLarge.into());
        }
        let mut response = response;
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            if body.len().saturating_add(chunk.len()) > max_bytes {
                return Err(PublicTrackerListError::ListTooLarge.into());
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }
}

pub fn parse_public_tracker_list_source(source: &str) -> Result<Url, Box<dyn Error>> {
    let url = Url::parse(source)?;
    if url.scheme() != "https" {
        return Err("public tracker list source must use HTTPS".into());
    }
    if url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(
            "public tracker list source must have a host and no credentials or fragment".into(),
        );
    }
    Ok(url)
}

pub async fn download_public_tracker_list<C: PublicTrackerListClient>(
    client: &C,
    source: &str,
    timeout: Duration,
) -> Result<Vec<String>, Box<dyn Error>> {
    let url = parse_public_tracker_list_source(source)?;
    let body = tokio::time::timeout(
        timeout,
        client.get_limited(url, MAX_PUBLIC_TRACKER_LIST_BYTES),
    )
    .await
    .map_err(|_| "public tracker list request timed out")??;
    Ok(parse_public_tracker_list(&body)?)
}

pub fn append_public_tracker_tier(
    tracker_tiers: &mut Vec<Vec<String>>,
    public_trackers: &[String],
    private: bool,
) -> usize {
    if private {
        return 0;
    }
    let mut seen = tracker_tiers
        .iter()
        .flatten()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    let tier = public_trackers
        .iter()
        .filter(|tracker| seen.insert(tracker.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    let added = tier.len();
    if !tier.is_empty() {
        tracker_tiers.push(tier);
    }
    added
}

pub fn parse_public_tracker_list(body: &[u8]) -> Result<Vec<String>, PublicTrackerListError> {
    if body.len() > MAX_PUBLIC_TRACKER_LIST_BYTES {
        return Err(PublicTrackerListError::ListTooLarge);
    }

    let text = std::str::from_utf8(body).map_err(|_| PublicTrackerListError::InvalidUtf8)?;
    let mut seen = HashSet::new();
    let mut trackers = Vec::new();

    for line in text.lines() {
        let candidate = line.trim();
        if candidate.is_empty()
            || candidate.starts_with('#')
            || candidate.len() > MAX_TRACKER_URL_BYTES
            || !is_supported_tracker_url(candidate)
            || !seen.insert(candidate.to_owned())
        {
            continue;
        }

        trackers.push(candidate.to_owned());
    }

    Ok(trackers)
}

fn is_supported_tracker_url(candidate: &str) -> bool {
    let Ok(url) = Url::parse(candidate) else {
        return false;
    };
    if url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return false;
    }

    match url.scheme() {
        "http" | "https" | "ws" | "wss" => true,
        "udp" => url.port().is_some(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    struct MockClient {
        response: Result<Vec<u8>, &'static str>,
        urls: Mutex<Vec<Url>>,
    }

    impl PublicTrackerListClient for MockClient {
        async fn get_limited(
            &self,
            url: Url,
            _max_bytes: usize,
        ) -> Result<Vec<u8>, Box<dyn Error>> {
            self.urls.lock().unwrap().push(url);
            self.response.clone().map_err(Into::into)
        }
    }

    #[test]
    fn parses_supported_trackers_and_ignores_comments_invalid_urls_and_duplicates() {
        let body = concat!(
            "# refreshed daily\n",
            "https://tracker.example/announce\n",
            "\n",
            "udp://tracker.example:6969/announce\r\n",
            "ftp://tracker.example/announce\n",
            "not a url\n",
            "https://fragment.example/announce#ignored\n",
            "https://tracker.example/announce\n",
        );

        assert_eq!(
            parse_public_tracker_list(body.as_bytes()).unwrap(),
            vec![
                "https://tracker.example/announce",
                "udp://tracker.example:6969/announce",
            ]
        );
    }

    #[test]
    fn parses_webtorrent_tracker_urls() {
        assert_eq!(
            parse_public_tracker_list(b"wss://tracker.example/announce\n").unwrap(),
            ["wss://tracker.example/announce"]
        );
    }

    #[test]
    fn rejects_non_utf8_and_oversized_input() {
        assert_eq!(
            parse_public_tracker_list(&[0xff]).unwrap_err(),
            PublicTrackerListError::InvalidUtf8
        );

        let oversized = vec![b'a'; MAX_PUBLIC_TRACKER_LIST_BYTES + 1];
        assert_eq!(
            parse_public_tracker_list(&oversized).unwrap_err(),
            PublicTrackerListError::ListTooLarge
        );
    }

    #[test]
    fn ignores_oversized_lines_without_capping_the_number_of_trackers() {
        let mut body = format!(
            "https://tracker.example/{}\n",
            "a".repeat(MAX_TRACKER_URL_BYTES)
        );
        for index in 0..=288 {
            body.push_str(&format!("https://tracker{index}.example/announce\n"));
        }

        let trackers = parse_public_tracker_list(body.as_bytes()).unwrap();

        assert_eq!(trackers.len(), 289);
        assert_eq!(trackers[0], "https://tracker0.example/announce");
        assert_eq!(
            trackers.last().unwrap(),
            &format!("https://tracker{}.example/announce", 288)
        );
    }

    #[tokio::test]
    async fn downloads_https_list_through_injected_client() {
        let client = MockClient {
            response: Ok(b"https://tracker.example/announce\n".to_vec()),
            urls: Mutex::new(Vec::new()),
        };

        assert_eq!(
            download_public_tracker_list(
                &client,
                "https://lists.example/best.txt",
                Duration::from_secs(1)
            )
            .await
            .unwrap(),
            vec!["https://tracker.example/announce"]
        );
        assert_eq!(
            client.urls.lock().unwrap().as_slice(),
            [Url::parse("https://lists.example/best.txt").unwrap()]
        );
    }

    #[tokio::test]
    async fn reqwest_transport_errors_do_not_expose_the_source_url_query() {
        let client = ReqwestPublicTrackerListClient::default();
        let secret = "public-list-passkey";
        let url = Url::parse(&format!("ftp://lists.example/best.txt?passkey={secret}")).unwrap();

        let error = client
            .get_limited(url.clone(), MAX_PUBLIC_TRACKER_LIST_BYTES)
            .await
            .unwrap_err();
        let display = error.to_string();
        let debug = format!("{error:?}");

        for rendered in [display, debug] {
            assert!(!rendered.contains(secret), "leaked secret in {rendered}");
            assert!(!rendered.contains("passkey"), "leaked query in {rendered}");
            assert!(
                !rendered.contains(url.as_str()),
                "leaked source URL in {rendered}"
            );
        }
    }

    #[test]
    fn list_source_requires_safe_https_url() {
        assert!(parse_public_tracker_list_source("https://lists.example/best.txt").is_ok());
        for invalid in [
            "http://lists.example/best.txt",
            "https://user:secret@lists.example/best.txt",
            "https://lists.example/best.txt#fragment",
            "not a URL",
        ] {
            assert!(
                parse_public_tracker_list_source(invalid).is_err(),
                "accepted {invalid}"
            );
        }
    }

    #[test]
    fn appends_one_fallback_tier_without_duplicates_and_skips_private_torrents() {
        let original = "https://original.example/announce".to_owned();
        let extra = "udp://public.example:6969/announce".to_owned();
        let public = vec![original.clone(), extra.clone()];
        let mut tiers = vec![vec![original.clone()]];

        assert_eq!(append_public_tracker_tier(&mut tiers, &public, false), 1);
        assert_eq!(tiers, vec![vec![original.clone()], vec![extra]]);

        let mut private_tiers = vec![vec![original]];
        assert_eq!(
            append_public_tracker_tier(&mut private_tiers, &public, true),
            0
        );
        assert_eq!(private_tiers.len(), 1);
    }
}
