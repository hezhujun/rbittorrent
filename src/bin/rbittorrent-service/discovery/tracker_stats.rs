use futures_util::{StreamExt, stream};
use rbittorrent::tracker::{scrape::scrape, tracker_manager::redact_tracker_url};
use serde::Serialize;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, Semaphore},
    time::Instant,
};

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TrackerStats {
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    pub source: Option<String>,
    pub checked_at: Option<u64>,
    pub retry_at: Option<u64>,
    pub status: &'static str,
}
impl TrackerStats {
    pub(crate) fn unknown(status: &'static str) -> Self {
        Self {
            seeders: None,
            leechers: None,
            source: None,
            checked_at: None,
            retry_at: None,
            status,
        }
    }
}
struct Cached {
    expires: Instant,
    stats: TrackerStats,
}
type Key = (String, Vec<String>);
type Entry = Arc<Mutex<Option<Cached>>>;

#[derive(Clone)]
pub(crate) struct TrackerStatsCache {
    entries: Arc<Mutex<HashMap<Key, Entry>>>,
    slots: Arc<Semaphore>,
    client: reqwest::Client,
}
impl Default for TrackerStatsCache {
    fn default() -> Self {
        Self {
            entries: Arc::default(),
            slots: Arc::new(Semaphore::new(2)),
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(3))
                .build()
                .expect("Tracker scrape HTTP client"),
        }
    }
}
impl TrackerStatsCache {
    pub(crate) async fn query(
        &self,
        id: String,
        hash: [u8; 20],
        trackers: Vec<String>,
    ) -> TrackerStats {
        let mut seen = std::collections::HashSet::new();
        let trackers: Vec<_> = trackers
            .into_iter()
            .filter(|url| seen.insert(url.clone()))
            .filter(|url| {
                url.starts_with("http://")
                    || url.starts_with("https://")
                    || url.starts_with("udp://")
            })
            .take(16)
            .collect();
        if trackers.is_empty() {
            return TrackerStats::unknown("no_trackers");
        }
        let entry = {
            let mut entries = self.entries.lock().await;
            entries.retain(|_, entry| {
                Arc::strong_count(entry) > 1
                    || entry.try_lock().map_or(true, |cached| {
                        cached
                            .as_ref()
                            .is_some_and(|cached| cached.expires > Instant::now())
                    })
            });
            let key = (id, trackers.clone());
            if !entries.contains_key(&key) && entries.len() >= 256 {
                return TrackerStats::unknown("busy");
            }
            entries.entry(key).or_default().clone()
        };
        // Only requests for this exact torrent/configuration wait together.
        let mut cached = entry.lock().await;
        if let Some(cached) = cached
            .as_ref()
            .filter(|cached| cached.expires > Instant::now())
        {
            return cached.stats.clone();
        }
        let Ok(_slot) = self.slots.try_acquire() else {
            return TrackerStats::unknown("busy");
        };
        let now = rbittorrent::discovery::worker::now();
        let mut stats = TrackerStats::unknown("unknown");
        stats.checked_at = Some(now);
        stats.retry_at = Some(now + 60);
        // Reserve the failure cooldown before network I/O, including cancellation.
        *cached = Some(Cached {
            expires: Instant::now() + Duration::from_secs(60),
            stats: stats.clone(),
        });
        let mut requests = stream::iter(trackers)
            .map(|url| {
                let client = &self.client;
                async move {
                    let counts =
                        tokio::time::timeout(Duration::from_secs(3), scrape(client, &url, hash))
                            .await
                            .ok()
                            .flatten();
                    (url, counts)
                }
            })
            .buffer_unordered(4);
        let deadline = Instant::now() + Duration::from_secs(6);
        while let Ok(Some((url, Some(counts)))) = tokio::time::timeout_at(deadline, async {
            while let Some((url, counts)) = requests.next().await {
                if counts.is_some() {
                    return Some((url, counts));
                }
            }
            None
        })
        .await
        {
            let source = redact_tracker_url(&url);
            if stats.seeders.is_none_or(|best| counts.seeders > best)
                || stats.seeders == Some(counts.seeders)
                    && stats.source.as_ref().is_some_and(|best| source < *best)
            {
                stats.seeders = Some(counts.seeders);
                stats.leechers = counts.leechers;
                stats.source = Some(source);
                stats.status = "ok";
            }
        }
        let now = rbittorrent::discovery::worker::now();
        let ttl = if stats.seeders.is_some() { 300 } else { 60 };
        stats.checked_at = Some(now);
        stats.retry_at = Some(now + ttl);
        *cached = Some(Cached {
            expires: Instant::now() + Duration::from_secs(ttl),
            stats: stats.clone(),
        });
        stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn tracker(
        seeders: Option<u32>,
    ) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/announce?passkey=secret",
            listener.local_addr().unwrap()
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buffer = [0; 4096];
                assert!(socket.read(&mut buffer).await.unwrap() > 0);
                count.fetch_add(1, Ordering::SeqCst);
                let mut body = b"d5:filesd20:".to_vec();
                body.extend_from_slice(&[7; 20]);
                if let Some(seeders) = seeders {
                    body.extend_from_slice(
                        format!("d8:completei{seeders}e10:incompletei4eeee").as_bytes(),
                    );
                } else {
                    body.extend_from_slice(b"deee");
                }
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(header.as_bytes()).await.unwrap();
                socket.write_all(&body).await.unwrap();
            }
        });
        (url, calls, task)
    }

    #[tokio::test]
    async fn cache_coalesces_requests_and_keeps_real_zero_until_expiry() {
        let (url, calls, server) = tracker(Some(0)).await;
        let cache = TrackerStatsCache::default();
        let urls = vec![url.clone(), url.clone()];
        let (a, b) = tokio::join!(
            cache.query("a".into(), [7; 20], urls.clone()),
            cache.query("a".into(), [7; 20], urls)
        );
        assert_eq!(a.seeders, Some(0));
        assert_eq!(b.seeders, Some(0));
        assert_eq!(a.retry_at.unwrap() - a.checked_at.unwrap(), 300);
        assert!(!a.source.unwrap().contains("secret"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            cache
                .query("a".into(), [7; 20], vec![url.clone()])
                .await
                .seeders,
            Some(0)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(301)).await;
        tokio::time::resume();
        assert_eq!(
            cache.query("a".into(), [7; 20], vec![url]).await.seeders,
            Some(0)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn multiple_trackers_take_maximum_and_its_source_without_summing() {
        let (a, _, one) = tracker(Some(4)).await;
        let (b, _, two) = tracker(Some(9)).await;
        let (bad, _, three) = tracker(None).await;
        let stats = TrackerStatsCache::default()
            .query("a".into(), [7; 20], vec![a, b.clone(), bad])
            .await;
        assert_eq!(stats.seeders, Some(9));
        assert_eq!(stats.leechers, Some(4));
        assert_eq!(stats.source, Some(redact_tracker_url(&b)));
        for server in [one, two, three] {
            server.abort();
            let _ = server.await;
        }
    }

    #[tokio::test]
    async fn missing_counts_are_unknown_and_negative_cached() {
        let (url, calls, server) = tracker(None).await;
        let cache = TrackerStatsCache::default();
        let result = cache.query("a".into(), [7; 20], vec![url.clone()]).await;
        assert_eq!(result.status, "unknown");
        assert_eq!(result.seeders, None);
        assert_eq!(result.retry_at.unwrap() - result.checked_at.unwrap(), 60);
        cache.query("a".into(), [7; 20], vec![url]).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn query_budget_rejects_excess_work_and_cancellation_keeps_cooldown() {
        let cache = TrackerStatsCache::default();
        let permits = cache.slots.acquire_many(2).await.unwrap();
        let urls = vec!["http://127.0.0.1:1/announce".to_owned()];
        assert_eq!(cache.query("a".into(), [7; 20], urls).await.status, "busy");
        drop(permits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", listener.local_addr().unwrap());
        let query = tokio::spawn({
            let cache = cache.clone();
            let url = url.clone();
            async move { cache.query("cancel".into(), [7; 20], vec![url]).await }
        });
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = [0; 4096];
        assert!(socket.read(&mut buffer).await.unwrap() > 0);
        query.abort();
        let _ = query.await;
        let result = cache.query("cancel".into(), [7; 20], vec![url]).await;
        assert_eq!(result.status, "unknown");
        assert!(result.checked_at.is_some());
        assert!(
            tokio::time::timeout(Duration::from_millis(25), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn overall_query_deadline_is_bounded_even_with_many_stalled_trackers() {
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = socket.local_addr().unwrap();
        let urls = (0..16)
            .map(|i| format!("udp://{address}/announce#{i}"))
            .collect();
        let cache = TrackerStatsCache::default();
        tokio::time::pause();
        let start = Instant::now();
        assert_eq!(
            cache.query("a".into(), [7; 20], urls).await.status,
            "unknown"
        );
        // Tokio timers round up to their millisecond resolution.
        assert!(start.elapsed() <= Duration::from_millis(6001));
    }
}
