use std::collections::BTreeMap;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use url::Url;

use super::tracker_manager::redact_tracker_url;

const MAX_SAVED_TRACKERS: usize = 4096;
const STALE_AFTER_SECONDS: u64 = 30 * 24 * 60 * 60;
const EVICT_AFTER_FAILURES: u32 = 5;
const RETRY_DELAYS_SECONDS: [u64; 4] = [60, 5 * 60, 15 * 60, 60 * 60];
static TRACKER_REGISTRY_WRITE_LOCK: Lazy<Mutex<()>> = Lazy::new(|| Mutex::new(()));

async fn prepare_sensitive_file_for_read(path: &Path) -> Result<(), Box<dyn Error>> {
    let legacy_temporary = path.with_extension("trackers.tmp");
    match tokio::fs::symlink_metadata(&legacy_temporary).await {
        Ok(metadata) if metadata.file_type().is_symlink() || metadata.is_file() => {
            tokio::fs::remove_file(&legacy_temporary).await?;
        }
        Ok(_) => return Err("legacy tracker temporary path is not a regular file".into()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
            return Err("tracker registry is not a regular file".into());
        }
        Ok(_) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;

                tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await?;
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SavedTracker {
    pub url: String,
    pub last_successful_at: u64,
    #[serde(default)]
    pub consecutive_failures: u32,
    #[serde(default)]
    pub retry_after: u64,
}

pub struct TrackerRegistry {
    path: PathBuf,
}

impl TrackerRegistry {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn load(&self) -> Result<Vec<SavedTracker>, Box<dyn Error>> {
        let _guard = TRACKER_REGISTRY_WRITE_LOCK.lock().await;
        prepare_sensitive_file_for_read(&self.path).await?;
        let encoded = match tokio::fs::read(&self.path).await {
            Ok(encoded) => encoded,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        normalize(serde_json::from_slice(&encoded)?)
    }

    pub async fn load_available(&self, now: u64) -> Result<Vec<SavedTracker>, Box<dyn Error>> {
        Ok(self
            .load()
            .await?
            .into_iter()
            .filter(|tracker| tracker.retry_after <= now)
            .collect())
    }

    pub async fn retry_after(&self, tracker: &str) -> Result<Option<u64>, Box<dyn Error>> {
        Ok(self
            .load()
            .await?
            .into_iter()
            .find(|saved| saved.url == tracker)
            .map(|saved| saved.retry_after))
    }

    pub async fn record_success(
        &self,
        tracker: &str,
        successful_at: u64,
    ) -> Result<(), Box<dyn Error>> {
        validate_tracker_url(tracker)?;
        let _guard = TRACKER_REGISTRY_WRITE_LOCK.lock().await;
        prepare_sensitive_file_for_read(&self.path).await?;
        let mut saved = match tokio::fs::read(&self.path).await {
            Ok(encoded) => normalize(serde_json::from_slice(&encoded)?)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        if let Some(saved) = saved.iter_mut().find(|saved| saved.url == tracker) {
            saved.last_successful_at = saved.last_successful_at.max(successful_at);
            saved.consecutive_failures = 0;
            saved.retry_after = 0;
        } else {
            saved.push(SavedTracker {
                url: tracker.to_owned(),
                last_successful_at: successful_at,
                consecutive_failures: 0,
                retry_after: 0,
            });
        }
        let saved = normalize(saved)?;
        write_registry(&self.path, &saved).await?;
        Ok(())
    }

    pub async fn record_failure(
        &self,
        tracker: &str,
        failed_at: u64,
    ) -> Result<u64, Box<dyn Error>> {
        validate_tracker_url(tracker)?;
        let _guard = TRACKER_REGISTRY_WRITE_LOCK.lock().await;
        prepare_sensitive_file_for_read(&self.path).await?;
        let mut saved = match tokio::fs::read(&self.path).await {
            Ok(encoded) => normalize(serde_json::from_slice(&encoded)?)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        let failures = saved
            .iter()
            .find(|saved| saved.url == tracker)
            .map_or(1, |saved| saved.consecutive_failures.saturating_add(1));
        let retry_after = failed_at.saturating_add(retry_delay(failures));
        if let Some(entry) = saved.iter_mut().find(|saved| saved.url == tracker) {
            entry.consecutive_failures = failures;
            entry.retry_after = retry_after;
        } else {
            return Ok(retry_after);
        }
        saved.retain(|entry| {
            entry.consecutive_failures < EVICT_AFTER_FAILURES
                || failed_at.saturating_sub(entry.last_successful_at) < STALE_AFTER_SECONDS
        });
        let saved = normalize(saved)?;
        write_registry(&self.path, &saved).await?;
        Ok(retry_after)
    }

    pub async fn record_successes<'a>(
        &self,
        trackers: impl IntoIterator<Item = &'a String>,
        successful_at: u64,
    ) {
        for tracker in trackers {
            if let Err(error) = self.record_success(tracker, successful_at).await {
                tracing::warn!(
                    tracker = %redact_tracker_url(tracker),
                    %error,
                    "successful tracker could not be persisted"
                );
            }
        }
    }

    pub async fn record_successes_now<'a>(&self, trackers: impl IntoIterator<Item = &'a String>) {
        let successful_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_secs());
        self.record_successes(trackers, successful_at).await;
    }
}

fn normalize(trackers: Vec<SavedTracker>) -> Result<Vec<SavedTracker>, Box<dyn Error>> {
    let mut by_url = BTreeMap::<String, SavedTracker>::new();
    for tracker in trackers {
        validate_tracker_url(&tracker.url)?;
        by_url
            .entry(tracker.url.clone())
            .and_modify(|current| {
                if tracker.last_successful_at >= current.last_successful_at {
                    *current = tracker.clone();
                }
            })
            .or_insert(tracker);
    }
    let mut trackers = by_url.into_values().collect::<Vec<_>>();
    trackers.sort_by_key(|tracker| std::cmp::Reverse(tracker.last_successful_at));
    trackers.truncate(MAX_SAVED_TRACKERS);
    Ok(trackers)
}

pub(crate) fn retry_delay(consecutive_failures: u32) -> u64 {
    let index = usize::try_from(consecutive_failures.saturating_sub(1))
        .unwrap_or(usize::MAX)
        .min(RETRY_DELAYS_SECONDS.len() - 1);
    RETRY_DELAYS_SECONDS[index]
}

async fn write_registry(path: &Path, saved: &[SavedTracker]) -> Result<(), Box<dyn Error>> {
    let directory = path.parent().ok_or("tracker registry path has no parent")?;
    tokio::fs::create_dir_all(directory).await?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("trackers");
    let (temporary, mut file) = loop {
        let temporary = directory.join(format!(".{file_name}.{:016x}.tmp", rand::random::<u64>()));
        let mut options = tokio::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        options.mode(0o600);
        match options.open(&temporary).await {
            Ok(file) => break (temporary, file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    };
    let error = {
        let result: Result<(), Box<dyn Error>> = async {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;

                file.set_permissions(std::fs::Permissions::from_mode(0o600))
                    .await?;
            }
            file.write_all(&serde_json::to_vec_pretty(saved)?).await?;
            file.flush().await?;
            file.sync_data().await?;
            drop(file);
            tokio::fs::rename(&temporary, path).await?;
            Ok(())
        }
        .await;
        match result {
            Ok(()) => return Ok(()),
            Err(error) => error.to_string(),
        }
    };
    let _ = tokio::fs::remove_file(&temporary).await;
    Err(std::io::Error::other(error).into())
}

fn validate_tracker_url(candidate: &str) -> Result<(), Box<dyn Error>> {
    let url = Url::parse(candidate)?;
    if url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || !matches!(url.scheme(), "http" | "https" | "udp")
        || (url.scheme() == "udp" && url.port().is_none())
    {
        return Err("saved tracker URL is invalid".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex as StdMutex};

    use super::*;

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<StdMutex<Vec<u8>>>);

    struct CapturedLogWriter(Arc<StdMutex<Vec<u8>>>);

    impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for CapturedLogs {
        type Writer = CapturedLogWriter;

        fn make_writer(&'writer self) -> Self::Writer {
            CapturedLogWriter(Arc::clone(&self.0))
        }
    }

    impl Write for CapturedLogWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn missing_registry_loads_empty_and_successes_persist_atomically() {
        let directory = tempfile::tempdir().unwrap();
        let registry = TrackerRegistry::new(directory.path().join("trackers.json"));
        assert!(registry.load().await.unwrap().is_empty());

        registry
            .record_success("https://tracker.example/announce", 10)
            .await
            .unwrap();
        registry
            .record_success("https://tracker.example/announce", 20)
            .await
            .unwrap();
        registry
            .record_success("udp://tracker.example:6969/announce", 15)
            .await
            .unwrap();

        assert_eq!(
            registry.load().await.unwrap(),
            vec![
                SavedTracker {
                    url: "https://tracker.example/announce".to_owned(),
                    last_successful_at: 20,
                    consecutive_failures: 0,
                    retry_after: 0,
                },
                SavedTracker {
                    url: "udp://tracker.example:6969/announce".to_owned(),
                    last_successful_at: 15,
                    consecutive_failures: 0,
                    retry_after: 0,
                },
            ]
        );
        assert!(!registry.path().with_extension("trackers.tmp").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn persisted_tracker_urls_are_owner_readable_only() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let registry = TrackerRegistry::new(directory.path().join("trackers.json"));

        registry
            .record_success(
                "https://tracker.example/private-passkey/announce?token=secret-value",
                10,
            )
            .await
            .unwrap();

        let mode = tokio::fs::metadata(registry.path())
            .await
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn loading_a_legacy_tracker_registry_hardens_its_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let registry = TrackerRegistry::new(directory.path().join("trackers.json"));
        let saved = vec![SavedTracker {
            url: "https://tracker.example/private-passkey/announce".to_owned(),
            last_successful_at: 10,
            consecutive_failures: 0,
            retry_after: 0,
        }];
        tokio::fs::write(registry.path(), serde_json::to_vec_pretty(&saved).unwrap())
            .await
            .unwrap();
        tokio::fs::set_permissions(registry.path(), std::fs::Permissions::from_mode(0o644))
            .await
            .unwrap();

        assert_eq!(registry.load().await.unwrap(), saved);
        assert_eq!(
            tokio::fs::metadata(registry.path())
                .await
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn tracker_registry_never_follows_a_legacy_temporary_symlink() {
        let directory = tempfile::tempdir().unwrap();
        let registry = TrackerRegistry::new(directory.path().join("trackers.json"));
        let outside = directory.path().join("outside.txt");
        tokio::fs::write(&outside, b"keep me").await.unwrap();
        let legacy_temporary = registry.path().with_extension("trackers.tmp");
        tokio::fs::symlink(&outside, &legacy_temporary)
            .await
            .unwrap();

        registry
            .record_success("https://tracker.example/announce", 10)
            .await
            .unwrap();

        assert_eq!(tokio::fs::read(&outside).await.unwrap(), b"keep me");
        assert!(!legacy_temporary.exists());
        assert_eq!(registry.load().await.unwrap().len(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn tracker_registry_rejects_a_symlinked_final_file() {
        let directory = tempfile::tempdir().unwrap();
        let registry = TrackerRegistry::new(directory.path().join("trackers.json"));
        let outside = directory.path().join("outside.json");
        tokio::fs::write(&outside, b"[]").await.unwrap();
        tokio::fs::symlink(&outside, registry.path()).await.unwrap();

        assert!(registry.load().await.is_err());
        assert_eq!(tokio::fs::read(outside).await.unwrap(), b"[]");
    }

    #[tokio::test]
    async fn invalid_tracker_does_not_change_existing_registry() {
        let directory = tempfile::tempdir().unwrap();
        let registry = TrackerRegistry::new(directory.path().join("trackers.json"));
        registry
            .record_success("https://tracker.example/announce", 10)
            .await
            .unwrap();
        let before = tokio::fs::read(registry.path()).await.unwrap();

        assert!(
            registry
                .record_success("file:///tmp/tracker", 20)
                .await
                .is_err()
        );
        assert_eq!(tokio::fs::read(registry.path()).await.unwrap(), before);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn persistence_warning_does_not_expose_tracker_query_or_passkey() {
        let directory = tempfile::tempdir().unwrap();
        let blocked_parent = directory.path().join("not-a-directory");
        tokio::fs::write(&blocked_parent, b"file").await.unwrap();
        let registry = TrackerRegistry::new(blocked_parent.join("trackers.json"));
        let captured = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(captured.clone())
            .finish();
        let subscriber_guard = tracing::subscriber::set_default(subscriber);
        let secret = "private-passkey";
        let tracker = format!("https://tracker.example/announce?passkey={secret}");

        registry.record_successes([&tracker], 1).await;
        drop(subscriber_guard);

        let rendered = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        assert!(rendered.contains("successful tracker could not be persisted"));
        assert!(rendered.contains("https://tracker.example"));
        assert!(!rendered.contains("announce"), "leaked path in {rendered}");
        assert!(!rendered.contains("passkey"), "leaked query in {rendered}");
        assert!(!rendered.contains(secret), "leaked passkey in {rendered}");
    }

    #[tokio::test]
    async fn concurrent_registry_instances_merge_without_losing_successes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("trackers.json");
        let first = TrackerRegistry::new(path.clone());
        let second = TrackerRegistry::new(path);

        let (first_result, second_result) = tokio::join!(
            first.record_success("https://first.example/announce", 1),
            second.record_success("https://second.example/announce", 2),
        );
        first_result.unwrap();
        second_result.unwrap();

        assert_eq!(first.load().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn failures_back_off_and_success_restores_availability() {
        let directory = tempfile::tempdir().unwrap();
        let registry = TrackerRegistry::new(directory.path().join("trackers.json"));
        let tracker = "https://tracker.example/announce";
        registry.record_success(tracker, 100).await.unwrap();

        assert_eq!(registry.record_failure(tracker, 200).await.unwrap(), 260);
        assert!(registry.load_available(259).await.unwrap().is_empty());
        let available = registry.load_available(260).await.unwrap();
        assert_eq!(available.len(), 1);
        assert_eq!(available[0].consecutive_failures, 1);

        assert_eq!(registry.record_failure(tracker, 300).await.unwrap(), 600);
        registry.record_success(tracker, 400).await.unwrap();
        let restored = registry.load_available(400).await.unwrap();
        assert_eq!(restored[0].consecutive_failures, 0);
        assert_eq!(restored[0].retry_after, 0);
    }

    #[tokio::test]
    async fn old_tracker_is_evicted_only_after_repeated_failures() {
        let directory = tempfile::tempdir().unwrap();
        let registry = TrackerRegistry::new(directory.path().join("trackers.json"));
        let tracker = "https://tracker.example/announce";
        registry.record_success(tracker, 1).await.unwrap();
        let failed_at = 1 + STALE_AFTER_SECONDS;

        for attempt in 0..EVICT_AFTER_FAILURES - 1 {
            registry
                .record_failure(tracker, failed_at + u64::from(attempt))
                .await
                .unwrap();
            assert_eq!(registry.load().await.unwrap().len(), 1);
        }
        registry
            .record_failure(tracker, failed_at + u64::from(EVICT_AFTER_FAILURES))
            .await
            .unwrap();
        assert!(registry.load().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn legacy_records_default_to_healthy() {
        let directory = tempfile::tempdir().unwrap();
        let registry = TrackerRegistry::new(directory.path().join("trackers.json"));
        tokio::fs::write(
            registry.path(),
            br#"[{"url":"https://tracker.example/announce","last_successful_at":10}]"#,
        )
        .await
        .unwrap();

        let loaded = registry.load_available(10).await.unwrap();
        assert_eq!(loaded[0].consecutive_failures, 0);
        assert_eq!(loaded[0].retry_after, 0);
    }
}
