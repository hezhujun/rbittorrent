use std::collections::BTreeMap;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use url::Url;

const MAX_SAVED_TRACKERS: usize = 4096;
static TRACKER_REGISTRY_WRITE_LOCK: Lazy<Mutex<()>> = Lazy::new(|| Mutex::new(()));

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SavedTracker {
    pub url: String,
    pub last_successful_at: u64,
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
        let encoded = match tokio::fs::read(&self.path).await {
            Ok(encoded) => encoded,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        normalize(serde_json::from_slice(&encoded)?)
    }

    pub async fn record_success(
        &self,
        tracker: &str,
        successful_at: u64,
    ) -> Result<(), Box<dyn Error>> {
        validate_tracker_url(tracker)?;
        let _guard = TRACKER_REGISTRY_WRITE_LOCK.lock().await;
        let mut saved = match tokio::fs::read(&self.path).await {
            Ok(encoded) => normalize(serde_json::from_slice(&encoded)?)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        saved.push(SavedTracker {
            url: tracker.to_owned(),
            last_successful_at: successful_at,
        });
        let saved = normalize(saved)?;
        let directory = self
            .path
            .parent()
            .ok_or("tracker registry path has no parent")?;
        tokio::fs::create_dir_all(directory).await?;
        let temporary = self.path.with_extension("trackers.tmp");
        tokio::fs::write(&temporary, serde_json::to_vec_pretty(&saved)?).await?;
        tokio::fs::rename(temporary, &self.path).await?;
        Ok(())
    }

    pub async fn record_successes<'a>(
        &self,
        trackers: impl IntoIterator<Item = &'a String>,
        successful_at: u64,
    ) {
        for tracker in trackers {
            if let Err(error) = self.record_success(tracker, successful_at).await {
                tracing::warn!(tracker, %error, "successful tracker could not be persisted");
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
    let mut by_url = BTreeMap::new();
    for tracker in trackers {
        validate_tracker_url(&tracker.url)?;
        by_url
            .entry(tracker.url)
            .and_modify(|timestamp: &mut u64| {
                *timestamp = (*timestamp).max(tracker.last_successful_at)
            })
            .or_insert(tracker.last_successful_at);
    }
    let mut trackers = by_url
        .into_iter()
        .map(|(url, last_successful_at)| SavedTracker {
            url,
            last_successful_at,
        })
        .collect::<Vec<_>>();
    trackers.sort_by_key(|tracker| std::cmp::Reverse(tracker.last_successful_at));
    trackers.truncate(MAX_SAVED_TRACKERS);
    Ok(trackers)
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
    use super::*;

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
                },
                SavedTracker {
                    url: "udp://tracker.example:6969/announce".to_owned(),
                    last_successful_at: 15,
                },
            ]
        );
        assert!(!registry.path().with_extension("trackers.tmp").exists());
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
}
