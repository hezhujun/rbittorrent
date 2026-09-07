use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::task_manager::TorrentTaskSourceType;

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "status")]
pub enum SavedPendingTaskStatus {
    ResolvingMetadata,
    WaitingForRetry {
        attempt: u32,
        next_retry_at: u64,
        last_error: String,
    },
    Stopped,
    Failed {
        error: String,
    },
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SavedPendingTask {
    pub id: String,
    pub name: String,
    pub source: String,
    pub source_type: TorrentTaskSourceType,
    pub is_v2: Option<bool>,
    pub created_at: u64,
    pub state: SavedPendingTaskStatus,
}

#[derive(Clone)]
pub struct PendingTaskStore {
    path: PathBuf,
    write_lock: Arc<Mutex<()>>,
}

impl PendingTaskStore {
    pub fn new(download_directory: &Path) -> Self {
        Self {
            path: download_directory.join(".rbittorrent/pending-tasks.json"),
            write_lock: Arc::default(),
        }
    }

    pub async fn load(&self) -> std::io::Result<BTreeMap<String, SavedPendingTask>> {
        let _guard = self.write_lock.lock().await;
        self.load_unlocked().await
    }

    pub async fn upsert(&self, task: SavedPendingTask) -> std::io::Result<()> {
        let _guard = self.write_lock.lock().await;
        let mut tasks = self.load_unlocked().await?;
        tasks.insert(task.id.clone(), task);
        self.save_unlocked(&tasks).await
    }

    pub async fn remove(&self, id: &str) -> std::io::Result<bool> {
        let _guard = self.write_lock.lock().await;
        let mut tasks = self.load_unlocked().await?;
        let removed = tasks.remove(id).is_some();
        if removed {
            self.save_unlocked(&tasks).await?;
        }
        Ok(removed)
    }

    async fn load_unlocked(&self) -> std::io::Result<BTreeMap<String, SavedPendingTask>> {
        let encoded = match tokio::fs::read(&self.path).await {
            Ok(encoded) => encoded,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(BTreeMap::new());
            }
            Err(error) => return Err(error),
        };
        serde_json::from_slice(&encoded).map_err(std::io::Error::other)
    }

    async fn save_unlocked(
        &self,
        tasks: &BTreeMap<String, SavedPendingTask>,
    ) -> std::io::Result<()> {
        let parent = self.path.parent().expect("pending task path has a parent");
        tokio::fs::create_dir_all(parent).await?;
        let temporary = self.path.with_extension("json.tmp");
        tokio::fs::write(
            &temporary,
            serde_json::to_vec_pretty(tasks).map_err(std::io::Error::other)?,
        )
        .await?;
        tokio::fs::rename(temporary, &self.path).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn saved_task(id: &str) -> SavedPendingTask {
        SavedPendingTask {
            id: id.to_owned(),
            name: "Learning Torrent".to_owned(),
            source: "magnet:?xt=urn:btih:example".to_owned(),
            source_type: TorrentTaskSourceType::Magnet,
            is_v2: None,
            created_at: 1_700_000_000,
            state: SavedPendingTaskStatus::WaitingForRetry {
                attempt: 2,
                next_retry_at: 1_700_000_060,
                last_error: "early eof".to_owned(),
            },
        }
    }

    #[tokio::test]
    async fn pending_store_round_trips_and_removes_a_retry_task() {
        let directory = tempfile::tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        let task = saved_task("task-a");

        assert!(store.load().await.unwrap().is_empty());
        store.upsert(task.clone()).await.unwrap();
        assert_eq!(store.load().await.unwrap().get("task-a"), Some(&task));
        assert!(store.remove("task-a").await.unwrap());
        assert!(!store.remove("task-a").await.unwrap());
        assert!(store.load().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn pending_store_rejects_corrupt_json_without_overwriting_it() {
        let directory = tempfile::tempdir().unwrap();
        let state_directory = directory.path().join(".rbittorrent");
        tokio::fs::create_dir_all(&state_directory).await.unwrap();
        let path = state_directory.join("pending-tasks.json");
        tokio::fs::write(&path, b"not json").await.unwrap();
        let store = PendingTaskStore::new(directory.path());

        assert_eq!(
            store.load().await.unwrap_err().kind(),
            std::io::ErrorKind::Other
        );
        assert_eq!(tokio::fs::read(path).await.unwrap(), b"not json");
    }

    #[tokio::test]
    async fn cloned_stores_serialize_concurrent_updates() {
        let directory = tempfile::tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        let first = store.clone();
        let second = store.clone();

        let (first_result, second_result) = tokio::join!(
            first.upsert(saved_task("task-a")),
            second.upsert(saved_task("task-b")),
        );
        first_result.unwrap();
        second_result.unwrap();

        let saved = store.load().await.unwrap();
        assert_eq!(saved.len(), 2);
        assert!(saved.contains_key("task-a"));
        assert!(saved.contains_key("task-b"));
    }
}
