use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

use crate::task_manager::TorrentTaskSourceType;

async fn prepare_sensitive_file_for_read(
    path: &Path,
    legacy_temporary: &Path,
) -> std::io::Result<()> {
    match tokio::fs::symlink_metadata(legacy_temporary).await {
        Ok(metadata) if metadata.file_type().is_symlink() || metadata.is_file() => {
            tokio::fs::remove_file(legacy_temporary).await?;
        }
        Ok(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "legacy pending task temporary path is not a regular file",
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }

    match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "pending task store is not a regular file",
            ));
        }
        Ok(_) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;

                tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await?;
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

async fn write_owner_only_atomic(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "pending task path has no parent",
        )
    })?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("state");
    let (temporary, mut file) = loop {
        let temporary = parent.join(format!(".{file_name}.{:016x}.tmp", rand::random::<u64>()));
        let mut options = tokio::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        options.mode(0o600);
        match options.open(&temporary).await {
            Ok(file) => break (temporary, file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    };

    let result = async {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .await?;
        }
        file.write_all(contents).await?;
        file.flush().await?;
        file.sync_data().await?;
        drop(file);
        tokio::fs::rename(&temporary, path).await
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&temporary).await;
    }
    result
}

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
    #[cfg(test)]
    pub(crate) async fn hold_write_lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.write_lock.lock().await
    }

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
        self.replace(task).await.map(|_| ())
    }

    pub(crate) async fn replace(
        &self,
        task: SavedPendingTask,
    ) -> std::io::Result<Option<SavedPendingTask>> {
        let _guard = self.write_lock.lock().await;
        let mut tasks = self.load_unlocked().await?;
        let previous = tasks.insert(task.id.clone(), task);
        self.save_unlocked(&tasks).await?;
        Ok(previous)
    }

    pub(crate) async fn rollback_replace(
        &self,
        expected: &SavedPendingTask,
        previous: Option<SavedPendingTask>,
    ) -> std::io::Result<()> {
        let _guard = self.write_lock.lock().await;
        let mut tasks = self.load_unlocked().await?;
        if tasks.get(&expected.id) != Some(expected) {
            return Err(std::io::Error::other(
                "pending task changed before registration rollback",
            ));
        }
        if let Some(previous) = previous {
            tasks.insert(expected.id.clone(), previous);
        } else {
            tasks.remove(&expected.id);
        }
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
        prepare_sensitive_file_for_read(&self.path, &self.path.with_extension("json.tmp")).await?;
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
        write_owner_only_atomic(
            &self.path,
            &serde_json::to_vec_pretty(tasks).map_err(std::io::Error::other)?,
        )
        .await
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

    #[cfg(unix)]
    #[tokio::test]
    async fn pending_sources_are_persisted_owner_readable_only() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        store.upsert(saved_task("private-source")).await.unwrap();

        let mode = tokio::fs::metadata(&store.path)
            .await
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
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

    #[cfg(unix)]
    #[tokio::test]
    async fn loading_a_legacy_pending_store_hardens_its_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        tokio::fs::create_dir_all(store.path.parent().unwrap())
            .await
            .unwrap();
        let mut tasks = BTreeMap::new();
        tasks.insert("legacy".to_owned(), saved_task("legacy"));
        tokio::fs::write(&store.path, serde_json::to_vec_pretty(&tasks).unwrap())
            .await
            .unwrap();
        tokio::fs::set_permissions(&store.path, std::fs::Permissions::from_mode(0o644))
            .await
            .unwrap();

        assert_eq!(store.load().await.unwrap(), tasks);
        assert_eq!(
            tokio::fs::metadata(&store.path)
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
    async fn pending_store_never_follows_a_legacy_temporary_symlink() {
        let directory = tempfile::tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        tokio::fs::create_dir_all(store.path.parent().unwrap())
            .await
            .unwrap();
        let outside = directory.path().join("outside.txt");
        tokio::fs::write(&outside, b"keep me").await.unwrap();
        let legacy_temporary = store.path.with_extension("json.tmp");
        tokio::fs::symlink(&outside, &legacy_temporary)
            .await
            .unwrap();

        store.upsert(saved_task("safe")).await.unwrap();

        assert_eq!(tokio::fs::read(&outside).await.unwrap(), b"keep me");
        assert!(!legacy_temporary.exists());
        assert!(store.load().await.unwrap().contains_key("safe"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pending_store_rejects_a_symlinked_final_file() {
        let directory = tempfile::tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        tokio::fs::create_dir_all(store.path.parent().unwrap())
            .await
            .unwrap();
        let outside = directory.path().join("outside.json");
        tokio::fs::write(&outside, b"{}").await.unwrap();
        tokio::fs::symlink(&outside, &store.path).await.unwrap();

        assert_eq!(
            store.load().await.unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
        assert_eq!(tokio::fs::read(outside).await.unwrap(), b"{}");
    }
}
