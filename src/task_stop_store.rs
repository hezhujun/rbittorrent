use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentTaskStopReason {
    UserStopped,
    ServiceShutdown,
}

#[derive(Clone)]
pub struct TaskStopReasonStore {
    path: PathBuf,
    lock: Arc<Mutex<()>>,
}

impl TaskStopReasonStore {
    #[cfg(test)]
    pub(crate) async fn hold_write_lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.lock.lock().await
    }

    pub fn new(download_directory: &Path) -> Self {
        Self {
            path: download_directory.join(".rbittorrent/task-stop-reasons.json"),
            lock: Arc::default(),
        }
    }

    pub async fn get(&self, id: &str) -> std::io::Result<Option<TorrentTaskStopReason>> {
        Ok(self.load().await?.get(id).copied())
    }

    pub async fn set(&self, id: &str, reason: TorrentTaskStopReason) -> std::io::Result<()> {
        self.set_many(&[id.to_owned()], reason).await
    }

    pub async fn set_many(
        &self,
        ids: &[String],
        reason: TorrentTaskStopReason,
    ) -> std::io::Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let _guard = self.lock.lock().await;
        let mut reasons = self.load_unlocked().await?;
        for id in ids {
            reasons.insert(id.clone(), reason);
        }
        self.save_unlocked(&reasons).await
    }

    pub async fn remove(&self, id: &str) -> std::io::Result<()> {
        let _guard = self.lock.lock().await;
        let mut reasons = self.load_unlocked().await?;
        if reasons.remove(id).is_some() {
            self.save_unlocked(&reasons).await?;
        }
        Ok(())
    }

    async fn load(&self) -> std::io::Result<BTreeMap<String, TorrentTaskStopReason>> {
        let _guard = self.lock.lock().await;
        self.load_unlocked().await
    }

    async fn load_unlocked(&self) -> std::io::Result<BTreeMap<String, TorrentTaskStopReason>> {
        match tokio::fs::symlink_metadata(&self.path).await {
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "task stop reason store is not a regular file",
                ));
            }
            Ok(_) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;

                    tokio::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(0o600))
                        .await?;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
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
        reasons: &BTreeMap<String, TorrentTaskStopReason>,
    ) -> std::io::Result<()> {
        let parent = self.path.parent().expect("stop reason path has a parent");
        tokio::fs::create_dir_all(parent).await?;
        let (temporary, mut file) = loop {
            let temporary = parent.join(format!(
                ".task-stop-reasons.{:016x}.tmp",
                rand::random::<u64>()
            ));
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
            file.write_all(&serde_json::to_vec_pretty(reasons).map_err(std::io::Error::other)?)
                .await?;
            file.flush().await?;
            file.sync_data().await?;
            drop(file);
            tokio::fs::rename(&temporary, &self.path).await?;
            let directory = parent.to_path_buf();
            tokio::task::spawn_blocking(move || std::fs::File::open(directory)?.sync_all())
                .await
                .map_err(std::io::Error::other)?
        }
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(&temporary).await;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn batch_shutdown_preserves_unrelated_manual_pause() {
        let directory = tempfile::tempdir().unwrap();
        let store = TaskStopReasonStore::new(directory.path());
        store
            .set("paused", TorrentTaskStopReason::UserStopped)
            .await
            .unwrap();
        store
            .set_many(
                &["first".into(), "second".into()],
                TorrentTaskStopReason::ServiceShutdown,
            )
            .await
            .unwrap();
        assert_eq!(
            store.get("paused").await.unwrap(),
            Some(TorrentTaskStopReason::UserStopped)
        );
        for id in ["first", "second"] {
            assert_eq!(
                store.get(id).await.unwrap(),
                Some(TorrentTaskStopReason::ServiceShutdown)
            );
        }
    }

    #[tokio::test]
    async fn reasons_round_trip_and_remove_independently() {
        let directory = tempfile::tempdir().unwrap();
        let store = TaskStopReasonStore::new(directory.path());

        store
            .set("user", TorrentTaskStopReason::UserStopped)
            .await
            .unwrap();
        store
            .set("shutdown", TorrentTaskStopReason::ServiceShutdown)
            .await
            .unwrap();

        assert_eq!(
            store.get("user").await.unwrap(),
            Some(TorrentTaskStopReason::UserStopped)
        );
        assert_eq!(
            store.get("shutdown").await.unwrap(),
            Some(TorrentTaskStopReason::ServiceShutdown)
        );
        store.remove("user").await.unwrap();
        assert_eq!(store.get("user").await.unwrap(), None);
        assert_eq!(
            store.get("shutdown").await.unwrap(),
            Some(TorrentTaskStopReason::ServiceShutdown)
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            assert_eq!(
                std::fs::metadata(&store.path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn store_rejects_a_symlink_without_touching_its_target() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let store = TaskStopReasonStore::new(directory.path());
        tokio::fs::create_dir_all(store.path.parent().unwrap())
            .await
            .unwrap();
        let target = directory.path().join("target.json");
        tokio::fs::write(&target, b"secret").await.unwrap();
        symlink(&target, &store.path).unwrap();

        assert!(store.get("task").await.is_err());
        assert_eq!(tokio::fs::read(&target).await.unwrap(), b"secret");
    }
}
