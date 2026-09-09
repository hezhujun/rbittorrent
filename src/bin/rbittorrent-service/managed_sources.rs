use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

async fn cleanup_legacy_temporary(path: &Path) -> std::io::Result<()> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.file_type().is_symlink() || metadata.is_file() => {
            tokio::fs::remove_file(path).await?;
        }
        Ok(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "legacy managed source temporary path is not a regular file",
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

async fn write_atomic(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "managed source registry path has no parent",
        )
    })?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("registry");
    let (temporary, mut file) = loop {
        let temporary = parent.join(format!(".{file_name}.{:016x}.tmp", rand::random::<u64>()));
        match tokio::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)
            .await
        {
            Ok(file) => break (temporary, file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    };
    let result = async {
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

#[derive(Clone)]
pub(crate) struct ManagedSourceRegistry {
    path: PathBuf,
    write_lock: Arc<Mutex<()>>,
}

impl ManagedSourceRegistry {
    pub(crate) fn new(download_directory: &Path) -> Self {
        Self {
            path: download_directory.join(".rbittorrent/managed-sources.json"),
            write_lock: Arc::default(),
        }
    }

    #[cfg(test)]
    pub(crate) async fn record(&self, id: String, relative_path: String) -> std::io::Result<()> {
        self.replace(id, relative_path).await.map(|_| ())
    }

    pub(crate) async fn replace(
        &self,
        id: String,
        relative_path: String,
    ) -> std::io::Result<Option<String>> {
        let _guard = self.write_lock.lock().await;
        let mut sources = self.load_unlocked().await?;
        let previous = sources.insert(id, relative_path);
        self.save_unlocked(&sources).await?;
        Ok(previous)
    }

    pub(crate) async fn rollback_replace(
        &self,
        id: &str,
        expected_path: &str,
        previous: Option<String>,
    ) -> std::io::Result<bool> {
        let _guard = self.write_lock.lock().await;
        let mut sources = self.load_unlocked().await?;
        if sources.get(id).map(String::as_str) != Some(expected_path) {
            return Ok(false);
        }
        match previous {
            Some(previous) => {
                sources.insert(id.to_owned(), previous);
            }
            None => {
                sources.remove(id);
            }
        }
        self.save_unlocked(&sources).await?;
        Ok(true)
    }

    pub(crate) async fn remove_and_cleanup_source(&self, id: &str) -> std::io::Result<bool> {
        let _guard = self.write_lock.lock().await;
        let mut sources = self.load_unlocked().await?;
        let Some(relative_path) = sources.remove(id) else {
            return Ok(false);
        };
        let source_path = self.resolve(&relative_path)?;
        let still_referenced = sources.values().any(|path| path == &relative_path);
        self.save_unlocked(&sources).await?;
        if !still_referenced {
            match tokio::fs::remove_file(source_path).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    eprintln!("failed to remove orphaned managed torrent source: {error}");
                }
            }
        }
        Ok(true)
    }

    async fn save_unlocked(&self, sources: &BTreeMap<String, String>) -> std::io::Result<()> {
        let encoded = serde_json::to_vec_pretty(sources).map_err(std::io::Error::other)?;
        let parent = self.path.parent().expect("registry path has a parent");
        tokio::fs::create_dir_all(parent).await?;
        write_atomic(&self.path, &encoded).await
    }

    pub(crate) async fn load(&self) -> std::io::Result<BTreeMap<String, String>> {
        let _guard = self.write_lock.lock().await;
        self.load_unlocked().await
    }

    /// Removes upload files that have no registry reference.
    ///
    /// This is only safe during service startup, before upload requests can
    /// create a file and then register it.
    pub(crate) async fn cleanup_orphaned_uploads(&self) -> std::io::Result<usize> {
        let _guard = self.write_lock.lock().await;
        let sources = self.load_unlocked().await?;
        let referenced = sources
            .values()
            .map(|relative_path| self.resolve(relative_path))
            .collect::<std::io::Result<std::collections::BTreeSet<_>>>()?;
        let uploads = self
            .path
            .parent()
            .expect("registry path has a parent")
            .join("uploads");
        let mut entries = match tokio::fs::read_dir(&uploads).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(error) => return Err(error),
        };
        let mut removed = 0;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if entry.file_type().await?.is_file()
                && path
                    .extension()
                    .is_some_and(|extension| extension == "torrent")
                && !referenced.contains(&path)
            {
                tokio::fs::remove_file(path).await?;
                removed += 1;
            }
        }
        Ok(removed)
    }

    pub(crate) fn resolve(&self, relative_path: &str) -> std::io::Result<PathBuf> {
        let path = Path::new(relative_path);
        let mut components = path.components();
        let valid = matches!(components.next(), Some(std::path::Component::Normal(value)) if value == "uploads")
            && matches!(components.next(), Some(std::path::Component::Normal(value)) if Path::new(value).extension().is_some_and(|extension| extension == "torrent"))
            && components.next().is_none();
        if !valid {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "managed torrent source path is unsafe",
            ));
        }
        Ok(self
            .path
            .parent()
            .expect("registry path has a parent")
            .join(path))
    }

    async fn load_unlocked(&self) -> std::io::Result<BTreeMap<String, String>> {
        cleanup_legacy_temporary(&self.path.with_extension("json.tmp")).await?;
        match tokio::fs::read(&self.path).await {
            Ok(encoded) => serde_json::from_slice(&encoded).map_err(std::io::Error::other),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn missing_registry_is_empty_and_concurrent_records_are_preserved() {
        let root = tempfile::tempdir().unwrap();
        let registry = ManagedSourceRegistry::new(root.path());
        assert!(registry.load().await.unwrap().is_empty());

        let first = registry.clone();
        let second = registry.clone();
        let (first_result, second_result) = tokio::join!(
            first.record("a".to_owned(), "uploads/a.torrent".to_owned()),
            second.record("b".to_owned(), "uploads/b.torrent".to_owned()),
        );
        first_result.unwrap();
        second_result.unwrap();

        assert_eq!(
            registry.load().await.unwrap(),
            BTreeMap::from([
                ("a".to_owned(), "uploads/a.torrent".to_owned()),
                ("b".to_owned(), "uploads/b.torrent".to_owned()),
            ])
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn managed_source_registry_never_follows_a_legacy_temporary_symlink() {
        let root = tempfile::tempdir().unwrap();
        let registry = ManagedSourceRegistry::new(root.path());
        tokio::fs::create_dir_all(registry.path.parent().unwrap())
            .await
            .unwrap();
        let outside = root.path().join("outside.txt");
        tokio::fs::write(&outside, b"keep me").await.unwrap();
        let legacy_temporary = registry.path.with_extension("json.tmp");
        tokio::fs::symlink(&outside, &legacy_temporary)
            .await
            .unwrap();

        registry
            .record("a".to_owned(), "uploads/a.torrent".to_owned())
            .await
            .unwrap();

        assert_eq!(tokio::fs::read(outside).await.unwrap(), b"keep me");
        assert!(!legacy_temporary.exists());
        assert_eq!(
            registry.load().await.unwrap().get("a").map(String::as_str),
            Some("uploads/a.torrent")
        );
    }

    #[tokio::test]
    async fn conditional_rollback_restores_only_the_write_it_replaces() {
        let root = tempfile::tempdir().unwrap();
        let registry = ManagedSourceRegistry::new(root.path());
        registry
            .record("task".to_owned(), "uploads/old.torrent".to_owned())
            .await
            .unwrap();
        let previous = registry
            .replace("task".to_owned(), "uploads/new.torrent".to_owned())
            .await
            .unwrap();
        assert_eq!(previous.as_deref(), Some("uploads/old.torrent"));

        assert!(
            registry
                .rollback_replace("task", "uploads/new.torrent", previous)
                .await
                .unwrap()
        );
        assert_eq!(
            registry
                .load()
                .await
                .unwrap()
                .get("task")
                .map(String::as_str),
            Some("uploads/old.torrent")
        );

        registry
            .record("task".to_owned(), "uploads/concurrent.torrent".to_owned())
            .await
            .unwrap();
        assert!(
            !registry
                .rollback_replace("task", "uploads/new.torrent", None)
                .await
                .unwrap()
        );
        assert_eq!(
            registry
                .load()
                .await
                .unwrap()
                .get("task")
                .map(String::as_str),
            Some("uploads/concurrent.torrent")
        );
    }

    #[test]
    fn resolves_only_one_file_below_the_uploads_directory() {
        let registry = ManagedSourceRegistry::new(Path::new("/downloads"));
        assert_eq!(
            registry.resolve("uploads/a.torrent").unwrap(),
            PathBuf::from("/downloads/.rbittorrent/uploads/a.torrent")
        );
        for unsafe_path in ["../a.torrent", "uploads/../a.torrent", "other/a.torrent"] {
            assert!(registry.resolve(unsafe_path).is_err(), "{unsafe_path}");
        }
    }

    #[tokio::test]
    async fn startup_cleanup_removes_only_unreferenced_torrent_files() {
        let root = tempfile::tempdir().unwrap();
        let registry = ManagedSourceRegistry::new(root.path());
        let uploads = root.path().join(".rbittorrent/uploads");
        tokio::fs::create_dir_all(uploads.join("nested"))
            .await
            .unwrap();
        for name in ["referenced.torrent", "orphan.torrent", "notes.txt"] {
            tokio::fs::write(uploads.join(name), name).await.unwrap();
        }
        tokio::fs::write(uploads.join("nested/kept.torrent"), b"nested")
            .await
            .unwrap();
        registry
            .record("task".to_owned(), "uploads/referenced.torrent".to_owned())
            .await
            .unwrap();

        assert_eq!(registry.cleanup_orphaned_uploads().await.unwrap(), 1);
        assert!(
            tokio::fs::try_exists(uploads.join("referenced.torrent"))
                .await
                .unwrap()
        );
        assert!(
            !tokio::fs::try_exists(uploads.join("orphan.torrent"))
                .await
                .unwrap()
        );
        assert!(
            tokio::fs::try_exists(uploads.join("notes.txt"))
                .await
                .unwrap()
        );
        assert!(
            tokio::fs::try_exists(uploads.join("nested/kept.torrent"))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn startup_cleanup_accepts_a_missing_upload_directory() {
        let root = tempfile::tempdir().unwrap();
        let registry = ManagedSourceRegistry::new(root.path());

        assert_eq!(registry.cleanup_orphaned_uploads().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn removing_a_mapping_deletes_its_source_only_after_the_last_reference() {
        let root = tempfile::tempdir().unwrap();
        let registry = ManagedSourceRegistry::new(root.path());
        let upload = root.path().join(".rbittorrent/uploads/shared.torrent");
        tokio::fs::create_dir_all(upload.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&upload, b"torrent").await.unwrap();
        registry
            .record("first".to_owned(), "uploads/shared.torrent".to_owned())
            .await
            .unwrap();
        registry
            .record("second".to_owned(), "uploads/shared.torrent".to_owned())
            .await
            .unwrap();

        registry.remove_and_cleanup_source("first").await.unwrap();
        assert!(tokio::fs::try_exists(&upload).await.unwrap());
        registry.remove_and_cleanup_source("second").await.unwrap();
        assert!(!tokio::fs::try_exists(upload).await.unwrap());
    }
}
