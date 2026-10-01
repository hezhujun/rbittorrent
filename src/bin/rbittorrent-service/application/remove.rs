use std::future::Future;
use std::path::{Path, PathBuf};

use rbittorrent::{
    file_manager::RuntimeDataManager,
    task_manager::{TorrentTaskManager, TorrentTaskRemoveError},
};
use tokio::sync::Mutex;

use crate::managed_sources::ManagedSourceRegistry;

#[derive(Debug)]
pub(crate) enum RemoveTorrentError {
    Task(TorrentTaskRemoveError),
    Source(String),
}

pub(crate) struct RemoveTorrent<'a> {
    torrent_manager: &'a TorrentTaskManager,
    managed_sources: &'a ManagedSourceRegistry,
    download_directory: &'a Path,
    managed_task_lock: &'a Mutex<()>,
}

impl<'a> RemoveTorrent<'a> {
    pub(crate) fn new(
        torrent_manager: &'a TorrentTaskManager,
        managed_sources: &'a ManagedSourceRegistry,
        download_directory: &'a Path,
        managed_task_lock: &'a Mutex<()>,
    ) -> Self {
        Self {
            torrent_manager,
            managed_sources,
            download_directory,
            managed_task_lock,
        }
    }

    pub(crate) async fn execute(
        &self,
        id: &str,
        delete_files: bool,
        harvest: impl Future<Output = Result<usize, String>>,
    ) -> Result<(), RemoveTorrentError> {
        let _guard = self.managed_task_lock.lock().await;
        // Poll only after taking the same lock as add/upload/restart. A short-lived
        // task may disappear before the periodic tracker harvest can observe it.
        if let Err(error) = harvest.await {
            tracing::warn!(%error, "failed to save discovered trackers before task removal");
        }
        let manager_removed = match self
            .torrent_manager
            .remove_with_files(id, delete_files)
            .await
        {
            Ok(()) => true,
            Err(TorrentTaskRemoveError::NotFound) => false,
            Err(error) => return Err(RemoveTorrentError::Task(error)),
        };
        #[cfg(all(test, unix))]
        crate::recovery_tests::crash_point("remove_manager", self.download_directory).await;
        let artifacts_removed = self
            .cleanup_artifacts(id)
            .await
            .map_err(|error| RemoveTorrentError::Source(error.to_string()))?;
        if manager_removed || artifacts_removed {
            Ok(())
        } else {
            Err(RemoveTorrentError::Task(TorrentTaskRemoveError::NotFound))
        }
    }

    async fn cleanup_artifacts(&self, id: &str) -> Result<bool, Box<dyn std::error::Error>> {
        let mut cleaned = false;
        let mut runtime_data = RuntimeDataManager::new(
            self.download_directory
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        runtime_data.load_data().await?;
        let v1_task_state = runtime_data.files.get(id).and_then(|file| {
            file.dir_path.as_ref().map(|directory| {
                PathBuf::from(directory).join(format!("{}.rbittorrent", file.metainfo.info.name))
            })
        });
        if let Some(path) = v1_task_state {
            cleaned = true;
            match tokio::fs::remove_file(path).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            #[cfg(all(test, unix))]
            crate::recovery_tests::crash_point("remove_sidecar", self.download_directory).await;
            runtime_data.remove_file(id).await?;
            #[cfg(all(test, unix))]
            crate::recovery_tests::crash_point("remove_manifest", self.download_directory).await;
        }
        let v2_checkpoint = self
            .download_directory
            .join(".rbittorrent")
            .join(format!("{id}.v2.json"));
        match tokio::fs::remove_file(v2_checkpoint).await {
            Ok(()) => cleaned = true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        cleaned |= self.managed_sources.remove_and_cleanup_source(id).await?;
        #[cfg(all(test, unix))]
        crate::recovery_tests::crash_point("remove_source", self.download_directory).await;
        Ok(cleaned)
    }
}
