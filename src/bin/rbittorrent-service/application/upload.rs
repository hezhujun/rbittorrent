//! Register an uploaded torrent while preserving its managed source on failure.

use std::path::Path;

use rbittorrent::task_manager::TorrentTaskManager;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::managed_sources::ManagedSourceRegistry;

#[derive(Debug)]
pub(crate) enum UploadTorrentError {
    InvalidFile(String),
    StartFailed(String),
    SourceFailed(String),
    RollbackFailed { start: String, rollback: String },
}

pub(crate) struct UploadTorrent<'a> {
    torrent_manager: &'a TorrentTaskManager,
    managed_sources: &'a ManagedSourceRegistry,
    download_directory: &'a Path,
    managed_task_lock: &'a Mutex<()>,
}

impl<'a> UploadTorrent<'a> {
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

    pub(crate) async fn execute(&self, body: &[u8]) -> Result<String, UploadTorrentError> {
        if body.is_empty() {
            return Err(UploadTorrentError::InvalidFile(
                "torrent file must not be empty".to_owned(),
            ));
        }
        let document = rbittorrent::metainfo::MetainfoDocument::parse(body)
            .map_err(|error| UploadTorrentError::InvalidFile(error.to_string()))?;
        let is_v2 = matches!(
            &document,
            rbittorrent::metainfo::MetainfoDocument::V2 { .. }
        );
        let name = match &document {
            rbittorrent::metainfo::MetainfoDocument::V1 { metainfo, .. } => {
                metainfo.info.name.clone()
            }
            rbittorrent::metainfo::MetainfoDocument::V2 { metainfo, .. } => {
                metainfo.info.name.clone()
            }
            rbittorrent::metainfo::MetainfoDocument::Hybrid { metainfo_v1, .. } => {
                metainfo_v1.info.name.clone()
            }
        };
        let persistent_id = document.identity().persistent_id();
        let _managed_task_guard = self.managed_task_lock.lock().await;
        let uploads = self.download_directory.join(".rbittorrent/uploads");
        tokio::fs::create_dir_all(&uploads)
            .await
            .map_err(|error| UploadTorrentError::StartFailed(error.to_string()))?;
        let file_name = format!("{}.torrent", hex::encode(Sha256::digest(body)));
        let path = uploads.join(&file_name);
        tokio::fs::write(&path, body)
            .await
            .map_err(|error| UploadTorrentError::StartFailed(error.to_string()))?;
        #[cfg(all(test, unix))]
        crate::recovery_tests::crash_point("upload_file", self.download_directory).await;
        let relative_path = format!("uploads/{file_name}");
        let previous_source = self
            .managed_sources
            .replace(persistent_id.clone(), relative_path.clone())
            .await
            .map_err(|error| UploadTorrentError::SourceFailed(error.to_string()))?;
        #[cfg(all(test, unix))]
        crate::recovery_tests::crash_point("upload_registry", self.download_directory).await;
        let source = path.to_string_lossy().into_owned();
        let start = self
            .torrent_manager
            .add_torrent_file(
                persistent_id.clone(),
                name,
                source,
                self.download_directory.to_path_buf(),
                is_v2,
            )
            .await;
        let id = match start {
            Ok(id) => id,
            Err(error) => {
                self.managed_sources
                    .rollback_replace(&persistent_id, &relative_path, previous_source)
                    .await
                    .map_err(|rollback_error| UploadTorrentError::RollbackFailed {
                        start: error.clone(),
                        rollback: rollback_error.to_string(),
                    })?;
                return Err(UploadTorrentError::StartFailed(error));
            }
        };
        #[cfg(all(test, unix))]
        crate::recovery_tests::crash_point("upload_accepted", self.download_directory).await;
        Ok(id)
    }
}
