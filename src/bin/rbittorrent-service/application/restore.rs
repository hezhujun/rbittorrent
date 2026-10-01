use std::path::Path;

use rbittorrent::{
    file_manager::{FileManager, RuntimeDataManager},
    metainfo::MetainfoDocument,
    task_manager::TorrentTaskManager,
    torrent_runner::load_v2_torrent_inventory,
};

use crate::managed_sources::ManagedSourceRegistry;

/// Restores durable inventory before any automatic restart is admitted.
/// Network/collector startup remains between inventory and resume in the service root.
pub(crate) struct RestoreTasks<'a> {
    torrent_manager: &'a TorrentTaskManager,
    managed_sources: &'a ManagedSourceRegistry,
    download_directory: &'a Path,
}

impl<'a> RestoreTasks<'a> {
    pub(crate) fn new(
        torrent_manager: &'a TorrentTaskManager,
        managed_sources: &'a ManagedSourceRegistry,
        download_directory: &'a Path,
    ) -> Self {
        Self {
            torrent_manager,
            managed_sources,
            download_directory,
        }
    }

    pub(crate) async fn restore_inventory(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.restore_managed().await?;
        self.torrent_manager
            .restore_pending_tasks()
            .await
            .map_err(std::io::Error::other)?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn resume_interrupted(
        &self,
        enabled: bool,
    ) -> Vec<(String, rbittorrent::task_manager::TorrentTaskRestartError)> {
        if enabled {
            self.torrent_manager
                .restart_interrupted(self.download_directory.to_path_buf())
                .await
        } else {
            Vec::new()
        }
    }

    pub(crate) async fn cleanup_orphaned_uploads(&self) -> std::io::Result<usize> {
        self.managed_sources.cleanup_orphaned_uploads().await
    }

    pub(crate) async fn restore_managed(&self) -> Result<usize, Box<dyn std::error::Error>> {
        let sources = self.managed_sources.load().await?;
        let mut runtime_data = RuntimeDataManager::new(
            self.download_directory
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        runtime_data.load_data().await?;
        let mut restored = 0;
        for (id, relative_path) in &sources {
            let source_path = self.managed_sources.resolve(relative_path)?;
            if !tokio::fs::try_exists(&source_path).await? {
                continue;
            }
            let source = source_path.to_string_lossy().into_owned();
            if let Some(file) = runtime_data.files.get(id).cloned() {
                self.torrent_manager
                    .restore_stopped(id.clone(), FileManager::new(file), source)
                    .await?;
            } else {
                let v2_state_path = self
                    .download_directory
                    .join(".rbittorrent")
                    .join(format!("{id}.v2.json"));
                if !tokio::fs::try_exists(v2_state_path).await? {
                    continue;
                }
                let encoded = tokio::fs::read(&source_path).await?;
                let document = MetainfoDocument::parse(&encoded)?;
                if !matches!(&document, MetainfoDocument::V2 { .. })
                    || document.identity().persistent_id() != *id
                {
                    return Err("managed pure v2 source id does not match resume state".into());
                }
                let file_manager =
                    load_v2_torrent_inventory(&source_path, self.download_directory).await?;
                self.torrent_manager
                    .restore_v2_stopped(id.clone(), file_manager, source)
                    .await?;
            }
            restored += 1;
        }
        // Resolved magnets leave pending-tasks, but never enter managed-sources.
        // The checkpoint remains the authoritative task record after that handoff.
        for (id, file) in runtime_data.files {
            if sources.contains_key(&id) {
                continue;
            }
            let source = checkpoint_restart_source(&file);
            self.torrent_manager
                .restore_checkpoint_stopped(id, FileManager::new(file), source)
                .await?;
            restored += 1;
        }
        tracing::info!(restored, "restored checkpoint tasks");
        Ok(restored)
    }
}

pub(crate) fn checkpoint_restart_source(
    file: &rbittorrent::file_manager::FileItem,
) -> Option<String> {
    if let Some(path) = &file.metainfo_file_path {
        return Some(path.clone());
    }
    let (v1, v2) = match file.id.split_once('-') {
        Some((v1, v2)) => (v1, Some(v2)),
        None => (file.id.as_str(), None),
    };
    if v1.len() != 40
        || !v1.bytes().all(|b| b.is_ascii_hexdigit())
        || v2.is_some_and(|v| v.len() != 64 || !v.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return None;
    }
    let mut trackers = file
        .metainfo
        .announce_list
        .clone()
        .unwrap_or_default()
        .into_iter()
        .flatten()
        .filter(|t| !t.is_empty())
        .collect::<Vec<_>>();
    if !file.metainfo.announce.is_empty() && !trackers.contains(&file.metainfo.announce) {
        trackers.push(file.metainfo.announce.clone());
    }
    // A private checkpoint without its Tracker must never become a public magnet.
    if file.metainfo.private && trackers.is_empty() {
        return None;
    }
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("xt", &format!("urn:btih:{v1}"));
    if let Some(v2) = v2 {
        query.append_pair("xt", &format!("urn:btmh:1220{v2}"));
    }
    for tracker in trackers {
        query.append_pair("tr", &tracker);
    }
    Some(format!("magnet:?{}", query.finish()))
}
