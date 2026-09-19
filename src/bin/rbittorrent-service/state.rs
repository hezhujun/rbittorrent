use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::{Mutex, RwLock};

use crate::managed_sources::ManagedSourceRegistry;
use crate::public_trackers::{PublicTrackerSettings, ServiceSettings};
use rbittorrent::{
    file_manager::{FileManager, RuntimeDataManager},
    metainfo::MetainfoDocument,
    task_manager::TorrentTaskManager,
    torrent_runner::prepare_v2_torrent_file,
};

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) dht: Option<crate::dht::ServiceDht>,
    pub(crate) collector: Option<crate::collector::CollectorManager>,
    pub(crate) discovery: Option<crate::discovery::DiscoveryState>,
    pub(crate) auth: crate::auth::AuthState,
    pub(crate) torrent_manager: TorrentTaskManager,
    pub(crate) download_directory: PathBuf,
    pub(crate) managed_sources: ManagedSourceRegistry,
    pub(crate) managed_task_lock: Arc<Mutex<()>>,
    pub(crate) public_trackers: PublicTrackerSettings,
    pub(crate) auto_resume_interrupted: Arc<RwLock<bool>>,
    settings_reload_lock: Arc<Mutex<()>>,
}

impl AppState {
    pub(crate) fn new(torrent_manager: TorrentTaskManager, download_directory: PathBuf) -> Self {
        let managed_sources = ManagedSourceRegistry::new(&download_directory);
        let public_trackers = PublicTrackerSettings::new(&download_directory);
        Self {
            dht: None,
            collector: None,
            discovery: None,
            auth: crate::auth::AuthState::disabled(),
            torrent_manager,
            download_directory,
            managed_sources,
            managed_task_lock: Arc::default(),
            public_trackers,
            auto_resume_interrupted: Arc::new(RwLock::new(true)),
            settings_reload_lock: Arc::default(),
        }
    }

    pub(crate) async fn load_settings(
        &self,
    ) -> Result<ServiceSettings, Box<dyn std::error::Error>> {
        let settings = self.public_trackers.load().await?;
        self.torrent_manager
            .set_public_trackers(settings.trackers.clone())
            .await;
        self.torrent_manager
            .set_max_working_trackers(settings.max_working_trackers)
            .await?;
        *self.auto_resume_interrupted.write().await = settings.auto_resume_interrupted;
        Ok(settings)
    }

    pub(crate) async fn save_settings(
        &self,
        trackers: Vec<String>,
        max_working_trackers: usize,
        auto_resume_interrupted: bool,
    ) -> Result<ServiceSettings, Box<dyn std::error::Error>> {
        let _reload_guard = self.settings_reload_lock.lock().await;
        let active_ids = self.torrent_manager.active_task_ids().await;
        let old_trackers = self.torrent_manager.public_trackers().await;
        let old_maximum = self.torrent_manager.max_working_trackers().await;
        let old_auto_resume = *self.auto_resume_interrupted.read().await;
        let mut stopped_ids: Vec<String> = Vec::new();
        for id in &active_ids {
            if let Err(error) = self.torrent_manager.stop(id).await {
                let error = error.to_string();
                for stopped_id in &stopped_ids {
                    self.torrent_manager.wait_for_terminal(stopped_id).await;
                }
                self.restart_tasks(&stopped_ids).await?;
                return Err(format!("failed to stop task {id} for tracker reload: {error}").into());
            }
            stopped_ids.push(id.clone());
        }
        for id in &active_ids {
            self.torrent_manager.wait_for_terminal(id).await;
        }

        let settings = match self
            .public_trackers
            .save(trackers, max_working_trackers, auto_resume_interrupted)
            .await
            .map_err(|error| error.to_string())
        {
            Ok(settings) => settings,
            Err(error) => {
                self.torrent_manager.set_public_trackers(old_trackers).await;
                self.torrent_manager
                    .set_max_working_trackers(old_maximum)
                    .await?;
                *self.auto_resume_interrupted.write().await = old_auto_resume;
                self.restart_tasks(&active_ids).await?;
                return Err(error.into());
            }
        };
        self.torrent_manager
            .set_public_trackers(settings.trackers.clone())
            .await;
        self.torrent_manager
            .set_max_working_trackers(settings.max_working_trackers)
            .await?;
        *self.auto_resume_interrupted.write().await = settings.auto_resume_interrupted;
        self.restart_tasks(&active_ids).await?;
        Ok(settings)
    }

    pub(crate) async fn collect_discovered_trackers(&self) -> Result<usize, String> {
        let candidates = self.torrent_manager.discovered_tracker_urls().await;
        let _guard = self.settings_reload_lock.lock().await;
        let mut settings = self
            .public_trackers
            .load()
            .await
            .map_err(|e| e.to_string())?;
        let before = settings.trackers.len();
        let mut known = settings
            .trackers
            .iter()
            .cloned()
            .collect::<std::collections::HashSet<_>>();
        for url in candidates
            .iter()
            .filter_map(|url| crate::public_trackers::shareable_tracker(url))
        {
            if known.insert(url.clone()) {
                settings.trackers.push(url);
            }
        }
        let added = settings.trackers.len() - before;
        if added > 0 {
            let saved = self
                .public_trackers
                .save(
                    settings.trackers,
                    settings.max_working_trackers,
                    settings.auto_resume_interrupted,
                )
                .await
                .map_err(|e| e.to_string())?;
            self.torrent_manager
                .set_public_trackers(saved.trackers)
                .await;
        }
        Ok(added)
    }

    async fn restart_tasks(&self, ids: &[String]) -> Result<(), Box<dyn std::error::Error>> {
        let mut first_error = None;
        for id in ids {
            if let Err(error) = self
                .torrent_manager
                .restart(id, self.download_directory.clone())
                .await
            {
                first_error.get_or_insert_with(|| {
                    format!("failed to restart task {id} after tracker reload: {error}")
                });
            }
        }
        if let Some(error) = first_error {
            return Err(error.into());
        }
        Ok(())
    }

    pub(crate) async fn cleanup_removed_managed_task(
        &self,
        id: &str,
    ) -> Result<bool, Box<dyn std::error::Error>> {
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
            runtime_data.remove_file(id).await?;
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
        Ok(cleaned)
    }

    pub(crate) async fn restore_managed_tasks(&self) -> Result<usize, Box<dyn std::error::Error>> {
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
                let prepared =
                    prepare_v2_torrent_file(&source_path, &self.download_directory).await?;
                self.torrent_manager
                    .restore_v2_stopped(id.clone(), prepared.file_manager, source)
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

fn checkpoint_restart_source(file: &rbittorrent::file_manager::FileItem) -> Option<String> {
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use once_cell::sync::OnceCell;
    use rbittorrent::bencode::BencodeValue;
    use rbittorrent::file_manager::{FileDownloadStatus, FileItem};
    use rbittorrent::metainfo::{
        Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo, calculate_v2_file_root,
    };
    use rbittorrent::task_manager::TorrentTaskStatus;

    use super::*;

    fn file(id: &str, directory: &Path) -> FileItem {
        FileItem {
            id: id.to_owned(),
            metainfo: Metainfo {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: format!("{id}.bin"),
                    piece_length: 1,
                    pieces: vec![[0; 20]],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(directory.to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 1,
            downloaded: 0,
            uploaded: 0,
            left: 1,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        }
    }

    fn pure_v2_torrent() -> Vec<u8> {
        let root_hash = calculate_v2_file_root(b"x").unwrap();
        let file_properties = BencodeValue::Dict(BTreeMap::from([
            (b"length".to_vec(), BencodeValue::Integer(1)),
            (
                b"pieces root".to_vec(),
                BencodeValue::String(root_hash.to_vec()),
            ),
        ]));
        BencodeValue::Dict(BTreeMap::from([
            (
                b"announce".to_vec(),
                BencodeValue::String(b"http://tracker.example/announce".to_vec()),
            ),
            (
                b"info".to_vec(),
                BencodeValue::Dict(BTreeMap::from([
                    (
                        b"file tree".to_vec(),
                        BencodeValue::Dict(BTreeMap::from([(
                            b"file.bin".to_vec(),
                            BencodeValue::Dict(BTreeMap::from([(Vec::new(), file_properties)])),
                        )])),
                    ),
                    (b"meta version".to_vec(), BencodeValue::Integer(2)),
                    (b"name".to_vec(), BencodeValue::String(b"bundle".to_vec())),
                    (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
                ])),
            ),
            (
                b"piece layers".to_vec(),
                BencodeValue::Dict(BTreeMap::new()),
            ),
        ]))
        .encode()
    }

    #[tokio::test]
    async fn discovered_trackers_persist_deduplicate_and_exclude_private_tasks() {
        let root = tempfile::tempdir().unwrap();
        let state = AppState::new(TorrentTaskManager::new(), root.path().to_path_buf());
        for (id, private, url) in [
            ("public", false, "udp://tracker.example.org:80/announce"),
            ("private", true, "https://private.example.org/announce"),
            ("passkey", false, "https://tracker.example.org/key/announce"),
        ] {
            let mut item = file(id, root.path());
            item.metainfo.private = private;
            item.metainfo.announce = url.into();
            state
                .torrent_manager
                .start(id.into(), FileManager::new(item), |_, _| async { Ok(()) })
                .await
                .unwrap();
        }
        let shared = state.torrent_manager.shared_state("public").await.unwrap();
        {
            let mut shared = shared.lock().await;
            shared.configure_tex_trackers(false, ["udp://tex.example.org:80/announce"]);
            shared
                .promote_tex_tracker("udp://tex.example.org:80/announce")
                .unwrap();
        }
        assert_eq!(state.collect_discovered_trackers().await.unwrap(), 2);
        assert_eq!(state.collect_discovered_trackers().await.unwrap(), 0);
        let restarted = AppState::new(TorrentTaskManager::new(), root.path().to_path_buf());
        let settings = restarted.load_settings().await.unwrap();
        assert_eq!(settings.trackers.len(), 2);
        assert!(
            settings
                .trackers
                .iter()
                .all(|url| !url.contains("private") && !url.contains("key"))
        );
        assert_eq!(
            state.torrent_manager.public_trackers().await,
            settings.trackers
        );
    }

    #[test]
    fn checkpoint_magnet_preserves_identity_and_tracker_encoding() {
        let root = tempfile::tempdir().unwrap();
        let id = format!("{}-{}", "ab".repeat(20), "cd".repeat(32));
        let mut saved = file(&id, root.path());
        saved.metainfo.private = true;
        assert!(checkpoint_restart_source(&saved).is_none());
        let tracker = "https://tracker.example/passkey/announce?a=1&b=2";
        saved.metainfo.announce = tracker.into();
        let source = checkpoint_restart_source(&saved).unwrap();
        let parsed = url::Url::parse(&source).unwrap();
        let pairs = parsed.query_pairs().collect::<Vec<_>>();
        assert!(pairs.iter().any(|(k, v)| k == "tr" && v == tracker));
        assert!(
            pairs
                .iter()
                .any(|(k, v)| k == "xt" && v == &format!("urn:btih:{}", "ab".repeat(20)))
        );
        assert!(
            pairs
                .iter()
                .any(|(k, v)| k == "xt" && v == &format!("urn:btmh:1220{}", "cd".repeat(32)))
        );
    }

    #[tokio::test]
    async fn removed_magnet_checkpoint_does_not_reappear_on_restart() {
        let root = tempfile::tempdir().unwrap();
        let state = AppState::new(TorrentTaskManager::new(), root.path().to_path_buf());
        let runtime = RuntimeDataManager::new(
            root.path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let id = "2977312862496cd7e596e431f6b71de92ef0b150";
        runtime
            .save_file_state(&file(id, root.path()))
            .await
            .unwrap();
        assert_eq!(state.restore_managed_tasks().await.unwrap(), 1);
        state.torrent_manager.remove(id).await.unwrap();
        state.cleanup_removed_managed_task(id).await.unwrap();
        let restarted = AppState::new(TorrentTaskManager::new(), root.path().to_path_buf());
        assert_eq!(restarted.restore_managed_tasks().await.unwrap(), 0);
        assert!(restarted.torrent_manager.list().await.is_empty());
    }

    #[tokio::test]
    async fn restores_magnet_checkpoints_missing_from_managed_registry() {
        let root = tempfile::tempdir().unwrap();
        let state = AppState::new(TorrentTaskManager::new(), root.path().to_path_buf());
        let runtime = RuntimeDataManager::new(
            root.path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let id = "2977312862496cd7e596e431f6b71de92ef0b150";
        let mut saved = file(id, root.path());
        saved.downloaded = 123;
        saved.metainfo.announce = "https://tracker.example/secret/announce?key=a&b=c".into();
        runtime.save_file_state(&saved).await.unwrap();
        assert_eq!(state.restore_managed_tasks().await.unwrap(), 1);
        let task = state.torrent_manager.get(id).await.unwrap();
        assert_eq!(task.status, TorrentTaskStatus::Stopped);
        assert_eq!(task.downloaded_bytes, 123);
        assert_eq!(
            task.source_type,
            rbittorrent::task_manager::TorrentTaskSourceType::Magnet
        );
    }

    #[tokio::test]
    async fn restores_only_sources_that_also_have_state_and_a_managed_file() {
        let root = tempfile::tempdir().unwrap();
        let state = AppState::new(TorrentTaskManager::new(), root.path().to_path_buf());
        let runtime = RuntimeDataManager::new(
            root.path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        runtime
            .save_file_state(&file("restored", root.path()))
            .await
            .unwrap();
        let upload = root.path().join(".rbittorrent/uploads/restored.torrent");
        tokio::fs::create_dir_all(upload.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&upload, b"managed source").await.unwrap();
        state
            .managed_sources
            .record("restored".to_owned(), "uploads/restored.torrent".to_owned())
            .await
            .unwrap();
        state
            .managed_sources
            .record("orphan".to_owned(), "uploads/orphan.torrent".to_owned())
            .await
            .unwrap();

        assert_eq!(state.restore_managed_tasks().await.unwrap(), 1);
        assert_eq!(
            state.torrent_manager.get("restored").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        assert!(state.torrent_manager.get("orphan").await.is_none());
    }

    #[tokio::test]
    async fn restores_a_managed_pure_v2_checkpoint_as_stopped_without_networking() {
        let root = tempfile::tempdir().unwrap();
        let encoded = pure_v2_torrent();
        let id = MetainfoDocument::parse(&encoded)
            .unwrap()
            .identity()
            .persistent_id();
        let upload = root
            .path()
            .join(format!(".rbittorrent/uploads/{id}.torrent"));
        tokio::fs::create_dir_all(upload.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&upload, encoded).await.unwrap();
        prepare_v2_torrent_file(&upload, root.path()).await.unwrap();

        let state = AppState::new(TorrentTaskManager::new(), root.path().to_path_buf());
        state
            .managed_sources
            .record(id.clone(), format!("uploads/{id}.torrent"))
            .await
            .unwrap();

        assert_eq!(state.restore_managed_tasks().await.unwrap(), 1);
        let snapshot = state.torrent_manager.get(&id).await.unwrap();
        assert_eq!(snapshot.status, TorrentTaskStatus::Stopped);
        assert_eq!(snapshot.name, "bundle");
        assert_eq!(snapshot.total_bytes, 1);
        assert_eq!(snapshot.left_bytes, 1);
        assert!(state.torrent_manager.shared_state(&id).await.is_none());
        assert!(state.torrent_manager.v2_shared_state(&id).await.is_some());
    }

    #[tokio::test]
    async fn skips_a_managed_pure_v2_source_without_a_resume_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let encoded = pure_v2_torrent();
        let id = MetainfoDocument::parse(&encoded)
            .unwrap()
            .identity()
            .persistent_id();
        let upload = root
            .path()
            .join(format!(".rbittorrent/uploads/{id}.torrent"));
        tokio::fs::create_dir_all(upload.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&upload, encoded).await.unwrap();
        let state = AppState::new(TorrentTaskManager::new(), root.path().to_path_buf());
        state
            .managed_sources
            .record(id.clone(), format!("uploads/{id}.torrent"))
            .await
            .unwrap();

        assert_eq!(state.restore_managed_tasks().await.unwrap(), 0);
        assert!(state.torrent_manager.get(&id).await.is_none());
        assert!(
            !tokio::fs::try_exists(root.path().join(format!(".rbittorrent/{id}.v2.json")))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn rejects_a_corrupt_pure_v2_resume_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let encoded = pure_v2_torrent();
        let id = MetainfoDocument::parse(&encoded)
            .unwrap()
            .identity()
            .persistent_id();
        let upload = root
            .path()
            .join(format!(".rbittorrent/uploads/{id}.torrent"));
        tokio::fs::create_dir_all(upload.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&upload, encoded).await.unwrap();
        let checkpoint = root.path().join(format!(".rbittorrent/{id}.v2.json"));
        tokio::fs::write(&checkpoint, b"not-json").await.unwrap();
        let state = AppState::new(TorrentTaskManager::new(), root.path().to_path_buf());
        state
            .managed_sources
            .record(id.clone(), format!("uploads/{id}.torrent"))
            .await
            .unwrap();

        assert!(state.restore_managed_tasks().await.is_err());
        assert!(state.torrent_manager.get(&id).await.is_none());
        assert_eq!(tokio::fs::read(checkpoint).await.unwrap(), b"not-json");
    }

    #[tokio::test]
    async fn rejects_a_managed_v2_source_with_a_different_id_before_writing_state() {
        let root = tempfile::tempdir().unwrap();
        let encoded = pure_v2_torrent();
        let source_id = MetainfoDocument::parse(&encoded)
            .unwrap()
            .identity()
            .persistent_id();
        let registered_id = "00".repeat(32);
        let upload = root.path().join(".rbittorrent/uploads/mismatch.torrent");
        tokio::fs::create_dir_all(upload.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&upload, encoded).await.unwrap();
        tokio::fs::write(
            root.path()
                .join(format!(".rbittorrent/{registered_id}.v2.json")),
            b"{}",
        )
        .await
        .unwrap();
        let state = AppState::new(TorrentTaskManager::new(), root.path().to_path_buf());
        state
            .managed_sources
            .record(registered_id.clone(), "uploads/mismatch.torrent".to_owned())
            .await
            .unwrap();

        assert!(state.restore_managed_tasks().await.is_err());
        assert!(state.torrent_manager.get(&registered_id).await.is_none());
        assert!(
            !tokio::fs::try_exists(
                root.path()
                    .join(format!(".rbittorrent/{source_id}.v2.json"))
            )
            .await
            .unwrap()
        );
    }
}
