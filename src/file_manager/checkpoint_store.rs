use super::{Clock, Timing, TimingKind, measure, write_checkpoint_atomic};
use super::{FileItem, checkpoint_codec, prepare_sensitive_file_for_read, write_owner_only_atomic};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

mod resource_lock;
#[cfg(test)]
pub(super) use resource_lock::{TestAdmission, test_admission};

pub(super) static TASK_STATE_WRITE_LOCK: resource_lock::GlobalWriteLock =
    resource_lock::GlobalWriteLock;

// Weak queue entries disappear with cancelled callers. No detached writer may
// outlive the download lifecycle or acknowledge an uncommitted checkpoint.
pub(super) const MAX_PENDING_CHECKPOINTS: usize = 64;
pub(super) struct CheckpointRequest {
    file: FileItem,
    result: std::sync::Mutex<Option<Result<(), String>>>,
}
pub(super) struct CheckpointStore {
    checkpoint_codec: checkpoint_codec::CheckpointCodec,
    pub(super) checkpoint_slots: tokio::sync::Semaphore,
    pub(super) checkpoint_pending: std::sync::Mutex<Vec<std::sync::Weak<CheckpointRequest>>>,
    pub(super) checkpoint_writer: tokio::sync::Mutex<()>,
}
impl CheckpointStore {
    pub(super) fn new() -> Self {
        Self {
            checkpoint_codec: checkpoint_codec::CheckpointCodec::default(),
            checkpoint_slots: tokio::sync::Semaphore::new(MAX_PENDING_CHECKPOINTS),
            checkpoint_pending: std::sync::Mutex::new(Vec::new()),
            checkpoint_writer: tokio::sync::Mutex::new(()),
        }
    }
    pub(super) fn enable_split(&self) {
        self.checkpoint_codec.enable();
    }
    pub(super) fn at<'a>(&'a self, data_path: &'a str) -> CheckpointAccess<'a> {
        CheckpointAccess {
            store: self,
            data_path,
        }
    }
}
pub(super) struct CheckpointAccess<'a> {
    store: &'a CheckpointStore,
    data_path: &'a str,
}
impl CheckpointAccess<'_> {
    pub(super) async fn read_file_state(
        &self,
        path: &Path,
    ) -> Result<FileItem, Box<dyn std::error::Error>> {
        prepare_sensitive_file_for_read(path, &path.with_extension("tmp")).await?;
        self.store
            .checkpoint_codec
            .decode_file(path, &tokio::fs::read(path).await?)
            .await
    }

    pub(super) async fn load_data(
        &self,
    ) -> Result<HashMap<String, FileItem>, Box<dyn std::error::Error>> {
        let _write_guard = TASK_STATE_WRITE_LOCK.lock().await;
        let path = Path::new(self.data_path);
        prepare_sensitive_file_for_read(path, &path.with_extension("json.tmp")).await?;
        let data = match tokio::fs::read(self.data_path).await {
            Ok(data) => data,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(HashMap::new());
            }
            Err(error) => return Err(error.into()),
        };
        let mut files = self
            .store
            .checkpoint_codec
            .decode_manifest(path, &data)
            .await?;
        for file in files.values_mut() {
            file.migrate_missing_piece_selection();
        }
        Ok(files)
    }

    pub(super) async fn save_data(
        &self,
        files: &HashMap<String, FileItem>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let _write_guard = TASK_STATE_WRITE_LOCK.lock().await;
        let path = Path::new(self.data_path);
        let state_directory = path
            .parent()
            .ok_or("file manager data path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;
        let data = self
            .store
            .checkpoint_codec
            .encode_manifest(path, files)
            .await?;
        write_owner_only_atomic(path, &data).await?;
        Ok(())
    }

    pub(super) async fn save_file_state_exact(
        &self,
        file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let _write_guard = TASK_STATE_WRITE_LOCK.lock().await;
        let manifest_path = Path::new(self.data_path);
        prepare_sensitive_file_for_read(manifest_path, &manifest_path.with_extension("json.tmp"))
            .await?;
        let mut files: HashMap<String, FileItem> = match tokio::fs::read(self.data_path).await {
            Ok(data) => {
                self.store
                    .checkpoint_codec
                    .decode_manifest(manifest_path, &data)
                    .await?
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(error) => return Err(error.into()),
        };
        files.insert(file.id.clone(), file.clone());

        let state_directory = manifest_path
            .parent()
            .ok_or("file manager data path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;
        let encoded = self
            .store
            .checkpoint_codec
            .encode_manifest(manifest_path, &files)
            .await?;
        write_owner_only_atomic(manifest_path, &encoded).await?;

        let download_directory = file.dir_path.as_deref().ok_or("dir path is none")?;
        let task_path =
            Path::new(download_directory).join(format!("{}.rbittorrent", file.metainfo.info.name));
        let encoded = self
            .store
            .checkpoint_codec
            .encode_file(&task_path, file)
            .await?;
        write_owner_only_atomic(&task_path, &encoded).await?;
        Ok(())
    }

    pub(super) async fn save_completed_file_state(
        &self,
        file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut timing = Timing::new(TimingKind::Caller, "v1", &file.id);
        let _slot = measure(
            &mut timing.slot_wait_us,
            self.store.checkpoint_slots.acquire(),
        )
        .await?;
        let request = std::sync::Arc::new(CheckpointRequest {
            file: file.clone(),
            result: std::sync::Mutex::new(None),
        });
        {
            let mut pending = self
                .store
                .checkpoint_pending
                .lock()
                .expect("checkpoint queue poisoned");
            pending.retain(|entry| entry.strong_count() != 0);
            pending.push(std::sync::Arc::downgrade(&request));
        }
        let _writer = measure(
            &mut timing.writer_wait_us,
            self.store.checkpoint_writer.lock(),
        )
        .await;
        if let Some(result) = request
            .result
            .lock()
            .expect("checkpoint result poisoned")
            .take()
        {
            timing.finish(result.is_ok());
            return result.map_err(Into::into);
        }
        let mut batch_timing = Timing::new(TimingKind::Batch, "v1", &file.id);
        // The reader fences exact saves/removal, but does not retain cancelled
        // followers. Keep only weak candidates throughout resource resolution
        // and lock waiting, including a possible reader-to-writer fallback gap.
        let admission = resource_lock::begin_completed().await;
        let mut candidates: Vec<_> = self
            .store
            .checkpoint_pending
            .lock()
            .expect("checkpoint queue poisoned")
            .drain(..)
            .collect();
        let own_request = std::sync::Arc::downgrade(&request);
        if !candidates.iter().any(|entry| entry.ptr_eq(&own_request)) {
            candidates.push(own_request);
        }
        let mut paths = vec![PathBuf::from(self.data_path)];
        for candidate in &candidates {
            if let Some(entry) = candidate.upgrade() {
                let Some(directory) = entry.file.dir_path.as_deref() else {
                    // Preserve per-request validation/errors in the old writer
                    // instead of rejecting the entire batch during planning.
                    paths.clear();
                    break;
                };
                paths.push(
                    Path::new(directory)
                        .join(format!("{}.rbittorrent", entry.file.metainfo.info.name)),
                );
            }
        }
        // New queue arrivals are left for the next batch: their sidecar paths
        // were not part of this complete resource set.
        let _write_guard = admission.lock(&paths).await;
        batch_timing.write_lock_wait_us = _write_guard.wait_us;
        batch_timing.lock_resolve_us = _write_guard.resolve_us;
        batch_timing.lock_scope = _write_guard.scope;
        let grouping_clock = Clock::start();
        let mut batch_success = true;
        let mut batch: Vec<_> = candidates
            .into_iter()
            .filter_map(|entry| entry.upgrade())
            .collect();
        // A cancelled leader may have drained this request without committing it.
        // Its caller still owns the snapshot and can safely retry under the lock.
        if !batch
            .iter()
            .any(|entry| std::sync::Arc::ptr_eq(entry, &request))
        {
            batch.push(request.clone());
        }
        batch_timing.requests = batch.len();
        let mut groups: HashMap<String, (FileItem, Vec<std::sync::Arc<CheckpointRequest>>)> =
            HashMap::new();
        for entry in batch {
            let validation = Self::validate_completed_file_state(&entry.file);
            if let Err(error) = validation {
                batch_success = false;
                *entry.result.lock().expect("checkpoint result poisoned") =
                    Some(Err(error.to_string()));
                continue;
            }
            if let Some((merged, callers)) = groups.get_mut(&entry.file.id) {
                if let Err(error) = Self::merge_completed_file_state(merged, &entry.file) {
                    batch_success = false;
                    *entry.result.lock().expect("checkpoint result poisoned") =
                        Some(Err(error.to_string()));
                    continue;
                }
                callers.push(entry);
            } else {
                groups.insert(entry.file.id.clone(), (entry.file.clone(), vec![entry]));
            }
        }
        batch_timing.grouping_us = grouping_clock.elapsed_us();
        batch_timing.groups = groups.len();
        for (snapshot, callers) in groups.into_values() {
            let count = callers.len();
            let result = self
                .write_completed_file_state(&snapshot, count)
                .await
                .map_err(|error| error.to_string());
            batch_success &= result.is_ok();
            for caller in callers {
                *caller.result.lock().expect("checkpoint result poisoned") = Some(result.clone());
            }
        }
        batch_timing.finish(batch_success);
        let result = request
            .result
            .lock()
            .expect("checkpoint result poisoned")
            .take()
            .expect("checkpoint batch omitted its caller");
        timing.finish(result.is_ok());
        result.map_err(Into::into)
    }

    #[cfg(test)]
    pub(super) async fn write_completed_with_test_admission(
        &self,
        file: &FileItem,
        admission: &TestAdmission,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = file.dir_path.as_deref().ok_or("dir path is none")?;
        let paths = [
            PathBuf::from(self.data_path),
            Path::new(directory).join(format!("{}.rbittorrent", file.metainfo.info.name)),
        ];
        let _guard = admission.lock(&paths).await?;
        self.write_completed_file_state(file, 1).await
    }

    async fn write_completed_file_state(
        &self,
        file: &FileItem,
        requests: usize,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut timing = Timing::new(TimingKind::Storage, "v1", &file.id);
        timing.requests = requests;
        let result = async {
            let manifest_path = Path::new(self.data_path);
            let mut files: HashMap<String, FileItem> = measure(&mut timing.read_decode_us, async {
                prepare_sensitive_file_for_read(
                    manifest_path,
                    &manifest_path.with_extension("json.tmp"),
                )
                .await?;
                let files = match tokio::fs::read(self.data_path).await {
                    Ok(data) => {
                        self.store
                            .checkpoint_codec
                            .decode_manifest(manifest_path, &data)
                            .await?
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
                    Err(error) => return Err(error.into()),
                };
                Ok::<_, Box<dyn std::error::Error>>(files)
            })
            .await?;
            let merge_clock = Clock::start();
            let mut merged = file.clone();
            if let Some(persisted) = files.get(&file.id) {
                Self::merge_completed_file_state(&mut merged, persisted)?;
            } else {
                Self::validate_completed_file_state(&merged)?;
            }
            files.insert(merged.id.clone(), merged.clone());
            timing.merge_us = merge_clock.elapsed_us();

            let state_directory = manifest_path
                .parent()
                .ok_or("file manager data path has no parent directory")?;
            measure(
                &mut timing.prepare_us,
                tokio::fs::create_dir_all(state_directory),
            )
            .await?;
            let encoded = measure(
                &mut timing.encode_prepare_us,
                self.store
                    .checkpoint_codec
                    .encode_manifest(manifest_path, &files),
            )
            .await?;
            write_checkpoint_atomic(
                manifest_path,
                &encoded,
                &mut timing.atomic,
                #[cfg(feature = "checkpoint-blocking-diagnostics")]
                super::checkpoint_diagnostic::WriteContext::new("v1", &file.id, "manifest"),
            )
            .await?;

            let download_directory = merged.dir_path.as_deref().ok_or("dir path is none")?;
            let task_path = Path::new(download_directory)
                .join(format!("{}.rbittorrent", merged.metainfo.info.name));
            let encoded = measure(
                &mut timing.encode_prepare_us,
                self.store.checkpoint_codec.encode_file(&task_path, &merged),
            )
            .await?;
            write_checkpoint_atomic(
                &task_path,
                &encoded,
                &mut timing.atomic,
                #[cfg(feature = "checkpoint-blocking-diagnostics")]
                super::checkpoint_diagnostic::WriteContext::new("v1", &file.id, "sidecar"),
            )
            .await?;
            Ok(())
        }
        .await;
        timing.finish(result.is_ok());
        result
    }

    fn merge_completed_file_state(
        snapshot: &mut FileItem,
        persisted: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if snapshot.id != persisted.id
            || snapshot.metainfo.info != persisted.metainfo.info
            || snapshot.dir_path != persisted.dir_path
            || snapshot.total_size != persisted.total_size
        {
            return Err("persisted file identity does not match completed snapshot".into());
        }
        if snapshot.selected_pieces != persisted.selected_pieces {
            return Err("persisted piece selection does not match completed snapshot".into());
        }
        Self::validate_completed_file_state(snapshot)?;
        Self::validate_completed_file_state(persisted)?;
        for piece_index in 0..snapshot.verified_pieces.len() {
            let completed =
                snapshot.verified_pieces[piece_index] || persisted.verified_pieces[piece_index];
            snapshot.finished_pieces[piece_index] = completed;
            snapshot.verified_pieces[piece_index] = completed;
        }
        snapshot.downloaded = snapshot.downloaded.max(persisted.downloaded);
        snapshot.uploaded = snapshot.uploaded.max(persisted.uploaded);
        snapshot.refresh_selection_progress();
        Ok(())
    }

    fn validate_completed_file_state(file: &FileItem) -> Result<(), Box<dyn std::error::Error>> {
        let piece_count = file.metainfo.info.pieces.len();
        if file.selected_pieces.len() != piece_count
            || file.finished_pieces.len() != piece_count
            || file.verified_pieces.len() != piece_count
        {
            return Err("completed file piece state length does not match metadata".into());
        }
        if file.finished_pieces != file.verified_pieces {
            return Err("completed file finished and verified piece states differ".into());
        }
        Ok(())
    }

    pub(super) async fn remove_file(
        &self,
        file_id: &str,
    ) -> Result<Option<FileItem>, Box<dyn std::error::Error>> {
        let _write_guard = TASK_STATE_WRITE_LOCK.lock().await;
        let path = Path::new(self.data_path);
        prepare_sensitive_file_for_read(path, &path.with_extension("json.tmp")).await?;
        let mut files: HashMap<String, FileItem> = match tokio::fs::read(path).await {
            Ok(data) => {
                self.store
                    .checkpoint_codec
                    .decode_manifest(path, &data)
                    .await?
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(error) => return Err(error.into()),
        };
        let persisted_file = files.remove(file_id);
        if persisted_file.is_some() {
            let state_directory = path
                .parent()
                .ok_or("file manager data path has no parent directory")?;
            tokio::fs::create_dir_all(state_directory).await?;
            let encoded = self
                .store
                .checkpoint_codec
                .encode_manifest(path, &files)
                .await?;
            write_owner_only_atomic(path, &encoded).await?;
        }
        Ok(persisted_file)
    }
    pub(super) async fn decode_file(
        &self,
        path: &Path,
        encoded: &[u8],
    ) -> Result<FileItem, Box<dyn std::error::Error>> {
        self.store.checkpoint_codec.decode_file(path, encoded).await
    }
}
