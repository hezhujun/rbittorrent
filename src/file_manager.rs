mod recovery_pipeline;
#[cfg(test)]
mod recovery_pipeline_tests;
mod recovery_read;
mod recovery_timing;
use recovery_timing::{Phase as RecoveryPhase, RecoveryTiming};
mod cache_store;
mod checkpoint_codec;
#[cfg(feature = "checkpoint-blocking-diagnostics")]
mod checkpoint_diagnostic;
#[cfg(all(test, unix))]
mod checkpoint_permission_tests;
mod checkpoint_timing;
#[cfg(test)]
mod revalidation_tests;
mod v2_checkpoint_lock;
use checkpoint_timing::{AtomicTiming, Clock, Kind as TimingKind, Timing, measure};
mod payload_policy;
use payload_policy::PayloadPolicy;
mod checkpoint_store;
#[cfg(test)]
mod checkpoint_store_tests;
use cache_store::CacheStore;
#[cfg(test)]
use cache_store::peer_cache_write_lock;
#[cfg(test)]
use checkpoint_store::MAX_PENDING_CHECKPOINTS;
use checkpoint_store::{CheckpointStore, TASK_STATE_WRITE_LOCK};
pub(crate) mod payload_delete;

use once_cell::sync::OnceCell;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
#[cfg(test)]
use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom};

use crate::atomic_file::{AtomicStateFile, cleanup_legacy_temporary};
use crate::dht::{
    routing_cache::DhtRoutingCache,
    snapshot::{RoutingNodeSnapshot, RoutingNodeSnapshot6},
};
use crate::metainfo::{Metainfo, MetainfoFile, MetainfoV2};
use crate::peer::block::verify_piece_hash;
use crate::tracker::response::PeerInfo;

static PAYLOAD_PATH_RESERVATIONS: std::sync::LazyLock<
    tokio::sync::Mutex<HashMap<PathBuf, String>>,
> = std::sync::LazyLock::new(|| tokio::sync::Mutex::new(HashMap::new()));

pub(crate) fn check_preparation_shutdown(
    shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
) -> std::io::Result<()> {
    if shutdown.is_some_and(|receiver| *receiver.borrow()) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "torrent preparation cancelled",
        ));
    }
    Ok(())
}

pub(crate) async fn write_owner_only_atomic(
    path: &Path,
    contents: &[u8],
) -> Result<(), Box<dyn std::error::Error>> {
    write_owner_only_atomic_inner(
        path,
        contents,
        None,
        #[cfg(feature = "checkpoint-blocking-diagnostics")]
        None,
    )
    .await
}

async fn write_checkpoint_atomic(
    path: &Path,
    contents: &[u8],
    timing: &mut AtomicTiming,
    #[cfg(feature = "checkpoint-blocking-diagnostics")] context: Option<
        checkpoint_diagnostic::WriteContext<'_>,
    >,
) -> Result<(), Box<dyn std::error::Error>> {
    timing.attempts += 1;
    let clock = Clock::start();
    let result = write_owner_only_atomic_inner(
        path,
        contents,
        Some(timing),
        #[cfg(feature = "checkpoint-blocking-diagnostics")]
        context,
    )
    .await;
    timing.elapsed_us = timing.elapsed_us.saturating_add(clock.elapsed_us());
    if result.is_ok() {
        timing.writes += 1;
    }
    result
}

async fn write_owner_only_atomic_inner(
    path: &Path,
    contents: &[u8],
    mut timing: Option<&mut AtomicTiming>,
    #[cfg(feature = "checkpoint-blocking-diagnostics")] context: Option<
        checkpoint_diagnostic::WriteContext<'_>,
    >,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut phase = timing.as_ref().map(|_| Clock::start());
    let mut write = AtomicStateFile::create(path).await?;
    let error = {
        let result: Result<(), Box<dyn std::error::Error>> = async {
            #[cfg(unix)]
            {
                #[cfg(test)]
                checkpoint_permission_tests::record(
                    checkpoint_permission_tests::Chmod::AtomicTemporary,
                );
                write.set_owner_only().await?;
            }
            if let (Some(timing), Some(clock)) = (timing.as_deref_mut(), phase.take()) {
                timing.prepare_us = timing.prepare_us.saturating_add(clock.elapsed_us());
                phase = Some(Clock::start());
            }
            write.write_and_flush(contents).await?;
            if let (Some(timing), Some(clock)) = (timing.as_deref_mut(), phase.take()) {
                timing.write_flush_us = timing.write_flush_us.saturating_add(clock.elapsed_us());
                phase = Some(Clock::start());
            }
            #[cfg(feature = "checkpoint-blocking-diagnostics")]
            checkpoint_diagnostic::phase(context.as_ref(), "sync_data", write.sync_data()).await?;
            #[cfg(not(feature = "checkpoint-blocking-diagnostics"))]
            write.sync_data().await?;
            if let (Some(timing), Some(clock)) = (timing.as_deref_mut(), phase.take()) {
                timing.sync_us = timing.sync_us.saturating_add(clock.elapsed_us());
                phase = Some(Clock::start());
            }
            write.close();
            #[cfg(feature = "checkpoint-blocking-diagnostics")]
            checkpoint_diagnostic::phase(context.as_ref(), "rename", write.replace()).await?;
            #[cfg(not(feature = "checkpoint-blocking-diagnostics"))]
            write.replace().await?;
            if let (Some(timing), Some(clock)) = (timing.as_deref_mut(), phase.take()) {
                timing.rename_us = timing.rename_us.saturating_add(clock.elapsed_us());
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => return Ok(()),
            Err(error) => error.to_string(),
        }
    };
    write.discard().await;
    Err(std::io::Error::other(error).into())
}

async fn prepare_sensitive_file_for_read(
    path: &Path,
    legacy_temporary: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    cleanup_legacy_temporary(legacy_temporary).await?;
    match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
            return Err("sensitive state path is not a regular file".into());
        }
        Ok(metadata) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;

                // Inspect this operation's metadata, including special mode bits.
                // Do not remember permission checks across checkpoint operations.
                if metadata.permissions().mode() & 0o7777 != 0o600 {
                    #[cfg(test)]
                    checkpoint_permission_tests::record(checkpoint_permission_tests::Chmod::File);
                    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
                        .await?;
                }
            }
            #[cfg(not(unix))]
            let _ = metadata;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

#[cfg(test)]
pub(crate) async fn lock_task_state_writes_for_test() -> tokio::sync::RwLockWriteGuard<'static, ()>
{
    TASK_STATE_WRITE_LOCK.lock().await
}

#[cfg(test)]
pub(crate) async fn lock_v2_task_state_writes_for_test(
    path: &Path,
) -> Result<impl Send + use<>, Box<dyn std::error::Error>> {
    let serial = v2_checkpoint_lock::TEST_SERIAL.lock().await;
    Ok((v2_checkpoint_lock::acquire(path).await?, serial))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PieceFileChunk {
    file_index: usize,
    file_offset: u64,
    length: u64,
}

impl PieceFileChunk {
    pub fn file_index(&self) -> usize {
        self.file_index
    }

    pub fn file_offset(&self) -> u64 {
        self.file_offset
    }

    pub fn length(&self) -> u64 {
        self.length
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerSource {
    Tracker,
    Explicit,
    Dht,
    SuccessfulConnection,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct CachedPeer {
    pub peer: PeerInfo,
    pub source: PeerSource,
    pub last_successful_at: Option<u64>,
    /// Last complete piece verified and committed from this endpoint. Legacy
    /// handshake timestamps are retained for diagnostics, not supply ranking.
    #[serde(default)]
    pub last_verified_at: Option<u64>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum FileDownloadStatus {
    Init,
    Downloading,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileItem {
    pub id: String,
    pub metainfo: Metainfo,
    pub metainfo_file_path: Option<String>,
    pub dir_path: Option<String>,

    pub status: FileDownloadStatus,
    pub total_size: u64,
    pub downloaded: u64,
    pub uploaded: u64,
    pub left: u64,
    #[serde(default)]
    pub selected_pieces: Vec<bool>,
    pub finished_pieces: Vec<bool>,
    pub verified_pieces: Vec<bool>,

    // 1s 内下载速度
    pub download_speed: u64,
    // 1s 内上传速度
    pub upload_speed: u64,

    #[serde(skip)]
    pub piece_to_files_map: OnceCell<HashMap<u64, Vec<PieceFileChunk>>>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct V2FileItem {
    pub id: String,
    pub info_hash: [u8; 32],
    pub metainfo: MetainfoV2,
    pub download_directory: PathBuf,
    pub status: FileDownloadStatus,
    pub total_size: u64,
    pub downloaded: u64,
    pub uploaded: u64,
    pub left: u64,
    pub selected_pieces: Vec<bool>,
    pub finished_pieces: Vec<bool>,
    pub verified_pieces: Vec<bool>,
}

impl V2FileItem {
    pub fn is_partial_seed(&self) -> bool {
        is_partial_seed(self.left, &self.selected_pieces)
    }

    pub fn new(
        metainfo: MetainfoV2,
        info_hash: [u8; 32],
        download_directory: PathBuf,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let total_size = metainfo
            .info
            .files
            .iter()
            .try_fold(0_u64, |total, file| total.checked_add(file.length))
            .ok_or("v2 torrent total length overflow")?;
        let piece_count = metainfo.piece_count();
        Ok(Self {
            id: hex::encode(info_hash),
            info_hash,
            metainfo,
            download_directory,
            status: if total_size == 0 {
                FileDownloadStatus::Completed
            } else {
                FileDownloadStatus::Init
            },
            total_size,
            downloaded: 0,
            uploaded: 0,
            left: total_size,
            selected_pieces: vec![true; piece_count],
            finished_pieces: vec![false; piece_count],
            verified_pieces: vec![false; piece_count],
        })
    }
}

pub struct V2FileManager {
    file: V2FileItem,
    state_path: Option<PathBuf>,
    restored_from_state: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
struct V2ResumeState {
    info_hash: [u8; 32],
    total_size: u64,
    downloaded: u64,
    uploaded: u64,
    selected_pieces: Vec<bool>,
    finished_pieces: Vec<bool>,
    verified_pieces: Vec<bool>,
}

impl V2FileManager {
    pub fn new(file: V2FileItem) -> Self {
        Self {
            file,
            state_path: None,
            restored_from_state: false,
        }
    }

    pub fn file(&self) -> &V2FileItem {
        &self.file
    }

    pub(crate) fn checkpoint_copy(&self) -> Self {
        Self {
            file: self.file.clone(),
            state_path: self.state_path.clone(),
            restored_from_state: self.restored_from_state,
        }
    }

    pub async fn enable_persistence(
        &mut self,
        state_directory: impl AsRef<Path>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let path = state_directory
            .as_ref()
            .join(format!("{}.v2.json", self.file.id));
        cleanup_legacy_temporary(&path.with_extension("json.tmp")).await?;
        match tokio::fs::read(&path).await {
            Ok(data) => {
                let state: V2ResumeState = serde_json::from_slice(&data)?;
                self.restore_state(state)?;
                self.restored_from_state = true;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        self.state_path = Some(path);
        Ok(())
    }

    /// Load saved claims for a stopped inventory entry without accessing payload.
    /// A running task must still call `resume_from_disk` before using these claims.
    pub async fn load_inventory_state(
        &mut self,
        state_directory: impl AsRef<Path>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let path = state_directory
            .as_ref()
            .join(format!("{}.v2.json", self.file.id));
        let encoded = tokio::fs::read(&path).await?;
        self.restore_state(serde_json::from_slice(&encoded)?)?;
        let verified_bytes = self
            .file
            .verified_pieces
            .iter()
            .enumerate()
            .filter(|(_, verified)| **verified)
            .try_fold(0_u64, |total, (index, _)| {
                total.checked_add(
                    self.file
                        .metainfo
                        .piece_location(index)
                        .expect("resume piece count validated")
                        .length,
                )
            })
            .ok_or("verified v2 byte count overflow")?;
        self.file.left = self.file.total_size.saturating_sub(verified_bytes);
        self.file.status = if self.file.left == 0 {
            FileDownloadStatus::Completed
        } else if verified_bytes > 0 {
            FileDownloadStatus::Downloading
        } else {
            FileDownloadStatus::Init
        };
        self.state_path = Some(path);
        self.restored_from_state = true;
        Ok(())
    }

    fn restore_state(&mut self, state: V2ResumeState) -> Result<(), Box<dyn std::error::Error>> {
        let piece_count = self.file.metainfo.piece_count();
        if state.info_hash != self.file.info_hash || state.total_size != self.file.total_size {
            return Err("v2 resume state identity does not match metainfo".into());
        }
        if state.selected_pieces.len() != piece_count
            || state.finished_pieces.len() != piece_count
            || state.verified_pieces.len() != piece_count
        {
            return Err("v2 resume state piece count does not match metainfo".into());
        }
        self.file.downloaded = state.downloaded;
        self.file.uploaded = state.uploaded;
        self.file.selected_pieces = state.selected_pieces;
        self.file.finished_pieces = state.finished_pieces;
        self.file.verified_pieces = state.verified_pieces;
        Ok(())
    }

    pub async fn persist_state(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.persist_completed_state().await
    }

    pub(crate) async fn release_payload_reservations(
        &self,
    ) -> Result<(), Box<dyn std::error::Error>> {
        RuntimeDataManager::release_v2_payload_reservations(&self.file).await
    }

    async fn persist_state_exact(&self) -> Result<(), Box<dyn std::error::Error>> {
        let Some(path) = &self.state_path else {
            return Ok(());
        };
        let _write_guard = v2_checkpoint_lock::acquire(path).await?;
        let state = V2ResumeState {
            info_hash: self.file.info_hash,
            total_size: self.file.total_size,
            downloaded: self.file.downloaded,
            uploaded: self.file.uploaded,
            selected_pieces: self.file.selected_pieces.clone(),
            finished_pieces: self.file.finished_pieces.clone(),
            verified_pieces: self.file.verified_pieces.clone(),
        };
        write_owner_only_atomic(path, &serde_json::to_vec_pretty(&state)?).await?;
        Ok(())
    }

    pub(crate) async fn persist_completed_state(&self) -> Result<(), Box<dyn std::error::Error>> {
        let Some(path) = &self.state_path else {
            return Ok(());
        };
        let mut caller = Timing::new(TimingKind::Caller, "v2", &self.file.id);
        let mut batch = Timing::new(TimingKind::Batch, "v2", &self.file.id);
        batch.requests = 1;
        let write_guard = match v2_checkpoint_lock::acquire(path).await {
            Ok(guard) => guard,
            Err(error) => {
                batch.finish(false);
                caller.finish(false);
                return Err(error.into());
            }
        };
        batch.write_lock_wait_us = write_guard.wait_us;
        batch.lock_resolve_us = write_guard.resolve_us;
        batch.lock_scope = write_guard.scope;
        batch.groups = 1;
        let mut timing = Timing::new(TimingKind::Storage, "v2", &self.file.id);
        timing.requests = 1;
        let result = async {
            let merge_clock = Clock::start();
            let mut state = V2ResumeState {
                info_hash: self.file.info_hash,
                total_size: self.file.total_size,
                downloaded: self.file.downloaded,
                uploaded: self.file.uploaded,
                selected_pieces: self.file.selected_pieces.clone(),
                finished_pieces: self.file.finished_pieces.clone(),
                verified_pieces: self.file.verified_pieces.clone(),
            };
            timing.merge_us = merge_clock.elapsed_us();
            let persisted = measure(&mut timing.read_decode_us, async {
                match tokio::fs::read(path).await {
                    Ok(data) => {
                        let persisted: V2ResumeState = serde_json::from_slice(&data)?;
                        Ok(Some(persisted))
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(error) => Err(Box::<dyn std::error::Error>::from(error)),
                }
            })
            .await?;
            let merge_clock = Clock::start();
            if let Some(persisted) = persisted {
                Self::merge_completed_resume_state(&mut state, &persisted)?;
            }
            timing.merge_us = timing.merge_us.saturating_add(merge_clock.elapsed_us());
            let encoded = measure(&mut timing.encode_prepare_us, async {
                serde_json::to_vec_pretty(&state)
            })
            .await?;
            write_checkpoint_atomic(
                path,
                &encoded,
                &mut timing.atomic,
                #[cfg(feature = "checkpoint-blocking-diagnostics")]
                checkpoint_diagnostic::WriteContext::new("v2", &self.file.id, "resume"),
            )
            .await?;
            Ok(())
        }
        .await;
        timing.finish(result.is_ok());
        batch.finish(result.is_ok());
        caller.finish(result.is_ok());
        result
    }

    fn merge_completed_resume_state(
        snapshot: &mut V2ResumeState,
        persisted: &V2ResumeState,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if snapshot.info_hash != persisted.info_hash || snapshot.total_size != persisted.total_size
        {
            return Err(
                "persisted v2 resume state identity does not match completed snapshot".into(),
            );
        }
        if snapshot.selected_pieces != persisted.selected_pieces {
            return Err("persisted v2 piece selection does not match completed snapshot".into());
        }
        let piece_count = snapshot.selected_pieces.len();
        if snapshot.finished_pieces.len() != piece_count
            || snapshot.verified_pieces.len() != piece_count
            || persisted.finished_pieces.len() != piece_count
            || persisted.verified_pieces.len() != piece_count
        {
            return Err("persisted v2 piece state length does not match completed snapshot".into());
        }
        if snapshot.finished_pieces != snapshot.verified_pieces
            || persisted.finished_pieces != persisted.verified_pieces
        {
            return Err("persisted v2 finished and verified piece states differ".into());
        }
        for piece_index in 0..piece_count {
            let completed =
                snapshot.verified_pieces[piece_index] || persisted.verified_pieces[piece_index];
            snapshot.finished_pieces[piece_index] = completed;
            snapshot.verified_pieces[piece_index] = completed;
        }
        snapshot.downloaded = snapshot.downloaded.max(persisted.downloaded);
        snapshot.uploaded = snapshot.uploaded.max(persisted.uploaded);
        Ok(())
    }

    pub async fn resume_from_disk(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        self.resume_from_disk_with_shutdown(None).await
    }

    pub(crate) async fn resume_from_disk_with_shutdown(
        &mut self,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut timing = RecoveryTiming::new("v2", "resume_v2", &self.file.id);
        let result = self
            .resume_from_disk_with_shutdown_timed(shutdown, &mut timing)
            .await;
        timing.finish(&result);
        result
    }

    async fn resume_from_disk_with_shutdown_timed(
        &mut self,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
        timing: &mut RecoveryTiming,
    ) -> Result<(), Box<dyn std::error::Error>> {
        check_preparation_shutdown(shutdown)?;
        timing.phase(RecoveryPhase::Path);
        let normalized_payload_paths =
            RuntimeDataManager::normalized_v2_payload_paths(&self.file).await?;
        timing.phase(RecoveryPhase::LockWait);
        let mut payload_reservations = PAYLOAD_PATH_RESERVATIONS.lock().await;
        timing.phase(RecoveryPhase::State);
        RuntimeDataManager::ensure_payload_reservations_available(
            &self.file.id,
            &normalized_payload_paths,
            &payload_reservations,
        )?;
        let newly_reserved = RuntimeDataManager::record_new_payload_reservations(
            &self.file.id,
            &normalized_payload_paths,
            &mut payload_reservations,
        );
        drop(payload_reservations);

        let error = {
            let result: Result<(), Box<dyn std::error::Error>> = async {
                timing.phase(RecoveryPhase::Path);
                let unmanaged_payload_exists = if self.restored_from_state {
                    RuntimeDataManager::prepare_restored_v2_payload_paths(&self.file).await?;
                    false
                } else {
                    FileManager::v2_payload_exists(
                        &self.file.metainfo,
                        &self.file.download_directory,
                    )
                    .await?
                };
                let verified = FileManager::verify_existing_v2_pieces_with_shutdown(
                    &self.file.metainfo,
                    &self.file.download_directory,
                    shutdown,
                    timing,
                )
                .await?;
                if unmanaged_payload_exists && verified.iter().any(|verified| !verified) {
                    return Err("refusing to overwrite an unmanaged v2 payload".into());
                }
                timing.phase(RecoveryPhase::State);
                let verified_bytes = verified
                    .iter()
                    .enumerate()
                    .filter(|(_, verified)| **verified)
                    .try_fold(0_u64, |total, (piece_index, _)| {
                        let length = self
                            .file
                            .metainfo
                            .piece_location(piece_index)
                            .expect("verified piece indices always have a location")
                            .length;
                        total.checked_add(length)
                    })
                    .ok_or("verified v2 byte count overflow")?;
                check_preparation_shutdown(shutdown)?;
                // Once exact persistence begins, finish it and return the new
                // snapshot even if Stop arrives; its owner must retain cleared bits.
                self.file.finished_pieces.clone_from(&verified);
                self.file.verified_pieces = verified;
                self.file.left = self.file.total_size.saturating_sub(verified_bytes);
                self.file.status = if self.file.left == 0 {
                    FileDownloadStatus::Completed
                } else if verified_bytes > 0 {
                    FileDownloadStatus::Downloading
                } else {
                    FileDownloadStatus::Init
                };
                if self.file.verified_pieces.iter().all(|verified| *verified) {
                    timing.phase(RecoveryPhase::Path);
                    FileManager::materialize_v2_empty_files(
                        &self.file.metainfo,
                        &self.file.download_directory,
                    )
                    .await?;
                }
                timing.phase(RecoveryPhase::Checkpoint);
                timing.checkpoint_attempts += u64::from(self.state_path.is_some());
                self.persist_state_exact().await?;
                timing.checkpoint_writes += u64::from(self.state_path.is_some());
                timing.phase(RecoveryPhase::State);
                Ok(())
            }
            .await;
            match result {
                Ok(()) => return Ok(()),
                Err(error) => (
                    error
                        .downcast_ref::<std::io::Error>()
                        .map_or(std::io::ErrorKind::Other, std::io::Error::kind),
                    error.to_string(),
                ),
            }
        };
        timing.phase(RecoveryPhase::State);
        RuntimeDataManager::rollback_new_payload_reservations(&self.file.id, &newly_reserved).await;
        Err(std::io::Error::new(error.0, error.1).into())
    }

    pub async fn verify_and_write_piece(
        &mut self,
        piece_index: usize,
        piece: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.verify_and_write_piece_without_checkpoint(piece_index, piece)
            .await?;
        self.persist_completed_state().await?;
        Ok(())
    }

    pub(crate) async fn verify_and_write_piece_without_checkpoint(
        &mut self,
        piece_index: usize,
        piece: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let selected = *self
            .file
            .selected_pieces
            .get(piece_index)
            .ok_or("piece index out of range")?;
        if !selected {
            return Err("piece is not selected for download".into());
        }
        if self.file.finished_pieces[piece_index] || self.file.verified_pieces[piece_index] {
            return Err("piece is already completed".into());
        }
        FileManager::verify_and_write_v2_piece(
            &self.file.metainfo,
            &self.file.download_directory,
            piece_index,
            piece,
        )
        .await?;
        let completes_torrent = self
            .file
            .verified_pieces
            .iter()
            .enumerate()
            .all(|(index, verified)| index == piece_index || *verified);
        if completes_torrent {
            FileManager::materialize_v2_empty_files(
                &self.file.metainfo,
                &self.file.download_directory,
            )
            .await?;
        }
        let piece_length = u64::try_from(piece.len())?;
        self.file.downloaded = self
            .file
            .downloaded
            .checked_add(piece_length)
            .ok_or("downloaded byte count overflow")?;
        self.file.left = self
            .file
            .left
            .checked_sub(piece_length)
            .ok_or("piece length exceeds bytes left")?;
        self.file.finished_pieces[piece_index] = true;
        self.file.verified_pieces[piece_index] = true;
        self.file.status = if self.file.verified_pieces.iter().all(|verified| *verified) {
            FileDownloadStatus::Completed
        } else {
            FileDownloadStatus::Downloading
        };
        Ok(())
    }
}

impl std::ops::Deref for V2FileManager {
    type Target = V2FileItem;

    fn deref(&self) -> &Self::Target {
        &self.file
    }
}

impl std::ops::DerefMut for V2FileManager {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.file
    }
}

impl FileItem {
    pub fn is_partial_seed(&self) -> bool {
        is_partial_seed(self.left, &self.selected_pieces)
    }

    pub fn get_path(&self) -> Option<PathBuf> {
        self.dir_path.as_deref().map(PathBuf::from)
    }

    fn migrate_missing_piece_selection(&mut self) {
        if self.selected_pieces.is_empty() && !self.metainfo.info.pieces.is_empty() {
            self.selected_pieces = vec![true; self.metainfo.info.pieces.len()];
        }
    }

    fn piece_size(&self, piece_index: usize) -> u64 {
        let piece_length = self.metainfo.info.piece_length as u64;
        let piece_start = (piece_index as u64).saturating_mul(piece_length);
        self.total_size
            .saturating_sub(piece_start)
            .min(piece_length)
    }

    pub fn selected_total_bytes(&self) -> u64 {
        self.selected_pieces
            .iter()
            .enumerate()
            .filter(|(_, selected)| **selected)
            .map(|(index, _)| self.piece_size(index))
            .sum()
    }

    pub fn selected_verified_bytes(&self) -> u64 {
        self.selected_pieces
            .iter()
            .zip(&self.verified_pieces)
            .enumerate()
            .filter(|(_, (selected, verified))| **selected && **verified)
            .map(|(index, _)| self.piece_size(index))
            .sum()
    }

    pub fn refresh_selection_progress(&mut self) {
        self.left = self
            .selected_total_bytes()
            .saturating_sub(self.selected_verified_bytes());
        self.status = if self.left == 0 {
            FileDownloadStatus::Completed
        } else if self.status == FileDownloadStatus::Completed {
            FileDownloadStatus::Downloading
        } else {
            self.status.clone()
        };
    }
}

fn is_partial_seed(left: u64, selected_pieces: &[bool]) -> bool {
    left == 0
        && selected_pieces.iter().any(|selected| *selected)
        && selected_pieces.iter().any(|selected| !selected)
}

impl FileItem {
    /// 初始化 piece_to_files_map
    /// 根据 metainfo 中的文件信息构建 piece 到文件的映射
    pub fn init_piece_to_files_map(&self) {
        if self.piece_to_files_map.get().is_some() {
            return; // 已经初始化过了
        }

        let map = self.build_piece_to_files_map();
        let _ = self.piece_to_files_map.set(map);
    }

    /// 构建 piece 到文件的映射
    /// 返回 piece index 到文件片段列表的映射。
    fn build_piece_to_files_map(&self) -> HashMap<u64, Vec<PieceFileChunk>> {
        let mut map = HashMap::new();
        let piece_length = self.metainfo.info.piece_length as u64;

        match &self.metainfo.info.file_info {
            crate::metainfo::MetainfoFile::File(file_info) => {
                // 单文件模式
                let total_pieces = file_info.length.div_ceil(piece_length);
                for piece_idx in 0..total_pieces {
                    let piece_offset = piece_idx * piece_length;
                    let length = if piece_offset + piece_length > file_info.length {
                        file_info.length - piece_offset
                    } else {
                        piece_length
                    };
                    map.insert(
                        piece_idx,
                        vec![PieceFileChunk {
                            file_index: 0,
                            file_offset: piece_offset,
                            length,
                        }],
                    );
                }
            }
            crate::metainfo::MetainfoFile::Directory(dir_info) => {
                // 多文件模式
                let mut current_piece = 0u64;
                let mut piece_offset_in_file = 0u64;

                for (file_idx, file) in dir_info.files.iter().enumerate() {
                    let mut remaining_file_length = file.length;
                    let mut file_offset = 0u64;

                    while remaining_file_length > 0 {
                        let piece_remaining = piece_length - piece_offset_in_file;
                        let chunk_length = remaining_file_length.min(piece_remaining);

                        map.entry(current_piece)
                            .or_insert_with(Vec::new)
                            .push(PieceFileChunk {
                                file_index: file_idx,
                                file_offset,
                                length: chunk_length,
                            });

                        file_offset += chunk_length;
                        remaining_file_length -= chunk_length;
                        piece_offset_in_file += chunk_length;

                        if piece_offset_in_file >= piece_length {
                            current_piece += 1;
                            piece_offset_in_file = 0;
                        }
                    }
                }
            }
        }

        map
    }
}

impl Metainfo {
    pub fn get_file_path(&self, file_idx: usize) -> Option<PathBuf> {
        match &self.info.file_info {
            MetainfoFile::File(_) => {
                if file_idx != 0 {
                    return None;
                }
                Some(PathBuf::from(self.info.name.clone()))
            }
            MetainfoFile::Directory(inner) => {
                if file_idx >= inner.files.len() {
                    return None;
                }
                let file_info = &inner.files[file_idx];
                let mut path = PathBuf::from(self.info.name.clone());
                path.extend(&file_info.path);
                Some(path)
            }
        }
    }
}

impl FileItem {
    pub fn get_file_relative_path(&self, file_idx: usize) -> Option<PathBuf> {
        self.metainfo.get_file_path(file_idx)
    }

    pub fn get_file_absolute_path(&self, file_idx: usize) -> Option<PathBuf> {
        match &self.dir_path {
            Some(dir_path) => self
                .get_file_relative_path(file_idx)
                .map(|path| Path::new(&dir_path).join(path)),
            None => None,
        }
    }
}

/// Compatibility facade: callers retain their mutable path and loaded inventory.
pub struct RuntimeDataManager {
    pub data_path: String,
    pub files: HashMap<String, FileItem>,
    checkpoints: CheckpointStore,
}

impl RuntimeDataManager {
    pub fn new(data_path: String) -> Self {
        Self {
            data_path,
            files: HashMap::new(),
            checkpoints: CheckpointStore::new(),
        }
    }

    /// Opt in to compact progress records referencing immutable metadata blobs.
    /// Reading a versioned checkpoint also preserves this format on later writes.
    pub fn with_split_checkpoints(self) -> Self {
        self.checkpoints.enable_split();
        self
    }

    pub async fn read_file_state(
        &self,
        path: &Path,
    ) -> Result<FileItem, Box<dyn std::error::Error>> {
        self.checkpoints
            .at(&self.data_path)
            .read_file_state(path)
            .await
    }
    pub async fn load_data(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        self.files = self.checkpoints.at(&self.data_path).load_data().await?;
        Ok(())
    }
    pub async fn save_data(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.checkpoints
            .at(&self.data_path)
            .save_data(&self.files)
            .await
    }
    pub async fn save_file_state(&self, file: &FileItem) -> Result<(), Box<dyn std::error::Error>> {
        self.save_completed_file_state(file).await
    }
    async fn save_file_state_exact(
        &self,
        file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.checkpoints
            .at(&self.data_path)
            .save_file_state_exact(file)
            .await
    }
    pub(crate) async fn save_completed_file_state(
        &self,
        file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.checkpoints
            .at(&self.data_path)
            .save_completed_file_state(file)
            .await
    }

    pub fn metadata_path(&self, info_hash: [u8; 20]) -> PathBuf {
        CacheStore::new(&self.data_path).metadata_path(info_hash)
    }

    pub fn peers_path(&self, info_hash: [u8; 20]) -> PathBuf {
        CacheStore::new(&self.data_path).peers_path(info_hash)
    }

    pub fn dht_routing_path(&self) -> PathBuf {
        DhtRoutingCache::new(&self.data_path).dht_routing_path()
    }

    pub fn dht_routing6_path(&self) -> PathBuf {
        DhtRoutingCache::new(&self.data_path).dht_routing6_path()
    }

    pub async fn save_dht_routing_snapshot(
        &self,
        snapshot: &[RoutingNodeSnapshot],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        DhtRoutingCache::new(&self.data_path)
            .save_dht_routing_snapshot(snapshot)
            .await
    }

    pub async fn load_dht_routing_snapshot(
        &self,
    ) -> Result<Vec<RoutingNodeSnapshot>, Box<dyn std::error::Error>> {
        DhtRoutingCache::new(&self.data_path)
            .load_dht_routing_snapshot()
            .await
    }

    pub async fn save_dht_routing_snapshot6(
        &self,
        snapshot: &[RoutingNodeSnapshot6],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        DhtRoutingCache::new(&self.data_path)
            .save_dht_routing_snapshot6(snapshot)
            .await
    }

    pub async fn load_dht_routing_snapshot6(
        &self,
    ) -> Result<Vec<RoutingNodeSnapshot6>, Box<dyn std::error::Error>> {
        DhtRoutingCache::new(&self.data_path)
            .load_dht_routing_snapshot6()
            .await
    }

    pub async fn load_peers(
        &self,
        info_hash: [u8; 20],
    ) -> Result<Vec<CachedPeer>, Box<dyn std::error::Error>> {
        CacheStore::new(&self.data_path).load_peers(info_hash).await
    }

    pub async fn save_peers(
        &self,
        info_hash: [u8; 20],
        peers: &[CachedPeer],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        CacheStore::new(&self.data_path)
            .save_peers(info_hash, peers)
            .await
    }

    pub async fn merge_peers(
        &self,
        info_hash: [u8; 20],
        peers: impl IntoIterator<Item = CachedPeer>,
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        CacheStore::new(&self.data_path)
            .merge_peers(info_hash, peers)
            .await
    }

    pub async fn save_metadata_supplier(
        &self,
        info_hash: [u8; 20],
        supplier: CachedPeer,
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        CacheStore::new(&self.data_path)
            .save_metadata_supplier(info_hash, supplier)
            .await
    }

    pub async fn record_successful_peer(
        &self,
        info_hash: [u8; 20],
        peer: PeerInfo,
        successful_at: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        CacheStore::new(&self.data_path)
            .record_successful_peer(info_hash, peer, successful_at)
            .await
    }

    pub async fn record_verified_peer(
        &self,
        info_hash: [u8; 20],
        peer: PeerInfo,
        verified_at: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        CacheStore::new(&self.data_path)
            .record_verified_peer(info_hash, peer, verified_at)
            .await
    }

    pub async fn load_metadata(
        &self,
        info_hash: [u8; 20],
    ) -> Result<Option<Vec<u8>>, Box<dyn std::error::Error>> {
        CacheStore::new(&self.data_path)
            .load_metadata(info_hash)
            .await
    }

    pub async fn save_metadata(
        &self,
        info_hash: [u8; 20],
        metadata: &[u8],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        CacheStore::new(&self.data_path)
            .save_metadata(info_hash, metadata)
            .await
    }
}

impl RuntimeDataManager {
    pub async fn add_file(&mut self, file: FileItem) -> Result<(), Box<dyn std::error::Error>> {
        self.add_file_with_shutdown(file, None).await
    }

    pub(crate) async fn add_file_with_shutdown(
        &mut self,
        file: FileItem,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut timing = RecoveryTiming::new("v1", "add_file", &file.id);
        let result = self
            .add_file_with_shutdown_timed(file, shutdown, &mut timing)
            .await;
        timing.finish(&result);
        result
    }

    async fn add_file_with_shutdown_timed(
        &mut self,
        mut file: FileItem,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
        timing: &mut RecoveryTiming,
    ) -> Result<(), Box<dyn std::error::Error>> {
        check_preparation_shutdown(shutdown)?;
        timing.phase(RecoveryPhase::Path);
        let dir_path = file.dir_path.as_deref().ok_or("dir path is none")?;
        let dir = Path::new(dir_path);

        if !dir.exists() {
            tokio::fs::create_dir_all(dir).await?;
        }
        if !dir.is_dir() {
            return Err("dir path is not a directory".into());
        }

        timing.phase(RecoveryPhase::LockWait);
        let mut payload_reservations = PAYLOAD_PATH_RESERVATIONS.lock().await;
        timing.phase(RecoveryPhase::Path);
        let normalized_payload_paths = Self::normalized_payload_paths(&file).await?;
        Self::ensure_payload_reservations_available(
            &file.id,
            &normalized_payload_paths,
            &payload_reservations,
        )?;

        let download_info_filename = format!("{}.rbittorrent", file.metainfo.info.name);
        let download_info_path = dir.join(&download_info_filename);
        {
            timing.phase(RecoveryPhase::LockWait);
            let _write_guard = TASK_STATE_WRITE_LOCK.lock().await;
            timing.phase(RecoveryPhase::Path);
            prepare_sensitive_file_for_read(
                &download_info_path,
                &download_info_path.with_extension("rbittorrent.tmp"),
            )
            .await?;
        }

        timing.phase(RecoveryPhase::State);
        if let Some(restored) = self.files.get(&file.id) {
            PayloadPolicy::validate_restored_file(&file, restored)?;
            let mut updated = restored.clone();
            let selection_changed =
                PayloadPolicy::merge_piece_selection(&mut updated, &file.selected_pieces)?;
            timing.phase(RecoveryPhase::Path);
            Self::validate_restored_payload_paths(&updated).await?;
            let disk_state_changed =
                Self::revalidate_restored_pieces(&mut updated, shutdown, timing).await?;
            if updated.verified_pieces.iter().all(|verified| *verified) {
                timing.phase(RecoveryPhase::Path);
                FileManager::materialize_empty_files(&updated).await?;
                FileManager::materialize_symlinks(&updated).await?;
            }
            let changed = selection_changed || disk_state_changed;
            Self::record_payload_reservations(
                &file.id,
                &normalized_payload_paths,
                &mut payload_reservations,
            );
            drop(payload_reservations);
            if changed {
                timing.phase(RecoveryPhase::Checkpoint);
                timing.checkpoint_attempts += 1;
                self.save_file_state_exact(&updated).await?;
                timing.checkpoint_writes += 1;
                timing.phase(RecoveryPhase::State);
                self.files.insert(updated.id.clone(), updated);
            }
            return Ok(());
        }

        let mut restored_from_sidecar = false;
        timing.phase(RecoveryPhase::State);
        if download_info_path.exists() {
            let buffer = tokio::fs::read(&download_info_path).await?;
            let file_item = self
                .checkpoints
                .at(&self.data_path)
                .decode_file(&download_info_path, &buffer)
                .await
                .map_err(|error| error.to_string());
            match file_item {
                Ok(mut file_item) => {
                    file_item.migrate_missing_piece_selection();
                    if file_item.id != file.id {
                        return Err("file id not match".into());
                    }
                    PayloadPolicy::validate_restored_file(&file, &file_item)?;
                    PayloadPolicy::merge_piece_selection(&mut file_item, &file.selected_pieces)?;
                    timing.phase(RecoveryPhase::Path);
                    Self::validate_restored_payload_paths(&file_item).await?;
                    Self::revalidate_restored_pieces(&mut file_item, shutdown, timing).await?;
                    if file_item.verified_pieces.iter().all(|verified| *verified) {
                        timing.phase(RecoveryPhase::Path);
                        FileManager::materialize_empty_files(&file_item).await?;
                        FileManager::materialize_symlinks(&file_item).await?;
                    }
                    file = file_item;
                    restored_from_sidecar = true;
                }
                Err(error) => {
                    return Err(format!(
                        "invalid resume sidecar {}: {error}",
                        download_info_path.display()
                    )
                    .into());
                }
            }
        }

        if !restored_from_sidecar {
            timing.phase(RecoveryPhase::Path);
            Self::ensure_fresh_payload_paths_available(&file).await?;
        }
        if file.verified_pieces.iter().all(|verified| *verified) {
            timing.phase(RecoveryPhase::Path);
            FileManager::materialize_empty_files(&file).await?;
            FileManager::materialize_symlinks(&file).await?;
        }

        Self::record_payload_reservations(
            &file.id,
            &normalized_payload_paths,
            &mut payload_reservations,
        );
        drop(payload_reservations);
        // Keep the reservation if persistence fails. The manifest rename may already have
        // succeeded before a sidecar write fails, so releasing it could let another task
        // overwrite payload that this identity may already own.
        timing.phase(RecoveryPhase::Checkpoint);
        timing.checkpoint_attempts += 1;
        self.save_file_state_exact(&file).await?;
        timing.checkpoint_writes += 1;
        timing.phase(RecoveryPhase::State);
        self.files.insert(file.id.clone(), file);
        Ok(())
    }

    async fn normalized_payload_paths(
        file: &FileItem,
    ) -> Result<Vec<PathBuf>, Box<dyn std::error::Error>> {
        let download_directory = Path::new(file.dir_path.as_deref().ok_or("dir path is none")?);
        let normalized_download_directory = match tokio::fs::canonicalize(download_directory).await
        {
            Ok(path) => path,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                PayloadPolicy::lexically_normalize_absolute_path(download_directory)?
            }
            Err(error) => return Err(error.into()),
        };
        let file_count = match &file.metainfo.info.file_info {
            MetainfoFile::File(_) => 1,
            MetainfoFile::Directory(directory) => directory.files.len(),
        };
        let mut payload_paths = Vec::with_capacity(file_count);
        for file_index in 0..file_count {
            let padding = match &file.metainfo.info.file_info {
                MetainfoFile::File(info) => info.attributes.padding,
                MetainfoFile::Directory(directory) => {
                    directory.files[file_index].attributes.padding
                }
            };
            if padding {
                continue;
            }
            let relative_path = file
                .get_file_relative_path(file_index)
                .ok_or("file path is none")?;
            if relative_path.as_os_str().is_empty()
                || relative_path
                    .components()
                    .any(|component| !matches!(component, Component::Normal(_)))
            {
                return Err("payload path contains an unsafe component".into());
            }
            payload_paths.push(normalized_download_directory.join(relative_path));
        }
        payload_paths.sort_unstable();
        payload_paths.dedup();
        Ok(payload_paths)
    }

    async fn normalized_v2_payload_paths(
        file: &V2FileItem,
    ) -> Result<Vec<PathBuf>, Box<dyn std::error::Error>> {
        let normalized_download_directory =
            match tokio::fs::canonicalize(&file.download_directory).await {
                Ok(path) => path,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    PayloadPolicy::lexically_normalize_absolute_path(&file.download_directory)?
                }
                Err(error) => return Err(error.into()),
            };
        let mut payload_paths = file
            .metainfo
            .info
            .files
            .iter()
            .map(|entry| v2_file_path(&normalized_download_directory, &entry.path))
            .collect::<Result<Vec<_>, _>>()?;
        payload_paths.sort_unstable();
        payload_paths.dedup();
        Ok(payload_paths)
    }

    fn ensure_payload_reservations_available(
        file_id: &str,
        payload_paths: &[PathBuf],
        reservations: &HashMap<PathBuf, String>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        for payload_path in payload_paths {
            if let Some(owner) = reservations.get(payload_path)
                && owner != file_id
            {
                return Err(format!(
                    "payload ownership conflict: {} is already reserved by task {owner}",
                    payload_path.display()
                )
                .into());
            }
        }
        Ok(())
    }

    fn record_payload_reservations(
        file_id: &str,
        payload_paths: &[PathBuf],
        reservations: &mut HashMap<PathBuf, String>,
    ) {
        for payload_path in payload_paths {
            reservations.insert(payload_path.clone(), file_id.to_string());
        }
    }

    fn record_new_payload_reservations(
        file_id: &str,
        payload_paths: &[PathBuf],
        reservations: &mut HashMap<PathBuf, String>,
    ) -> Vec<PathBuf> {
        let mut newly_reserved = Vec::new();
        for payload_path in payload_paths {
            if let std::collections::hash_map::Entry::Vacant(entry) =
                reservations.entry(payload_path.clone())
            {
                entry.insert(file_id.to_owned());
                newly_reserved.push(payload_path.clone());
            }
        }
        newly_reserved
    }

    async fn rollback_new_payload_reservations(file_id: &str, payload_paths: &[PathBuf]) {
        let mut reservations = PAYLOAD_PATH_RESERVATIONS.lock().await;
        for payload_path in payload_paths {
            if reservations.get(payload_path).map(String::as_str) == Some(file_id) {
                reservations.remove(payload_path);
            }
        }
    }

    async fn release_payload_reservations(
        file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut reservations = PAYLOAD_PATH_RESERVATIONS.lock().await;
        for payload_path in Self::normalized_payload_paths(file).await? {
            if reservations.get(&payload_path).map(String::as_str) == Some(file.id.as_str()) {
                reservations.remove(&payload_path);
            }
        }
        Ok(())
    }

    async fn release_v2_payload_reservations(
        file: &V2FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let payload_paths = Self::normalized_v2_payload_paths(file).await?;
        let mut reservations = PAYLOAD_PATH_RESERVATIONS.lock().await;
        for payload_path in payload_paths {
            if reservations.get(&payload_path).map(String::as_str) == Some(file.id.as_str()) {
                reservations.remove(&payload_path);
            }
        }
        Ok(())
    }

    async fn prepare_restored_v2_payload_paths(
        file: &V2FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        for entry in &file.metainfo.info.files {
            let file_path = v2_file_path(&file.download_directory, &entry.path)?;
            let mut existing_prefix = file.download_directory.clone();
            for component in entry.path.iter().take(entry.path.len().saturating_sub(1)) {
                existing_prefix.push(component);
                match tokio::fs::symlink_metadata(&existing_prefix).await {
                    Ok(metadata) if metadata.file_type().is_symlink() => {
                        return Err(format!(
                            "refusing to traverse managed v2 payload symlink {}",
                            existing_prefix.display()
                        )
                        .into());
                    }
                    Ok(metadata) if !metadata.is_dir() => {
                        return Err(format!(
                            "managed v2 payload parent is not a directory {}",
                            existing_prefix.display()
                        )
                        .into());
                    }
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                    Err(error) => return Err(error.into()),
                }
            }
            match tokio::fs::symlink_metadata(&file_path).await {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    return Err(format!(
                        "refusing to read managed v2 payload symlink {}",
                        file_path.display()
                    )
                    .into());
                }
                Ok(metadata) if !metadata.is_file() => {
                    return Err(format!(
                        "managed v2 payload path is not a regular file {}",
                        file_path.display()
                    )
                    .into());
                }
                Ok(metadata) if metadata.len() > entry.length => {
                    return Err(format!(
                        "managed v2 payload exceeds expected length: {} has {} bytes, expected {}",
                        file_path.display(),
                        metadata.len(),
                        entry.length
                    )
                    .into());
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    async fn ensure_fresh_payload_paths_available(
        file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let download_directory = Path::new(file.dir_path.as_deref().ok_or("dir path is none")?);
        let file_count = match &file.metainfo.info.file_info {
            MetainfoFile::File(_) => 1,
            MetainfoFile::Directory(directory) => directory.files.len(),
        };

        for file_index in 0..file_count {
            let padding = match &file.metainfo.info.file_info {
                MetainfoFile::File(info) => info.attributes.padding,
                MetainfoFile::Directory(directory) => {
                    directory.files[file_index].attributes.padding
                }
            };
            if padding {
                continue;
            }
            let relative_path = file
                .get_file_relative_path(file_index)
                .ok_or("file path is none")?;
            let mut existing_prefix = download_directory.to_path_buf();
            if let Some(parent) = relative_path.parent() {
                for component in parent.components() {
                    let Component::Normal(component) = component else {
                        return Err("payload path contains an unsafe component".into());
                    };
                    existing_prefix.push(component);
                    match tokio::fs::symlink_metadata(&existing_prefix).await {
                        Ok(metadata) if metadata.file_type().is_symlink() => {
                            return Err(format!(
                                "refusing to traverse unmanaged symlink {}",
                                existing_prefix.display()
                            )
                            .into());
                        }
                        Ok(metadata) if !metadata.is_dir() => {
                            return Err(format!(
                                "unmanaged payload parent is not a directory {}",
                                existing_prefix.display()
                            )
                            .into());
                        }
                        Ok(_) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
            }

            let payload_path = download_directory.join(relative_path);
            match tokio::fs::symlink_metadata(&payload_path).await {
                Ok(_) => {
                    return Err(format!(
                        "refusing to overwrite unmanaged payload path {}",
                        payload_path.display()
                    )
                    .into());
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    async fn validate_restored_payload_paths(
        file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let download_directory = Path::new(file.dir_path.as_deref().ok_or("dir path is none")?);
        let file_count = match &file.metainfo.info.file_info {
            MetainfoFile::File(_) => 1,
            MetainfoFile::Directory(directory) => directory.files.len(),
        };
        for file_index in 0..file_count {
            let (expected_length, padding, symlink_target) = match &file.metainfo.info.file_info {
                MetainfoFile::File(info) => (info.length, info.attributes.padding, None),
                MetainfoFile::Directory(directory) => {
                    let entry = &directory.files[file_index];
                    (
                        entry.length,
                        entry.attributes.padding,
                        entry
                            .attributes
                            .symlink
                            .then_some((entry.path.len(), entry.symlink_path.as_ref())),
                    )
                }
            };
            if padding {
                continue;
            }
            let relative_path = file
                .get_file_relative_path(file_index)
                .ok_or("file path is none")?;
            let mut existing_prefix = download_directory.to_path_buf();
            if let Some(parent) = relative_path.parent() {
                for component in parent.components() {
                    let Component::Normal(component) = component else {
                        return Err("payload path contains an unsafe component".into());
                    };
                    existing_prefix.push(component);
                    match tokio::fs::symlink_metadata(&existing_prefix).await {
                        Ok(metadata) if metadata.file_type().is_symlink() => {
                            return Err(format!(
                                "refusing to traverse managed payload symlink {}",
                                existing_prefix.display()
                            )
                            .into());
                        }
                        Ok(metadata) if !metadata.is_dir() => {
                            return Err(format!(
                                "managed payload parent is not a directory {}",
                                existing_prefix.display()
                            )
                            .into());
                        }
                        Ok(_) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            let payload_path = download_directory.join(relative_path);
            if let Some((path_depth, target_path)) = symlink_target {
                #[cfg(unix)]
                {
                    let target_path = target_path.ok_or("symlink path not found")?;
                    let mut expected_target = PathBuf::new();
                    for _ in 0..path_depth.saturating_sub(1) {
                        expected_target.push("..");
                    }
                    expected_target.extend(target_path);
                    match tokio::fs::symlink_metadata(&payload_path).await {
                        Ok(metadata) if metadata.file_type().is_symlink() => {
                            if tokio::fs::read_link(&payload_path).await? != expected_target {
                                return Err("existing symlink has a different target".into());
                            }
                        }
                        Ok(_) => {
                            return Err("refusing to replace an existing symlink path".into());
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                #[cfg(not(unix))]
                let _ = (path_depth, target_path, &payload_path);
                continue;
            }
            match tokio::fs::symlink_metadata(&payload_path).await {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    return Err(format!(
                        "refusing to read managed payload symlink {}",
                        payload_path.display()
                    )
                    .into());
                }
                Ok(metadata) if !metadata.is_file() => {
                    return Err(format!(
                        "managed payload path is not a regular file {}",
                        payload_path.display()
                    )
                    .into());
                }
                Ok(metadata) if metadata.len() > expected_length => {
                    return Err(format!(
                        "managed payload exceeds expected length: {} has {} bytes, expected {}",
                        payload_path.display(),
                        metadata.len(),
                        expected_length
                    )
                    .into());
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    async fn revalidate_restored_pieces(
        file: &mut FileItem,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
        timing: &mut RecoveryTiming,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let directory = Path::new(file.dir_path.as_deref().ok_or("dir path is none")?);
        let hooks = recovery_pipeline::Hooks::for_path(directory);
        if recovery_pipeline::admits_v1(file) {
            timing.pipeline = true;
            timing.blocking_read = u64::try_from(file.metainfo.info.piece_length)
                .is_ok_and(recovery_read::uses_blocking_read);
            timing.phase(RecoveryPhase::Pipeline);
            let enabled = timing.enabled();
            let result = recovery_pipeline::scan(
                (0..file.verified_pieces.len()).filter(|index| file.verified_pieces[*index]),
                |index| FileManager::read_recovery_piece(file, index, enabled, &hooks),
                |index| recovery_pipeline::HashJob::V1(file.metainfo.info.pieces[index]),
                directory,
                shutdown,
                timing,
                &hooks,
            )
            .await;
            timing.phase(RecoveryPhase::State);
            let mut changed = false;
            let mut results = result?.into_iter();
            for index in 0..file.verified_pieces.len() {
                if file.verified_pieces[index]
                    && !results
                        .next()
                        .expect("scan returns one result per claimed piece")
                {
                    file.finished_pieces[index] = false;
                    file.verified_pieces[index] = false;
                    changed = true;
                }
            }
            check_preparation_shutdown(shutdown)?;
            let previous_left = file.left;
            let previous_status = file.status.clone();
            file.refresh_selection_progress();
            return Ok(changed || file.left != previous_left || file.status != previous_status);
        }
        let mut changed = false;
        for piece_index in 0..file.verified_pieces.len() {
            check_preparation_shutdown(shutdown)?;
            if !file.verified_pieces[piece_index] {
                continue;
            }
            timing.pieces_considered += 1;
            let expected_hash = &file.metainfo.info.pieces[piece_index];
            hooks.read_started(piece_index).await;
            let verified = match FileManager::read_piece_buffer_timed(
                file,
                piece_index as u64,
                timing,
                true,
                &hooks,
            )
            .await
            .map_err(recovery_pipeline::ReadError::from_box)
            {
                Ok(piece) => {
                    hooks.read_finished(piece_index).await;
                    timing.pieces_read += 1;
                    timing.phase(RecoveryPhase::Hash);
                    hooks.hash_started(piece_index);
                    let verified = verify_piece_hash(&piece, expected_hash);
                    hooks.hash_finished(piece_index);
                    timing.phase(RecoveryPhase::State);
                    verified
                }
                Err(error) if error.incomplete() => false,
                Err(error) => return Err(error.into_box()),
            };
            timing.phase(RecoveryPhase::State);
            timing.pieces_verified += u64::from(verified);
            timing.pieces_invalid += u64::from(!verified);
            #[cfg(test)]
            revalidation_tests::after_piece_read(
                Path::new(file.dir_path.as_deref().unwrap()),
                piece_index,
            )
            .await;
            check_preparation_shutdown(shutdown)?;
            if !verified {
                file.finished_pieces[piece_index] = false;
                file.verified_pieces[piece_index] = false;
                changed = true;
            }
        }

        check_preparation_shutdown(shutdown)?;
        let previous_left = file.left;
        let previous_status = file.status.clone();
        file.refresh_selection_progress();
        Ok(changed || file.left != previous_left || file.status != previous_status)
    }

    pub async fn remove_file(&mut self, file_id: &str) -> Result<(), Box<dyn std::error::Error>> {
        let in_memory_file = self.files.remove(file_id);
        let persisted_file = self
            .checkpoints
            .at(&self.data_path)
            .remove_file(file_id)
            .await?;
        if let Some(file) = persisted_file.or(in_memory_file) {
            Self::release_payload_reservations(&file).await?;
        }
        Ok(())
    }
}

pub struct FileManager {
    file: FileItem,
}

fn v2_file_path(
    download_directory: &Path,
    components: &[String],
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    if components.iter().any(|component| {
        component.is_empty()
            || component == "."
            || component == ".."
            || component.contains('/')
            || component.contains('\\')
            || component.contains('\0')
    }) {
        return Err("v2 file path contains an unsafe component".into());
    }
    Ok(components
        .iter()
        .fold(download_directory.to_path_buf(), |path, component| {
            path.join(component)
        }))
}

impl FileManager {
    pub fn new(file: FileItem) -> Self {
        Self { file }
    }

    pub fn file(&self) -> &FileItem {
        &self.file
    }

    pub fn file_mut(&mut self) -> &mut FileItem {
        &mut self.file
    }

    pub async fn read_piece_from_file(
        file: &FileItem,
        piece_idx: u64,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        Self::read_piece_from_file_timed(file, piece_idx, &mut RecoveryTiming::default()).await
    }

    async fn read_recovery_piece(
        file: &FileItem,
        index: usize,
        enabled: bool,
        hooks: &recovery_pipeline::Hooks,
    ) -> recovery_pipeline::ReadWork {
        if u64::try_from(file.metainfo.info.piece_length)
            .is_ok_and(recovery_read::uses_blocking_read)
        {
            return recovery_read::v1(file, index, enabled, hooks).await;
        }
        hooks.read_started(index).await;
        let mut timing = RecoveryTiming::read_work(enabled);
        timing.pieces_considered = 1;
        let result = Self::read_piece_buffer_timed(file, index as u64, &mut timing, true, hooks)
            .await
            .map_err(recovery_pipeline::ReadError::from_box);
        timing.pieces_read = u64::from(result.is_ok());
        timing.seal();
        hooks.read_finished(index).await;
        recovery_pipeline::ReadWork { result, timing }
    }

    async fn read_piece_from_file_timed(
        file: &FileItem,
        piece_idx: u64,
        timing: &mut RecoveryTiming,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        Self::read_piece_buffer_timed(
            file,
            piece_idx,
            timing,
            false,
            &recovery_pipeline::Hooks::default(),
        )
        .await
        .map(recovery_pipeline::PieceBuffer::into_vec)
    }

    async fn read_piece_buffer_timed(
        file: &FileItem,
        piece_idx: u64,
        timing: &mut RecoveryTiming,
        recovery_buffer: bool,
        hooks: &recovery_pipeline::Hooks,
    ) -> Result<recovery_pipeline::PieceBuffer, Box<dyn std::error::Error>> {
        timing.phase(RecoveryPhase::Path);
        if piece_idx >= file.metainfo.info.pieces.len() as u64 {
            return Err("piece index out of range".into());
        }
        if file.dir_path.is_none() {
            return Err("dir path is none".into());
        }
        match &file.metainfo.info.file_info {
            MetainfoFile::File(inner) => {
                let piece_size = if piece_idx == file.metainfo.info.pieces.len() as u64 - 1 {
                    inner.length
                        - (file.metainfo.info.pieces.len() - 1) as u64
                            * file.metainfo.info.piece_length as u64
                } else {
                    file.metainfo.info.piece_length as u64
                };

                let file_offset = piece_idx * file.metainfo.info.piece_length as u64;
                if let Some(file_path) = file.get_file_absolute_path(0) {
                    timing.phase(RecoveryPhase::Open);
                    timing.open_attempts += 1;
                    let mut file = tokio::fs::File::options()
                        .read(true)
                        .open(file_path)
                        .await?;
                    timing.opens += 1;
                    timing.phase(RecoveryPhase::Seek);
                    file.seek(SeekFrom::Start(file_offset)).await?;
                    timing.phase(RecoveryPhase::Allocate);
                    let mut buf =
                        recovery_pipeline::PieceBuffer::allocate(piece_size as usize, hooks);
                    timing.phase(RecoveryPhase::Read);
                    timing.read_attempts += 1;
                    let read = file.read_exact(&mut buf).await;
                    timing.read_errors += u64::from(read.is_err());
                    read?;
                    timing.bytes_read += buf.len() as u64;
                    timing.phase(RecoveryPhase::State);
                    Ok(buf)
                } else {
                    Err("file path is none".into())
                }
            }
            MetainfoFile::Directory(inner) => {
                file.init_piece_to_files_map();
                let piece_to_files_map = file
                    .piece_to_files_map
                    .get()
                    .ok_or("piece to files map is none")?;
                let chunks = piece_to_files_map
                    .get(&piece_idx)
                    .ok_or("piece index out of range")?;
                let mut piece_offset = 0u64;
                let piece_size = chunks.iter().map(PieceFileChunk::length).sum::<u64>();
                timing.phase(RecoveryPhase::Allocate);
                let mut piece =
                    recovery_pipeline::PieceBuffer::allocate(usize::try_from(piece_size)?, hooks);
                for chunk in chunks {
                    timing.phase(RecoveryPhase::Path);
                    if chunk.file_index >= inner.files.len() {
                        return Err("file index out of range".into());
                    }
                    let file_info = &inner.files[chunk.file_index];
                    if file_info.attributes.padding {
                        piece_offset += chunk.length;
                    } else if let Some(file_path) = file.get_file_absolute_path(chunk.file_index) {
                        timing.phase(RecoveryPhase::Open);
                        timing.open_attempts += 1;
                        let mut file = tokio::fs::File::options()
                            .read(true)
                            .open(file_path)
                            .await?;
                        timing.opens += 1;
                        timing.phase(RecoveryPhase::Seek);
                        file.seek(SeekFrom::Start(chunk.file_offset)).await?;
                        timing.phase(RecoveryPhase::Read);
                        timing.read_attempts += 1;
                        let read = file
                            .read_exact(
                                &mut piece
                                    [piece_offset as usize..(piece_offset + chunk.length) as usize],
                            )
                            .await;
                        timing.read_errors += u64::from(read.is_err());
                        read?;
                        timing.bytes_read += chunk.length;
                        timing.phase(RecoveryPhase::State);
                        piece_offset += chunk.length;
                    } else {
                        return Err("file path is none".into());
                    }
                }
                timing.phase(RecoveryPhase::Allocate);
                if recovery_buffer {
                    // Successful chunks fill the entire logical piece, including
                    // padding. Transfer its allocation rather than creating a third
                    // full buffer while the previous piece is being hashed.
                    piece.truncate(piece_offset as usize);
                    timing.phase(RecoveryPhase::State);
                    Ok(piece)
                } else {
                    let result = recovery_pipeline::PieceBuffer::from_vec(
                        piece[..piece_offset as usize].to_vec(),
                        hooks,
                    );
                    timing.phase(RecoveryPhase::State);
                    Ok(result)
                }
            }
        }
    }

    pub async fn write_piece_to_file(
        file: &mut FileItem,
        piece_idx: u64,
        piece: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        if piece_idx >= file.metainfo.info.pieces.len() as u64 {
            return Err("piece index out of range".into());
        }
        if file.dir_path.is_none() {
            return Err("dir path is none".into());
        }
        match &file.metainfo.info.file_info {
            MetainfoFile::File(inner) => {
                if piece_idx == file.metainfo.info.pieces.len() as u64 - 1 {
                    let expect_size = inner.length
                        - (file.metainfo.info.pieces.len() - 1) as u64
                            * file.metainfo.info.piece_length as u64;
                    if piece.len() as u64 != expect_size {
                        return Err("piece length not match".into());
                    }
                } else {
                    if piece.len() as u64 != file.metainfo.info.piece_length as u64 {
                        return Err("piece length not match".into());
                    }
                }

                let file_offset = piece_idx * file.metainfo.info.piece_length as u64;
                if let Some(file_path) = file.get_file_absolute_path(0) {
                    let mut file = tokio::fs::File::options()
                        .write(true)
                        .create(true)
                        .truncate(false)
                        .open(file_path)
                        .await?;
                    file.seek(SeekFrom::Start(file_offset)).await?;
                    file.write_all(piece).await?;
                    file.flush().await?;
                    file.sync_data().await?;
                } else {
                    return Err("file path is none".into());
                }
            }
            MetainfoFile::Directory(inner) => {
                file.init_piece_to_files_map();
                let piece_to_files_map = file
                    .piece_to_files_map
                    .get()
                    .ok_or("piece to files map is none")?;
                let mut piece_offset = 0u64;
                for chunk in piece_to_files_map
                    .get(&piece_idx)
                    .ok_or("piece index out of range")?
                {
                    if chunk.file_index >= inner.files.len() {
                        return Err("file index out of range".into());
                    }
                    let file_info = &inner.files[chunk.file_index];
                    if file_info.attributes.padding {
                        piece_offset += chunk.length;
                    } else if let Some(file_path) = file.get_file_absolute_path(chunk.file_index) {
                        if let Some(parent) = file_path.parent() {
                            tokio::fs::create_dir_all(parent).await?;
                        }
                        let mut file = tokio::fs::File::options()
                            .write(true)
                            .create(true)
                            .truncate(false)
                            .open(file_path)
                            .await?;
                        file.seek(SeekFrom::Start(chunk.file_offset)).await?;
                        file.write_all(
                            &piece[piece_offset as usize..(piece_offset + chunk.length) as usize],
                        )
                        .await?;
                        file.flush().await?;
                        file.sync_data().await?;
                        piece_offset += chunk.length;
                    } else {
                        return Err("file path is none".into());
                    }
                }
            }
        }
        Ok(())
    }

    async fn materialize_empty_files(file: &FileItem) -> Result<(), Box<dyn std::error::Error>> {
        RuntimeDataManager::validate_restored_payload_paths(file).await?;
        let empty_file_indexes = match &file.metainfo.info.file_info {
            MetainfoFile::File(info)
                if info.length == 0 && !info.attributes.padding && !info.attributes.symlink =>
            {
                vec![0]
            }
            MetainfoFile::File(_) => Vec::new(),
            MetainfoFile::Directory(directory) => directory
                .files
                .iter()
                .enumerate()
                .filter(|(_, entry)| {
                    entry.length == 0 && !entry.attributes.padding && !entry.attributes.symlink
                })
                .map(|(index, _)| index)
                .collect(),
        };
        for file_index in empty_file_indexes {
            let path = file
                .get_file_absolute_path(file_index)
                .ok_or("file path is none")?;
            Self::materialize_empty_file(&path).await?;
        }
        Ok(())
    }

    pub(crate) async fn materialize_v2_empty_files(
        metainfo: &MetainfoV2,
        download_directory: &Path,
    ) -> Result<(), Box<dyn std::error::Error>> {
        for entry in metainfo.info.files.iter().filter(|entry| entry.length == 0) {
            let mut existing_prefix = download_directory.to_path_buf();
            for component in entry.path.iter().take(entry.path.len().saturating_sub(1)) {
                existing_prefix.push(component);
                match tokio::fs::symlink_metadata(&existing_prefix).await {
                    Ok(metadata) if metadata.file_type().is_symlink() => {
                        return Err(format!(
                            "refusing to traverse managed v2 payload symlink {}",
                            existing_prefix.display()
                        )
                        .into());
                    }
                    Ok(metadata) if !metadata.is_dir() => {
                        return Err(format!(
                            "managed v2 payload parent is not a directory {}",
                            existing_prefix.display()
                        )
                        .into());
                    }
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                    Err(error) => return Err(error.into()),
                }
            }
            let path = v2_file_path(download_directory, &entry.path)?;
            Self::materialize_empty_file(&path).await?;
        }
        Ok(())
    }

    async fn materialize_empty_file(path: &Path) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        match tokio::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .await
        {
            Ok(file) => file.sync_data().await?,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let metadata = tokio::fs::symlink_metadata(path).await?;
                if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.len() != 0 {
                    return Err(format!(
                        "empty payload path is not an empty regular file {}",
                        path.display()
                    )
                    .into());
                }
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn materialize_symlinks(file: &FileItem) -> Result<(), Box<dyn std::error::Error>> {
        let MetainfoFile::Directory(directory) = &file.metainfo.info.file_info else {
            return Ok(());
        };
        let download_directory = file.dir_path.as_deref().ok_or("dir path is none")?;
        let torrent_root = Path::new(download_directory).join(&file.metainfo.info.name);

        for entry in directory
            .files
            .iter()
            .filter(|entry| entry.attributes.symlink)
        {
            let link_path = torrent_root.join(entry.path.iter().collect::<PathBuf>());
            let target_path = entry
                .symlink_path
                .as_ref()
                .ok_or("symlink path not found")?;
            let mut relative_target = PathBuf::new();
            for _ in 0..entry.path.len().saturating_sub(1) {
                relative_target.push("..");
            }
            relative_target.extend(target_path);

            match tokio::fs::symlink_metadata(&link_path).await {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    if tokio::fs::read_link(&link_path).await? != relative_target {
                        return Err("existing symlink has a different target".into());
                    }
                }
                Ok(_) => return Err("refusing to replace an existing symlink path".into()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    if let Some(parent) = link_path.parent() {
                        tokio::fs::create_dir_all(parent).await?;
                    }
                    tokio::fs::symlink(&relative_target, &link_path).await?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    async fn materialize_symlinks(file: &FileItem) -> Result<(), Box<dyn std::error::Error>> {
        let has_symlink = match &file.metainfo.info.file_info {
            MetainfoFile::File(_) => false,
            MetainfoFile::Directory(directory) => {
                directory.files.iter().any(|entry| entry.attributes.symlink)
            }
        };
        if has_symlink {
            return Err("symlink materialization is unsupported on this platform".into());
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn apply_executable_permissions(
        file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;

        let executable_file_indexes: Vec<usize> = match &file.metainfo.info.file_info {
            MetainfoFile::File(info) if info.attributes.executable => vec![0],
            MetainfoFile::File(_) => Vec::new(),
            MetainfoFile::Directory(directory) => directory
                .files
                .iter()
                .enumerate()
                .filter(|(_, entry)| {
                    entry.attributes.executable
                        && !entry.attributes.symlink
                        && !entry.attributes.padding
                })
                .map(|(index, _)| index)
                .collect(),
        };

        for file_index in executable_file_indexes {
            let path = file
                .get_file_absolute_path(file_index)
                .ok_or("file path is none")?;
            let metadata = tokio::fs::metadata(&path).await?;
            let mode = metadata.permissions().mode();
            if mode & 0o111 != 0o111 {
                let permissions = std::fs::Permissions::from_mode(mode | 0o111);
                tokio::fs::set_permissions(path, permissions).await?;
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    async fn apply_executable_permissions(
        _file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }

    pub(crate) async fn read_v2_upload_block(
        file: &V2FileItem,
        piece_index: u32,
        begin: u32,
        length: u32,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        if length == 0 || length > crate::peer::block::BLOCK_LENGTH {
            return Err("invalid upload request block length".into());
        }
        let index = usize::try_from(piece_index)?;
        if !*file
            .verified_pieces
            .get(index)
            .ok_or("piece index out of range")?
        {
            return Err("requested piece is not verified".into());
        }
        let location = file
            .metainfo
            .piece_location(index)
            .ok_or("piece index out of range")?;
        if u64::from(begin) + u64::from(length) > location.length {
            return Err("request block range exceeds piece".into());
        }
        let path = v2_file_path(&file.download_directory, &location.path)?;
        // Validate just this file's path, without scanning unrelated payloads.
        let mut prefix = file.download_directory.clone();
        for (index, component) in location.path.iter().enumerate() {
            prefix.push(component);
            let metadata = tokio::fs::symlink_metadata(&prefix).await?;
            if metadata.file_type().is_symlink() {
                return Err("refusing to read v2 upload through a symlink".into());
            }
            let leaf = index + 1 == location.path.len();
            if (leaf && !metadata.is_file()) || (!leaf && !metadata.is_dir()) {
                return Err("invalid v2 upload payload path".into());
            }
        }
        let offset = location
            .offset
            .checked_add(u64::from(begin))
            .ok_or("upload offset overflow")?;
        let mut payload = tokio::fs::File::open(path).await?;
        payload.seek(SeekFrom::Start(offset)).await?;
        let mut block = vec![0; usize::try_from(length)?];
        payload.read_exact(&mut block).await?;
        Ok(block)
    }

    pub async fn verify_and_write_v2_piece(
        metainfo: &MetainfoV2,
        download_directory: &Path,
        piece_index: usize,
        piece: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        if !metainfo.verify_piece(piece_index, piece)? {
            return Err("piece hash does not match metainfo".into());
        }
        let location = metainfo
            .piece_location(piece_index)
            .ok_or("piece index out of range")?;
        let file_path = v2_file_path(download_directory, &location.path)?;
        if let Some(parent) = file_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let mut file = tokio::fs::File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(file_path)
            .await?;
        file.seek(SeekFrom::Start(location.offset)).await?;
        file.write_all(piece).await?;
        file.flush().await?;
        file.sync_data().await?;
        Ok(())
    }

    async fn v2_payload_exists(
        metainfo: &MetainfoV2,
        download_directory: &Path,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let mut any_payload_exists = false;
        let mut first_missing_payload = None;
        for entry in &metainfo.info.files {
            let file_path = v2_file_path(download_directory, &entry.path)?;
            let mut existing_prefix = download_directory.to_path_buf();
            for component in entry.path.iter().take(entry.path.len().saturating_sub(1)) {
                existing_prefix.push(component);
                match tokio::fs::symlink_metadata(&existing_prefix).await {
                    Ok(metadata) if metadata.file_type().is_symlink() => {
                        return Err(format!(
                            "refusing to traverse unmanaged symlink {}",
                            existing_prefix.display()
                        )
                        .into());
                    }
                    Ok(metadata) if !metadata.is_dir() => {
                        return Err(format!(
                            "unmanaged payload parent is not a directory {}",
                            existing_prefix.display()
                        )
                        .into());
                    }
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            match tokio::fs::symlink_metadata(&file_path).await {
                Ok(metadata) if metadata.is_file() && metadata.len() == entry.length => {
                    any_payload_exists = true;
                }
                Ok(_) => {
                    return Err(format!(
                        "refusing to overwrite unmanaged v2 payload path {}",
                        file_path.display()
                    )
                    .into());
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    first_missing_payload.get_or_insert(file_path);
                }
                Err(error) => return Err(error.into()),
            }
        }
        if any_payload_exists && let Some(path) = first_missing_payload {
            return Err(format!(
                "refusing to adopt incomplete unmanaged v2 payload: missing {}",
                path.display()
            )
            .into());
        }
        Ok(any_payload_exists)
    }

    pub async fn verify_existing_v2_pieces(
        metainfo: &MetainfoV2,
        download_directory: &Path,
    ) -> Result<Vec<bool>, Box<dyn std::error::Error>> {
        Self::verify_existing_v2_pieces_with_shutdown(
            metainfo,
            download_directory,
            None,
            &mut RecoveryTiming::default(),
        )
        .await
    }

    async fn read_v2_recovery_piece(
        metainfo: &MetainfoV2,
        directory: &Path,
        index: usize,
        enabled: bool,
        hooks: &recovery_pipeline::Hooks,
    ) -> recovery_pipeline::ReadWork {
        if recovery_read::uses_blocking_read(metainfo.info.piece_length) {
            return recovery_read::v2(metainfo, directory, index, enabled, hooks).await;
        }
        hooks.read_started(index).await;
        let mut timing = RecoveryTiming::read_work(enabled);
        timing.pieces_considered = 1;
        let result = {
            let result: Result<recovery_pipeline::PieceBuffer, Box<dyn std::error::Error>> =
                async {
                    timing.phase(RecoveryPhase::Path);
                    let location = metainfo
                        .piece_location(index)
                        .expect("piece indices below piece_count always have a location");
                    let path = v2_file_path(directory, &location.path)?;
                    timing.phase(RecoveryPhase::Open);
                    timing.open_attempts += 1;
                    let mut file = tokio::fs::File::open(path).await?;
                    timing.opens += 1;
                    timing.phase(RecoveryPhase::Seek);
                    file.seek(SeekFrom::Start(location.offset)).await?;
                    timing.phase(RecoveryPhase::Allocate);
                    let mut piece = recovery_pipeline::PieceBuffer::allocate(
                        usize::try_from(location.length)?,
                        hooks,
                    );
                    timing.phase(RecoveryPhase::Read);
                    timing.read_attempts += 1;
                    let result = file.read_exact(&mut piece).await;
                    timing.read_errors += u64::from(result.is_err());
                    result?;
                    timing.bytes_read += piece.len() as u64;
                    Ok(piece)
                }
                .await;
            result.map_err(recovery_pipeline::ReadError::from_box)
        };
        timing.pieces_read = u64::from(result.is_ok());
        timing.seal();
        hooks.read_finished(index).await;
        recovery_pipeline::ReadWork { result, timing }
    }

    async fn verify_existing_v2_pieces_with_shutdown(
        metainfo: &MetainfoV2,
        download_directory: &Path,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
        timing: &mut RecoveryTiming,
    ) -> Result<Vec<bool>, Box<dyn std::error::Error>> {
        let hooks = recovery_pipeline::Hooks::for_path(download_directory);
        if metainfo.info.piece_length > 0
            && metainfo.info.piece_length <= recovery_pipeline::MAX_PIECE_LENGTH
        {
            timing.pipeline = true;
            timing.blocking_read = recovery_read::uses_blocking_read(metainfo.info.piece_length);
            timing.phase(RecoveryPhase::Pipeline);
            let enabled = timing.enabled();
            // A single immutable metadata copy per scan; piece layers are never
            // copied for each hash worker. The original verifier remains authoritative.
            let metadata = std::sync::Arc::new(metainfo.clone());
            let result = recovery_pipeline::scan(
                0..metainfo.piece_count(),
                |index| {
                    Self::read_v2_recovery_piece(
                        metainfo,
                        download_directory,
                        index,
                        enabled,
                        &hooks,
                    )
                },
                |index| recovery_pipeline::HashJob::V2(metadata.clone(), index),
                download_directory,
                shutdown,
                timing,
                &hooks,
            )
            .await;
            timing.phase(RecoveryPhase::State);
            return result;
        }
        timing.phase(RecoveryPhase::Allocate);
        let mut verified = Vec::with_capacity(metainfo.piece_count());
        for piece_index in 0..metainfo.piece_count() {
            check_preparation_shutdown(shutdown)?;
            timing.pieces_considered += 1;
            timing.phase(RecoveryPhase::Path);
            hooks.read_started(piece_index).await;
            let location = metainfo
                .piece_location(piece_index)
                .expect("piece indices below piece_count always have a location");
            let file_path = v2_file_path(download_directory, &location.path)?;
            timing.phase(RecoveryPhase::Open);
            timing.open_attempts += 1;
            let mut file = match tokio::fs::File::open(file_path).await {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    timing.pieces_invalid += 1;
                    verified.push(false);
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            timing.opens += 1;
            timing.phase(RecoveryPhase::Seek);
            file.seek(SeekFrom::Start(location.offset)).await?;
            timing.phase(RecoveryPhase::Allocate);
            let mut piece =
                recovery_pipeline::PieceBuffer::allocate(usize::try_from(location.length)?, &hooks);
            timing.phase(RecoveryPhase::Read);
            timing.read_attempts += 1;
            match file.read_exact(&mut piece).await {
                Ok(_) => {
                    hooks.read_finished(piece_index).await;
                    timing.bytes_read += piece.len() as u64;
                    timing.pieces_read += 1;
                    timing.phase(RecoveryPhase::Hash);
                    hooks.hash_started(piece_index);
                    let valid = metainfo.verify_piece(piece_index, &piece)?;
                    hooks.hash_finished(piece_index);
                    timing.pieces_verified += u64::from(valid);
                    timing.pieces_invalid += u64::from(!valid);
                    verified.push(valid);
                }
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                    timing.read_errors += 1;
                    timing.pieces_invalid += 1;
                    verified.push(false);
                }
                Err(error) => {
                    timing.read_errors += 1;
                    return Err(error.into());
                }
            }
            timing.phase(RecoveryPhase::State);
            #[cfg(test)]
            revalidation_tests::after_piece_read(download_directory, piece_index).await;
            check_preparation_shutdown(shutdown)?;
        }
        check_preparation_shutdown(shutdown)?;
        Ok(verified)
    }

    pub async fn verify_and_write_piece(
        file: &mut FileItem,
        piece_idx: u64,
        piece: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        Self::verify_and_write_piece_with_downloaded_bytes(
            file,
            piece_idx,
            piece,
            u64::try_from(piece.len())?,
        )
        .await
    }

    pub(crate) async fn finish_payload_layout(
        file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        Self::materialize_empty_files(file).await?;
        Self::materialize_symlinks(file).await?;
        Self::apply_executable_permissions(file).await
    }

    pub async fn verify_and_write_piece_with_downloaded_bytes(
        file: &mut FileItem,
        piece_idx: u64,
        piece: &[u8],
        downloaded_bytes: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if downloaded_bytes > u64::try_from(piece.len())? {
            return Err("downloaded byte count exceeds piece length".into());
        }
        let piece_index = usize::try_from(piece_idx)?;
        let expected_hash = *file
            .metainfo
            .info
            .pieces
            .get(piece_index)
            .ok_or("piece index out of range")?;
        let finished = *file
            .finished_pieces
            .get(piece_index)
            .ok_or("finished piece state is missing")?;
        let verified = *file
            .verified_pieces
            .get(piece_index)
            .ok_or("verified piece state is missing")?;
        let selected = *file
            .selected_pieces
            .get(piece_index)
            .ok_or("selected piece state is missing")?;
        if !selected {
            return Err("piece is not selected for download".into());
        }
        if finished || verified {
            return Err("piece is already completed".into());
        }
        let downloaded = file
            .downloaded
            .checked_add(downloaded_bytes)
            .ok_or("downloaded byte count overflow")?;
        let left = file
            .left
            .checked_sub(u64::try_from(piece.len())?)
            .ok_or("piece length exceeds bytes left")?;

        if !verify_piece_hash(piece, &expected_hash) {
            return Err("piece hash does not match metainfo".into());
        }

        Self::write_piece_to_file(file, piece_idx, piece).await?;

        let completes_torrent = file
            .verified_pieces
            .iter()
            .enumerate()
            .all(|(index, verified)| index == piece_index || *verified);
        if completes_torrent {
            Self::materialize_symlinks(file).await?;
            Self::apply_executable_permissions(file).await?;
        }

        file.finished_pieces[piece_index] = true;
        file.verified_pieces[piece_index] = true;
        file.downloaded = downloaded;
        file.left = left;
        file.status = if left == 0 {
            FileDownloadStatus::Completed
        } else {
            FileDownloadStatus::Downloading
        };
        Ok(())
    }
}

impl std::ops::Deref for FileManager {
    type Target = FileItem;

    fn deref(&self) -> &Self::Target {
        &self.file
    }
}

impl std::ops::DerefMut for FileManager {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.file
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::{
        MetainfoContent, MetainfoDirectoryFileInfo, MetainfoDirectoryInfo, MetainfoFileInfo,
        MetainfoV2Content, MetainfoV2File, calculate_v2_file_root,
    };
    use sha1::{Digest, Sha1};

    fn sha1(bytes: &[u8]) -> [u8; 20] {
        Sha1::digest(bytes).into()
    }

    #[cfg(unix)]
    fn bep47_symlink_file_item(root: &Path) -> FileItem {
        let symlink_attributes = crate::metainfo::MetainfoFileAttributes {
            symlink: true,
            ..Default::default()
        };
        FileItem {
            id: "symlink-file".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "bundle".to_string(),
                    piece_length: 1,
                    pieces: vec![sha1(b"x")],
                    file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                        files: vec![
                            MetainfoDirectoryFileInfo {
                                length: 1,
                                path: vec!["target.bin".to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            },
                            MetainfoDirectoryFileInfo {
                                length: 0,
                                path: vec!["nested".to_string(), "link".to_string()],
                                attributes: symlink_attributes,
                                sha1: None,
                                symlink_path: Some(vec!["target.bin".to_string()]),
                            },
                        ],
                    }),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(root.to_string_lossy().into_owned()),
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

    #[test]
    fn single_file_piece_map_rounds_up_only_partial_final_piece() {
        let temp_dir = tempfile::tempdir().unwrap();

        for (length, piece_hashes, expected_lengths) in [
            (0, vec![], vec![]),
            (8, vec![[0; 20]; 2], vec![4, 4]),
            (9, vec![[0; 20]; 3], vec![4, 4, 1]),
        ] {
            let file = single_file_item(temp_dir.path(), "pieces.bin", 4, piece_hashes, length);
            let map = file.build_piece_to_files_map();
            let actual_lengths = (0..map.len() as u64)
                .map(|piece_index| map[&piece_index][0].length())
                .collect::<Vec<_>>();

            assert_eq!(actual_lengths, expected_lengths);
        }
    }

    #[test]
    fn file_item_counts_only_selected_piece_bytes_for_remaining_work() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = single_file_item(temp_dir.path(), "selected.bin", 4, vec![[0; 20]; 3], 10);
        file.selected_pieces = vec![false, true, true];
        file.finished_pieces = vec![false, true, false];
        file.verified_pieces = vec![false, true, false];

        file.refresh_selection_progress();

        assert_eq!(file.total_size, 10);
        assert_eq!(file.selected_total_bytes(), 6);
        assert_eq!(file.selected_verified_bytes(), 4);
        assert_eq!(file.left, 2);
    }

    #[tokio::test]
    async fn file_manager_round_trips_verified_raw_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let metadata = b"d4:name5:hello7:privatei0ee";
        let info_hash = sha1(metadata);

        assert_eq!(manager.load_metadata(info_hash).await.unwrap(), None);
        let path = manager.save_metadata(info_hash, metadata).await.unwrap();

        assert_eq!(
            path,
            directory
                .path()
                .join(".rbittorrent")
                .join(format!("{}.metadata", hex::encode(info_hash)))
        );
        assert_eq!(
            manager.load_metadata(info_hash).await.unwrap(),
            Some(metadata.to_vec())
        );
    }

    #[tokio::test]
    async fn repository_facade_follows_mutated_public_path_and_preserves_inventory_on_error() {
        let directory = tempfile::tempdir().unwrap();
        let first_path = directory.path().join("first/files.json");
        let second_path = directory.path().join("second/files.json");
        let mut manager = RuntimeDataManager::new(first_path.to_string_lossy().into_owned());
        let file = single_file_item(directory.path(), "piece.bin", 5, vec![sha1(b"hello")], 5);
        manager.files.insert(file.id.clone(), file.clone());
        manager.save_data().await.unwrap();
        let metadata = b"unchanged raw metadata";
        let info_hash = sha1(metadata);
        let first_metadata = manager.save_metadata(info_hash, metadata).await.unwrap();

        manager.data_path = second_path.to_string_lossy().into_owned();
        manager.save_file_state(&file).await.unwrap();
        let second_metadata = manager.save_metadata(info_hash, metadata).await.unwrap();
        let peers_path = manager.save_peers(info_hash, &[]).await.unwrap();
        assert_eq!(second_metadata.parent(), second_path.parent());
        assert_eq!(peers_path.parent(), second_path.parent());
        assert_ne!(first_metadata, second_metadata);
        assert!(first_metadata.exists());
        assert!(first_path.exists());
        manager.load_data().await.unwrap();
        assert_eq!(manager.files[&file.id], file);

        tokio::fs::write(&second_path, b"invalid-json")
            .await
            .unwrap();
        assert!(manager.load_data().await.is_err());
        assert_eq!(manager.files[&file.id], file);
    }

    #[tokio::test]
    async fn file_manager_loads_missing_task_manifest_as_empty() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());

        manager.load_data().await.unwrap();

        assert!(manager.files.is_empty());
    }

    #[tokio::test]
    async fn file_manager_refuses_to_overwrite_an_unmanaged_payload() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let payload_path = directory.path().join("collision.bin");
        tokio::fs::write(&payload_path, b"personal data")
            .await
            .unwrap();
        let current = single_file_item(
            directory.path(),
            "collision.bin",
            5,
            vec![sha1(b"hello")],
            5,
        );

        let error = manager.add_file(current).await.unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "refusing to overwrite unmanaged payload path {}",
                payload_path.display()
            )
        );
        assert_eq!(
            tokio::fs::read(&payload_path).await.unwrap(),
            b"personal data"
        );
        assert!(manager.files.is_empty());
        assert!(!data_path.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn file_manager_refuses_an_unmanaged_symlink_parent() {
        let directory = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        tokio::fs::symlink(outside.path(), directory.path().join("bundle"))
            .await
            .unwrap();
        let current = multi_file_item(
            directory.path(),
            "bundle",
            5,
            vec![sha1(b"hello")],
            vec![("nested/file.bin", 5)],
        );

        let error = manager.add_file(current).await.unwrap_err();

        assert!(
            error
                .to_string()
                .contains("refusing to traverse unmanaged symlink")
        );
        assert!(!outside.path().join("nested/file.bin").exists());
        assert!(manager.files.is_empty());
    }

    #[tokio::test]
    async fn file_manager_accepts_consistent_restored_download_state() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        tokio::fs::write(directory.path().join("resume.bin"), b"hello")
            .await
            .unwrap();
        let current = single_file_item(
            directory.path(),
            "resume.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );
        let mut restored = single_file_item(
            directory.path(),
            "resume.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.downloaded = 5;
        restored.left = 3;
        manager.files.insert(current.id.clone(), restored);

        manager.add_file(current).await.unwrap();

        let restored = &manager.files["test"];
        assert_eq!(restored.finished_pieces, vec![true, false]);
        assert_eq!(restored.verified_pieces, vec![true, false]);
        assert_eq!(restored.downloaded, 5);
        assert_eq!(restored.left, 3);

        FileManager::verify_and_write_piece(manager.files.get_mut("test").unwrap(), 1, b"xyz")
            .await
            .unwrap();
        assert_eq!(
            tokio::fs::read(directory.path().join("resume.bin"))
                .await
                .unwrap(),
            b"helloxyz"
        );
        assert_eq!(manager.files["test"].status, FileDownloadStatus::Completed);
    }

    #[tokio::test]
    async fn file_manager_demotes_missing_short_or_corrupt_restored_single_file_piece() {
        for (case, disk_bytes) in [
            ("missing", None),
            ("short", Some(b"hel".as_slice())),
            ("corrupt", Some(b"jello".as_slice())),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let data_path = directory.path().join(".rbittorrent/files.json");
            let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
            if let Some(disk_bytes) = disk_bytes {
                tokio::fs::write(directory.path().join("resume.bin"), disk_bytes)
                    .await
                    .unwrap();
            }
            let current =
                single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
            let mut restored = current.clone();
            restored.finished_pieces[0] = true;
            restored.verified_pieces[0] = true;
            restored.downloaded = 17;
            restored.left = 0;
            restored.status = FileDownloadStatus::Completed;
            manager.files.insert(current.id.clone(), restored);

            manager.add_file(current).await.unwrap();

            let actual = &manager.files["test"];
            assert_eq!(actual.finished_pieces, vec![false], "{case}");
            assert_eq!(actual.verified_pieces, vec![false], "{case}");
            assert_eq!(actual.downloaded, 17, "{case}");
            assert_eq!(actual.left, 5, "{case}");
            assert_eq!(actual.status, FileDownloadStatus::Downloading, "{case}");

            let manifest: HashMap<String, FileItem> =
                serde_json::from_slice(&tokio::fs::read(&data_path).await.unwrap()).unwrap();
            assert_eq!(manifest["test"].verified_pieces, vec![false], "{case}");
            let sidecar: FileItem = serde_json::from_slice(
                &tokio::fs::read(directory.path().join("resume.bin.rbittorrent"))
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(sidecar.verified_pieces, vec![false], "{case}");
        }
    }

    #[tokio::test]
    async fn file_manager_rejects_a_restored_payload_with_trailing_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        let mut restored = current.clone();
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.left = 0;
        restored.status = FileDownloadStatus::Completed;
        let payload = b"hello unexpected suffix";
        tokio::fs::write(directory.path().join("resume.bin"), payload)
            .await
            .unwrap();
        manager.files.insert(current.id.clone(), restored);

        let error = manager.add_file(current).await.unwrap_err();

        assert!(error.to_string().contains("exceeds expected length"));
        assert_eq!(
            tokio::fs::read(directory.path().join("resume.bin"))
                .await
                .unwrap(),
            payload
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn file_manager_refuses_restored_payload_leaf_and_parent_symlinks() {
        for parent_symlink in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            let data_path = directory.path().join(".rbittorrent/files.json");
            let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
            let (current, outside_payload) = if parent_symlink {
                tokio::fs::create_dir_all(outside.path().join("nested"))
                    .await
                    .unwrap();
                let outside_payload = outside.path().join("nested/file.bin");
                tokio::fs::write(&outside_payload, b"hello").await.unwrap();
                tokio::fs::symlink(outside.path(), directory.path().join("bundle"))
                    .await
                    .unwrap();
                (
                    multi_file_item(
                        directory.path(),
                        "bundle",
                        5,
                        vec![sha1(b"hello")],
                        vec![("nested/file.bin", 5)],
                    ),
                    outside_payload,
                )
            } else {
                let outside_payload = outside.path().join("outside.bin");
                tokio::fs::write(&outside_payload, b"hello").await.unwrap();
                tokio::fs::symlink(&outside_payload, directory.path().join("resume.bin"))
                    .await
                    .unwrap();
                (
                    single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5),
                    outside_payload,
                )
            };
            let mut restored = current.clone();
            restored.finished_pieces[0] = true;
            restored.verified_pieces[0] = true;
            restored.left = 0;
            restored.status = FileDownloadStatus::Completed;
            manager.files.insert(current.id.clone(), restored);

            let error = manager.add_file(current).await.unwrap_err();

            assert!(error.to_string().contains("payload symlink"));
            assert_eq!(tokio::fs::read(outside_payload).await.unwrap(), b"hello");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn restored_bep47_symlink_entries_remain_a_protocol_whitelist() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = bep47_symlink_file_item(directory.path());
        tokio::fs::create_dir_all(directory.path().join("bundle/nested"))
            .await
            .unwrap();
        tokio::fs::write(directory.path().join("bundle/target.bin"), b"x")
            .await
            .unwrap();
        tokio::fs::symlink("../target.bin", directory.path().join("bundle/nested/link"))
            .await
            .unwrap();
        let mut restored = current.clone();
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.left = 0;
        restored.status = FileDownloadStatus::Completed;
        manager.files.insert(current.id.clone(), restored);

        manager.add_file(current).await.unwrap();

        assert_eq!(manager.files["symlink-file"].verified_pieces, vec![true]);
        assert_eq!(
            tokio::fs::read_link(directory.path().join("bundle/nested/link"))
                .await
                .unwrap(),
            PathBuf::from("../target.bin")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn restored_bep47_symlink_with_a_wrong_target_is_rejected() {
        let directory = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = bep47_symlink_file_item(directory.path());
        tokio::fs::create_dir_all(directory.path().join("bundle/nested"))
            .await
            .unwrap();
        tokio::fs::write(directory.path().join("bundle/target.bin"), b"x")
            .await
            .unwrap();
        let outside_payload = outside.path().join("outside.bin");
        tokio::fs::write(&outside_payload, b"do not touch")
            .await
            .unwrap();
        tokio::fs::symlink(
            &outside_payload,
            directory.path().join("bundle/nested/link"),
        )
        .await
        .unwrap();
        let mut restored = current.clone();
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.left = 0;
        restored.status = FileDownloadStatus::Completed;
        manager.files.insert(current.id.clone(), restored);

        let error = manager.add_file(current).await.unwrap_err();

        assert_eq!(error.to_string(), "existing symlink has a different target");
        assert_eq!(
            tokio::fs::read(outside_payload).await.unwrap(),
            b"do not touch"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn restored_bep47_symlink_refuses_an_external_parent() {
        let directory = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = bep47_symlink_file_item(directory.path());
        tokio::fs::create_dir_all(directory.path().join("bundle"))
            .await
            .unwrap();
        tokio::fs::write(directory.path().join("bundle/target.bin"), b"x")
            .await
            .unwrap();
        tokio::fs::symlink(outside.path(), directory.path().join("bundle/nested"))
            .await
            .unwrap();
        let mut restored = current.clone();
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.left = 0;
        restored.status = FileDownloadStatus::Completed;
        manager.files.insert(current.id.clone(), restored);

        let error = manager.add_file(current).await.unwrap_err();

        assert!(error.to_string().contains("payload symlink"));
        assert!(!outside.path().join("link").exists());
    }

    #[tokio::test]
    async fn restored_complete_v1_layout_materializes_missing_empty_regular_file() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = multi_file_item(
            directory.path(),
            "bundle",
            5,
            vec![sha1(b"hello")],
            vec![("data.bin", 5), ("empty.bin", 0)],
        );
        tokio::fs::create_dir_all(directory.path().join("bundle"))
            .await
            .unwrap();
        tokio::fs::write(directory.path().join("bundle/data.bin"), b"hello")
            .await
            .unwrap();
        let mut restored = current.clone();
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.left = 0;
        restored.status = FileDownloadStatus::Completed;
        manager.files.insert(current.id.clone(), restored);

        manager.add_file(current).await.unwrap();

        let metadata = tokio::fs::symlink_metadata(directory.path().join("bundle/empty.bin"))
            .await
            .unwrap();
        assert!(metadata.is_file());
        assert_eq!(metadata.len(), 0);
    }

    #[tokio::test]
    async fn file_manager_demotes_corrupt_restored_piece_across_multiple_files() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = multi_file_item(
            directory.path(),
            "bundle",
            5,
            vec![sha1(b"abcde"), sha1(b"fgh")],
            vec![("a.bin", 3), ("b.bin", 5)],
        );
        let mut restored = current.clone();
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.downloaded = 5;
        restored.left = 3;
        restored.status = FileDownloadStatus::Downloading;
        tokio::fs::create_dir_all(directory.path().join("bundle"))
            .await
            .unwrap();
        tokio::fs::write(directory.path().join("bundle/a.bin"), b"abc")
            .await
            .unwrap();
        tokio::fs::write(directory.path().join("bundle/b.bin"), b"dX")
            .await
            .unwrap();
        manager.files.insert(current.id.clone(), restored);

        manager.add_file(current).await.unwrap();

        let actual = &manager.files["test"];
        assert_eq!(actual.finished_pieces, vec![false, false]);
        assert_eq!(actual.verified_pieces, vec![false, false]);
        assert_eq!(actual.downloaded, 5);
        assert_eq!(actual.left, 8);
        assert_eq!(actual.status, FileDownloadStatus::Downloading);
    }

    #[tokio::test]
    async fn file_manager_revalidates_unselected_verified_piece_for_safe_uploads() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut current = single_file_item(
            directory.path(),
            "unselected.bin",
            5,
            vec![sha1(b"hello")],
            5,
        );
        current.selected_pieces = vec![false];
        current.refresh_selection_progress();
        let mut restored = current.clone();
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.downloaded = 5;
        manager.files.insert(current.id.clone(), restored);

        manager.add_file(current).await.unwrap();

        let actual = &manager.files["test"];
        assert_eq!(actual.finished_pieces, vec![false]);
        assert_eq!(actual.verified_pieces, vec![false]);
        assert_eq!(actual.downloaded, 5);
        assert_eq!(actual.left, 0);
        assert_eq!(actual.status, FileDownloadStatus::Completed);
    }

    #[tokio::test]
    async fn file_manager_revalidates_piece_with_virtual_padding_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut current = multi_file_item(
            directory.path(),
            "padding-bundle",
            5,
            vec![sha1(b"abc\0\0"), sha1(b"def")],
            vec![("a.bin", 3), ("padding", 2), ("b.bin", 3)],
        );
        let MetainfoFile::Directory(files) = &mut current.metainfo.info.file_info else {
            panic!("expected multi-file metainfo")
        };
        files.files[1].attributes.padding = true;
        let mut restored = current.clone();
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.downloaded = 5;
        restored.left = 3;
        restored.status = FileDownloadStatus::Downloading;
        tokio::fs::create_dir_all(directory.path().join("padding-bundle"))
            .await
            .unwrap();
        tokio::fs::write(directory.path().join("padding-bundle/a.bin"), b"abc")
            .await
            .unwrap();
        manager.files.insert(current.id.clone(), restored);

        manager.add_file(current).await.unwrap();

        let actual = &manager.files["test"];
        assert_eq!(actual.finished_pieces, vec![true, false]);
        assert_eq!(actual.verified_pieces, vec![true, false]);
        assert_eq!(actual.left, 3);
        assert!(!directory.path().join("padding-bundle/padding").exists());
    }

    #[tokio::test]
    async fn file_manager_revalidates_restored_task_sidecar_against_disk() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        let mut restored = current.clone();
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.downloaded = 9;
        restored.left = 0;
        restored.status = FileDownloadStatus::Completed;
        tokio::fs::write(
            directory.path().join("resume.bin.rbittorrent"),
            serde_json::to_vec_pretty(&restored).unwrap(),
        )
        .await
        .unwrap();

        manager.add_file(current).await.unwrap();

        let actual = &manager.files["test"];
        assert_eq!(actual.finished_pieces, vec![false]);
        assert_eq!(actual.verified_pieces, vec![false]);
        assert_eq!(actual.downloaded, 9);
        assert_eq!(actual.left, 5);
        assert_eq!(actual.status, FileDownloadStatus::Downloading);

        FileManager::verify_and_write_piece(manager.files.get_mut("test").unwrap(), 0, b"hello")
            .await
            .unwrap();
        assert_eq!(
            tokio::fs::read(directory.path().join("resume.bin"))
                .await
                .unwrap(),
            b"hello"
        );
        assert_eq!(manager.files["test"].downloaded, 14);
        assert_eq!(manager.files["test"].status, FileDownloadStatus::Completed);
    }

    #[tokio::test]
    async fn file_manager_rejects_corrupt_task_sidecar_without_overwriting_it() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        let sidecar_path = directory.path().join("resume.bin.rbittorrent");
        tokio::fs::write(&sidecar_path, b"not-json").await.unwrap();

        let error = manager.add_file(current).await.unwrap_err().to_string();

        assert!(error.contains("invalid resume sidecar"));
        assert_eq!(tokio::fs::read(sidecar_path).await.unwrap(), b"not-json");
        assert!(manager.files.is_empty());
    }

    #[tokio::test]
    async fn file_manager_merges_new_piece_selection_into_existing_task() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut restored = single_file_item(
            directory.path(),
            "resume.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );
        restored.selected_pieces = vec![true, false];
        restored.finished_pieces = vec![true, false];
        restored.verified_pieces = vec![true, false];
        restored.downloaded = 5;
        restored.left = 0;
        restored.status = FileDownloadStatus::Completed;
        tokio::fs::write(directory.path().join("resume.bin"), b"hello")
            .await
            .unwrap();
        let mut requested = single_file_item(
            directory.path(),
            "resume.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );
        requested.selected_pieces = vec![false, true];
        requested.refresh_selection_progress();
        manager.files.insert(restored.id.clone(), restored);

        manager.add_file(requested.clone()).await.unwrap();
        manager.add_file(requested).await.unwrap();

        let merged = manager.files.get("test").unwrap();
        assert_eq!(merged.selected_pieces, vec![true, true]);
        assert_eq!(merged.finished_pieces, vec![true, false]);
        assert_eq!(merged.left, 3);
        assert_eq!(merged.status, FileDownloadStatus::Downloading);

        let manifest: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(data_path).await.unwrap()).unwrap();
        assert_eq!(manifest["test"].selected_pieces, vec![true, true]);
        let task: FileItem = serde_json::from_slice(
            &tokio::fs::read(directory.path().join("resume.bin.rbittorrent"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(task.selected_pieces, vec![true, true]);
    }

    #[tokio::test]
    async fn file_manager_merges_selection_restored_from_task_sidecar() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut restored = single_file_item(
            directory.path(),
            "resume.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );
        restored.selected_pieces = vec![true, false];
        restored.refresh_selection_progress();
        tokio::fs::write(
            directory.path().join("resume.bin.rbittorrent"),
            serde_json::to_vec_pretty(&restored).unwrap(),
        )
        .await
        .unwrap();
        let mut requested = restored.clone();
        requested.selected_pieces = vec![false, true];
        requested.refresh_selection_progress();

        manager.add_file(requested).await.unwrap();

        assert_eq!(manager.files["test"].selected_pieces, vec![true, true]);
        assert_eq!(manager.files["test"].left, 8);
    }

    #[tokio::test]
    async fn file_manager_rejects_inconsistent_restored_piece_state() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        let mut restored =
            single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        restored.finished_pieces[0] = true;
        manager.files.insert(current.id.clone(), restored);

        assert_eq!(
            manager.add_file(current).await.unwrap_err().to_string(),
            "restored finished and verified piece states differ"
        );
    }

    #[tokio::test]
    async fn file_manager_does_not_require_downloaded_plus_left_to_equal_total() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        let mut restored =
            single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        restored.downloaded = 8;
        restored.left = 5;
        manager.files.insert(current.id.clone(), restored);

        manager.add_file(current).await.unwrap();
    }

    #[tokio::test]
    async fn file_manager_atomically_updates_one_task_without_losing_others() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut first = single_file_item(directory.path(), "first.bin", 5, vec![sha1(b"hello")], 5);
        first.id = "first".to_string();
        let mut second = single_file_item(directory.path(), "second.bin", 3, vec![sha1(b"xyz")], 3);
        second.id = "second".to_string();
        manager.save_file_state(&first).await.unwrap();
        manager.save_file_state(&second).await.unwrap();

        first.finished_pieces[0] = true;
        first.verified_pieces[0] = true;
        first.downloaded = 5;
        first.left = 0;
        first.status = FileDownloadStatus::Completed;
        manager.save_file_state(&first).await.unwrap();

        let files: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(&data_path).await.unwrap()).unwrap();
        assert_eq!(files.get("first"), Some(&first));
        assert_eq!(files.get("second"), Some(&second));
        let task_path = directory.path().join("first.bin.rbittorrent");
        let saved_first: FileItem =
            serde_json::from_slice(&tokio::fs::read(task_path).await.unwrap()).unwrap();
        assert_eq!(saved_first, first);
        assert!(!data_path.with_extension("json.tmp").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn v1_resume_state_replaces_permissive_files_with_owner_only_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let state_directory = directory.path().join(".rbittorrent");
        tokio::fs::create_dir_all(&state_directory).await.unwrap();
        let data_path = state_directory.join("files.json");
        let sidecar_path = directory.path().join("private.bin.rbittorrent");
        tokio::fs::write(&data_path, b"{}").await.unwrap();
        tokio::fs::write(&sidecar_path, b"old state").await.unwrap();
        for path in [&data_path, &sidecar_path] {
            tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644))
                .await
                .unwrap();
        }
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut file =
            single_file_item(directory.path(), "private.bin", 5, vec![sha1(b"hello")], 5);
        file.metainfo.announce =
            "https://tracker.example/private-passkey/announce?token=secret".to_owned();

        manager.save_file_state(&file).await.unwrap();

        for path in [&data_path, &sidecar_path] {
            let mode = tokio::fs::metadata(path)
                .await
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "unexpected mode for {}", path.display());
            let persisted = tokio::fs::read_to_string(path).await.unwrap();
            assert!(persisted.contains("private-passkey"));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn loading_legacy_v1_state_hardens_manifest_and_unchanged_sidecar() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let state_directory = directory.path().join(".rbittorrent");
        tokio::fs::create_dir_all(&state_directory).await.unwrap();
        let data_path = state_directory.join("files.json");
        let file = single_file_item(directory.path(), "private.bin", 5, vec![sha1(b"hello")], 5);
        let sidecar_path = directory.path().join("private.bin.rbittorrent");
        tokio::fs::write(
            &data_path,
            serde_json::to_vec_pretty(&HashMap::from([(file.id.clone(), file.clone())])).unwrap(),
        )
        .await
        .unwrap();
        tokio::fs::write(&sidecar_path, serde_json::to_vec_pretty(&file).unwrap())
            .await
            .unwrap();
        for path in [&data_path, &sidecar_path] {
            tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644))
                .await
                .unwrap();
        }
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());

        manager.load_data().await.unwrap();
        manager.add_file(file).await.unwrap();

        for path in [&data_path, &sidecar_path] {
            assert_eq!(
                tokio::fs::metadata(path)
                    .await
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600,
                "unexpected mode for {}",
                path.display()
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_v1_temporary_symlink_is_removed_without_touching_its_target() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        tokio::fs::create_dir_all(data_path.parent().unwrap())
            .await
            .unwrap();
        let outside = directory.path().join("outside.txt");
        tokio::fs::write(&outside, b"keep me").await.unwrap();
        let legacy_temporary = data_path.with_extension("json.tmp");
        tokio::fs::symlink(&outside, &legacy_temporary)
            .await
            .unwrap();
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());

        manager.load_data().await.unwrap();
        manager.save_data().await.unwrap();

        assert_eq!(tokio::fs::read(outside).await.unwrap(), b"keep me");
        assert!(!legacy_temporary.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_v1_manifest_rejects_a_symlinked_final_file() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        tokio::fs::create_dir_all(data_path.parent().unwrap())
            .await
            .unwrap();
        let outside = directory.path().join("outside.json");
        tokio::fs::write(&outside, b"{}").await.unwrap();
        tokio::fs::symlink(&outside, &data_path).await.unwrap();
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());

        let error = manager.load_data().await.unwrap_err();

        assert_eq!(
            error.to_string(),
            "sensitive state path is not a regular file"
        );
        assert_eq!(tokio::fs::read(outside).await.unwrap(), b"{}");
    }

    #[tokio::test]
    async fn concurrent_runtime_data_managers_do_not_overwrite_each_others_tasks() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let first_manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let second_manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut first = single_file_item(directory.path(), "first.bin", 5, vec![sha1(b"hello")], 5);
        first.id = "first".to_string();
        let mut second =
            single_file_item(directory.path(), "second.bin", 5, vec![sha1(b"world")], 5);
        second.id = "second".to_string();

        let (first_result, second_result) = tokio::join!(
            first_manager.save_file_state(&first),
            second_manager.save_file_state(&second),
        );
        first_result.unwrap();
        second_result.unwrap();

        let persisted: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(data_path).await.unwrap()).unwrap();
        assert_eq!(persisted.len(), 2);
        assert_eq!(persisted["first"].metainfo.info.name, "first.bin");
        assert_eq!(persisted["second"].metainfo.info.name, "second.bin");
    }

    #[tokio::test]
    async fn concurrent_runtime_data_managers_allow_only_one_payload_owner() {
        let directory = tempfile::tempdir().unwrap();
        let first_data_path = directory.path().join(".rbittorrent/first.json");
        let second_data_path = directory.path().join(".rbittorrent/second.json");
        let mut first_manager =
            RuntimeDataManager::new(first_data_path.to_string_lossy().into_owned());
        let mut second_manager =
            RuntimeDataManager::new(second_data_path.to_string_lossy().into_owned());
        let mut first = single_file_item(
            directory.path(),
            "collision.bin",
            5,
            vec![sha1(b"hello")],
            5,
        );
        first.id = "first-info-hash".to_string();
        let mut second = single_file_item(
            &directory.path().join("."),
            "collision.bin",
            5,
            vec![sha1(b"world")],
            5,
        );
        second.id = "second-info-hash".to_string();

        let (first_result, second_result) = tokio::join!(
            first_manager.add_file(first.clone()),
            second_manager.add_file(second.clone()),
        );

        let payload_path = directory
            .path()
            .canonicalize()
            .unwrap()
            .join("collision.bin");
        match (first_result, second_result) {
            (Ok(()), Err(error)) => {
                let error = error.to_string();
                assert!(error.contains("payload ownership conflict"), "{error}");
                assert!(
                    error.contains(&payload_path.display().to_string()),
                    "{error}"
                );
                assert!(second_manager.files.is_empty());
                let retry_error = second_manager
                    .add_file(second)
                    .await
                    .unwrap_err()
                    .to_string();
                assert!(
                    retry_error.contains("payload ownership conflict"),
                    "{retry_error}"
                );

                FileManager::verify_and_write_piece(
                    first_manager.files.get_mut("first-info-hash").unwrap(),
                    0,
                    b"hello",
                )
                .await
                .unwrap();
                assert_eq!(tokio::fs::read(payload_path).await.unwrap(), b"hello");
            }
            (Err(error), Ok(())) => {
                let error = error.to_string();
                assert!(error.contains("payload ownership conflict"), "{error}");
                assert!(
                    error.contains(&payload_path.display().to_string()),
                    "{error}"
                );
                assert!(first_manager.files.is_empty());
                let retry_error = first_manager.add_file(first).await.unwrap_err().to_string();
                assert!(
                    retry_error.contains("payload ownership conflict"),
                    "{retry_error}"
                );

                FileManager::verify_and_write_piece(
                    second_manager.files.get_mut("second-info-hash").unwrap(),
                    0,
                    b"world",
                )
                .await
                .unwrap();
                assert_eq!(tokio::fs::read(payload_path).await.unwrap(), b"world");
            }
            _ => panic!("exactly one concurrent payload reservation must succeed"),
        }
    }

    #[tokio::test]
    async fn independent_runtime_data_manager_reuses_same_identity_payload_reservation() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut first_manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut second_manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut file =
            single_file_item(directory.path(), "restart.bin", 5, vec![sha1(b"hello")], 5);
        file.id = "same-info-hash".to_string();

        first_manager.add_file(file.clone()).await.unwrap();
        second_manager.add_file(file).await.unwrap();

        assert!(first_manager.files.contains_key("same-info-hash"));
        assert!(second_manager.files.contains_key("same-info-hash"));
    }

    #[tokio::test]
    async fn concurrent_v2_managers_allow_only_one_payload_owner() {
        let directory = tempfile::tempdir().unwrap();
        let make_metainfo = |piece: &[u8]| MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["collision-v2.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut first = V2FileManager::new(
            V2FileItem::new(
                make_metainfo(b"hello"),
                [0x31; 32],
                directory.path().to_path_buf(),
            )
            .unwrap(),
        );
        let mut second = V2FileManager::new(
            V2FileItem::new(
                make_metainfo(b"world"),
                [0x32; 32],
                directory.path().join("."),
            )
            .unwrap(),
        );

        let (first_result, second_result) =
            tokio::join!(first.resume_from_disk(), second.resume_from_disk());

        assert_ne!(first_result.is_ok(), second_result.is_ok());
        let error = if let Err(error) = first_result {
            error
        } else {
            second_result.unwrap_err()
        };
        assert!(
            error.to_string().contains("payload ownership conflict"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn failed_v2_payload_validation_does_not_poison_a_different_identity() {
        let directory = tempfile::tempdir().unwrap();
        let payload = b"existing";
        tokio::fs::write(directory.path().join("retry-v2.bin"), payload)
            .await
            .unwrap();
        let make_metainfo = |piece: &[u8]| MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["retry-v2.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut rejected = V2FileManager::new(
            V2FileItem::new(
                make_metainfo(b"wrong!!!"),
                [0x34; 32],
                directory.path().to_path_buf(),
            )
            .unwrap(),
        );

        let error = rejected.resume_from_disk().await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "refusing to overwrite an unmanaged v2 payload"
        );

        let mut accepted = V2FileManager::new(
            V2FileItem::new(
                make_metainfo(payload),
                [0x35; 32],
                directory.path().to_path_buf(),
            )
            .unwrap(),
        );
        accepted.resume_from_disk().await.unwrap();
        assert_eq!(accepted.verified_pieces, vec![true]);
        assert_eq!(accepted.left, 0);
    }

    #[tokio::test]
    async fn failed_v2_state_persistence_does_not_poison_a_different_identity() {
        let directory = tempfile::tempdir().unwrap();
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["retry-persist-v2.bin".to_owned()],
                    length: 8,
                    pieces_root: calculate_v2_file_root(b"expected"),
                }],
            },
            piece_layers: Default::default(),
        };
        let rejected_id = [0x36; 32];
        let mut rejected = V2FileManager::new(
            V2FileItem::new(
                metainfo.clone(),
                rejected_id,
                directory.path().to_path_buf(),
            )
            .unwrap(),
        );
        let state_directory = directory.path().join(".rbittorrent");
        rejected.enable_persistence(&state_directory).await.unwrap();
        tokio::fs::create_dir_all(
            state_directory.join(format!("{}.v2.json", hex::encode(rejected_id))),
        )
        .await
        .unwrap();

        rejected.resume_from_disk().await.unwrap_err();

        let mut accepted = V2FileManager::new(
            V2FileItem::new(metainfo, [0x37; 32], directory.path().to_path_buf()).unwrap(),
        );
        accepted.resume_from_disk().await.unwrap();
        assert_eq!(accepted.verified_pieces, vec![false]);
        assert_eq!(accepted.left, 8);
    }

    #[tokio::test]
    async fn v1_and_v2_managers_cannot_reserve_the_same_payload() {
        let directory = tempfile::tempdir().unwrap();
        let mut v1_manager = RuntimeDataManager::new(
            directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let mut v1 = single_file_item(
            directory.path(),
            "shared-payload.bin",
            5,
            vec![sha1(b"hello")],
            5,
        );
        v1.id = "v1-owner".to_owned();
        v1_manager.add_file(v1).await.unwrap();

        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["shared-payload.bin".to_owned()],
                    length: 5,
                    pieces_root: calculate_v2_file_root(b"world"),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut v2 = V2FileManager::new(
            V2FileItem::new(metainfo, [0x33; 32], directory.path().to_path_buf()).unwrap(),
        );

        let error = v2.resume_from_disk().await.unwrap_err();
        assert!(
            error.to_string().contains("payload ownership conflict"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn failed_state_save_conservatively_retains_payload_reservation() {
        let directory = tempfile::tempdir().unwrap();
        let first_data_path = directory.path().join(".rbittorrent/first.json");
        let second_data_path = directory.path().join(".rbittorrent/second.json");
        let mut first_manager =
            RuntimeDataManager::new(first_data_path.to_string_lossy().into_owned());
        let mut second_manager =
            RuntimeDataManager::new(second_data_path.to_string_lossy().into_owned());
        let mut first =
            single_file_item(directory.path(), "reserved.bin", 5, vec![sha1(b"hello")], 5);
        first.id = "first-info-hash".to_string();
        let mut second = first.clone();
        second.id = "second-info-hash".to_string();
        tokio::fs::create_dir_all(&first_data_path).await.unwrap();

        first_manager.add_file(first).await.unwrap_err();
        assert!(first_manager.files.is_empty());
        let error = second_manager
            .add_file(second)
            .await
            .unwrap_err()
            .to_string();

        assert!(error.contains("payload ownership conflict"), "{error}");
        assert!(second_manager.files.is_empty());
    }

    #[tokio::test]
    async fn split_checkpoint_migrates_legacy_state_and_rejects_corrupt_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("files.json");
        let file = single_file_item(directory.path(), "data.bin", 5, vec![sha1(b"hello")], 5);
        RuntimeDataManager::new(path.to_string_lossy().into_owned())
            .save_file_state(&file)
            .await
            .unwrap();
        let manager =
            RuntimeDataManager::new(path.to_string_lossy().into_owned()).with_split_checkpoints();
        let mut newer = file.clone();
        newer.uploaded = 9;
        manager.save_file_state(&newer).await.unwrap();
        let manifest: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
        assert!(manifest["test"].get("metainfo").is_none());
        assert_eq!(manifest["test"]["checkpoint_version"], 2);
        let mut restored = RuntimeDataManager::new(path.to_string_lossy().into_owned());
        restored.load_data().await.unwrap();
        assert_eq!(restored.files["test"], newer);
        let sidecar = directory.path().join("data.bin.rbittorrent");
        assert_eq!(restored.read_file_state(&sidecar).await.unwrap(), newer);
        let hash = manifest["test"]["metainfo_blob"].as_str().unwrap();
        tokio::fs::write(
            directory
                .path()
                .join(".checkpoint-meta")
                .join(format!("{hash}.json")),
            b"{}",
        )
        .await
        .unwrap();
        assert!(
            RuntimeDataManager::new(path.to_string_lossy().into_owned())
                .load_data()
                .await
                .is_err()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn split_checkpoint_rejects_symlink_metadata_directory() {
        let directory = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(elsewhere.path(), directory.path().join(".checkpoint-meta"))
            .unwrap();
        let manager = RuntimeDataManager::new(
            directory
                .path()
                .join("files.json")
                .to_string_lossy()
                .into_owned(),
        )
        .with_split_checkpoints();
        let file = single_file_item(directory.path(), "data.bin", 5, vec![sha1(b"hello")], 5);
        assert!(manager.save_file_state(&file).await.is_err());
        assert_eq!(std::fs::read_dir(elsewhere.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn compact_checkpoint_preserves_legacy_state_and_reduces_written_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let file = single_file_item(
            directory.path(),
            "compact.bin",
            262144,
            vec![[7; 20]; 1024],
            262144 * 1024,
        );
        let legacy =
            serde_json::to_vec_pretty(&HashMap::from([(file.id.clone(), file.clone())])).unwrap();
        tokio::fs::create_dir_all(data_path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&data_path, &legacy).await.unwrap();
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        manager.save_file_state(&file).await.unwrap();
        let encoded = tokio::fs::read(&data_path).await.unwrap();
        assert!(
            encoded.len() < legacy.len() / 2,
            "checkpoint should not rewrite pretty-print whitespace"
        );
        let files: HashMap<String, FileItem> = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(files[&file.id], file);
        let sidecar = tokio::fs::read(directory.path().join("compact.bin.rbittorrent"))
            .await
            .unwrap();
        assert_eq!(serde_json::from_slice::<FileItem>(&sidecar).unwrap(), file);
        let mut reloaded = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        reloaded.load_data().await.unwrap();
        assert_eq!(reloaded.files[&file.id], file);
    }

    #[tokio::test]
    async fn checkpoint_timing_counts_coalesced_callers_once_per_physical_group() {
        use tracing::instrument::WithSubscriber;
        let (subscriber, events) = checkpoint_timing::capture::subscriber();
        async {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("files.json");
            let manager = RuntimeDataManager::new(path.to_string_lossy().into_owned());
            let mut first = single_file_item(
                directory.path(),
                "pieces.bin",
                5,
                vec![sha1(b"hello"), sha1(b"world")],
                10,
            );
            first.finished_pieces[0] = true;
            first.verified_pieces[0] = true;
            first.downloaded = 5;
            let mut second = first.clone();
            second.finished_pieces = vec![false, true];
            second.verified_pieces = vec![false, true];
            let writer = manager.checkpoints.checkpoint_writer.lock().await;
            let saves = async {
                let (a, b, c) = tokio::join!(
                    manager.save_file_state(&first),
                    manager.save_file_state(&second),
                    manager.save_file_state(&first)
                );
                a.unwrap();
                b.unwrap();
                c.unwrap();
            };
            let release = async {
                while manager.checkpoints.checkpoint_pending.lock().unwrap().len() < 3 {
                    tokio::task::yield_now().await;
                }
                drop(writer);
            };
            tokio::join!(saves, release);
            let restored = manager
                .read_file_state(&directory.path().join("pieces.bin.rbittorrent"))
                .await
                .unwrap();
            assert_eq!(restored.verified_pieces, vec![true, true]);
            let rows = events.lock().unwrap();
            let named = |name: &str| {
                rows.iter()
                    .filter(|row| row["message"] == name)
                    .collect::<Vec<_>>()
            };
            assert_eq!(named("checkpoint caller timing").len(), 3);
            let batches = named("checkpoint batch timing");
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0]["requests"], "3");
            assert_eq!(batches[0]["groups"], "1");
            let writes = named("checkpoint storage timing");
            assert_eq!(writes.len(), 1);
            assert_eq!(writes[0]["requests"], "3");
            assert_eq!(writes[0]["state_write_attempts"], "2");
            assert_eq!(writes[0]["state_writes"], "2");
            for row in rows.iter() {
                assert_eq!(row["completed"], "true");
                assert_eq!(row["success"], "true");
                assert_eq!(row["backend"], "v1");
            }
        }
        .with_subscriber(subscriber)
        .await;
    }

    #[tokio::test]
    async fn checkpoint_timing_does_not_acknowledge_failed_or_cancelled_saves() {
        use tracing::instrument::WithSubscriber;
        let (subscriber, events) = checkpoint_timing::capture::subscriber();
        async {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("files.json");
            let manager = RuntimeDataManager::new(path.to_string_lossy().into_owned());
            let file = single_file_item(directory.path(), "data.bin", 5, vec![sha1(b"hello")], 5);
            let sidecar = directory.path().join("data.bin.rbittorrent");
            tokio::fs::create_dir(&sidecar).await.unwrap();
            assert!(manager.save_file_state(&file).await.is_err());
            {
                let rows = events.lock().unwrap();
                assert_eq!(rows.len(), 3);
                assert!(
                    rows.iter()
                        .all(|row| row["completed"] == "true" && row["success"] == "false")
                );
                let physical = rows
                    .iter()
                    .find(|row| row["message"] == "checkpoint storage timing")
                    .unwrap();
                assert_eq!(physical["state_write_attempts"], "2");
                assert_eq!(physical["state_writes"], "1");
            }
            // A queued caller is owned by its future: cancelling it emits no write/ACK.
            events.lock().unwrap().clear();
            let writer = manager.checkpoints.checkpoint_writer.lock().await;
            let mut pending = Box::pin(manager.save_file_state(&file));
            tokio::select! {
                result = &mut pending => panic!("save escaped held writer: {result:?}"),
                () = async {
                    while manager.checkpoints.checkpoint_pending.lock().unwrap().is_empty() {
                        tokio::task::yield_now().await;
                    }
                } => (),
            }
            drop(pending);
            drop(writer);
            let rows = events.lock().unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["message"], "checkpoint caller timing");
            assert_eq!(rows[0]["completed"], "false");
            assert_eq!(rows[0]["success"], "false");
        }
        .with_subscriber(subscriber)
        .await;
    }

    #[tokio::test]
    async fn checkpoint_timing_v2_records_one_real_resume_write() {
        use tracing::instrument::WithSubscriber;
        let (subscriber, events) = checkpoint_timing::capture::subscriber();
        async {
            let directory = tempfile::tempdir().unwrap();
            let file = V2FileItem::new(
                single_v2_metainfo(&["data.bin"], b"hello"),
                [0x72; 32],
                directory.path().to_path_buf(),
            )
            .unwrap();
            let mut manager = V2FileManager::new(file);
            manager
                .enable_persistence(directory.path().join(".rbittorrent"))
                .await
                .unwrap();
            manager.verify_and_write_piece(0, b"hello").await.unwrap();
            assert_eq!(
                tokio::fs::read(directory.path().join("data.bin"))
                    .await
                    .unwrap(),
                b"hello"
            );
            let state: V2ResumeState = serde_json::from_slice(
                &tokio::fs::read(manager.state_path.as_ref().unwrap())
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(state.verified_pieces, vec![true]);
            let rows = events.lock().unwrap();
            assert_eq!(rows.len(), 3);
            assert!(rows.iter().all(|row| row["backend"] == "v2"
                && row["success"] == "true"
                && row["completed"] == "true"));
            let physical = rows
                .iter()
                .find(|row| row["message"] == "checkpoint storage timing")
                .unwrap();
            assert_eq!(physical["requests"], "1");
            assert_eq!(physical["state_write_attempts"], "1");
            assert_eq!(physical["state_writes"], "1");
        }
        .with_subscriber(subscriber)
        .await;
    }

    #[tokio::test]
    async fn concurrent_checkpoints_merge_before_acknowledging_all_callers() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("files.json");
        let manager = RuntimeDataManager::new(path.to_string_lossy().into_owned());
        let base = single_file_item(
            directory.path(),
            "pieces.bin",
            5,
            vec![sha1(b"hello"), sha1(b"world")],
            10,
        );
        let mut first = base.clone();
        first.finished_pieces[0] = true;
        first.verified_pieces[0] = true;
        first.downloaded = 7;
        let mut second = base;
        second.finished_pieces[1] = true;
        second.verified_pieces[1] = true;
        second.uploaded = 9;
        let guard = manager.checkpoints.checkpoint_writer.lock().await;
        let mut one = Box::pin(manager.save_file_state(&first));
        let mut two = Box::pin(manager.save_file_state(&second));
        assert!(futures_util::poll!(one.as_mut()).is_pending());
        assert!(futures_util::poll!(two.as_mut()).is_pending());
        assert!(!path.exists());
        drop(guard);
        one.await.unwrap();
        // The first acknowledgement already includes the other queued piece.
        let files: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
        assert_eq!(files["test"].verified_pieces, vec![true, true]);
        assert_eq!(files["test"].downloaded, 7);
        assert_eq!(files["test"].uploaded, 9);
        let sidecar = tokio::fs::read(directory.path().join("pieces.bin.rbittorrent"))
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<FileItem>(&sidecar).unwrap(),
            files["test"]
        );
        // An acknowledged follower must not attempt a second disk write.
        tokio::fs::remove_file(&path).await.unwrap();
        tokio::fs::create_dir(&path).await.unwrap();
        two.await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_checkpoint_leader_does_not_strand_a_waiting_follower() {
        let directory = tempfile::tempdir().unwrap();
        let manager = RuntimeDataManager::new(
            directory
                .path()
                .join("files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let file = single_file_item(directory.path(), "piece.bin", 5, vec![sha1(b"hello")], 5);
        let writer = manager.checkpoints.checkpoint_writer.lock().await;
        let disk = TASK_STATE_WRITE_LOCK.lock().await;
        let mut leader = Box::pin(manager.save_file_state(&file));
        let mut follower = Box::pin(manager.save_file_state(&file));
        assert!(futures_util::poll!(leader.as_mut()).is_pending());
        assert!(futures_util::poll!(follower.as_mut()).is_pending());
        drop(writer);
        assert!(futures_util::poll!(leader.as_mut()).is_pending());
        drop(leader);
        drop(disk);
        tokio::time::timeout(std::time::Duration::from_secs(5), follower)
            .await
            .unwrap()
            .unwrap();
        assert!(Path::new(&manager.data_path).is_file());
    }

    #[tokio::test]
    async fn checkpoint_queue_is_bounded_and_cancelled_snapshots_are_not_written() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("files.json");
        let manager = RuntimeDataManager::new(path.to_string_lossy().into_owned());
        let file = single_file_item(directory.path(), "piece.bin", 5, vec![sha1(b"hello")], 5);
        let writer = manager.checkpoints.checkpoint_writer.lock().await;
        let mut pending = Vec::new();
        for _ in 0..MAX_PENDING_CHECKPOINTS + 10 {
            let mut future = Box::pin(manager.save_file_state(&file));
            assert!(futures_util::poll!(future.as_mut()).is_pending());
            pending.push(future);
        }
        assert_eq!(manager.checkpoints.checkpoint_slots.available_permits(), 0);
        assert_eq!(
            manager.checkpoints.checkpoint_pending.lock().unwrap().len(),
            MAX_PENDING_CHECKPOINTS
        );
        drop(pending);
        assert_eq!(
            manager.checkpoints.checkpoint_slots.available_permits(),
            MAX_PENDING_CHECKPOINTS
        );
        let mut other = file.clone();
        other.id = "other".into();
        let mut save = Box::pin(manager.save_file_state(&other));
        assert!(futures_util::poll!(save.as_mut()).is_pending());
        assert_eq!(
            manager.checkpoints.checkpoint_pending.lock().unwrap().len(),
            1
        );
        drop(writer);
        save.await.unwrap();
        let files: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(path).await.unwrap()).unwrap();
        assert_eq!(files.len(), 1);
        assert!(files.contains_key("other"));
    }

    #[tokio::test]
    async fn checkpoint_batch_failure_is_reported_and_retry_can_succeed() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("files.json");
        tokio::fs::create_dir(&path).await.unwrap();
        let manager = RuntimeDataManager::new(path.to_string_lossy().into_owned());
        let file = single_file_item(directory.path(), "piece.bin", 5, vec![sha1(b"hello")], 5);
        let writer = manager.checkpoints.checkpoint_writer.lock().await;
        let mut first = Box::pin(manager.save_file_state(&file));
        let mut second = Box::pin(manager.save_file_state(&file));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(second.as_mut()).is_pending());
        drop(writer);
        assert!(first.await.is_err());
        assert!(second.await.is_err());
        tokio::fs::remove_dir(&path).await.unwrap();
        manager.save_file_state(&file).await.unwrap();
    }

    #[tokio::test]
    async fn completed_file_checkpoint_does_not_regress_when_an_older_snapshot_writes_last() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut older = single_file_item(
            directory.path(),
            "pieces.bin",
            5,
            vec![sha1(b"hello"), sha1(b"world")],
            10,
        );
        older.finished_pieces[0] = true;
        older.verified_pieces[0] = true;
        older.downloaded = 7;
        older.uploaded = 3;
        older.left = 5;
        older.status = FileDownloadStatus::Downloading;
        let mut newer = older.clone();
        newer.finished_pieces[1] = true;
        newer.verified_pieces[1] = true;
        newer.downloaded = 14;
        newer.uploaded = 9;
        newer.left = 0;
        newer.status = FileDownloadStatus::Completed;

        manager.save_file_state(&newer).await.unwrap();
        manager.save_file_state(&older).await.unwrap();

        let files: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(&data_path).await.unwrap()).unwrap();
        let persisted = &files["test"];
        assert_eq!(persisted.finished_pieces, vec![true, true]);
        assert_eq!(persisted.verified_pieces, vec![true, true]);
        assert_eq!(persisted.downloaded, 14);
        assert_eq!(persisted.uploaded, 9);
        assert_eq!(persisted.left, 0);
        assert_eq!(persisted.status, FileDownloadStatus::Completed);

        let sidecar: FileItem = serde_json::from_slice(
            &tokio::fs::read(directory.path().join("pieces.bin.rbittorrent"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(sidecar, *persisted);
    }

    #[tokio::test]
    async fn removing_task_from_stale_manager_preserves_newer_manifest_entries() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut stale_manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current_manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut first = single_file_item(directory.path(), "first.bin", 5, vec![sha1(b"hello")], 5);
        first.id = "first".to_string();
        let mut second =
            single_file_item(directory.path(), "second.bin", 5, vec![sha1(b"world")], 5);
        second.id = "second".to_string();

        stale_manager.files.insert(first.id.clone(), first.clone());
        stale_manager.save_file_state(&first).await.unwrap();
        current_manager.save_file_state(&second).await.unwrap();
        stale_manager.remove_file("first").await.unwrap();

        let persisted: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(data_path).await.unwrap()).unwrap();
        assert_eq!(persisted.len(), 1);
        assert_eq!(persisted["second"], second);
    }

    #[tokio::test]
    async fn file_manager_rejects_corrupt_metadata_on_save_and_load() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = sha1(b"expected");

        assert_eq!(
            manager
                .save_metadata(info_hash, b"corrupt")
                .await
                .unwrap_err()
                .to_string(),
            "cached metadata does not match the expected info hash"
        );

        let path = manager.metadata_path(info_hash);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(path, b"corrupt").await.unwrap();
        assert_eq!(
            manager
                .load_metadata(info_hash)
                .await
                .unwrap_err()
                .to_string(),
            "cached metadata does not match the expected info hash"
        );
    }

    #[test]
    fn handshake_timestamps_do_not_promote_download_candidates() {
        let peers = [1, 2].map(|port| CachedPeer {
            peer: PeerInfo {
                ip: "127.0.0.1".into(),
                port,
                peer_id: None,
            },
            source: PeerSource::SuccessfulConnection,
            last_successful_at: Some(u64::from(port)),
            last_verified_at: None,
        });
        let normalized = CacheStore::normalize_cached_peers(peers.into()).unwrap();
        assert_eq!(normalized[0].peer.port, 1);
    }

    #[tokio::test]
    async fn verified_peer_cache_merges_evidence_and_reads_legacy_handshakes() {
        let directory = tempfile::tempdir().unwrap();
        let manager =
            RuntimeDataManager::new(directory.path().join("files.json").to_string_lossy().into());
        let hash = [3; 20];
        let peer = |port| PeerInfo {
            ip: "127.0.0.1".into(),
            port,
            peer_id: None,
        };
        let legacy: CachedPeer = serde_json::from_str(r#"{"peer":{"ip":"127.0.0.1","port":1,"peer_id":null},"source":"successful_connection","last_successful_at":1000}"#).unwrap();
        assert_eq!(legacy.last_verified_at, None);
        manager.save_peers(hash, &[legacy]).await.unwrap();
        manager
            .record_verified_peer(hash, peer(2), 10)
            .await
            .unwrap();
        manager
            .record_successful_peer(hash, peer(2), 2000)
            .await
            .unwrap();
        manager
            .record_verified_peer(hash, peer(2), 5)
            .await
            .unwrap();
        let peers = manager.load_peers(hash).await.unwrap();
        assert_eq!(peers[0].peer.port, 2);
        assert_eq!(peers[0].last_verified_at, Some(10));
        assert_eq!(peers[0].last_successful_at, Some(2000));
        assert_eq!(peers[1].last_verified_at, None);
    }

    #[tokio::test]
    async fn peer_cache_prioritizes_verified_supply_below_capacity_stably() {
        let cached = [None, Some(10), Some(20), Some(20), None]
            .into_iter()
            .enumerate()
            .map(|(index, last_successful_at)| CachedPeer {
                peer: PeerInfo {
                    ip: "127.0.0.1".into(),
                    port: index as u16 + 1,
                    peer_id: None,
                },
                source: PeerSource::Dht,
                last_successful_at: None,
                last_verified_at: last_successful_at,
            })
            .collect();
        let normalized = CacheStore::normalize_cached_peers(cached).unwrap();
        assert_eq!(
            normalized
                .iter()
                .map(|entry| entry.peer.port)
                .collect::<Vec<_>>(),
            vec![3, 4, 2, 1, 5]
        );
        let now = tokio::time::Instant::now();
        let directory = tempfile::tempdir().unwrap();
        let mut pool = crate::peer::durable_candidates::DurableCandidates::open(
            directory.path().join("queue.sqlite"),
            false,
            5,
        )
        .await
        .unwrap();
        pool.insert_batch(
            normalized
                .into_iter()
                .map(|e| (e.peer, false, false))
                .collect(),
            now,
        )
        .await
        .unwrap();
        let mut leases = Vec::new();
        for expected in [3, 4, 2, 1, 5] {
            let (peer, lease) = pool.take_ready(now).await.unwrap().unwrap();
            assert_eq!(peer.port, expected);
            leases.push(lease);
        }
        assert!(pool.take_ready(now).await.unwrap().is_none());
    }

    #[test]
    fn peer_cache_bounds_unique_endpoints_and_keeps_recent_success() {
        let mut peers = (1..=5000)
            .map(|port| CachedPeer {
                peer: PeerInfo {
                    ip: "127.0.0.1".into(),
                    port,
                    peer_id: None,
                },
                source: PeerSource::Dht,
                last_successful_at: None,
                last_verified_at: None,
            })
            .collect::<Vec<_>>();
        peers.push(CachedPeer {
            peer: PeerInfo {
                ip: "127.0.0.1".into(),
                port: 1,
                peer_id: Some([1; 20]),
            },
            source: PeerSource::SuccessfulConnection,
            last_successful_at: Some(99),
            last_verified_at: Some(99),
        });
        let normalized = CacheStore::normalize_cached_peers(peers).unwrap();
        assert_eq!(normalized.len(), 4096);
        assert!(
            normalized
                .iter()
                .any(|p| p.peer.port == 1 && p.last_successful_at == Some(99))
        );
    }

    #[tokio::test]
    async fn file_manager_loads_and_deduplicates_cached_peers() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [7; 20];
        let path = manager.peers_path(info_hash);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        let peers = vec![
            CachedPeer {
                peer: PeerInfo {
                    peer_id: None,
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::Tracker,
                last_successful_at: Some(10),
                last_verified_at: None,
            },
            CachedPeer {
                peer: PeerInfo {
                    peer_id: Some([3; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::SuccessfulConnection,
                last_successful_at: Some(20),
                last_verified_at: None,
            },
            CachedPeer {
                peer: PeerInfo {
                    peer_id: None,
                    ip: "::1".to_string(),
                    port: 6882,
                },
                source: PeerSource::Explicit,
                last_successful_at: None,
                last_verified_at: None,
            },
        ];
        tokio::fs::write(&path, serde_json::to_vec(&peers).unwrap())
            .await
            .unwrap();

        assert_eq!(
            manager.load_peers(info_hash).await.unwrap(),
            vec![
                CachedPeer {
                    peer: PeerInfo {
                        peer_id: Some([3; 20]),
                        ip: "127.0.0.1".to_string(),
                        port: 6881,
                    },
                    source: PeerSource::Tracker,
                    last_successful_at: Some(20),
                    last_verified_at: None,
                },
                peers[2].clone(),
            ]
        );
    }

    #[tokio::test]
    async fn file_manager_rejects_invalid_cached_peer_address() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [8; 20];
        let path = manager.peers_path(info_hash);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        let invalid = vec![CachedPeer {
            peer: PeerInfo {
                peer_id: None,
                ip: "not-an-ip".to_string(),
                port: 6881,
            },
            source: PeerSource::Tracker,
            last_successful_at: None,
            last_verified_at: None,
        }];
        tokio::fs::write(path, serde_json::to_vec(&invalid).unwrap())
            .await
            .unwrap();

        assert_eq!(
            manager.load_peers(info_hash).await.unwrap_err().to_string(),
            "cached peer IP address is invalid"
        );
    }

    #[tokio::test]
    async fn file_manager_atomically_saves_normalized_peer_cache() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [9; 20];
        let peers = vec![
            CachedPeer {
                peer: PeerInfo {
                    peer_id: None,
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::Tracker,
                last_successful_at: None,
                last_verified_at: None,
            },
            CachedPeer {
                peer: PeerInfo {
                    peer_id: Some([4; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::SuccessfulConnection,
                last_successful_at: Some(30),
                last_verified_at: None,
            },
        ];

        let path = manager.save_peers(info_hash, &peers).await.unwrap();

        assert_eq!(path, manager.peers_path(info_hash));
        assert!(!path.with_extension("peers.tmp").exists());
        assert_eq!(
            manager.load_peers(info_hash).await.unwrap(),
            vec![CachedPeer {
                peer: PeerInfo {
                    peer_id: Some([4; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::Tracker,
                last_successful_at: Some(30),
                last_verified_at: None,
            }]
        );
    }

    #[tokio::test]
    async fn runtime_data_manager_and_standalone_dht_cache_share_storage() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("first/files.json");
        let mut manager = RuntimeDataManager::new(path.to_string_lossy().into_owned());
        let cache = DhtRoutingCache::new(&path);
        let ipv4 = [RoutingNodeSnapshot {
            id: [1; 20],
            address: "192.0.2.1:6881".parse().unwrap(),
        }];
        let ipv6 = [RoutingNodeSnapshot6 {
            id: [2; 20],
            address: "[2001:db8::1]:6881".parse().unwrap(),
        }];
        manager.save_dht_routing_snapshot(&ipv4).await.unwrap();
        assert_eq!(cache.load_dht_routing_snapshot().await.unwrap(), ipv4);
        cache.save_dht_routing_snapshot6(&ipv6).await.unwrap();
        assert_eq!(manager.load_dht_routing_snapshot6().await.unwrap(), ipv6);
        assert_eq!(manager.dht_routing_path(), cache.dht_routing_path());
        assert_eq!(manager.dht_routing6_path(), cache.dht_routing6_path());
        // The compatibility facade has a mutable path; delegates must not cache it.
        manager.data_path = directory
            .path()
            .join("second/files.json")
            .to_string_lossy()
            .into_owned();
        assert!(
            manager
                .load_dht_routing_snapshot()
                .await
                .unwrap()
                .is_empty()
        );
        manager.save_dht_routing_snapshot(&ipv4).await.unwrap();
        assert_eq!(
            manager.dht_routing_path(),
            directory.path().join("second/dht-routing.json")
        );
        assert_eq!(cache.load_dht_routing_snapshot().await.unwrap(), ipv4);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn runtime_data_manager_atomically_saves_dht_routing_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let snapshot = vec![
            RoutingNodeSnapshot {
                id: [2; 20],
                address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7002),
            },
            RoutingNodeSnapshot {
                id: [3; 20],
                address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7003),
            },
        ];

        let path = manager.save_dht_routing_snapshot(&snapshot).await.unwrap();

        assert_eq!(path, directory.path().join(".rbittorrent/dht-routing.json"));
        assert_eq!(
            serde_json::from_slice::<Vec<RoutingNodeSnapshot>>(
                &tokio::fs::read(&path).await.unwrap()
            )
            .unwrap(),
            snapshot
        );
        assert_eq!(manager.load_dht_routing_snapshot().await.unwrap(), snapshot);
        assert!(!path.with_extension("routing.tmp").exists());
    }

    #[tokio::test]
    async fn missing_dht_routing_snapshot_loads_as_empty() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());

        assert!(
            manager
                .load_dht_routing_snapshot()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn ipv6_routing_snapshot_uses_separate_atomic_file_and_validates_duplicates() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let address = |port| std::net::SocketAddrV6::new(std::net::Ipv6Addr::LOCALHOST, port, 0, 0);
        let snapshot = vec![
            RoutingNodeSnapshot6 {
                id: [3; 20],
                address: address(7003),
            },
            RoutingNodeSnapshot6 {
                id: [2; 20],
                address: address(7002),
            },
        ];

        let path = manager.save_dht_routing_snapshot6(&snapshot).await.unwrap();

        assert_eq!(
            path,
            directory.path().join(".rbittorrent/dht-routing6.json")
        );
        assert_eq!(
            manager.load_dht_routing_snapshot6().await.unwrap(),
            vec![snapshot[1], snapshot[0]]
        );
        assert!(!path.with_extension("routing.tmp").exists());
        assert!(
            manager
                .load_dht_routing_snapshot()
                .await
                .unwrap()
                .is_empty()
        );

        let duplicate = [
            RoutingNodeSnapshot6 {
                id: [2; 20],
                address: address(7002),
            },
            RoutingNodeSnapshot6 {
                id: [2; 20],
                address: address(7003),
            },
        ];
        assert_eq!(
            manager
                .save_dht_routing_snapshot6(&duplicate)
                .await
                .unwrap_err()
                .to_string(),
            "IPv6 DHT routing snapshot contains duplicate node ID"
        );
    }

    #[tokio::test]
    async fn missing_ipv6_routing_snapshot_loads_as_empty() {
        let directory = tempfile::tempdir().unwrap();
        let manager = RuntimeDataManager::new(
            directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );

        assert!(
            manager
                .load_dht_routing_snapshot6()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn dht_routing_snapshot_rejects_duplicate_node_ids() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let invalid = vec![
            RoutingNodeSnapshot {
                id: [2; 20],
                address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7002),
            },
            RoutingNodeSnapshot {
                id: [2; 20],
                address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7003),
            },
        ];
        let path = manager.dht_routing_path();
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&path, serde_json::to_vec(&invalid).unwrap())
            .await
            .unwrap();

        assert_eq!(
            manager
                .load_dht_routing_snapshot()
                .await
                .unwrap_err()
                .to_string(),
            "DHT routing snapshot contains duplicate node ID"
        );
    }

    #[tokio::test]
    async fn file_manager_does_not_replace_peer_cache_with_invalid_data() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [10; 20];
        let valid = vec![CachedPeer {
            peer: PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".to_string(),
                port: 6881,
            },
            source: PeerSource::Tracker,
            last_successful_at: None,
            last_verified_at: None,
        }];
        manager.save_peers(info_hash, &valid).await.unwrap();
        let invalid = vec![CachedPeer {
            peer: PeerInfo {
                peer_id: None,
                ip: "invalid".to_string(),
                port: 6881,
            },
            source: PeerSource::Tracker,
            last_successful_at: None,
            last_verified_at: None,
        }];

        assert_eq!(
            manager
                .save_peers(info_hash, &invalid)
                .await
                .unwrap_err()
                .to_string(),
            "cached peer IP address is invalid"
        );
        assert_eq!(manager.load_peers(info_hash).await.unwrap(), valid);
    }

    #[tokio::test]
    async fn peer_cache_write_locks_isolate_unrelated_torrents() {
        let first = peer_cache_write_lock([211; 20]);
        let guard = first.lock().await;
        let same = peer_cache_write_lock([211; 20]);
        assert!(same.try_lock().is_err());
        let other = peer_cache_write_lock([212; 20]);
        assert!(other.try_lock().is_ok());
        drop(guard);
        assert!(same.try_lock().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn successful_peer_save_times_out_internally_while_waiting_for_lock() {
        let directory = tempfile::tempdir().unwrap();
        let manager = RuntimeDataManager::new(
            directory
                .path()
                .join("files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let _guard = peer_cache_write_lock([11; 20]).lock_owned().await;
        let started = tokio::time::Instant::now();
        let error = manager
            .record_successful_peer(
                [11; 20],
                PeerInfo {
                    peer_id: None,
                    ip: "127.0.0.1".into(),
                    port: 6881,
                },
                30,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(1));
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn file_manager_records_successful_peer_id_and_latest_time() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [11; 20];
        manager
            .save_peers(
                info_hash,
                &[CachedPeer {
                    peer: PeerInfo {
                        peer_id: None,
                        ip: "127.0.0.1".to_string(),
                        port: 6881,
                    },
                    source: PeerSource::Tracker,
                    last_successful_at: Some(10),
                    last_verified_at: None,
                }],
            )
            .await
            .unwrap();

        manager
            .record_successful_peer(
                info_hash,
                PeerInfo {
                    peer_id: Some([5; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                20,
            )
            .await
            .unwrap();
        manager
            .record_successful_peer(
                info_hash,
                PeerInfo {
                    peer_id: Some([5; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                15,
            )
            .await
            .unwrap();

        assert_eq!(
            manager.load_peers(info_hash).await.unwrap(),
            vec![CachedPeer {
                peer: PeerInfo {
                    peer_id: Some([5; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::Tracker,
                last_successful_at: Some(20),
                last_verified_at: None,
            }]
        );
    }

    #[tokio::test]
    async fn file_manager_records_previously_unknown_successful_peer() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [12; 20];
        let peer = PeerInfo {
            peer_id: Some([6; 20]),
            ip: "::1".to_string(),
            port: 6882,
        };

        manager
            .record_successful_peer(info_hash, peer.clone(), 30)
            .await
            .unwrap();

        assert_eq!(
            manager.load_peers(info_hash).await.unwrap(),
            vec![CachedPeer {
                peer,
                source: PeerSource::SuccessfulConnection,
                last_successful_at: Some(30),
                last_verified_at: None,
            }]
        );
    }

    #[tokio::test]
    async fn concurrent_successful_peer_updates_do_not_overwrite_each_other() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = std::sync::Arc::new(RuntimeDataManager::new(
            data_path.to_string_lossy().into_owned(),
        ));

        for iteration in 0_u8..32 {
            let info_hash = [iteration.saturating_add(100); 20];
            let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(3));
            let mut updates = Vec::new();
            for offset in 0_u16..2 {
                let manager = std::sync::Arc::clone(&manager);
                let barrier = std::sync::Arc::clone(&barrier);
                updates.push(tokio::spawn(async move {
                    barrier.wait().await;
                    manager
                        .record_successful_peer(
                            info_hash,
                            PeerInfo {
                                peer_id: Some([offset as u8; 20]),
                                ip: "127.0.0.1".to_owned(),
                                port: 6881 + offset,
                            },
                            u64::from(offset) + 1,
                        )
                        .await
                        .unwrap();
                }));
            }
            barrier.wait().await;
            for update in updates {
                update.await.unwrap();
            }

            let peers = manager.load_peers(info_hash).await.unwrap();
            assert_eq!(
                peers
                    .iter()
                    .map(|cached| cached.peer.port)
                    .collect::<HashSet<_>>(),
                HashSet::from([6881, 6882]),
                "concurrent peer cache update was lost in iteration {iteration}"
            );
        }
    }

    pub(super) fn single_file_item(
        dir_path: &Path,
        name: &str,
        piece_length: i64,
        pieces: Vec<[u8; 20]>,
        total_length: u64,
    ) -> FileItem {
        FileItem {
            id: "test".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: name.to_string(),
                    piece_length,
                    pieces,
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(total_length)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(dir_path.to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: total_length,
            downloaded: 0,
            uploaded: 0,
            left: total_length,
            selected_pieces: vec![true; total_length.div_ceil(piece_length as u64) as usize],
            finished_pieces: vec![false; total_length.div_ceil(piece_length as u64) as usize],
            verified_pieces: vec![false; total_length.div_ceil(piece_length as u64) as usize],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        }
    }

    pub(super) fn single_v2_metainfo(path: &[&str], piece: &[u8]) -> MetainfoV2 {
        MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: path
                        .iter()
                        .map(|component| (*component).to_owned())
                        .collect(),
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        }
    }

    fn multi_file_item(
        dir_path: &Path,
        name: &str,
        piece_length: i64,
        pieces: Vec<[u8; 20]>,
        files: Vec<(&str, u64)>,
    ) -> FileItem {
        let total_size = files.iter().map(|(_, length)| *length).sum();
        let piece_count = pieces.len();
        FileItem {
            id: "test".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: name.to_string(),
                    piece_length,
                    pieces,
                    file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                        files: files
                            .into_iter()
                            .map(|(path, length)| MetainfoDirectoryFileInfo {
                                length,
                                path: vec![path.to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            })
                            .collect(),
                    }),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(dir_path.to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size,
            downloaded: 0,
            uploaded: 0,
            left: total_size,
            selected_pieces: vec![true; piece_count],
            finished_pieces: vec![false; piece_count],
            verified_pieces: vec![false; piece_count],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        }
    }

    #[tokio::test]
    async fn verified_write_rejects_corruption_before_touching_disk() {
        let temp_dir = tempfile::tempdir().unwrap();
        let expected_hash = [
            0xaa, 0xf4, 0xc6, 0x1d, 0xdc, 0xc5, 0xe8, 0xa2, 0xda, 0xbe, 0xde, 0x0f, 0x3b, 0x48,
            0x2c, 0xd9, 0xae, 0xa9, 0x43, 0x4d,
        ];
        let mut file = FileItem {
            id: "test".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "piece.bin".to_string(),
                    piece_length: 5,
                    pieces: vec![expected_hash],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 5,
            downloaded: 0,
            uploaded: 0,
            left: 5,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let output_path = temp_dir.path().join("piece.bin");

        let result = FileManager::verify_and_write_piece(&mut file, 0, b"jello").await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "piece hash does not match metainfo"
        );
        assert!(!output_path.exists());

        FileManager::verify_and_write_piece(&mut file, 0, b"hello")
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(output_path).await.unwrap(), b"hello");
        assert_eq!(file.finished_pieces, vec![true]);
        assert_eq!(file.verified_pieces, vec![true]);
        assert_eq!(file.downloaded, 5);
        assert_eq!(file.left, 0);
        assert_eq!(file.status, FileDownloadStatus::Completed);

        let duplicate = FileManager::verify_and_write_piece(&mut file, 0, b"hello").await;
        assert_eq!(
            duplicate.unwrap_err().to_string(),
            "piece is already completed"
        );
        assert_eq!(file.downloaded, 5);
        assert_eq!(file.left, 0);
    }

    #[tokio::test]
    async fn verified_write_rejects_an_unselected_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = single_file_item(
            temp_dir.path(),
            "unselected.bin",
            5,
            vec![sha1(b"hello")],
            5,
        );
        file.selected_pieces = vec![false];
        file.refresh_selection_progress();

        assert_eq!(
            FileManager::verify_and_write_piece(&mut file, 0, b"hello")
                .await
                .unwrap_err()
                .to_string(),
            "piece is not selected for download"
        );
        assert_eq!(file.left, 0);
        assert_eq!(file.status, FileDownloadStatus::Completed);
        assert!(!temp_dir.path().join("unselected.bin").exists());
    }

    #[tokio::test]
    async fn single_file_pieces_write_and_read_at_piece_offsets() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = single_file_item(
            temp_dir.path(),
            "multi-piece.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );

        FileManager::verify_and_write_piece(&mut file, 1, b"xyz")
            .await
            .unwrap();
        FileManager::verify_and_write_piece(&mut file, 0, b"hello")
            .await
            .unwrap();

        assert_eq!(
            tokio::fs::read(temp_dir.path().join("multi-piece.bin"))
                .await
                .unwrap(),
            b"helloxyz"
        );
        assert_eq!(
            FileManager::read_piece_from_file(&file, 0).await.unwrap(),
            b"hello"
        );
        assert_eq!(
            FileManager::read_piece_from_file(&file, 1).await.unwrap(),
            b"xyz"
        );
    }

    #[tokio::test]
    async fn single_file_high_piece_write_preserves_unwritten_prefix() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece_length = 4096_u64;
        let piece_index = 2048_usize;
        let piece_offset = piece_length * piece_index as u64;
        let mut hashes = vec![[0; 20]; piece_index + 1];
        hashes[piece_index] = sha1(b"x");
        let mut file = single_file_item(
            temp_dir.path(),
            "sparse.bin",
            piece_length as i64,
            hashes,
            piece_offset + 1,
        );

        FileManager::verify_and_write_piece(&mut file, piece_index as u64, b"x")
            .await
            .unwrap();

        let path = temp_dir.path().join("sparse.bin");
        let metadata = std::fs::metadata(&path).unwrap();
        assert_eq!(metadata.len(), piece_offset + 1);
        let mut persisted = tokio::fs::File::open(path).await.unwrap();
        let mut prefix = [1_u8; 16];
        persisted.read_exact(&mut prefix).await.unwrap();
        assert_eq!(prefix, [0; 16]);
        persisted.seek(SeekFrom::Start(piece_offset)).await.unwrap();
        let mut last = [0_u8; 1];
        persisted.read_exact(&mut last).await.unwrap();
        assert_eq!(last, *b"x");
    }

    #[tokio::test]
    async fn multi_file_high_piece_write_does_not_materialize_earlier_files() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece_length = 4096_u64;
        let piece_index = 2048_usize;
        let earlier_length = piece_length * piece_index as u64;
        let mut hashes = vec![[0; 20]; piece_index + 1];
        hashes[piece_index] = sha1(b"x");
        let mut file = multi_file_item(
            temp_dir.path(),
            "sparse-bundle",
            piece_length as i64,
            hashes,
            vec![("earlier.bin", earlier_length), ("last.bin", 1)],
        );

        FileManager::verify_and_write_piece(&mut file, piece_index as u64, b"x")
            .await
            .unwrap();

        let root = temp_dir.path().join("sparse-bundle");
        assert!(!root.join("earlier.bin").exists());
        assert_eq!(tokio::fs::read(root.join("last.bin")).await.unwrap(), b"x");
    }

    #[tokio::test]
    async fn multi_file_piece_writes_across_file_boundary_and_reads_back() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = FileItem {
            id: "multi-file".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "bundle".to_string(),
                    piece_length: 5,
                    pieces: vec![sha1(b"abcde"), sha1(b"fgh")],
                    file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                        files: vec![
                            MetainfoDirectoryFileInfo {
                                length: 3,
                                path: vec!["a.bin".to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            },
                            MetainfoDirectoryFileInfo {
                                length: 5,
                                path: vec!["b.bin".to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            },
                        ],
                    }),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 8,
            downloaded: 0,
            uploaded: 0,
            left: 8,
            selected_pieces: vec![true; 2],
            finished_pieces: vec![false; 2],
            verified_pieces: vec![false; 2],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };

        FileManager::verify_and_write_piece(&mut file, 0, b"abcde")
            .await
            .unwrap();
        FileManager::verify_and_write_piece(&mut file, 1, b"fgh")
            .await
            .unwrap();

        assert_eq!(
            tokio::fs::read(temp_dir.path().join("bundle/a.bin"))
                .await
                .unwrap(),
            b"abc"
        );
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("bundle/b.bin"))
                .await
                .unwrap(),
            b"defgh"
        );
        assert_eq!(
            FileManager::read_piece_from_file(&file, 0).await.unwrap(),
            b"abcde"
        );
        assert_eq!(
            FileManager::read_piece_from_file(&file, 1).await.unwrap(),
            b"fgh"
        );
    }

    #[tokio::test]
    async fn bep47_padding_bytes_remain_in_piece_space_without_creating_a_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let padding_attributes = crate::metainfo::MetainfoFileAttributes {
            padding: true,
            ..Default::default()
        };
        let mut file = FileItem {
            id: "padding-file".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "bundle".to_string(),
                    piece_length: 5,
                    pieces: vec![sha1(b"abc\0\0"), sha1(b"def")],
                    file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                        files: vec![
                            MetainfoDirectoryFileInfo {
                                length: 3,
                                path: vec!["a.bin".to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            },
                            MetainfoDirectoryFileInfo {
                                length: 2,
                                path: vec![".pad".to_string(), "2".to_string()],
                                attributes: padding_attributes,
                                sha1: None,
                                symlink_path: None,
                            },
                            MetainfoDirectoryFileInfo {
                                length: 3,
                                path: vec!["b.bin".to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            },
                        ],
                    }),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 8,
            downloaded: 0,
            uploaded: 0,
            left: 8,
            selected_pieces: vec![true; 2],
            finished_pieces: vec![false; 2],
            verified_pieces: vec![false; 2],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };

        FileManager::verify_and_write_piece(&mut file, 0, b"abc\0\0")
            .await
            .unwrap();
        FileManager::verify_and_write_piece(&mut file, 1, b"def")
            .await
            .unwrap();

        assert_eq!(
            tokio::fs::read(temp_dir.path().join("bundle/a.bin"))
                .await
                .unwrap(),
            b"abc"
        );
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("bundle/b.bin"))
                .await
                .unwrap(),
            b"def"
        );
        assert!(!temp_dir.path().join("bundle/.pad/2").exists());
        assert_eq!(
            FileManager::read_piece_from_file(&file, 0).await.unwrap(),
            b"abc\0\0"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bep47_completed_torrent_materializes_root_relative_symlink() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = bep47_symlink_file_item(temp_dir.path());

        FileManager::verify_and_write_piece(&mut file, 0, b"x")
            .await
            .unwrap();

        let link = temp_dir.path().join("bundle/nested/link");
        assert_eq!(
            tokio::fs::read_link(&link).await.unwrap(),
            Path::new("../target.bin")
        );
        assert_eq!(tokio::fs::read(&link).await.unwrap(), b"x");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bep47_symlink_materialization_never_replaces_an_existing_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = bep47_symlink_file_item(temp_dir.path());
        let link = temp_dir.path().join("bundle/nested/link");
        tokio::fs::create_dir_all(link.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&link, b"keep").await.unwrap();

        let error = FileManager::verify_and_write_piece(&mut file, 0, b"x")
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "refusing to replace an existing symlink path"
        );
        assert_eq!(tokio::fs::read(&link).await.unwrap(), b"keep");
        assert_eq!(file.verified_pieces, vec![false]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bep47_completed_torrent_adds_execute_bits_without_replacing_other_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("script.sh");
        tokio::fs::write(&path, b"?").await.unwrap();
        tokio::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640))
            .await
            .unwrap();
        let mut file = single_file_item(temp_dir.path(), "script.sh", 1, vec![sha1(b"x")], 1);
        let MetainfoFile::File(info) = &mut file.metainfo.info.file_info else {
            panic!("expected single-file metainfo")
        };
        info.attributes.executable = true;

        FileManager::verify_and_write_piece(&mut file, 0, b"x")
            .await
            .unwrap();

        let mode = tokio::fs::metadata(path)
            .await
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o751);
    }

    #[tokio::test]
    async fn reading_truncated_piece_returns_unexpected_eof() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = single_file_item(temp_dir.path(), "truncated.bin", 5, vec![sha1(b"hello")], 5);
        tokio::fs::write(temp_dir.path().join("truncated.bin"), b"hel")
            .await
            .unwrap();

        let error = FileManager::read_piece_from_file(&file, 0)
            .await
            .unwrap_err();

        let io_error = error.downcast_ref::<std::io::Error>().unwrap();
        assert_eq!(io_error.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn v2_piece_is_verified_before_writing_to_its_own_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let first = b"first";
        let second = b"second";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display name".to_owned(),
                piece_length: 16 * 1024,
                files: vec![
                    MetainfoV2File {
                        path: vec!["a.bin".to_owned()],
                        length: first.len() as u64,
                        pieces_root: calculate_v2_file_root(first),
                    },
                    MetainfoV2File {
                        path: vec!["nested".to_owned(), "b.bin".to_owned()],
                        length: second.len() as u64,
                        pieces_root: calculate_v2_file_root(second),
                    },
                ],
            },
            piece_layers: Default::default(),
        };

        FileManager::verify_and_write_v2_piece(&metainfo, temp_dir.path(), 1, second)
            .await
            .unwrap();
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("nested/b.bin"))
                .await
                .unwrap(),
            second
        );

        let error = FileManager::verify_and_write_v2_piece(&metainfo, temp_dir.path(), 0, b"bad!!")
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "piece hash does not match metainfo");
        assert!(!temp_dir.path().join("a.bin").exists());
    }

    #[tokio::test]
    async fn v2_resume_scan_only_marks_existing_valid_pieces() {
        let temp_dir = tempfile::tempdir().unwrap();
        let valid = b"valid";
        let missing = b"missing";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display name".to_owned(),
                piece_length: 16 * 1024,
                files: vec![
                    MetainfoV2File {
                        path: vec!["valid.bin".to_owned()],
                        length: valid.len() as u64,
                        pieces_root: calculate_v2_file_root(valid),
                    },
                    MetainfoV2File {
                        path: vec!["missing.bin".to_owned()],
                        length: missing.len() as u64,
                        pieces_root: calculate_v2_file_root(missing),
                    },
                ],
            },
            piece_layers: Default::default(),
        };
        tokio::fs::write(temp_dir.path().join("valid.bin"), valid)
            .await
            .unwrap();

        assert_eq!(
            FileManager::verify_existing_v2_pieces(&metainfo, temp_dir.path())
                .await
                .unwrap(),
            vec![true, false]
        );

        tokio::fs::write(temp_dir.path().join("valid.bin"), b"bad!!")
            .await
            .unwrap();
        assert_eq!(
            FileManager::verify_existing_v2_pieces(&metainfo, temp_dir.path())
                .await
                .unwrap(),
            vec![false, false]
        );
    }

    #[tokio::test]
    async fn v2_file_manager_updates_progress_only_after_verified_write() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"verified v2";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut manager = V2FileManager::new(
            V2FileItem::new(metainfo, [0x44; 32], temp_dir.path().to_path_buf()).unwrap(),
        );

        let error = manager
            .verify_and_write_piece(0, &vec![0; piece.len()])
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "piece hash does not match metainfo");
        assert_eq!(manager.downloaded, 0);
        assert_eq!(manager.left, piece.len() as u64);
        assert_eq!(manager.verified_pieces, vec![false]);

        manager.verify_and_write_piece(0, piece).await.unwrap();
        assert_eq!(manager.downloaded, piece.len() as u64);
        assert_eq!(manager.left, 0);
        assert_eq!(manager.verified_pieces, vec![true]);
        assert_eq!(manager.status, FileDownloadStatus::Completed);
    }

    #[tokio::test]
    async fn v2_file_manager_refuses_an_unmanaged_payload_with_a_wrong_hash() {
        let temp_dir = tempfile::tempdir().unwrap();
        let payload_path = temp_dir.path().join("file.bin");
        let unmanaged_payload = b"badbadbadbad";
        tokio::fs::write(&payload_path, unmanaged_payload)
            .await
            .unwrap();
        let expected_piece = b"torrent data";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: expected_piece.len() as u64,
                    pieces_root: calculate_v2_file_root(expected_piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut manager = V2FileManager::new(
            V2FileItem::new(metainfo, [0x48; 32], temp_dir.path().to_path_buf()).unwrap(),
        );
        let state_directory = temp_dir.path().join(".rbittorrent");
        manager.enable_persistence(&state_directory).await.unwrap();

        let error = manager.resume_from_disk().await.unwrap_err();

        assert_eq!(
            error.to_string(),
            "refusing to overwrite an unmanaged v2 payload"
        );
        assert_eq!(
            tokio::fs::read(&payload_path).await.unwrap(),
            unmanaged_payload
        );
        assert!(
            !state_directory
                .join(format!("{}.v2.json", hex::encode([0x48; 32])))
                .exists()
        );
    }

    #[tokio::test]
    async fn v2_file_manager_adopts_a_complete_verified_unmanaged_payload() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"torrent data";
        let payload_path = temp_dir.path().join("file.bin");
        let empty_path = temp_dir.path().join("empty.bin");
        tokio::fs::write(&payload_path, piece).await.unwrap();
        tokio::fs::write(&empty_path, b"").await.unwrap();
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![
                    MetainfoV2File {
                        path: vec!["file.bin".to_owned()],
                        length: piece.len() as u64,
                        pieces_root: calculate_v2_file_root(piece),
                    },
                    MetainfoV2File {
                        path: vec!["empty.bin".to_owned()],
                        length: 0,
                        pieces_root: None,
                    },
                ],
            },
            piece_layers: Default::default(),
        };
        let info_hash = [0x49; 32];
        let mut manager = V2FileManager::new(
            V2FileItem::new(metainfo, info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        let state_directory = temp_dir.path().join(".rbittorrent");
        manager.enable_persistence(&state_directory).await.unwrap();

        manager.resume_from_disk().await.unwrap();

        assert_eq!(manager.verified_pieces, vec![true]);
        assert_eq!(manager.downloaded, 0);
        assert_eq!(manager.left, 0);
        assert_eq!(manager.status, FileDownloadStatus::Completed);
        assert!(
            state_directory
                .join(format!("{}.v2.json", hex::encode(info_hash)))
                .exists()
        );
    }

    #[tokio::test]
    async fn v2_file_manager_refuses_an_incomplete_unmanaged_payload_with_a_missing_empty_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"torrent data";
        let payload_path = temp_dir.path().join("file.bin");
        tokio::fs::write(&payload_path, piece).await.unwrap();
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![
                    MetainfoV2File {
                        path: vec!["file.bin".to_owned()],
                        length: piece.len() as u64,
                        pieces_root: calculate_v2_file_root(piece),
                    },
                    MetainfoV2File {
                        path: vec!["missing-empty.bin".to_owned()],
                        length: 0,
                        pieces_root: None,
                    },
                ],
            },
            piece_layers: Default::default(),
        };
        let info_hash = [0x4a; 32];
        let mut manager = V2FileManager::new(
            V2FileItem::new(metainfo, info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        let state_directory = temp_dir.path().join(".rbittorrent");
        manager.enable_persistence(&state_directory).await.unwrap();

        let error = manager.resume_from_disk().await.unwrap_err();

        assert!(
            error
                .to_string()
                .contains("incomplete unmanaged v2 payload")
        );
        assert_eq!(tokio::fs::read(&payload_path).await.unwrap(), piece);
        assert!(
            !state_directory
                .join(format!("{}.v2.json", hex::encode(info_hash)))
                .exists()
        );
    }

    #[tokio::test]
    async fn v2_resume_state_allows_repairing_a_managed_payload() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"torrent data";
        let payload_path = temp_dir.path().join("file.bin");
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let info_hash = [0x4b; 32];
        let state_directory = temp_dir.path().join(".rbittorrent");
        let mut first = V2FileManager::new(
            V2FileItem::new(metainfo.clone(), info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        first.enable_persistence(&state_directory).await.unwrap();
        first.resume_from_disk().await.unwrap();
        tokio::fs::write(&payload_path, b"wrong bytes!")
            .await
            .unwrap();

        let mut restored = V2FileManager::new(
            V2FileItem::new(metainfo, info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        restored.enable_persistence(&state_directory).await.unwrap();
        restored.resume_from_disk().await.unwrap();
        restored.verify_and_write_piece(0, piece).await.unwrap();

        assert_eq!(tokio::fs::read(payload_path).await.unwrap(), piece);
        assert_eq!(restored.downloaded, piece.len() as u64);
        assert_eq!(restored.left, 0);
        assert_eq!(restored.status, FileDownloadStatus::Completed);
    }

    #[tokio::test]
    async fn v2_resume_rejects_a_managed_payload_with_trailing_bytes() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"torrent data";
        let info_hash = [0x71; 32];
        let metainfo = single_v2_metainfo(&["file.bin"], piece);
        let state_directory = temp_dir.path().join(".rbittorrent");
        let mut first = V2FileManager::new(
            V2FileItem::new(metainfo.clone(), info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        first.enable_persistence(&state_directory).await.unwrap();
        first.persist_state().await.unwrap();
        let payload = b"torrent data unexpected suffix";
        let payload_path = temp_dir.path().join("file.bin");
        tokio::fs::write(&payload_path, payload).await.unwrap();

        let mut restored = V2FileManager::new(
            V2FileItem::new(metainfo, info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        restored.enable_persistence(&state_directory).await.unwrap();
        let error = restored.resume_from_disk().await.unwrap_err();

        assert!(error.to_string().contains("exceeds expected length"));
        assert_eq!(tokio::fs::read(payload_path).await.unwrap(), payload);
    }

    #[tokio::test]
    async fn completed_v2_resume_materializes_a_missing_empty_regular_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"torrent data";
        let info_hash = [0x74; 32];
        let mut metainfo = single_v2_metainfo(&["file.bin"], piece);
        metainfo.info.files.push(MetainfoV2File {
            path: vec!["nested".to_owned(), "empty.bin".to_owned()],
            length: 0,
            pieces_root: None,
        });
        let state_directory = temp_dir.path().join(".rbittorrent");
        let mut first = V2FileManager::new(
            V2FileItem::new(metainfo.clone(), info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        first.enable_persistence(&state_directory).await.unwrap();
        first.resume_from_disk().await.unwrap();
        first.verify_and_write_piece(0, piece).await.unwrap();
        let empty_path = temp_dir.path().join("nested/empty.bin");
        tokio::fs::remove_file(&empty_path).await.unwrap();

        let mut restored = V2FileManager::new(
            V2FileItem::new(metainfo, info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        restored.enable_persistence(&state_directory).await.unwrap();
        restored.resume_from_disk().await.unwrap();

        let metadata = tokio::fs::symlink_metadata(empty_path).await.unwrap();
        assert!(metadata.is_file());
        assert_eq!(metadata.len(), 0);
        assert_eq!(restored.status, FileDownloadStatus::Completed);
        assert_eq!(restored.left, 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn v2_resume_refuses_managed_payload_leaf_and_parent_symlinks() {
        for parent_symlink in [false, true] {
            let temp_dir = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            let piece = b"torrent data";
            let info_hash = if parent_symlink {
                [0x72; 32]
            } else {
                [0x73; 32]
            };
            let path = if parent_symlink {
                vec!["nested", "file.bin"]
            } else {
                vec!["file.bin"]
            };
            let metainfo = single_v2_metainfo(&path, piece);
            let state_directory = temp_dir.path().join(".rbittorrent");
            let mut first = V2FileManager::new(
                V2FileItem::new(metainfo.clone(), info_hash, temp_dir.path().to_path_buf())
                    .unwrap(),
            );
            first.enable_persistence(&state_directory).await.unwrap();
            first.persist_state().await.unwrap();
            let outside_payload = outside.path().join("outside.bin");
            tokio::fs::write(&outside_payload, piece).await.unwrap();
            if parent_symlink {
                tokio::fs::symlink(outside.path(), temp_dir.path().join("nested"))
                    .await
                    .unwrap();
            } else {
                tokio::fs::symlink(&outside_payload, temp_dir.path().join("file.bin"))
                    .await
                    .unwrap();
            }

            let mut restored = V2FileManager::new(
                V2FileItem::new(metainfo, info_hash, temp_dir.path().to_path_buf()).unwrap(),
            );
            restored.enable_persistence(&state_directory).await.unwrap();
            let error = restored.resume_from_disk().await.unwrap_err();

            assert!(error.to_string().contains("v2 payload symlink"));
            assert_eq!(tokio::fs::read(outside_payload).await.unwrap(), piece);
        }
    }

    #[tokio::test]
    async fn v2_resume_state_is_atomic_and_disk_verification_remains_authoritative() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"persistent v2";
        let info_hash = [0x45; 32];
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let state_directory = temp_dir.path().join(".rbittorrent");
        let mut first = V2FileManager::new(
            V2FileItem::new(metainfo.clone(), info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        first.enable_persistence(&state_directory).await.unwrap();
        first.verify_and_write_piece(0, piece).await.unwrap();
        assert!(
            !state_directory
                .join(format!("{}.v2.json.tmp", hex::encode(info_hash)))
                .exists()
        );

        let mut restored = V2FileManager::new(
            V2FileItem::new(metainfo, info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        restored.enable_persistence(&state_directory).await.unwrap();
        restored.resume_from_disk().await.unwrap();

        assert_eq!(restored.downloaded, piece.len() as u64);
        assert_eq!(restored.verified_pieces, vec![true]);
        assert_eq!(restored.left, 0);
    }

    #[tokio::test]
    async fn completed_v2_checkpoint_does_not_regress_when_an_older_snapshot_writes_last() {
        let temp_dir = tempfile::tempdir().unwrap();
        let pieces = [b"first".as_slice(), b"second".as_slice()];
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: pieces
                    .iter()
                    .enumerate()
                    .map(|(index, piece)| MetainfoV2File {
                        path: vec![format!("{index}.bin")],
                        length: piece.len() as u64,
                        pieces_root: calculate_v2_file_root(piece),
                    })
                    .collect(),
            },
            piece_layers: Default::default(),
        };
        let state_directory = temp_dir.path().join(".rbittorrent");
        let mut manager = V2FileManager::new(
            V2FileItem::new(metainfo, [0x50; 32], temp_dir.path().to_path_buf()).unwrap(),
        );
        manager.enable_persistence(&state_directory).await.unwrap();
        manager.finished_pieces[0] = true;
        manager.verified_pieces[0] = true;
        manager.downloaded = 8;
        manager.uploaded = 2;
        manager.left = pieces[1].len() as u64;
        manager.status = FileDownloadStatus::Downloading;
        let older = manager.checkpoint_copy();
        manager.finished_pieces[1] = true;
        manager.verified_pieces[1] = true;
        manager.downloaded = 17;
        manager.uploaded = 6;
        manager.left = 0;
        manager.status = FileDownloadStatus::Completed;
        let newer = manager.checkpoint_copy();

        newer.persist_state().await.unwrap();
        older.persist_state().await.unwrap();

        let path = state_directory.join(format!("{}.v2.json", hex::encode([0x50; 32])));
        let persisted: V2ResumeState =
            serde_json::from_slice(&tokio::fs::read(path).await.unwrap()).unwrap();
        assert_eq!(persisted.finished_pieces, vec![true, true]);
        assert_eq!(persisted.verified_pieces, vec![true, true]);
        assert_eq!(persisted.downloaded, 17);
        assert_eq!(persisted.uploaded, 6);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn v2_resource_lock_exact_and_completed_share_identity_without_blocking_other_files() {
        let _serial = v2_checkpoint_lock::TEST_SERIAL.lock().await;
        let directory = tempfile::tempdir().unwrap();
        let state = directory.path().join("new-state");
        let mut manager = V2FileManager::new(
            V2FileItem::new(
                single_v2_metainfo(&["data.bin"], b"hello"),
                [0x81; 32],
                directory.path().to_path_buf(),
            )
            .unwrap(),
        );
        manager.enable_persistence(&state).await.unwrap();
        assert!(
            !state.exists(),
            "enable_persistence must retain its read-only setup behavior"
        );
        manager.finished_pieces[0] = true;
        manager.verified_pieces[0] = true;
        manager.left = 0;
        let snapshot = manager.checkpoint_copy();
        let held = v2_checkpoint_lock::acquire(manager.state_path.as_ref().unwrap())
            .await
            .unwrap();
        let mut exact = Box::pin(manager.persist_state_exact());
        let mut completed = Box::pin(snapshot.persist_completed_state());
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::select! {
                result = &mut exact => panic!("exact escaped resource lock: {result:?}"),
                result = &mut completed => panic!("completed escaped resource lock: {result:?}"),
                () = async {
                    while held.other_resource_owners() < 2 { tokio::task::yield_now().await; }
                } => (),
            }
        })
        .await
        .expect("both APIs must reach the same resource queue");
        let mut other = V2FileManager::new(
            V2FileItem::new(
                single_v2_metainfo(&["other.bin"], b"world"),
                [0x82; 32],
                directory.path().to_path_buf(),
            )
            .unwrap(),
        );
        other.enable_persistence(&state).await.unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            other.persist_completed_state(),
        )
        .await
        .expect("an independent checkpoint must not wait for this resource")
        .unwrap();
        assert!(other.state_path.as_ref().unwrap().exists());
        assert!(!manager.state_path.as_ref().unwrap().exists());
        // Cancel only the queued exact save; the surviving completion can commit.
        drop(exact);
        drop(held);
        completed.await.unwrap();
        let persisted: V2ResumeState = serde_json::from_slice(
            &tokio::fs::read(manager.state_path.as_ref().unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(persisted.verified_pieces, vec![true]);
        // Exact recovery still clears stale completion, rather than union merging it.
        manager.finished_pieces[0] = false;
        manager.verified_pieces[0] = false;
        manager.persist_state_exact().await.unwrap();
        let persisted: V2ResumeState = serde_json::from_slice(
            &tokio::fs::read(manager.state_path.as_ref().unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(persisted.verified_pieces, vec![false]);
    }

    #[tokio::test]
    async fn v2_resource_lock_preserves_custom_ids_and_recovers_from_resolution_and_write_errors() {
        let _serial = v2_checkpoint_lock::TEST_SERIAL.lock().await;
        use tracing::instrument::WithSubscriber;
        let directory = tempfile::tempdir().unwrap();
        let state = directory.path().join("blocked-state");
        let mut file = V2FileItem::new(
            single_v2_metainfo(&["data.bin"], b"hello"),
            [0x83; 32],
            directory.path().to_path_buf(),
        )
        .unwrap();
        file.id = "Custom-任意-ID".to_owned();
        let mut manager = V2FileManager::new(file);
        manager.enable_persistence(&state).await.unwrap();
        tokio::fs::write(&state, b"not a directory").await.unwrap();
        let (subscriber, events) = checkpoint_timing::capture::subscriber();
        assert!(
            manager
                .persist_completed_state()
                .with_subscriber(subscriber)
                .await
                .is_err()
        );
        {
            let rows = events.lock().unwrap();
            assert_eq!(rows.len(), 2);
            assert!(
                rows.iter()
                    .all(|row| row["completed"] == "true" && row["success"] == "false")
            );
        }
        tokio::fs::remove_file(&state).await.unwrap();
        // Force an existing checkpoint read failure, then prove the guard is released.
        tokio::fs::create_dir_all(manager.state_path.as_ref().unwrap())
            .await
            .unwrap();
        assert!(manager.persist_completed_state().await.is_err());
        tokio::fs::remove_dir(manager.state_path.as_ref().unwrap())
            .await
            .unwrap();
        manager.persist_completed_state().await.unwrap();
        assert!(state.join("Custom-任意-ID.v2.json").exists());
        let persisted: V2ResumeState = serde_json::from_slice(
            &tokio::fs::read(manager.state_path.as_ref().unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(persisted.info_hash, [0x83; 32]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn v2_resource_lock_preserves_write_only_directory_checkpoint_access() {
        use std::os::unix::fs::PermissionsExt;
        let _serial = v2_checkpoint_lock::TEST_SERIAL.lock().await;
        let directory = tempfile::tempdir().unwrap();
        let state = directory.path().join("state");
        let mut manager = V2FileManager::new(
            V2FileItem::new(
                single_v2_metainfo(&["data.bin"], b"hello"),
                [0x84; 32],
                directory.path().to_path_buf(),
            )
            .unwrap(),
        );
        manager.enable_persistence(&state).await.unwrap();
        manager.persist_state_exact().await.unwrap();
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o300)).unwrap();
        // Restore permissions even if an assertion unwinds, so TempDir can clean up.
        struct RestorePermissions(std::path::PathBuf);
        impl Drop for RestorePermissions {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
            }
        }
        let restore = RestorePermissions(state.clone());
        let read_denied = std::fs::File::open(&state)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::PermissionDenied);
        let held = v2_checkpoint_lock::acquire(manager.state_path.as_ref().unwrap())
            .await
            .unwrap();
        // Root/privileged test environments may still open the directory.
        assert_eq!(held.scope, if read_denied { "global" } else { "resource" });
        drop(held);
        manager.finished_pieces[0] = true;
        manager.verified_pieces[0] = true;
        manager.persist_completed_state().await.unwrap();
        let persisted: V2ResumeState = serde_json::from_slice(
            &tokio::fs::read(manager.state_path.as_ref().unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(persisted.verified_pieces, vec![true]);
        manager.finished_pieces[0] = false;
        manager.verified_pieces[0] = false;
        manager.persist_state_exact().await.unwrap();
        let persisted: V2ResumeState = serde_json::from_slice(
            &tokio::fs::read(manager.state_path.as_ref().unwrap())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(persisted.verified_pieces, vec![false]);
        drop(restore);
    }

    #[tokio::test]
    async fn v2_resume_state_rejects_a_different_full_info_hash() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"identity";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let state_directory = temp_dir.path().join(".rbittorrent");
        tokio::fs::create_dir_all(&state_directory).await.unwrap();
        let expected_hash = [0x46; 32];
        let path = state_directory.join(format!("{}.v2.json", hex::encode(expected_hash)));
        let invalid = V2ResumeState {
            info_hash: [0x47; 32],
            total_size: piece.len() as u64,
            downloaded: 0,
            uploaded: 0,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
        };
        tokio::fs::write(path, serde_json::to_vec(&invalid).unwrap())
            .await
            .unwrap();
        let mut manager = V2FileManager::new(
            V2FileItem::new(metainfo, expected_hash, temp_dir.path().to_path_buf()).unwrap(),
        );

        assert_eq!(
            manager
                .enable_persistence(&state_directory)
                .await
                .unwrap_err()
                .to_string(),
            "v2 resume state identity does not match metainfo"
        );
    }

    #[test]
    fn bep21_partial_seed_requires_a_complete_nonempty_subset() {
        assert!(is_partial_seed(0, &[true, false]));
        assert!(!is_partial_seed(1, &[true, false]));
        assert!(!is_partial_seed(0, &[true, true]));
        assert!(!is_partial_seed(0, &[false, false]));
        assert!(!is_partial_seed(0, &[]));
    }
}
