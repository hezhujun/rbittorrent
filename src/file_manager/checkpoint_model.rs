//! Durable checkpoint values and their runtime adapters.
//! Legacy speed fields remain persisted for compatibility. Runtime path caches,
//! payload reservations and file-manager lifecycle state never enter this model.
use super::{FileDownloadStatus, FileItem, Metainfo, V2FileItem};
use once_cell::sync::OnceCell;
use serde::{Deserialize, Serialize};

#[cfg(test)]
#[path = "checkpoint_model_tests.rs"]
mod tests;

// Declaration order is the legacy inline JSON field order.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct V1Checkpoint {
    pub(super) id: String,
    pub(super) metainfo: Metainfo,
    pub(super) metainfo_file_path: Option<String>,
    pub(super) dir_path: Option<String>,
    pub(super) status: FileDownloadStatus,
    pub(super) total_size: u64,
    pub(super) downloaded: u64,
    pub(super) uploaded: u64,
    pub(super) left: u64,
    #[serde(default)]
    pub(super) selected_pieces: Vec<bool>,
    pub(super) finished_pieces: Vec<bool>,
    pub(super) verified_pieces: Vec<bool>,
    pub(super) download_speed: u64,
    pub(super) upload_speed: u64,
}

// One borrowed persistence view supports both a live FileItem boundary adapter
// and an already captured snapshot, without cloning bitmaps during encoding.
#[derive(Serialize)]
pub(super) struct V1CheckpointRef<'a> {
    pub(super) id: &'a str,
    pub(super) metainfo: &'a Metainfo,
    pub(super) metainfo_file_path: &'a Option<String>,
    pub(super) dir_path: &'a Option<String>,
    pub(super) status: &'a FileDownloadStatus,
    pub(super) total_size: u64,
    pub(super) downloaded: u64,
    pub(super) uploaded: u64,
    pub(super) left: u64,
    pub(super) selected_pieces: &'a [bool],
    pub(super) finished_pieces: &'a [bool],
    pub(super) verified_pieces: &'a [bool],
    pub(super) download_speed: u64,
    pub(super) upload_speed: u64,
}

pub(super) trait CheckpointSource {
    fn checkpoint(&self) -> V1CheckpointRef<'_>;
}

impl CheckpointSource for FileItem {
    fn checkpoint(&self) -> V1CheckpointRef<'_> {
        V1CheckpointRef {
            id: &self.id,
            metainfo: &self.metainfo,
            metainfo_file_path: &self.metainfo_file_path,
            dir_path: &self.dir_path,
            status: &self.status,
            total_size: self.total_size,
            downloaded: self.downloaded,
            uploaded: self.uploaded,
            left: self.left,
            selected_pieces: &self.selected_pieces,
            finished_pieces: &self.finished_pieces,
            verified_pieces: &self.verified_pieces,
            download_speed: self.download_speed,
            upload_speed: self.upload_speed,
        }
    }
}

impl CheckpointSource for V1Checkpoint {
    fn checkpoint(&self) -> V1CheckpointRef<'_> {
        V1CheckpointRef {
            id: &self.id,
            metainfo: &self.metainfo,
            metainfo_file_path: &self.metainfo_file_path,
            dir_path: &self.dir_path,
            status: &self.status,
            total_size: self.total_size,
            downloaded: self.downloaded,
            uploaded: self.uploaded,
            left: self.left,
            selected_pieces: &self.selected_pieces,
            finished_pieces: &self.finished_pieces,
            verified_pieces: &self.verified_pieces,
            download_speed: self.download_speed,
            upload_speed: self.upload_speed,
        }
    }
}

impl From<&FileItem> for V1Checkpoint {
    fn from(file: &FileItem) -> Self {
        Self {
            id: file.id.clone(),
            metainfo: file.metainfo.clone(),
            metainfo_file_path: file.metainfo_file_path.clone(),
            dir_path: file.dir_path.clone(),
            status: file.status.clone(),
            total_size: file.total_size,
            downloaded: file.downloaded,
            uploaded: file.uploaded,
            left: file.left,
            selected_pieces: file.selected_pieces.clone(),
            finished_pieces: file.finished_pieces.clone(),
            verified_pieces: file.verified_pieces.clone(),
            download_speed: file.download_speed,
            upload_speed: file.upload_speed,
        }
    }
}

impl From<V1Checkpoint> for FileItem {
    fn from(checkpoint: V1Checkpoint) -> Self {
        Self {
            id: checkpoint.id,
            metainfo: checkpoint.metainfo,
            metainfo_file_path: checkpoint.metainfo_file_path,
            dir_path: checkpoint.dir_path,
            status: checkpoint.status,
            total_size: checkpoint.total_size,
            downloaded: checkpoint.downloaded,
            uploaded: checkpoint.uploaded,
            left: checkpoint.left,
            selected_pieces: checkpoint.selected_pieces,
            finished_pieces: checkpoint.finished_pieces,
            verified_pieces: checkpoint.verified_pieces,
            download_speed: checkpoint.download_speed,
            upload_speed: checkpoint.upload_speed,
            piece_to_files_map: OnceCell::new(),
        }
    }
}

impl V1CheckpointRef<'_> {
    fn piece_size(&self, piece_index: usize) -> u64 {
        let piece_length = self.metainfo.info.piece_length as u64;
        let piece_start = (piece_index as u64).saturating_mul(piece_length);
        self.total_size
            .saturating_sub(piece_start)
            .min(piece_length)
    }

    pub(super) fn selected_total_bytes(&self) -> u64 {
        self.selected_pieces
            .iter()
            .enumerate()
            .filter(|(_, selected)| **selected)
            .map(|(index, _)| self.piece_size(index))
            .sum()
    }

    pub(super) fn selected_verified_bytes(&self) -> u64 {
        self.selected_pieces
            .iter()
            .zip(self.verified_pieces)
            .enumerate()
            .filter(|(_, (selected, verified))| **selected && **verified)
            .map(|(index, _)| self.piece_size(index))
            .sum()
    }
}

impl V1Checkpoint {
    fn refresh_selection_progress(&mut self) {
        self.left = self
            .checkpoint()
            .selected_total_bytes()
            .saturating_sub(self.checkpoint().selected_verified_bytes());
        self.status = if self.left == 0 {
            FileDownloadStatus::Completed
        } else if self.status == FileDownloadStatus::Completed {
            FileDownloadStatus::Downloading
        } else {
            self.status.clone()
        };
    }
    pub(super) fn merge_completed(
        &mut self,
        persisted: &Self,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if self.id != persisted.id
            || self.metainfo.info != persisted.metainfo.info
            || self.dir_path != persisted.dir_path
            || self.total_size != persisted.total_size
        {
            return Err("persisted file identity does not match completed snapshot".into());
        }
        if self.selected_pieces != persisted.selected_pieces {
            return Err("persisted piece selection does not match completed snapshot".into());
        }
        self.validate_completed()?;
        persisted.validate_completed()?;
        for piece_index in 0..self.verified_pieces.len() {
            let completed =
                self.verified_pieces[piece_index] || persisted.verified_pieces[piece_index];
            self.finished_pieces[piece_index] = completed;
            self.verified_pieces[piece_index] = completed;
        }
        self.downloaded = self.downloaded.max(persisted.downloaded);
        self.uploaded = self.uploaded.max(persisted.uploaded);
        self.refresh_selection_progress();
        Ok(())
    }

    pub(super) fn validate_completed(&self) -> Result<(), Box<dyn std::error::Error>> {
        let piece_count = self.metainfo.info.pieces.len();
        if self.selected_pieces.len() != piece_count
            || self.finished_pieces.len() != piece_count
            || self.verified_pieces.len() != piece_count
        {
            return Err("completed file piece state length does not match metadata".into());
        }
        if self.finished_pieces != self.verified_pieces {
            return Err("completed file finished and verified piece states differ".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct V2ResumeState {
    pub(super) info_hash: [u8; 32],
    pub(super) total_size: u64,
    pub(super) downloaded: u64,
    pub(super) uploaded: u64,
    pub(super) selected_pieces: Vec<bool>,
    pub(super) finished_pieces: Vec<bool>,
    pub(super) verified_pieces: Vec<bool>,
}

impl From<&V2FileItem> for V2ResumeState {
    fn from(file: &V2FileItem) -> Self {
        Self {
            info_hash: file.info_hash,
            total_size: file.total_size,
            downloaded: file.downloaded,
            uploaded: file.uploaded,
            selected_pieces: file.selected_pieces.clone(),
            finished_pieces: file.finished_pieces.clone(),
            verified_pieces: file.verified_pieces.clone(),
        }
    }
}

impl V2ResumeState {
    pub(super) fn merge_completed(
        &mut self,
        persisted: &Self,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if self.info_hash != persisted.info_hash || self.total_size != persisted.total_size {
            return Err(
                "persisted v2 resume state identity does not match completed snapshot".into(),
            );
        }
        if self.selected_pieces != persisted.selected_pieces {
            return Err("persisted v2 piece selection does not match completed snapshot".into());
        }
        let piece_count = self.selected_pieces.len();
        if self.finished_pieces.len() != piece_count
            || self.verified_pieces.len() != piece_count
            || persisted.finished_pieces.len() != piece_count
            || persisted.verified_pieces.len() != piece_count
        {
            return Err("persisted v2 piece state length does not match completed snapshot".into());
        }
        if self.finished_pieces != self.verified_pieces
            || persisted.finished_pieces != persisted.verified_pieces
        {
            return Err("persisted v2 finished and verified piece states differ".into());
        }
        for piece_index in 0..piece_count {
            let completed =
                self.verified_pieces[piece_index] || persisted.verified_pieces[piece_index];
            self.finished_pieces[piece_index] = completed;
            self.verified_pieces[piece_index] = completed;
        }
        self.downloaded = self.downloaded.max(persisted.downloaded);
        self.uploaded = self.uploaded.max(persisted.uploaded);
        Ok(())
    }
}
