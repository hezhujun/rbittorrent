use super::FileItem;
use std::path::{Component, Path, PathBuf};

/// Pure payload identity, selection and lexical path validation.
/// FileManager retains payload I/O; reservation ownership stays in its existing scope.
pub(super) struct PayloadPolicy;

impl PayloadPolicy {
    pub(super) fn lexically_normalize_absolute_path(
        path: &Path,
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()?.join(path)
        };
        let mut normalized = PathBuf::new();
        for component in absolute.components() {
            match component {
                Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                    normalized.push(component.as_os_str());
                }
                Component::CurDir => {}
                Component::ParentDir if normalized.pop() => {}
                Component::ParentDir => {
                    return Err("download directory escapes the filesystem root".into());
                }
            }
        }
        Ok(normalized)
    }

    pub(super) fn merge_piece_selection(
        file: &mut FileItem,
        requested_selection: &[bool],
    ) -> Result<bool, Box<dyn std::error::Error>> {
        if file.selected_pieces.len() != requested_selection.len() {
            return Err("selected piece counts must match when merging tasks".into());
        }
        let mut changed = false;
        for (selected, requested) in file.selected_pieces.iter_mut().zip(requested_selection) {
            if *requested && !*selected {
                *selected = true;
                changed = true;
            }
        }
        if changed {
            file.refresh_selection_progress();
        }
        Ok(changed)
    }

    pub(super) fn validate_restored_file(
        current: &FileItem,
        restored: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if restored.id != current.id {
            return Err("restored file info hash does not match".into());
        }
        if restored.metainfo.info != current.metainfo.info {
            return Err("restored file metadata does not match".into());
        }
        if restored.dir_path != current.dir_path {
            return Err("restored file download directory does not match".into());
        }
        if restored.total_size != current.total_size {
            return Err("restored file total size does not match".into());
        }
        let piece_count = current.metainfo.info.pieces.len();
        if restored.selected_pieces.len() != piece_count
            || restored.finished_pieces.len() != piece_count
            || restored.verified_pieces.len() != piece_count
        {
            return Err("restored file piece state length does not match metadata".into());
        }
        if restored.finished_pieces != restored.verified_pieces {
            return Err("restored finished and verified piece states differ".into());
        }

        let expected_left = restored
            .selected_total_bytes()
            .saturating_sub(restored.selected_verified_bytes());
        if restored.left != expected_left {
            return Err("restored left bytes do not match verified pieces".into());
        }
        Ok(())
    }
}
