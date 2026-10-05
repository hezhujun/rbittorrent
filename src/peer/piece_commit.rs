//! Verified payload persistence and publication shared by v1/hybrid and v2.
//! A receipt is issued only after the existing layout writer succeeds. It is not
//! a checkpoint acknowledgement; the caller still owns checkpoint persistence.
use std::error::Error;

use crate::file_manager::{FileDownloadStatus, FileItem, FileManager, V2FileItem, V2FileManager};

/// Eight independent lanes: equal indices serialize endgame completions while
/// distinct file ranges can flush concurrently.
#[derive(Default)]
pub(super) struct PieceCommitLocks {
    lanes: [tokio::sync::Mutex<()>; 8],
}

impl PieceCommitLocks {
    pub(super) async fn lock(&self, index: u32) -> tokio::sync::MutexGuard<'_, ()> {
        self.lanes[index as usize % self.lanes.len()].lock().await
    }
}

type CompletedPiece = (u32, Vec<u8>, u64);

/// Successful hash verification and payload persistence on a snapshot. The
/// private fields prevent session code from issuing a receipt without writing.
/// The receipt does not cover final torrent layout work or checkpoint durability.
pub(super) struct PayloadCommit {
    index: u32,
    downloaded_delta: u64,
    completed_bytes: u64,
    retry: CompletedPiece,
}

impl PayloadCommit {
    pub(super) fn index(&self) -> u32 {
        self.index
    }

    pub(super) fn completed_bytes(&self) -> u64 {
        self.completed_bytes
    }

    pub(super) fn publish_v1(&self, file: &mut FileItem) -> Result<(), Box<dyn Error>> {
        self.publish(PieceProgress {
            finished: &mut file.finished_pieces,
            verified: &mut file.verified_pieces,
            downloaded: &mut file.downloaded,
            left: &mut file.left,
            status: &mut file.status,
        })
    }

    pub(super) fn publish_v2(&self, file: &mut V2FileItem) -> Result<(), Box<dyn Error>> {
        self.publish(PieceProgress {
            finished: &mut file.finished_pieces,
            verified: &mut file.verified_pieces,
            downloaded: &mut file.downloaded,
            left: &mut file.left,
            status: &mut file.status,
        })
    }

    /// Keep the original owned bytes until final layout and shared publication succeed.
    pub(super) fn into_completed(self) -> CompletedPiece {
        self.retry
    }

    // The caller holds the torrent state lock and the piece's commit lane.
    // Check both counters before changing any visible completion state.
    fn publish(&self, progress: PieceProgress<'_>) -> Result<(), Box<dyn Error>> {
        let downloaded = progress
            .downloaded
            .checked_add(self.downloaded_delta)
            .ok_or("downloaded byte count overflow")?;
        let left = progress
            .left
            .checked_sub(self.completed_bytes)
            .ok_or("piece length exceeds bytes left")?;
        progress.finished[self.index as usize] = true;
        progress.verified[self.index as usize] = true;
        *progress.downloaded = downloaded;
        *progress.left = left;
        *progress.status = if left == 0 {
            FileDownloadStatus::Completed
        } else {
            FileDownloadStatus::Downloading
        };
        Ok(())
    }
}

struct PieceProgress<'a> {
    finished: &'a mut [bool],
    verified: &'a mut [bool],
    downloaded: &'a mut u64,
    left: &'a mut u64,
    status: &'a mut FileDownloadStatus,
}

pub(super) async fn persist_v1(
    completed: &mut Option<CompletedPiece>,
    file: &mut FileItem,
) -> Result<Option<PayloadCommit>, Box<dyn Error>> {
    let Some((piece_index, piece, received_bytes)) = completed.take() else {
        return Ok(None);
    };
    let previous_downloaded = file.downloaded;
    let previous_left = file.left;
    if let Err(error) = FileManager::verify_and_write_piece_with_downloaded_bytes(
        file,
        u64::from(piece_index),
        &piece,
        received_bytes,
    )
    .await
    {
        *completed = Some((piece_index, piece, received_bytes));
        return Err(error);
    }
    tracing::debug!(
        piece_index,
        piece_length = piece.len(),
        "piece hash verified and persisted"
    );
    Ok(Some(PayloadCommit {
        index: piece_index,
        downloaded_delta: file.downloaded - previous_downloaded,
        completed_bytes: previous_left - file.left,
        retry: (piece_index, piece, received_bytes),
    }))
}

pub(super) async fn persist_v2(
    completed: &mut Option<CompletedPiece>,
    file: &mut V2FileManager,
    checkpoint: bool,
) -> Result<Option<PayloadCommit>, Box<dyn Error>> {
    let Some((piece_index, piece, received_bytes)) = completed.take() else {
        return Ok(None);
    };
    if received_bytes != u64::try_from(piece.len())? {
        *completed = Some((piece_index, piece, received_bytes));
        return Err("v2 received byte count does not match assembled piece".into());
    }
    let previous_downloaded = file.downloaded;
    let result = if checkpoint {
        file.verify_and_write_piece(usize::try_from(piece_index)?, &piece)
            .await
    } else {
        file.verify_and_write_piece_without_checkpoint(usize::try_from(piece_index)?, &piece)
            .await
    };
    if let Err(error) = result {
        *completed = Some((piece_index, piece, received_bytes));
        return Err(error);
    }
    tracing::debug!(
        piece_index,
        piece_length = piece.len(),
        "v2 piece hash verified and persisted"
    );
    let completed_bytes = file.downloaded - previous_downloaded;
    Ok(Some(PayloadCommit {
        index: piece_index,
        downloaded_delta: completed_bytes,
        completed_bytes,
        retry: (piece_index, piece, received_bytes),
    }))
}

/// Shared-state path: the plan contains only immutable I/O inputs. Returning a
/// receipt does not publish progress or acknowledge a checkpoint.
pub(super) async fn persist_plan(
    completed: &mut Option<CompletedPiece>,
    plan: &crate::file_manager::payload_write::PayloadWritePlan,
    v2: bool,
) -> Result<Option<PayloadCommit>, Box<dyn Error>> {
    let Some((index, piece, received_bytes)) = completed.take() else {
        return Ok(None);
    };
    let receipt = match plan.write(&piece).await {
        Ok(receipt) => receipt,
        Err(error) => {
            *completed = Some((index, piece, received_bytes));
            return Err(error);
        }
    };
    if v2 {
        tracing::debug!(
            piece_index = index,
            piece_length = piece.len(),
            "v2 piece hash verified and persisted"
        );
    } else {
        tracing::debug!(
            piece_index = index,
            piece_length = piece.len(),
            "piece hash verified and persisted"
        );
    }
    Ok(Some(PayloadCommit {
        index,
        downloaded_delta: receipt.downloaded_delta(),
        completed_bytes: receipt.completed_bytes(),
        retry: (index, piece, received_bytes),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completion_publication_checks_all_counters_before_mutating_state() {
        for (initial_downloaded, initial_left, expected_error) in [
            (u64::MAX, 5, "downloaded byte count overflow"),
            (0, 4, "piece length exceeds bytes left"),
        ] {
            let mut finished = [false];
            let mut verified = [false];
            let mut downloaded = initial_downloaded;
            let mut left = initial_left;
            let mut status = FileDownloadStatus::Downloading;
            let receipt = PayloadCommit {
                index: 0,
                downloaded_delta: 5,
                completed_bytes: 5,
                retry: (0, b"hello".to_vec(), 5),
            };
            let error = receipt
                .publish(PieceProgress {
                    finished: &mut finished,
                    verified: &mut verified,
                    downloaded: &mut downloaded,
                    left: &mut left,
                    status: &mut status,
                })
                .unwrap_err();
            assert_eq!(error.to_string(), expected_error);
            assert_eq!(finished, [false]);
            assert_eq!(verified, [false]);
            assert_eq!((downloaded, left), (initial_downloaded, initial_left));
            assert_eq!(status, FileDownloadStatus::Downloading);
            assert_eq!(receipt.into_completed(), (0, b"hello".to_vec(), 5));
        }
    }
}
