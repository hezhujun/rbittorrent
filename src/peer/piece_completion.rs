//! Coordinates a session's completed bytes with torrent-wide publication.
//! Payload publication, completion notifications and checkpoint acknowledgement
//! are separate operations. The caller retains each version's protocol order.
//! Borrows end at each call; no queue, task or Drop action owns completion work.
use std::collections::HashSet;
use std::error::Error;

use crate::file_manager::payload_write::{PayloadLayoutPlan, PayloadWritePlan};
use crate::file_manager::{FileItem, RuntimeDataManager, V2FileManager};
use crate::peer::download_runtime::{SharedDownloadState, SharedV2DownloadState};
use crate::peer::piece_commit;

pub(super) struct PieceCompletion<'a> {
    pub(super) completed_piece: &'a mut Option<(u32, Vec<u8>, u64)>,
    pub(super) held_claims: &'a mut HashSet<u32>,
    pub(super) committed_payload_bytes: &'a mut u64,
    pub(super) payload_wait_us: &'a mut u64,
    pub(super) payload_io_us: &'a mut u64,
    pub(super) checkpoint_wait_us: &'a mut u64,
    pub(super) wait_stage: &'a mut &'static str,
    pub(super) pipeline_hash: Option<[u8; 20]>,
}

pub(super) enum CompletionCheckpoint<'a> {
    V1(&'a RuntimeDataManager, &'a FileItem),
    V2(&'a V2FileManager),
}

impl CompletionCheckpoint<'_> {
    async fn persist(self) -> Result<(), Box<dyn Error>> {
        match self {
            Self::V1(manager, file) => manager.save_completed_file_state(file).await,
            Self::V2(file) => file.persist_completed_state().await,
        }
    }
}

impl PieceCompletion<'_> {
    pub(super) async fn persist_v1(
        &mut self,
        shared: &tokio::sync::Mutex<SharedDownloadState>,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        let Some(index) = self.completed_piece.as_ref().map(|piece| piece.0) else {
            return Ok(None);
        };
        let commit_lock = shared.lock().await.piece_commit_locks();
        *self.wait_stage = "payload_wait";
        let started = tokio::time::Instant::now();
        let _commit = commit_lock.lock(index).await;
        let wait = started.elapsed();
        let plan = {
            let state = shared.lock().await;
            if state.piece_finished(index) {
                *self.completed_piece = None;
                self.held_claims.remove(&index);
                return Ok(None);
            }
            let (_, piece, received) = self
                .completed_piece
                .as_ref()
                .expect("completed piece exists");
            PayloadWritePlan::v1(state.file_manager.file(), index, *received, piece.len())
                .map_err(|error| error.to_string())
        };
        *self.wait_stage = "payload_write";
        let plan = plan?;
        let disk_started = tokio::time::Instant::now();
        let Some(commit) = piece_commit::persist_plan(self.completed_piece, &plan, false).await?
        else {
            return Ok(None);
        };
        let disk_time = disk_started.elapsed();
        *self.payload_wait_us = self.payload_wait_us.saturating_add(wait.as_micros() as u64);
        *self.payload_io_us = self
            .payload_io_us
            .saturating_add(disk_time.as_micros() as u64);
        let completed_bytes = commit.completed_bytes();
        let mut state = shared.lock().await;
        let final_piece = state.is_final_piece(index);
        if final_piece {
            drop(state);
            if let Err(error) = plan.layout().finish().await {
                *self.completed_piece = Some(commit.into_completed());
                return Err(error);
            }
            state = shared.lock().await;
        }
        if let Err(error) = state.publish_payload(&commit) {
            *self.completed_piece = Some(commit.into_completed());
            return Err(error);
        }
        if *self.committed_payload_bytes == 0
            && let Some(hash) = self.pipeline_hash
        {
            crate::pipeline_timing::event(hash, "first_verified_piece", None, index as u64);
        }
        *self.committed_payload_bytes =
            self.committed_payload_bytes.saturating_add(completed_bytes);
        state.complete_piece_claim(index)?;
        self.held_claims.remove(&index);
        state.notify_completed_piece(index);
        tracing::debug!(target: "rbittorrent::peer::session",
            piece_index = index,
            commit_wait_us = wait.as_micros() as u64,
            payload_us = disk_time.as_micros() as u64,
            "piece commit timing"
        );
        Ok(Some(index))
    }

    pub(super) async fn persist_v2(
        &mut self,
        shared: &tokio::sync::Mutex<SharedV2DownloadState>,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        let Some(index) = self.completed_piece.as_ref().map(|piece| piece.0) else {
            return Ok(None);
        };
        let commit_lock = shared.lock().await.piece_commit_locks();
        *self.wait_stage = "payload_wait";
        let started = tokio::time::Instant::now();
        let _commit = commit_lock.lock(index).await;
        *self.payload_wait_us = self
            .payload_wait_us
            .saturating_add(started.elapsed().as_micros() as u64);
        let plan = {
            let state = shared.lock().await;
            if state.piece_finished(index) {
                *self.completed_piece = None;
                self.held_claims.remove(&index);
                return Ok(None);
            }
            let (_, piece, received) = self
                .completed_piece
                .as_ref()
                .expect("completed piece exists");
            PayloadWritePlan::v2(state.file_manager.file(), index, *received, piece.len())
                .map_err(|error| error.to_string())
        };
        *self.wait_stage = "payload_write";
        let plan = plan?;
        let started = tokio::time::Instant::now();
        let Some(commit) = piece_commit::persist_plan(self.completed_piece, &plan, true).await?
        else {
            return Ok(None);
        };
        *self.payload_io_us = self
            .payload_io_us
            .saturating_add(started.elapsed().as_micros() as u64);
        self.finish_v2_plan(shared, plan.layout(), commit).await
    }

    // Compatibility entry for existing receipt/layout tests. Production uses
    // the immutable plan captured before payload I/O.
    #[cfg(test)]
    pub(super) async fn finish_v2(
        &mut self,
        shared: &tokio::sync::Mutex<SharedV2DownloadState>,
        snapshot: &V2FileManager,
        commit: piece_commit::PayloadCommit,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        self.finish_v2_plan(shared, &PayloadLayoutPlan::v2(snapshot.file()), commit)
            .await
    }

    // The caller retains this piece's commit lane through layout and publication.
    pub(super) async fn finish_v2_plan(
        &mut self,
        shared: &tokio::sync::Mutex<SharedV2DownloadState>,
        layout: &PayloadLayoutPlan,
        commit: piece_commit::PayloadCommit,
    ) -> Result<Option<u32>, Box<dyn Error>> {
        let index = commit.index();
        let mut state = shared.lock().await;
        let final_piece = state.is_final_piece(index);
        if final_piece {
            drop(state);
            if let Err(error) = layout.finish().await {
                *self.completed_piece = Some(commit.into_completed());
                return Err(error);
            }
            state = shared.lock().await;
        }
        if let Err(error) = state.publish_payload(&commit) {
            *self.completed_piece = Some(commit.into_completed());
            return Err(error);
        }
        if *self.committed_payload_bytes == 0
            && let Some(hash) = self.pipeline_hash
        {
            crate::pipeline_timing::event(hash, "first_verified_piece", None, index as u64);
        }
        *self.committed_payload_bytes = self
            .committed_payload_bytes
            .saturating_add(commit.completed_bytes());
        state.complete_piece_claim(index)?;
        self.held_claims.remove(&index);
        state.notify_completed_piece(index);
        Ok(Some(index))
    }

    pub(super) async fn checkpoint(
        &mut self,
        checkpoint: CompletionCheckpoint<'_>,
    ) -> Result<(), Box<dyn Error>> {
        *self.wait_stage = "checkpoint";
        let started = tokio::time::Instant::now();
        let stage = self
            .pipeline_hash
            .map(|hash| crate::pipeline_timing::StageTimer::start(hash, "checkpoint"));
        let result = checkpoint.persist().await;
        if let Some(stage) = stage {
            stage.finish(result.is_ok());
        }
        result?;
        if let Some(hash) = self.pipeline_hash {
            crate::pipeline_timing::event(hash, "checkpoint_ack", None, 1);
        }
        *self.checkpoint_wait_us = self
            .checkpoint_wait_us
            .saturating_add(started.elapsed().as_micros() as u64);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
