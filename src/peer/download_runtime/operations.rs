//! Operations over one already-locked torrent runtime. No method here takes a
//! lock, performs I/O or changes the caller's publication/ACK ordering.
use std::collections::HashSet;
use std::error::Error;
use std::sync::Arc;

use super::{PartialPieceCache, SharedDownloadState, SharedV2DownloadState, upload_slot_mode};
use crate::peer::download::PieceDownloadPlan;
use crate::peer::membership::PeerMembership;
use crate::peer::partial_store::PartialPieceStore;
use crate::peer::piece_availability::{PeerPieceAvailability, PieceClaims};
use crate::peer::piece_commit::{PayloadCommit, PieceCommitLocks};
use crate::peer::piece_selection::{PieceInventory, PieceSelection};
use crate::peer::telemetry::ActivePeer;

fn cache_and_release(
    finished: &[bool],
    partials: &mut PartialPieceCache,
    claims: &mut PieceClaims,
    plans: impl Iterator<Item = PieceDownloadPlan>,
    held_claims: &mut HashSet<u32>,
) -> Result<(), Box<dyn Error>> {
    for plan in plans {
        if !finished[plan.piece_index as usize] {
            partials.insert(plan);
        }
    }
    for index in held_claims.drain() {
        if claims.claim_count(index as usize).unwrap_or(0) > 0 {
            claims.release(index as usize)?;
        }
    }
    Ok(())
}

/// Only registration, upload selection and peer progress belong to this view.
/// Cleanup remains explicit: TEX/telemetry and download membership end at
/// different protocol boundaries and are deliberately separate operations.
pub(in crate::peer) struct PeerParticipation<'a> {
    membership: &'a mut PeerMembership,
    left: u64,
    last_download_block_at: &'a mut tokio::time::Instant,
}

impl PeerParticipation<'_> {
    pub(in crate::peer) fn register_upload_peer(
        &mut self,
        id: u64,
    ) -> Result<tokio::sync::watch::Receiver<bool>, Box<dyn Error>> {
        self.membership.register_upload_peer(id)
    }
    pub(in crate::peer) fn update_availability(
        &mut self,
        id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<(), Box<dyn Error>> {
        self.membership.update_peer_availability(id, availability)
    }
    pub(in crate::peer) fn update_interest(
        &mut self,
        id: u64,
        interested: bool,
    ) -> Result<(), Box<dyn Error>> {
        self.membership.upload_slots.update_interest(id, interested)
    }
    pub(in crate::peer) fn record_downloaded_bytes(
        &mut self,
        id: u64,
        bytes: u64,
    ) -> Result<(), Box<dyn Error>> {
        self.membership
            .upload_slots
            .record_downloaded_bytes(id, bytes)
    }
    pub(in crate::peer) fn update_snubbed(
        &mut self,
        id: u64,
        snubbed: bool,
    ) -> Result<(), Box<dyn Error>> {
        self.membership.upload_slots.update_snubbed(id, snubbed)
    }
    pub(in crate::peer) fn record_progress(&mut self, id: u64) -> Result<(), Box<dyn Error>> {
        *self.last_download_block_at = tokio::time::Instant::now();
        self.update_snubbed(id, false)
    }
    pub(in crate::peer) fn refresh_upload_mode(&mut self) {
        self.membership
            .upload_slots
            .set_mode(upload_slot_mode(self.left));
    }
    pub(in crate::peer) fn tick_upload_slots(&mut self) {
        self.refresh_upload_mode();
        self.membership.upload_slots.tick();
    }
    pub(in crate::peer) fn register_active_peer(&mut self, id: u64, peer: ActivePeer) {
        self.membership.register_active_peer(id, peer);
    }
    pub(in crate::peer) fn remove_active_peer(&mut self, id: u64) {
        self.membership.remove_active_peer(id);
    }
    pub(in crate::peer) fn unregister_download_peer(&mut self, id: u64) {
        self.membership.unregister_download_peer(id);
    }
}

impl SharedDownloadState {
    /// Bind the next plan to this torrent's inventory, rarity and claim ledger.
    pub(in crate::peer) fn plan_next_piece(
        &mut self,
        selection: &mut PieceSelection<'_>,
    ) -> Result<Option<PieceDownloadPlan>, Box<dyn Error>> {
        let inventory = PieceInventory {
            finished: &self.file_manager.finished_pieces,
            selected: &self.file_manager.selected_pieces,
        };
        if let Some(v2) = &self.hybrid_v2_metainfo {
            selection.plan_hybrid(
                &self.file_manager.metainfo.info,
                v2,
                inventory,
                &mut self.claims,
                Some(self.membership.piece_availability_counts()),
            )
        } else {
            selection.plan_v1(
                &self.file_manager.metainfo.info,
                inventory,
                &mut self.claims,
                Some(self.membership.piece_availability_counts()),
            )
        }
    }

    pub(in crate::peer) fn prefetch_context(&self) -> (u64, usize) {
        (
            self.file_manager.metainfo.info.piece_length as u64,
            self.membership.peer_count(),
        )
    }

    /// Keep memory restoration under the existing state lock; disk restoration
    /// remains a later, lock-free operation in the caller.
    pub(in crate::peer) fn resume_partial(
        &mut self,
        plan: PieceDownloadPlan,
    ) -> (PieceDownloadPlan, Option<PartialPieceStore>) {
        (
            self.partial_downloads.resume(plan),
            self.partial_downloads.store.clone(),
        )
    }

    pub(in crate::peer) fn cache_and_release_claims(
        &mut self,
        plans: impl Iterator<Item = PieceDownloadPlan>,
        held_claims: &mut HashSet<u32>,
    ) -> Result<(), Box<dyn Error>> {
        cache_and_release(
            &self.file_manager.finished_pieces,
            &mut self.partial_downloads,
            &mut self.claims,
            plans,
            held_claims,
        )
    }

    /// A synchronous peer participation view. It cannot access payload storage,
    /// piece claims or checkpoint state, and it does not acquire another lock.
    pub(in crate::peer) fn peer_participation(&mut self) -> PeerParticipation<'_> {
        PeerParticipation {
            membership: &mut self.membership,
            left: self.file_manager.left,
            last_download_block_at: &mut self.last_download_block_at,
        }
    }

    pub(in crate::peer) fn piece_commit_locks(&self) -> Arc<PieceCommitLocks> {
        Arc::clone(&self.piece_commit_lock)
    }

    pub(in crate::peer) fn piece_finished(&self, index: u32) -> bool {
        self.file_manager.finished_pieces[index as usize]
    }

    pub(in crate::peer) fn is_final_piece(&self, index: u32) -> bool {
        self.file_manager
            .verified_pieces
            .iter()
            .enumerate()
            .all(|(i, done)| i == index as usize || *done)
    }

    /// Publish only payload progress. The caller still retains the commit lane,
    /// final-layout responsibility, session counters and checkpoint ACK.
    pub(in crate::peer) fn publish_payload(
        &mut self,
        receipt: &PayloadCommit,
    ) -> Result<(), Box<dyn Error>> {
        receipt.publish_v1(self.file_manager.file_mut())
    }

    pub(in crate::peer) fn complete_piece_claim(
        &mut self,
        index: u32,
    ) -> Result<(), Box<dyn Error>> {
        self.claims.complete(index as usize)?;
        self.partial_downloads.pieces.remove(&index);
        Ok(())
    }

    pub(in crate::peer) fn notify_completed_piece(&self, index: u32) {
        let _ = self.completed_pieces.send(index);
    }

    pub(in crate::peer) fn has_interesting_piece(
        &self,
        availability: Option<&PeerPieceAvailability>,
    ) -> Result<bool, Box<dyn Error>> {
        availability
            .map(|peer| {
                peer.select_next_selected_piece(
                    &self.file_manager.finished_pieces,
                    &self.file_manager.selected_pieces,
                )
                .map(|piece| piece.is_some())
            })
            .transpose()
            .map(|interested| interested.unwrap_or(false))
    }
    pub(in crate::peer) fn subscribe_completed_pieces(
        &self,
    ) -> tokio::sync::broadcast::Receiver<u32> {
        self.completed_pieces.subscribe()
    }
}

impl SharedV2DownloadState {
    /// Bind the next plan to this torrent's inventory, rarity and claim ledger.
    pub(in crate::peer) fn plan_next_piece(
        &mut self,
        selection: &mut PieceSelection<'_>,
    ) -> Result<Option<PieceDownloadPlan>, Box<dyn Error>> {
        let inventory = PieceInventory {
            finished: &self.file_manager.finished_pieces,
            selected: &self.file_manager.selected_pieces,
        };
        selection.plan_v2(
            &self.file_manager.metainfo,
            inventory,
            &mut self.claims,
            Some(self.membership.piece_availability_counts()),
        )
    }

    pub(in crate::peer) fn prefetch_context(&self) -> (u64, usize) {
        (
            self.file_manager.metainfo.info.piece_length,
            self.membership.peer_count(),
        )
    }

    /// Keep memory restoration under the existing state lock; disk restoration
    /// remains a later, lock-free operation in the caller.
    pub(in crate::peer) fn resume_partial(
        &mut self,
        plan: PieceDownloadPlan,
    ) -> (PieceDownloadPlan, Option<PartialPieceStore>) {
        (
            self.partial_downloads.resume(plan),
            self.partial_downloads.store.clone(),
        )
    }

    pub(in crate::peer) fn cache_and_release_claims(
        &mut self,
        plans: impl Iterator<Item = PieceDownloadPlan>,
        held_claims: &mut HashSet<u32>,
    ) -> Result<(), Box<dyn Error>> {
        cache_and_release(
            &self.file_manager.finished_pieces,
            &mut self.partial_downloads,
            &mut self.claims,
            plans,
            held_claims,
        )
    }

    /// A synchronous peer participation view. It cannot access payload storage,
    /// piece claims or checkpoint state, and it does not acquire another lock.
    pub(in crate::peer) fn peer_participation(&mut self) -> PeerParticipation<'_> {
        PeerParticipation {
            membership: &mut self.membership,
            left: self.file_manager.left,
            last_download_block_at: &mut self.last_download_block_at,
        }
    }

    pub(in crate::peer) fn piece_commit_locks(&self) -> Arc<PieceCommitLocks> {
        Arc::clone(&self.piece_commit_lock)
    }

    pub(in crate::peer) fn piece_finished(&self, index: u32) -> bool {
        self.file_manager.finished_pieces[index as usize]
    }

    pub(in crate::peer) fn is_final_piece(&self, index: u32) -> bool {
        self.file_manager
            .verified_pieces
            .iter()
            .enumerate()
            .all(|(i, done)| i == index as usize || *done)
    }

    /// Publish only payload progress. The caller still retains the commit lane,
    /// final-layout responsibility, session counters and checkpoint ACK.
    pub(in crate::peer) fn publish_payload(
        &mut self,
        receipt: &PayloadCommit,
    ) -> Result<(), Box<dyn Error>> {
        receipt.publish_v2(&mut self.file_manager)
    }

    pub(in crate::peer) fn complete_piece_claim(
        &mut self,
        index: u32,
    ) -> Result<(), Box<dyn Error>> {
        self.claims.complete(index as usize)?;
        self.partial_downloads.pieces.remove(&index);
        Ok(())
    }

    pub(in crate::peer) fn notify_completed_piece(&self, index: u32) {
        let _ = self.completed_pieces.send(index);
    }
}
