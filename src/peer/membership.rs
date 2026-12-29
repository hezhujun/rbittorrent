//! Per-peer torrent membership, independent of storage and protocol loops.
//!
//! Download registrations and discovery/telemetry registrations have different
//! lifetimes. Callers explicitly end each phase at their existing boundary;
//! this owner deliberately has no asynchronous `Drop` cleanup.
use std::collections::BTreeMap;
use std::error::Error;
use std::net::SocketAddr;

use super::piece_availability::{PeerPieceAvailability, PieceAvailabilityCounts};
use super::super_seed::SuperSeedRegistry;
use super::telemetry::{ActivePeer, PeerConnectionSnapshot};
use super::tex::{TexMessage, TexProbe, TexTrackerState};
use super::upload_slots::UploadSlotRegistry;
use crate::tracker::tracker_manager::TrackerAttemptFailure;

pub(super) struct PeerMembership {
    piece_availability: PieceAvailabilityCounts,
    next_availability_id: u64,
    // Upload policy still belongs to the session/scheduler; registration belongs here.
    pub(super) upload_slots: UploadSlotRegistry,
    super_seed: Option<SuperSeedRegistry>,
    tex_trackers: Option<TexTrackerState>,
    active_peers: BTreeMap<u64, ActivePeer>,
}

impl PeerMembership {
    pub(super) fn new(piece_count: usize, upload_slots: UploadSlotRegistry) -> Self {
        Self {
            piece_availability: PieceAvailabilityCounts::new(piece_count),
            next_availability_id: 0,
            upload_slots,
            super_seed: None,
            tex_trackers: None,
            active_peers: BTreeMap::new(),
        }
    }

    pub(super) fn allocate_availability_id(
        &mut self,
        overflow_message: &'static str,
    ) -> Result<u64, Box<dyn Error>> {
        let id = self.next_availability_id;
        self.next_availability_id = id.checked_add(1).ok_or(overflow_message)?;
        Ok(id)
    }

    pub(super) fn update_peer_availability(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<(), Box<dyn Error>> {
        self.piece_availability.update_peer(peer_id, availability)
    }

    pub(super) fn remove_peer_availability(&mut self, peer_id: u64) {
        self.piece_availability.remove_peer(peer_id);
    }

    pub(super) fn piece_availability_counts(&self) -> &[usize] {
        self.piece_availability.counts()
    }

    pub(super) fn peer_count(&self) -> usize {
        self.piece_availability.peer_count()
    }

    pub(super) fn register_upload_peer(
        &mut self,
        peer_id: u64,
    ) -> Result<tokio::sync::watch::Receiver<bool>, Box<dyn Error>> {
        self.upload_slots.register(peer_id)
    }

    fn unregister_upload_peer(&mut self, peer_id: u64) {
        self.upload_slots.unregister(peer_id);
    }

    pub(super) fn enable_super_seed(&mut self, piece_count: usize) {
        // Reconfiguration intentionally replaces the registry, as before.
        self.super_seed = Some(SuperSeedRegistry::new(piece_count));
    }

    pub(super) fn is_super_seed(&self) -> bool {
        self.super_seed.is_some()
    }

    pub(super) fn register_super_seed_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<Option<tokio::sync::watch::Receiver<Option<u32>>>, Box<dyn Error>> {
        self.super_seed
            .as_mut()
            .map(|registry| registry.register(peer_id, availability.pieces()))
            .transpose()
    }

    pub(super) fn update_super_seed_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<(), Box<dyn Error>> {
        if let Some(registry) = &mut self.super_seed {
            registry.update_peer(peer_id, availability.pieces())?;
        }
        Ok(())
    }

    pub(super) fn unregister_super_seed_peer(&mut self, peer_id: u64) {
        if let Some(registry) = &mut self.super_seed {
            registry.unregister(peer_id);
        }
    }

    /// End only download-facing registrations while the caller holds its guard.
    /// Discovery sources and telemetry outlive this phase in the v2 scheduler.
    pub(super) fn unregister_download_peer(&mut self, peer_id: u64) {
        self.remove_peer_availability(peer_id);
        self.unregister_super_seed_peer(peer_id);
        self.unregister_upload_peer(peer_id);
    }

    pub(super) fn configure_tex_trackers<'a>(
        &mut self,
        private: bool,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        self.tex_trackers = (!private).then(|| TexTrackerState::new(trackers));
    }

    pub(super) fn ensure_tex_trackers<'a>(
        &mut self,
        private: bool,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        if private {
            self.tex_trackers = None;
        } else if self.tex_trackers.is_none() {
            self.tex_trackers = Some(TexTrackerState::new(trackers));
        }
    }

    pub(super) fn merge_announced_trackers<'a>(
        &mut self,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        if let Some(state) = &mut self.tex_trackers {
            for tracker in trackers {
                let _ = state.record_announce_success(tracker);
            }
        }
    }

    pub(super) fn tex_verified_trackers(&self) -> Vec<String> {
        self.tex_trackers
            .as_ref()
            .map_or_else(Vec::new, TexTrackerState::verified_trackers)
    }

    pub(super) fn tex_snapshot(&self) -> Option<Vec<String>> {
        self.tex_trackers
            .as_ref()
            .map(TexTrackerState::verified_trackers)
    }

    pub(super) fn tex_candidates(&self) -> Vec<String> {
        self.tex_trackers
            .as_ref()
            .map_or_else(Vec::new, TexTrackerState::candidate_trackers)
    }

    pub(super) fn next_tex_probe(&self) -> Option<TexProbe> {
        self.tex_trackers.as_ref()?.next_probe()
    }

    pub(super) fn defer_tex_probe(&mut self, probe: &TexProbe, failure: TrackerAttemptFailure) {
        if let Some(state) = &mut self.tex_trackers {
            state.defer(probe, failure);
        }
    }

    pub(super) fn promote_tex_tracker(&mut self, tracker: &str) -> Result<bool, Box<dyn Error>> {
        self.tex_trackers
            .as_mut()
            .map_or(Ok(false), |state| state.record_announce_success(tracker))
    }

    pub(super) fn tex_enabled(&self) -> bool {
        self.tex_trackers.is_some()
    }

    pub(super) fn receive_tex(&mut self, peer_id: u64, message: TexMessage) {
        if let Some(state) = &mut self.tex_trackers {
            state.receive(peer_id, message);
        }
    }

    pub(super) fn remove_tex_session(&mut self, peer_id: u64) {
        if let Some(state) = &mut self.tex_trackers {
            state.remove_session(peer_id);
        }
    }

    pub(super) fn register_active_peer(&mut self, peer_id: u64, peer: ActivePeer) {
        self.active_peers.insert(peer_id, peer);
    }

    pub(super) fn remove_active_peer(&mut self, peer_id: u64) {
        self.active_peers.remove(&peer_id);
    }

    pub(super) fn active_peer_details(&self) -> Vec<PeerConnectionSnapshot> {
        self.active_peers
            .iter()
            .map(|(id, peer)| peer.snapshot(*id))
            .collect()
    }

    pub(super) fn active_peers(&self) -> Vec<(SocketAddr, [u8; 20])> {
        self.active_peers
            .values()
            .map(|peer| (peer.address, peer.peer_id))
            .collect()
    }
}

pub(super) trait PeerMembershipOwner {
    fn membership_mut(&mut self) -> &mut PeerMembership;
}

/// Preserve the v1 path's separate lock acquisitions and cleanup order.
/// Do not include TEX/telemetry or storage/claims: their completion boundaries differ.
pub(super) async fn unregister_download_peer<T: PeerMembershipOwner>(
    shared: &tokio::sync::Mutex<T>,
    peer_id: u64,
) {
    shared
        .lock()
        .await
        .membership_mut()
        .remove_peer_availability(peer_id);
    shared
        .lock()
        .await
        .membership_mut()
        .unregister_super_seed_peer(peer_id);
    shared
        .lock()
        .await
        .membership_mut()
        .unregister_upload_peer(peer_id);
}

#[cfg(test)]
mod tests;
