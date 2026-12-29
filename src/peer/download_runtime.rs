//! Torrent-wide download state, independent of any peer session or wire loop.
//! Public managers and claims remain compatible; peer-only state is restricted
//! to this module's parent while protocol policy stays with each session.
use std::collections::BTreeMap;
use std::error::Error;
use std::net::SocketAddr;

use crate::file_manager::{FileItem, FileManager, RuntimeDataManager, V2FileManager};
use crate::metainfo::MetainfoV2;
use crate::peer::download::PieceDownloadPlan;
use crate::peer::membership::{PeerMembership, PeerMembershipOwner};
use crate::peer::partial_store::PartialPieceStore;
use crate::peer::piece_availability::{PeerPieceAvailability, PieceClaims};
use crate::peer::piece_commit::PieceCommitLocks;
use crate::peer::tex::{TexMessage, TexProbe};
use crate::peer::transfer_rate::TransferRateSampler;
use crate::peer::upload_slots::{UploadSlotMode, UploadSlotRegistry};
use crate::tracker::request_param::TrackerTransferStats;
use crate::tracker::response::PeerInfo;
use crate::tracker::tracker_manager::TrackerAttemptFailure;

pub(super) const REGULAR_UPLOAD_SLOT_COUNT: usize = 4;

pub(super) fn upload_slot_mode(left: u64) -> UploadSlotMode {
    if left == 0 {
        UploadSlotMode::Seeding
    } else {
        UploadSlotMode::Downloading
    }
}

fn new_upload_slot_registry(left: u64) -> UploadSlotRegistry {
    let mut registry = UploadSlotRegistry::new(REGULAR_UPLOAD_SLOT_COUNT)
        .expect("the default upload slot count is positive");
    registry.set_mode(upload_slot_mode(left));
    registry
}

#[derive(Default)]
pub(super) struct PartialPieceCache {
    pub(super) pieces: BTreeMap<u32, PieceDownloadPlan>,
    pub(super) store: Option<PartialPieceStore>,
    pub(super) shutdown: Option<tokio::sync::watch::Receiver<bool>>,
    pub(super) persistence_error: Option<String>,
}

impl PartialPieceCache {
    pub(super) fn insert(&mut self, plan: PieceDownloadPlan) {
        self.insert_with_pool(
            plan,
            crate::memory_budget::enabled().then(|| &*crate::memory_budget::PARTIALS),
        );
    }
    fn insert_with_pool(
        &mut self,
        mut plan: PieceDownloadPlan,
        pool: Option<&crate::memory_budget::Pool>,
    ) {
        let max_bytes: u64 = if pool.is_some() { 8 } else { 32 } * 1024 * 1024;
        let draining = self.store.is_some()
            && self
                .shutdown
                .as_ref()
                .is_some_and(|shutdown| *shutdown.borrow());
        if plan.received_bytes() == 0
            || plan.received_bytes() >= u64::from(plan.piece_length)
            || (!draining && u64::from(plan.piece_length) > max_bytes)
        {
            return;
        }
        if self
            .pieces
            .get(&plan.piece_index)
            .is_some_and(|old| old.received_bytes() >= plan.received_bytes())
        {
            return;
        }
        self.pieces.remove(&plan.piece_index);
        while !draining
            && (self.pieces.len() >= 64
                || self
                    .pieces
                    .values()
                    .map(|p| u64::from(p.piece_length))
                    .sum::<u64>()
                    + u64::from(plan.piece_length)
                    > max_bytes)
        {
            self.pieces.pop_first();
        }
        // Draining plans already own piece capacity and must reach the partial store.
        if !draining && let Some(pool) = pool {
            let Some(slot) = pool.take(plan.piece_length) else {
                return;
            };
            plan.cache_slot = Some(slot);
        }
        self.pieces.insert(plan.piece_index, plan);
    }
    pub(super) fn resume(&mut self, fresh: PieceDownloadPlan) -> PieceDownloadPlan {
        match self.pieces.remove(&fresh.piece_index) {
            Some(mut old)
                if old.piece_length == fresh.piece_length
                    && old.expected_hash == fresh.expected_hash =>
            {
                old.cache_slot = None;
                old
            }
            _ => fresh,
        }
    }
}

pub(super) async fn persist_partial_cache(cache: PartialPieceCache) -> Result<(), String> {
    let Some(store) = cache.store else {
        return Ok(());
    };
    let mut failure = None;
    for plan in cache.pieces.into_values() {
        if let Err(error) = store.save(&plan).await {
            let error = error.to_string();
            tracing::error!(target: "rbittorrent::peer::session", piece_index = plan.piece_index, %error, "failed to persist partial piece");
            failure.get_or_insert(error);
        }
    }
    failure.map_or(Ok(()), |error| {
        Err(format!("partial piece persistence failed: {error}"))
    })
}

pub struct SharedDownloadState {
    pub file_manager: FileManager,
    pub claims: PieceClaims,
    pub(super) membership: PeerMembership,
    pub(super) completed_pieces: tokio::sync::broadcast::Sender<u32>,
    pub(super) hybrid_v2_metainfo: Option<std::sync::Arc<MetainfoV2>>,
    pub(super) hybrid_v2_wire_info_hash: Option<[u8; 20]>,
    pub(super) verified_metadata: Option<std::sync::Arc<[u8]>>,
    pub(super) runtime_data_manager: Option<std::sync::Arc<RuntimeDataManager>>,
    pub(super) transfer_stats: Option<tokio::sync::watch::Sender<TrackerTransferStats>>,
    pub(super) active_sessions: Option<tokio::sync::watch::Receiver<usize>>,
    pub(super) transfer_rates: TransferRateSampler,
    pub(crate) discovery_telemetry: crate::tracker::tracker_manager::TrackerTelemetry,
    pub(super) piece_commit_lock: std::sync::Arc<PieceCommitLocks>,
    pub(super) partial_downloads: PartialPieceCache,
    pub(crate) last_download_block_at: tokio::time::Instant,
}

pub struct SharedV2DownloadState {
    pub file_manager: V2FileManager,
    pub claims: PieceClaims,
    pub(super) membership: PeerMembership,
    pub(super) completed_pieces: tokio::sync::broadcast::Sender<u32>,
    pub(super) active_sessions: Option<tokio::sync::watch::Receiver<usize>>,
    pub(super) transfer_rates: TransferRateSampler,
    pub(crate) discovery_telemetry: crate::tracker::tracker_manager::TrackerTelemetry,
    pub(super) piece_commit_lock: std::sync::Arc<PieceCommitLocks>,
    pub(super) partial_downloads: PartialPieceCache,
    pub(crate) last_download_block_at: tokio::time::Instant,
    pub(crate) tracker_generation: u64,
    pub(crate) candidate_batches: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
}

impl PeerMembershipOwner for SharedDownloadState {
    fn membership_mut(&mut self) -> &mut PeerMembership {
        &mut self.membership
    }
}

impl SharedDownloadState {
    pub(crate) fn partial_persistence_error(&self) -> Option<String> {
        self.partial_downloads.persistence_error.clone()
    }
    pub fn new(file: FileItem) -> Self {
        Self::from_file_manager(FileManager::new(file))
    }

    pub fn from_file_manager(file_manager: FileManager) -> Self {
        let file = file_manager.file();
        let transfer_rates = TransferRateSampler::new(
            file.downloaded,
            file.uploaded,
            file.download_speed,
            file.upload_speed,
        );
        let upload_slots = new_upload_slot_registry(file_manager.left);
        let claims = PieceClaims::new(&file_manager.finished_pieces);
        let membership = PeerMembership::new(file_manager.finished_pieces.len(), upload_slots);
        let (completed_pieces, _) = tokio::sync::broadcast::channel(64);
        Self {
            file_manager,
            claims,
            membership,
            completed_pieces,
            hybrid_v2_metainfo: None,
            hybrid_v2_wire_info_hash: None,
            verified_metadata: None,
            runtime_data_manager: None,
            transfer_stats: None,
            active_sessions: None,
            transfer_rates,
            discovery_telemetry: Default::default(),
            piece_commit_lock: std::sync::Arc::new(PieceCommitLocks::default()),
            partial_downloads: PartialPieceCache::default(),
            last_download_block_at: tokio::time::Instant::now(),
        }
    }

    pub fn configure_active_sessions(
        &mut self,
        active_sessions: tokio::sync::watch::Receiver<usize>,
    ) {
        self.active_sessions = Some(active_sessions);
    }

    pub fn active_peer_count(&self) -> usize {
        self.active_sessions
            .as_ref()
            .map_or(0, |count| *count.borrow())
    }

    pub fn active_peer_details(&self) -> Vec<super::telemetry::PeerConnectionSnapshot> {
        self.membership.active_peer_details()
    }

    pub fn active_peers(&self) -> Vec<(SocketAddr, [u8; 20])> {
        self.membership.active_peers()
    }

    pub fn sample_transfer_rates(&mut self) -> (u64, u64) {
        let file = self.file_manager.file();
        self.transfer_rates.sample(file.downloaded, file.uploaded)
    }

    pub fn with_hybrid_v2_metainfo(mut self, metainfo: MetainfoV2) -> Result<Self, Box<dyn Error>> {
        if self.file_manager.file().metainfo.info.pieces.len() != metainfo.piece_count() {
            return Err("hybrid v1 and v2 piece counts must match".into());
        }
        self.hybrid_v2_metainfo = Some(std::sync::Arc::new(metainfo));
        Ok(self)
    }

    pub fn hybrid_v2_metainfo(&self) -> Option<&MetainfoV2> {
        self.hybrid_v2_metainfo.as_deref()
    }

    pub fn with_hybrid_v2_wire_info_hash(mut self, info_hash: [u8; 20]) -> Self {
        self.hybrid_v2_wire_info_hash = Some(info_hash);
        self
    }

    pub fn hybrid_v2_wire_info_hash(&self) -> Option<[u8; 20]> {
        self.hybrid_v2_wire_info_hash
    }

    pub(crate) fn configure_service(
        &mut self,
        verified_metadata: Option<std::sync::Arc<[u8]>>,
        runtime_data_manager: Option<std::sync::Arc<RuntimeDataManager>>,
        transfer_stats: tokio::sync::watch::Sender<TrackerTransferStats>,
    ) {
        self.verified_metadata = verified_metadata;
        self.runtime_data_manager = runtime_data_manager;
        self.transfer_stats = Some(transfer_stats);
    }

    pub fn configure_tex_trackers<'a>(
        &mut self,
        private: bool,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        self.membership.configure_tex_trackers(private, trackers);
    }

    pub fn ensure_tex_trackers<'a>(
        &mut self,
        private: bool,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        self.membership.ensure_tex_trackers(private, trackers);
    }

    /// Add verified announce results without replacing candidates received by
    /// already-running peers or counting the announce as a TEX verification.
    pub(crate) fn merge_announced_trackers<'a>(
        &mut self,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        self.membership.merge_announced_trackers(trackers);
    }

    pub fn tex_verified_trackers(&self) -> Vec<String> {
        self.membership.tex_verified_trackers()
    }

    pub(super) fn tex_snapshot(&self) -> Option<Vec<String>> {
        self.membership.tex_snapshot()
    }

    pub fn take_tex_candidates(&self) -> Vec<String> {
        self.membership.tex_candidates()
    }

    pub(crate) fn next_tex_probe(&self) -> Option<TexProbe> {
        self.membership.next_tex_probe()
    }

    pub(crate) fn defer_tex_probe(&mut self, probe: &TexProbe, failure: TrackerAttemptFailure) {
        self.membership.defer_tex_probe(probe, failure);
    }

    pub fn promote_tex_tracker(&mut self, tracker: &str) -> Result<bool, Box<dyn Error>> {
        let promoted = self.membership.promote_tex_tracker(tracker)?;
        if promoted {
            self.discovery_telemetry.record_verified_tex();
        }
        Ok(promoted)
    }

    pub(crate) fn receive_tex(&mut self, session_id: u64, message: TexMessage) {
        if self.membership.tex_enabled() {
            self.discovery_telemetry
                .record_discovery("tex", message.added.len());
            self.membership.receive_tex(session_id, message);
        }
    }

    pub(super) fn remove_tex_session(&mut self, session_id: u64) {
        self.membership.remove_tex_session(session_id);
    }

    pub fn enable_super_seed(&mut self) -> Result<(), Box<dyn Error>> {
        if self.file_manager.left != 0 {
            return Err("super-seed mode requires a complete torrent".into());
        }
        u32::try_from(self.file_manager.finished_pieces.len())
            .map_err(|_| "super-seed piece count exceeds the wire piece index range")?;
        self.membership
            .enable_super_seed(self.file_manager.finished_pieces.len());
        Ok(())
    }

    pub(crate) fn advertised_pieces(&self) -> Vec<bool> {
        if self.membership.is_super_seed() {
            vec![false; self.file_manager.verified_pieces.len()]
        } else {
            self.file_manager.verified_pieces.clone()
        }
    }

    pub(crate) fn publish_transfer_stats(&self) {
        if let Some(sender) = &self.transfer_stats {
            sender.send_replace(TrackerTransferStats {
                downloaded: self.file_manager.downloaded,
                uploaded: self.file_manager.uploaded,
                left: self.file_manager.left,
            });
        }
    }

    pub(crate) fn persistence_snapshot(
        &self,
    ) -> Option<(std::sync::Arc<RuntimeDataManager>, FileItem)> {
        self.runtime_data_manager.as_ref().map(|manager| {
            (
                std::sync::Arc::clone(manager),
                self.file_manager.file().clone(),
            )
        })
    }

    pub(super) fn allocate_availability_id(&mut self) -> Result<u64, Box<dyn Error>> {
        self.membership
            .allocate_availability_id("peer availability id overflow")
    }

    pub(super) fn register_super_seed_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<Option<tokio::sync::watch::Receiver<Option<u32>>>, Box<dyn Error>> {
        self.membership
            .register_super_seed_peer(peer_id, availability)
    }

    pub(super) fn update_super_seed_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<(), Box<dyn Error>> {
        self.membership
            .update_super_seed_peer(peer_id, availability)
    }

    pub(super) fn new_with_transfer_stats(
        file: FileItem,
        verified_metadata: Option<std::sync::Arc<[u8]>>,
        runtime_data_manager: Option<std::sync::Arc<RuntimeDataManager>>,
        transfer_stats: tokio::sync::watch::Sender<TrackerTransferStats>,
    ) -> Self {
        let transfer_rates = TransferRateSampler::new(
            file.downloaded,
            file.uploaded,
            file.download_speed,
            file.upload_speed,
        );
        let upload_slots = new_upload_slot_registry(file.left);
        let claims = PieceClaims::new(&file.finished_pieces);
        let membership = PeerMembership::new(file.finished_pieces.len(), upload_slots);
        let (completed_pieces, _) = tokio::sync::broadcast::channel(64);
        Self {
            file_manager: FileManager::new(file),
            claims,
            membership,
            completed_pieces,
            hybrid_v2_metainfo: None,
            hybrid_v2_wire_info_hash: None,
            verified_metadata,
            runtime_data_manager,
            transfer_stats: Some(transfer_stats),
            active_sessions: None,
            transfer_rates,
            discovery_telemetry: Default::default(),
            piece_commit_lock: std::sync::Arc::new(PieceCommitLocks::default()),
            partial_downloads: PartialPieceCache::default(),
            last_download_block_at: tokio::time::Instant::now(),
        }
    }
}

impl SharedV2DownloadState {
    pub(crate) fn partial_persistence_error(&self) -> Option<String> {
        self.partial_downloads.persistence_error.clone()
    }
    pub fn new(file_manager: V2FileManager) -> Self {
        let transfer_rates =
            TransferRateSampler::new(file_manager.downloaded, file_manager.uploaded, 0, 0);
        let upload_slots = new_upload_slot_registry(file_manager.left);
        let claims = PieceClaims::new(&file_manager.finished_pieces);
        let membership = PeerMembership::new(file_manager.finished_pieces.len(), upload_slots);
        let (completed_pieces, _) = tokio::sync::broadcast::channel(64);
        Self {
            file_manager,
            claims,
            membership,
            completed_pieces,
            active_sessions: None,
            tracker_generation: 0,
            candidate_batches: None,
            transfer_rates,
            discovery_telemetry: Default::default(),
            piece_commit_lock: std::sync::Arc::new(PieceCommitLocks::default()),
            partial_downloads: PartialPieceCache::default(),
            last_download_block_at: tokio::time::Instant::now(),
        }
    }

    pub fn configure_active_sessions(
        &mut self,
        active_sessions: tokio::sync::watch::Receiver<usize>,
    ) {
        self.active_sessions = Some(active_sessions);
    }

    pub fn active_peer_count(&self) -> usize {
        self.active_sessions
            .as_ref()
            .map_or(0, |count| *count.borrow())
    }

    pub fn active_peer_details(&self) -> Vec<super::telemetry::PeerConnectionSnapshot> {
        self.membership.active_peer_details()
    }

    pub fn active_peers(&self) -> Vec<(SocketAddr, [u8; 20])> {
        self.membership.active_peers()
    }

    pub fn sample_transfer_rates(&mut self) -> (u64, u64) {
        self.transfer_rates
            .sample(self.file_manager.downloaded, self.file_manager.uploaded)
    }

    pub fn configure_tex_trackers<'a>(
        &mut self,
        private: bool,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        self.membership.configure_tex_trackers(private, trackers);
    }

    /// Add verified announce results without replacing candidates received by
    /// already-running peers or counting the announce as a TEX verification.
    pub(crate) fn merge_announced_trackers<'a>(
        &mut self,
        trackers: impl IntoIterator<Item = &'a str>,
    ) {
        self.membership.merge_announced_trackers(trackers);
    }

    pub fn tex_verified_trackers(&self) -> Vec<String> {
        self.membership.tex_verified_trackers()
    }

    pub(super) fn tex_snapshot(&self) -> Option<Vec<String>> {
        self.membership.tex_snapshot()
    }

    pub fn tex_candidates(&self) -> Vec<String> {
        self.membership.tex_candidates()
    }

    pub(crate) fn next_tex_probe(&self) -> Option<TexProbe> {
        self.membership.next_tex_probe()
    }

    pub(crate) fn defer_tex_probe(&mut self, probe: &TexProbe, failure: TrackerAttemptFailure) {
        self.membership.defer_tex_probe(probe, failure);
    }

    pub fn promote_tex_tracker(&mut self, tracker: &str) -> Result<bool, Box<dyn Error>> {
        let promoted = self.membership.promote_tex_tracker(tracker)?;
        if promoted {
            self.discovery_telemetry.record_verified_tex();
        }
        Ok(promoted)
    }

    #[cfg(test)]
    pub(crate) fn inject_tex_for_test(&mut self, message: TexMessage) {
        self.receive_tex(1, message);
    }

    pub(super) fn receive_tex(&mut self, session_id: u64, message: TexMessage) {
        if self.membership.tex_enabled() {
            self.discovery_telemetry
                .record_discovery("tex", message.added.len());
            self.membership.receive_tex(session_id, message);
        }
    }

    pub(super) fn remove_tex_session(&mut self, session_id: u64) {
        self.membership.remove_tex_session(session_id);
    }

    pub fn allocate_availability_id(&mut self) -> Result<u64, Box<dyn Error>> {
        self.membership
            .allocate_availability_id("v2 peer availability id overflow")
    }

    pub(super) fn register_super_seed_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<Option<tokio::sync::watch::Receiver<Option<u32>>>, Box<dyn Error>> {
        self.membership
            .register_super_seed_peer(peer_id, availability)
    }

    pub(super) fn update_super_seed_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<(), Box<dyn Error>> {
        self.membership
            .update_super_seed_peer(peer_id, availability)
    }

    pub(super) fn unregister_super_seed_peer(&mut self, peer_id: u64) {
        self.membership.unregister_super_seed_peer(peer_id);
    }

    pub fn enable_super_seed(&mut self) -> Result<(), Box<dyn Error>> {
        if self.file_manager.left != 0 {
            return Err("super-seed mode requires a complete torrent".into());
        }
        u32::try_from(self.file_manager.finished_pieces.len())
            .map_err(|_| "super-seed piece count exceeds the wire piece index range")?;
        self.membership
            .enable_super_seed(self.file_manager.finished_pieces.len());
        Ok(())
    }

    pub(crate) fn advertised_pieces(&self) -> Vec<bool> {
        if self.membership.is_super_seed() {
            vec![false; self.file_manager.verified_pieces.len()]
        } else {
            self.file_manager.verified_pieces.clone()
        }
    }

    pub(crate) fn is_super_seed(&self) -> bool {
        self.membership.is_super_seed()
    }

    pub fn update_peer_availability(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<(), Box<dyn Error>> {
        self.membership
            .update_peer_availability(peer_id, availability)
    }

    pub fn remove_peer_availability(&mut self, peer_id: u64) {
        self.membership.remove_peer_availability(peer_id);
    }

    pub fn piece_availability_counts(&self) -> &[usize] {
        self.membership.piece_availability_counts()
    }

    pub fn subscribe_completed_pieces(&self) -> tokio::sync::broadcast::Receiver<u32> {
        self.completed_pieces.subscribe()
    }

    pub fn publish_completed_piece(&self, piece_index: u32) {
        let _ = self.completed_pieces.send(piece_index);
    }
}

mod operations;

#[cfg(test)]
mod tests;
