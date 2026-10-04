//! Concrete runtime access behind task-manager operations; no mutex guard escapes.
use super::*;

#[derive(Clone)]
pub(super) enum TorrentTaskState {
    PendingMetadata { name: String, is_v2: Option<bool> },
    V1(Arc<Mutex<SharedDownloadState>>),
    V2(Arc<Mutex<SharedV2DownloadState>>),
}

pub(super) enum TorrentTaskCheckpoint {
    V1(Arc<Mutex<SharedDownloadState>>),
    V2(Arc<Mutex<SharedV2DownloadState>>),
}

impl TorrentTaskCheckpoint {
    pub(super) async fn save(self) -> Result<(), TorrentTaskStopError> {
        match self {
            TorrentTaskCheckpoint::V1(shared_state) => {
                let persistence_snapshot = {
                    let shared_state = shared_state.lock().await;
                    shared_state.publish_transfer_stats();
                    shared_state.persistence_snapshot()
                };
                if let Some((runtime_data_manager, file)) = persistence_snapshot {
                    runtime_data_manager
                        .save_file_state(&file)
                        .await
                        .map_err(|error| TorrentTaskStopError::CheckpointFailed(error.to_string()))
                } else {
                    Ok(())
                }
            }
            TorrentTaskCheckpoint::V2(shared_state) => {
                let checkpoint = shared_state.lock().await.file_manager.checkpoint_copy();
                checkpoint
                    .persist_state()
                    .await
                    .map_err(|error| TorrentTaskStopError::CheckpointFailed(error.to_string()))
            }
        }
    }
}

impl TorrentTaskState {
    pub(super) fn checkpoint(&self) -> Option<TorrentTaskCheckpoint> {
        match self {
            Self::PendingMetadata { .. } => None,
            Self::V1(shared) => Some(TorrentTaskCheckpoint::V1(Arc::clone(shared))),
            Self::V2(shared) => Some(TorrentTaskCheckpoint::V2(Arc::clone(shared))),
        }
    }

    pub(super) async fn discovery_identity(&self) -> Option<(bool, bool, u64)> {
        match self {
            Self::PendingMetadata { .. } => None,
            Self::V1(shared) => {
                let state = shared.lock().await;
                let file = state.file_manager.file();
                Some((file.metainfo.private, true, file.total_size))
            }
            Self::V2(shared) => {
                let state = shared.lock().await;
                let file = state.file_manager.file();
                Some((file.metainfo.private, false, file.total_size))
            }
        }
    }

    pub(super) async fn public_tracker_urls(&self) -> Vec<String> {
        match self {
            Self::PendingMetadata { .. } => Vec::new(),
            Self::V1(shared) => {
                let state = shared.lock().await;
                let metainfo = &state.file_manager.metainfo;
                if metainfo.private {
                    return Vec::new();
                }
                let mut urls: Vec<_> = metainfo.tracker_tiers().into_iter().flatten().collect();
                urls.extend(state.tex_verified_trackers());
                urls
            }
            Self::V2(shared) => {
                let state = shared.lock().await;
                let metainfo = &state.file_manager.file().metainfo;
                if metainfo.private {
                    return Vec::new();
                }
                let mut urls: Vec<_> = metainfo.tracker_tiers().into_iter().flatten().collect();
                urls.extend(state.tex_verified_trackers());
                urls
            }
        }
    }

    pub(super) async fn partial_persistence_error(&self) -> Option<String> {
        match self {
            Self::PendingMetadata { .. } => None,
            Self::V1(shared) => shared.lock().await.partial_persistence_error(),
            Self::V2(shared) => shared.lock().await.partial_persistence_error(),
        }
    }

    pub(super) async fn delete_payload(&self) -> Result<(), TorrentTaskRemoveError> {
        let result = match self {
            Self::PendingMetadata { .. } => Ok(()),
            Self::V1(shared) => {
                let file = shared.lock().await.file_manager.file().clone();
                crate::file_manager::payload_delete::delete_v1(&file).await
            }
            Self::V2(shared) => {
                let file = shared.lock().await.file_manager.file().clone();
                crate::file_manager::payload_delete::delete_v2(&file).await
            }
        };
        result.map_err(|error| TorrentTaskRemoveError::PayloadDeletionFailed(error.to_string()))
    }

    pub(super) async fn release_payload_reservations(&self) -> Result<(), TorrentTaskRemoveError> {
        if let Self::V2(shared) = self {
            let checkpoint = shared.lock().await.file_manager.checkpoint_copy();
            checkpoint
                .release_payload_reservations()
                .await
                .map_err(|error| {
                    TorrentTaskRemoveError::PayloadReservationReleaseFailed(error.to_string())
                })?;
        }
        Ok(())
    }
}

// Compatibility/startup boundaries can still provide the concrete state to custom
// worker callbacks. Manager operations above never expose a runtime mutex guard.
pub(super) async fn v1_identity(shared: &Mutex<SharedDownloadState>) -> String {
    shared.lock().await.file_manager.file().id.clone()
}

pub(super) async fn v1_is_private(shared: &Mutex<SharedDownloadState>) -> bool {
    shared.lock().await.file_manager.file().metainfo.private
}

pub(super) struct ManualPeerDelivery {
    sender: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    generation: watch::Sender<bool>,
}

impl ManualPeerDelivery {
    pub(super) fn new(
        sender: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
        generation: watch::Sender<bool>,
    ) -> Self {
        Self { sender, generation }
    }
    pub(super) async fn send(&self, peer: PeerInfo) -> bool {
        self.sender.send(vec![peer]).await.is_ok()
    }
    pub(super) fn belongs_to(&self, entry: &TorrentTaskEntry) -> bool {
        entry.shutdown.same_channel(&self.generation)
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn task_snapshot(
    id: String,
    status: TorrentTaskStatus,
    state: TorrentTaskState,
    started_at: u64,
    source_type: TorrentTaskSourceType,
    stop_reason: Option<TorrentTaskStopReason>,
    peer_diagnostics: Vec<TorrentPeerDiagnosticSnapshot>,
    tracker_telemetry: Option<TrackerTelemetry>,
) -> TorrentTaskSnapshot {
    match state {
        TorrentTaskState::PendingMetadata { name, .. } => TorrentTaskSnapshot {
            id,
            name,
            status,
            total_bytes: 0,
            downloaded_bytes: 0,
            uploaded_bytes: 0,
            left_bytes: 0,
            download_bytes_per_second: 0,
            upload_bytes_per_second: 0,
            started_at,
            download_path: None,
            source_type,
            verified_pieces: 0,
            selected_pieces: 0,
            connected_peers: 0,
            stop_reason,
            piece_size: 0,
            file_count: 0,
            private: false,
            protocol: "unknown",
            trackers: {
                let mut rows = Vec::new();
                apply_tracker_telemetry(&mut rows, tracker_telemetry.as_ref());
                append_discovery_sources(&mut rows, tracker_telemetry.as_ref(), false);
                rows
            },
            peers: Vec::new(),
            peer_diagnostics,
            files: Vec::new(),
        },
        TorrentTaskState::V1(shared_state) => {
            let mut shared_state = shared_state.lock().await;
            let (download_rate, upload_rate) = shared_state.sample_transfer_rates();
            let file = shared_state.file_manager.file();
            let name = file.metainfo.info.name.clone();
            let download_path = file.dir_path.as_deref().map(|directory| {
                PathBuf::from(directory)
                    .join(&name)
                    .to_string_lossy()
                    .into_owned()
            });
            let mut snapshot = task_snapshot_from_parts(
                id,
                name.clone(),
                status,
                file.total_size,
                file.downloaded,
                file.uploaded,
                file.left,
                download_rate,
                upload_rate,
                started_at,
                download_path,
                source_type,
                &file.selected_pieces,
                &file.verified_pieces,
                shared_state.active_peer_count(),
                stop_reason,
                file.metainfo.info.piece_length as u64,
                match &file.metainfo.info.file_info {
                    crate::metainfo::MetainfoFile::File(_) => 1,
                    crate::metainfo::MetainfoFile::Directory(directory) => directory.files.len(),
                },
                file.metainfo.private,
                if shared_state.hybrid_v2_metainfo().is_some() {
                    "hybrid"
                } else {
                    "v1"
                },
                peer_diagnostics,
            );
            let verified_trackers = shared_state.tex_verified_trackers();
            snapshot.trackers = file
                .metainfo
                .tracker_tiers()
                .into_iter()
                .flatten()
                .map(|url| TorrentTrackerSnapshot {
                    status: if verified_trackers.contains(&url) {
                        "working"
                    } else {
                        "not_contacted"
                    },
                    url: crate::tracker::tracker_manager::redact_tracker_url(&url),
                    ..empty_tracker_snapshot_fields()
                })
                .collect();
            append_runtime_trackers(&mut snapshot.trackers, &verified_trackers);
            apply_tracker_telemetry(&mut snapshot.trackers, tracker_telemetry.as_ref());
            append_discovery_sources(
                &mut snapshot.trackers,
                tracker_telemetry.as_ref(),
                file.metainfo.private,
            );
            snapshot.peers = shared_state.active_peer_details();
            snapshot.files = match &file.metainfo.info.file_info {
                crate::metainfo::MetainfoFile::File(info) => vec![TorrentFileSnapshot {
                    path: name,
                    size: info.length,
                }],
                crate::metainfo::MetainfoFile::Directory(directory) => directory
                    .files
                    .iter()
                    .map(|item| TorrentFileSnapshot {
                        path: item.path.join("/"),
                        size: item.length,
                    })
                    .collect(),
            };
            snapshot
        }
        TorrentTaskState::V2(shared_state) => {
            let mut shared_state = shared_state.lock().await;
            let (download_rate, upload_rate) = shared_state.sample_transfer_rates();
            let file = shared_state.file_manager.file();
            let name = file.metainfo.info.name.clone();
            let download_path = Some(
                file.download_directory
                    .join(&name)
                    .to_string_lossy()
                    .into_owned(),
            );
            let mut snapshot = task_snapshot_from_parts(
                id,
                name,
                status,
                file.total_size,
                file.downloaded,
                file.uploaded,
                file.left,
                download_rate,
                upload_rate,
                started_at,
                download_path,
                source_type,
                &file.selected_pieces,
                &file.verified_pieces,
                shared_state.active_peer_count(),
                stop_reason,
                file.metainfo.info.piece_length,
                file.metainfo.info.files.len(),
                file.metainfo.private,
                "v2",
                peer_diagnostics,
            );
            let verified_trackers = shared_state.tex_verified_trackers();
            snapshot.trackers = file
                .metainfo
                .tracker_tiers()
                .into_iter()
                .flatten()
                .map(|url| TorrentTrackerSnapshot {
                    status: if verified_trackers.contains(&url) {
                        "working"
                    } else {
                        "not_contacted"
                    },
                    url: crate::tracker::tracker_manager::redact_tracker_url(&url),
                    ..empty_tracker_snapshot_fields()
                })
                .collect();
            append_runtime_trackers(&mut snapshot.trackers, &verified_trackers);
            apply_tracker_telemetry(&mut snapshot.trackers, tracker_telemetry.as_ref());
            append_discovery_sources(
                &mut snapshot.trackers,
                tracker_telemetry.as_ref(),
                file.metainfo.private,
            );
            snapshot.peers = shared_state.active_peer_details();
            snapshot.files = file
                .metainfo
                .info
                .files
                .iter()
                .map(|item| TorrentFileSnapshot {
                    path: item.path.join("/"),
                    size: item.length,
                })
                .collect();
            snapshot
        }
    }
}

#[cfg(test)]
mod tests;
