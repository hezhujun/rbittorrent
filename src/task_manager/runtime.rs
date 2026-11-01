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

/// Owned read model captured under one runtime lock. It carries no storage object,
/// bitmap, live guard, or operation that can mutate a running download.
pub(super) struct RuntimeQuerySnapshot {
    pub(super) name: String,
    pub(super) total_bytes: u64,
    pub(super) downloaded_bytes: u64,
    pub(super) uploaded_bytes: u64,
    pub(super) left_bytes: u64,
    pub(super) rates: (u64, u64),
    pub(super) download_path: Option<String>,
    pub(super) verified_pieces: usize,
    pub(super) selected_pieces: usize,
    pub(super) connected_peers: usize,
    pub(super) piece_size: u64,
    pub(super) private: bool,
    pub(super) protocol: &'static str,
    pub(super) trackers: Vec<String>,
    pub(super) verified_trackers: Vec<String>,
    pub(super) peers: Vec<TorrentPeerSnapshot>,
    pub(super) files: Vec<TorrentFileSnapshot>,
}

fn piece_counts(selected: &[bool], verified: &[bool]) -> (usize, usize) {
    (
        selected.iter().filter(|selected| **selected).count(),
        selected
            .iter()
            .zip(verified)
            .filter(|(selected, verified)| **selected && **verified)
            .count(),
    )
}

fn file_completed_bytes(start: u64, size: u64, piece_size: u64, verified: &[bool]) -> u64 {
    if piece_size == 0 || size == 0 {
        return 0;
    }
    let end = start.saturating_add(size);
    let first = start / piece_size;
    let last = (end - 1) / piece_size;
    (first..=last.min(verified.len().saturating_sub(1) as u64))
        .filter(|&index| verified.get(index as usize) == Some(&true))
        .map(|index| {
            end.min(index.saturating_add(1).saturating_mul(piece_size))
                .saturating_sub(start.max(index.saturating_mul(piece_size)))
        })
        .sum()
}

impl TorrentTaskState {
    pub(super) async fn query_snapshot(&self) -> RuntimeQuerySnapshot {
        match self {
            Self::PendingMetadata { name, .. } => RuntimeQuerySnapshot {
                name: name.clone(),
                total_bytes: 0,
                downloaded_bytes: 0,
                uploaded_bytes: 0,
                left_bytes: 0,
                rates: (0, 0),
                download_path: None,
                verified_pieces: 0,
                selected_pieces: 0,
                connected_peers: 0,
                piece_size: 0,
                private: false,
                protocol: "unknown",
                trackers: Vec::new(),
                verified_trackers: Vec::new(),
                peers: Vec::new(),
                files: Vec::new(),
            },
            Self::V1(shared) => {
                let mut state = shared.lock().await;
                let rates = state.sample_transfer_rates();
                let file = state.file_manager.file();
                let name = file.metainfo.info.name.clone();
                let download_path = file.dir_path.as_deref().map(|directory| {
                    PathBuf::from(directory)
                        .join(&name)
                        .to_string_lossy()
                        .into_owned()
                });
                let (selected_pieces, verified_pieces) =
                    piece_counts(&file.selected_pieces, &file.verified_pieces);
                let mut offset = 0;
                let files = match &file.metainfo.info.file_info {
                    crate::metainfo::MetainfoFile::File(info) => vec![TorrentFileSnapshot {
                        path: name.clone(),
                        size: info.length,
                        completed_bytes: file_completed_bytes(
                            0,
                            info.length,
                            file.metainfo.info.piece_length as u64,
                            &file.verified_pieces,
                        ),
                    }],
                    crate::metainfo::MetainfoFile::Directory(directory) => directory
                        .files
                        .iter()
                        .map(|entry| {
                            let completed_bytes = file_completed_bytes(
                                offset,
                                entry.length,
                                file.metainfo.info.piece_length as u64,
                                &file.verified_pieces,
                            );
                            offset += entry.length;
                            TorrentFileSnapshot {
                                path: entry.path.join("/"),
                                size: entry.length,
                                completed_bytes,
                            }
                        })
                        .collect(),
                };
                RuntimeQuerySnapshot {
                    name,
                    total_bytes: file.total_size,
                    downloaded_bytes: file.downloaded,
                    uploaded_bytes: file.uploaded,
                    left_bytes: file.left,
                    rates,
                    download_path,
                    verified_pieces,
                    selected_pieces,
                    connected_peers: state.active_peer_count(),
                    piece_size: file.metainfo.info.piece_length as u64,
                    private: file.metainfo.private,
                    protocol: if state.hybrid_v2_metainfo().is_some() {
                        "hybrid"
                    } else {
                        "v1"
                    },
                    trackers: file
                        .metainfo
                        .tracker_tiers()
                        .into_iter()
                        .flatten()
                        .collect(),
                    verified_trackers: state.tex_verified_trackers(),
                    peers: state.active_peer_details(),
                    files,
                }
            }
            Self::V2(shared) => {
                let mut state = shared.lock().await;
                let rates = state.sample_transfer_rates();
                let file = state.file_manager.file();
                let name = file.metainfo.info.name.clone();
                let download_path = Some(
                    file.download_directory
                        .join(&name)
                        .to_string_lossy()
                        .into_owned(),
                );
                let (selected_pieces, verified_pieces) =
                    piece_counts(&file.selected_pieces, &file.verified_pieces);
                RuntimeQuerySnapshot {
                    name,
                    total_bytes: file.total_size,
                    downloaded_bytes: file.downloaded,
                    uploaded_bytes: file.uploaded,
                    left_bytes: file.left,
                    rates,
                    download_path,
                    verified_pieces,
                    selected_pieces,
                    connected_peers: state.active_peer_count(),
                    piece_size: file.metainfo.info.piece_length,
                    private: file.metainfo.private,
                    protocol: "v2",
                    trackers: file
                        .metainfo
                        .tracker_tiers()
                        .into_iter()
                        .flatten()
                        .collect(),
                    verified_trackers: state.tex_verified_trackers(),
                    peers: state.active_peer_details(),
                    files: file
                        .metainfo
                        .info
                        .files
                        .iter()
                        .scan(0u64, |offset, entry| {
                            let piece_size = file.metainfo.info.piece_length;
                            let completed_bytes = file_completed_bytes(
                                *offset,
                                entry.length,
                                piece_size,
                                &file.verified_pieces,
                            );
                            *offset += entry.length.div_ceil(piece_size) * piece_size;
                            Some(TorrentFileSnapshot {
                                path: entry.path.join("/"),
                                size: entry.length,
                                completed_bytes,
                            })
                        })
                        .collect(),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[test]
fn file_progress_intersections() {
    assert_eq!(file_completed_bytes(3, 6, 4, &[true, false, true]), 2);
    assert_eq!(file_completed_bytes(4, 3, 4, &[false, true]), 3);
    assert_eq!(file_completed_bytes(0, 0, 4, &[true]), 0);
    assert_eq!(file_completed_bytes(0, 3, 4, &[]), 0);
}
