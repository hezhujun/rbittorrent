use axum::{
    Json,
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
};
use rbittorrent::task_manager::{
    TorrentFileSnapshot, TorrentPeerDiagnosticSnapshot, TorrentPeerSnapshot,
    TorrentTaskRemoveError, TorrentTaskSnapshot, TorrentTaskSourceType, TorrentTaskStatus,
    TorrentTrackerSnapshot,
};
use rbittorrent::task_stop_store::TorrentTaskStopReason;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::ApiError;
use crate::state::AppState;

#[derive(Deserialize)]
pub(crate) struct AddTorrentRequest {
    pub(crate) source: String,
}

#[derive(Deserialize)]
pub(crate) struct AddPeerRequest {
    pub(crate) peer: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AddTorrentResponse {
    id: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TorrentSummary {
    id: String,
    name: String,
    status: TorrentStatus,
    total_bytes: u64,
    downloaded_bytes: u64,
    uploaded_bytes: u64,
    left_bytes: u64,
    download_bytes_per_second: u64,
    upload_bytes_per_second: u64,
    verified_pieces: usize,
    selected_pieces: usize,
    connected_peers: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_reason: Option<TorrentTaskStopReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_attempt: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_retry_at: Option<u64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TorrentDetail {
    #[serde(flatten)]
    summary: TorrentSummary,
    started_at: u64,
    download_path: Option<String>,
    source_type: TorrentTaskSourceType,
    piece_size: u64,
    file_count: usize,
    private: bool,
    protocol: &'static str,
    trackers: Vec<TorrentTrackerSnapshot>,
    peers: Vec<TorrentPeerSnapshot>,
    peer_diagnostics: Vec<TorrentPeerDiagnosticSnapshot>,
    files: Vec<TorrentFileSnapshot>,
}

impl From<TorrentTaskSnapshot> for TorrentDetail {
    fn from(snapshot: TorrentTaskSnapshot) -> Self {
        Self {
            started_at: snapshot.started_at,
            download_path: snapshot.download_path.clone(),
            source_type: snapshot.source_type,
            piece_size: snapshot.piece_size,
            file_count: snapshot.file_count,
            private: snapshot.private,
            protocol: snapshot.protocol,
            trackers: snapshot.trackers.clone(),
            peers: snapshot.peers.clone(),
            peer_diagnostics: snapshot.peer_diagnostics.clone(),
            files: snapshot.files.clone(),
            summary: snapshot.into(),
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum TorrentStatus {
    ResolvingMetadata,
    WaitingForRetry,
    Running,
    Stopping,
    Stopped,
    Completed,
    Failed,
}

impl From<TorrentTaskSnapshot> for TorrentSummary {
    fn from(snapshot: TorrentTaskSnapshot) -> Self {
        let (status, error, retry_attempt, next_retry_at) = match snapshot.status {
            TorrentTaskStatus::ResolvingMetadata => {
                (TorrentStatus::ResolvingMetadata, None, None, None)
            }
            TorrentTaskStatus::WaitingForRetry {
                attempt,
                next_retry_at,
                last_error,
            } => (
                TorrentStatus::WaitingForRetry,
                Some(last_error),
                Some(attempt),
                Some(next_retry_at),
            ),
            TorrentTaskStatus::Running => (TorrentStatus::Running, None, None, None),
            TorrentTaskStatus::Stopping => (TorrentStatus::Stopping, None, None, None),
            TorrentTaskStatus::Stopped => (TorrentStatus::Stopped, None, None, None),
            TorrentTaskStatus::Completed => (TorrentStatus::Completed, None, None, None),
            TorrentTaskStatus::Failed { error } => (TorrentStatus::Failed, Some(error), None, None),
        };
        Self {
            id: snapshot.id,
            name: snapshot.name,
            status,
            total_bytes: snapshot.total_bytes,
            downloaded_bytes: snapshot.downloaded_bytes,
            uploaded_bytes: snapshot.uploaded_bytes,
            left_bytes: snapshot.left_bytes,
            download_bytes_per_second: snapshot.download_bytes_per_second,
            upload_bytes_per_second: snapshot.upload_bytes_per_second,
            verified_pieces: snapshot.verified_pieces,
            selected_pieces: snapshot.selected_pieces,
            connected_peers: snapshot.connected_peers,
            stop_reason: snapshot.stop_reason,
            error,
            retry_attempt,
            next_retry_at,
        }
    }
}

pub(crate) async fn list_torrents(State(state): State<AppState>) -> Json<Vec<TorrentSummary>> {
    let torrents = state
        .torrent_manager
        .list()
        .await
        .into_iter()
        .map(TorrentSummary::from)
        .collect();
    Json(torrents)
}

pub(crate) async fn get_torrent(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<TorrentDetail>, ApiError> {
    let snapshot = state
        .torrent_manager
        .get(&id)
        .await
        .ok_or_else(ApiError::task_not_found)?;
    Ok(Json(TorrentDetail::from(snapshot)))
}

pub(crate) async fn add_torrent(
    State(state): State<AppState>,
    Json(request): Json<AddTorrentRequest>,
) -> Result<(StatusCode, Json<AddTorrentResponse>), ApiError> {
    if request.source.trim().is_empty() {
        return Err(ApiError::invalid_source());
    }
    let _managed_task_guard = state.managed_task_lock.lock().await;
    let id = state
        .torrent_manager
        .add_torrent(request.source, state.download_directory)
        .await
        .map_err(ApiError::torrent_start_failed)?;
    Ok((StatusCode::CREATED, Json(AddTorrentResponse { id })))
}

pub(crate) async fn upload_torrent(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<AddTorrentResponse>), ApiError> {
    let is_torrent = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| {
            value
                .trim()
                .eq_ignore_ascii_case("application/x-bittorrent")
        });
    if !is_torrent {
        return Err(ApiError::unsupported_media_type("application/x-bittorrent"));
    }
    if body.is_empty() {
        return Err(ApiError::invalid_torrent_file(
            "torrent file must not be empty".to_owned(),
        ));
    }
    let document = rbittorrent::metainfo::MetainfoDocument::parse(&body)
        .map_err(|error| ApiError::invalid_torrent_file(error.to_string()))?;
    let is_v2 = matches!(
        &document,
        rbittorrent::metainfo::MetainfoDocument::V2 { .. }
    );
    let name = match &document {
        rbittorrent::metainfo::MetainfoDocument::V1 { metainfo, .. } => metainfo.info.name.clone(),
        rbittorrent::metainfo::MetainfoDocument::V2 { metainfo, .. } => metainfo.info.name.clone(),
        rbittorrent::metainfo::MetainfoDocument::Hybrid { metainfo_v1, .. } => {
            metainfo_v1.info.name.clone()
        }
    };
    let persistent_id = document.identity().persistent_id();
    let _managed_task_guard = state.managed_task_lock.lock().await;
    let uploads = state.download_directory.join(".rbittorrent/uploads");
    tokio::fs::create_dir_all(&uploads)
        .await
        .map_err(|error| ApiError::torrent_start_failed(error.to_string()))?;
    let file_name = format!("{}.torrent", hex::encode(Sha256::digest(&body)));
    let path = uploads.join(&file_name);
    tokio::fs::write(&path, &body)
        .await
        .map_err(|error| ApiError::torrent_start_failed(error.to_string()))?;
    let relative_path = format!("uploads/{file_name}");
    let previous_source = state
        .managed_sources
        .replace(persistent_id.clone(), relative_path.clone())
        .await
        .map_err(|error| ApiError::managed_source_failed(error.to_string()))?;
    let source = path.to_string_lossy().into_owned();
    let start = state
        .torrent_manager
        .add_torrent_file(
            persistent_id.clone(),
            name,
            source,
            state.download_directory,
            is_v2,
        )
        .await;
    let id = match start {
        Ok(id) => id,
        Err(error) => {
            state
                .managed_sources
                .rollback_replace(&persistent_id, &relative_path, previous_source)
                .await
                .map_err(|rollback_error| {
                    ApiError::managed_source_failed(format!(
                        "torrent start failed: {error}; managed source rollback failed: {rollback_error}"
                    ))
                })?;
            return Err(ApiError::torrent_start_failed(error));
        }
    };
    Ok((StatusCode::CREATED, Json(AddTorrentResponse { id })))
}

pub(crate) async fn stop_torrent(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    require_json_content_type(&headers)?;
    let _managed_task_guard = state.managed_task_lock.lock().await;
    state
        .torrent_manager
        .stop(&id)
        .await
        .map_err(ApiError::from_stop_error)?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn stop_all_torrents(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    require_json_content_type(&headers)?;
    let _managed_task_guard = state.managed_task_lock.lock().await;
    let errors = state.torrent_manager.stop_all().await;
    if errors.is_empty() {
        Ok(StatusCode::NO_CONTENT)
    } else {
        let message = errors
            .into_iter()
            .map(|(id, error)| format!("{id}: {error}"))
            .collect::<Vec<_>>()
            .join("; ");
        Err(ApiError::stop_all_failed(message))
    }
}

pub(crate) async fn restart_torrent(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    require_json_content_type(&headers)?;
    let _managed_task_guard = state.managed_task_lock.lock().await;
    state
        .torrent_manager
        .restart(&id, state.download_directory)
        .await
        .map_err(ApiError::from_restart_error)?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn restart_all_torrents(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    require_json_content_type(&headers)?;
    let _managed_task_guard = state.managed_task_lock.lock().await;
    let errors = state
        .torrent_manager
        .restart_all(state.download_directory.clone())
        .await;
    if errors.is_empty() {
        Ok(StatusCode::NO_CONTENT)
    } else {
        let message = errors
            .into_iter()
            .map(|(id, error)| format!("{id}: {error}"))
            .collect::<Vec<_>>()
            .join("; ");
        Err(ApiError::restart_all_failed(message))
    }
}

pub(crate) async fn add_torrent_peer(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    require_json_content_type(&headers)?;
    let request = serde_json::from_slice::<AddPeerRequest>(&body)
        .map_err(|error| ApiError::invalid_peer_request(error.to_string()))?;
    state
        .torrent_manager
        .add_manual_peer(&id, &request.peer)
        .await
        .map_err(ApiError::from_peer_error)?;
    Ok(StatusCode::ACCEPTED)
}

fn require_json_content_type(headers: &HeaderMap) -> Result<(), ApiError> {
    let is_json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if is_json {
        Ok(())
    } else {
        Err(ApiError::unsupported_media_type("application/json"))
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct RemoveOptions {
    #[serde(default)]
    delete_files: bool,
}

pub(crate) async fn remove_torrent(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(options): Query<RemoveOptions>,
) -> Result<StatusCode, ApiError> {
    let _managed_task_guard = state.managed_task_lock.lock().await;
    // A short-lived task may be removed before the periodic harvest runs.
    if let Err(error) = state.collect_discovered_trackers().await {
        tracing::warn!(%error, "failed to save discovered trackers before task removal");
    }
    let manager_removed = match state
        .torrent_manager
        .remove_with_files(&id, options.delete_files)
        .await
    {
        Ok(()) => true,
        Err(TorrentTaskRemoveError::NotFound) => false,
        Err(error) => return Err(ApiError::from_remove_error(error)),
    };
    let artifacts_removed = state
        .cleanup_removed_managed_task(&id)
        .await
        .map_err(|error| ApiError::managed_source_failed(error.to_string()))?;
    if manager_removed || artifacts_removed {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::task_not_found())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_snapshot_uses_camel_case_api_fields() {
        let value = serde_json::to_value(TorrentPeerSnapshot {
            address: "127.0.0.1:6881".to_owned(),
            peer_id: "00".repeat(20),
            ..Default::default()
        })
        .unwrap();
        assert!(value.get("peerId").is_some());
        assert!(value.get("peer_id").is_none());
    }

    #[test]
    fn failed_task_uses_stable_status_and_separate_error() {
        let summary = TorrentSummary::from(TorrentTaskSnapshot {
            id: "example".to_owned(),
            name: "example.iso".to_owned(),
            status: TorrentTaskStatus::Failed {
                error: "peer connection failed".to_owned(),
            },
            total_bytes: 100,
            downloaded_bytes: 40,
            uploaded_bytes: 7,
            left_bytes: 60,
            download_bytes_per_second: 11,
            upload_bytes_per_second: 3,
            started_at: 1_700_000_000,
            download_path: Some("/downloads/example.iso".to_owned()),
            source_type: TorrentTaskSourceType::TorrentFile,
            verified_pieces: 0,
            selected_pieces: 1,
            connected_peers: 2,
            stop_reason: None,
            piece_size: 16,
            file_count: 1,
            private: false,
            protocol: "v1",
            trackers: Vec::new(),
            peers: Vec::new(),
            peer_diagnostics: Vec::new(),
            files: Vec::new(),
        });

        assert_eq!(
            serde_json::to_value(summary).unwrap(),
            serde_json::json!({
                "id": "example",
                "name": "example.iso",
                "status": "failed",
                "totalBytes": 100,
                "downloadedBytes": 40,
                "uploadedBytes": 7,
                "leftBytes": 60,
                "downloadBytesPerSecond": 11,
                "uploadBytesPerSecond": 3,
                "verifiedPieces": 0,
                "selectedPieces": 1,
                "connectedPeers": 2,
                "error": "peer connection failed"
            })
        );
    }

    #[test]
    fn resolving_metadata_task_has_stable_status_without_error() {
        let summary = TorrentSummary::from(TorrentTaskSnapshot {
            id: "000102".to_owned(),
            name: "Learning Torrent".to_owned(),
            status: TorrentTaskStatus::ResolvingMetadata,
            total_bytes: 0,
            downloaded_bytes: 0,
            uploaded_bytes: 0,
            left_bytes: 0,
            download_bytes_per_second: 0,
            upload_bytes_per_second: 0,
            started_at: 1_700_000_000,
            download_path: None,
            source_type: TorrentTaskSourceType::Magnet,
            verified_pieces: 0,
            selected_pieces: 0,
            connected_peers: 0,
            stop_reason: None,
            piece_size: 0,
            file_count: 0,
            private: false,
            protocol: "unknown",
            trackers: Vec::new(),
            peers: Vec::new(),
            peer_diagnostics: Vec::new(),
            files: Vec::new(),
        });

        assert_eq!(
            serde_json::to_value(summary).unwrap()["status"],
            "resolving_metadata"
        );
    }

    #[test]
    fn stopped_task_exposes_its_persisted_reason() {
        let mut snapshot = TorrentTaskSnapshot {
            id: "example".to_owned(),
            name: "example.iso".to_owned(),
            status: TorrentTaskStatus::Stopped,
            total_bytes: 1,
            downloaded_bytes: 0,
            uploaded_bytes: 0,
            left_bytes: 1,
            download_bytes_per_second: 0,
            upload_bytes_per_second: 0,
            started_at: 1,
            download_path: Some("/downloads/example.iso".to_owned()),
            source_type: TorrentTaskSourceType::TorrentFile,
            verified_pieces: 0,
            selected_pieces: 1,
            connected_peers: 0,
            stop_reason: Some(TorrentTaskStopReason::ServiceShutdown),
            piece_size: 1,
            file_count: 1,
            private: false,
            protocol: "v1",
            trackers: Vec::new(),
            peers: Vec::new(),
            peer_diagnostics: Vec::new(),
            files: Vec::new(),
        };

        let summary = serde_json::to_value(TorrentSummary::from(snapshot.clone())).unwrap();
        assert_eq!(summary["stopReason"], "service_shutdown");

        snapshot.stop_reason = Some(TorrentTaskStopReason::UserStopped);
        let summary = serde_json::to_value(TorrentSummary::from(snapshot)).unwrap();
        assert_eq!(summary["stopReason"], "user_stopped");
    }

    #[test]
    fn waiting_retry_task_exposes_schedule_and_last_error() {
        let summary = TorrentSummary::from(TorrentTaskSnapshot {
            id: "000102".to_owned(),
            name: "Learning Torrent".to_owned(),
            status: TorrentTaskStatus::WaitingForRetry {
                attempt: 2,
                next_retry_at: 1_700_000_060,
                last_error: "early eof".to_owned(),
            },
            total_bytes: 0,
            downloaded_bytes: 0,
            uploaded_bytes: 0,
            left_bytes: 0,
            download_bytes_per_second: 0,
            upload_bytes_per_second: 0,
            started_at: 1_700_000_000,
            download_path: None,
            source_type: TorrentTaskSourceType::Magnet,
            verified_pieces: 0,
            selected_pieces: 0,
            connected_peers: 0,
            stop_reason: None,
            piece_size: 0,
            file_count: 0,
            private: false,
            protocol: "unknown",
            trackers: Vec::new(),
            peers: Vec::new(),
            peer_diagnostics: Vec::new(),
            files: Vec::new(),
        });

        let value = serde_json::to_value(summary).unwrap();
        assert_eq!(value["status"], "waiting_for_retry");
        assert_eq!(value["retryAttempt"], 2);
        assert_eq!(value["nextRetryAt"], 1_700_000_060_u64);
        assert_eq!(value["error"], "early eof");
    }
}
