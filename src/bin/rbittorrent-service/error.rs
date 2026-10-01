use axum::{Json, http::StatusCode, response::IntoResponse};
use rbittorrent::task_manager::{
    TorrentTaskPeerError, TorrentTaskRemoveError, TorrentTaskRestartError, TorrentTaskStopError,
};
use serde::Serialize;

#[derive(Debug)]
pub(crate) struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

#[derive(Serialize)]
struct ErrorResponse {
    error: ErrorDetails,
}

#[derive(Serialize)]
struct ErrorDetails {
    code: &'static str,
    message: String,
}

impl ApiError {
    pub(crate) fn startup_recovery_in_progress() -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: "startup_recovery_in_progress",
            message: "Startup recovery is in progress; reads and Stop remain available".into(),
        }
    }

    pub(crate) fn dht_node_busy() -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: "dht_node_busy",
            message: "Four node verifications are already running; try again shortly".into(),
        }
    }
    pub(crate) fn from_add_node_error(error: rbittorrent::dht::manual_node::AddNodeError) -> Self {
        use rbittorrent::dht::manual_node::AddNodeError;
        let (status, code, message) = match error {
            AddNodeError::InvalidAddress => (
                StatusCode::BAD_REQUEST,
                "invalid_dht_node",
                "Enter a usable IP:UDP-port, [IPv6]:UDP-port or hostname:UDP-port",
            ),
            AddNodeError::NoUsableAddress => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "dht_node_unresolved",
                "No usable address could be resolved for this DHT node",
            ),
            AddNodeError::Unavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "discovery_unavailable",
                "DHT runtime is not running",
            ),
            AddNodeError::Unresponsive => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "dht_node_unresponsive",
                "Node did not return a valid DHT find_node response",
            ),
            AddNodeError::NotRetained => (
                StatusCode::CONFLICT,
                "dht_node_not_retained",
                "Node responded but was not retained by the routing table (full bucket or local node ID)",
            ),
            AddNodeError::TimedOut => (
                StatusCode::GATEWAY_TIMEOUT,
                "dht_node_timeout",
                "DHT node verification exceeded its eight-second budget",
            ),
        };
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    pub(crate) fn discovery_failed(message: String) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "discovery_unavailable",
            message,
        }
    }
    pub(crate) fn invalid_settings(message: String) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_settings",
            message,
        }
    }
    pub(crate) fn invalid_source() -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_source",
            message: "source must not be blank".to_owned(),
        }
    }

    pub(crate) fn from_upload_error(error: crate::application::upload::UploadTorrentError) -> Self {
        use crate::application::upload::UploadTorrentError;
        match error {
            UploadTorrentError::InvalidFile(message) => Self::invalid_torrent_file(message),
            UploadTorrentError::StartFailed(message) => Self::torrent_start_failed(message),
            UploadTorrentError::SourceFailed(message) => Self::managed_source_failed(message),
            UploadTorrentError::RollbackFailed { start, rollback } => {
                Self::managed_source_failed(format!(
                    "torrent start failed: {start}; managed source rollback failed: {rollback}"
                ))
            }
        }
    }

    pub(crate) fn invalid_torrent_file(message: String) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_torrent_file",
            message,
        }
    }

    pub(crate) fn invalid_peer_request(message: String) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_peer_request",
            message,
        }
    }

    pub(crate) fn unsupported_media_type(expected: &'static str) -> Self {
        Self {
            status: StatusCode::UNSUPPORTED_MEDIA_TYPE,
            code: "unsupported_media_type",
            message: format!("Content-Type must be {expected}"),
        }
    }

    pub(crate) fn invalid_host() -> Self {
        Self {
            status: StatusCode::MISDIRECTED_REQUEST,
            code: "invalid_host",
            message: "Host must identify a loopback address".to_owned(),
        }
    }

    pub(crate) fn unauthorized() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            code: "unauthorized",
            message: "Login required".to_owned(),
        }
    }

    pub(crate) fn invalid_password() -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_password",
            message: "New password must not be empty".to_owned(),
        }
    }

    pub(crate) fn incorrect_current_password() -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code: "incorrect_current_password",
            message: "Current password is incorrect".to_owned(),
        }
    }

    pub(crate) fn auth_update_failed(message: String) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "auth_update_failed",
            message: format!("Could not save the new password: {message}"),
        }
    }

    pub(crate) fn torrent_start_failed(message: String) -> Self {
        Self {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "torrent_start_failed",
            message,
        }
    }

    pub(crate) fn managed_source_failed(message: String) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "managed_source_failed",
            message,
        }
    }

    pub(crate) fn task_not_found() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "task_not_found",
            message: "torrent task was not found".to_owned(),
        }
    }

    pub(crate) fn from_stop_error(error: TorrentTaskStopError) -> Self {
        let (status, code) = match &error {
            TorrentTaskStopError::NotFound => return Self::task_not_found(),
            TorrentTaskStopError::NotRunning => (StatusCode::CONFLICT, "task_not_running"),
            TorrentTaskStopError::PendingStatePersistenceFailed(_)
            | TorrentTaskStopError::StopReasonPersistenceFailed(_)
            | TorrentTaskStopError::CheckpointFailed(_)
            | TorrentTaskStopError::WorkerFailed(_)
            | TorrentTaskStopError::ShutdownReceiverDropped => {
                (StatusCode::INTERNAL_SERVER_ERROR, "task_stop_failed")
            }
        };
        Self {
            status,
            code,
            message: error.to_string(),
        }
    }

    pub(crate) fn stop_all_failed(message: String) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "stop_all_failed",
            message,
        }
    }

    pub(crate) fn restart_all_failed(message: String) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "restart_all_failed",
            message,
        }
    }

    pub(crate) fn from_remove_torrent_error(
        error: crate::application::remove::RemoveTorrentError,
    ) -> Self {
        match error {
            crate::application::remove::RemoveTorrentError::Task(error) => {
                Self::from_remove_error(error)
            }
            crate::application::remove::RemoveTorrentError::Source(error) => {
                Self::managed_source_failed(error)
            }
        }
    }

    pub(crate) fn from_remove_error(error: TorrentTaskRemoveError) -> Self {
        match error {
            TorrentTaskRemoveError::NotFound => Self::task_not_found(),
            TorrentTaskRemoveError::Active => Self {
                status: StatusCode::CONFLICT,
                code: "task_active",
                message: error.to_string(),
            },
            TorrentTaskRemoveError::PendingStatePersistenceFailed(_)
            | TorrentTaskRemoveError::StopReasonPersistenceFailed(_)
            | TorrentTaskRemoveError::PayloadReservationReleaseFailed(_)
            | TorrentTaskRemoveError::PayloadDeletionFailed(_) => Self {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "task_remove_failed",
                message: error.to_string(),
            },
        }
    }

    pub(crate) fn from_restart_error(error: TorrentTaskRestartError) -> Self {
        let (status, code) = match &error {
            TorrentTaskRestartError::NotFound => return Self::task_not_found(),
            TorrentTaskRestartError::Active => (StatusCode::CONFLICT, "task_active"),
            TorrentTaskRestartError::SourceUnavailable => {
                (StatusCode::CONFLICT, "task_source_unavailable")
            }
            TorrentTaskRestartError::StartFailed(_) => {
                (StatusCode::UNPROCESSABLE_ENTITY, "torrent_restart_failed")
            }
        };
        Self {
            status,
            code,
            message: error.to_string(),
        }
    }

    pub(crate) fn from_peer_error(error: TorrentTaskPeerError) -> Self {
        let (status, code) = match &error {
            TorrentTaskPeerError::NotFound => return Self::task_not_found(),
            TorrentTaskPeerError::NotRunning => (StatusCode::CONFLICT, "task_not_running"),
            TorrentTaskPeerError::UnsupportedProtocol => {
                (StatusCode::CONFLICT, "manual_peer_unsupported")
            }
            TorrentTaskPeerError::InvalidPeerEndpoint(_) => {
                (StatusCode::BAD_REQUEST, "invalid_peer_endpoint")
            }
            TorrentTaskPeerError::PersistenceFailed => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "manual_peer_persistence_failed",
            ),
            TorrentTaskPeerError::PeerQueueClosed => {
                (StatusCode::SERVICE_UNAVAILABLE, "peer_queue_closed")
            }
        };
        Self {
            status,
            code,
            message: error.to_string(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        (
            self.status,
            Json(ErrorResponse {
                error: ErrorDetails {
                    code: self.code,
                    message: self.message,
                },
            }),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_torrent_errors_keep_http_contract_and_both_rollback_causes() {
        use crate::application::upload::UploadTorrentError;
        for (error, status, code, message) in [
            (
                UploadTorrentError::InvalidFile("invalid metadata".into()),
                StatusCode::BAD_REQUEST,
                "invalid_torrent_file",
                "invalid metadata",
            ),
            (
                UploadTorrentError::StartFailed("registration failed".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
                "torrent_start_failed",
                "registration failed",
            ),
            (
                UploadTorrentError::SourceFailed("disk full".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
                "managed_source_failed",
                "disk full",
            ),
            (
                UploadTorrentError::RollbackFailed {
                    start: "registration failed".into(),
                    rollback: "disk full".into(),
                },
                StatusCode::INTERNAL_SERVER_ERROR,
                "managed_source_failed",
                "torrent start failed: registration failed; managed source rollback failed: disk full",
            ),
        ] {
            let error = ApiError::from_upload_error(error);
            assert_eq!(error.status, status);
            assert_eq!(error.code, code);
            assert_eq!(error.message, message);
        }
    }

    #[test]
    fn stop_errors_map_to_stable_http_statuses_and_codes() {
        let not_found = ApiError::from_stop_error(TorrentTaskStopError::NotFound);
        assert_eq!(not_found.status, StatusCode::NOT_FOUND);
        assert_eq!(not_found.code, "task_not_found");

        let not_running = ApiError::from_stop_error(TorrentTaskStopError::NotRunning);
        assert_eq!(not_running.status, StatusCode::CONFLICT);
        assert_eq!(not_running.code, "task_not_running");

        let internal = ApiError::from_stop_error(TorrentTaskStopError::ShutdownReceiverDropped);
        assert_eq!(internal.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(internal.code, "task_stop_failed");

        let worker =
            ApiError::from_stop_error(TorrentTaskStopError::WorkerFailed("panic fixture".into()));
        assert_eq!(worker.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(worker.code, "task_stop_failed");
        assert_eq!(worker.message, "metadata worker failed: panic fixture");

        let persistence = ApiError::from_stop_error(
            TorrentTaskStopError::PendingStatePersistenceFailed("disk full".to_owned()),
        );
        assert_eq!(persistence.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(persistence.code, "task_stop_failed");

        let batch = ApiError::stop_all_failed("first: checkpoint failed".to_owned());
        assert_eq!(batch.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(batch.code, "stop_all_failed");
        assert_eq!(batch.message, "first: checkpoint failed");

        let restart_batch = ApiError::restart_all_failed("first: source missing".to_owned());
        assert_eq!(restart_batch.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(restart_batch.code, "restart_all_failed");
        assert_eq!(restart_batch.message, "first: source missing");
    }

    #[test]
    fn remove_errors_map_to_stable_http_statuses_and_codes() {
        let not_found = ApiError::from_remove_error(TorrentTaskRemoveError::NotFound);
        assert_eq!(not_found.status, StatusCode::NOT_FOUND);
        assert_eq!(not_found.code, "task_not_found");

        let active = ApiError::from_remove_error(TorrentTaskRemoveError::Active);
        assert_eq!(active.status, StatusCode::CONFLICT);
        assert_eq!(active.code, "task_active");

        let persistence = ApiError::from_remove_error(
            TorrentTaskRemoveError::PendingStatePersistenceFailed("disk full".to_owned()),
        );
        assert_eq!(persistence.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(persistence.code, "task_remove_failed");

        let reservation = ApiError::from_remove_error(
            TorrentTaskRemoveError::PayloadReservationReleaseFailed("permission denied".to_owned()),
        );
        assert_eq!(reservation.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(reservation.code, "task_remove_failed");
    }

    #[test]
    fn restart_errors_map_to_stable_http_statuses_and_codes() {
        let active = ApiError::from_restart_error(TorrentTaskRestartError::Active);
        assert_eq!(
            (active.status, active.code),
            (StatusCode::CONFLICT, "task_active")
        );

        let unavailable = ApiError::from_restart_error(TorrentTaskRestartError::SourceUnavailable);
        assert_eq!(
            (unavailable.status, unavailable.code),
            (StatusCode::CONFLICT, "task_source_unavailable")
        );

        let failed =
            ApiError::from_restart_error(TorrentTaskRestartError::StartFailed("broken".to_owned()));
        assert_eq!(
            (failed.status, failed.code),
            (StatusCode::UNPROCESSABLE_ENTITY, "torrent_restart_failed")
        );
    }

    #[test]
    fn manual_peer_errors_map_to_stable_http_statuses_and_codes() {
        let invalid = ApiError::from_peer_error(TorrentTaskPeerError::InvalidPeerEndpoint(
            "bad peer".to_owned(),
        ));
        assert_eq!(
            (invalid.status, invalid.code),
            (StatusCode::BAD_REQUEST, "invalid_peer_endpoint")
        );

        let unsupported = ApiError::from_peer_error(TorrentTaskPeerError::UnsupportedProtocol);
        assert_eq!(
            (unsupported.status, unsupported.code),
            (StatusCode::CONFLICT, "manual_peer_unsupported")
        );

        let closed = ApiError::from_peer_error(TorrentTaskPeerError::PeerQueueClosed);
        assert_eq!(
            (closed.status, closed.code),
            (StatusCode::SERVICE_UNAVAILABLE, "peer_queue_closed")
        );
    }
}
