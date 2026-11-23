use axum::{
    Json, Router,
    body::Body,
    extract::{Request, State},
    http::{header, uri::Authority},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};

use crate::state::AppState;
use crate::torrents::{
    add_torrent, add_torrent_peer, get_torrent, list_torrents, remove_torrent,
    restart_all_torrents, restart_torrent, stop_all_torrents, stop_torrent, upload_torrent,
};

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SettingsResponse {
    download_directory: String,
    public_trackers: Vec<String>,
    max_working_trackers: usize,
    auto_resume_interrupted: bool,
    upload_limit_bytes: u64,
    download_limit_bytes: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateSettingsRequest {
    public_trackers: Vec<String>,
    #[serde(default = "default_max_working_trackers")]
    max_working_trackers: usize,
    auto_resume_interrupted: bool,
    #[serde(default, deserialize_with = "optional_transfer_limit")]
    upload_limit_bytes: Option<u64>,
    #[serde(default, deserialize_with = "optional_transfer_limit")]
    download_limit_bytes: Option<u64>,
}

// Missing fields are an old-client patch. Explicit null/negative/fractional
// values are invalid rather than silently turning into omitted updates.
fn optional_transfer_limit<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    u64::deserialize(deserializer).map(Some)
}

fn default_max_working_trackers() -> usize {
    rbittorrent::task_manager::DEFAULT_MAX_WORKING_TRACKERS
}

pub(crate) fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/v1/auth/status", get(crate::auth::status))
        .route(
            "/api/v1/auth/login",
            axum::routing::post(crate::auth::login)
                .layer(axum::extract::DefaultBodyLimit::max(1024)),
        )
        .route(
            "/api/v1/auth/password",
            axum::routing::put(crate::auth::change_password)
                .layer(axum::extract::DefaultBodyLimit::max(2048)),
        )
        .route("/api/v1/collector/status", get(crate::discovery::status))
        .route(
            "/api/v1/settings/collector",
            get(crate::discovery::options).put(crate::discovery::update_options),
        )
        .route(
            "/api/v1/collector/start",
            axum::routing::post(crate::discovery::start),
        )
        .route(
            "/api/v1/collector/stop",
            axum::routing::post(crate::discovery::stop),
        )
        .route(
            "/api/v1/discovery/status",
            get(crate::discovery::status).put(crate::discovery::update),
        )
        .route("/api/v1/discovery", get(crate::discovery::list))
        .route(
            "/api/v1/discovery/nodes",
            axum::routing::post(crate::dht::add_node)
                .layer(axum::extract::DefaultBodyLimit::max(1024)),
        )
        .route(
            "/api/v1/dht/nodes",
            axum::routing::post(crate::dht::add_node)
                .layer(axum::extract::DefaultBodyLimit::max(1024)),
        )
        .route("/api/v1/discovery/{id}", get(crate::discovery::detail))
        .route(
            "/api/v1/discovery/{id}/tracker-stats",
            get(crate::discovery::tracker_stats),
        )
        .route(
            "/api/v1/discovery/{id}/download",
            axum::routing::post(crate::discovery::download),
        )
        .route(
            "/api/v1/traffic",
            get(|| async {
                let (downloaded, uploaded) = rbittorrent::traffic::process_totals();
                Json(
                    serde_json::json!({ "downloadedBytes": downloaded, "uploadedBytes": uploaded }),
                )
            }),
        )
        .route("/api/v1/health", get(health))
        .route("/api/v1/version", get(version))
        .route("/api/v1/startup", get(startup))
        .route("/api/v1/settings", get(settings).put(update_settings))
        .route("/api/v1/torrents", get(list_torrents).post(add_torrent))
        .route(
            "/api/v1/torrents/stop",
            axum::routing::post(stop_all_torrents),
        )
        .route(
            "/api/v1/torrents/restart",
            axum::routing::post(restart_all_torrents),
        )
        .route(
            "/api/v1/torrents/upload",
            axum::routing::post(upload_torrent)
                .layer(axum::extract::DefaultBodyLimit::max(4 * 1024 * 1024)),
        )
        .route(
            "/api/v1/torrents/{id}",
            get(get_torrent).delete(remove_torrent),
        )
        .route(
            "/api/v1/torrents/{id}/stop",
            axum::routing::post(stop_torrent),
        )
        .route(
            "/api/v1/torrents/{id}/restart",
            axum::routing::post(restart_torrent),
        )
        .route(
            "/api/v1/torrents/{id}/peers",
            axum::routing::post(add_torrent_peer),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            protect_startup,
        ))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            crate::auth::require_auth,
        ))
        .layer(middleware::from_fn_with_state(state.clone(), validate_host))
        .with_state(state)
}

async fn startup(
    State(state): State<AppState>,
) -> Json<crate::application::startup::StartupSnapshot> {
    Json(state.startup.snapshot())
}

async fn protect_startup(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    use axum::http::Method;
    let method = request.method();
    let path = request.uri().path();
    let stop = *method == Method::POST
        && (path == "/api/v1/torrents/stop"
            || path == "/api/v1/collector/stop"
            || path.strip_prefix("/api/v1/torrents/").is_some_and(|tail| {
                tail.strip_suffix("/stop")
                    .is_some_and(|id| !id.is_empty() && !id.contains('/'))
            }));
    let auth = path.starts_with("/api/v1/auth/");
    if !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
        && !stop
        && !auth
        && state.startup.snapshot().phase != crate::application::startup::StartupPhase::Ready
    {
        return crate::error::ApiError::startup_recovery_in_progress().into_response();
    }
    next.run(request).await
}

async fn validate_host(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if let Some(host) = request.headers().get(header::HOST)
        && !host.to_str().ok().is_some_and(|host| {
            if state.auth.is_enabled() {
                host.parse::<Authority>().is_ok()
            } else {
                is_allowed_loopback_authority(host)
            }
        })
    {
        return crate::error::ApiError::invalid_host().into_response();
    }
    next.run(request).await
}

fn is_allowed_loopback_authority(value: &str) -> bool {
    let Ok(authority) = value.parse::<Authority>() else {
        return false;
    };
    let host = authority.host().trim_matches(['[', ']']);
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

async fn version() -> impl IntoResponse {
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(rbittorrent::build_info::BUILD_INFO),
    )
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

async fn settings(State(state): State<AppState>) -> Json<SettingsResponse> {
    let (upload_limit_bytes, download_limit_bytes) = state.transfer_limiter.limits();
    Json(SettingsResponse {
        download_directory: state.download_directory.to_string_lossy().into_owned(),
        public_trackers: state.torrent_manager.public_trackers().await,
        max_working_trackers: state.torrent_manager.max_working_trackers().await,
        auto_resume_interrupted: *state.auto_resume_interrupted.read().await,
        upload_limit_bytes,
        download_limit_bytes,
    })
}

async fn update_settings(
    State(state): State<AppState>,
    Json(request): Json<UpdateSettingsRequest>,
) -> Result<Json<SettingsResponse>, crate::error::ApiError> {
    let settings = state
        .save_settings(
            request.public_trackers,
            request.max_working_trackers,
            request.auto_resume_interrupted,
            request.upload_limit_bytes,
            request.download_limit_bytes,
        )
        .await
        .map_err(|error| crate::error::ApiError::invalid_settings(error.to_string()))?;
    Ok(Json(SettingsResponse {
        download_directory: state.download_directory.to_string_lossy().into_owned(),
        public_trackers: settings.trackers,
        max_working_trackers: settings.max_working_trackers,
        auto_resume_interrupted: settings.auto_resume_interrupted,
        upload_limit_bytes: settings.upload_limit_bytes,
        download_limit_bytes: settings.download_limit_bytes,
    }))
}

#[cfg(test)]
pub(crate) fn contract_fixture_responses() -> Vec<(&'static str, serde_json::Value)> {
    let mut values = vec![(
        "health",
        serde_json::to_value(HealthResponse { status: "ok" }).unwrap(),
    )];
    for phase in [
        crate::application::startup::StartupPhase::Ready,
        crate::application::startup::StartupPhase::Recovering,
        crate::application::startup::StartupPhase::Stopping,
    ] {
        values.push((
            "startup",
            serde_json::to_value(crate::application::startup::StartupSnapshot {
                phase,
                total: 3,
                completed: if phase == crate::application::startup::StartupPhase::Ready {
                    3
                } else {
                    1
                },
                failed: 1,
                current_task_id: (phase != crate::application::startup::StartupPhase::Ready)
                    .then(|| "current".to_owned()),
                queued_task_ids: if phase == crate::application::startup::StartupPhase::Ready {
                    Default::default()
                } else {
                    ["queued".to_owned()].into()
                },
            })
            .unwrap(),
        ));
    }
    for full in [false, true] {
        values.push((
            "settings",
            serde_json::to_value(SettingsResponse {
                download_directory: "/downloads/fixture".into(),
                public_trackers: if full {
                    vec!["https://tracker.example/announce".into()]
                } else {
                    vec![]
                },
                max_working_trackers: if full { 32 } else { 1 },
                auto_resume_interrupted: full,
                upload_limit_bytes: if full { 64 * 1024 } else { 0 },
                download_limit_bytes: if full { 256 * 1024 } else { 0 },
            })
            .unwrap(),
        ));
    }
    values
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode, header},
    };
    use tower::ServiceExt;

    use super::router;
    use crate::state::AppState;

    fn test_file_manager(id: &str) -> rbittorrent::file_manager::FileManager {
        use once_cell::sync::OnceCell;
        use rbittorrent::file_manager::{FileDownloadStatus, FileItem};
        use rbittorrent::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};

        rbittorrent::file_manager::FileManager::new(FileItem {
            id: id.to_owned(),
            metainfo: Metainfo {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: format!("{id}.bin"),
                    piece_length: 1,
                    pieces: vec![[0; 20]],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some("/downloads".to_owned()),
            status: FileDownloadStatus::Init,
            total_size: 1,
            downloaded: 0,
            uploaded: 0,
            left: 1,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        })
    }

    fn test_router() -> axum::Router {
        router(AppState::new(
            rbittorrent::task_manager::TorrentTaskManager::new(),
            std::env::temp_dir().join("rbittorrent-service-tests"),
        ))
    }

    fn auth_router(password: &str) -> axum::Router {
        let mut state = AppState::new(
            rbittorrent::task_manager::TorrentTaskManager::new(),
            std::env::temp_dir().join("rbittorrent-service-tests"),
        );
        state.auth = crate::auth::AuthState::with_password(password.to_owned()).unwrap();
        router(state)
    }

    async fn persistent_auth_router(password: &str, root: &std::path::Path) -> axum::Router {
        let mut state = AppState::new(
            rbittorrent::task_manager::TorrentTaskManager::new(),
            root.to_path_buf(),
        );
        state.auth = crate::auth::AuthState::load(root, Some(password.to_owned()))
            .await
            .unwrap();
        router(state)
    }

    #[tokio::test]
    async fn version_is_anonymous_and_frozen_without_changing_health_or_auth() {
        let app = auth_router("secret");
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/version")
                    .header(header::HOST, "service.example:3000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body.as_object().unwrap().len(), 3);
        assert_eq!(
            body,
            serde_json::to_value(rbittorrent::build_info::BUILD_INFO).unwrap()
        );
        let health = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            &to_bytes(health.into_body(), 1024).await.unwrap()[..],
            br#"{"status":"ok"}"#
        );
        let protected = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/torrents")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(protected.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn health_returns_ok_json() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], br#"{"status":"ok"}"#);
    }

    #[tokio::test]
    async fn host_guard_rejects_external_names_and_accepts_loopback() {
        let rejected = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .header(header::HOST, "attacker.example:3000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::MISDIRECTED_REQUEST);
        let body = to_bytes(rejected.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["code"],
            "invalid_host"
        );

        for host in ["localhost:3000", "127.0.0.1:3000", "[::1]:3000"] {
            let accepted = test_router()
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/health")
                        .header(header::HOST, host)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(accepted.status(), StatusCode::OK, "host {host}");
        }
    }

    #[tokio::test]
    async fn authenticated_service_accepts_remote_host_without_bypassing_login() {
        let app = auth_router("secret");
        for host in ["203.0.113.10:3000", "api.example.com", "[2001:db8::1]:3000"] {
            let health = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/health")
                        .header(header::HOST, host)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(health.status(), StatusCode::OK);
            let protected = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/torrents")
                        .header(header::HOST, host)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(protected.status(), StatusCode::UNAUTHORIZED);
        }
        let login = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/login")
                    .header(header::HOST, "api.example.com")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"password":"secret"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(login.status(), StatusCode::OK);
        let bytes = to_bytes(login.into_body(), 4096).await.unwrap();
        let session: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let token = session["token"].as_str().unwrap();
        let accepted = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/torrents")
                    .header(header::HOST, "api.example.com")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(accepted.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn auth_status_reports_whether_login_is_required() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/auth/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], br#"{"enabled":false}"#);

        let response = auth_router("secret")
            .oneshot(
                Request::builder()
                    .uri("/api/v1/auth/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], br#"{"enabled":true}"#);
    }

    #[tokio::test]
    async fn auth_guard_requires_login_for_service_api() {
        let app = auth_router("secret");
        let rejected = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/settings")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);

        let failed_login = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"password":"wrong"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(failed_login.status(), StatusCode::UNAUTHORIZED);

        let login = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"password":"secret"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(login.status(), StatusCode::OK);
        let body = to_bytes(login.into_body(), 1024).await.unwrap();
        let token = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["token"]
            .as_str()
            .unwrap()
            .to_owned();

        let accepted = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/settings")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(accepted.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn login_cookie_lasts_twenty_four_hours() {
        let app = auth_router("secret");
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"password":"secret"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        let cookie = response.headers()[header::SET_COOKIE].to_str().unwrap();
        assert!(cookie.starts_with("rbittorrent_session="));
        assert!(cookie.contains("Max-Age=86400"));
        assert!(cookie.contains("HttpOnly"));
        assert!(cookie.contains("SameSite=Strict"));

        let cookie_pair = cookie.split(';').next().unwrap();
        let accepted = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/settings")
                    .header(header::COOKIE, cookie_pair)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(accepted.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn authenticated_password_change_rotates_credentials_and_session() {
        let directory = tempfile::tempdir().unwrap();
        let app = persistent_auth_router("old-secret", directory.path()).await;
        let login = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"password":"old-secret"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = to_bytes(login.into_body(), 1024).await.unwrap();
        let old_token = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["token"]
            .as_str()
            .unwrap()
            .to_owned();

        let incorrect = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/auth/password")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, format!("Bearer {old_token}"))
                    .body(Body::from(
                        r#"{"currentPassword":"wrong","newPassword":"new-secret"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(incorrect.status(), StatusCode::FORBIDDEN);

        let changed = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/auth/password")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, format!("Bearer {old_token}"))
                    .body(Body::from(
                        r#"{"currentPassword":"old-secret","newPassword":"new-secret"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(changed.status(), StatusCode::OK);
        assert!(
            changed.headers()[header::SET_COOKIE]
                .to_str()
                .unwrap()
                .contains("Max-Age=86400")
        );

        let old_session = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/settings")
                    .header(header::AUTHORIZATION, format!("Bearer {old_token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(old_session.status(), StatusCode::UNAUTHORIZED);

        let old_password = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"password":"old-secret"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(old_password.status(), StatusCode::UNAUTHORIZED);

        let new_password = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"password":"new-secret"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(new_password.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn settings_return_the_service_download_directory() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/settings")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({
                "downloadDirectory": std::env::temp_dir()
                    .join("rbittorrent-service-tests")
                    .to_string_lossy(),
                "publicTrackers": [],
                "maxWorkingTrackers": 32,
                "autoResumeInterrupted": true,
                "uploadLimitBytes": 0,
                "downloadLimitBytes": 0
            })
        );
    }

    #[tokio::test]
    async fn public_tracker_settings_are_persisted_and_restored() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::new(
            rbittorrent::task_manager::TorrentTaskManager::new(),
            directory.path().to_owned(),
        );
        let response = router(state.clone())
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/settings")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"publicTrackers":[" https://tracker.example/announce ","https://tracker.example/announce","udp://tracker.example:6969/announce"],"maxWorkingTrackers":48,"autoResumeInterrupted":false,"uploadLimitBytes":65536,"downloadLimitBytes":262144}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(state.transfer_limiter.limits(), (65_536, 262_144));
        let response_bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        let response_json: serde_json::Value = serde_json::from_slice(&response_bytes).unwrap();
        assert_eq!(response_json["uploadLimitBytes"], 65_536);
        assert_eq!(response_json["downloadLimitBytes"], 262_144);
        assert_eq!(
            state.torrent_manager.public_trackers().await,
            vec![
                "https://tracker.example/announce",
                "udp://tracker.example:6969/announce"
            ]
        );

        let restarted = AppState::new(
            rbittorrent::task_manager::TorrentTaskManager::new(),
            directory.path().to_owned(),
        );
        let restored_settings = restarted.load_settings().await.unwrap();
        assert_eq!(
            restarted.torrent_manager.public_trackers().await,
            vec![
                "https://tracker.example/announce",
                "udp://tracker.example:6969/announce"
            ]
        );
        assert!(!restored_settings.auto_resume_interrupted);
        assert_eq!(restored_settings.max_working_trackers, 48);
        assert_eq!(restarted.transfer_limiter.limits(), (65_536, 262_144));
        assert!(!*restarted.auto_resume_interrupted.read().await);
    }

    #[tokio::test]
    async fn invalid_public_tracker_settings_return_structured_error() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/settings")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"publicTrackers":["file:///tmp/not-a-tracker"],"maxWorkingTrackers":32,"autoResumeInterrupted":true}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["code"],
            "invalid_settings"
        );
    }

    #[tokio::test]
    async fn empty_torrent_list_returns_json_array() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/torrents")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], b"[]");
    }

    #[tokio::test]
    async fn add_torrent_rejects_blank_source() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"source":"   "}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({
                "error": {
                    "code": "invalid_source",
                    "message": "source must not be blank"
                }
            })
        );
    }

    const UPLOAD_TEST_METAINFO: &[u8] = b"d8:announce27:http://127.0.0.1:1/announce4:infod6:lengthi0e4:name9:empty.bin12:piece lengthi16384e6:pieces0:ee";

    fn upload_request(body: Vec<u8>) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri("/api/v1/torrents/upload")
            .header(header::CONTENT_TYPE, "application/x-bittorrent")
            .body(Body::from(body))
            .unwrap()
    }

    #[tokio::test]
    async fn upload_torrent_rejects_invalid_and_oversized_input_before_writing() {
        for (body, expected) in [
            (b"not bencode".to_vec(), StatusCode::BAD_REQUEST),
            (vec![0; 4 * 1024 * 1024 + 1], StatusCode::PAYLOAD_TOO_LARGE),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let manager = rbittorrent::task_manager::TorrentTaskManager::new();
            let state = AppState::new(manager.clone(), directory.path().to_path_buf());
            let response = router(state).oneshot(upload_request(body)).await.unwrap();
            assert_eq!(response.status(), expected);
            assert!(manager.list().await.is_empty());
            assert!(!directory.path().join(".rbittorrent").exists());
        }
    }

    #[tokio::test]
    async fn upload_torrent_pending_failure_restores_previous_source() {
        for previous in [None, Some("uploads/previous.torrent")] {
            let directory = tempfile::tempdir().unwrap();
            let manager = rbittorrent::task_manager::TorrentTaskManager::with_pending_task_store(
                directory.path(),
            );
            let state = AppState::new(manager.clone(), directory.path().to_path_buf());
            let sources = state.managed_sources.clone();
            let id = rbittorrent::metainfo::MetainfoDocument::parse(UPLOAD_TEST_METAINFO)
                .unwrap()
                .identity()
                .persistent_id();
            let root = directory.path().join(".rbittorrent");
            tokio::fs::create_dir_all(&root).await.unwrap();
            tokio::fs::write(root.join("pending-tasks.json"), b"invalid json")
                .await
                .unwrap();
            if let Some(previous) = previous {
                sources
                    .record(id.clone(), previous.to_owned())
                    .await
                    .unwrap();
            }
            let response = router(state)
                .oneshot(upload_request(UPLOAD_TEST_METAINFO.to_vec()))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let body = to_bytes(response.into_body(), 4096).await.unwrap();
            let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(error["error"]["code"], "torrent_start_failed");
            assert!(
                error["error"]["message"]
                    .as_str()
                    .unwrap()
                    .starts_with("failed to persist pending torrent task:")
            );
            assert_eq!(
                sources.load().await.unwrap().get(&id).map(String::as_str),
                previous
            );
            assert!(manager.list().await.is_empty());
            assert_eq!(
                tokio::fs::read(root.join("pending-tasks.json"))
                    .await
                    .unwrap(),
                b"invalid json"
            );
        }
    }

    #[tokio::test]
    async fn upload_torrent_source_failure_does_not_register_task() {
        let directory = tempfile::tempdir().unwrap();
        let manager = rbittorrent::task_manager::TorrentTaskManager::with_pending_task_store(
            directory.path(),
        );
        let state = AppState::new(manager.clone(), directory.path().to_path_buf());
        let root = directory.path().join(".rbittorrent");
        tokio::fs::create_dir_all(&root).await.unwrap();
        let registry = root.join("managed-sources.json");
        tokio::fs::write(&registry, b"invalid json").await.unwrap();
        let response = router(state)
            .oneshot(upload_request(UPLOAD_TEST_METAINFO.to_vec()))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["error"]["code"], "managed_source_failed");
        assert!(manager.list().await.is_empty());
        assert!(!root.join("pending-tasks.json").exists());
        assert_eq!(tokio::fs::read(registry).await.unwrap(), b"invalid json");
    }

    #[tokio::test]
    async fn upload_torrent_concurrent_duplicate_keeps_accepted_source() {
        use sha2::{Digest, Sha256};
        let directory = tempfile::tempdir().unwrap();
        let manager = rbittorrent::task_manager::TorrentTaskManager::with_pending_task_store(
            directory.path(),
        );
        let state = AppState::new(manager.clone(), directory.path().to_path_buf());
        let sources = state.managed_sources.clone();
        let app = router(state);
        // Same info identity, different raw metainfo and upload filenames.
        let bodies = [
            UPLOAD_TEST_METAINFO.to_vec(),
            String::from_utf8(UPLOAD_TEST_METAINFO.to_vec())
                .unwrap()
                .replace(":1/", ":2/")
                .into_bytes(),
        ];
        let (first, second) = tokio::join!(
            app.clone().oneshot(upload_request(bodies[0].clone())),
            app.oneshot(upload_request(bodies[1].clone()))
        );
        let responses = [first.unwrap(), second.unwrap()];
        assert_eq!(
            responses
                .iter()
                .filter(|response| response.status() == StatusCode::CREATED)
                .count(),
            1
        );
        assert_eq!(
            responses
                .iter()
                .filter(|response| response.status() == StatusCode::UNPROCESSABLE_ENTITY)
                .count(),
            1
        );
        let winner = responses
            .iter()
            .position(|response| response.status() == StatusCode::CREATED)
            .unwrap();
        let id = rbittorrent::metainfo::MetainfoDocument::parse(&bodies[winner])
            .unwrap()
            .identity()
            .persistent_id();
        let expected = format!(
            "uploads/{}.torrent",
            hex::encode(Sha256::digest(&bodies[winner]))
        );
        assert_eq!(sources.load().await.unwrap().get(&id), Some(&expected));
        assert_eq!(
            tokio::fs::read(directory.path().join(".rbittorrent").join(expected))
                .await
                .unwrap(),
            bodies[winner]
        );
        assert_eq!(manager.list().await.len(), 1);
        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
        manager.wait_for_terminal(&id).await;
    }

    #[tokio::test]
    async fn upload_torrent_rejects_empty_body() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/upload")
                    .header(header::CONTENT_TYPE, "application/x-bittorrent")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["code"],
            "invalid_torrent_file"
        );
    }

    #[tokio::test]
    async fn upload_torrent_rejects_missing_or_simple_content_type() {
        for content_type in [None, Some("text/plain")] {
            let mut request = Request::builder()
                .method("POST")
                .uri("/api/v1/torrents/upload");
            if let Some(content_type) = content_type {
                request = request.header(header::CONTENT_TYPE, content_type);
            }
            let response = test_router()
                .oneshot(request.body(Body::from("not a torrent")).unwrap())
                .await
                .unwrap();

            assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
            let body = to_bytes(response.into_body(), 1024).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["code"],
                "unsupported_media_type"
            );
        }
    }

    #[tokio::test]
    async fn upload_torrent_stores_metainfo_and_starts_task() {
        let directory = tempfile::tempdir().unwrap();
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        let state = AppState::new(manager.clone(), directory.path().to_path_buf());
        let managed_sources = state.managed_sources.clone();
        let app = router(state);
        let metainfo = b"d8:announce27:http://127.0.0.1:1/announce4:infod6:lengthi0e4:name9:empty.bin12:piece lengthi16384e6:pieces0:ee";

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/upload")
                    .header(header::CONTENT_TYPE, "application/x-bittorrent")
                    .body(Body::from(&metainfo[..]))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::CREATED);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let id = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(manager.get(&id).await.is_some());
        let mut uploads = tokio::fs::read_dir(directory.path().join(".rbittorrent/uploads"))
            .await
            .unwrap();
        assert!(uploads.next_entry().await.unwrap().is_some());
        assert!(
            managed_sources
                .load()
                .await
                .unwrap()
                .get(&id)
                .is_some_and(|path| path.starts_with("uploads/") && path.ends_with(".torrent"))
        );
    }

    #[tokio::test]
    async fn upload_torrent_starts_and_registers_a_pure_v2_task() {
        use rbittorrent::bencode::BencodeValue;
        use rbittorrent::metainfo::calculate_v2_file_root;

        let root_hash = calculate_v2_file_root(b"x").unwrap();
        let file_properties = BencodeValue::Dict(BTreeMap::from([
            (b"length".to_vec(), BencodeValue::Integer(1)),
            (
                b"pieces root".to_vec(),
                BencodeValue::String(root_hash.to_vec()),
            ),
        ]));
        let metainfo = BencodeValue::Dict(BTreeMap::from([
            (
                b"announce".to_vec(),
                BencodeValue::String(b"http://tracker.example/announce".to_vec()),
            ),
            (
                b"info".to_vec(),
                BencodeValue::Dict(BTreeMap::from([
                    (
                        b"file tree".to_vec(),
                        BencodeValue::Dict(BTreeMap::from([(
                            b"file.bin".to_vec(),
                            BencodeValue::Dict(BTreeMap::from([(Vec::new(), file_properties)])),
                        )])),
                    ),
                    (b"meta version".to_vec(), BencodeValue::Integer(2)),
                    (b"name".to_vec(), BencodeValue::String(b"bundle".to_vec())),
                    (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
                ])),
            ),
            (
                b"piece layers".to_vec(),
                BencodeValue::Dict(BTreeMap::new()),
            ),
        ]))
        .encode();
        let directory = tempfile::tempdir().unwrap();
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        let state = AppState::new(manager.clone(), directory.path().to_path_buf());
        let managed_sources = state.managed_sources.clone();
        let app = router(state);
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/upload")
                    .header(header::CONTENT_TYPE, "application/x-bittorrent")
                    .body(Body::from(metainfo.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::CREATED);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let id = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(manager.shared_state(&id).await.is_none());
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while manager.v2_shared_state(&id).await.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("pure v2 upload did not leave metadata preparation");
        assert!(
            managed_sources
                .load()
                .await
                .unwrap()
                .get(&id)
                .is_some_and(|path| path.starts_with("uploads/") && path.ends_with(".torrent"))
        );
        assert!(
            tokio::fs::try_exists(directory.path().join(format!(".rbittorrent/{id}.v2.json")))
                .await
                .unwrap()
        );

        let duplicate = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/upload")
                    .header(header::CONTENT_TYPE, "application/x-bittorrent")
                    .body(Body::from(metainfo))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(duplicate.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(managed_sources.load().await.unwrap().contains_key(&id));
    }

    #[tokio::test]
    async fn add_local_torrent_returns_pending_task_immediately() {
        let directory = tempfile::tempdir().unwrap();
        let torrent_path = directory.path().join("empty.torrent");
        tokio::fs::write(
            &torrent_path,
            b"d8:announce27:http://127.0.0.1:1/announce4:infod6:lengthi0e4:name9:empty.bin12:piece lengthi16384e6:pieces0:ee",
        )
        .await
        .unwrap();
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        let app = router(AppState::new(
            manager.clone(),
            directory.path().join("downloads"),
        ));
        let request = serde_json::json!({
            "source": torrent_path.to_string_lossy()
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(request.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();

        let status = response.status();
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            status,
            StatusCode::CREATED,
            "unexpected response: {}",
            String::from_utf8_lossy(&body)
        );
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let id = body["id"].as_str().unwrap();
        assert!(id.starts_with("pending-"));
        assert!(manager.list().await.iter().any(|task| task.source_type
            == rbittorrent::task_manager::TorrentTaskSourceType::TorrentFile));
    }

    #[tokio::test]
    async fn add_magnet_returns_before_metadata_resolution_finishes() {
        let directory = tempfile::tempdir().unwrap();
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        let app = router(AppState::new(
            manager.clone(),
            directory.path().join("downloads"),
        ));
        let source = concat!(
            "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
            "&dn=Learning%20Torrent"
        );

        let response = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            app.oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({ "source": source }).to_string(),
                    ))
                    .unwrap(),
            ),
        )
        .await
        .expect("add response waited for metadata resolution")
        .unwrap();

        assert_eq!(response.status(), StatusCode::CREATED);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let id = body["id"].as_str().unwrap();
        assert_eq!(id, "000102030405060708090a0b0c0d0e0f10111213");
        assert!(manager.get(id).await.is_some());
    }

    #[tokio::test]
    async fn missing_local_torrent_is_registered_before_it_fails() {
        let directory = tempfile::tempdir().unwrap();
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        let app = router(AppState::new(
            manager.clone(),
            directory.path().join("downloads"),
        ));
        let request = serde_json::json!({
            "source": directory.path().join("missing.torrent").to_string_lossy()
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(request.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::CREATED);
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let id = body["id"].as_str().unwrap();
        assert!(id.starts_with("pending-"));
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if matches!(
                    manager.get(id).await.map(|snapshot| snapshot.status),
                    Some(rbittorrent::task_manager::TorrentTaskStatus::Failed { .. })
                ) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("missing local torrent did not become failed");
    }

    #[tokio::test]
    async fn stop_torrent_returns_not_found_for_unknown_id() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/missing/stop")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({
                "error": {
                    "code": "task_not_found",
                    "message": "torrent task was not found"
                }
            })
        );
    }

    #[tokio::test]
    async fn stop_all_torrents_signals_every_running_task() {
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        for id in ["first", "second"] {
            manager
                .start(
                    id.to_owned(),
                    test_file_manager(id),
                    |_, shutdown| async move {
                        let mut shutdown = shutdown.subscribe();
                        if !*shutdown.borrow() {
                            shutdown
                                .changed()
                                .await
                                .map_err(|error| error.to_string())?;
                        }
                        Ok(())
                    },
                )
                .await
                .unwrap();
        }
        let app = router(AppState::new(
            manager.clone(),
            std::env::temp_dir().join("rbittorrent-service-tests"),
        ));

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/stop")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        for id in ["first", "second"] {
            assert!(matches!(
                manager.get(id).await.unwrap().status,
                rbittorrent::task_manager::TorrentTaskStatus::Stopping
                    | rbittorrent::task_manager::TorrentTaskStatus::Stopped
            ));
        }
    }

    #[tokio::test]
    async fn stop_all_torrents_is_idempotent_when_none_are_running() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/stop")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn restart_all_torrents_is_idempotent_when_none_are_restartable() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/restart")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn restart_all_torrents_reports_each_failed_task_id() {
        let directory = tempfile::tempdir().unwrap();
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        for id in ["second", "first"] {
            manager
                .restore_stopped(
                    id.to_owned(),
                    test_file_manager(id),
                    directory
                        .path()
                        .join(format!("missing-{id}.torrent"))
                        .to_string_lossy()
                        .into_owned(),
                )
                .await
                .unwrap();
        }
        let app = router(AppState::new(manager, directory.path().to_path_buf()));

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/restart")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let error = &serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"];
        assert_eq!(error["code"], "restart_all_failed");
        let message = error["message"].as_str().unwrap();
        assert!(message.starts_with("first: "));
        assert!(message.contains("; second: "));
    }

    #[tokio::test]
    async fn stop_restart_and_stop_all_reject_simple_cross_site_posts() {
        for uri in [
            "/api/v1/torrents/stop",
            "/api/v1/torrents/restart",
            "/api/v1/torrents/example/stop",
            "/api/v1/torrents/example/restart",
            "/api/v1/torrents/example/peers",
        ] {
            let response = test_router()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
            let body = to_bytes(response.into_body(), 1024).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["code"],
                "unsupported_media_type"
            );
        }
    }

    #[tokio::test]
    async fn restart_torrent_returns_not_found_for_unknown_id() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/missing/restart")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn add_torrent_peer_returns_not_found_for_unknown_id() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/missing/peers")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"peer":"127.0.0.1:6881"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn add_torrent_peer_rejects_invalid_endpoint() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/example/peers")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"peer":"255.255.255.255:6881"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["code"],
            "invalid_peer_endpoint"
        );
    }

    #[tokio::test]
    async fn torrent_details_return_not_found_for_unknown_id() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/torrents/missing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({
                "error": {
                    "code": "task_not_found",
                    "message": "torrent task was not found"
                }
            })
        );
    }

    #[tokio::test]
    async fn torrent_details_return_running_task_snapshot() {
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        manager
            .start(
                "active".to_owned(),
                test_file_manager("active"),
                |_, _| async { std::future::pending::<Result<(), String>>().await },
            )
            .await
            .unwrap();
        let app = router(AppState::new(
            manager,
            std::env::temp_dir().join("rbittorrent-service-tests"),
        ));

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/torrents/active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let body = serde_json::from_slice::<serde_json::Value>(&body).unwrap();
        let started_at = body["startedAt"].clone();
        assert!(started_at.as_u64().is_some());
        assert_eq!(
            body,
            serde_json::json!({
                "id": "active",
                "name": "active.bin",
                "status": "running",
                "totalBytes": 1,
                "downloadedBytes": 0,
                "uploadedBytes": 0,
                "leftBytes": 1,
                "downloadBytesPerSecond": 0,
                "uploadBytesPerSecond": 0,
                "startedAt": started_at,
                "downloadPath": "/downloads/active.bin",
                "sourceType": "unknown",
                "verifiedPieces": 0,
                "selectedPieces": 1,
                "connectedPeers": 0,
                "pieceSize": 1,
                "fileCount": 1,
                "private": false,
                "protocol": "v1",
                "trackers": ([("dht", "DHT"), ("pex", "PeX"), ("lsd", "LSD"), ("tex", "TEX")]
                    .map(|(source, url)| serde_json::json!({
                        "source": source, "url": url, "status": "disabled", "tier": null,
                        "seeders": null, "leechers": null, "downloaded": null,
                        "returnedPeers": null, "nextAnnounceAt": null,
                        "message": "Unavailable in this task's runtime configuration",
                    }))),
                "peers": [],
                "peerDiagnostics": [],
                "files": [{"path": "active.bin", "size": 1, "completedBytes": 0}]
            })
        );
    }

    #[tokio::test]
    async fn stop_torrent_signals_running_task() {
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        manager
            .start(
                "active".to_owned(),
                test_file_manager("active"),
                |_, shutdown| async move {
                    let mut shutdown = shutdown.subscribe();
                    if !*shutdown.borrow() {
                        shutdown
                            .changed()
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                    Ok(())
                },
            )
            .await
            .unwrap();
        let app = router(AppState::new(
            manager.clone(),
            std::env::temp_dir().join("rbittorrent-service-tests"),
        ));

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/active/stop")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert!(matches!(
            manager.get("active").await.unwrap().status,
            rbittorrent::task_manager::TorrentTaskStatus::Stopping
                | rbittorrent::task_manager::TorrentTaskStatus::Stopped
        ));
    }

    #[tokio::test]
    async fn remove_torrent_deletes_completed_task_record() {
        remove_completed_task(false).await;
    }

    #[tokio::test]
    async fn remove_torrent_option_deletes_payload() {
        remove_completed_task(true).await;
    }

    async fn remove_completed_task(delete_files: bool) {
        let directory = tempfile::tempdir().unwrap();
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        let original = test_file_manager("done");
        let mut file = original.file().clone();
        file.dir_path = Some(directory.path().to_string_lossy().into_owned());
        let file_manager = rbittorrent::file_manager::FileManager::new(file);
        tokio::fs::create_dir_all(directory.path().join(".rbittorrent"))
            .await
            .unwrap();
        let runtime_data = rbittorrent::file_manager::RuntimeDataManager::new(
            directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        runtime_data
            .save_file_state(file_manager.file())
            .await
            .unwrap();
        let v1_task_checkpoint = directory.path().join("done.bin.rbittorrent");
        manager
            .start("done".to_owned(), file_manager, |_, _| async { Ok(()) })
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if matches!(
                    manager.get("done").await.unwrap().status,
                    rbittorrent::task_manager::TorrentTaskStatus::Completed
                ) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let state = AppState::new(manager.clone(), directory.path().to_path_buf());
        let source = directory.path().join(".rbittorrent/uploads/done.torrent");
        tokio::fs::create_dir_all(source.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&source, b"torrent").await.unwrap();
        let downloaded_file = directory.path().join("done.bin");
        tokio::fs::write(&downloaded_file, b"downloaded")
            .await
            .unwrap();
        let v2_checkpoint = directory.path().join(".rbittorrent/done.v2.json");
        tokio::fs::write(&v2_checkpoint, b"checkpoint")
            .await
            .unwrap();
        state
            .managed_sources
            .record("done".to_owned(), "uploads/done.torrent".to_owned())
            .await
            .unwrap();
        let managed_sources = state.managed_sources.clone();
        let app = router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(if delete_files {
                        "/api/v1/torrents/done?deleteFiles=true"
                    } else {
                        "/api/v1/torrents/done"
                    })
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert!(manager.get("done").await.is_none());
        assert!(!managed_sources.load().await.unwrap().contains_key("done"));
        assert!(!tokio::fs::try_exists(source).await.unwrap());
        assert!(!tokio::fs::try_exists(v2_checkpoint).await.unwrap());
        assert!(!tokio::fs::try_exists(v1_task_checkpoint).await.unwrap());
        let files = tokio::fs::read(directory.path().join(".rbittorrent/files.json"))
            .await
            .unwrap();
        assert!(
            !serde_json::from_slice::<serde_json::Value>(&files)
                .unwrap()
                .as_object()
                .unwrap()
                .contains_key("done")
        );
        assert_eq!(
            tokio::fs::try_exists(downloaded_file).await.unwrap(),
            !delete_files
        );
    }

    #[tokio::test]
    async fn remove_torrent_retries_leftover_cleanup_after_manager_record_is_gone() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::new(
            rbittorrent::task_manager::TorrentTaskManager::new(),
            directory.path().to_path_buf(),
        );
        let source = directory
            .path()
            .join(".rbittorrent/uploads/leftover.torrent");
        tokio::fs::create_dir_all(source.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&source, b"torrent").await.unwrap();
        let checkpoint = directory.path().join(".rbittorrent/leftover.v2.json");
        tokio::fs::write(&checkpoint, b"checkpoint").await.unwrap();
        state
            .managed_sources
            .record("leftover".to_owned(), "uploads/leftover.torrent".to_owned())
            .await
            .unwrap();
        let app = router(state);

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/v1/torrents/leftover")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert!(!tokio::fs::try_exists(source).await.unwrap());
        assert!(!tokio::fs::try_exists(checkpoint).await.unwrap());

        let response = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/v1/torrents/leftover")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn remove_torrent_retries_source_failure_after_removing_task() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::new(
            rbittorrent::task_manager::TorrentTaskManager::new(),
            directory.path().to_path_buf(),
        );
        state
            .torrent_manager
            .restore_stopped(
                "leftover".into(),
                test_file_manager("leftover"),
                "unused.torrent".into(),
            )
            .await
            .unwrap();
        let source = directory
            .path()
            .join(".rbittorrent/uploads/leftover.torrent");
        tokio::fs::create_dir_all(source.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&source, b"torrent").await.unwrap();
        let registry = directory.path().join(".rbittorrent/managed-sources.json");
        tokio::fs::write(&registry, b"invalid-json").await.unwrap();
        let app = router(state.clone());
        let request = || {
            Request::builder()
                .method("DELETE")
                .uri("/api/v1/torrents/leftover")
                .body(Body::empty())
                .unwrap()
        };
        let response = app.clone().oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["code"],
            "managed_source_failed"
        );
        assert!(state.torrent_manager.get("leftover").await.is_none());
        assert!(source.exists());
        tokio::fs::write(&registry, br#"{"leftover":"uploads/leftover.torrent"}"#)
            .await
            .unwrap();
        assert_eq!(
            app.clone().oneshot(request()).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
        assert!(!source.exists());
        assert_eq!(
            app.oneshot(request()).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn remove_torrent_rejects_running_task() {
        let manager = rbittorrent::task_manager::TorrentTaskManager::new();
        manager
            .start(
                "active".to_owned(),
                test_file_manager("active"),
                |_, _| async { std::future::pending::<Result<(), String>>().await },
            )
            .await
            .unwrap();
        let app = router(AppState::new(
            manager,
            std::env::temp_dir().join("rbittorrent-service-tests"),
        ));

        let response = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/v1/torrents/active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({
                "error": {
                    "code": "task_active",
                    "message": "active torrent task cannot be removed"
                }
            })
        );
    }

    #[tokio::test]
    async fn unknown_route_returns_not_found() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/unknown")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn settings_http_omitted_limit_fields_preserve_each_existing_direction() {
        let root = tempfile::tempdir().unwrap();
        let state = AppState::new(
            rbittorrent::task_manager::TorrentTaskManager::new(),
            root.path().into(),
        );
        state
            .save_settings(vec![], 32, true, Some(1024), Some(2048))
            .await
            .unwrap();
        for (patch, expected) in [
            (serde_json::json!({}), (1024, 2048)),
            (serde_json::json!({"uploadLimitBytes":0}), (0, 2048)),
            (serde_json::json!({"downloadLimitBytes":0}), (0, 0)),
        ] {
            let mut body = serde_json::json!({"publicTrackers":[],"maxWorkingTrackers":32,"autoResumeInterrupted":true});
            for (key, value) in patch.as_object().unwrap() {
                body[key] = value.clone();
            }
            let response = router(state.clone())
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri("/api/v1/settings")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(state.transfer_limiter.limits(), expected);
            let response = router(state.clone())
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/settings")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body: serde_json::Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap())
                    .unwrap();
            assert_eq!(body["uploadLimitBytes"], expected.0);
            assert_eq!(body["downloadLimitBytes"], expected.1);
            let persisted = state.public_trackers.load().await.unwrap();
            assert_eq!(
                (persisted.upload_limit_bytes, persisted.download_limit_bytes),
                expected
            );
        }
    }

    #[tokio::test]
    async fn settings_http_rejects_invalid_transfer_limits_without_changing_disk_or_runtime() {
        let root = tempfile::tempdir().unwrap();
        let state = AppState::new(
            rbittorrent::task_manager::TorrentTaskManager::new(),
            root.path().into(),
        );
        let old = state
            .save_settings(vec![], 32, true, Some(1024), Some(2048))
            .await
            .unwrap();
        for field in ["uploadLimitBytes", "downloadLimitBytes"] {
            for invalid in [
                serde_json::json!(-1),
                serde_json::json!(1.5),
                serde_json::json!(1_073_741_825_u64),
                serde_json::Value::Null,
                serde_json::json!("1024"),
            ] {
                let mut body = serde_json::json!({"publicTrackers":[],"maxWorkingTrackers":32,"autoResumeInterrupted":true});
                body[field] = invalid.clone();
                let response = router(state.clone())
                    .oneshot(
                        Request::builder()
                            .method("PUT")
                            .uri("/api/v1/settings")
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(body.to_string()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert!(
                    response.status().is_client_error(),
                    "accepted {field}={invalid}"
                );
                assert_eq!(state.transfer_limiter.limits(), (1024, 2048));
                assert_eq!(state.public_trackers.load().await.unwrap(), old);
            }
        }
    }
}
