use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    Json,
    body::Body,
    extract::{Request, State},
    http::header,
    middleware::Next,
    response::{IntoResponse, Response},
};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

const SESSION_MAX_AGE_SECONDS: u64 = 24 * 60 * 60;
const SESSION_COOKIE: &str = "rbittorrent_session";

#[derive(Clone, Debug)]
pub(crate) struct AuthState {
    inner: Arc<Mutex<AuthInner>>,
    credential_path: Option<PathBuf>,
    enabled: bool,
}

#[derive(Debug)]
struct AuthInner {
    credential: Option<StoredCredential>,
    session: Option<Session>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct StoredCredential {
    salt: [u8; 16],
    password_hash: [u8; 32],
}

#[derive(Clone, Debug)]
struct Session {
    token: String,
    expires_at: u64,
}

#[derive(Debug)]
struct LoginSession {
    token: String,
    expires_in_seconds: u64,
}

#[derive(Debug)]
pub(crate) enum ChangePasswordError {
    IncorrectPassword,
    EmptyPassword,
    Persistence(String),
}

#[derive(Deserialize)]
pub(crate) struct LoginRequest {
    password: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AuthStatusResponse {
    enabled: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LoginResponse {
    token: String,
    expires_in_seconds: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ChangePasswordRequest {
    current_password: String,
    new_password: String,
}

impl AuthState {
    pub(crate) fn disabled() -> Self {
        Self {
            inner: Arc::new(Mutex::new(AuthInner {
                credential: None,
                session: None,
            })),
            credential_path: None,
            enabled: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_password(password: String) -> Result<Self, String> {
        if password.is_empty() {
            return Err("auth password must not be empty".to_owned());
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(AuthInner {
                credential: Some(StoredCredential::from_password(&password)),
                session: None,
            })),
            credential_path: None,
            enabled: true,
        })
    }

    pub(crate) async fn load(
        root: &Path,
        fallback_password: Option<String>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let path = root.join(".rbittorrent/auth.json");
        let credential = match tokio::fs::read(&path).await {
            Ok(bytes) => {
                harden_permissions(&path).await?;
                Some(serde_json::from_slice(&bytes)?)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => fallback_password
                .filter(|password| !password.is_empty())
                .map(|password| StoredCredential::from_password(&password)),
            Err(error) => return Err(error.into()),
        };
        let enabled = credential.is_some();
        Ok(Self {
            inner: Arc::new(Mutex::new(AuthInner {
                credential,
                session: None,
            })),
            credential_path: Some(path),
            enabled,
        })
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled
    }

    async fn login(&self, password: &str) -> Option<LoginSession> {
        let mut inner = self.inner.lock().await;
        let credential = inner.credential.as_ref()?;
        if !credential.matches(password) {
            return None;
        }
        let session = Session::new();
        inner.session = Some(session.clone());
        Some(LoginSession {
            token: session.token,
            expires_in_seconds: SESSION_MAX_AGE_SECONDS,
        })
    }

    async fn accepts(&self, token: &str) -> bool {
        let mut inner = self.inner.lock().await;
        if inner.credential.is_none() {
            return true;
        }
        let accepted = inner.session.as_ref().is_some_and(|session| {
            session.expires_at > unix_timestamp()
                && constant_time_eq(session.token.as_bytes(), token.as_bytes())
        });
        if !accepted
            && inner
                .session
                .as_ref()
                .is_some_and(|session| session.expires_at <= unix_timestamp())
        {
            inner.session = None;
        }
        accepted
    }

    async fn change_password(
        &self,
        current_password: &str,
        new_password: &str,
    ) -> Result<LoginSession, ChangePasswordError> {
        if new_password.is_empty() {
            return Err(ChangePasswordError::EmptyPassword);
        }
        let mut inner = self.inner.lock().await;
        let Some(current) = inner.credential.as_ref() else {
            return Err(ChangePasswordError::IncorrectPassword);
        };
        if !current.matches(current_password) {
            return Err(ChangePasswordError::IncorrectPassword);
        }
        let credential = StoredCredential::from_password(new_password);
        let Some(path) = &self.credential_path else {
            return Err(ChangePasswordError::Persistence(
                "password storage is unavailable".to_owned(),
            ));
        };
        write_credential(path, &credential)
            .await
            .map_err(|error| ChangePasswordError::Persistence(error.to_string()))?;
        let session = Session::new();
        inner.credential = Some(credential);
        inner.session = Some(session.clone());
        Ok(LoginSession {
            token: session.token,
            expires_in_seconds: SESSION_MAX_AGE_SECONDS,
        })
    }
}

impl StoredCredential {
    fn from_password(password: &str) -> Self {
        let mut salt = [0u8; 16];
        rand::rng().fill_bytes(&mut salt);
        Self {
            salt,
            password_hash: hash_secret(&salt, password.as_bytes()),
        }
    }

    fn matches(&self, password: &str) -> bool {
        constant_time_eq(
            &self.password_hash,
            &hash_secret(&self.salt, password.as_bytes()),
        )
    }
}

impl Session {
    fn new() -> Self {
        Self {
            token: new_session_token(),
            expires_at: unix_timestamp().saturating_add(SESSION_MAX_AGE_SECONDS),
        }
    }
}

pub(crate) async fn status(
    State(state): State<crate::state::AppState>,
) -> Json<AuthStatusResponse> {
    Json(AuthStatusResponse {
        enabled: state.auth.is_enabled(),
    })
}

pub(crate) async fn login(
    State(state): State<crate::state::AppState>,
    Json(request): Json<LoginRequest>,
) -> Result<Response, crate::error::ApiError> {
    let session = state
        .auth
        .login(&request.password)
        .await
        .ok_or_else(crate::error::ApiError::unauthorized)?;
    Ok(session_response(session))
}

pub(crate) async fn change_password(
    State(state): State<crate::state::AppState>,
    Json(request): Json<ChangePasswordRequest>,
) -> Result<Response, crate::error::ApiError> {
    let session = state
        .auth
        .change_password(&request.current_password, &request.new_password)
        .await
        .map_err(|error| match error {
            ChangePasswordError::IncorrectPassword => {
                crate::error::ApiError::incorrect_current_password()
            }
            ChangePasswordError::EmptyPassword => crate::error::ApiError::invalid_password(),
            ChangePasswordError::Persistence(message) => {
                crate::error::ApiError::auth_update_failed(message)
            }
        })?;
    Ok(session_response(session))
}

pub(crate) async fn require_auth(
    State(state): State<crate::state::AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if is_auth_exempt(request.uri().path()) {
        return next.run(request).await;
    }
    if !state.auth.is_enabled() {
        return next.run(request).await;
    }
    let bearer_token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    let cookie_token = request
        .headers()
        .get(header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(session_cookie_value);
    let token = bearer_token.or(cookie_token);
    if let Some(token) = token
        && state.auth.accepts(token).await
    {
        return next.run(request).await;
    }
    crate::error::ApiError::unauthorized().into_response()
}

fn is_auth_exempt(path: &str) -> bool {
    matches!(
        path,
        "/api/v1/health" | "/api/v1/version" | "/api/v1/auth/status" | "/api/v1/auth/login"
    )
}

fn hash_secret(salt: &[u8], secret: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(salt);
    digest.update(secret);
    digest.finalize().into()
}

fn new_session_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0u8, |diff, (left, right)| diff | (left ^ right))
        == 0
}

fn unix_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn session_response(session: LoginSession) -> Response {
    let cookie = format!(
        "{SESSION_COOKIE}={}; Path=/; Max-Age={SESSION_MAX_AGE_SECONDS}; HttpOnly; SameSite=Strict",
        session.token
    );
    (
        [(header::SET_COOKIE, cookie)],
        Json(LoginResponse {
            token: session.token,
            expires_in_seconds: session.expires_in_seconds,
        }),
    )
        .into_response()
}

fn session_cookie_value(cookie: &str) -> Option<&str> {
    cookie.split(';').find_map(|part| {
        let (name, value) = part.trim().split_once('=')?;
        (name == SESSION_COOKIE).then_some(value)
    })
}

async fn write_credential(
    path: &Path,
    credential: &StoredCredential,
) -> Result<(), Box<dyn std::error::Error>> {
    let parent = path.parent().ok_or("auth path has no parent")?;
    tokio::fs::create_dir_all(parent).await?;
    let temporary = parent.join(format!(".auth.{:016x}.tmp", rand::random::<u64>()));
    let mut options = tokio::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        options.mode(0o600);
    }
    let mut file = options.open(&temporary).await?;
    let result = async {
        file.write_all(&serde_json::to_vec_pretty(credential)?)
            .await?;
        file.flush().await?;
        file.sync_data().await?;
        drop(file);
        tokio::fs::rename(&temporary, path).await
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&temporary).await;
    }
    result?;
    Ok(())
}

async fn harden_permissions(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn contract_fixture_responses() -> Vec<(&'static str, &'static str, serde_json::Value)> {
    vec![
        (
            "authStatus",
            "disabled",
            serde_json::to_value(AuthStatusResponse { enabled: false }).unwrap(),
        ),
        (
            "authStatus",
            "enabled",
            serde_json::to_value(AuthStatusResponse { enabled: true }).unwrap(),
        ),
        (
            "session",
            "login",
            serde_json::to_value(LoginResponse {
                token: "fixture-token-not-a-credential".into(),
                expires_in_seconds: 86400,
            })
            .unwrap(),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn login_rotates_session_token() {
        let auth = AuthState::with_password("secret".to_owned()).unwrap();

        assert!(auth.login("wrong").await.is_none());
        let first = auth.login("secret").await.unwrap().token;
        let second = auth.login("secret").await.unwrap().token;

        assert_ne!(first, second);
        assert!(!auth.accepts(&first).await);
        assert!(auth.accepts(&second).await);
    }

    #[tokio::test]
    async fn disabled_auth_accepts_without_a_session() {
        assert!(AuthState::disabled().accepts("").await);
    }

    #[tokio::test]
    async fn expired_session_is_rejected_and_removed() {
        let auth = AuthState::with_password("secret".to_owned()).unwrap();
        let token = auth.login("secret").await.unwrap().token;
        auth.inner.lock().await.session.as_mut().unwrap().expires_at = unix_timestamp();

        assert!(!auth.accepts(&token).await);
        assert!(auth.inner.lock().await.session.is_none());
    }

    #[tokio::test]
    async fn changing_password_revokes_the_old_session_and_survives_reload() {
        let directory = tempfile::tempdir().unwrap();
        let auth = AuthState::load(directory.path(), Some("old-secret".to_owned()))
            .await
            .unwrap();
        let old_token = auth.login("old-secret").await.unwrap().token;

        let changed = auth
            .change_password("old-secret", "new-secret")
            .await
            .unwrap();

        assert!(!auth.accepts(&old_token).await);
        assert!(auth.accepts(&changed.token).await);
        assert!(auth.login("old-secret").await.is_none());
        let reloaded = AuthState::load(directory.path(), Some("old-secret".to_owned()))
            .await
            .unwrap();
        assert!(reloaded.login("old-secret").await.is_none());
        assert!(reloaded.login("new-secret").await.is_some());
    }
}
