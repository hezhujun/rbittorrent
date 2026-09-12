use std::sync::Arc;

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
use tokio::sync::RwLock;

#[derive(Clone, Debug)]
pub(crate) struct AuthState {
    password_hash: Option<[u8; 32]>,
    session_token: Arc<RwLock<Option<String>>>,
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
}

impl AuthState {
    pub(crate) fn disabled() -> Self {
        Self {
            password_hash: None,
            session_token: Arc::default(),
        }
    }

    pub(crate) fn with_password(password: String) -> Result<Self, String> {
        if password.is_empty() {
            return Err("auth password must not be empty".to_owned());
        }
        Ok(Self {
            password_hash: Some(hash_secret(password.as_bytes())),
            session_token: Arc::default(),
        })
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.password_hash.is_some()
    }

    async fn login(&self, password: &str) -> Option<String> {
        let expected = self.password_hash?;
        if !constant_time_eq(&expected, &hash_secret(password.as_bytes())) {
            return None;
        }
        let token = new_session_token();
        *self.session_token.write().await = Some(token.clone());
        Some(token)
    }

    async fn accepts(&self, token: &str) -> bool {
        if !self.is_enabled() {
            return true;
        }
        self.session_token
            .read()
            .await
            .as_deref()
            .is_some_and(|expected| constant_time_eq(expected.as_bytes(), token.as_bytes()))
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
) -> Result<Json<LoginResponse>, crate::error::ApiError> {
    let token = state
        .auth
        .login(&request.password)
        .await
        .ok_or_else(crate::error::ApiError::unauthorized)?;
    Ok(Json(LoginResponse { token }))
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
    let token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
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
        "/api/v1/health" | "/api/v1/auth/status" | "/api/v1/auth/login"
    )
}

fn hash_secret(secret: &[u8]) -> [u8; 32] {
    Sha256::digest(secret).into()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn login_rotates_session_token() {
        let auth = AuthState::with_password("secret".to_owned()).unwrap();

        assert!(auth.login("wrong").await.is_none());
        let first = auth.login("secret").await.unwrap();
        let second = auth.login("secret").await.unwrap();

        assert_ne!(first, second);
        assert!(!auth.accepts(&first).await);
        assert!(auth.accepts(&second).await);
    }

    #[tokio::test]
    async fn disabled_auth_accepts_without_a_session() {
        assert!(AuthState::disabled().accepts("").await);
    }
}
