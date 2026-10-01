use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use rbittorrent::task_manager::TorrentTaskManager;
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StartupPhase {
    Recovering,
    Ready,
    Stopping,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StartupSnapshot {
    pub(crate) phase: StartupPhase,
    pub(crate) total: usize,
    pub(crate) completed: usize,
    pub(crate) failed: usize,
    pub(crate) current_task_id: Option<String>,
    pub(crate) queued_task_ids: VecDeque<String>,
}

impl Default for StartupSnapshot {
    fn default() -> Self {
        Self {
            phase: StartupPhase::Ready,
            total: 0,
            completed: 0,
            failed: 0,
            current_task_id: None,
            queued_task_ids: VecDeque::new(),
        }
    }
}

/// One service-owned recovery plan. No HTTP future owns or cancels its worker.
/// Manager admission owns task generations and user Stop/shutdown cancellation.
#[derive(Clone, Default)]
pub(crate) struct StartupRecovery {
    snapshot: Arc<Mutex<StartupSnapshot>>,
    worker: Arc<tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl StartupRecovery {
    pub(crate) fn snapshot(&self) -> StartupSnapshot {
        self.snapshot
            .lock()
            .expect("startup state poisoned")
            .clone()
    }

    pub(crate) fn close(&self) {
        self.snapshot.lock().expect("startup state poisoned").phase = StartupPhase::Stopping;
    }

    pub(crate) async fn start(
        &self,
        manager: TorrentTaskManager,
        directory: PathBuf,
        enabled: bool,
    ) {
        let ids = if enabled {
            manager.admit_interrupted_recovery().await
        } else {
            Vec::new()
        };
        self.start_plan(ids, move |id| {
            let manager = manager.clone();
            let directory = directory.clone();
            async move {
                manager
                    .resume_recovery_task(&id, directory)
                    .await
                    .map(|_| ())
                    .map_err(|_| ())
            }
        })
        .await;
    }

    async fn start_plan<F, Fut>(&self, ids: Vec<String>, operation: F)
    where
        F: Fn(String) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<(), ()>> + Send,
    {
        let mut worker = self.worker.lock().await;
        assert!(worker.is_none(), "startup recovery is admitted once");
        {
            let mut snapshot = self.snapshot.lock().expect("startup state poisoned");
            snapshot.total = ids.len();
            snapshot.queued_task_ids = ids.into();
            if snapshot.phase != StartupPhase::Stopping && snapshot.total != 0 {
                snapshot.phase = StartupPhase::Recovering;
            }
        }
        let snapshot = Arc::clone(&self.snapshot);
        *worker = Some(tokio::spawn(async move {
            loop {
                let next = {
                    let mut state = snapshot.lock().expect("startup state poisoned");
                    let next = state.queued_task_ids.pop_front();
                    state.current_task_id = next.clone();
                    next
                };
                let Some(id) = next else { break };
                let result = operation(id.clone()).await;
                let mut state = snapshot.lock().expect("startup state poisoned");
                state.completed += 1;
                state.current_task_id = None;
                if result.is_err() {
                    state.failed += 1;
                    // Detailed errors can include private source credentials.
                    tracing::warn!(task_id = %id, "startup task recovery failed");
                }
            }
            let mut state = snapshot.lock().expect("startup state poisoned");
            if state.phase != StartupPhase::Stopping {
                state.phase = StartupPhase::Ready;
            }
        }));
    }

    pub(crate) async fn drain(&self) -> Result<(), tokio::task::JoinError> {
        // Retain the handle in its owner even if a waiting caller is cancelled.
        let mut worker = self.worker.lock().await;
        if let Some(handle) = worker.as_mut() {
            let result = handle.await;
            worker.take();
            result?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::{Semaphore, mpsc};

    #[tokio::test]
    async fn startup_owned_plan_is_serial_and_continues_after_failure() {
        let recovery = StartupRecovery::default();
        let gate = Arc::new(Semaphore::new(0));
        let (entered, mut entries) = mpsc::unbounded_channel();
        recovery
            .start_plan(vec!["first".into(), "second".into()], {
                let gate = gate.clone();
                move |id| {
                    let gate = gate.clone();
                    let entered = entered.clone();
                    async move {
                        entered.send(id.clone()).unwrap();
                        if id == "first" {
                            gate.acquire().await.unwrap().forget();
                            Err(())
                        } else {
                            Ok(())
                        }
                    }
                }
            })
            .await;
        assert_eq!(entries.recv().await.as_deref(), Some("first"));
        let state = recovery.snapshot();
        assert_eq!(state.phase, StartupPhase::Recovering);
        assert_eq!(state.current_task_id.as_deref(), Some("first"));
        assert_eq!(
            state.queued_task_ids.into_iter().collect::<Vec<_>>(),
            vec!["second".to_owned()]
        );
        assert!(entries.try_recv().is_err());
        gate.add_permits(1);
        recovery.drain().await.unwrap();
        assert_eq!(entries.recv().await.as_deref(), Some("second"));
        let state = recovery.snapshot();
        assert_eq!(state.phase, StartupPhase::Ready);
        assert_eq!((state.total, state.completed, state.failed), (2, 2, 1));
        assert_eq!(state.current_task_id, None);
        assert!(state.queued_task_ids.is_empty());
    }

    #[tokio::test]
    async fn cancelling_a_drain_waiter_preserves_owner_and_stopping_phase() {
        let recovery = StartupRecovery::default();
        let gate = Arc::new(Semaphore::new(0));
        recovery
            .start_plan(vec!["task".into()], {
                let gate = gate.clone();
                move |_| {
                    let gate = gate.clone();
                    async move {
                        gate.acquire().await.unwrap().forget();
                        Ok(())
                    }
                }
            })
            .await;
        let mut waiting = Box::pin(recovery.drain());
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(waiting);
        recovery.close();
        gate.add_permits(1);
        recovery.drain().await.unwrap();
        assert_eq!(recovery.snapshot().phase, StartupPhase::Stopping);
        assert_eq!(recovery.snapshot().completed, 1);
    }
    #[tokio::test]
    async fn startup_api_keeps_health_shape_auth_and_stop_admission() {
        use axum::{
            body::{Body, to_bytes},
            http::{Request, StatusCode},
        };
        use tower::ServiceExt;
        let root = tempfile::tempdir().unwrap();
        let state = crate::state::AppState::new(TorrentTaskManager::new(), root.path().into());
        state.startup.snapshot.lock().unwrap().phase = StartupPhase::Recovering;
        let router = crate::app::router(state.clone());
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let value: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(value, serde_json::json!({"status":"ok"}));
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/startup")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let value: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"phase":"recovering","total":0,"completed":0,"failed":0,"currentTaskId":null,"queuedTaskIds":[]})
        );
        for path in [
            "/api/v1/torrents",
            "/api/v1/torrents/restart",
            "/api/v1/torrents/upload",
            "/api/v1/collector/start",
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CONFLICT, "{path}");
            let value: serde_json::Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap())
                    .unwrap();
            assert_eq!(value["error"]["code"], "startup_recovery_in_progress");
        }
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/stop")
                    .header("content-type", "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/torrents/missing/stop")
                    .header("content-type", "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let mut secured = state;
        secured.auth = crate::auth::AuthState::load(root.path(), Some("fixture-password".into()))
            .await
            .unwrap();
        let router = crate::app::router(secured);
        for (method, path) in [("GET", "/api/v1/startup"), ("POST", "/api/v1/torrents")] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
    }
}
