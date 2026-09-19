//! Service-owned manual DHT access, independent of collection workers.
use crate::{error::ApiError, state::AppState};
use axum::{Json, extract::State};
use rbittorrent::dht::{runtime::DhtRuntimeHandle, shared::SharedDhtPool};
use std::sync::Arc;
use tokio::sync::{Mutex, Semaphore};

#[derive(Clone)]
pub(crate) struct ServiceDht {
    pool: SharedDhtPool,
    lease: Arc<Mutex<Lease>>,
    pub(crate) additions: Arc<Semaphore>,
}
#[derive(Default)]
struct Lease {
    runtime: Option<DhtRuntimeHandle>,
    closed: bool,
}
impl ServiceDht {
    pub fn new(pool: SharedDhtPool) -> Self {
        Self {
            pool,
            lease: Arc::default(),
            additions: Arc::new(Semaphore::new(4)),
        }
    }
    async fn runtime(&self) -> Result<DhtRuntimeHandle, ApiError> {
        let mut lease = self.lease.lock().await;
        if lease.closed {
            return Err(ApiError::from_add_node_error(
                rbittorrent::dht::manual_node::AddNodeError::Unavailable,
            ));
        }
        if lease.runtime.is_none() {
            lease.runtime = Some(self.pool.acquire().await.map_err(|_| {
                ApiError::from_add_node_error(
                    rbittorrent::dht::manual_node::AddNodeError::Unavailable,
                )
            })?);
        }
        Ok(lease.runtime.as_ref().unwrap().clone())
    }
    pub async fn shutdown(&self) {
        let mut lease = self.lease.lock().await;
        lease.closed = true;
        lease.runtime.take();
        drop(lease);
        self.pool.wait_if_idle().await;
    }
}
#[derive(serde::Deserialize)]
pub(crate) struct AddNodeRequest {
    address: String,
}
pub(crate) async fn add_node(
    State(state): State<AppState>,
    Json(request): Json<AddNodeRequest>,
) -> Result<Json<rbittorrent::dht::manual_node::AddedNode>, ApiError> {
    let dht = state.dht.as_ref().ok_or_else(|| {
        ApiError::from_add_node_error(rbittorrent::dht::manual_node::AddNodeError::Unavailable)
    })?;
    let _permit = dht
        .additions
        .try_acquire()
        .map_err(|_| ApiError::dht_node_busy())?;
    let runtime = dht.runtime().await?;
    rbittorrent::dht::manual_node::add_node(&runtime, &request.address)
        .await
        .map(Json)
        .map_err(ApiError::from_add_node_error)
}
