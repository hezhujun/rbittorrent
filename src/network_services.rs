//! Shared network owners and lazy leases used by task execution and collectors.
//! Cloning retains the same listener and service owners; LSD slots remain weak.
use std::sync::Arc;

use tokio::sync::{Mutex, RwLock};

use crate::dht::runtime::DhtRuntimeHandle;
use crate::lsd::SharedLsdService;
use crate::peer::transport::SharedUtpService;

#[derive(Clone, Default)]
pub struct NetworkServices {
    dht_runtime: Option<DhtRuntimeHandle>,
    shared_dht: Arc<RwLock<Option<crate::dht::shared::SharedDhtPool>>>,
    pub(crate) peer_listener: Arc<Mutex<Option<crate::peer::inbound::SharedPeerListener>>>,
    // Keep a lazy pool generation alive for as long as its peer listeners exist.
    pub(crate) peer_dht_lease: Arc<Mutex<Option<DhtRuntimeHandle>>>,
    pub(crate) lsd_service: Arc<Mutex<[Option<crate::lsd::WeakLsdService>; 2]>>,
    pub(crate) utp_service: Arc<Mutex<Option<SharedUtpService>>>,
}

impl NetworkServices {
    pub(crate) fn using_dht_runtime(mut self, runtime: DhtRuntimeHandle) -> Self {
        self.dht_runtime = Some(runtime);
        self
    }

    pub(crate) fn with_peer_listener(listener: crate::peer::inbound::SharedPeerListener) -> Self {
        Self {
            peer_listener: Arc::new(Mutex::new(Some(listener))),
            ..Self::default()
        }
    }

    pub async fn configure_shared_dht(&self, pool: crate::dht::shared::SharedDhtPool) {
        *self.shared_dht.write().await = Some(pool);
    }
    pub(crate) async fn download_dht(&self) -> Result<Option<DhtRuntimeHandle>, String> {
        if let Some(runtime) = &self.dht_runtime {
            return Ok(Some(runtime.clone()));
        }
        let pool = self.shared_dht.read().await.clone();
        match pool {
            Some(pool) => pool.acquire().await.map(Some),
            None => Ok(None),
        }
    }
    pub(crate) async fn peer_listener(
        &self,
    ) -> Result<crate::peer::inbound::SharedPeerListener, String> {
        let mut peer_listener = self.peer_listener.lock().await;
        if let Some(listener) = peer_listener.as_ref() {
            return Ok(listener.clone());
        }
        let runtime = self.download_dht().await?;
        let Some(runtime) = runtime else {
            let (listener, service) = crate::peer::transport::bind_peer_services_on_same_port(
                std::net::Ipv4Addr::UNSPECIFIED.into(),
                &[6881, 6882, 6883, 0],
                std::time::Duration::from_secs(15),
                1024 * 1024,
            )
            .await
            .map_err(|error| format!("failed to bind shared peer services: {error}"))?;
            *self.utp_service.lock().await = Some(service);
            *peer_listener = Some(listener.clone());
            return Ok(listener);
        };
        let address = runtime.local_address();
        let ip = (*address.ip()).into();
        let ports = [address.port()];
        let listener = crate::peer::inbound::SharedPeerListener::bind(
            ip,
            &ports,
            std::time::Duration::from_secs(15),
        )
        .await
        .map_err(|error| format!("failed to bind shared peer listener: {error}"))?;
        if self.dht_runtime.is_none() {
            // Publish both services only after the fixed TCP port and shared UDP
            // subscription succeed. Never fall back to a different peer port.
            let endpoint = runtime
                .shared_udp(address.into())
                .ok_or("shared DHT UDP endpoint is unavailable")?;
            let service = SharedUtpService::from_shared_udp_with_inbound_router(
                endpoint,
                listener.router(),
                listener.handshake_timeout(),
                1024 * 1024,
            )
            .map_err(|error| format!("failed to attach shared uTP service: {error}"))?;
            *self.peer_dht_lease.lock().await = Some(runtime);
            *self.utp_service.lock().await = Some(service);
        }
        *peer_listener = Some(listener.clone());
        Ok(listener)
    }

    pub(crate) async fn lsd_service(
        &self,
        peer_listener: &crate::peer::inbound::SharedPeerListener,
    ) -> Result<SharedLsdService, String> {
        self.acquire_lsd(peer_listener.local_addr().map_err(|e| e.to_string())?)
            .await
    }
    pub async fn acquire_lsd(
        &self,
        address: std::net::SocketAddr,
    ) -> Result<SharedLsdService, String> {
        let mut slots = self.lsd_service.lock().await;
        let lsd_service = &mut slots[usize::from(address.is_ipv6())];
        if let Some(service) = lsd_service.as_ref().and_then(|service| service.upgrade()) {
            if address.port() != 0 {
                service.set_listener_port(address.port());
            }
            return Ok(service);
        }
        let service = SharedLsdService::bind_shared(address)
            .await
            .map_err(|error| format!("failed to bind shared LSD service: {error}"))?;
        *lsd_service = Some(service.downgrade());
        Ok(service)
    }

    pub(crate) async fn utp_service(
        &self,
        peer_listener: &crate::peer::inbound::SharedPeerListener,
    ) -> Result<SharedUtpService, String> {
        let mut utp_service = self.utp_service.lock().await;
        if let Some(service) = utp_service.as_ref() {
            return Ok(service.clone());
        }
        let listener_address = peer_listener
            .local_addr()
            .map_err(|error| format!("failed to read peer listener address: {error}"))?;
        let runtime = self.download_dht().await?;
        let endpoint = runtime
            .as_ref()
            .and_then(|runtime| runtime.shared_udp(listener_address));
        let shares_dht = endpoint.is_some();
        let service = if let Some(endpoint) = endpoint {
            SharedUtpService::from_shared_udp_with_inbound_router(
                endpoint,
                peer_listener.router(),
                peer_listener.handshake_timeout(),
                1024 * 1024,
            )
        } else {
            SharedUtpService::bind_with_inbound_router(
                listener_address,
                peer_listener.router(),
                peer_listener.handshake_timeout(),
                1024 * 1024,
            )
            .await
        }
        .map_err(|error| format!("failed to bind shared uTP service: {error}"))?;
        if shares_dht && self.dht_runtime.is_none() {
            *self.peer_dht_lease.lock().await = runtime;
        }
        *utp_service = Some(service.clone());
        Ok(service)
    }
}
