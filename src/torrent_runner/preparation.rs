//! Shared preparation policy and typed continuation boundary for CLI and service.
use super::*;
use crate::magnet_bootstrap::MetadataContinuation;

#[derive(Debug)]
pub enum PrepareOutcome<T = PreparedTorrent> {
    Ready(T),
    ContinueMetadata(MetadataContinuation),
}

impl<T> PrepareOutcome<T> {
    /// Compatibility boundary for callers whose existing API is Result-only.
    pub fn into_result(self) -> Result<T, MetadataContinuation> {
        match self {
            Self::Ready(prepared) => Ok(prepared),
            Self::ContinueMetadata(reason) => Err(reason),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PreparationFailure(String);

impl std::fmt::Display for PreparationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl Error for PreparationFailure {}

// Consume the non-Send boxed error before awaiting Tracker cleanup. Only the
// actual typed error is a continuation; matching third-party prose is unsafe.
fn classify<T>(result: Result<T, Box<dyn Error>>) -> Result<PrepareOutcome<T>, PreparationFailure> {
    match result {
        Ok(prepared) => Ok(PrepareOutcome::Ready(prepared)),
        Err(error) => match error.downcast::<MetadataContinuation>() {
            Ok(reason) => Ok(PrepareOutcome::ContinueMetadata(*reason)),
            Err(error) => Err(PreparationFailure(error.to_string())),
        },
    }
}

/// Per-attempt resources. An outer metadata worker can retain this clone while
/// dropping its preparation future, then explicitly drain only that attempt.
#[derive(Clone, Default)]
pub(crate) struct PreparationResources {
    inner: Arc<tokio::sync::Mutex<PreparationState>>,
}

#[derive(Default)]
struct PreparationState {
    discovery: DiscoveryPipeline,
    routes: PreparationRoutes,
}

#[derive(Default)]
pub(super) struct PreparationRoutes {
    pub(super) listener: Option<(
        SharedPeerListener,
        [u8; 20],
        Option<crate::peer::inbound::InboundRegistration>,
    )>,
    pub(super) lsd: Option<(
        SharedLsdService,
        [u8; 20],
        Option<crate::lsd::LsdRegistration>,
    )>,
}

impl PreparationResources {
    #[cfg(test)]
    pub(crate) async fn hold_attempt_for_test(&self, ready: tokio::sync::oneshot::Sender<()>) {
        let _state = self.inner.lock().await;
        ready.send(()).unwrap();
        std::future::pending::<()>().await;
    }

    pub(crate) async fn register_listener(
        &self,
        listener: SharedPeerListener,
        hash: [u8; 20],
        capacity: usize,
    ) -> Result<tokio::sync::mpsc::Receiver<RoutedInboundPeer>, String> {
        let mut state = self.inner.lock().await;
        let (receiver, token) = listener.register_owned(hash, capacity).await?;
        state.routes.listener = Some((listener, hash, Some(token)));
        Ok(receiver)
    }

    pub(crate) async fn cleanup(&self) {
        let mut state = self.inner.lock().await;
        state.discovery.shutdown().await.log_failures();
        if let Some((listener, hash, token)) = &state.routes.listener {
            match token {
                Some(token) => {
                    listener.unregister_owned(token).await;
                }
                None => {
                    listener.unregister(hash).await;
                }
            }
        }
        if let Some((lsd, hash, token)) = &state.routes.lsd {
            match token {
                Some(token) => {
                    lsd.unregister_owned(token).await;
                }
                None => {
                    lsd.unregister(hash).await;
                }
            }
        }
        // Retain identities until every await completes so a cancelled cleanup
        // can be resumed. Owned route tokens cannot unregister a replacement.
        state.routes = PreparationRoutes::default();
    }

    async fn into_compatibility(self) {
        let mut state = self.inner.lock().await;
        std::mem::take(&mut state.discovery).supervise_receiver_compatibility();
        state.routes = PreparationRoutes::default();
    }
}

/// Internal result. Public literal-based PreparedTorrent remains unchanged.
pub(crate) struct OwnedPreparedTorrent {
    pub(crate) prepared: PreparedTorrent,
    pub(crate) resources: PreparationResources,
}

impl OwnedPreparedTorrent {
    pub(crate) fn legacy(prepared: PreparedTorrent) -> Self {
        let routes = PreparationRoutes {
            listener: Some((
                prepared.input.listener.clone(),
                prepared.input.info_hash,
                None,
            )),
            lsd: Some((
                prepared.input.lsd_service.clone(),
                prepared.input.info_hash,
                None,
            )),
        };
        Self {
            prepared,
            resources: PreparationResources {
                inner: Arc::new(tokio::sync::Mutex::new(PreparationState {
                    routes,
                    discovery: DiscoveryPipeline::default(),
                })),
            },
        }
    }

    async fn into_legacy(self) -> PreparedTorrent {
        self.resources.into_compatibility().await;
        self.prepared
    }
}

pub struct PreparationContext {
    pub(super) dht_runtime: Option<DhtDiscoverySource>,
    pub(super) tracker_source_ips: Vec<std::net::IpAddr>,
    pub(super) mse_enabled: bool,
    pub(super) peer_listener: Option<SharedPeerListener>,
    pub(super) lsd_service: Option<SharedLsdService>,
    pub(super) utp_service: Option<SharedUtpService>,
    pub(super) tracker: Arc<TrackerManager>,
    pub(super) local_peer_id: [u8; 20],
    pub(super) metadata_public_trackers: Vec<String>,
    pub(super) shutdown: Option<watch::Receiver<bool>>,
}

impl PreparationContext {
    pub fn new(tracker: Arc<TrackerManager>, local_peer_id: [u8; 20]) -> Self {
        Self {
            dht_runtime: None,
            tracker_source_ips: Vec::new(),
            mse_enabled: false,
            peer_listener: None,
            lsd_service: None,
            utp_service: None,
            tracker,
            local_peer_id,
            metadata_public_trackers: Vec::new(),
            shutdown: None,
        }
    }

    /// Cooperatively cancel preparation after the currently awaited I/O completes.
    pub fn with_shutdown(mut self, shutdown: watch::Receiver<bool>) -> Self {
        self.shutdown = Some(shutdown);
        self
    }

    pub fn with_dht_config(mut self, runtime: Option<DhtRuntimeConfig>) -> Self {
        self.dht_runtime = runtime.map(DhtDiscoverySource::Direct);
        self
    }

    pub fn with_dht_handle(mut self, runtime: Option<DhtRuntimeHandle>) -> Self {
        self.dht_runtime = runtime.map(DhtDiscoverySource::Shared);
        self
    }

    pub fn with_tracker_source_ips(mut self, ips: Vec<std::net::IpAddr>) -> Self {
        self.tracker_source_ips = ips;
        self
    }

    pub fn with_mse(mut self, enabled: bool) -> Self {
        self.mse_enabled = enabled;
        self
    }

    pub fn with_public_trackers(mut self, trackers: Vec<String>) -> Self {
        self.metadata_public_trackers = trackers;
        self
    }

    pub fn with_shared_services(
        mut self,
        listener: SharedPeerListener,
        lsd: Option<SharedLsdService>,
        utp: Option<SharedUtpService>,
    ) -> Self {
        self.peer_listener = Some(listener);
        self.lsd_service = lsd;
        self.utp_service = utp;
        self
    }

    pub async fn prepare(
        self,
        source: String,
        download_directory: PathBuf,
    ) -> Result<PrepareOutcome, PreparationFailure> {
        match self.prepare_owned(source, download_directory).await? {
            PrepareOutcome::Ready(prepared) => {
                Ok(PrepareOutcome::Ready(prepared.into_legacy().await))
            }
            PrepareOutcome::ContinueMetadata(reason) => {
                Ok(PrepareOutcome::ContinueMetadata(reason))
            }
        }
    }

    pub(crate) async fn prepare_owned(
        self,
        source: String,
        download_directory: PathBuf,
    ) -> Result<PrepareOutcome<OwnedPreparedTorrent>, PreparationFailure> {
        self.prepare_owned_with_resources(
            source,
            download_directory,
            PreparationResources::default(),
        )
        .await
    }

    pub(crate) async fn prepare_owned_with_resources(
        self,
        source: String,
        download_directory: PathBuf,
        resources: PreparationResources,
    ) -> Result<PrepareOutcome<OwnedPreparedTorrent>, PreparationFailure> {
        let cleanup = TrackerPreparationCleanup::for_source(
            &source,
            Arc::clone(&self.tracker),
            self.local_peer_id,
        )
        .map_err(|error| PreparationFailure(error.to_string()))?;
        let mut state = resources.inner.lock().await;
        let PreparationState { discovery, routes } = &mut *state;
        let result = classify(
            prepare_torrent_with_discovery(
                source,
                download_directory,
                self.dht_runtime,
                self.tracker_source_ips,
                self.mse_enabled,
                self.peer_listener,
                self.lsd_service,
                self.utp_service,
                self.tracker,
                self.local_peer_id,
                self.metadata_public_trackers,
                self.shutdown,
                discovery,
                routes,
            )
            .await,
        );
        drop(state);
        match result {
            Ok(PrepareOutcome::Ready(prepared)) => {
                Ok(PrepareOutcome::Ready(OwnedPreparedTorrent {
                    prepared,
                    resources,
                }))
            }
            other => {
                resources.cleanup().await;
                if let Some(cleanup) = cleanup {
                    cleanup.cleanup().await;
                }
                match other {
                    Ok(PrepareOutcome::ContinueMetadata(reason)) => {
                        Ok(PrepareOutcome::ContinueMetadata(reason))
                    }
                    Err(error) => Err(error),
                    Ok(PrepareOutcome::Ready(_)) => unreachable!(),
                }
            }
        }
    }

    pub async fn prepare_v2_file(
        &self,
        source: &str,
        directory: &Path,
    ) -> Result<PreparedV2Torrent, PreparationFailure> {
        prepare_v2_torrent_file_with_shutdown(source, directory, self.shutdown.as_ref())
            .await
            .map_err(|error| PreparationFailure(error.to_string()))
    }

    pub async fn prepare_v2_magnet(
        &self,
        magnet: &V2MagnetLink,
        connector: &OutboundPeerConnector,
        directory: &Path,
        dht: Option<&DhtRuntimeHandle>,
        listen_port: u16,
    ) -> Result<PreparedV2Torrent, PreparationFailure> {
        prepare_v2_magnet_with_connector(
            magnet,
            connector,
            directory,
            &self.tracker,
            dht,
            self.local_peer_id,
            listen_port,
            &self.tracker_source_ips,
            Duration::from_secs(15),
            Duration::from_secs(10),
            Duration::from_secs(60),
            1024 * 1024,
        )
        .await
        .map_err(|error| PreparationFailure(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_continuations_preserve_legacy_text_without_accepting_spoofs() {
        for reason in [
            MetadataContinuation::UnfinishedCandidates,
            MetadataContinuation::ActivePeers,
            MetadataContinuation::ActiveTracker,
        ] {
            let text = reason.to_string();
            let typed = classify::<()>(Err(Box::new(reason))).unwrap();
            assert!(matches!(typed, PrepareOutcome::ContinueMetadata(actual) if actual == reason));
            assert_eq!(typed.into_result().unwrap_err().to_string(), text);
            let spoof = classify::<()>(Err(std::io::Error::other(text.clone()).into()));
            assert_eq!(spoof.unwrap_err().to_string(), text);
        }
        assert!(matches!(
            classify(Ok::<_, Box<dyn Error>>(7)),
            Ok(PrepareOutcome::Ready(7))
        ));
    }

    #[tokio::test]
    async fn legacy_prepare_wrapper_keeps_io_error_downcast_for_preparation_failure() {
        let directory = tempfile::tempdir().unwrap();
        let error = prepare_torrent_with_dht_and_tracker_sources_and_mse_using_tracker(
            "missing.torrent".into(),
            directory.path().into(),
            None,
            vec!["127.0.0.1".parse().unwrap(), "::1".parse().unwrap()],
            false,
            Arc::new(TrackerManager::new()),
            create_peer_id(),
        )
        .await
        .err()
        .expect("mixed address families must fail before listener bind");
        let io = error
            .downcast_ref::<std::io::Error>()
            .expect("legacy io::Error boundary");
        assert_eq!(io.kind(), std::io::ErrorKind::Other);
        assert_eq!(
            io.to_string(),
            "IPv4 and IPv6 tracker sources cannot share the current single peer listener"
        );
    }

    #[tokio::test]
    async fn legacy_prepare_wrapper_keeps_early_magnet_parse_error_unwrapped() {
        let directory = tempfile::tempdir().unwrap();
        let source = "magnet:?dn=missing-topic";
        let original = TrackerPreparationCleanup::for_source(
            source,
            Arc::new(TrackerManager::new()),
            create_peer_id(),
        )
        .err()
        .unwrap();
        let error = prepare_torrent(source.into(), directory.path().into())
            .await
            .err()
            .expect("invalid magnet must fail");
        assert_eq!(error.to_string(), original.to_string());
        assert!(error.downcast_ref::<std::io::Error>().is_none());
        assert!(error.downcast_ref::<PreparationFailure>().is_none());
    }

    #[test]
    fn classified_outcomes_and_failures_are_send() {
        fn assert_send<T: Send>() {}
        assert_send::<PrepareOutcome>();
        assert_send::<PreparationFailure>();
    }
    #[tokio::test]
    async fn retained_attempt_resources_drain_after_inner_future_is_cancelled() {
        let listener =
            SharedPeerListener::bind("127.0.0.1".parse().unwrap(), &[0], Duration::from_secs(1))
                .await
                .unwrap();
        let lsd = SharedLsdService::without_socket(listener.local_addr().unwrap().port());
        let resources = PreparationResources::default();
        let preparing_resources = resources.clone();
        let (source, mut input) = tokio::sync::mpsc::channel::<()>(1);
        let (registered, ready) = tokio::sync::oneshot::channel();
        let hash = [0x73; 20];
        let preparing_listener = listener.clone();
        let preparing_lsd = lsd.clone();
        let mut preparing = Box::pin(async move {
            let mut state = preparing_resources.inner.lock().await;
            let (_inbound, token) = preparing_listener.register_owned(hash, 1).await.unwrap();
            state.routes.listener = Some((preparing_listener, hash, Some(token)));
            let (_lsd, token) = preparing_lsd.register_owned(hash, 1).await.unwrap();
            state.routes.lsd = Some((preparing_lsd, hash, Some(token)));
            state
                .discovery
                .spawn("attempt handoff", FinishPolicy::Abort, async move {
                    input.recv().await;
                    Ok(())
                });
            registered.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        tokio::select! {
            () = &mut preparing => panic!("preparation should remain in progress"),
            result = ready => result.unwrap(),
        }
        drop(preparing);
        assert!(!source.is_closed(), "outer attempt still owns the worker");
        resources.cleanup().await;
        assert!(
            source.is_closed(),
            "explicit cleanup joined the handoff worker"
        );
        let (_input, token) = listener.register_owned(hash, 1).await.unwrap();
        let (_peers, lsd_token) = lsd.register_owned(hash, 1).await.unwrap();
        // Repeating the old attempt cleanup must not remove either new route.
        resources.cleanup().await;
        assert!(listener.register_owned(hash, 1).await.is_err());
        assert!(lsd.register_owned(hash, 1).await.is_err());
        listener.unregister_owned(&token).await;
        lsd.unregister_owned(&lsd_token).await;
    }
}
