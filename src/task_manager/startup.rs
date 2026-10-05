//! Per-attempt startup ownership and the existing durable registration sequence.
//! This coordinates distinct stores; it does not make their writes transactional.
use super::*;

#[derive(Clone, Default)]
pub(super) struct StartupAttempt {
    resources: PreparationResources,
    transferred: Arc<AtomicBool>,
}

impl StartupAttempt {
    fn for_resources(resources: PreparationResources) -> Self {
        Self {
            resources,
            transferred: Arc::new(AtomicBool::new(false)),
        }
    }
    pub(super) fn resources(&self) -> PreparationResources {
        self.resources.clone()
    }
    fn transfer_to_running(&self) {
        self.transferred.store(true, Ordering::Release);
    }
    pub(super) async fn cleanup_untransferred(&self) {
        if !self.transferred.load(Ordering::Acquire) {
            self.resources.cleanup().await;
        }
    }
    async fn finish_running<F: Future<Output = Result<(), String>>>(
        &self,
        run: F,
    ) -> Result<(), String> {
        let result = std::panic::AssertUnwindSafe(run).catch_unwind().await;
        self.resources.cleanup().await;
        match result {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }
}

impl TorrentTaskManager {
    pub(super) async fn start_v2_shared_with_shutdown<F, Fut>(
        &self,
        id: String,
        file_manager: V2FileManager,
        shutdown: watch::Sender<bool>,
        source_type: TorrentTaskSourceType,
        source: Option<String>,
        task: F,
    ) -> Result<(), String>
    where
        F: FnOnce(Arc<Mutex<SharedV2DownloadState>>, watch::Sender<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        if file_manager.file().id != id {
            return Err("torrent task id does not match v2 file state".to_owned());
        }
        let _registration = self.registration.lock().await;
        let shutdown_receiver = shutdown.subscribe();
        let shared_state = Arc::new(Mutex::new(SharedV2DownloadState::new(file_manager)));
        {
            let mut tasks = self.lock_for_running_registration(&id, &shutdown).await?;
            let stop_reason = if *shutdown.borrow() {
                tasks.get(&id).and_then(|entry| entry.stop_reason)
            } else {
                None
            };
            let status = if *shutdown.borrow() {
                TorrentTaskStatus::Stopping
            } else {
                TorrentTaskStatus::Running
            };
            let runtime_state = Arc::clone(&shared_state);
            let runtime_shutdown = shutdown.clone();
            let partial_state = TorrentTaskState::V2(Arc::clone(&shared_state));
            let running = self.spawn_running_task(
                id.clone(),
                shutdown.clone(),
                // Erase the download future at the runtime ownership boundary.
                // Keep factory execution here so its panics retain worker handling.
                async move { task(runtime_state, runtime_shutdown).boxed().await },
                async move { partial_state.partial_persistence_error().await },
            );
            tasks.insert(
                id.clone(),
                TorrentTaskEntry {
                    execution: TaskExecution::download(status, running),
                    terminal_failure_after_shutdown: None,
                    operations: TaskOperations::default(),
                    shutdown: shutdown.clone(),
                    _shutdown_receiver: shutdown_receiver,
                    state: TorrentTaskState::V2(Arc::clone(&shared_state)),
                    started_at: unix_timestamp_now(),
                    source_type,
                    source,
                    stop_reason,
                    manual_peer_sender: None,
                    peer_diagnostics: PeerDiagnostics::default(),
                },
            );
        }

        Ok(())
    }

    pub(super) async fn start_v2_torrent_with_attempt(
        &self,
        source: String,
        download_directory: PathBuf,
        shutdown: watch::Sender<bool>,
        attempt: StartupAttempt,
    ) -> Result<String, String> {
        let tracker = Arc::new(TrackerManager::new());
        let mut prepared = PreparationContext::new(Arc::clone(&tracker), create_peer_id())
            .with_shutdown(shutdown.subscribe())
            .prepare_v2_file(&source, &download_directory)
            .await
            .map_err(|error| error.to_string())?;
        let configured_public_trackers = self.public_trackers().await;
        let public_trackers_added = prepend_public_tracker_tier(
            &mut prepared.tracker_tiers,
            &configured_public_trackers,
            self.max_working_trackers().await,
            prepared.file_manager.metainfo.private,
        );
        prepared.magnet_tracker_bootstrap = public_trackers_added > 0;
        tracker.telemetry().configure(
            &prepared.tracker_tiers,
            &configured_public_trackers.into_iter().collect(),
        );
        let tracker_telemetry = tracker.telemetry();
        let id = prepared.file_manager.file().id.clone();
        let file_manager = prepared.file_manager.checkpoint_copy();
        self.refresh_recovery_snapshot(
            &id,
            &shutdown,
            TorrentTaskState::V2(Arc::new(Mutex::new(SharedV2DownloadState::new(
                file_manager.checkpoint_copy(),
            )))),
        )
        .await;
        let identity = prepared.identity;
        let wire_info_hash = identity.wire_info_hash();
        let dht_runtime = if prepared.file_manager.metainfo.private {
            None
        } else {
            self.download_dht().await?
        };
        tracker.telemetry().configure_discovery(
            dht_runtime.is_some(),
            !prepared.file_manager.metainfo.private,
            false,
            !prepared.file_manager.metainfo.private,
        );
        let peer_listener = self.peer_listener().await?;
        let listener_address = peer_listener
            .local_addr()
            .map_err(|error| format!("failed to read peer listener address: {error}"))?;
        let mut routed_inbound = attempt
            .resources()
            .register_listener(peer_listener.clone(), wire_info_hash, 20)
            .await
            .map_err(|error| error.to_string())?;
        let running_attempt = attempt.clone();
        let utp_service = match self.utp_service(&peer_listener).await {
            Ok(service) => service,
            Err(error) => {
                attempt.cleanup_untransferred().await;
                return Err(error);
            }
        };
        let (peer_diagnostics_sender, mut peer_diagnostics_receiver) =
            tokio::sync::mpsc::channel(64);
        let connector = OutboundPeerConnector::utp_then_tcp(utp_service, 1024 * 1024)
            .with_diagnostics(peer_diagnostics_sender);
        let source_type = classify_source(&source);
        let start = self
            .start_v2_shared_with_shutdown(
                id.clone(),
                file_manager,
                shutdown,
                source_type,
                Some(source),
                move |shared_state, shutdown| {
                    let tracker = Arc::clone(&tracker);
                    async move {
                        running_attempt
                            .finish_running(async move {
                                run_prepared_v2_torrent_with_shared_state(
                                    prepared,
                                    shared_state,
                                    shutdown.subscribe(),
                                    false,
                                    &tracker,
                                    dht_runtime.as_ref(),
                                    Some(&mut routed_inbound),
                                    &connector,
                                    create_peer_id(),
                                    listener_address.port(),
                                    &[],
                                    std::time::Duration::from_secs(15),
                                    std::time::Duration::from_secs(10),
                                    std::time::Duration::from_secs(60),
                                    1024 * 1024,
                                )
                                .await
                                .map(|_| ())
                                .map_err(|error| error.to_string())
                            })
                            .await
                    }
                },
            )
            .await;
        if let Err(error) = start {
            attempt.cleanup_untransferred().await;
            return Err(error);
        }
        attempt.transfer_to_running();
        self.tracker_telemetry
            .write()
            .await
            .insert(id.clone(), tracker_telemetry);
        let tasks = Arc::clone(&self.tasks);
        let diagnostic_id = id.clone();
        tokio::spawn(async move {
            while let Some(event) = peer_diagnostics_receiver.recv().await {
                let mut tasks = tasks.lock().await;
                let Some(entry) = tasks.get_mut(&diagnostic_id) else {
                    return;
                };
                entry.peer_diagnostics.push(peer_diagnostic_snapshot(event));
            }
        });
        Ok(id)
    }

    pub(super) async fn start_owned_prepared_with_shutdown<F, Fut>(
        &self,
        owned: OwnedPreparedTorrent,
        shutdown: watch::Sender<bool>,
        source_type: TorrentTaskSourceType,
        source: Option<String>,
        attempt: Option<StartupAttempt>,
        runner: F,
    ) -> Result<String, String>
    where
        F: FnOnce(PreparedTorrent, watch::Sender<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        let OwnedPreparedTorrent {
            mut prepared,
            resources,
        } = owned;
        let attempt = attempt.unwrap_or_else(|| StartupAttempt::for_resources(resources));
        let running_attempt = attempt.clone();
        let shared_state = Arc::clone(&prepared.input.shared_state);
        let id = runtime::v1_identity(&shared_state).await;
        self.refresh_recovery_snapshot(
            &id,
            &shutdown,
            TorrentTaskState::V1(Arc::clone(&shared_state)),
        )
        .await;
        let tracker_telemetry = prepared.input.tracker.telemetry();
        let failed_start_cleanup = TrackerPreparationCleanup::new(
            Arc::clone(&prepared.input.tracker),
            prepared.input.info_hash,
            prepared.input.local_peer_id,
        );
        let (manual_peer_sender, manual_peer_receiver) = tokio::sync::mpsc::channel(1);
        prepared.input.manual_peer_batches = Some(manual_peer_receiver);
        let (peer_diagnostics_sender, peer_diagnostics_receiver) = tokio::sync::mpsc::channel(64);
        prepared.input.outbound_connector = prepared
            .input
            .outbound_connector
            .with_diagnostics(peer_diagnostics_sender);
        let start = self
            .start_shared(
                id.clone(),
                shared_state,
                shutdown,
                source_type,
                source,
                Some(manual_peer_sender),
                Some(peer_diagnostics_receiver),
                move |_, shutdown| async move {
                    running_attempt
                        .finish_running(async move { runner(prepared, shutdown).await })
                        .await
                },
            )
            .await;
        if let Err(error) = start {
            attempt.cleanup_untransferred().await;
            failed_start_cleanup.cleanup().await;
            return Err(error);
        }
        // Registration has published the runtime; transfer before any next await.
        attempt.transfer_to_running();
        self.tracker_telemetry
            .write()
            .await
            .insert(id.clone(), tracker_telemetry);
        Ok(id)
    }

    pub(super) async fn start_torrent_with_attempt(
        &self,
        source: String,
        download_directory: PathBuf,
        tracker: Arc<TrackerManager>,
        local_peer_id: [u8; 20],
        shutdown: watch::Sender<bool>,
        attempt: StartupAttempt,
    ) -> Result<PrepareOutcome<String>, String> {
        let source_type = classify_source(&source);
        let dht_runtime = self.download_dht().await?;
        let peer_listener = self.peer_listener().await?;
        let lsd_service = self.lsd_service(&peer_listener).await?;
        let utp_service = self.utp_service(&peer_listener).await?;
        let prepared = PreparationContext::new(tracker, local_peer_id)
            .with_shutdown(shutdown.subscribe())
            .with_dht_handle(dht_runtime)
            .with_shared_services(peer_listener, Some(lsd_service), Some(utp_service))
            .with_public_trackers(self.public_trackers().await)
            .prepare_owned_with_resources(source.clone(), download_directory, attempt.resources())
            .await
            .map_err(|error| error.to_string())?;
        let mut prepared = match prepared {
            PrepareOutcome::Ready(prepared) => prepared,
            PrepareOutcome::ContinueMetadata(reason) => {
                return Ok(PrepareOutcome::ContinueMetadata(reason));
            }
        };
        let private = runtime::v1_is_private(&prepared.prepared.input.shared_state).await;
        let configured_public_trackers = self.public_trackers().await;
        let public_trackers_added = prepend_public_tracker_tier(
            &mut prepared.prepared.input.tracker_tiers,
            &configured_public_trackers,
            self.max_working_trackers().await,
            private,
        );
        prepared.prepared.input.public_tracker_discovery = public_trackers_added > 0;
        prepared.prepared.input.tracker.telemetry().configure(
            &prepared.prepared.input.tracker_tiers,
            &configured_public_trackers.into_iter().collect(),
        );
        prepared
            .prepared
            .input
            .tracker
            .telemetry()
            .configure_discovery(
                prepared.prepared.input.dht_runtime.is_some(),
                !private,
                prepared.prepared.input.lsd_peers.is_some(),
                !private,
            );
        self.start_owned_prepared_with_shutdown(
            prepared,
            shutdown,
            source_type,
            Some(source),
            Some(attempt),
            |prepared, shutdown| async move {
                run_prepared_torrent_owned(prepared, shutdown)
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            },
        )
        .await
        .map(PrepareOutcome::Ready)
    }

    pub(super) async fn fail_handoff_after_pending_remove(
        &self,
        pending_id: &str,
        actual_id: &str,
        persistence_error: String,
        shutdown: &watch::Sender<bool>,
    ) {
        let error = format!(
            "failed to remove persisted pending torrent task after handoff: {persistence_error}"
        );
        {
            let mut tasks = self.tasks.lock().await;
            if pending_id != actual_id
                && let Some(pending) = tasks.get_mut(pending_id)
                && matches!(pending.state, TorrentTaskState::PendingMetadata { .. })
            {
                pending.execution.publish_status(TorrentTaskStatus::Failed {
                    error: error.clone(),
                });
            }
            if let Some(actual) = tasks.get_mut(actual_id) {
                if matches!(
                    actual.phase().status,
                    TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
                ) {
                    actual.execution.publish_status(TorrentTaskStatus::Stopping);
                    actual.terminal_failure_after_shutdown = Some(error.clone());
                } else {
                    actual.execution.publish_status(TorrentTaskStatus::Failed {
                        error: error.clone(),
                    });
                }
            }
        }
        if shutdown.send(true).is_err() {
            let mut tasks = self.tasks.lock().await;
            if let Some(actual) = tasks.get_mut(actual_id) {
                actual.execution.publish_status(TorrentTaskStatus::Failed {
                    error: format!("{error}; shutdown receiver was dropped"),
                });
                actual.terminal_failure_after_shutdown = None;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn start_shared<F, Fut>(
        &self,
        id: String,
        shared_state: Arc<Mutex<SharedDownloadState>>,
        shutdown: watch::Sender<bool>,
        source_type: TorrentTaskSourceType,
        source: Option<String>,
        manual_peer_sender: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
        peer_diagnostics_receiver: Option<tokio::sync::mpsc::Receiver<OutboundPeerConnectionEvent>>,
        task: F,
    ) -> Result<(), String>
    where
        F: FnOnce(Arc<Mutex<SharedDownloadState>>, watch::Sender<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        let _registration = self.registration.lock().await;
        {
            let mut tasks = self.lock_for_running_registration(&id, &shutdown).await?;
            let stop_reason = if *shutdown.borrow() {
                tasks.get(&id).and_then(|entry| entry.stop_reason)
            } else {
                None
            };
            let status = if *shutdown.borrow() {
                TorrentTaskStatus::Stopping
            } else {
                TorrentTaskStatus::Running
            };
            let runtime_state = Arc::clone(&shared_state);
            let runtime_shutdown = shutdown.clone();
            let partial_state = TorrentTaskState::V1(Arc::clone(&shared_state));
            let running = self.spawn_running_task(
                id.clone(),
                shutdown.clone(),
                // Erase the download future at the runtime ownership boundary.
                // Keep factory execution here so its panics retain worker handling.
                async move { task(runtime_state, runtime_shutdown).boxed().await },
                async move { partial_state.partial_persistence_error().await },
            );
            tasks.insert(
                id.clone(),
                TorrentTaskEntry {
                    execution: TaskExecution::download(status, running),
                    terminal_failure_after_shutdown: None,
                    operations: TaskOperations::default(),
                    shutdown: shutdown.clone(),
                    _shutdown_receiver: shutdown.subscribe(),
                    state: TorrentTaskState::V1(Arc::clone(&shared_state)),
                    started_at: unix_timestamp_now(),
                    source_type,
                    source,
                    stop_reason,
                    manual_peer_sender,
                    peer_diagnostics: PeerDiagnostics::default(),
                },
            );
        }

        if let Some(mut diagnostics) = peer_diagnostics_receiver {
            let tasks = Arc::clone(&self.tasks);
            let diagnostic_id = id.clone();
            tokio::spawn(async move {
                while let Some(event) = diagnostics.recv().await {
                    let mut tasks = tasks.lock().await;
                    let Some(entry) = tasks.get_mut(&diagnostic_id) else {
                        return;
                    };
                    entry.peer_diagnostics.push(peer_diagnostic_snapshot(event));
                }
            });
        }

        Ok(())
    }

    pub(super) async fn lock_for_running_registration(
        &self,
        id: &str,
        shutdown: &watch::Sender<bool>,
    ) -> Result<TaskRegistryGuard<'_>, String> {
        let validate = |tasks: &HashMap<String, TorrentTaskEntry>| {
            if self.shutting_down.load(Ordering::Acquire) {
                return Err("service is shutting down".to_owned());
            }
            if tasks.values().any(|entry| {
                entry.phase().recovery.is_some()
                    && entry.shutdown.same_channel(shutdown)
                    && *shutdown.borrow()
            }) {
                return Err("task recovery was cancelled".into());
            }
            if tasks.iter().any(|(registered_id, entry)| {
                entry.phase().recovery.is_some()
                    && entry.shutdown.same_channel(shutdown)
                    && !matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
                    && registered_id != id
            }) {
                return Err("recovery source identity no longer matches its checkpoint".into());
            }
            if tasks.get(id).is_some_and(|entry| {
                entry.phase().recovery.is_some()
                    && (!entry.shutdown.same_channel(shutdown) || *shutdown.borrow())
            }) {
                return Err("task recovery was cancelled or replaced".into());
            }
            if tasks.get(id).is_some_and(|entry| {
                matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
                    && !entry.shutdown.same_channel(shutdown)
            }) {
                return Err("pending task generation has changed".into());
            }
            if tasks.get(id).is_some_and(|entry| {
                matches!(
                    entry.phase().status,
                    TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
                ) || matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
                    && entry.phase().status != TorrentTaskStatus::ResolvingMetadata
            }) {
                return Err("torrent task is already active".to_owned());
            }
            Ok(())
        };
        // A restored pending source can resolve to a different checkpoint ID.
        // Its accepted control still owns the generation and must precede handoff.
        let recovery_owner = self
            .tasks
            .lock()
            .await
            .iter()
            .find_map(|(owner_id, entry)| {
                (entry.phase().recovery.is_some() && entry.shutdown.same_channel(shutdown))
                    .then(|| owner_id.clone())
            });
        let tasks = Self::lock_after_pending_source_write(
            &self.tasks,
            recovery_owner.as_deref().unwrap_or(id),
        )
        .await;
        validate(&tasks)?;
        // Pending registration already persisted running intent. Clearing it again
        // during handoff could erase a concurrent user pause or shutdown marker.
        let pending_handoff = tasks
            .get(id)
            .is_some_and(|entry| matches!(entry.state, TorrentTaskState::PendingMetadata { .. }));
        if *shutdown.borrow() || pending_handoff || recovery_owner.is_some() {
            return Ok(tasks);
        }
        drop(tasks);
        if let Some(store) = &self.stop_reason_store {
            store.remove(id).await.map_err(|error| error.to_string())?;
        }
        let tasks = Self::lock_after_pending_source_write(&self.tasks, id).await;
        validate(&tasks)?;
        Ok(tasks)
    }

    pub(super) async fn complete_metadata_handoff(
        &self,
        pending_id: &str,
        actual_id: &str,
        worker_shutdown: &watch::Sender<bool>,
    ) {
        // Serialize durable handoff cleanup with an admitted peer
        // save without holding the registry over pending-store I/O.
        let (finished, pending) = watch::channel(None);
        {
            let mut tasks = Self::lock_after_pending_source_write(&self.tasks, pending_id).await;
            let Some(entry) = tasks.get_mut(pending_id) else {
                return;
            };
            if !entry.shutdown.same_channel(worker_shutdown) {
                return;
            }
            entry
                .operations
                .install_pending_source_write(pending.clone());
        }
        let removal = if let Some(store) = &self.pending_store {
            store.remove(pending_id).await.map(|_| ())
        } else {
            Ok(())
        };
        if let Err(error) = &removal {
            self.fail_handoff_after_pending_remove(
                pending_id,
                actual_id,
                error.to_string(),
                worker_shutdown,
            )
            .await;
        }
        {
            let mut tasks = self.tasks.lock().await;
            if let Some(entry) = tasks.get_mut(pending_id)
                && entry.operations.owns_pending_source_write(&pending)
            {
                entry.operations.clear_pending_source_write(&pending);
                if removal.is_ok()
                    && actual_id != pending_id
                    && matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
                {
                    tasks.remove(pending_id);
                }
            }
        }
        // Handoff failures are already published on the affected task(s).
        finished.send_replace(Some(Ok(())));
    }
}

#[cfg(test)]
mod tests;
