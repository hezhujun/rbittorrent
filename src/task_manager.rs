use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, watch};

use crate::dht::runtime::DhtRuntimeHandle;
use crate::file_manager::{FileManager, V2FileManager};
use crate::lsd::SharedLsdService;
use crate::magnet::MagnetDocument;
use crate::peer::session::{SharedDownloadState, SharedV2DownloadState};
use crate::peer::transport::{OutboundPeerConnector, SharedUtpService};
use crate::torrent_runner::{
    PreparedTorrent, create_peer_id, prepare_torrent_with_dht_handle_and_services,
    prepare_v2_torrent_file, run_prepared_torrent, run_prepared_v2_torrent_with_shared_state,
};
use crate::tracker::tracker_manager::TrackerManager;

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentTaskStatus {
    ResolvingMetadata,
    WaitingForRetry {
        attempt: u32,
        next_retry_at: u64,
        last_error: String,
    },
    Running,
    Stopping,
    Stopped,
    Completed,
    Failed {
        error: String,
    },
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentTaskSourceType {
    Magnet,
    Http,
    TorrentFile,
    Unknown,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum TorrentTaskStopError {
    NotFound,
    NotRunning,
    CheckpointFailed(String),
    ShutdownReceiverDropped,
}

impl std::fmt::Display for TorrentTaskStopError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => formatter.write_str("torrent task was not found"),
            Self::NotRunning => formatter.write_str("torrent task is not running"),
            Self::CheckpointFailed(error) => {
                write!(formatter, "failed to checkpoint torrent state: {error}")
            }
            Self::ShutdownReceiverDropped => {
                formatter.write_str("torrent task shutdown receiver was dropped")
            }
        }
    }
}

impl std::error::Error for TorrentTaskStopError {}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum TorrentTaskRemoveError {
    NotFound,
    Active,
}

impl std::fmt::Display for TorrentTaskRemoveError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => formatter.write_str("torrent task was not found"),
            Self::Active => formatter.write_str("active torrent task cannot be removed"),
        }
    }
}

impl std::error::Error for TorrentTaskRemoveError {}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum TorrentTaskRestartError {
    NotFound,
    Active,
    SourceUnavailable,
    StartFailed(String),
}

impl std::fmt::Display for TorrentTaskRestartError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => formatter.write_str("torrent task was not found"),
            Self::Active => formatter.write_str("active torrent task cannot be restarted"),
            Self::SourceUnavailable => formatter.write_str("torrent task source is unavailable"),
            Self::StartFailed(error) => {
                write!(formatter, "failed to restart torrent task: {error}")
            }
        }
    }
}

impl std::error::Error for TorrentTaskRestartError {}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct TorrentTaskSnapshot {
    pub id: String,
    pub name: String,
    pub status: TorrentTaskStatus,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub uploaded_bytes: u64,
    pub left_bytes: u64,
    pub download_bytes_per_second: u64,
    pub upload_bytes_per_second: u64,
    pub started_at: u64,
    pub download_path: Option<String>,
    pub source_type: TorrentTaskSourceType,
    pub verified_pieces: usize,
    pub selected_pieces: usize,
}

struct TorrentTaskEntry {
    status: TorrentTaskStatus,
    shutdown: watch::Sender<bool>,
    _shutdown_receiver: watch::Receiver<bool>,
    state: TorrentTaskState,
    started_at: u64,
    source_type: TorrentTaskSourceType,
    source: Option<String>,
}

#[derive(Clone)]
enum TorrentTaskState {
    PendingMetadata { name: String, is_v2: Option<bool> },
    V1(Arc<Mutex<SharedDownloadState>>),
    V2(Arc<Mutex<SharedV2DownloadState>>),
}

enum TorrentTaskCheckpoint {
    V1(Arc<Mutex<SharedDownloadState>>),
    V2(Arc<Mutex<SharedV2DownloadState>>),
}

#[derive(Clone, Default)]
pub struct TorrentTaskManager {
    tasks: Arc<Mutex<HashMap<String, TorrentTaskEntry>>>,
    dht_runtime: Option<DhtRuntimeHandle>,
    peer_listener: Arc<Mutex<Option<crate::peer::session::SharedPeerListener>>>,
    lsd_service: Arc<Mutex<Option<SharedLsdService>>>,
    utp_service: Arc<Mutex<Option<SharedUtpService>>>,
}

impl TorrentTaskManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_dht_runtime(dht_runtime: DhtRuntimeHandle) -> Self {
        Self {
            tasks: Arc::default(),
            dht_runtime: Some(dht_runtime),
            peer_listener: Arc::default(),
            lsd_service: Arc::default(),
            utp_service: Arc::default(),
        }
    }

    pub fn with_peer_listener(peer_listener: crate::peer::session::SharedPeerListener) -> Self {
        Self {
            tasks: Arc::default(),
            dht_runtime: None,
            peer_listener: Arc::new(Mutex::new(Some(peer_listener))),
            lsd_service: Arc::default(),
            utp_service: Arc::default(),
        }
    }

    pub async fn restore_stopped(
        &self,
        id: String,
        file_manager: FileManager,
        source: String,
    ) -> Result<(), String> {
        if file_manager.file().id != id {
            return Err("restored torrent task id does not match file state".to_owned());
        }
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let mut tasks = self.tasks.lock().await;
        if tasks.contains_key(&id) {
            return Err("torrent task is already registered".to_owned());
        }
        tasks.insert(
            id,
            TorrentTaskEntry {
                status: TorrentTaskStatus::Stopped,
                shutdown,
                _shutdown_receiver: shutdown_receiver,
                state: TorrentTaskState::V1(Arc::new(Mutex::new(
                    SharedDownloadState::from_file_manager(file_manager),
                ))),
                started_at: unix_timestamp_now(),
                source_type: TorrentTaskSourceType::TorrentFile,
                source: Some(source),
            },
        );
        Ok(())
    }

    pub async fn restore_v2_stopped(
        &self,
        id: String,
        file_manager: V2FileManager,
        source: String,
    ) -> Result<(), String> {
        if file_manager.file().id != id {
            return Err("restored torrent task id does not match file state".to_owned());
        }
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let mut tasks = self.tasks.lock().await;
        if tasks.contains_key(&id) {
            return Err("torrent task is already registered".to_owned());
        }
        tasks.insert(
            id,
            TorrentTaskEntry {
                status: TorrentTaskStatus::Stopped,
                shutdown,
                _shutdown_receiver: shutdown_receiver,
                state: TorrentTaskState::V2(Arc::new(Mutex::new(SharedV2DownloadState::new(
                    file_manager,
                )))),
                started_at: unix_timestamp_now(),
                source_type: TorrentTaskSourceType::TorrentFile,
                source: Some(source),
            },
        );
        Ok(())
    }

    pub async fn start<F, Fut>(
        &self,
        id: String,
        file_manager: FileManager,
        task: F,
    ) -> Result<(), String>
    where
        F: FnOnce(Arc<Mutex<SharedDownloadState>>, watch::Sender<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        let (shutdown, _) = watch::channel(false);
        let shared_state = Arc::new(Mutex::new(SharedDownloadState::from_file_manager(
            file_manager,
        )));
        self.start_shared(
            id,
            shared_state,
            shutdown,
            TorrentTaskSourceType::Unknown,
            None,
            task,
        )
        .await
    }

    pub async fn start_v2<F, Fut>(
        &self,
        id: String,
        file_manager: V2FileManager,
        task: F,
    ) -> Result<(), String>
    where
        F: FnOnce(Arc<Mutex<SharedV2DownloadState>>, watch::Sender<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        self.start_v2_shared(id, file_manager, TorrentTaskSourceType::Unknown, None, task)
            .await
    }

    async fn start_v2_shared<F, Fut>(
        &self,
        id: String,
        file_manager: V2FileManager,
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
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let shared_state = Arc::new(Mutex::new(SharedV2DownloadState::new(file_manager)));
        {
            let mut tasks = self.tasks.lock().await;
            if tasks.get(&id).is_some_and(|entry| {
                matches!(
                    entry.status,
                    TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
                ) || matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
                    && entry.status != TorrentTaskStatus::ResolvingMetadata
            }) {
                return Err("torrent task is already active".to_owned());
            }
            tasks.insert(
                id.clone(),
                TorrentTaskEntry {
                    status: TorrentTaskStatus::Running,
                    shutdown: shutdown.clone(),
                    _shutdown_receiver: shutdown_receiver,
                    state: TorrentTaskState::V2(Arc::clone(&shared_state)),
                    started_at: unix_timestamp_now(),
                    source_type,
                    source,
                },
            );
        }

        let tasks = Arc::clone(&self.tasks);
        let task_shutdown = shutdown.clone();
        tokio::spawn(async move {
            let result = task(shared_state, task_shutdown).await;
            let mut tasks = tasks.lock().await;
            let Some(entry) = tasks.get_mut(&id) else {
                return;
            };
            entry.status = match result {
                Ok(()) if entry.status == TorrentTaskStatus::Stopping => TorrentTaskStatus::Stopped,
                Ok(()) => TorrentTaskStatus::Completed,
                Err(error) => TorrentTaskStatus::Failed { error },
            };
        });
        Ok(())
    }

    pub async fn start_v2_torrent(
        &self,
        source: String,
        download_directory: PathBuf,
    ) -> Result<String, String> {
        let prepared = prepare_v2_torrent_file(&source, &download_directory)
            .await
            .map_err(|error| error.to_string())?;
        let id = prepared.file_manager.file().id.clone();
        let file_manager = prepared.file_manager.checkpoint_copy();
        let identity = prepared.identity;
        let wire_info_hash = identity.wire_info_hash();
        let peer_listener = self.peer_listener().await?;
        let listener_address = peer_listener
            .local_addr()
            .map_err(|error| format!("failed to read peer listener address: {error}"))?;
        let mut routed_inbound = peer_listener
            .register(wire_info_hash, 20)
            .await
            .map_err(|error| error.to_string())?;
        let failed_start_listener = peer_listener.clone();
        let utp_service = match self.utp_service(&peer_listener).await {
            Ok(service) => service,
            Err(error) => {
                peer_listener.unregister(&wire_info_hash).await;
                return Err(error);
            }
        };
        let connector = OutboundPeerConnector::utp_then_tcp(utp_service, 1024 * 1024);
        let dht_runtime = self.dht_runtime.clone();
        let source_type = classify_source(&source);
        let start = self
            .start_v2_shared(
                id.clone(),
                file_manager,
                source_type,
                Some(source),
                move |shared_state, shutdown| {
                    let peer_listener = peer_listener.clone();
                    async move {
                        let tracker = TrackerManager::new();
                        let result = run_prepared_v2_torrent_with_shared_state(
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
                        .map_err(|error| error.to_string());
                        peer_listener.unregister(&wire_info_hash).await;
                        result
                    }
                },
            )
            .await;
        if let Err(error) = start {
            failed_start_listener.unregister(&wire_info_hash).await;
            return Err(error);
        }
        Ok(id)
    }

    pub async fn start_prepared(&self, prepared: PreparedTorrent) -> Result<String, String> {
        self.start_prepared_with_source_type(prepared, TorrentTaskSourceType::Unknown)
            .await
    }

    async fn start_prepared_with_source_type(
        &self,
        prepared: PreparedTorrent,
        source_type: TorrentTaskSourceType,
    ) -> Result<String, String> {
        self.start_prepared_with(
            prepared,
            source_type,
            None,
            |prepared, shutdown| async move {
                run_prepared_torrent(prepared, shutdown)
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            },
        )
        .await
    }

    async fn start_prepared_with<F, Fut>(
        &self,
        prepared: PreparedTorrent,
        source_type: TorrentTaskSourceType,
        source: Option<String>,
        runner: F,
    ) -> Result<String, String>
    where
        F: FnOnce(PreparedTorrent, watch::Sender<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        let shared_state = Arc::clone(&prepared.input.shared_state);
        let id = shared_state.lock().await.file_manager.file().id.clone();
        let info_hash = prepared.input.info_hash;
        let peer_listener = prepared.input.listener.clone();
        let lsd_service = prepared.input.lsd_service.clone();
        let failed_start_listener = peer_listener.clone();
        let failed_start_lsd = lsd_service.clone();
        let (shutdown, _) = watch::channel(false);
        let start = self
            .start_shared(
                id.clone(),
                shared_state,
                shutdown,
                source_type,
                source,
                move |_, shutdown| {
                    let peer_listener = peer_listener.clone();
                    let lsd_service = lsd_service.clone();
                    async move {
                        let result = runner(prepared, shutdown).await;
                        peer_listener.unregister(&info_hash).await;
                        lsd_service.unregister(&info_hash).await;
                        result
                    }
                },
            )
            .await;
        if let Err(error) = start {
            failed_start_listener.unregister(&info_hash).await;
            failed_start_lsd.unregister(&info_hash).await;
            return Err(error);
        }
        Ok(id)
    }

    pub async fn start_torrent(
        &self,
        source: String,
        download_directory: PathBuf,
    ) -> Result<String, String> {
        let source_type = classify_source(&source);
        let peer_listener = self.peer_listener().await?;
        let lsd_service = self.lsd_service(&peer_listener).await?;
        let utp_service = self.utp_service(&peer_listener).await?;
        let prepared = prepare_torrent_with_dht_handle_and_services(
            source.clone(),
            download_directory,
            self.dht_runtime.clone(),
            peer_listener,
            Some(lsd_service),
            Some(utp_service),
        )
        .await
        .map_err(|error| error.to_string())?;
        self.start_prepared_with(
            prepared,
            source_type,
            Some(source),
            |prepared, shutdown| async move {
                run_prepared_torrent(prepared, shutdown)
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            },
        )
        .await
    }

    pub async fn add_torrent(
        &self,
        source: String,
        download_directory: PathBuf,
    ) -> Result<String, String> {
        let (id, name, source_type) = pending_source_identity(&source)?;
        self.add_pending_with(
            id,
            name,
            source_type,
            None,
            source,
            move |manager, source| {
                let download_directory = download_directory.clone();
                async move { manager.start_torrent(source, download_directory).await }
            },
        )
        .await
    }

    pub async fn add_torrent_file(
        &self,
        id: String,
        name: String,
        source: String,
        download_directory: PathBuf,
        is_v2: bool,
    ) -> Result<String, String> {
        self.add_pending_with(
            id,
            name,
            TorrentTaskSourceType::TorrentFile,
            Some(is_v2),
            source,
            move |manager, source| {
                let download_directory = download_directory.clone();
                async move {
                    if is_v2 {
                        manager.start_v2_torrent(source, download_directory).await
                    } else {
                        manager.start_torrent(source, download_directory).await
                    }
                }
            },
        )
        .await
    }

    async fn add_pending_with<F, Fut>(
        &self,
        id: String,
        name: String,
        source_type: TorrentTaskSourceType,
        is_v2: Option<bool>,
        source: String,
        worker: F,
    ) -> Result<String, String>
    where
        F: Fn(Self, String) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        let (shutdown, mut shutdown_receiver) = watch::channel(false);
        {
            let mut tasks = self.tasks.lock().await;
            if tasks.contains_key(&id) {
                return Err("torrent task is already registered".to_owned());
            }
            tasks.insert(
                id.clone(),
                TorrentTaskEntry {
                    status: TorrentTaskStatus::ResolvingMetadata,
                    shutdown,
                    _shutdown_receiver: shutdown_receiver.clone(),
                    state: TorrentTaskState::PendingMetadata { name, is_v2 },
                    started_at: unix_timestamp_now(),
                    source_type,
                    source: Some(source.clone()),
                },
            );
        }

        let manager = self.clone();
        let pending_id = id.clone();
        tokio::spawn(async move {
            let retryable = source_type == TorrentTaskSourceType::Magnet;
            let mut attempt = 1_u32;
            loop {
                let result = tokio::select! {
                    result = worker.clone()(manager.clone(), source.clone()) => result,
                    changed = shutdown_receiver.changed() => {
                        if changed.is_err() || *shutdown_receiver.borrow() {
                            return;
                        }
                        continue;
                    }
                };
                match result {
                    Ok(actual_id) if actual_id != pending_id => {
                        let mut tasks = manager.tasks.lock().await;
                        if tasks.get(&pending_id).is_some_and(|entry| {
                            entry.status == TorrentTaskStatus::ResolvingMetadata
                        }) {
                            tasks.remove(&pending_id);
                        }
                        return;
                    }
                    Ok(_) => return,
                    Err(error) if retryable => {
                        let delay = metadata_retry_delay(attempt);
                        let next_retry_at = unix_timestamp_now().saturating_add(delay.as_secs());
                        {
                            let mut tasks = manager.tasks.lock().await;
                            let Some(entry) = tasks.get_mut(&pending_id) else {
                                return;
                            };
                            if entry.status != TorrentTaskStatus::ResolvingMetadata {
                                return;
                            }
                            entry.status = TorrentTaskStatus::WaitingForRetry {
                                attempt,
                                next_retry_at,
                                last_error: error,
                            };
                        }
                        tokio::select! {
                            () = tokio::time::sleep(delay) => {}
                            changed = shutdown_receiver.changed() => {
                                if changed.is_err() || *shutdown_receiver.borrow() {
                                    return;
                                }
                            }
                        }
                        let mut tasks = manager.tasks.lock().await;
                        let Some(entry) = tasks.get_mut(&pending_id) else {
                            return;
                        };
                        if !matches!(entry.status, TorrentTaskStatus::WaitingForRetry { .. }) {
                            return;
                        }
                        entry.status = TorrentTaskStatus::ResolvingMetadata;
                        attempt = attempt.saturating_add(1);
                    }
                    Err(error) => {
                        let mut tasks = manager.tasks.lock().await;
                        let Some(entry) = tasks.get_mut(&pending_id) else {
                            return;
                        };
                        if entry.status == TorrentTaskStatus::ResolvingMetadata {
                            entry.status = TorrentTaskStatus::Failed { error };
                        }
                        return;
                    }
                }
            }
        });
        Ok(id)
    }

    async fn peer_listener(&self) -> Result<crate::peer::session::SharedPeerListener, String> {
        let mut peer_listener = self.peer_listener.lock().await;
        if let Some(listener) = peer_listener.as_ref() {
            return Ok(listener.clone());
        }
        let listener = crate::peer::session::SharedPeerListener::bind(
            "0.0.0.0"
                .parse()
                .map_err(|error| format!("invalid peer listener IP: {error}"))?,
            &[6881, 6882, 6883, 0],
            std::time::Duration::from_secs(15),
        )
        .await
        .map_err(|error| format!("failed to bind shared peer listener: {error}"))?;
        *peer_listener = Some(listener.clone());
        Ok(listener)
    }

    async fn lsd_service(
        &self,
        peer_listener: &crate::peer::session::SharedPeerListener,
    ) -> Result<SharedLsdService, String> {
        let mut lsd_service = self.lsd_service.lock().await;
        if let Some(service) = lsd_service.as_ref() {
            return Ok(service.clone());
        }
        let service = SharedLsdService::bind(
            peer_listener
                .local_addr()
                .map_err(|error| format!("failed to read peer listener address: {error}"))?,
        )
        .await
        .map_err(|error| format!("failed to bind shared LSD service: {error}"))?;
        *lsd_service = Some(service.clone());
        Ok(service)
    }

    async fn utp_service(
        &self,
        peer_listener: &crate::peer::session::SharedPeerListener,
    ) -> Result<SharedUtpService, String> {
        let mut utp_service = self.utp_service.lock().await;
        if let Some(service) = utp_service.as_ref() {
            return Ok(service.clone());
        }
        let listener_address = peer_listener
            .local_addr()
            .map_err(|error| format!("failed to read peer listener address: {error}"))?;
        let service = SharedUtpService::bind_with_inbound_router(
            listener_address,
            peer_listener.router(),
            peer_listener.handshake_timeout(),
            1024 * 1024,
        )
        .await
        .map_err(|error| format!("failed to bind shared uTP service: {error}"))?;
        *utp_service = Some(service.clone());
        Ok(service)
    }

    async fn start_shared<F, Fut>(
        &self,
        id: String,
        shared_state: Arc<Mutex<SharedDownloadState>>,
        shutdown: watch::Sender<bool>,
        source_type: TorrentTaskSourceType,
        source: Option<String>,
        task: F,
    ) -> Result<(), String>
    where
        F: FnOnce(Arc<Mutex<SharedDownloadState>>, watch::Sender<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        {
            let mut tasks = self.tasks.lock().await;
            if tasks.get(&id).is_some_and(|entry| {
                matches!(
                    entry.status,
                    TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
                ) || matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
                    && entry.status != TorrentTaskStatus::ResolvingMetadata
            }) {
                return Err("torrent task is already active".to_string());
            }
            tasks.insert(
                id.clone(),
                TorrentTaskEntry {
                    status: TorrentTaskStatus::Running,
                    shutdown: shutdown.clone(),
                    _shutdown_receiver: shutdown.subscribe(),
                    state: TorrentTaskState::V1(Arc::clone(&shared_state)),
                    started_at: unix_timestamp_now(),
                    source_type,
                    source,
                },
            );
        }

        let tasks = Arc::clone(&self.tasks);
        let task_shutdown = shutdown.clone();
        tokio::spawn(async move {
            let result = task(shared_state, task_shutdown).await;
            let mut tasks = tasks.lock().await;
            let Some(entry) = tasks.get_mut(&id) else {
                return;
            };
            entry.status = match result {
                Ok(()) if entry.status == TorrentTaskStatus::Stopping => TorrentTaskStatus::Stopped,
                Ok(()) => TorrentTaskStatus::Completed,
                Err(error) => TorrentTaskStatus::Failed { error },
            };
        });
        Ok(())
    }

    pub async fn stop(&self, id: &str) -> Result<(), TorrentTaskStopError> {
        let (shutdown, checkpoint) = {
            let mut tasks = self.tasks.lock().await;
            let entry = tasks.get_mut(id).ok_or(TorrentTaskStopError::NotFound)?;
            if matches!(
                entry.status,
                TorrentTaskStatus::ResolvingMetadata | TorrentTaskStatus::WaitingForRetry { .. }
            ) {
                entry.status = TorrentTaskStatus::Stopped;
                entry
                    .shutdown
                    .send(true)
                    .map_err(|_| TorrentTaskStopError::ShutdownReceiverDropped)?;
                return Ok(());
            }
            if entry.status != TorrentTaskStatus::Running {
                return Err(TorrentTaskStopError::NotRunning);
            }
            let checkpoint = match &entry.state {
                TorrentTaskState::PendingMetadata { .. } => {
                    return Err(TorrentTaskStopError::NotRunning);
                }
                TorrentTaskState::V1(shared_state) => {
                    TorrentTaskCheckpoint::V1(Arc::clone(shared_state))
                }
                TorrentTaskState::V2(shared_state) => {
                    TorrentTaskCheckpoint::V2(Arc::clone(shared_state))
                }
            };
            entry.status = TorrentTaskStatus::Stopping;
            (entry.shutdown.clone(), checkpoint)
        };
        let persistence_result = match checkpoint {
            TorrentTaskCheckpoint::V1(shared_state) => {
                let persistence_snapshot = {
                    let shared_state = shared_state.lock().await;
                    shared_state.publish_transfer_stats();
                    shared_state.persistence_snapshot()
                };
                if let Some((runtime_data_manager, file)) = persistence_snapshot {
                    runtime_data_manager
                        .save_file_state(&file)
                        .await
                        .map_err(|error| TorrentTaskStopError::CheckpointFailed(error.to_string()))
                } else {
                    Ok(())
                }
            }
            TorrentTaskCheckpoint::V2(shared_state) => {
                let checkpoint = shared_state.lock().await.file_manager.checkpoint_copy();
                checkpoint
                    .persist_state()
                    .await
                    .map_err(|error| TorrentTaskStopError::CheckpointFailed(error.to_string()))
            }
        };
        let shutdown_result = shutdown
            .send(true)
            .map_err(|_| TorrentTaskStopError::ShutdownReceiverDropped);
        persistence_result?;
        shutdown_result
    }

    pub async fn stop_all(&self) -> Vec<(String, TorrentTaskStopError)> {
        let mut ids = {
            let tasks = self.tasks.lock().await;
            tasks
                .iter()
                .filter(|(_, entry)| {
                    matches!(
                        entry.status,
                        TorrentTaskStatus::ResolvingMetadata
                            | TorrentTaskStatus::WaitingForRetry { .. }
                            | TorrentTaskStatus::Running
                    )
                })
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>()
        };
        ids.sort();
        let mut errors = Vec::new();
        for id in ids {
            if let Err(error) = self.stop(&id).await
                && error != TorrentTaskStopError::NotRunning
            {
                errors.push((id, error));
            }
        }
        errors
    }

    pub async fn wait_for_all_terminal(&self) {
        loop {
            let has_active = {
                let tasks = self.tasks.lock().await;
                tasks.values().any(|entry| {
                    matches!(
                        entry.status,
                        TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
                    )
                })
            };
            if !has_active {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    pub async fn remove(&self, id: &str) -> Result<(), TorrentTaskRemoveError> {
        let mut tasks = self.tasks.lock().await;
        let status = &tasks
            .get(id)
            .ok_or(TorrentTaskRemoveError::NotFound)?
            .status;
        if matches!(
            status,
            TorrentTaskStatus::ResolvingMetadata
                | TorrentTaskStatus::WaitingForRetry { .. }
                | TorrentTaskStatus::Running
                | TorrentTaskStatus::Stopping
        ) {
            return Err(TorrentTaskRemoveError::Active);
        }
        tasks.remove(id);
        Ok(())
    }

    pub async fn restart(
        &self,
        id: &str,
        download_directory: PathBuf,
    ) -> Result<(), TorrentTaskRestartError> {
        let (source, state) = {
            let mut tasks = self.tasks.lock().await;
            let entry = tasks.get(id).ok_or(TorrentTaskRestartError::NotFound)?;
            if matches!(
                entry.status,
                TorrentTaskStatus::ResolvingMetadata
                    | TorrentTaskStatus::WaitingForRetry { .. }
                    | TorrentTaskStatus::Running
                    | TorrentTaskStatus::Stopping
            ) {
                return Err(TorrentTaskRestartError::Active);
            }
            let source = entry
                .source
                .clone()
                .ok_or(TorrentTaskRestartError::SourceUnavailable)?;
            let state = match &entry.state {
                TorrentTaskState::PendingMetadata { name, is_v2 } => Some((name.clone(), *is_v2)),
                TorrentTaskState::V1(_) => None,
                TorrentTaskState::V2(_) => Some((String::new(), Some(true))),
            };
            if matches!(entry.state, TorrentTaskState::PendingMetadata { .. }) {
                tasks.remove(id);
            }
            (source, state)
        };
        let result = match state {
            Some((name, Some(is_v2))) if !name.is_empty() => {
                self.add_torrent_file(id.to_owned(), name, source, download_directory, is_v2)
                    .await
            }
            Some((_, Some(true))) => self.start_v2_torrent(source, download_directory).await,
            Some((_, Some(false))) => self.start_torrent(source, download_directory).await,
            Some((_, None)) => self.add_torrent(source, download_directory).await,
            None => self.start_torrent(source, download_directory).await,
        };
        result
            .map(|_| ())
            .map_err(TorrentTaskRestartError::StartFailed)
    }

    pub async fn restart_all(
        &self,
        download_directory: PathBuf,
    ) -> Vec<(String, TorrentTaskRestartError)> {
        let mut ids = {
            let tasks = self.tasks.lock().await;
            tasks
                .iter()
                .filter(|(_, entry)| {
                    matches!(
                        entry.status,
                        TorrentTaskStatus::Stopped | TorrentTaskStatus::Failed { .. }
                    )
                })
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>()
        };
        ids.sort();
        let mut errors = Vec::new();
        for id in ids {
            if let Err(error) = self.restart(&id, download_directory.clone()).await
                && error != TorrentTaskRestartError::Active
            {
                errors.push((id, error));
            }
        }
        errors
    }

    pub async fn get(&self, id: &str) -> Option<TorrentTaskSnapshot> {
        let (status, state, started_at, source_type) = {
            let tasks = self.tasks.lock().await;
            let entry = tasks.get(id)?;
            (
                entry.status.clone(),
                entry.state.clone(),
                entry.started_at,
                entry.source_type,
            )
        };
        Some(task_snapshot(id.to_owned(), status, state, started_at, source_type).await)
    }

    pub async fn shared_state(&self, id: &str) -> Option<Arc<Mutex<SharedDownloadState>>> {
        self.tasks
            .lock()
            .await
            .get(id)
            .and_then(|entry| match &entry.state {
                TorrentTaskState::PendingMetadata { .. } => None,
                TorrentTaskState::V1(shared_state) => Some(Arc::clone(shared_state)),
                TorrentTaskState::V2(_) => None,
            })
    }

    pub async fn v2_shared_state(&self, id: &str) -> Option<Arc<Mutex<SharedV2DownloadState>>> {
        self.tasks
            .lock()
            .await
            .get(id)
            .and_then(|entry| match &entry.state {
                TorrentTaskState::PendingMetadata { .. } => None,
                TorrentTaskState::V1(_) => None,
                TorrentTaskState::V2(shared_state) => Some(Arc::clone(shared_state)),
            })
    }

    pub async fn list(&self) -> Vec<TorrentTaskSnapshot> {
        let mut entries = {
            let tasks = self.tasks.lock().await;
            tasks
                .iter()
                .map(|(id, entry)| {
                    (
                        id.clone(),
                        entry.status.clone(),
                        entry.state.clone(),
                        entry.started_at,
                        entry.source_type,
                    )
                })
                .collect::<Vec<_>>()
        };
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        let mut snapshots = Vec::with_capacity(entries.len());
        for (id, status, state, started_at, source_type) in entries {
            snapshots.push(task_snapshot(id, status, state, started_at, source_type).await);
        }
        snapshots
    }
}

async fn task_snapshot(
    id: String,
    status: TorrentTaskStatus,
    state: TorrentTaskState,
    started_at: u64,
    source_type: TorrentTaskSourceType,
) -> TorrentTaskSnapshot {
    match state {
        TorrentTaskState::PendingMetadata { name, .. } => TorrentTaskSnapshot {
            id,
            name,
            status,
            total_bytes: 0,
            downloaded_bytes: 0,
            uploaded_bytes: 0,
            left_bytes: 0,
            download_bytes_per_second: 0,
            upload_bytes_per_second: 0,
            started_at,
            download_path: None,
            source_type,
            verified_pieces: 0,
            selected_pieces: 0,
        },
        TorrentTaskState::V1(shared_state) => {
            let shared_state = shared_state.lock().await;
            let file = shared_state.file_manager.file();
            let name = file.metainfo.info.name.clone();
            let download_path = file.dir_path.as_deref().map(|directory| {
                PathBuf::from(directory)
                    .join(&name)
                    .to_string_lossy()
                    .into_owned()
            });
            task_snapshot_from_parts(
                id,
                name,
                status,
                file.total_size,
                file.downloaded,
                file.uploaded,
                file.left,
                file.download_speed,
                file.upload_speed,
                started_at,
                download_path,
                source_type,
                &file.selected_pieces,
                &file.verified_pieces,
            )
        }
        TorrentTaskState::V2(shared_state) => {
            let shared_state = shared_state.lock().await;
            let file = shared_state.file_manager.file();
            let name = file.metainfo.info.name.clone();
            let download_path = Some(
                file.download_directory
                    .join(&name)
                    .to_string_lossy()
                    .into_owned(),
            );
            task_snapshot_from_parts(
                id,
                name,
                status,
                file.total_size,
                file.downloaded,
                file.uploaded,
                file.left,
                0,
                0,
                started_at,
                download_path,
                source_type,
                &file.selected_pieces,
                &file.verified_pieces,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn task_snapshot_from_parts(
    id: String,
    name: String,
    status: TorrentTaskStatus,
    total_bytes: u64,
    downloaded_bytes: u64,
    uploaded_bytes: u64,
    left_bytes: u64,
    download_bytes_per_second: u64,
    upload_bytes_per_second: u64,
    started_at: u64,
    download_path: Option<String>,
    source_type: TorrentTaskSourceType,
    selected: &[bool],
    verified: &[bool],
) -> TorrentTaskSnapshot {
    let selected_pieces = selected.iter().filter(|selected| **selected).count();
    let verified_pieces = selected
        .iter()
        .zip(verified)
        .filter(|(selected, verified)| **selected && **verified)
        .count();
    TorrentTaskSnapshot {
        id,
        name,
        status,
        total_bytes,
        downloaded_bytes,
        uploaded_bytes,
        left_bytes,
        download_bytes_per_second,
        upload_bytes_per_second,
        started_at,
        download_path,
        source_type,
        verified_pieces,
        selected_pieces,
    }
}

fn unix_timestamp_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn metadata_retry_delay(attempt: u32) -> std::time::Duration {
    let seconds = match attempt {
        0 | 1 => 15,
        2 => 60,
        3 => 5 * 60,
        4 => 15 * 60,
        _ => 30 * 60,
    };
    std::time::Duration::from_secs(seconds)
}

fn pending_source_identity(
    source: &str,
) -> Result<(String, String, TorrentTaskSourceType), String> {
    if source.trim_start().starts_with("magnet:") {
        let magnet = MagnetDocument::parse(source).map_err(|error| error.to_string())?;
        let (id, name) = pending_magnet_identity(&magnet);
        return Ok((id, name, TorrentTaskSourceType::Magnet));
    }

    let source_type = classify_source(source);
    let id = format!("pending-{}", hex::encode(Sha256::digest(source.as_bytes())));
    let name = match source_type {
        TorrentTaskSourceType::Http => url::Url::parse(source)
            .ok()
            .and_then(|url| {
                url.path_segments()
                    .and_then(Iterator::last)
                    .filter(|segment| !segment.is_empty())
                    .map(ToOwned::to_owned)
            })
            .unwrap_or_else(|| source.to_owned()),
        _ => PathBuf::from(source)
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(source)
            .to_owned(),
    };
    Ok((id, name, source_type))
}

fn pending_magnet_identity(magnet: &MagnetDocument) -> (String, String) {
    let (id, display_name) = match magnet {
        MagnetDocument::V1(magnet) => (hex::encode(magnet.info_hash), &magnet.display_name),
        MagnetDocument::V2(magnet) => (hex::encode(magnet.info_hash), &magnet.display_name),
        MagnetDocument::Hybrid { v1, v2 } => (
            format!(
                "{}-{}",
                hex::encode(v1.info_hash),
                hex::encode(v2.info_hash)
            ),
            &v1.display_name,
        ),
    };
    let name = display_name.clone().unwrap_or_else(|| id.clone());
    (id, name)
}

fn classify_source(source: &str) -> TorrentTaskSourceType {
    match url::Url::parse(source)
        .ok()
        .map(|url| url.scheme().to_owned())
    {
        Some(scheme) if scheme.eq_ignore_ascii_case("magnet") => TorrentTaskSourceType::Magnet,
        Some(scheme)
            if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") =>
        {
            TorrentTaskSourceType::Http
        }
        _ => TorrentTaskSourceType::TorrentFile,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode::BencodeValue;
    use crate::file_manager::{FileDownloadStatus, FileItem, V2FileItem};
    use crate::metainfo::{
        Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo, MetainfoV2, MetainfoV2Content,
        MetainfoV2File, calculate_v2_file_root,
    };
    use once_cell::sync::OnceCell;
    use std::collections::BTreeMap;
    use tempfile::tempdir;

    fn file_manager(id: &str) -> FileManager {
        FileManager::new(FileItem {
            id: id.to_string(),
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
            dir_path: None,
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

    fn v2_file_manager(download_directory: PathBuf) -> V2FileManager {
        let info_hash = [0x44; 32];
        V2FileManager::new(
            V2FileItem::new(
                MetainfoV2 {
                    announce: String::new(),
                    announce_list: None,
                    nodes: None,
                    private: false,
                    info: MetainfoV2Content {
                        name: "v2-bundle".to_owned(),
                        piece_length: 16 * 1024,
                        files: vec![MetainfoV2File {
                            path: vec!["payload.bin".to_owned()],
                            length: 1,
                            pieces_root: Some([0x55; 32]),
                        }],
                    },
                    piece_layers: BTreeMap::new(),
                },
                info_hash,
                download_directory,
            )
            .unwrap(),
        )
    }

    fn pure_v2_torrent_bytes() -> Vec<u8> {
        let root = calculate_v2_file_root(b"x").unwrap();
        BencodeValue::Dict(BTreeMap::from([
            (
                b"info".to_vec(),
                BencodeValue::Dict(BTreeMap::from([
                    (
                        b"file tree".to_vec(),
                        BencodeValue::Dict(BTreeMap::from([(
                            b"file.bin".to_vec(),
                            BencodeValue::Dict(BTreeMap::from([(
                                Vec::new(),
                                BencodeValue::Dict(BTreeMap::from([
                                    (b"length".to_vec(), BencodeValue::Integer(1)),
                                    (b"pieces root".to_vec(), BencodeValue::String(root.to_vec())),
                                ])),
                            )])),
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
        .encode()
    }

    #[test]
    fn classifies_user_facing_torrent_sources() {
        assert_eq!(
            classify_source("magnet:?xt=urn:btih:abc"),
            TorrentTaskSourceType::Magnet
        );
        assert_eq!(
            classify_source("https://example.com/sample.torrent"),
            TorrentTaskSourceType::Http
        );
        assert_eq!(
            classify_source("http://example.com/sample.torrent"),
            TorrentTaskSourceType::Http
        );
        assert_eq!(
            classify_source("/downloads/sample.torrent"),
            TorrentTaskSourceType::TorrentFile
        );
    }

    #[tokio::test]
    async fn manager_reuses_one_peer_listener_for_all_torrents() {
        let manager = TorrentTaskManager::new();

        let first = manager.peer_listener().await.unwrap();
        let second = manager.peer_listener().await.unwrap();

        assert_eq!(first.local_addr().unwrap(), second.local_addr().unwrap());
        assert_eq!(
            manager
                .peer_listener
                .lock()
                .await
                .as_ref()
                .unwrap()
                .local_addr()
                .unwrap(),
            first.local_addr().unwrap()
        );
    }

    #[tokio::test]
    async fn manager_reuses_one_lsd_service_and_router() {
        let manager = TorrentTaskManager::new();
        let listener = manager.peer_listener().await.unwrap();
        let service =
            crate::lsd::SharedLsdService::without_socket(listener.local_addr().unwrap().port());
        *manager.lsd_service.lock().await = Some(service);

        let first = manager.lsd_service(&listener).await.unwrap();
        let second = manager.lsd_service(&listener).await.unwrap();
        let _route = first.register([4; 20], 1).await.unwrap();

        assert_eq!(first.listener_port(), listener.local_addr().unwrap().port());
        assert_eq!(second.active_info_hashes().await, vec![[4; 20]]);
        assert_eq!(
            second.register([4; 20], 1).await.unwrap_err(),
            "LSD route is already registered"
        );
    }

    #[tokio::test]
    async fn manager_reuses_one_utp_service_for_all_torrents() {
        let manager = TorrentTaskManager::new();
        let listener = manager.peer_listener().await.unwrap();

        let first = manager.utp_service(&listener).await.unwrap();
        let second = manager.utp_service(&listener).await.unwrap();

        assert_eq!(first.local_addr().unwrap(), second.local_addr().unwrap());
        assert_eq!(
            manager
                .utp_service
                .lock()
                .await
                .as_ref()
                .unwrap()
                .local_addr()
                .unwrap(),
            first.local_addr().unwrap()
        );
    }

    #[tokio::test]
    async fn manager_shared_utp_service_routes_inbound_peer_by_info_hash() {
        let manager = TorrentTaskManager::new();
        let peer_listener = manager.peer_listener().await.unwrap();
        let mut routed = peer_listener.register([0x44; 20], 1).await.unwrap();
        let utp_service = manager.utp_service(&peer_listener).await.unwrap();
        assert_eq!(
            utp_service.local_addr().unwrap().port(),
            peer_listener.local_addr().unwrap().port()
        );
        let client_socket = Arc::new(
            tokio::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap(),
        );
        let (client_listener, client_incoming, client_listener_task) =
            crate::utp::spawn_utp_listener(Arc::clone(&client_socket));
        drop(client_incoming);
        let utp_address = std::net::SocketAddr::new(
            std::net::Ipv4Addr::LOCALHOST.into(),
            utp_service.local_addr().unwrap().port(),
        );
        let mut stream = crate::utp::connect_stream_via_listener(
            Arc::clone(&client_socket),
            client_listener.clone(),
            utp_address,
            4096,
        )
        .await
        .unwrap();
        let handshake = crate::peer::handshake::Handshake {
            reserved: [0; 8],
            info_hash: [0x44; 20],
            peer_id: *b"-RB0001-REMOTE-PEER1",
        };
        handshake.write_to(&mut stream).await.unwrap();

        let inbound = tokio::time::timeout(std::time::Duration::from_secs(1), routed.recv())
            .await
            .expect("shared uTP listener did not route inbound handshake")
            .unwrap();
        assert_eq!(inbound.handshake, handshake);
        assert!(matches!(
            inbound.stream,
            crate::peer::transport::PeerTransport::Utp(_)
        ));

        drop(stream);
        tokio::task::yield_now().await;
        client_listener.shutdown().await.unwrap();
        client_listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn manager_shared_ipv6_utp_service_routes_inbound_peer_by_info_hash() {
        let peer_listener = crate::peer::session::SharedPeerListener::bind(
            std::net::Ipv6Addr::LOCALHOST.into(),
            &[0],
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
        let manager = TorrentTaskManager::with_peer_listener(peer_listener.clone());
        let mut routed = peer_listener.register([0x66; 20], 1).await.unwrap();
        let utp_service = manager.utp_service(&peer_listener).await.unwrap();
        assert_eq!(
            utp_service.local_addr().unwrap().port(),
            peer_listener.local_addr().unwrap().port()
        );
        assert!(utp_service.local_addr().unwrap().is_ipv6());
        let client_socket = Arc::new(
            tokio::net::UdpSocket::bind((std::net::Ipv6Addr::LOCALHOST, 0))
                .await
                .unwrap(),
        );
        let (client_listener, client_incoming, client_listener_task) =
            crate::utp::spawn_utp_listener(Arc::clone(&client_socket));
        drop(client_incoming);
        let utp_address = std::net::SocketAddr::new(
            std::net::Ipv6Addr::LOCALHOST.into(),
            utp_service.local_addr().unwrap().port(),
        );
        let mut stream = crate::utp::connect_stream_via_listener(
            Arc::clone(&client_socket),
            client_listener.clone(),
            utp_address,
            4096,
        )
        .await
        .unwrap();
        let handshake = crate::peer::handshake::Handshake {
            reserved: [0; 8],
            info_hash: [0x66; 20],
            peer_id: *b"-RB0001-IPV6--PEER1X",
        };
        handshake.write_to(&mut stream).await.unwrap();

        let inbound = tokio::time::timeout(std::time::Duration::from_secs(1), routed.recv())
            .await
            .expect("shared IPv6 uTP listener did not route inbound handshake")
            .unwrap();
        assert_eq!(inbound.handshake, handshake);
        assert!(matches!(
            inbound.stream,
            crate::peer::transport::PeerTransport::Utp(_)
        ));

        drop(stream);
        tokio::task::yield_now().await;
        client_listener.shutdown().await.unwrap();
        client_listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn dropping_manager_releases_shared_utp_port() {
        let manager = TorrentTaskManager::new();
        let peer_listener = manager.peer_listener().await.unwrap();
        let utp_service = manager.utp_service(&peer_listener).await.unwrap();
        let address = utp_service.local_addr().unwrap();

        drop(utp_service);
        drop(peer_listener);
        drop(manager);

        let rebound = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                match tokio::net::UdpSocket::bind(address).await {
                    Ok(socket) => return socket,
                    Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => panic!("failed to rebind released uTP port: {error}"),
                }
            }
        })
        .await
        .expect("shared uTP listener retained its UDP port after manager drop");
        assert_eq!(rebound.local_addr().unwrap(), address);
    }

    async fn wait_for_status(manager: &TorrentTaskManager, id: &str, expected: TorrentTaskStatus) {
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if manager.get(id).await.map(|task| task.status.clone()) == Some(expected.clone()) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn task_snapshot_exposes_download_statistics() {
        let manager = TorrentTaskManager::new();
        let before_start = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let mut file_manager = file_manager("sample");
        let file = file_manager.file_mut();
        file.dir_path = Some("/downloads".to_owned());
        file.total_size = 100;
        file.downloaded = 40;
        file.uploaded = 7;
        file.left = 60;
        file.download_speed = 11;
        file.upload_speed = 3;
        file.metainfo.info.pieces = vec![[0; 20]; 3];
        file.selected_pieces = vec![true, true, false];
        file.verified_pieces = vec![true, false, true];

        manager
            .start("sample".to_owned(), file_manager, |_, _| async {
                std::future::pending::<Result<(), String>>().await
            })
            .await
            .unwrap();

        let snapshot = manager.get("sample").await.unwrap();
        assert_eq!(snapshot.name, "sample.bin");
        assert_eq!(snapshot.total_bytes, 100);
        assert_eq!(snapshot.downloaded_bytes, 40);
        assert_eq!(snapshot.uploaded_bytes, 7);
        assert_eq!(snapshot.left_bytes, 60);
        assert_eq!(snapshot.download_bytes_per_second, 11);
        assert_eq!(snapshot.upload_bytes_per_second, 3);
        let after_snapshot = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert!(snapshot.started_at >= before_start);
        assert!(snapshot.started_at <= after_snapshot);
        assert_eq!(
            snapshot.download_path.as_deref(),
            Some("/downloads/sample.bin")
        );
        assert_eq!(snapshot.source_type, TorrentTaskSourceType::Unknown);
        assert_eq!(snapshot.verified_pieces, 1);
        assert_eq!(snapshot.selected_pieces, 2);
    }

    #[tokio::test]
    async fn stop_reports_not_found_and_not_running_as_typed_errors() {
        let manager = TorrentTaskManager::new();
        assert_eq!(
            manager.stop("missing").await,
            Err(TorrentTaskStopError::NotFound)
        );

        manager
            .start(
                "completed".to_owned(),
                file_manager("completed"),
                |_, _| async { Ok(()) },
            )
            .await
            .unwrap();
        wait_for_status(&manager, "completed", TorrentTaskStatus::Completed).await;
        assert_eq!(
            manager.stop("completed").await,
            Err(TorrentTaskStopError::NotRunning)
        );
    }

    #[tokio::test]
    async fn remove_only_accepts_terminal_tasks() {
        let manager = TorrentTaskManager::new();
        assert_eq!(
            manager.remove("missing").await,
            Err(TorrentTaskRemoveError::NotFound)
        );

        manager
            .start("active".to_owned(), file_manager("active"), |_, _| async {
                std::future::pending::<Result<(), String>>().await
            })
            .await
            .unwrap();
        assert_eq!(
            manager.remove("active").await,
            Err(TorrentTaskRemoveError::Active)
        );

        manager
            .start("done".to_owned(), file_manager("done"), |_, _| async {
                Ok(())
            })
            .await
            .unwrap();
        wait_for_status(&manager, "done", TorrentTaskStatus::Completed).await;
        manager.remove("done").await.unwrap();
        assert!(manager.get("done").await.is_none());
    }

    #[tokio::test]
    async fn restart_rejects_unknown_active_and_source_less_tasks() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();
        assert_eq!(
            manager
                .restart("missing", directory.path().to_path_buf())
                .await,
            Err(TorrentTaskRestartError::NotFound)
        );

        manager
            .start("active".to_owned(), file_manager("active"), |_, _| async {
                std::future::pending::<Result<(), String>>().await
            })
            .await
            .unwrap();
        assert_eq!(
            manager
                .restart("active", directory.path().to_path_buf())
                .await,
            Err(TorrentTaskRestartError::Active)
        );

        manager
            .start("done".to_owned(), file_manager("done"), |_, _| async {
                Ok(())
            })
            .await
            .unwrap();
        wait_for_status(&manager, "done", TorrentTaskStatus::Completed).await;
        assert_eq!(
            manager
                .restart("done", directory.path().to_path_buf())
                .await,
            Err(TorrentTaskRestartError::SourceUnavailable)
        );
    }

    #[tokio::test]
    async fn restart_all_selects_stopped_and_failed_tasks_in_id_order() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();
        for id in ["stopped", "failed", "completed"] {
            manager
                .restore_stopped(
                    id.to_owned(),
                    file_manager(id),
                    directory
                        .path()
                        .join(format!("missing-{id}.torrent"))
                        .to_string_lossy()
                        .into_owned(),
                )
                .await
                .unwrap();
        }
        {
            let mut tasks = manager.tasks.lock().await;
            tasks.get_mut("failed").unwrap().status = TorrentTaskStatus::Failed {
                error: "previous failure".to_owned(),
            };
            tasks.get_mut("completed").unwrap().status = TorrentTaskStatus::Completed;
        }
        manager
            .start("active".to_owned(), file_manager("active"), |_, _| async {
                std::future::pending::<Result<(), String>>().await
            })
            .await
            .unwrap();

        let errors = manager.restart_all(directory.path().to_path_buf()).await;

        assert_eq!(
            errors.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
            vec!["failed", "stopped"]
        );
        assert!(
            errors
                .iter()
                .all(|(_, error)| matches!(error, TorrentTaskRestartError::StartFailed(_)))
        );
        assert_eq!(
            manager.get("active").await.unwrap().status,
            TorrentTaskStatus::Running
        );
        assert_eq!(
            manager.get("completed").await.unwrap().status,
            TorrentTaskStatus::Completed
        );
    }

    #[tokio::test]
    async fn restored_task_is_visible_as_stopped_with_a_managed_source_type() {
        let manager = TorrentTaskManager::new();
        manager
            .restore_stopped(
                "restored".to_owned(),
                file_manager("restored"),
                "/downloads/.rbittorrent/uploads/restored.torrent".to_owned(),
            )
            .await
            .unwrap();

        let snapshot = manager.get("restored").await.unwrap();
        assert_eq!(snapshot.status, TorrentTaskStatus::Stopped);
        assert_eq!(snapshot.source_type, TorrentTaskSourceType::TorrentFile);
    }

    #[tokio::test]
    async fn restored_v2_task_exposes_a_stopped_snapshot_and_typed_state() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();
        let file_manager = v2_file_manager(directory.path().to_path_buf());
        let id = file_manager.file().id.clone();

        manager
            .restore_v2_stopped(
                id.clone(),
                file_manager,
                "/downloads/.rbittorrent/uploads/v2.torrent".to_owned(),
            )
            .await
            .unwrap();

        let snapshot = manager.get(&id).await.unwrap();
        assert_eq!(snapshot.name, "v2-bundle");
        assert_eq!(snapshot.status, TorrentTaskStatus::Stopped);
        assert_eq!(snapshot.total_bytes, 1);
        assert_eq!(snapshot.downloaded_bytes, 0);
        assert_eq!(snapshot.left_bytes, 1);
        assert_eq!(snapshot.download_bytes_per_second, 0);
        assert_eq!(snapshot.upload_bytes_per_second, 0);
        assert_eq!(snapshot.selected_pieces, 1);
        assert_eq!(snapshot.verified_pieces, 0);
        assert_eq!(snapshot.source_type, TorrentTaskSourceType::TorrentFile);
        assert_eq!(
            snapshot.download_path,
            Some(
                directory
                    .path()
                    .join("v2-bundle")
                    .to_string_lossy()
                    .into_owned()
            )
        );
        assert!(manager.shared_state(&id).await.is_none());
        assert!(manager.v2_shared_state(&id).await.is_some());
    }

    #[tokio::test]
    async fn restore_v2_rejects_a_mismatched_task_id() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();

        assert_eq!(
            manager
                .restore_v2_stopped(
                    "wrong-id".to_owned(),
                    v2_file_manager(directory.path().to_path_buf()),
                    "/downloads/.rbittorrent/uploads/v2.torrent".to_owned(),
                )
                .await,
            Err("restored torrent task id does not match file state".to_owned())
        );
    }

    #[tokio::test]
    async fn manager_checkpoints_v2_state_before_signaling_shutdown() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();
        let mut file_manager = v2_file_manager(directory.path().to_path_buf());
        let id = file_manager.file().id.clone();
        let updated = Arc::new(tokio::sync::Notify::new());
        file_manager
            .enable_persistence(directory.path().join("state"))
            .await
            .unwrap();
        let state_path = directory.path().join("state").join(format!("{id}.v2.json"));

        manager
            .start_v2(id.clone(), file_manager, {
                let updated = Arc::clone(&updated);
                move |shared_state, shutdown| async move {
                    {
                        let mut shared = shared_state.lock().await;
                        shared.file_manager.downloaded = 7;
                        shared.file_manager.uploaded = 3;
                    }
                    updated.notify_one();
                    let mut shutdown = shutdown.subscribe();
                    if !*shutdown.borrow() {
                        shutdown
                            .changed()
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                    let encoded = tokio::fs::read(&state_path)
                        .await
                        .map_err(|error| error.to_string())?;
                    let state: serde_json::Value =
                        serde_json::from_slice(&encoded).map_err(|error| error.to_string())?;
                    if state["downloaded"] != 7 || state["uploaded"] != 3 {
                        return Err("v2 checkpoint was stale when shutdown arrived".to_owned());
                    }
                    Ok(())
                }
            })
            .await
            .unwrap();

        updated.notified().await;
        manager.stop(&id).await.unwrap();
        wait_for_status(&manager, &id, TorrentTaskStatus::Stopped).await;
    }

    #[tokio::test]
    async fn manager_rejects_a_mismatched_v2_start_id() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();

        assert_eq!(
            manager
                .start_v2(
                    "wrong-id".to_owned(),
                    v2_file_manager(directory.path().to_path_buf()),
                    |_, _| async { Ok(()) },
                )
                .await,
            Err("torrent task id does not match v2 file state".to_owned())
        );
        assert!(manager.get("wrong-id").await.is_none());
    }

    #[tokio::test]
    async fn manager_v2_torrent_failure_unregisters_the_inbound_route() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();
        let source = directory.path().join("sample.torrent");
        tokio::fs::write(&source, pure_v2_torrent_bytes())
            .await
            .unwrap();

        let id = manager
            .start_v2_torrent(
                source.to_string_lossy().into_owned(),
                directory.path().to_path_buf(),
            )
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if matches!(
                    manager.get(&id).await.map(|snapshot| snapshot.status),
                    Some(TorrentTaskStatus::Failed { .. })
                ) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let shared = manager.v2_shared_state(&id).await.unwrap();
        let wire_info_hash =
            Metainfo::truncate_v2_info_hash(shared.lock().await.file_manager.file().info_hash);
        let listener = manager.peer_listener.lock().await.as_ref().unwrap().clone();
        let _route = listener.register(wire_info_hash, 1).await.unwrap();
        listener.unregister(&wire_info_hash).await;
    }

    #[tokio::test]
    async fn restart_dispatches_a_restored_v2_task_to_the_v2_runner() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();
        let source = directory.path().join("restart-v2.torrent");
        tokio::fs::write(&source, pure_v2_torrent_bytes())
            .await
            .unwrap();
        let prepared = prepare_v2_torrent_file(&source, directory.path())
            .await
            .unwrap();
        let id = prepared.file_manager.file().id.clone();
        manager
            .restore_v2_stopped(
                id.clone(),
                prepared.file_manager,
                source.to_string_lossy().into_owned(),
            )
            .await
            .unwrap();

        manager
            .restart(&id, directory.path().to_path_buf())
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if matches!(
                    manager.get(&id).await.map(|snapshot| snapshot.status),
                    Some(TorrentTaskStatus::Failed { .. })
                ) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        assert!(manager.shared_state(&id).await.is_none());
        assert!(manager.v2_shared_state(&id).await.is_some());
    }

    #[tokio::test]
    async fn stop_all_signals_every_running_task_and_waits_for_terminal_state() {
        let manager = TorrentTaskManager::new();
        for id in ["first", "second"] {
            manager
                .start(id.to_owned(), file_manager(id), |_, shutdown| async move {
                    let mut shutdown = shutdown.subscribe();
                    if !*shutdown.borrow() {
                        shutdown
                            .changed()
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
        }

        assert!(manager.stop_all().await.is_empty());
        manager.wait_for_all_terminal().await;
        assert!(
            manager
                .list()
                .await
                .iter()
                .all(|task| task.status == TorrentTaskStatus::Stopped)
        );
    }

    #[tokio::test]
    async fn manager_runs_and_stops_multiple_tasks_independently() {
        let manager = TorrentTaskManager::new();
        let second_finished = Arc::new(tokio::sync::Notify::new());
        manager
            .start(
                "first".to_string(),
                file_manager("first"),
                |_, shutdown| async move {
                    let mut shutdown = shutdown.subscribe();
                    if !*shutdown.borrow() {
                        shutdown
                            .changed()
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                    if !*shutdown.borrow() {
                        return Err("shutdown signal was false".to_string());
                    }
                    Ok(())
                },
            )
            .await
            .unwrap();
        manager
            .start("second".to_string(), file_manager("second"), {
                let second_finished = Arc::clone(&second_finished);
                move |shared_state, _| async move {
                    second_finished.notified().await;
                    shared_state.lock().await.file_manager.file_mut().downloaded = 1;
                    Ok(())
                }
            })
            .await
            .unwrap();

        assert_eq!(
            manager
                .list()
                .await
                .into_iter()
                .map(|snapshot| (snapshot.id, snapshot.status))
                .collect::<Vec<_>>(),
            vec![
                ("first".to_string(), TorrentTaskStatus::Running),
                ("second".to_string(), TorrentTaskStatus::Running),
            ]
        );
        manager.stop("first").await.unwrap();
        wait_for_status(&manager, "first", TorrentTaskStatus::Stopped).await;
        assert_eq!(
            manager.get("second").await.unwrap().status,
            TorrentTaskStatus::Running
        );
        assert_eq!(
            manager
                .shared_state("second")
                .await
                .unwrap()
                .lock()
                .await
                .file_manager
                .file()
                .id,
            "second"
        );

        second_finished.notify_one();
        wait_for_status(&manager, "second", TorrentTaskStatus::Completed).await;
        assert_eq!(
            manager
                .shared_state("second")
                .await
                .unwrap()
                .lock()
                .await
                .file_manager
                .file()
                .downloaded,
            1
        );
    }

    #[tokio::test]
    async fn manager_publishes_latest_transfer_stats_before_shutdown() {
        let manager = TorrentTaskManager::new();
        let configured = Arc::new(tokio::sync::Notify::new());
        let (stats_sender, mut stats_receiver) =
            watch::channel(crate::tracker::request_param::TrackerTransferStats {
                downloaded: 0,
                uploaded: 0,
                left: 1,
            });
        manager
            .start("finishing".to_string(), file_manager("finishing"), {
                let configured = Arc::clone(&configured);
                move |shared_state, shutdown| async move {
                    {
                        let mut shared = shared_state.lock().await;
                        shared.configure_service(None, None, stats_sender);
                        shared.file_manager.file_mut().downloaded = 1;
                        shared.file_manager.file_mut().left = 0;
                    }
                    configured.notify_one();
                    let mut shutdown = shutdown.subscribe();
                    if !*shutdown.borrow() {
                        shutdown
                            .changed()
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                    Ok(())
                }
            })
            .await
            .unwrap();
        configured.notified().await;

        manager.stop("finishing").await.unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(1), stats_receiver.changed())
            .await
            .expect("stop should publish current transfer stats")
            .unwrap();
        assert_eq!(stats_receiver.borrow().downloaded, 1);
        assert_eq!(stats_receiver.borrow().left, 0);
        wait_for_status(&manager, "finishing", TorrentTaskStatus::Stopped).await;
    }

    #[tokio::test]
    async fn manager_checkpoints_latest_file_state_before_shutdown() {
        let manager = TorrentTaskManager::new();
        let temp_dir = tempdir().unwrap();
        let data_path = temp_dir.path().join(".rbittorrent/files.json");
        let runtime_data_manager = Arc::new(crate::file_manager::RuntimeDataManager::new(
            data_path.to_string_lossy().into_owned(),
        ));
        let mut file_manager = file_manager("checkpoint");
        file_manager.file_mut().dir_path = Some(temp_dir.path().to_string_lossy().into_owned());
        runtime_data_manager
            .save_file_state(file_manager.file())
            .await
            .unwrap();

        manager
            .start(
                "checkpoint".to_string(),
                file_manager,
                |_, shutdown| async move {
                    let mut shutdown = shutdown.subscribe();
                    shutdown
                        .wait_for(|stopping| *stopping)
                        .await
                        .map_err(|error| error.to_string())?;
                    Ok(())
                },
            )
            .await
            .unwrap();
        {
            let shared_state = manager.shared_state("checkpoint").await.unwrap();
            let mut shared = shared_state.lock().await;
            let (stats_sender, _) =
                watch::channel(crate::tracker::request_param::TrackerTransferStats {
                    downloaded: 0,
                    uploaded: 0,
                    left: 1,
                });
            shared.configure_service(None, Some(Arc::clone(&runtime_data_manager)), stats_sender);
            shared.file_manager.file_mut().downloaded = 1;
            shared.file_manager.file_mut().left = 0;
            shared.file_manager.file_mut().finished_pieces[0] = true;
            shared.file_manager.file_mut().verified_pieces[0] = true;
        }

        manager.stop("checkpoint").await.unwrap();

        let mut persisted =
            crate::file_manager::RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        persisted.load_data().await.unwrap();
        let file = persisted.files.get("checkpoint").unwrap();
        assert_eq!(file.left, 0);
        assert_eq!(file.verified_pieces, vec![true]);
    }

    #[tokio::test]
    async fn manager_rejects_duplicate_active_task_and_records_failure() {
        let manager = TorrentTaskManager::new();
        let release = Arc::new(tokio::sync::Notify::new());
        manager
            .start("same".to_string(), file_manager("same"), {
                let release = Arc::clone(&release);
                move |_, _| async move {
                    release.notified().await;
                    Err("peer failed".to_string())
                }
            })
            .await
            .unwrap();

        assert_eq!(
            manager
                .start(
                    "same".to_string(),
                    file_manager("replacement"),
                    |_, _| async { Ok(()) },
                )
                .await
                .unwrap_err(),
            "torrent task is already active"
        );
        release.notify_one();
        wait_for_status(
            &manager,
            "same",
            TorrentTaskStatus::Failed {
                error: "peer failed".to_string(),
            },
        )
        .await;
    }

    #[tokio::test]
    async fn manager_starts_prepared_torrent_with_the_same_shared_state() {
        let manager = TorrentTaskManager::new();
        let temp_dir = tempdir().unwrap();
        let listener = crate::peer::session::SharedPeerListener::bind(
            "127.0.0.1".parse().unwrap(),
            &[0],
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
        let routed_inbound = listener.register([0; 20], 20).await.unwrap();
        let lsd_service =
            crate::lsd::SharedLsdService::without_socket(listener.local_addr().unwrap().port());
        let shared_state = Arc::new(Mutex::new(SharedDownloadState::from_file_manager(
            file_manager("prepared"),
        )));
        let prepared = PreparedTorrent {
            input: crate::torrent_runner::TorrentTaskInput {
                runtime_data_manager: Arc::new(crate::file_manager::RuntimeDataManager::new(
                    temp_dir
                        .path()
                        .join(".rbittorrent/files.json")
                        .to_string_lossy()
                        .into_owned(),
                )),
                tracker: crate::tracker::tracker_manager::TrackerManager::new(),
                tracker_tiers: Vec::new(),
                started_trackers: std::collections::HashSet::new(),
                selected_tracker: None,
                tracker_source_ips: Vec::new(),
                bootstrap_response: None,
                static_peers: vec![crate::tracker::response::PeerInfo {
                    peer_id: None,
                    ip: "not-an-ip".to_string(),
                    port: 6881,
                }],
                listener,
                outbound_connector: crate::peer::transport::OutboundPeerConnector::tcp_only(),
                routed_inbound,
                info_hash: [0; 20],
                local_peer_id: [1; 20],
                local_dht_port: None,
                lsd_service,
                lsd_peers: None,
                dht_runtime: None,
                initial_dht_candidates: Vec::new(),
                initial_verified_dht_nodes: Vec::new(),
                initial_verified_dht_nodes6: Vec::new(),
                initial_dht_candidate_failures: Vec::new(),
                verified_metadata: None,
                shared_state: Arc::clone(&shared_state),
            },
            listener_address: "127.0.0.1:0".parse().unwrap(),
        };

        assert_eq!(
            manager
                .start_prepared_with(
                    prepared,
                    TorrentTaskSourceType::Unknown,
                    None,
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
                .unwrap(),
            "prepared"
        );
        let managed = manager.shared_state("prepared").await.unwrap();
        assert!(Arc::ptr_eq(&managed, &shared_state));

        manager.stop("prepared").await.unwrap();
        wait_for_status(&manager, "prepared", TorrentTaskStatus::Stopped).await;
    }

    #[tokio::test]
    async fn manager_does_not_register_invalid_source() {
        let manager = TorrentTaskManager::new();
        let download_dir = tempdir().unwrap();
        let error = manager
            .start_torrent(
                download_dir
                    .path()
                    .join("missing.torrent")
                    .to_string_lossy()
                    .into_owned(),
                download_dir.path().to_path_buf(),
            )
            .await
            .unwrap_err();
        assert!(error.contains("No such file") || error.contains("not found"));
        assert!(manager.list().await.is_empty());
    }

    #[tokio::test]
    async fn source_is_registered_before_metadata_worker_finishes() {
        let manager = TorrentTaskManager::new();
        let (worker_started, worker_started_rx) = tokio::sync::oneshot::channel();
        let (release_worker, release_worker_rx) = tokio::sync::oneshot::channel();
        let worker_signals = Arc::new(std::sync::Mutex::new(Some((
            worker_started,
            release_worker_rx,
        ))));
        let source = "/tmp/Learning Torrent.torrent".to_owned();
        let (pending_id, name, source_type) = pending_source_identity(&source).unwrap();

        let id = manager
            .add_pending_with(pending_id, name, source_type, None, source, move |_, _| {
                let worker_signals = Arc::clone(&worker_signals);
                async move {
                    let (worker_started, release_worker_rx) = worker_signals
                        .lock()
                        .unwrap()
                        .take()
                        .expect("worker must only run once in this test");
                    worker_started.send(()).unwrap();
                    release_worker_rx.await.unwrap();
                    Err("local metadata failed".to_owned())
                }
            })
            .await
            .unwrap();
        worker_started_rx.await.unwrap();

        let snapshot = manager.get(&id).await.unwrap();
        assert_eq!(snapshot.status, TorrentTaskStatus::ResolvingMetadata);
        assert_eq!(snapshot.name, "Learning Torrent.torrent");
        assert_eq!(snapshot.total_bytes, 0);
        assert_eq!(snapshot.source_type, TorrentTaskSourceType::TorrentFile);

        release_worker.send(()).unwrap();
        wait_for_status(
            &manager,
            &id,
            TorrentTaskStatus::Failed {
                error: "local metadata failed".to_owned(),
            },
        )
        .await;
    }

    #[tokio::test]
    async fn invalid_magnet_is_rejected_before_registration() {
        let manager = TorrentTaskManager::new();
        let error = pending_source_identity("magnet:?dn=missing-topic").unwrap_err();

        assert!(error.contains("supported exact topic"));
        assert!(manager.list().await.is_empty());
    }

    #[test]
    fn local_and_http_sources_get_deterministic_pending_identities() {
        let local = pending_source_identity("/tmp/learning.torrent").unwrap();
        assert!(local.0.starts_with("pending-"));
        assert_eq!(local.1, "learning.torrent");
        assert_eq!(local.2, TorrentTaskSourceType::TorrentFile);

        let http = pending_source_identity("https://example.test/files/linux.torrent").unwrap();
        assert!(http.0.starts_with("pending-"));
        assert_eq!(http.1, "linux.torrent");
        assert_eq!(http.2, TorrentTaskSourceType::Http);
        assert_eq!(
            http,
            pending_source_identity("https://example.test/files/linux.torrent").unwrap()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn magnet_metadata_failure_waits_then_retries_and_can_be_stopped() {
        let manager = TorrentTaskManager::new();
        let attempts = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let source = "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();

        manager
            .add_pending_with(id.clone(), name, source_type, None, source, {
                let attempts = Arc::clone(&attempts);
                move |_, _| {
                    let attempts = Arc::clone(&attempts);
                    async move {
                        attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        Err("early eof".to_owned())
                    }
                }
            })
            .await
            .unwrap();

        loop {
            if matches!(
                manager.get(&id).await.unwrap().status,
                TorrentTaskStatus::WaitingForRetry { attempt: 1, .. }
            ) {
                break;
            }
            tokio::task::yield_now().await;
        }
        tokio::time::advance(std::time::Duration::from_secs(15)).await;
        loop {
            if attempts.load(std::sync::atomic::Ordering::SeqCst) >= 2
                && matches!(
                    manager.get(&id).await.unwrap().status,
                    TorrentTaskStatus::WaitingForRetry { attempt: 2, .. }
                )
            {
                break;
            }
            tokio::task::yield_now().await;
        }

        manager.stop(&id).await.unwrap();
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
    }

    #[tokio::test]
    async fn stopped_pending_source_restarts_without_waiting_for_prepare() {
        let manager = TorrentTaskManager::new();
        let source = "/missing/retry.torrent".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        manager
            .add_pending_with(id.clone(), name, source_type, None, source, |_, _| async {
                std::future::pending().await
            })
            .await
            .unwrap();
        manager.stop(&id).await.unwrap();

        let directory = tempdir().unwrap();
        manager
            .restart(&id, directory.path().to_path_buf())
            .await
            .unwrap();
        assert!(matches!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::ResolvingMetadata | TorrentTaskStatus::Failed { .. }
        ));
    }
}
