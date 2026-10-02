use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures_util::{FutureExt, StreamExt, stream};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, RwLock, watch};
use url::{Host, Url};

use crate::dht::runtime::DhtRuntimeHandle;
use crate::file_manager::{FileManager, V2FileManager};
use crate::lsd::SharedLsdService;
use crate::magnet::MagnetDocument;
use crate::network_services::NetworkServices;
use crate::peer::session::{SharedDownloadState, SharedV2DownloadState};
use crate::peer::transport::{
    OutboundPeerConnectionEvent, OutboundPeerConnectionStatus, OutboundPeerConnector,
    SharedUtpService,
};
use crate::pending_task_store::{PendingTaskStore, SavedPendingTask, SavedPendingTaskStatus};
pub use crate::task_source::TorrentTaskSourceType;
use crate::task_stop_store::{TaskStopReasonStore, TorrentTaskStopReason};
use crate::torrent_runner::{
    PreparationContext, PrepareOutcome, PreparedTorrent, TrackerPreparationCleanup, create_peer_id,
    run_prepared_torrent, run_prepared_v2_torrent_with_shared_state,
};
use crate::tracker::response::PeerInfo;
use crate::tracker::tracker_manager::TrackerManager;
use crate::tracker::tracker_manager::{
    TrackerTelemetry, TrackerTelemetrySource, TrackerTelemetryStatus,
};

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

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum TorrentTaskStopError {
    NotFound,
    NotRunning,
    PendingStatePersistenceFailed(String),
    StopReasonPersistenceFailed(String),
    CheckpointFailed(String),
    WorkerFailed(String),
    ShutdownReceiverDropped,
}

impl std::fmt::Display for TorrentTaskStopError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => formatter.write_str("torrent task was not found"),
            Self::NotRunning => formatter.write_str("torrent task is not running"),
            Self::PendingStatePersistenceFailed(error) => {
                write!(
                    formatter,
                    "failed to persist pending torrent state: {error}"
                )
            }
            Self::StopReasonPersistenceFailed(error) => {
                write!(formatter, "failed to persist torrent stop reason: {error}")
            }
            Self::CheckpointFailed(error) => {
                write!(formatter, "failed to checkpoint torrent state: {error}")
            }
            Self::WorkerFailed(error) => write!(formatter, "metadata worker failed: {error}"),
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
    PendingStatePersistenceFailed(String),
    StopReasonPersistenceFailed(String),
    PayloadReservationReleaseFailed(String),
    PayloadDeletionFailed(String),
}

impl std::fmt::Display for TorrentTaskRemoveError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => formatter.write_str("torrent task was not found"),
            Self::Active => formatter.write_str("active torrent task cannot be removed"),
            Self::PendingStatePersistenceFailed(error) => {
                write!(
                    formatter,
                    "failed to remove persisted pending torrent state: {error}"
                )
            }
            Self::StopReasonPersistenceFailed(error) => {
                write!(formatter, "failed to remove persisted stop reason: {error}")
            }
            Self::PayloadDeletionFailed(error) => {
                write!(formatter, "failed to delete payload files: {error}")
            }
            Self::PayloadReservationReleaseFailed(error) => {
                write!(formatter, "failed to release payload reservation: {error}")
            }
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

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum TorrentTaskPeerError {
    NotFound,
    NotRunning,
    UnsupportedProtocol,
    InvalidPeerEndpoint(String),
    PeerQueueClosed,
    PersistenceFailed,
}

impl std::fmt::Display for TorrentTaskPeerError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => formatter.write_str("torrent task was not found"),
            Self::NotRunning => formatter.write_str("torrent task is not running"),
            Self::UnsupportedProtocol => {
                formatter.write_str("manual peers are not supported for this torrent protocol yet")
            }
            Self::InvalidPeerEndpoint(error) => write!(formatter, "invalid peer endpoint: {error}"),
            Self::PeerQueueClosed => formatter.write_str("torrent task peer queue is closed"),
            Self::PersistenceFailed => formatter.write_str("failed to persist manual peer"),
        }
    }
}

impl std::error::Error for TorrentTaskPeerError {}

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
    pub connected_peers: usize,
    pub stop_reason: Option<TorrentTaskStopReason>,
    pub piece_size: u64,
    pub file_count: usize,
    pub private: bool,
    pub protocol: &'static str,
    pub trackers: Vec<TorrentTrackerSnapshot>,
    pub peers: Vec<TorrentPeerSnapshot>,
    pub peer_diagnostics: Vec<TorrentPeerDiagnosticSnapshot>,
    pub files: Vec<TorrentFileSnapshot>,
}

pub type TorrentPeerSnapshot = crate::peer::telemetry::PeerConnectionSnapshot;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentPeerDiagnosticSource {
    Network,
    Manual,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentPeerDiagnosticStatus {
    Queued,
    Connecting,
    Connected,
    Failed,
    Rejected,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentPeerDiagnosticSnapshot {
    pub observed_at: u64,
    pub source: TorrentPeerDiagnosticSource,
    pub endpoint: String,
    pub status: TorrentPeerDiagnosticStatus,
    pub message: String,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentTrackerSnapshot {
    pub url: String,
    pub status: &'static str,
    pub source: &'static str,
    pub tier: Option<usize>,
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    pub downloaded: Option<u32>,
    pub returned_peers: Option<usize>,
    pub next_announce_at: Option<u64>,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentFileSnapshot {
    pub path: String,
    pub size: u64,
}

mod discovery_policy;
pub use discovery_policy::{DiscoveryPolicy, DiscoveryPolicySnapshot};

mod control;
mod metadata_workers;
mod recovery;
use control::TaskControlResult;
pub use recovery::TorrentTaskRecoveryPhase;

type StopCheckpointResult = Option<Result<(), String>>;
type PendingSourceWriteResult = Option<Result<(), TorrentTaskPeerError>>;

struct TorrentTaskEntry {
    recovery: Option<TorrentTaskRecoveryPhase>,
    status: TorrentTaskStatus,
    terminal_failure_after_shutdown: Option<String>,
    stop_checkpoint: Option<watch::Receiver<StopCheckpointResult>>,
    pending_source_write: Option<watch::Receiver<PendingSourceWriteResult>>,
    control: Option<watch::Receiver<TaskControlResult>>,
    shutdown: watch::Sender<bool>,
    _shutdown_receiver: watch::Receiver<bool>,
    state: TorrentTaskState,
    started_at: u64,
    source_type: TorrentTaskSourceType,
    source: Option<String>,
    stop_reason: Option<TorrentTaskStopReason>,
    manual_peer_sender: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
    peer_diagnostics: PeerDiagnostics,
}

#[derive(Clone)]
enum TorrentTaskState {
    PendingMetadata { name: String, is_v2: Option<bool> },
    V1(Arc<Mutex<SharedDownloadState>>),
    V2(Arc<Mutex<SharedV2DownloadState>>),
}

struct PendingStopCheckpoint {
    state: TorrentTaskCheckpoint,
    finished: watch::Sender<StopCheckpointResult>,
}

enum TorrentTaskCheckpoint {
    V1(Arc<Mutex<SharedDownloadState>>),
    V2(Arc<Mutex<SharedV2DownloadState>>),
}

const MAX_PEER_DIAGNOSTICS: usize = 64;
pub const DEFAULT_MAX_WORKING_TRACKERS: usize = 32;

#[derive(Clone, Default)]
struct PeerDiagnostics {
    entries: VecDeque<TorrentPeerDiagnosticSnapshot>,
}

impl PeerDiagnostics {
    fn push(&mut self, entry: TorrentPeerDiagnosticSnapshot) {
        if self.entries.len() == MAX_PEER_DIAGNOSTICS {
            self.entries.pop_front();
        }
        self.entries.push_back(entry);
    }

    fn snapshot(&self) -> Vec<TorrentPeerDiagnosticSnapshot> {
        self.entries.iter().cloned().collect()
    }
}

#[derive(Clone, Default)]
pub struct TorrentTaskManager {
    shutting_down: Arc<AtomicBool>,
    registration: Arc<Mutex<()>>,
    metadata_workers: Arc<metadata_workers::MetadataWorkers>,
    recovery_workers: Arc<metadata_workers::MetadataWorkers>,
    tasks: Arc<Mutex<HashMap<String, TorrentTaskEntry>>>,
    network: NetworkServices,
    pending_store: Option<PendingTaskStore>,
    stop_reason_store: Option<TaskStopReasonStore>,
    public_trackers: Arc<RwLock<Vec<String>>>,
    max_working_trackers: Arc<RwLock<Option<std::num::NonZeroUsize>>>,
    tracker_telemetry: Arc<RwLock<HashMap<String, TrackerTelemetry>>>,
}

impl TorrentTaskManager {
    pub async fn configure_shared_dht(&self, pool: crate::dht::shared::SharedDhtPool) {
        self.network.configure_shared_dht(pool).await;
    }

    async fn download_dht(&self) -> Result<Option<DhtRuntimeHandle>, String> {
        self.network.download_dht().await
    }

    pub fn network_services(&self) -> NetworkServices {
        self.network.clone()
    }

    pub fn discovery_policy(&self) -> DiscoveryPolicy {
        DiscoveryPolicy::new(self)
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_pending_task_store(download_directory: &std::path::Path) -> Self {
        Self {
            pending_store: Some(PendingTaskStore::new(download_directory)),
            stop_reason_store: Some(TaskStopReasonStore::new(download_directory)),
            ..Self::default()
        }
    }

    pub async fn set_public_trackers(&self, trackers: Vec<String>) {
        *self.public_trackers.write().await = trackers;
    }

    pub async fn set_max_working_trackers(&self, maximum: usize) -> Result<(), String> {
        let maximum = std::num::NonZeroUsize::new(maximum)
            .ok_or_else(|| "max working trackers must be greater than zero".to_owned())?;
        *self.max_working_trackers.write().await = Some(maximum);
        Ok(())
    }

    pub async fn max_working_trackers(&self) -> usize {
        self.max_working_trackers
            .read()
            .await
            .map_or(DEFAULT_MAX_WORKING_TRACKERS, std::num::NonZeroUsize::get)
    }

    /// Raw URLs from resolved public tasks only. Consumers must filter credentials
    /// before adding these to a public library; UI snapshots are intentionally redacted.
    pub async fn discovered_tracker_urls(&self) -> Vec<String> {
        let states = self
            .tasks
            .lock()
            .await
            .values()
            .map(|entry| entry.state.clone())
            .collect::<Vec<_>>();
        let mut urls = std::collections::BTreeSet::new();
        for state in states {
            match state {
                TorrentTaskState::V1(shared) => {
                    let shared = shared.lock().await;
                    let metainfo = &shared.file_manager.metainfo;
                    if !metainfo.private {
                        urls.extend(metainfo.tracker_tiers().into_iter().flatten());
                        urls.extend(shared.tex_verified_trackers());
                    }
                }
                TorrentTaskState::V2(shared) => {
                    let shared = shared.lock().await;
                    let metainfo = &shared.file_manager.file().metainfo;
                    if !metainfo.private {
                        urls.extend(metainfo.tracker_tiers().into_iter().flatten());
                        urls.extend(shared.tex_verified_trackers());
                    }
                }
                TorrentTaskState::PendingMetadata { .. } => {}
            }
        }
        urls.into_iter().collect()
    }

    pub async fn public_trackers(&self) -> Vec<String> {
        self.public_trackers.read().await.clone()
    }

    pub async fn active_task_ids(&self) -> Vec<String> {
        let mut ids = self
            .tasks
            .lock()
            .await
            .iter()
            .filter(|(_, entry)| {
                entry.recovery.is_some()
                    || matches!(
                        entry.status,
                        TorrentTaskStatus::ResolvingMetadata
                            | TorrentTaskStatus::WaitingForRetry { .. }
                            | TorrentTaskStatus::Running
                    )
            })
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        ids.sort();
        ids
    }

    pub async fn wait_for_terminal(&self, id: &str) {
        loop {
            let active = self.tasks.lock().await.get(id).is_some_and(|entry| {
                entry.recovery.is_some()
                    || matches!(
                        entry.status,
                        TorrentTaskStatus::ResolvingMetadata
                            | TorrentTaskStatus::WaitingForRetry { .. }
                            | TorrentTaskStatus::Running
                            | TorrentTaskStatus::Stopping
                    )
            });
            if !active {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    pub async fn restore_pending_tasks(&self) -> Result<usize, String> {
        let Some(store) = &self.pending_store else {
            return Ok(0);
        };
        let saved_tasks = store.load().await.map_err(|error| error.to_string())?;
        let mut restored = 0;
        for (key, mut saved) in saved_tasks {
            if key != saved.id
                || saved.id.is_empty()
                || saved.name.is_empty()
                || saved.source.is_empty()
            {
                return Err("invalid persisted pending torrent task".to_owned());
            }
            if self.tasks.lock().await.contains_key(&saved.id) {
                store
                    .remove(&saved.id)
                    .await
                    .map_err(|error| error.to_string())?;
                continue;
            }
            let status = match &saved.state {
                SavedPendingTaskStatus::Failed { error } => TorrentTaskStatus::Failed {
                    error: error.clone(),
                },
                SavedPendingTaskStatus::ResolvingMetadata
                | SavedPendingTaskStatus::WaitingForRetry { .. }
                | SavedPendingTaskStatus::Stopped => TorrentTaskStatus::Stopped,
            };
            if !matches!(
                saved.state,
                SavedPendingTaskStatus::Failed { .. } | SavedPendingTaskStatus::Stopped
            ) {
                saved.state = SavedPendingTaskStatus::Stopped;
                store
                    .upsert(saved.clone())
                    .await
                    .map_err(|error| error.to_string())?;
            }
            let (shutdown, shutdown_receiver) = watch::channel(false);
            let stop_reason = if let Some(store) = &self.stop_reason_store {
                store
                    .get(&saved.id)
                    .await
                    .map_err(|error| error.to_string())?
            } else {
                None
            };
            self.tasks.lock().await.insert(
                saved.id.clone(),
                TorrentTaskEntry {
                    recovery: None,
                    status,
                    terminal_failure_after_shutdown: None,
                    stop_checkpoint: None,
                    pending_source_write: None,
                    control: None,
                    shutdown,
                    _shutdown_receiver: shutdown_receiver,
                    state: TorrentTaskState::PendingMetadata {
                        name: saved.name,
                        is_v2: saved.is_v2,
                    },
                    started_at: saved.created_at,
                    source_type: saved.source_type,
                    source: Some(saved.source),
                    stop_reason,
                    manual_peer_sender: None,
                    peer_diagnostics: PeerDiagnostics::default(),
                },
            );
            restored += 1;
        }
        Ok(restored)
    }

    pub fn using_dht_runtime(mut self, runtime: DhtRuntimeHandle) -> Self {
        self.network = self.network.using_dht_runtime(runtime);
        self
    }

    pub fn with_dht_runtime(runtime: DhtRuntimeHandle) -> Self {
        Self {
            network: NetworkServices::default().using_dht_runtime(runtime),
            ..Self::default()
        }
    }

    pub fn with_peer_listener(listener: crate::peer::session::SharedPeerListener) -> Self {
        Self {
            network: NetworkServices::with_peer_listener(listener),
            ..Self::default()
        }
    }

    pub async fn restore_stopped(
        &self,
        id: String,
        file_manager: FileManager,
        source: String,
    ) -> Result<(), String> {
        self.restore_checkpoint_stopped(id, file_manager, Some(source))
            .await
    }

    /// Restore the task even when its original restart source is unavailable.
    pub async fn restore_checkpoint_stopped(
        &self,
        id: String,
        file_manager: FileManager,
        source: Option<String>,
    ) -> Result<(), String> {
        if file_manager.file().id != id {
            return Err("restored torrent task id does not match file state".to_owned());
        }
        let stop_reason = if let Some(store) = &self.stop_reason_store {
            store.get(&id).await.map_err(|error| error.to_string())?
        } else {
            None
        };
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let mut tasks = self.tasks.lock().await;
        if tasks.contains_key(&id) {
            return Err("torrent task is already registered".to_owned());
        }
        tasks.insert(
            id,
            TorrentTaskEntry {
                recovery: None,
                status: TorrentTaskStatus::Stopped,
                terminal_failure_after_shutdown: None,
                stop_checkpoint: None,
                pending_source_write: None,
                control: None,
                shutdown,
                _shutdown_receiver: shutdown_receiver,
                state: TorrentTaskState::V1(Arc::new(Mutex::new(
                    SharedDownloadState::from_file_manager(file_manager),
                ))),
                started_at: unix_timestamp_now(),
                source_type: source
                    .as_deref()
                    .map(classify_source)
                    .unwrap_or(TorrentTaskSourceType::Unknown),
                source,
                stop_reason,
                manual_peer_sender: None,
                peer_diagnostics: PeerDiagnostics::default(),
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
        let stop_reason = if let Some(store) = &self.stop_reason_store {
            store.get(&id).await.map_err(|error| error.to_string())?
        } else {
            None
        };
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let mut tasks = self.tasks.lock().await;
        if tasks.contains_key(&id) {
            return Err("torrent task is already registered".to_owned());
        }
        tasks.insert(
            id,
            TorrentTaskEntry {
                recovery: None,
                status: TorrentTaskStatus::Stopped,
                terminal_failure_after_shutdown: None,
                stop_checkpoint: None,
                pending_source_write: None,
                control: None,
                shutdown,
                _shutdown_receiver: shutdown_receiver,
                state: TorrentTaskState::V2(Arc::new(Mutex::new(SharedV2DownloadState::new(
                    file_manager,
                )))),
                started_at: unix_timestamp_now(),
                source_type: TorrentTaskSourceType::TorrentFile,
                source: Some(source),
                stop_reason,
                manual_peer_sender: None,
                peer_diagnostics: PeerDiagnostics::default(),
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
            None,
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
        let (shutdown, _) = watch::channel(false);
        self.start_v2_shared_with_shutdown(id, file_manager, shutdown, source_type, source, task)
            .await
    }

    async fn start_v2_shared_with_shutdown<F, Fut>(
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
            tasks.insert(
                id.clone(),
                TorrentTaskEntry {
                    recovery: None,
                    status,
                    terminal_failure_after_shutdown: None,
                    stop_checkpoint: None,
                    pending_source_write: None,
                    control: None,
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

        let tasks = Arc::clone(&self.tasks);
        let task_shutdown = shutdown.clone();
        tokio::spawn(async move {
            let result = task(Arc::clone(&shared_state), task_shutdown.clone()).await;
            let partial_failure = shared_state.lock().await.partial_persistence_error();
            let mut tasks = Self::lock_after_stop_checkpoint(&tasks, &id).await;
            let Some(entry) = tasks.get_mut(&id) else {
                return;
            };
            if !entry.shutdown.same_channel(&task_shutdown) {
                return;
            }
            let cancellation_requested =
                entry.status == TorrentTaskStatus::Stopping || *entry.shutdown.borrow();
            if let Some(error) = partial_failure {
                entry.terminal_failure_after_shutdown = Some(error);
            }
            entry.status = match result {
                _ if cancellation_requested => entry
                    .terminal_failure_after_shutdown
                    .take()
                    .map_or(TorrentTaskStatus::Stopped, |error| {
                        TorrentTaskStatus::Failed { error }
                    }),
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
        let (shutdown, _) = watch::channel(false);
        self.start_v2_torrent_with_shutdown(source, download_directory, shutdown)
            .await
    }

    async fn start_v2_torrent_with_shutdown(
        &self,
        source: String,
        download_directory: PathBuf,
        shutdown: watch::Sender<bool>,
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
                    let peer_listener = peer_listener.clone();
                    let tracker = Arc::clone(&tracker);
                    async move {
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
        let (shutdown, _) = watch::channel(false);
        self.start_prepared_with_shutdown(prepared, shutdown, source_type, source, runner)
            .await
    }

    async fn start_prepared_with_shutdown<F, Fut>(
        &self,
        mut prepared: PreparedTorrent,
        shutdown: watch::Sender<bool>,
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
        self.refresh_recovery_snapshot(
            &id,
            &shutdown,
            TorrentTaskState::V1(Arc::clone(&shared_state)),
        )
        .await;
        let tracker_telemetry = prepared.input.tracker.telemetry();
        let info_hash = prepared.input.info_hash;
        let peer_listener = prepared.input.listener.clone();
        let lsd_service = prepared.input.lsd_service.clone();
        let failed_start_listener = peer_listener.clone();
        let failed_start_lsd = lsd_service.clone();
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
            failed_start_cleanup.cleanup().await;
            return Err(error);
        }
        self.tracker_telemetry
            .write()
            .await
            .insert(id.clone(), tracker_telemetry);
        Ok(id)
    }

    pub async fn start_torrent(
        &self,
        source: String,
        download_directory: PathBuf,
    ) -> Result<String, String> {
        let tracker = Arc::new(TrackerManager::new());
        let local_peer_id = create_peer_id();
        self.start_torrent_with_tracker(source, download_directory, tracker, local_peer_id)
            .await
    }

    async fn start_torrent_with_tracker(
        &self,
        source: String,
        download_directory: PathBuf,
        tracker: Arc<TrackerManager>,
        local_peer_id: [u8; 20],
    ) -> Result<String, String> {
        let (shutdown, _) = watch::channel(false);
        self.start_torrent_with_tracker_and_shutdown(
            source,
            download_directory,
            tracker,
            local_peer_id,
            shutdown,
        )
        .await
    }

    async fn start_torrent_with_tracker_and_shutdown(
        &self,
        source: String,
        download_directory: PathBuf,
        tracker: Arc<TrackerManager>,
        local_peer_id: [u8; 20],
        shutdown: watch::Sender<bool>,
    ) -> Result<String, String> {
        self.start_torrent_with_tracker_and_shutdown_outcome(
            source,
            download_directory,
            tracker,
            local_peer_id,
            shutdown,
        )
        .await?
        .into_result()
        .map_err(|reason| reason.to_string())
    }

    async fn start_torrent_with_tracker_and_shutdown_outcome(
        &self,
        source: String,
        download_directory: PathBuf,
        tracker: Arc<TrackerManager>,
        local_peer_id: [u8; 20],
        shutdown: watch::Sender<bool>,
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
            .prepare(source.clone(), download_directory)
            .await
            .map_err(|error| error.to_string())?;
        let mut prepared = match prepared {
            PrepareOutcome::Ready(prepared) => prepared,
            PrepareOutcome::ContinueMetadata(reason) => {
                return Ok(PrepareOutcome::ContinueMetadata(reason));
            }
        };
        let private = prepared
            .input
            .shared_state
            .lock()
            .await
            .file_manager
            .file()
            .metainfo
            .private;
        let configured_public_trackers = self.public_trackers().await;
        let public_trackers_added = prepend_public_tracker_tier(
            &mut prepared.input.tracker_tiers,
            &configured_public_trackers,
            self.max_working_trackers().await,
            private,
        );
        prepared.input.public_tracker_discovery = public_trackers_added > 0;
        prepared.input.tracker.telemetry().configure(
            &prepared.input.tracker_tiers,
            &configured_public_trackers.into_iter().collect(),
        );
        prepared.input.tracker.telemetry().configure_discovery(
            prepared.input.dht_runtime.is_some(),
            !private,
            prepared.input.lsd_peers.is_some(),
            !private,
        );
        self.start_prepared_with_shutdown(
            prepared,
            shutdown,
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
        .map(PrepareOutcome::Ready)
    }

    pub async fn add_torrent(
        &self,
        source: String,
        download_directory: PathBuf,
    ) -> Result<String, String> {
        let (id, name, source_type) = pending_source_identity(&source)?;
        let tracker_cleanup = if source_type == TorrentTaskSourceType::Magnet {
            let tracker = Arc::new(TrackerManager::new());
            let local_peer_id = create_peer_id();
            TrackerPreparationCleanup::for_source(&source, tracker, local_peer_id)
                .map_err(|error| error.to_string())?
        } else {
            None
        };
        let worker_cleanup = tracker_cleanup.clone();
        self.add_pending_with_outcome(
            id,
            name,
            source_type,
            None,
            source,
            tracker_cleanup,
            move |manager, source, shutdown| {
                let download_directory = download_directory.clone();
                let worker_cleanup = worker_cleanup.clone();
                async move {
                    match worker_cleanup {
                        Some(cleanup) => {
                            manager
                                .start_torrent_with_tracker_and_shutdown_outcome(
                                    source,
                                    download_directory,
                                    cleanup.tracker(),
                                    cleanup.peer_id(),
                                    shutdown,
                                )
                                .await
                        }
                        None => {
                            manager
                                .start_torrent_with_tracker_and_shutdown_outcome(
                                    source,
                                    download_directory,
                                    Arc::new(TrackerManager::new()),
                                    create_peer_id(),
                                    shutdown,
                                )
                                .await
                        }
                    }
                }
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
            None,
            move |manager, source, shutdown| {
                let download_directory = download_directory.clone();
                async move {
                    if is_v2 {
                        manager
                            .start_v2_torrent_with_shutdown(source, download_directory, shutdown)
                            .await
                    } else {
                        manager
                            .start_torrent_with_tracker_and_shutdown(
                                source,
                                download_directory,
                                Arc::new(TrackerManager::new()),
                                create_peer_id(),
                                shutdown,
                            )
                            .await
                    }
                }
            },
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn add_pending_with<F, Fut>(
        &self,
        id: String,
        name: String,
        source_type: TorrentTaskSourceType,
        is_v2: Option<bool>,
        source: String,
        tracker_cleanup: Option<TrackerPreparationCleanup>,
        worker: F,
    ) -> Result<String, String>
    where
        F: Fn(Self, String, watch::Sender<bool>) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.add_pending_with_outcome(
            id,
            name,
            source_type,
            is_v2,
            source,
            tracker_cleanup,
            move |manager, source, shutdown| {
                let worker = worker.clone();
                async move {
                    worker(manager, source, shutdown)
                        .await
                        .map(PrepareOutcome::Ready)
                }
            },
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn add_pending_with_outcome<F, Fut>(
        &self,
        id: String,
        name: String,
        source_type: TorrentTaskSourceType,
        is_v2: Option<bool>,
        source: String,
        tracker_cleanup: Option<TrackerPreparationCleanup>,
        worker: F,
    ) -> Result<String, String>
    where
        F: Fn(Self, String, watch::Sender<bool>) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<PrepareOutcome<String>, String>> + Send + 'static,
    {
        self.add_pending_for_generation(
            id,
            name,
            source_type,
            is_v2,
            source,
            tracker_cleanup,
            None,
            worker,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn add_pending_for_generation<F, Fut>(
        &self,
        id: String,
        name: String,
        source_type: TorrentTaskSourceType,
        is_v2: Option<bool>,
        source: String,
        tracker_cleanup: Option<TrackerPreparationCleanup>,
        recovery_generation: Option<watch::Sender<bool>>,
        worker: F,
    ) -> Result<String, String>
    where
        F: Fn(Self, String, watch::Sender<bool>) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<PrepareOutcome<String>, String>> + Send + 'static,
    {
        // Serialize competing registrations without holding the task registry over I/O.
        let _registration = self.registration.lock().await;
        let (shutdown, mut shutdown_receiver) = recovery_generation
            .as_ref()
            .map(|generation| (generation.clone(), generation.subscribe()))
            .unwrap_or_else(|| watch::channel(false));
        let worker_shutdown = shutdown.clone();
        let created_at = unix_timestamp_now();
        let saved_task = SavedPendingTask {
            id: id.clone(),
            name: name.clone(),
            source: source.clone(),
            source_type,
            is_v2,
            created_at,
            state: SavedPendingTaskStatus::ResolvingMetadata,
        };
        {
            let tasks = self.tasks.lock().await;
            if self.shutting_down.load(Ordering::Acquire) {
                return Err("service is shutting down".to_owned());
            }
            if let Some(generation) = &recovery_generation {
                if !tasks.get(&id).is_some_and(|entry| {
                    entry.shutdown.same_channel(generation)
                        && entry.recovery == Some(TorrentTaskRecoveryPhase::Preparing)
                }) || *generation.borrow()
                {
                    return Err("task recovery was cancelled or replaced".into());
                }
            } else if tasks.contains_key(&id) {
                return Err("torrent task is already registered".to_owned());
            }
        }
        let previous_pending = if recovery_generation.is_none()
            && let Some(store) = &self.pending_store
        {
            store
                .replace(saved_task.clone())
                .await
                .map_err(|error| format!("failed to persist pending torrent task: {error}"))?
        } else {
            None
        };
        let mut registration_failure = None;
        if recovery_generation.is_none()
            && let Some(store) = &self.stop_reason_store
            && let Err(error) = store.remove(&id).await
        {
            let error = format!("failed to persist task running intent: {error}");
            let rollback = if let Some(store) = &self.pending_store {
                store.rollback_replace(&saved_task, previous_pending).await
            } else {
                Ok(())
            };
            match rollback {
                Ok(()) => return Err(error),
                Err(rollback_error) => {
                    // The saved task may still reference an uploaded source. Accept
                    // a visible failure so its owner does not discard that source.
                    let error =
                        format!("{error}; pending registration rollback failed: {rollback_error}");
                    tracing::error!(task_id = %id, %error, "retaining failed pending registration and source");
                    registration_failure = Some(error);
                }
            }
        }
        {
            let mut tasks = Self::lock_after_pending_source_write(&self.tasks, &id).await;
            let stopping = self.shutting_down.load(Ordering::Acquire);
            if let Some(generation) = &recovery_generation {
                if stopping
                    || *generation.borrow()
                    || !tasks.get(&id).is_some_and(|entry| {
                        entry.shutdown.same_channel(generation)
                            && entry.recovery == Some(TorrentTaskRecoveryPhase::Preparing)
                    })
                {
                    return Err("task recovery was cancelled or replaced".into());
                }
            } else if tasks.contains_key(&id) {
                return Err("torrent task is already registered".to_owned());
            }
            tasks.insert(
                id.clone(),
                TorrentTaskEntry {
                    recovery: recovery_generation
                        .as_ref()
                        .map(|_| TorrentTaskRecoveryPhase::Preparing),
                    status: if let Some(error) = &registration_failure {
                        TorrentTaskStatus::Failed {
                            error: error.clone(),
                        }
                    } else if stopping {
                        TorrentTaskStatus::Stopped
                    } else {
                        TorrentTaskStatus::ResolvingMetadata
                    },
                    terminal_failure_after_shutdown: None,
                    stop_checkpoint: None,
                    pending_source_write: None,
                    control: None,
                    shutdown,
                    _shutdown_receiver: shutdown_receiver.clone(),
                    state: TorrentTaskState::PendingMetadata {
                        name: name.clone(),
                        is_v2,
                    },
                    started_at: created_at,
                    source_type,
                    source: Some(source.clone()),
                    stop_reason: stopping.then_some(TorrentTaskStopReason::ServiceShutdown),
                    manual_peer_sender: None,
                    peer_diagnostics: PeerDiagnostics::default(),
                },
            );
            if stopping || registration_failure.is_some() {
                // Persistence has committed acceptance. Keep the upload registry and
                // source owned by the caller, but do not start a worker during shutdown.
                return Ok(id);
            }
        }

        if let Some(cleanup) = &tracker_cleanup {
            self.tracker_telemetry
                .write()
                .await
                .insert(id.clone(), cleanup.tracker().telemetry());
        }

        let manager = self.clone();
        let pending_id = id.clone();
        let cooperative_recovery = recovery_generation.is_some();
        let worker = tokio::spawn(async move {
            let cleanup_tasks = Arc::clone(&manager.tasks);
            let cleanup_id = pending_id.clone();
            let cleanup_shutdown = worker_shutdown.clone();
            let outcome = std::panic::AssertUnwindSafe(async move {
                let retryable = source_type == TorrentTaskSourceType::Magnet;
                let mut attempt = 1_u32;
                let mut shutdown_open = true;
                loop {
                    let source = {
                        let tasks =
                            Self::lock_after_pending_source_write(&manager.tasks, &pending_id)
                                .await;
                        let Some(entry) = tasks.get(&pending_id) else {
                            return;
                        };
                        if *shutdown_receiver.borrow()
                            || !entry.shutdown.same_channel(&worker_shutdown)
                            || entry.status != TorrentTaskStatus::ResolvingMetadata
                        {
                            return;
                        }
                        entry.source.clone().unwrap_or_else(|| source.clone())
                    };
                    let worker_future =
                        worker.clone()(manager.clone(), source, worker_shutdown.clone());
                    tokio::pin!(worker_future);
                    let result = loop {
                        tokio::select! {
                            biased;
                            result = &mut worker_future => break result,
                            changed = shutdown_receiver.changed(), if shutdown_open => {
                                match changed {
                                    Ok(()) if *shutdown_receiver.borrow() => {
                                        // Recovery preparation may have a filesystem write in flight.
                                        // Its cooperative token stops at an I/O boundary; do not detach it.
                                        if cooperative_recovery {
                                            let _ = worker_future.await;
                                        }
                                        if let Some(cleanup) = &tracker_cleanup {
                                            cleanup.cleanup().await;
                                        }
                                        return;
                                    }
                                    Ok(()) => {}
                                    Err(_) => shutdown_open = false,
                                }
                            }
                        }
                    };
                    match result {
                        Ok(PrepareOutcome::ContinueMetadata(_)) => {
                            if let Some(cleanup) = &tracker_cleanup {
                                cleanup.cleanup().await;
                            }
                            let tasks =
                                Self::lock_after_pending_source_write(&manager.tasks, &pending_id)
                                    .await;
                            if *shutdown_receiver.borrow()
                                || !tasks.get(&pending_id).is_some_and(|entry| {
                                    entry.shutdown.same_channel(&worker_shutdown)
                                        && entry.status == TorrentTaskStatus::ResolvingMetadata
                                })
                            {
                                return;
                            }
                            drop(tasks);
                            tracing::debug!(task_id = %pending_id, attempt,
                            "continuing unfinished metadata traversal without retry delay");
                            tokio::task::yield_now().await;
                            continue;
                        }
                        Ok(PrepareOutcome::Ready(actual_id)) => {
                            // Serialize durable handoff cleanup with an admitted peer
                            // save without holding the registry over pending-store I/O.
                            let (finished, pending) = watch::channel(None);
                            {
                                let mut tasks = Self::lock_after_pending_source_write(
                                    &manager.tasks,
                                    &pending_id,
                                )
                                .await;
                                let Some(entry) = tasks.get_mut(&pending_id) else {
                                    return;
                                };
                                if !entry.shutdown.same_channel(&worker_shutdown) {
                                    return;
                                }
                                entry.pending_source_write = Some(pending.clone());
                            }
                            let removal = if let Some(store) = &manager.pending_store {
                                store.remove(&pending_id).await.map(|_| ())
                            } else {
                                Ok(())
                            };
                            if let Err(error) = &removal {
                                manager
                                    .fail_handoff_after_pending_remove(
                                        &pending_id,
                                        &actual_id,
                                        error.to_string(),
                                        &worker_shutdown,
                                    )
                                    .await;
                            }
                            {
                                let mut tasks = manager.tasks.lock().await;
                                if let Some(entry) = tasks.get_mut(&pending_id)
                                    && entry
                                        .pending_source_write
                                        .as_ref()
                                        .is_some_and(|current| current.same_channel(&pending))
                                {
                                    entry.pending_source_write = None;
                                    if removal.is_ok()
                                        && actual_id != pending_id
                                        && matches!(
                                            entry.state,
                                            TorrentTaskState::PendingMetadata { .. }
                                        )
                                    {
                                        tasks.remove(&pending_id);
                                    }
                                }
                            }
                            // Handoff failures are already published on the affected task(s).
                            finished.send_replace(Some(Ok(())));
                            return;
                        }
                        Err(error) if retryable => {
                            if let Some(cleanup) = &tracker_cleanup {
                                cleanup.cleanup().await;
                            }
                            let delay = metadata_retry_delay(attempt);
                            let next_retry_at =
                                unix_timestamp_now().saturating_add(delay.as_secs());
                            if !manager
                                .transition_pending(
                                    &pending_id,
                                    &worker_shutdown,
                                    TorrentTaskStatus::ResolvingMetadata,
                                    TorrentTaskStatus::WaitingForRetry {
                                        attempt,
                                        next_retry_at,
                                        last_error: error.clone(),
                                    },
                                    SavedPendingTaskStatus::WaitingForRetry {
                                        attempt,
                                        next_retry_at,
                                        last_error: error.clone(),
                                    },
                                    "failed to persist metadata retry state",
                                )
                                .await
                            {
                                return;
                            }
                            let sleep = tokio::time::sleep(delay);
                            tokio::pin!(sleep);
                            loop {
                                tokio::select! {
                                    biased;
                                    () = &mut sleep => break,
                                    changed = shutdown_receiver.changed(), if shutdown_open => {
                                        match changed {
                                            Ok(()) if *shutdown_receiver.borrow() => return,
                                            Ok(()) => {}
                                            Err(_) => shutdown_open = false,
                                        }
                                    }
                                }
                            }
                            if !manager
                                .transition_pending(
                                    &pending_id,
                                    &worker_shutdown,
                                    TorrentTaskStatus::WaitingForRetry {
                                        attempt,
                                        next_retry_at,
                                        last_error: error.clone(),
                                    },
                                    TorrentTaskStatus::ResolvingMetadata,
                                    SavedPendingTaskStatus::ResolvingMetadata,
                                    "failed to persist metadata retry state",
                                )
                                .await
                            {
                                return;
                            }
                            attempt = attempt.saturating_add(1);
                        }
                        Err(error) => {
                            if let Some(cleanup) = &tracker_cleanup {
                                cleanup.cleanup().await;
                            }
                            manager
                                .transition_pending(
                                    &pending_id,
                                    &worker_shutdown,
                                    TorrentTaskStatus::ResolvingMetadata,
                                    TorrentTaskStatus::Failed {
                                        error: error.clone(),
                                    },
                                    SavedPendingTaskStatus::Failed { error },
                                    "failed to persist failed pending torrent state",
                                )
                                .await;
                            return;
                        }
                    }
                }
            })
            .catch_unwind()
            .await;
            if cooperative_recovery {
                let mut tasks =
                    Self::lock_after_pending_source_write(&cleanup_tasks, &cleanup_id).await;
                if let Some(entry) = tasks.get_mut(&cleanup_id)
                    && entry.shutdown.same_channel(&cleanup_shutdown)
                    && entry.recovery.is_some()
                {
                    entry.recovery = None;
                    if outcome.is_err() {
                        entry.status = TorrentTaskStatus::Failed {
                            error: "recovery metadata worker panicked".into(),
                        };
                    } else if *cleanup_shutdown.borrow() {
                        entry.status = TorrentTaskStatus::Stopped;
                    }
                }
            }
            if let Err(panic) = outcome {
                std::panic::resume_unwind(panic);
            }
        });
        self.metadata_workers.register(id.clone(), worker).await;
        Ok(id)
    }

    async fn fail_handoff_after_pending_remove(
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
                pending.status = TorrentTaskStatus::Failed {
                    error: error.clone(),
                };
            }
            if let Some(actual) = tasks.get_mut(actual_id) {
                if matches!(
                    actual.status,
                    TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
                ) {
                    actual.status = TorrentTaskStatus::Stopping;
                    actual.terminal_failure_after_shutdown = Some(error.clone());
                } else {
                    actual.status = TorrentTaskStatus::Failed {
                        error: error.clone(),
                    };
                }
            }
        }
        if shutdown.send(true).is_err() {
            let mut tasks = self.tasks.lock().await;
            if let Some(actual) = tasks.get_mut(actual_id) {
                actual.status = TorrentTaskStatus::Failed {
                    error: format!("{error}; shutdown receiver was dropped"),
                };
                actual.terminal_failure_after_shutdown = None;
            }
        }
    }

    async fn peer_listener(&self) -> Result<crate::peer::session::SharedPeerListener, String> {
        self.network.peer_listener().await
    }

    async fn lsd_service(
        &self,
        listener: &crate::peer::session::SharedPeerListener,
    ) -> Result<SharedLsdService, String> {
        self.network.lsd_service(listener).await
    }

    pub async fn acquire_lsd(
        &self,
        address: std::net::SocketAddr,
    ) -> Result<SharedLsdService, String> {
        self.network.acquire_lsd(address).await
    }

    async fn utp_service(
        &self,
        listener: &crate::peer::session::SharedPeerListener,
    ) -> Result<SharedUtpService, String> {
        self.network.utp_service(listener).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_shared<F, Fut>(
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
            tasks.insert(
                id.clone(),
                TorrentTaskEntry {
                    recovery: None,
                    status,
                    terminal_failure_after_shutdown: None,
                    stop_checkpoint: None,
                    pending_source_write: None,
                    control: None,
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

        let tasks = Arc::clone(&self.tasks);
        let task_shutdown = shutdown.clone();
        tokio::spawn(async move {
            let result = task(Arc::clone(&shared_state), task_shutdown.clone()).await;
            let partial_failure = shared_state.lock().await.partial_persistence_error();
            let mut tasks = Self::lock_after_stop_checkpoint(&tasks, &id).await;
            let Some(entry) = tasks.get_mut(&id) else {
                return;
            };
            if !entry.shutdown.same_channel(&task_shutdown) {
                return;
            }
            let cancellation_requested =
                entry.status == TorrentTaskStatus::Stopping || *entry.shutdown.borrow();
            if let Some(error) = partial_failure {
                entry.terminal_failure_after_shutdown = Some(error);
            }
            entry.status = match result {
                _ if cancellation_requested => entry
                    .terminal_failure_after_shutdown
                    .take()
                    .map_or(TorrentTaskStatus::Stopped, |error| {
                        TorrentTaskStatus::Failed { error }
                    }),
                Ok(()) => TorrentTaskStatus::Completed,
                Err(error) => TorrentTaskStatus::Failed { error },
            };
        });
        Ok(())
    }

    // Callers hold registration so another startup cannot publish the same ID
    // while running intent is persisted outside the task registry lock.
    async fn lock_for_running_registration(
        &self,
        id: &str,
        shutdown: &watch::Sender<bool>,
    ) -> Result<tokio::sync::MutexGuard<'_, HashMap<String, TorrentTaskEntry>>, String> {
        let validate = |tasks: &HashMap<String, TorrentTaskEntry>| {
            if self.shutting_down.load(Ordering::Acquire) {
                return Err("service is shutting down".to_owned());
            }
            if tasks.values().any(|entry| {
                entry.recovery.is_some()
                    && entry.shutdown.same_channel(shutdown)
                    && *shutdown.borrow()
            }) {
                return Err("task recovery was cancelled".into());
            }
            if tasks.iter().any(|(registered_id, entry)| {
                entry.recovery.is_some()
                    && entry.shutdown.same_channel(shutdown)
                    && !matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
                    && registered_id != id
            }) {
                return Err("recovery source identity no longer matches its checkpoint".into());
            }
            if tasks.get(id).is_some_and(|entry| {
                entry.recovery.is_some()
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
                    entry.status,
                    TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
                ) || matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
                    && entry.status != TorrentTaskStatus::ResolvingMetadata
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
                (entry.recovery.is_some() && entry.shutdown.same_channel(shutdown))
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

    async fn lock_after_stop_checkpoint<'a>(
        tasks: &'a Mutex<HashMap<String, TorrentTaskEntry>>,
        id: &str,
    ) -> tokio::sync::MutexGuard<'a, HashMap<String, TorrentTaskEntry>> {
        loop {
            let entries = Self::lock_after_pending_source_write(tasks, id).await;
            let Some(entry) = entries.get(id) else {
                return entries;
            };
            let Some(mut checkpoint) = entry.stop_checkpoint.clone() else {
                return entries;
            };
            drop(entries);
            // wait_for checks the final value even when the sender publishes and
            // closes between polls. A closed channel alone does not mean cancellation.
            let result = match checkpoint.wait_for(Option::is_some).await {
                Ok(value) => value
                    .as_ref()
                    .expect("wait_for matched a completed checkpoint")
                    .clone(),
                Err(_) => Err("stop checkpoint was cancelled".into()),
            };
            let mut entries = tasks.lock().await;
            let Some(entry) = entries.get_mut(id) else {
                return entries;
            };
            if entry
                .stop_checkpoint
                .as_ref()
                .is_some_and(|current| current.same_channel(&checkpoint))
            {
                if let Err(error) = result {
                    entry.terminal_failure_after_shutdown = Some(error);
                }
                entry.stop_checkpoint = None;
                return entries;
            }
        }
    }

    pub async fn stop(&self, id: &str) -> Result<(), TorrentTaskStopError> {
        self.stop_with_reason(id, TorrentTaskStopReason::UserStopped)
            .await
    }

    /// Interrupt a running task for a service settings transaction while keeping
    /// its automatic-resume intent. The service serializes this operation with
    /// explicit user Stop/Restart commands; already paused tasks are not selected.
    pub async fn stop_for_settings_reload(&self, id: &str) -> Result<(), TorrentTaskStopError> {
        self.stop_with_reason(id, TorrentTaskStopReason::ServiceShutdown)
            .await
    }

    async fn stop_with_reason(
        &self,
        id: &str,
        reason: TorrentTaskStopReason,
    ) -> Result<(), TorrentTaskStopError> {
        if let Some(checkpoint) = self.begin_stop(id, reason).await? {
            Self::wait_for_stop_checkpoint(checkpoint).await?;
        }
        Ok(())
    }

    async fn persist_stop_checkpoint(
        checkpoint: PendingStopCheckpoint,
    ) -> Result<(), TorrentTaskStopError> {
        let result = Self::save_stop_checkpoint(checkpoint.state).await;
        checkpoint
            .finished
            .send_replace(Some(result.as_ref().copied().map_err(ToString::to_string)));
        result
    }

    async fn save_stop_checkpoint(
        checkpoint: TorrentTaskCheckpoint,
    ) -> Result<(), TorrentTaskStopError> {
        match checkpoint {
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
        }
    }

    pub async fn stop_all(&self) -> Vec<(String, TorrentTaskStopError)> {
        self.stop_all_with_reason(TorrentTaskStopReason::UserStopped)
            .await
    }

    pub async fn stop_all_for_service_shutdown(&self) -> Vec<(String, TorrentTaskStopError)> {
        let (ids, checkpoints, source_writes, controls, existing_checkpoints) = {
            let mut tasks = self.tasks.lock().await;
            self.shutting_down.store(true, Ordering::Release);
            let source_writes = tasks
                .iter()
                .filter_map(|(id, entry)| {
                    entry
                        .pending_source_write
                        .clone()
                        .map(|pending| (id.clone(), pending))
                })
                .collect::<Vec<_>>();
            let controls = tasks
                .iter()
                .filter_map(|(id, entry)| {
                    entry.control.clone().map(|pending| (id.clone(), pending))
                })
                .collect::<Vec<_>>();
            let existing_checkpoints = tasks
                .iter()
                .filter_map(|(id, entry)| {
                    entry
                        .stop_checkpoint
                        .clone()
                        .map(|pending| (id.clone(), pending))
                })
                .collect::<Vec<_>>();
            let mut ids = Vec::new();
            let mut checkpoints = Vec::new();
            for (id, entry) in tasks.iter_mut() {
                if entry.recovery.is_none()
                    && !matches!(
                        entry.status,
                        TorrentTaskStatus::Running
                            | TorrentTaskStatus::ResolvingMetadata
                            | TorrentTaskStatus::WaitingForRetry { .. }
                    )
                {
                    continue;
                }
                let state = if entry.recovery.is_some() {
                    None
                } else {
                    match &entry.state {
                        TorrentTaskState::PendingMetadata { .. } => None,
                        TorrentTaskState::V1(shared) => {
                            Some(TorrentTaskCheckpoint::V1(Arc::clone(shared)))
                        }
                        TorrentTaskState::V2(shared) => {
                            Some(TorrentTaskCheckpoint::V2(Arc::clone(shared)))
                        }
                    }
                };
                if entry.stop_reason != Some(TorrentTaskStopReason::UserStopped) {
                    entry.stop_reason = Some(TorrentTaskStopReason::ServiceShutdown);
                }
                if let Some(state) = state {
                    let (finished, pending) = watch::channel(None);
                    entry.stop_checkpoint = Some(pending);
                    entry.status = TorrentTaskStatus::Stopping;
                    checkpoints.push((id.clone(), PendingStopCheckpoint { state, finished }));
                } else {
                    // A preparing owner must finish before terminal/remove can proceed.
                    entry.status = if entry.recovery == Some(TorrentTaskRecoveryPhase::Preparing) {
                        TorrentTaskStatus::Stopping
                    } else {
                        entry.recovery = None;
                        TorrentTaskStatus::Stopped
                    };
                }
                // No disk I/O or per-task waits before cancellation reaches every worker.
                entry.shutdown.send_replace(true);
                ids.push(id.clone());
            }
            ids.sort();
            (
                ids,
                checkpoints,
                source_writes,
                controls,
                existing_checkpoints,
            )
        };
        tracing::info!(
            task_count = ids.len(),
            "all active tasks notified of service shutdown"
        );
        let controls = async {
            let mut errors = Vec::new();
            for (id, mut pending) in controls {
                if let Err(error) = Self::wait_for_task_control(&mut pending).await {
                    errors.push((id, error));
                }
            }
            errors
        };
        let saves = async {
            let mut errors = Self::persist_stop_checkpoints(checkpoints).await;
            for (id, pending) in existing_checkpoints {
                if let Err(error) = Self::wait_for_stop_checkpoint(pending).await {
                    errors.push((id, error));
                }
            }
            errors
        };
        // Already admitted registrations finish their durable intent, but cannot
        // publish workers after the shutdown barrier above. Never delay cancellation.
        let registrations = self.registration.lock();
        let pending_sources = async {
            let mut errors = Vec::new();
            for (id, mut pending) in source_writes {
                if let Err(error) = Self::wait_for_pending_source_write(&mut pending).await {
                    errors.push((
                        id,
                        TorrentTaskStopError::PendingStatePersistenceFailed(error.to_string()),
                    ));
                }
            }
            errors
        };
        let (control_errors, mut errors, _registrations, source_errors) =
            tokio::join!(controls, saves, registrations, pending_sources);
        errors.extend(control_errors);
        errors.extend(source_errors);
        // The admission barrier is permanent; late worker cleanup may still
        // need registration, so do not retain that mutex while joining it.
        drop(_registrations);
        errors.extend(self.recovery_workers.drain().await);
        errors.extend(self.metadata_workers.drain().await);
        // An already accepted explicit pause keeps its user intent. Its durable
        // operation must finish before shutdown reasons can be written.
        let reason_ids = {
            let tasks = self.tasks.lock().await;
            ids.into_iter()
                .filter(|id| {
                    tasks.get(id).is_some_and(|entry| {
                        entry.stop_reason == Some(TorrentTaskStopReason::ServiceShutdown)
                    })
                })
                .collect::<Vec<_>>()
        };
        let reason_result = if let Some(store) = &self.stop_reason_store {
            store
                .set_many(&reason_ids, TorrentTaskStopReason::ServiceShutdown)
                .await
        } else {
            Ok(())
        };
        if let Err(error) = reason_result {
            for id in reason_ids {
                errors.push((
                    id,
                    TorrentTaskStopError::StopReasonPersistenceFailed(error.to_string()),
                ));
            }
        }
        errors.sort_by(|left, right| left.0.cmp(&right.0));
        errors
    }

    async fn stop_all_with_reason(
        &self,
        reason: TorrentTaskStopReason,
    ) -> Vec<(String, TorrentTaskStopError)> {
        let mut ids = {
            let tasks = self.tasks.lock().await;
            tasks
                .iter()
                .filter(|(_, entry)| {
                    entry.recovery.is_some()
                        || matches!(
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
        let mut checkpoints = Vec::new();
        for id in ids {
            match self.begin_stop(&id, reason).await {
                Ok(Some(checkpoint)) => checkpoints.push((id, checkpoint)),
                Ok(None) | Err(TorrentTaskStopError::NotRunning) => {}
                Err(error) => errors.push((id, error)),
            }
        }
        let mut waits = stream::iter(checkpoints)
            .map(|(id, checkpoint)| async move {
                (id, Self::wait_for_stop_checkpoint(checkpoint).await)
            })
            .buffer_unordered(8);
        while let Some((id, result)) = waits.next().await {
            if let Err(error) = result {
                errors.push((id, error));
            }
        }
        errors.sort_by(|left, right| left.0.cmp(&right.0));
        errors
    }

    async fn persist_stop_checkpoints(
        checkpoints: Vec<(String, PendingStopCheckpoint)>,
    ) -> Vec<(String, TorrentTaskStopError)> {
        let mut errors = Vec::new();
        let mut saves =
            stream::iter(checkpoints)
                .map(|(id, checkpoint)| async move {
                    (id, Self::persist_stop_checkpoint(checkpoint).await)
                })
                .buffer_unordered(8);
        while let Some((id, result)) = saves.next().await {
            if let Err(error) = result {
                errors.push((id, error));
            }
        }
        errors
    }

    pub async fn stop_reason(&self, id: &str) -> Option<TorrentTaskStopReason> {
        self.tasks
            .lock()
            .await
            .get(id)
            .and_then(|entry| entry.stop_reason)
    }

    pub async fn wait_for_all_terminal(&self) {
        loop {
            let has_active = {
                let tasks = self.tasks.lock().await;
                tasks.values().any(|entry| {
                    entry.recovery.is_some()
                        || matches!(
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
        self.remove_with_files(id, false).await
    }

    pub async fn restart(
        &self,
        id: &str,
        download_directory: PathBuf,
    ) -> Result<(), TorrentTaskRestartError> {
        let (source, state, removed_pending) = {
            let mut tasks = Self::lock_after_pending_source_write(&self.tasks, id).await;
            if self.shutting_down.load(Ordering::Acquire) {
                return Err(TorrentTaskRestartError::StartFailed(
                    "service is shutting down".into(),
                ));
            }
            let entry = tasks.get(id).ok_or(TorrentTaskRestartError::NotFound)?;
            if entry.recovery.is_some()
                || matches!(
                    entry.status,
                    TorrentTaskStatus::ResolvingMetadata
                        | TorrentTaskStatus::WaitingForRetry { .. }
                        | TorrentTaskStatus::Running
                        | TorrentTaskStatus::Stopping
                )
            {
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
            let removed_pending = if matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
            {
                tasks.remove(id)
            } else {
                None
            };
            (source, state, removed_pending)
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
        match result {
            Ok(_) => Ok(()),
            Err(error) => {
                if let Some(entry) = removed_pending {
                    self.tasks
                        .lock()
                        .await
                        .entry(id.to_owned())
                        .or_insert(entry);
                }
                Err(TorrentTaskRestartError::StartFailed(error))
            }
        }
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

    pub async fn restart_interrupted(
        &self,
        download_directory: PathBuf,
    ) -> Vec<(String, TorrentTaskRestartError)> {
        let ids = self.admit_interrupted_recovery().await;
        let mut errors = Vec::new();
        for id in ids {
            if let Err(error) = self
                .resume_recovery_task(&id, download_directory.clone())
                .await
            {
                errors.push((id, error));
            }
        }
        errors
    }

    async fn wait_for_pending_source_write(
        pending: &mut watch::Receiver<PendingSourceWriteResult>,
    ) -> Result<(), TorrentTaskPeerError> {
        pending
            .wait_for(Option::is_some)
            .await
            .map_err(|_| TorrentTaskPeerError::PersistenceFailed)?
            .as_ref()
            .expect("completion is present")
            .clone()
    }

    async fn lock_after_pending_source_write<'a>(
        tasks: &'a Mutex<HashMap<String, TorrentTaskEntry>>,
        id: &str,
    ) -> tokio::sync::MutexGuard<'a, HashMap<String, TorrentTaskEntry>> {
        loop {
            let mut entries = tasks.lock().await;
            if let Some(mut control) = entries.get(id).and_then(|entry| entry.control.clone()) {
                drop(entries);
                let _ = Self::wait_for_task_control(&mut control).await;
                entries = tasks.lock().await;
                if let Some(entry) = entries.get_mut(id)
                    && entry
                        .control
                        .as_ref()
                        .is_some_and(|current| current.same_channel(&control))
                {
                    entry.control = None;
                }
                drop(entries);
                continue;
            }
            let Some(mut pending) = entries
                .get(id)
                .and_then(|entry| entry.pending_source_write.clone())
            else {
                return entries;
            };
            drop(entries);
            let _ = Self::wait_for_pending_source_write(&mut pending).await;
            let mut entries = tasks.lock().await;
            if let Some(entry) = entries.get_mut(id)
                && entry
                    .pending_source_write
                    .as_ref()
                    .is_some_and(|current| current.same_channel(&pending))
            {
                entry.pending_source_write = None;
                return entries;
            }
            // Removal or a newer operation may have won while this waiter was asleep.
        }
    }

    fn spawn_pending_source_write(
        &self,
        entry: &mut TorrentTaskEntry,
        saved: SavedPendingTask,
        endpoint: String,
    ) -> watch::Receiver<PendingSourceWriteResult> {
        let (finished, pending) = watch::channel(None);
        entry.pending_source_write = Some(pending.clone());
        let generation = entry.shutdown.clone();
        let expected = pending.clone();
        let tasks = Arc::clone(&self.tasks);
        let store = self
            .pending_store
            .clone()
            .expect("persisted source update has a store");
        tokio::spawn(async move {
            let result = store
                .upsert(saved.clone())
                .await
                .map_err(|_| TorrentTaskPeerError::PersistenceFailed);
            let mut entries = tasks.lock().await;
            let result = if let Some(entry) = entries.get_mut(&saved.id)
                && entry.shutdown.same_channel(&generation)
                && entry
                    .pending_source_write
                    .as_ref()
                    .is_some_and(|current| current.same_channel(&expected))
            {
                if result.is_ok() {
                    entry.source = Some(saved.source);
                    entry.peer_diagnostics.push(TorrentPeerDiagnosticSnapshot {
                        observed_at: unix_timestamp_now(),
                        source: TorrentPeerDiagnosticSource::Manual,
                        endpoint,
                        status: TorrentPeerDiagnosticStatus::Queued,
                        message: "manual peer saved for the next metadata attempt; restart stopped or failed tasks to use it".into(),
                    });
                }
                entry.pending_source_write = None;
                result
            } else {
                Err(TorrentTaskPeerError::NotFound)
            };
            finished.send_replace(Some(result));
        });
        pending
    }

    pub async fn add_manual_peer(
        &self,
        id: &str,
        endpoint: &str,
    ) -> Result<(), TorrentTaskPeerError> {
        let peer = parse_manual_peer_endpoint(endpoint)?;
        let endpoint = format_peer_endpoint(&peer);
        let sender = {
            let mut tasks = Self::lock_after_pending_source_write(&self.tasks, id).await;
            let entry = tasks.get_mut(id).ok_or(TorrentTaskPeerError::NotFound)?;
            if matches!(entry.state, TorrentTaskState::PendingMetadata { .. })
                && entry.source_type == TorrentTaskSourceType::Magnet
            {
                if self.shutting_down.load(Ordering::Acquire) {
                    return Err(TorrentTaskPeerError::NotRunning);
                }
                let state = match &entry.status {
                    TorrentTaskStatus::ResolvingMetadata => {
                        SavedPendingTaskStatus::ResolvingMetadata
                    }
                    TorrentTaskStatus::WaitingForRetry {
                        attempt,
                        next_retry_at,
                        last_error,
                    } => SavedPendingTaskStatus::WaitingForRetry {
                        attempt: *attempt,
                        next_retry_at: *next_retry_at,
                        last_error: last_error.clone(),
                    },
                    TorrentTaskStatus::Failed { error } => SavedPendingTaskStatus::Failed {
                        error: error.clone(),
                    },
                    TorrentTaskStatus::Stopped => SavedPendingTaskStatus::Stopped,
                    _ => return Err(TorrentTaskPeerError::NotRunning),
                };
                let mut saved = saved_pending_task(entry, id, state)
                    .ok_or(TorrentTaskPeerError::UnsupportedProtocol)?;
                let mut source = Url::parse(&saved.source)
                    .map_err(|_| TorrentTaskPeerError::UnsupportedProtocol)?;
                let peers = source
                    .query_pairs()
                    .filter(|(key, _)| key == "x.pe")
                    .map(|(_, value)| value.into_owned())
                    .collect::<Vec<_>>();
                if peers.iter().any(|value| {
                    parse_manual_peer_endpoint(value)
                        .is_ok_and(|existing| format_peer_endpoint(&existing) == endpoint)
                }) {
                    return Ok(());
                }
                if peers.len() >= 4096 {
                    return Err(TorrentTaskPeerError::InvalidPeerEndpoint(
                        "manual peer limit reached".into(),
                    ));
                }
                source.query_pairs_mut().append_pair("x.pe", &endpoint);
                saved.source = source.into();
                if self.pending_store.is_some() {
                    let mut completion = self.spawn_pending_source_write(entry, saved, endpoint);
                    drop(tasks);
                    return Self::wait_for_pending_source_write(&mut completion).await;
                }
                entry.source = Some(saved.source);
                entry.peer_diagnostics.push(TorrentPeerDiagnosticSnapshot {
                    observed_at: unix_timestamp_now(),
                    source: TorrentPeerDiagnosticSource::Manual,
                    endpoint,
                    status: TorrentPeerDiagnosticStatus::Queued,
                    message: "manual peer saved for the next metadata attempt; restart stopped or failed tasks to use it".into(),
                });
                return Ok(());
            }
            if entry.status != TorrentTaskStatus::Running {
                return Err(TorrentTaskPeerError::NotRunning);
            }
            match &entry.state {
                TorrentTaskState::V1(_) => {
                    entry.peer_diagnostics.push(TorrentPeerDiagnosticSnapshot {
                        observed_at: unix_timestamp_now(),
                        source: TorrentPeerDiagnosticSource::Manual,
                        endpoint: endpoint.clone(),
                        status: TorrentPeerDiagnosticStatus::Queued,
                        message: "manual peer queued for connection".to_owned(),
                    });
                    if let Some(sender) = entry.manual_peer_sender.clone() {
                        sender
                    } else {
                        entry.peer_diagnostics.push(TorrentPeerDiagnosticSnapshot {
                            observed_at: unix_timestamp_now(),
                            source: TorrentPeerDiagnosticSource::Manual,
                            endpoint,
                            status: TorrentPeerDiagnosticStatus::Rejected,
                            message: "manual peer queue is closed".to_owned(),
                        });
                        return Err(TorrentTaskPeerError::PeerQueueClosed);
                    }
                }
                TorrentTaskState::V2(_) => return Err(TorrentTaskPeerError::UnsupportedProtocol),
                TorrentTaskState::PendingMetadata { .. } => {
                    return Err(TorrentTaskPeerError::NotRunning);
                }
            }
        };
        if sender.send(vec![peer]).await.is_ok() {
            return Ok(());
        }
        if let Some(entry) = self.tasks.lock().await.get_mut(id) {
            entry.peer_diagnostics.push(TorrentPeerDiagnosticSnapshot {
                observed_at: unix_timestamp_now(),
                source: TorrentPeerDiagnosticSource::Manual,
                endpoint,
                status: TorrentPeerDiagnosticStatus::Rejected,
                message: "manual peer queue is closed".to_owned(),
            });
        }
        Err(TorrentTaskPeerError::PeerQueueClosed)
    }

    pub async fn get(&self, id: &str) -> Option<TorrentTaskSnapshot> {
        let tracker_telemetry = self.tracker_telemetry.read().await.get(id).cloned();
        let (status, state, started_at, source_type, stop_reason, peer_diagnostics) = {
            let tasks = self.tasks.lock().await;
            let entry = tasks.get(id)?;
            (
                entry.status.clone(),
                entry.state.clone(),
                entry.started_at,
                entry.source_type,
                entry.stop_reason,
                entry.peer_diagnostics.snapshot(),
            )
        };
        Some(
            task_snapshot(
                id.to_owned(),
                status,
                state,
                started_at,
                source_type,
                stop_reason,
                peer_diagnostics,
                tracker_telemetry,
            )
            .await,
        )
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
        let tracker_telemetry = self.tracker_telemetry.read().await.clone();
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
                        entry.stop_reason,
                        entry.peer_diagnostics.snapshot(),
                    )
                })
                .collect::<Vec<_>>()
        };
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        let mut snapshots = Vec::with_capacity(entries.len());
        for (id, status, state, started_at, source_type, stop_reason, peer_diagnostics) in entries {
            let telemetry = tracker_telemetry.get(&id).cloned();
            snapshots.push(
                task_snapshot(
                    id,
                    status,
                    state,
                    started_at,
                    source_type,
                    stop_reason,
                    peer_diagnostics,
                    telemetry,
                )
                .await,
            );
        }
        snapshots
    }
}

fn peer_diagnostic_snapshot(event: OutboundPeerConnectionEvent) -> TorrentPeerDiagnosticSnapshot {
    TorrentPeerDiagnosticSnapshot {
        observed_at: unix_timestamp_now(),
        source: TorrentPeerDiagnosticSource::Network,
        endpoint: event.endpoint,
        status: match event.status {
            OutboundPeerConnectionStatus::Connecting => TorrentPeerDiagnosticStatus::Connecting,
            OutboundPeerConnectionStatus::Connected => TorrentPeerDiagnosticStatus::Connected,
            OutboundPeerConnectionStatus::Failed => TorrentPeerDiagnosticStatus::Failed,
        },
        message: event.message,
    }
}

fn saved_pending_task(
    entry: &TorrentTaskEntry,
    id: &str,
    state: SavedPendingTaskStatus,
) -> Option<SavedPendingTask> {
    let TorrentTaskState::PendingMetadata { name, is_v2 } = &entry.state else {
        return None;
    };
    Some(SavedPendingTask {
        id: id.to_owned(),
        name: name.clone(),
        source: entry.source.clone()?,
        source_type: entry.source_type,
        is_v2: *is_v2,
        created_at: entry.started_at,
        state,
    })
}

#[allow(clippy::too_many_arguments)]
async fn task_snapshot(
    id: String,
    status: TorrentTaskStatus,
    state: TorrentTaskState,
    started_at: u64,
    source_type: TorrentTaskSourceType,
    stop_reason: Option<TorrentTaskStopReason>,
    peer_diagnostics: Vec<TorrentPeerDiagnosticSnapshot>,
    tracker_telemetry: Option<TrackerTelemetry>,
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
            connected_peers: 0,
            stop_reason,
            piece_size: 0,
            file_count: 0,
            private: false,
            protocol: "unknown",
            trackers: {
                let mut rows = Vec::new();
                apply_tracker_telemetry(&mut rows, tracker_telemetry.as_ref());
                append_discovery_sources(&mut rows, tracker_telemetry.as_ref(), false);
                rows
            },
            peers: Vec::new(),
            peer_diagnostics,
            files: Vec::new(),
        },
        TorrentTaskState::V1(shared_state) => {
            let mut shared_state = shared_state.lock().await;
            let (download_rate, upload_rate) = shared_state.sample_transfer_rates();
            let file = shared_state.file_manager.file();
            let name = file.metainfo.info.name.clone();
            let download_path = file.dir_path.as_deref().map(|directory| {
                PathBuf::from(directory)
                    .join(&name)
                    .to_string_lossy()
                    .into_owned()
            });
            let mut snapshot = task_snapshot_from_parts(
                id,
                name.clone(),
                status,
                file.total_size,
                file.downloaded,
                file.uploaded,
                file.left,
                download_rate,
                upload_rate,
                started_at,
                download_path,
                source_type,
                &file.selected_pieces,
                &file.verified_pieces,
                shared_state.active_peer_count(),
                stop_reason,
                file.metainfo.info.piece_length as u64,
                match &file.metainfo.info.file_info {
                    crate::metainfo::MetainfoFile::File(_) => 1,
                    crate::metainfo::MetainfoFile::Directory(directory) => directory.files.len(),
                },
                file.metainfo.private,
                if shared_state.hybrid_v2_metainfo().is_some() {
                    "hybrid"
                } else {
                    "v1"
                },
                peer_diagnostics,
            );
            let verified_trackers = shared_state.tex_verified_trackers();
            snapshot.trackers = file
                .metainfo
                .tracker_tiers()
                .into_iter()
                .flatten()
                .map(|url| TorrentTrackerSnapshot {
                    status: if verified_trackers.contains(&url) {
                        "working"
                    } else {
                        "not_contacted"
                    },
                    url: crate::tracker::tracker_manager::redact_tracker_url(&url),
                    ..empty_tracker_snapshot_fields()
                })
                .collect();
            append_runtime_trackers(&mut snapshot.trackers, &verified_trackers);
            apply_tracker_telemetry(&mut snapshot.trackers, tracker_telemetry.as_ref());
            append_discovery_sources(
                &mut snapshot.trackers,
                tracker_telemetry.as_ref(),
                file.metainfo.private,
            );
            snapshot.peers = shared_state.active_peer_details();
            snapshot.files = match &file.metainfo.info.file_info {
                crate::metainfo::MetainfoFile::File(info) => vec![TorrentFileSnapshot {
                    path: name,
                    size: info.length,
                }],
                crate::metainfo::MetainfoFile::Directory(directory) => directory
                    .files
                    .iter()
                    .map(|item| TorrentFileSnapshot {
                        path: item.path.join("/"),
                        size: item.length,
                    })
                    .collect(),
            };
            snapshot
        }
        TorrentTaskState::V2(shared_state) => {
            let mut shared_state = shared_state.lock().await;
            let (download_rate, upload_rate) = shared_state.sample_transfer_rates();
            let file = shared_state.file_manager.file();
            let name = file.metainfo.info.name.clone();
            let download_path = Some(
                file.download_directory
                    .join(&name)
                    .to_string_lossy()
                    .into_owned(),
            );
            let mut snapshot = task_snapshot_from_parts(
                id,
                name,
                status,
                file.total_size,
                file.downloaded,
                file.uploaded,
                file.left,
                download_rate,
                upload_rate,
                started_at,
                download_path,
                source_type,
                &file.selected_pieces,
                &file.verified_pieces,
                shared_state.active_peer_count(),
                stop_reason,
                file.metainfo.info.piece_length,
                file.metainfo.info.files.len(),
                file.metainfo.private,
                "v2",
                peer_diagnostics,
            );
            let verified_trackers = shared_state.tex_verified_trackers();
            snapshot.trackers = file
                .metainfo
                .tracker_tiers()
                .into_iter()
                .flatten()
                .map(|url| TorrentTrackerSnapshot {
                    status: if verified_trackers.contains(&url) {
                        "working"
                    } else {
                        "not_contacted"
                    },
                    url: crate::tracker::tracker_manager::redact_tracker_url(&url),
                    ..empty_tracker_snapshot_fields()
                })
                .collect();
            append_runtime_trackers(&mut snapshot.trackers, &verified_trackers);
            apply_tracker_telemetry(&mut snapshot.trackers, tracker_telemetry.as_ref());
            append_discovery_sources(
                &mut snapshot.trackers,
                tracker_telemetry.as_ref(),
                file.metainfo.private,
            );
            snapshot.peers = shared_state.active_peer_details();
            snapshot.files = file
                .metainfo
                .info
                .files
                .iter()
                .map(|item| TorrentFileSnapshot {
                    path: item.path.join("/"),
                    size: item.length,
                })
                .collect();
            snapshot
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
    connected_peers: usize,
    stop_reason: Option<TorrentTaskStopReason>,
    piece_size: u64,
    file_count: usize,
    private: bool,
    protocol: &'static str,
    peer_diagnostics: Vec<TorrentPeerDiagnosticSnapshot>,
) -> TorrentTaskSnapshot {
    let selected_pieces = selected.iter().filter(|selected| **selected).count();
    let verified_pieces = selected
        .iter()
        .zip(verified)
        .filter(|(selected, verified)| **selected && **verified)
        .count();
    let (download_bytes_per_second, upload_bytes_per_second) = if matches!(
        status,
        TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
    ) {
        (download_bytes_per_second, upload_bytes_per_second)
    } else {
        (0, 0)
    };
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
        connected_peers,
        stop_reason,
        piece_size,
        file_count,
        private,
        protocol,
        trackers: Vec::new(),
        peers: Vec::new(),
        peer_diagnostics,
        files: Vec::new(),
    }
}

fn prepend_public_tracker_tier(
    tracker_tiers: &mut Vec<Vec<String>>,
    public_trackers: &[String],
    max_working_trackers: usize,
    private: bool,
) -> usize {
    if private {
        return 0;
    }
    let existing = tracker_tiers
        .iter()
        .flatten()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    let public_tier = public_trackers
        .iter()
        .filter(|tracker| !existing.contains(tracker.as_str()))
        .take(max_working_trackers)
        .cloned()
        .collect::<Vec<_>>();
    let added = public_tier.len();
    if !public_tier.is_empty() {
        tracker_tiers.insert(0, public_tier);
    }
    added
}

fn append_runtime_trackers(trackers: &mut Vec<TorrentTrackerSnapshot>, verified: &[String]) {
    for tracker in verified {
        let url = crate::tracker::tracker_manager::redact_tracker_url(tracker);
        if !trackers.iter().any(|existing| existing.url == url) {
            trackers.push(TorrentTrackerSnapshot {
                url,
                status: "working",
                ..empty_tracker_snapshot_fields()
            });
        }
    }
}

fn empty_tracker_snapshot_fields() -> TorrentTrackerSnapshot {
    TorrentTrackerSnapshot {
        url: String::new(),
        status: "not_contacted",
        source: "torrent",
        tier: None,
        seeders: None,
        leechers: None,
        downloaded: None,
        returned_peers: None,
        next_announce_at: None,
        message: None,
    }
}

fn apply_tracker_telemetry(
    trackers: &mut Vec<TorrentTrackerSnapshot>,
    telemetry: Option<&TrackerTelemetry>,
) {
    let Some(telemetry) = telemetry else {
        return;
    };
    for observed in telemetry.snapshot() {
        let url = crate::tracker::tracker_manager::redact_tracker_url(&observed.url);
        let snapshot = TorrentTrackerSnapshot {
            url: url.clone(),
            status: match observed.status {
                TrackerTelemetryStatus::NotContacted => "not_contacted",
                TrackerTelemetryStatus::Updating => "updating",
                TrackerTelemetryStatus::Working => "working",
                TrackerTelemetryStatus::Empty => "empty",
                TrackerTelemetryStatus::CoolingDown => "cooling_down",
                TrackerTelemetryStatus::Rejected => "rejected",
                TrackerTelemetryStatus::Failed => "failed",
            },
            source: match observed.source {
                TrackerTelemetrySource::Torrent => "torrent",
                TrackerTelemetrySource::Public => "public",
                TrackerTelemetrySource::Tex => "tex",
                TrackerTelemetrySource::Local => "local",
            },
            tier: observed.tier,
            seeders: observed.seeders,
            leechers: observed.leechers,
            downloaded: observed.downloaded,
            returned_peers: observed.returned_peers,
            next_announce_at: observed.next_announce_at,
            message: observed.message,
        };
        if let Some(existing) = trackers.iter_mut().find(|tracker| tracker.url == url) {
            *existing = snapshot;
        } else {
            trackers.push(snapshot);
        }
    }
}

fn append_discovery_sources(
    trackers: &mut Vec<TorrentTrackerSnapshot>,
    telemetry: Option<&TrackerTelemetry>,
    private: bool,
) {
    let fallback = TrackerTelemetry::default();
    let telemetry = telemetry.unwrap_or(&fallback);
    let configured_sources = telemetry.discovery_snapshot();
    let mut sources = Vec::new();
    for source in ["dht", "pex", "lsd", "tex"] {
        let configured = configured_sources
            .iter()
            .any(|(name, enabled)| *name == source && *enabled);
        let url = match source {
            "dht" => "DHT",
            "pex" => "PeX",
            "lsd" => "LSD",
            "tex" => "TEX",
            _ => continue,
        };
        let enabled = configured && !private;
        let result = telemetry.discovery_result(source);
        let message = if private {
            "Disabled for private torrents".to_owned()
        } else if !configured {
            "Unavailable in this task's runtime configuration".to_owned()
        } else if result.status == Some("failed") {
            "Last discovery attempt failed; existing peer connections continue".to_owned()
        } else if source == "tex" && result.returned.is_some() {
            format!(
                "Received {} tracker candidates; verified {} during this task",
                result.observations, result.verified
            )
        } else if let Some(count) = result.returned {
            format!(
                "Last result: {count} peer candidates; {} observations during this task (may repeat)",
                result.observations
            )
        } else {
            "Enabled; waiting for the first discovery result".to_owned()
        };
        sources.push(TorrentTrackerSnapshot {
            url: url.to_owned(),
            status: if enabled {
                result.status.unwrap_or("enabled")
            } else {
                "disabled"
            },
            source,
            returned_peers: (enabled && source != "tex")
                .then_some(result.returned)
                .flatten(),
            message: Some(message),
            ..empty_tracker_snapshot_fields()
        });
    }
    sources.sort_by_key(|item| match item.source {
        "dht" => 0,
        "pex" => 1,
        "lsd" => 2,
        _ => 3,
    });
    trackers.splice(0..0, sources);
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

fn format_peer_endpoint(peer: &PeerInfo) -> String {
    match peer.ip.parse::<std::net::IpAddr>() {
        Ok(std::net::IpAddr::V6(_)) => format!("[{}]:{}", peer.ip, peer.port),
        _ => format!("{}:{}", peer.ip, peer.port),
    }
}

fn parse_manual_peer_endpoint(endpoint: &str) -> Result<PeerInfo, TorrentTaskPeerError> {
    let endpoint = endpoint.trim();
    if endpoint.is_empty() {
        return Err(TorrentTaskPeerError::InvalidPeerEndpoint(
            "peer must not be blank".to_owned(),
        ));
    }
    let url = Url::parse(&format!("peer://{endpoint}")).map_err(|_| {
        TorrentTaskPeerError::InvalidPeerEndpoint(
            "peer must be hostname:port, IPv4:port, or [IPv6]:port".to_owned(),
        )
    })?;
    if !url.username().is_empty()
        || url.password().is_some()
        || (!url.path().is_empty() && url.path() != "/")
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(TorrentTaskPeerError::InvalidPeerEndpoint(
            "peer must contain only a host and port".to_owned(),
        ));
    }
    let ip = match url.host().ok_or_else(|| {
        TorrentTaskPeerError::InvalidPeerEndpoint("peer must contain a host".to_owned())
    })? {
        Host::Domain(domain) => domain.to_owned(),
        Host::Ipv4(address) => address.to_string(),
        Host::Ipv6(address) => address.to_string(),
    };
    let port = url.port().filter(|port| *port != 0).ok_or_else(|| {
        TorrentTaskPeerError::InvalidPeerEndpoint("peer must contain a non-zero port".to_owned())
    })?;
    let peer = PeerInfo {
        peer_id: None,
        ip,
        port,
    };
    if crate::magnet::is_usable_magnet_peer(&peer) {
        Ok(peer)
    } else {
        Err(TorrentTaskPeerError::InvalidPeerEndpoint(
            "peer endpoint is not connectable".to_owned(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stop_checkpoint_wait_preserves_final_result_when_sender_closes() {
        for result in [
            Some(Ok(())),
            Some(Err("checkpoint disk failure".to_owned())),
            None,
        ] {
            let manager = TorrentTaskManager::new();
            manager
                .restore_checkpoint_stopped("task".into(), file_manager("task"), None)
                .await
                .unwrap();
            let (sender, receiver) = watch::channel(None);
            manager
                .tasks
                .lock()
                .await
                .get_mut("task")
                .unwrap()
                .stop_checkpoint = Some(receiver);
            let waiting = TorrentTaskManager::lock_after_stop_checkpoint(&manager.tasks, "task");
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            assert!(
                manager.tasks.try_lock().is_ok(),
                "checkpoint wait must release task registry"
            );
            let published = result.clone();
            std::thread::spawn(move || {
                if let Some(result) = published {
                    sender.send_replace(Some(result));
                }
                drop(sender);
            })
            .join()
            .unwrap();
            let entries = waiting.await;
            assert_eq!(
                entries["task"].terminal_failure_after_shutdown,
                result
                    .unwrap_or_else(|| Err("stop checkpoint was cancelled".into()))
                    .err()
            );
            assert!(entries["task"].stop_checkpoint.is_none());
        }
    }

    #[tokio::test]
    async fn stop_checkpoint_wait_does_not_apply_a_replaced_checkpoints_result() {
        let manager = TorrentTaskManager::new();
        manager
            .restore_checkpoint_stopped("task".into(), file_manager("task"), None)
            .await
            .unwrap();
        let (old_sender, old_receiver) = watch::channel(None);
        manager
            .tasks
            .lock()
            .await
            .get_mut("task")
            .unwrap()
            .stop_checkpoint = Some(old_receiver);
        let waiting = TorrentTaskManager::lock_after_stop_checkpoint(&manager.tasks, "task");
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        let (new_sender, new_receiver) = watch::channel(None);
        manager
            .tasks
            .lock()
            .await
            .get_mut("task")
            .unwrap()
            .stop_checkpoint = Some(new_receiver);
        old_sender.send_replace(Some(Err("obsolete checkpoint failure".into())));
        drop(old_sender);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        new_sender.send_replace(Some(Ok(())));
        drop(new_sender);
        let entries = waiting.await;
        assert!(entries["task"].terminal_failure_after_shutdown.is_none());
        assert!(entries["task"].stop_checkpoint.is_none());
    }

    #[tokio::test]
    async fn blocked_registration_does_not_delay_shutdown_cancellation() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        manager
            .add_pending_with(
                "active".into(),
                "active".into(),
                TorrentTaskSourceType::Magnet,
                None,
                "magnet:?xt=urn:btih:0101010101010101010101010101010101010101".into(),
                None,
                |_, _, _| std::future::pending::<Result<String, String>>(),
            )
            .await
            .unwrap();
        let mut cancelled = manager.tasks.lock().await["active"].shutdown.subscribe();
        let store = manager.pending_store.as_ref().unwrap();
        let blocked_disk = store.hold_write_lock().await;
        let registration = manager.add_pending_with(
            "late".into(),
            "late".into(),
            TorrentTaskSourceType::Magnet,
            None,
            "magnet:?xt=urn:btih:0202020202020202020202020202020202020202".into(),
            None,
            |_, _, _| async { panic!("shutdown must prevent this worker from starting") },
        );
        tokio::pin!(registration);
        assert!(futures_util::poll!(&mut registration).is_pending());
        let shutdown_manager = manager.clone();
        let shutdown =
            tokio::spawn(async move { shutdown_manager.stop_all_for_service_shutdown().await });
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            cancelled.wait_for(|stop| *stop),
        )
        .await
        .expect("registration I/O must not delay cancellation")
        .unwrap();
        assert!(
            !shutdown.is_finished(),
            "shutdown must await admitted writes"
        );
        assert!(manager.get("late").await.is_none());
        drop(blocked_disk);
        assert_eq!(registration.await.unwrap(), "late");
        assert!(shutdown.await.unwrap().is_empty());
        let saved = store.load().await.unwrap();
        assert_eq!(
            saved["late"].state,
            SavedPendingTaskStatus::ResolvingMetadata
        );
        assert_eq!(
            manager.get("late").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
    }

    #[tokio::test]
    async fn blocked_running_registration_does_not_delay_shutdown_cancellation() {
        for is_v2 in [false, true] {
            let directory = tempdir().unwrap();
            let manager = TorrentTaskManager::with_pending_task_store(directory.path());
            manager
                .add_pending_with(
                    "active".into(),
                    "active".into(),
                    TorrentTaskSourceType::Magnet,
                    None,
                    "magnet:?xt=urn:btih:0101010101010101010101010101010101010101".into(),
                    None,
                    |_, _, _| std::future::pending::<Result<String, String>>(),
                )
                .await
                .unwrap();
            let mut cancelled = manager.tasks.lock().await["active"].shutdown.subscribe();
            let file = v2_file_manager(directory.path().to_path_buf());
            let id = if is_v2 {
                file.file().id.clone()
            } else {
                "late".into()
            };
            let store = manager.stop_reason_store.as_ref().unwrap();
            store
                .set(&id, TorrentTaskStopReason::UserStopped)
                .await
                .unwrap();
            let blocked_disk = store.hold_write_lock().await;
            let registration = async {
                if is_v2 {
                    manager
                        .start_v2(id.clone(), file, |_, _| async {
                            panic!("late v2 runner must not start")
                        })
                        .await
                } else {
                    manager
                        .start(id.clone(), file_manager(&id), |_, _| async {
                            panic!("late v1 runner must not start")
                        })
                        .await
                }
            };
            tokio::pin!(registration);
            assert!(futures_util::poll!(&mut registration).is_pending());
            let shutdown_manager = manager.clone();
            let shutdown =
                tokio::spawn(async move { shutdown_manager.stop_all_for_service_shutdown().await });
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                cancelled.wait_for(|stop| *stop),
            )
            .await
            .expect("running intent I/O must not block cancellation")
            .unwrap();
            assert!(!shutdown.is_finished());
            drop(blocked_disk);
            assert_eq!(registration.await.unwrap_err(), "service is shutting down");
            assert!(shutdown.await.unwrap().is_empty());
            assert!(manager.get(&id).await.is_none());
        }
    }

    #[tokio::test]
    async fn competing_pending_registrations_publish_only_one_task() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let register = || {
            manager.add_pending_with(
                "same".into(),
                "same".into(),
                TorrentTaskSourceType::Magnet,
                None,
                "magnet:?xt=urn:btih:0101010101010101010101010101010101010101".into(),
                None,
                |_, _, _| std::future::pending::<Result<String, String>>(),
            )
        };
        let (first, second) = tokio::join!(register(), register());
        assert!(first.is_ok());
        assert_eq!(second.unwrap_err(), "torrent task is already registered");
        assert_eq!(manager.list().await.len(), 1);
        manager.stop("same").await.unwrap();
        assert_eq!(
            manager
                .stop_reason_store
                .as_ref()
                .unwrap()
                .get("same")
                .await
                .unwrap(),
            Some(TorrentTaskStopReason::UserStopped)
        );
    }

    #[test]
    fn service_public_trackers_precede_original_tiers_and_skip_private_torrents() {
        let mut public = vec![vec!["https://origin.example/announce".to_owned()]];
        assert_eq!(
            prepend_public_tracker_tier(
                &mut public,
                &["udp://public.example:80/announce".to_owned()],
                DEFAULT_MAX_WORKING_TRACKERS,
                false
            ),
            1
        );
        assert_eq!(public[0], ["udp://public.example:80/announce"]);

        let mut private = vec![vec!["https://private.example/announce".to_owned()]];
        assert_eq!(
            prepend_public_tracker_tier(
                &mut private,
                &["udp://public.example:80/announce".to_owned()],
                DEFAULT_MAX_WORKING_TRACKERS,
                true
            ),
            0
        );
        assert_eq!(private.len(), 1);

        let mut bounded = vec![vec!["https://origin.example/announce".to_owned()]];
        assert_eq!(
            prepend_public_tracker_tier(
                &mut bounded,
                &[
                    "udp://one.example:80/announce".to_owned(),
                    "udp://two.example:80/announce".to_owned(),
                    "udp://three.example:80/announce".to_owned(),
                ],
                2,
                false,
            ),
            2
        );
        assert_eq!(bounded[0].len(), 2);
    }

    #[test]
    fn tracker_snapshot_labels_public_trackers_and_discovery_capabilities() {
        let telemetry = TrackerTelemetry::default();
        let public = "udp://public.example:80/announce".to_owned();
        telemetry.configure(
            &[vec![public.clone()]],
            &std::collections::HashSet::from([public]),
        );
        telemetry.configure_discovery(false, true, false, true);
        let mut trackers = Vec::new();

        apply_tracker_telemetry(&mut trackers, Some(&telemetry));
        append_discovery_sources(&mut trackers, Some(&telemetry), false);

        assert_eq!(trackers[0].source, "dht");
        let public = trackers
            .iter()
            .find(|item| item.source == "public")
            .unwrap();
        assert_eq!(public.status, "not_contacted");
        assert_eq!(public.seeders, None);
        let dht = trackers.iter().find(|item| item.source == "dht").unwrap();
        assert_eq!(dht.status, "disabled");
        assert!(dht.message.as_deref().unwrap().contains("Unavailable"));
        let pex = trackers.iter().find(|item| item.source == "pex").unwrap();
        assert_eq!(pex.status, "enabled");
    }
    #[tokio::test]
    async fn pending_task_publishes_same_telemetry_before_worker_finishes() {
        let manager = TorrentTaskManager::new();
        let tracker = Arc::new(TrackerManager::new());
        let telemetry = tracker.telemetry();
        let cleanup = TrackerPreparationCleanup::new(tracker, [1; 20], [2; 20]);
        manager
            .add_pending_with(
                "pending".into(),
                "pending".into(),
                TorrentTaskSourceType::Magnet,
                None,
                "magnet:?xt=urn:btih:0101010101010101010101010101010101010101".into(),
                Some(cleanup),
                |_, _, _| async { std::future::pending::<Result<String, String>>().await },
            )
            .await
            .unwrap();
        telemetry.configure(
            &[vec!["https://tracker.example/announce".into()]],
            &std::collections::HashSet::new(),
        );
        telemetry.configure_discovery(true, false, false, false);
        telemetry.record_discovery("dht", 7);
        let snapshot = manager.get("pending").await.unwrap();
        assert_eq!(snapshot.trackers.len(), 5);
        assert_eq!(snapshot.trackers[0].returned_peers, Some(7));
        assert_eq!(snapshot.trackers[4].status, "not_contacted");
        manager.stop("pending").await.unwrap();
    }

    #[tokio::test]
    async fn pending_metadata_snapshot_shows_fixed_sources_and_live_trackers() {
        for with_telemetry in [false, true] {
            let telemetry = TrackerTelemetry::default();
            telemetry.configure(
                &[vec!["https://tracker.example/announce".into()]],
                &std::collections::HashSet::new(),
            );
            telemetry.configure_discovery(true, false, false, false);
            telemetry.record_discovery("dht", 2);
            let snapshot = task_snapshot(
                "pending".into(),
                TorrentTaskStatus::ResolvingMetadata,
                TorrentTaskState::PendingMetadata {
                    name: "pending".into(),
                    is_v2: None,
                },
                0,
                TorrentTaskSourceType::Magnet,
                None,
                vec![],
                with_telemetry.then_some(telemetry),
            )
            .await;
            assert_eq!(
                snapshot.trackers[..4]
                    .iter()
                    .map(|t| t.source)
                    .collect::<Vec<_>>(),
                ["dht", "pex", "lsd", "tex"]
            );
            assert_eq!(snapshot.trackers.len(), if with_telemetry { 5 } else { 4 });
            assert_eq!(
                snapshot.trackers[0].returned_peers,
                with_telemetry.then_some(2)
            );
            assert_eq!(snapshot.trackers[1].status, "disabled");
        }
    }

    #[test]
    fn discovery_rows_show_results_before_trackers_and_hide_private_results() {
        let telemetry = TrackerTelemetry::default();
        telemetry.configure_discovery(true, true, true, true);
        telemetry.record_discovery("dht", 28);
        telemetry.record_discovery("pex", 0);
        telemetry.record_discovery("lsd", 2);
        telemetry.record_discovery("tex", 3);
        telemetry.record_verified_tex();
        for private in [false, true] {
            let mut rows = Vec::new();
            append_discovery_sources(&mut rows, Some(&telemetry), private);
            assert_eq!(
                rows.iter().map(|x| x.source).collect::<Vec<_>>(),
                ["dht", "pex", "lsd", "tex"]
            );
            assert_eq!(
                rows[0].returned_peers,
                if private { None } else { Some(28) }
            );
            assert_eq!(rows[1].status, if private { "disabled" } else { "empty" });
            assert!(
                rows.iter()
                    .all(|x| x.seeders.is_none() && x.leechers.is_none())
            );
            assert!(rows[3].returned_peers.is_none());
        }
    }

    use crate::bencode::BencodeValue;
    use crate::file_manager::{FileDownloadStatus, FileItem, V2FileItem};
    use crate::metainfo::{
        Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo, MetainfoV2, MetainfoV2Content,
        MetainfoV2File, calculate_v2_file_root,
    };
    use crate::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
    use once_cell::sync::OnceCell;
    use std::collections::BTreeMap;
    use tempfile::tempdir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    pub(super) fn file_manager(id: &str) -> FileManager {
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

    async fn spawn_recording_tracker(
        expected_requests: usize,
    ) -> (
        String,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        spawn_recording_tracker_with_stop_gate(expected_requests, None).await
    }

    async fn spawn_recording_tracker_with_stop_gate(
        expected_requests: usize,
        stop_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    ) -> (
        String,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        spawn_recording_tracker_with_deadline(
            expected_requests,
            stop_gate,
            std::time::Duration::from_secs(20),
        )
        .await
    }

    async fn spawn_recording_tracker_with_deadline(
        expected_requests: usize,
        stop_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
        deadline: std::time::Duration,
    ) -> (
        String,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let task = tokio::spawn(async move {
            // One fixture deadline owns accept, headers, response writes and the
            // optional Stop gate. The caller separately bounds its whole workflow.
            tokio::time::timeout(deadline, async move {
                for _ in 0..expected_requests {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    let mut buffer = [0_u8; 1024];
                    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                        let length = stream.read(&mut buffer).await.unwrap();
                        if length == 0 {
                            break;
                        }
                        request.extend_from_slice(&buffer[..length]);
                    }
                    recorded
                        .lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&request).into_owned());
                    if request
                        .windows(b"event=stopped".len())
                        .any(|part| part == b"event=stopped")
                        && let Some((entered, release)) = &stop_gate
                    {
                        entered.notify_one();
                        release.notified().await;
                    }
                    let body = b"d8:intervali60e5:peers0:e";
                    let headers = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(headers.as_bytes()).await.unwrap();
                    stream.write_all(body).await.unwrap();
                }
            })
            .await
            .expect("recording tracker fixture deadline exceeded");
        });
        (format!("http://{address}/announce"), requests, task)
    }

    pub(super) fn v2_file_manager(download_directory: PathBuf) -> V2FileManager {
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

    #[test]
    fn manual_peer_endpoint_uses_magnet_style_explicit_peer_rules() {
        let hostname = parse_manual_peer_endpoint("peer.example:6881").unwrap();
        assert_eq!(hostname.ip, "peer.example");
        assert_eq!(hostname.port, 6881);

        let ipv6 = parse_manual_peer_endpoint("[2001:db8::1]:51413").unwrap();
        assert_eq!(ipv6.ip, "2001:db8::1");
        assert_eq!(ipv6.port, 51413);

        assert!(parse_manual_peer_endpoint("127.0.0.1:0").is_err());
        assert!(parse_manual_peer_endpoint("255.255.255.255:6881").is_err());
        assert!(parse_manual_peer_endpoint("peer.example:6881/path").is_err());
    }

    #[test]
    fn outbound_connection_event_maps_to_network_diagnostic() {
        let snapshot = peer_diagnostic_snapshot(OutboundPeerConnectionEvent {
            endpoint: "127.0.0.1:6881".to_owned(),
            status: OutboundPeerConnectionStatus::Failed,
            message: "connection refused".to_owned(),
        });

        assert_eq!(snapshot.source, TorrentPeerDiagnosticSource::Network);
        assert_eq!(snapshot.status, TorrentPeerDiagnosticStatus::Failed);
        assert_eq!(snapshot.endpoint, "127.0.0.1:6881");
        assert_eq!(snapshot.message, "connection refused");
    }

    async fn terminal_magnet_fixture(manager: &TorrentTaskManager) -> String {
        let source = format!("magnet:?xt=urn:btih:{}", "ab".repeat(20));
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        manager
            .pending_store
            .as_ref()
            .unwrap()
            .upsert(SavedPendingTask {
                id: id.clone(),
                name,
                source,
                source_type,
                is_v2: None,
                created_at: 1,
                state: SavedPendingTaskStatus::Stopped,
            })
            .await
            .unwrap();
        manager.restore_pending_tasks().await.unwrap();
        id
    }

    #[tokio::test]
    async fn pending_transition_slow_store_releases_registry_and_merges_peer_save() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        let generation = {
            let mut entries = manager.tasks.lock().await;
            let entry = entries.get_mut(&id).unwrap();
            entry.status = TorrentTaskStatus::ResolvingMetadata;
            entry.shutdown.clone()
        };
        let blocked = manager
            .pending_store
            .as_ref()
            .unwrap()
            .hold_write_lock()
            .await;
        let next = TorrentTaskStatus::WaitingForRetry {
            attempt: 1,
            next_retry_at: 100,
            last_error: "no peers".into(),
        };
        let transition = manager.transition_pending(
            &id,
            &generation,
            TorrentTaskStatus::ResolvingMetadata,
            next.clone(),
            SavedPendingTaskStatus::WaitingForRetry {
                attempt: 1,
                next_retry_at: 100,
                last_error: "no peers".into(),
            },
            "retry persistence",
        );
        tokio::pin!(transition);
        assert!(futures_util::poll!(&mut transition).is_pending());
        assert!(manager.tasks.try_lock().is_ok());
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::ResolvingMetadata
        );
        let peer = manager.add_manual_peer(&id, "peer.example:6881");
        tokio::pin!(peer);
        assert!(futures_util::poll!(&mut peer).is_pending());
        drop(blocked);
        assert!(transition.await);
        peer.await.unwrap();
        assert_eq!(manager.get(&id).await.unwrap().status, next);
        let saved = manager
            .pending_store
            .as_ref()
            .unwrap()
            .load()
            .await
            .unwrap();
        assert_eq!(manual_peers_in(&saved[&id].source), ["peer.example:6881"]);
        assert!(matches!(
            saved[&id].state,
            SavedPendingTaskStatus::WaitingForRetry { .. }
        ));
    }

    #[tokio::test]
    async fn admitted_user_stop_survives_caller_cancel_and_shutdown_with_durable_priority() {
        for block_reason in [false, true] {
            let directory = tempdir().unwrap();
            let manager = TorrentTaskManager::with_pending_task_store(directory.path());
            let id = "pause-race";
            manager
                .add_pending_with(
                    id.into(),
                    id.into(),
                    TorrentTaskSourceType::Magnet,
                    None,
                    format!("magnet:?xt=urn:btih:{}", "ab".repeat(20)),
                    None,
                    |_, _, _| std::future::pending::<Result<String, String>>(),
                )
                .await
                .unwrap();
            let cancel = manager.tasks.lock().await[id].shutdown.subscribe();
            let blocked = if block_reason {
                manager
                    .stop_reason_store
                    .as_ref()
                    .unwrap()
                    .hold_write_lock()
                    .await
            } else {
                manager
                    .pending_store
                    .as_ref()
                    .unwrap()
                    .hold_write_lock()
                    .await
            };
            let mut stop = Box::pin(manager.stop(id));
            assert!(futures_util::poll!(&mut stop).is_pending());
            if block_reason {
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    loop {
                        let saved = manager
                            .pending_store
                            .as_ref()
                            .unwrap()
                            .load()
                            .await
                            .unwrap();
                        if matches!(saved[id].state, SavedPendingTaskStatus::Stopped) {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
            drop(stop);
            let shutdown = manager.stop_all_for_service_shutdown();
            tokio::pin!(shutdown);
            assert!(futures_util::poll!(&mut shutdown).is_pending());
            assert!(
                *cancel.borrow(),
                "cancel must precede control persistence waits"
            );
            assert!(manager.tasks.try_lock().is_ok());
            drop(blocked);
            assert!(shutdown.await.is_empty());
            assert_eq!(
                manager.stop_reason(id).await,
                Some(TorrentTaskStopReason::UserStopped)
            );
            assert_eq!(
                manager
                    .stop_reason_store
                    .as_ref()
                    .unwrap()
                    .get(id)
                    .await
                    .unwrap(),
                Some(TorrentTaskStopReason::UserStopped)
            );
            assert!(matches!(
                manager
                    .pending_store
                    .as_ref()
                    .unwrap()
                    .load()
                    .await
                    .unwrap()[id]
                    .state,
                SavedPendingTaskStatus::Stopped
            ));
        }
    }

    #[tokio::test]
    async fn cancelled_remove_is_drained_and_cannot_be_resurrected_by_peer_save() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        let blocked = manager
            .pending_store
            .as_ref()
            .unwrap()
            .hold_write_lock()
            .await;
        let mut remove = Box::pin(manager.remove(&id));
        assert!(futures_util::poll!(&mut remove).is_pending());
        drop(remove);
        let peer = manager.add_manual_peer(&id, "peer.example:6881");
        tokio::pin!(peer);
        assert!(futures_util::poll!(&mut peer).is_pending());
        let shutdown = manager.stop_all_for_service_shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        assert_eq!(manager.list().await.len(), 1);
        assert!(manager.tasks.try_lock().is_ok());
        drop(blocked);
        assert!(shutdown.await.is_empty());
        assert_eq!(peer.await, Err(TorrentTaskPeerError::NotFound));
        assert!(manager.get(&id).await.is_none());
        assert!(
            manager
                .pending_store
                .as_ref()
                .unwrap()
                .load()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn failed_cancelled_remove_is_reported_by_shutdown_and_keeps_record() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        let store = manager.pending_store.as_ref().unwrap();
        let blocked = store.hold_write_lock().await;
        let mut remove = Box::pin(manager.remove(&id));
        assert!(futures_util::poll!(&mut remove).is_pending());
        drop(remove);
        let shutdown = manager.stop_all_for_service_shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        tokio::fs::write(
            directory.path().join(".rbittorrent/pending-tasks.json"),
            b"broken JSON",
        )
        .await
        .unwrap();
        drop(blocked);
        let errors = shutdown.await;
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].0, id);
        assert!(matches!(
            errors[0].1,
            TorrentTaskStopError::PendingStatePersistenceFailed(_)
        ));
        assert!(manager.get(&id).await.is_some());
        assert!(manager.tasks.lock().await[&id].control.is_none());
    }

    #[tokio::test]
    async fn removal_waiting_for_v2_state_does_not_block_other_task_reads() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::new();
        let file = v2_file_manager(directory.path().to_path_buf());
        let id = file.file().id.clone();
        manager
            .restore_v2_stopped(id.clone(), file, "source".into())
            .await
            .unwrap();
        manager
            .restore_stopped("other".into(), file_manager("other"), "source".into())
            .await
            .unwrap();
        let shared = manager.v2_shared_state(&id).await.unwrap();
        let blocked = shared.lock().await;
        let remove = manager.remove(&id);
        tokio::pin!(remove);
        assert!(futures_util::poll!(&mut remove).is_pending());
        tokio::task::yield_now().await;
        assert!(manager.tasks.try_lock().is_ok());
        assert!(manager.get("other").await.is_some());
        drop(blocked);
        remove.await.unwrap();
    }

    #[tokio::test]
    async fn old_running_worker_result_cannot_change_replaced_generation() {
        let manager = TorrentTaskManager::new();
        let finish = Arc::new(tokio::sync::Notify::new());
        manager
            .start("generation".into(), file_manager("generation"), {
                let finish = Arc::clone(&finish);
                move |_, _| async move {
                    finish.notified().await;
                    Ok(())
                }
            })
            .await
            .unwrap();
        let old = {
            let mut entries = manager.tasks.lock().await;
            let entry = entries.get_mut("generation").unwrap();
            let old = entry.shutdown.clone();
            let (shutdown, receiver) = watch::channel(false);
            entry.shutdown = shutdown;
            entry._shutdown_receiver = receiver;
            entry.status = TorrentTaskStatus::Failed {
                error: "new generation".into(),
            };
            old
        };
        finish.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while old.sender_count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            manager.get("generation").await.unwrap().status,
            TorrentTaskStatus::Failed {
                error: "new generation".into()
            }
        );
    }

    #[tokio::test]
    async fn pending_running_registration_rejects_an_old_generation() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        manager.tasks.lock().await.get_mut(&id).unwrap().status =
            TorrentTaskStatus::ResolvingMetadata;
        let (old, _) = watch::channel(false);
        let result = manager.lock_for_running_registration(&id, &old).await;
        assert_eq!(result.err().unwrap(), "pending task generation has changed");
    }

    #[tokio::test]
    async fn terminal_manual_peer_slow_save_leaves_registry_available() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        let disk = manager
            .pending_store
            .as_ref()
            .unwrap()
            .hold_write_lock()
            .await;
        let save = manager.add_manual_peer(&id, "peer.example:6881");
        tokio::pin!(save);
        assert!(futures_util::poll!(&mut save).is_pending());
        let available = manager.tasks.try_lock().is_ok();
        drop(disk);
        save.await.unwrap();
        assert!(
            available,
            "slow peer persistence must not hold the task registry"
        );
    }

    #[tokio::test]
    async fn active_manual_peer_slow_save_leaves_registry_available() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = format!("magnet:?xt=urn:btih:{}", "ac".repeat(20));
        let (id, name, kind) = pending_source_identity(&source).unwrap();
        manager
            .add_pending_with(
                id.clone(),
                name,
                kind,
                None,
                source,
                None,
                |_, _, _| async { std::future::pending().await },
            )
            .await
            .unwrap();
        let disk = manager
            .pending_store
            .as_ref()
            .unwrap()
            .hold_write_lock()
            .await;
        let save = manager.add_manual_peer(&id, "peer.example:6881");
        tokio::pin!(save);
        assert!(futures_util::poll!(&mut save).is_pending());
        let available = manager.tasks.try_lock().is_ok();
        drop(disk);
        save.await.unwrap();
        manager.stop(&id).await.unwrap();
        assert!(
            available,
            "active peer persistence must not hold the task registry"
        );
    }

    async fn controlled_pending_magnet(
        manager: &TorrentTaskManager,
    ) -> (
        String,
        Arc<tokio::sync::Notify>,
        tokio::sync::mpsc::UnboundedReceiver<String>,
    ) {
        let source = format!("magnet:?xt=urn:btih:{}", "ad".repeat(20));
        let (id, name, kind) = pending_source_identity(&source).unwrap();
        let release = Arc::new(tokio::sync::Notify::new());
        let (attempts, observed) = tokio::sync::mpsc::unbounded_channel();
        manager
            .add_pending_with(id.clone(), name, kind, None, source, None, {
                let release = release.clone();
                move |_, source, _| {
                    let release = release.clone();
                    let attempts = attempts.clone();
                    async move {
                        attempts.send(source).unwrap();
                        release.notified().await;
                        Err("metadata unavailable".into())
                    }
                }
            })
            .await
            .unwrap();
        (id, release, observed)
    }

    async fn wait_for_metadata_retry(manager: &TorrentTaskManager, id: &str) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if matches!(
                    manager.get(id).await.unwrap().status,
                    TorrentTaskStatus::WaitingForRetry { .. }
                ) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("worker must publish retry state");
    }

    #[tokio::test]
    async fn active_manual_peer_save_precedes_retry_and_timer_reads_latest_source() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let (id, release, mut attempts) = controlled_pending_magnet(&manager).await;
        attempts.recv().await.unwrap();
        let store = manager.pending_store.as_ref().unwrap();
        let disk = store.hold_write_lock().await;
        let first = manager.add_manual_peer(&id, "127.0.0.1:6881");
        tokio::pin!(first);
        assert!(futures_util::poll!(&mut first).is_pending());
        release.notify_one();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(
            manager.tasks.try_lock().is_ok(),
            "retry must wait outside the registry"
        );
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::ResolvingMetadata
        );
        drop(disk);
        first.await.unwrap();
        wait_for_metadata_retry(&manager, &id).await;
        let saved = store.load().await.unwrap();
        assert_eq!(manual_peers_in(&saved[&id].source), vec!["127.0.0.1:6881"]);
        assert!(matches!(
            saved[&id].state,
            SavedPendingTaskStatus::WaitingForRetry { .. }
        ));

        let disk = store.hold_write_lock().await;
        let second = manager.add_manual_peer(&id, "127.0.0.1:6882");
        tokio::pin!(second);
        assert!(futures_util::poll!(&mut second).is_pending());
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(15)).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        tokio::time::resume();
        assert!(
            manager.tasks.try_lock().is_ok(),
            "expired retry must wait outside the registry"
        );
        assert!(attempts.try_recv().is_err());
        drop(disk);
        second.await.unwrap();
        let source = tokio::time::timeout(std::time::Duration::from_secs(2), attempts.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            manual_peers_in(&source),
            vec!["127.0.0.1:6881", "127.0.0.1:6882"]
        );
        let saved = store.load().await.unwrap();
        assert_eq!(saved[&id].source, source);
        assert_eq!(saved[&id].state, SavedPendingTaskStatus::ResolvingMetadata);
        manager.stop(&id).await.unwrap();
    }

    #[tokio::test]
    async fn active_manual_peer_stop_waits_for_save_and_preserves_source() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let (id, _release, mut attempts) = controlled_pending_magnet(&manager).await;
        attempts.recv().await.unwrap();
        let store = manager.pending_store.as_ref().unwrap();
        let disk = store.hold_write_lock().await;
        let save = manager.add_manual_peer(&id, "127.0.0.1:6881");
        let stop = manager.stop(&id);
        tokio::pin!(save, stop);
        assert!(futures_util::poll!(&mut save).is_pending());
        assert!(futures_util::poll!(&mut stop).is_pending());
        assert!(manager.tasks.try_lock().is_ok());
        drop(disk);
        save.await.unwrap();
        stop.await.unwrap();
        let saved = store.load().await.unwrap();
        assert_eq!(saved[&id].state, SavedPendingTaskStatus::Stopped);
        assert_eq!(manual_peers_in(&saved[&id].source), vec!["127.0.0.1:6881"]);
        let snapshot = manager.get(&id).await.unwrap();
        assert_eq!(snapshot.status, TorrentTaskStatus::Stopped);
        assert_eq!(
            snapshot.stop_reason,
            Some(TorrentTaskStopReason::UserStopped)
        );
    }

    #[tokio::test]
    async fn active_manual_peer_shutdown_drains_cancelled_save_without_starting_worker() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let (id, _release, mut attempts) = controlled_pending_magnet(&manager).await;
        // Do not yield between registration and save admission: the first worker
        // must wait for the source before it is allowed to start an attempt.
        let store = manager.pending_store.as_ref().unwrap();
        let disk = store.hold_write_lock().await;
        let mut save = Box::pin(manager.add_manual_peer(&id, "127.0.0.1:6881"));
        assert!(futures_util::poll!(&mut save).is_pending());
        drop(save);
        let shutdown = manager.stop_all_for_service_shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(manager.tasks.try_lock().is_ok());
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        assert!(attempts.try_recv().is_err());
        drop(disk);
        assert!(shutdown.await.is_empty());
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), attempts.recv())
                .await
                .unwrap()
                .is_none()
        );
        let saved = store.load().await.unwrap();
        assert_eq!(manual_peers_in(&saved[&id].source), vec!["127.0.0.1:6881"]);
        // Shutdown preserves recovery intent; publishing the source must not
        // restore ResolvingMetadata in memory after cancellation.
        assert_eq!(saved[&id].state, SavedPendingTaskStatus::ResolvingMetadata);
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
    }

    #[tokio::test]
    async fn active_manual_peer_handoff_waits_then_removes_pending_record() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = format!("magnet:?xt=urn:btih:{}", "ae".repeat(20));
        let (id, name, kind) = pending_source_identity(&source).unwrap();
        let ready = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let (finished, mut completion) = tokio::sync::mpsc::unbounded_channel();
        manager
            .add_pending_with(id.clone(), name, kind, None, source, None, {
                let id = id.clone();
                let ready = ready.clone();
                let release = release.clone();
                move |manager, source, shutdown| {
                    let id = id.clone();
                    let ready = ready.clone();
                    let release = release.clone();
                    let finished = finished.clone();
                    async move {
                        ready.notify_one();
                        release.notified().await;
                        manager
                            .start_shared(
                                id.clone(),
                                Arc::new(Mutex::new(SharedDownloadState::from_file_manager(
                                    file_manager(&id),
                                ))),
                                shutdown,
                                TorrentTaskSourceType::Magnet,
                                Some(source),
                                None,
                                None,
                                |_, shutdown| async move {
                                    let _ = shutdown.subscribe().wait_for(|stop| *stop).await;
                                    Ok(())
                                },
                            )
                            .await?;
                        finished.send(()).unwrap();
                        Ok(id)
                    }
                }
            })
            .await
            .unwrap();
        ready.notified().await;
        let store = manager.pending_store.as_ref().unwrap();
        let disk = store.hold_write_lock().await;
        let save = manager.add_manual_peer(&id, "127.0.0.1:6881");
        tokio::pin!(save);
        assert!(futures_util::poll!(&mut save).is_pending());
        release.notify_one();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(manager.tasks.try_lock().is_ok());
        assert!(completion.try_recv().is_err());
        drop(disk);
        save.await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), completion.recv())
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while store.load().await.unwrap().contains_key(&id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::Running
        );
        manager.stop(&id).await.unwrap();
    }

    #[tokio::test]
    async fn active_manual_peer_failed_save_does_not_poison_retry_source() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let (id, release, mut attempts) = controlled_pending_magnet(&manager).await;
        let original = attempts.recv().await.unwrap();
        let store = manager.pending_store.as_ref().unwrap();
        let path = directory.path().join(".rbittorrent/pending-tasks.json");
        let bytes = tokio::fs::read(&path).await.unwrap();
        let disk = store.hold_write_lock().await;
        let save = manager.add_manual_peer(&id, "127.0.0.1:6881");
        tokio::pin!(save);
        assert!(futures_util::poll!(&mut save).is_pending());
        tokio::fs::write(&path, b"invalid json").await.unwrap();
        drop(disk);
        assert_eq!(save.await, Err(TorrentTaskPeerError::PersistenceFailed));
        {
            let entries = manager.tasks.lock().await;
            assert_eq!(entries[&id].source.as_deref(), Some(original.as_str()));
            assert!(entries[&id].peer_diagnostics.snapshot().is_empty());
            assert!(entries[&id].pending_source_write.is_none());
        }
        tokio::fs::write(&path, bytes).await.unwrap();
        release.notify_one();
        wait_for_metadata_retry(&manager, &id).await;
        assert_eq!(store.load().await.unwrap()[&id].source, original);
        manager.stop(&id).await.unwrap();
    }

    #[tokio::test]
    async fn active_manual_peer_old_retry_cannot_overwrite_new_generation() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let (id, release, mut attempts) = controlled_pending_magnet(&manager).await;
        attempts.recv().await.unwrap();
        let store = manager.pending_store.as_ref().unwrap();
        let mut newer = store.load().await.unwrap().remove(&id).unwrap();
        newer.source.push_str("&x.pe=127.0.0.1:6881");
        newer.created_at += 1;
        store.upsert(newer.clone()).await.unwrap();
        let old_generation = {
            let mut entries = manager.tasks.lock().await;
            let entry = entries.get_mut(&id).unwrap();
            let old = entry.shutdown.clone();
            let (sender, receiver) = watch::channel(false);
            entry.shutdown = sender;
            entry._shutdown_receiver = receiver;
            entry.source = Some(newer.source.clone());
            // The new generation has the same active status; only channel
            // identity distinguishes the stale failure from a current one.
            assert_eq!(entry.status, TorrentTaskStatus::ResolvingMetadata);
            old
        };
        release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while old_generation.receiver_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(store.load().await.unwrap()[&id], newer);
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::ResolvingMetadata
        );
        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
    }

    fn manual_peers_in(source: &str) -> Vec<String> {
        Url::parse(source)
            .unwrap()
            .query_pairs()
            .filter(|(key, _)| key == "x.pe")
            .map(|(_, value)| value.into_owned())
            .collect()
    }

    #[tokio::test]
    async fn terminal_manual_peer_concurrent_saves_merge_without_blocking_reads() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        manager
            .restore_checkpoint_stopped("other".into(), file_manager("other"), None)
            .await
            .unwrap();
        let disk = manager
            .pending_store
            .as_ref()
            .unwrap()
            .hold_write_lock()
            .await;
        let first = manager.add_manual_peer(&id, "127.0.0.1:6881");
        let second = manager.add_manual_peer(&id, "127.0.0.1:6882");
        tokio::pin!(first, second);
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        assert!(manager.tasks.try_lock().is_ok());
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), manager.list())
                .await
                .unwrap()
                .len(),
            2
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), manager.get("other"))
                .await
                .unwrap()
                .is_some()
        );
        drop(disk);
        first.await.unwrap();
        second.await.unwrap();
        let tasks = manager
            .pending_store
            .as_ref()
            .unwrap()
            .load()
            .await
            .unwrap();
        assert_eq!(
            manual_peers_in(&tasks[&id].source),
            vec!["127.0.0.1:6881", "127.0.0.1:6882"]
        );
        assert_eq!(
            manager.tasks.lock().await[&id].source.as_ref(),
            Some(&tasks[&id].source)
        );
    }

    #[tokio::test]
    async fn terminal_manual_peer_cancelled_caller_is_drained_by_shutdown() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        let disk = manager
            .pending_store
            .as_ref()
            .unwrap()
            .hold_write_lock()
            .await;
        let mut save = Box::pin(manager.add_manual_peer(&id, "127.0.0.1:6881"));
        assert!(futures_util::poll!(&mut save).is_pending());
        drop(save);
        let shutdown = manager.stop_all_for_service_shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        assert!(manager.tasks.try_lock().is_ok());
        assert!(manager.shutting_down.load(Ordering::Acquire));
        drop(disk);
        assert!(shutdown.await.is_empty());
        let saved = manager
            .pending_store
            .as_ref()
            .unwrap()
            .load()
            .await
            .unwrap();
        assert_eq!(manual_peers_in(&saved[&id].source), vec!["127.0.0.1:6881"]);
        let entries = manager.tasks.lock().await;
        assert_eq!(entries[&id].source.as_ref(), Some(&saved[&id].source));
        assert_eq!(entries[&id].status, TorrentTaskStatus::Stopped);
        assert!(entries[&id].pending_source_write.is_none());
        drop(entries);
        assert_eq!(
            manager.add_manual_peer(&id, "127.0.0.1:6882").await,
            Err(TorrentTaskPeerError::NotRunning)
        );
    }

    #[tokio::test]
    async fn terminal_manual_peer_failed_save_keeps_memory_and_releases_waiters() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        let before = manager.tasks.lock().await[&id].source.clone();
        let store = manager.pending_store.as_ref().unwrap();
        let disk = store.hold_write_lock().await;
        let save = manager.add_manual_peer(&id, "127.0.0.1:6881");
        tokio::pin!(save);
        assert!(futures_util::poll!(&mut save).is_pending());
        tokio::fs::write(
            directory.path().join(".rbittorrent/pending-tasks.json"),
            b"invalid json",
        )
        .await
        .unwrap();
        drop(disk);
        assert_eq!(save.await, Err(TorrentTaskPeerError::PersistenceFailed));
        let entries =
            TorrentTaskManager::lock_after_pending_source_write(&manager.tasks, &id).await;
        assert_eq!(entries[&id].source, before);
        assert!(entries[&id].peer_diagnostics.snapshot().is_empty());
        assert!(entries[&id].pending_source_write.is_none());
    }

    #[tokio::test]
    async fn terminal_manual_peer_remove_waits_and_does_not_resurrect_source() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        let disk = manager
            .pending_store
            .as_ref()
            .unwrap()
            .hold_write_lock()
            .await;
        let save = manager.add_manual_peer(&id, "127.0.0.1:6881");
        let remove = manager.remove(&id);
        tokio::pin!(save, remove);
        assert!(futures_util::poll!(&mut save).is_pending());
        assert!(futures_util::poll!(&mut remove).is_pending());
        assert!(manager.tasks.try_lock().is_ok());
        drop(disk);
        save.await.unwrap();
        remove.await.unwrap();
        assert!(manager.get(&id).await.is_none());
        assert!(
            manager
                .pending_store
                .as_ref()
                .unwrap()
                .load()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn terminal_manual_peer_restart_waits_and_uses_persisted_source() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        let disk = manager
            .pending_store
            .as_ref()
            .unwrap()
            .hold_write_lock()
            .await;
        let save = manager.add_manual_peer(&id, "127.0.0.1:1");
        let restart = manager.restart(&id, directory.path().to_path_buf());
        tokio::pin!(save, restart);
        assert!(futures_util::poll!(&mut save).is_pending());
        assert!(futures_util::poll!(&mut restart).is_pending());
        assert!(manager.tasks.try_lock().is_ok());
        drop(disk);
        save.await.unwrap();
        restart.await.unwrap();
        let source = manager.tasks.lock().await[&id].source.clone().unwrap();
        assert_eq!(manual_peers_in(&source), vec!["127.0.0.1:1"]);
        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
    }

    #[tokio::test]
    async fn pending_source_wait_preserves_newer_notification_and_handles_closed_sender() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let id = terminal_magnet_fixture(&manager).await;
        let (old_sender, old) = watch::channel(None);
        let (new_sender, new) = watch::channel(None);
        manager
            .tasks
            .lock()
            .await
            .get_mut(&id)
            .unwrap()
            .pending_source_write = Some(old);
        let waiting = TorrentTaskManager::lock_after_pending_source_write(&manager.tasks, &id);
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        manager
            .tasks
            .lock()
            .await
            .get_mut(&id)
            .unwrap()
            .pending_source_write = Some(new.clone());
        old_sender.send_replace(Some(Ok(())));
        drop(old_sender);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        assert!(
            manager.tasks.lock().await[&id]
                .pending_source_write
                .as_ref()
                .unwrap()
                .same_channel(&new)
        );
        drop(new_sender);
        let entries = waiting.await;
        assert!(entries[&id].pending_source_write.is_none());
    }

    #[tokio::test]
    async fn pending_source_old_handoff_cannot_remove_new_generation_record() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = format!("magnet:?xt=urn:btih:{}", "ab".repeat(20));
        let (id, name, kind) = pending_source_identity(&source).unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        manager
            .add_pending_with(id.clone(), name, kind, None, source, None, {
                let id = id.clone();
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                move |_, _, _| {
                    let id = id.clone();
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    async move {
                        entered.notify_one();
                        release.notified().await;
                        Ok(id)
                    }
                }
            })
            .await
            .unwrap();
        entered.notified().await;
        let store = manager.pending_store.as_ref().unwrap();
        let mut newer = store.load().await.unwrap().remove(&id).unwrap();
        newer.source.push_str("&x.pe=127.0.0.1:6881");
        newer.created_at += 1;
        store.upsert(newer.clone()).await.unwrap();
        let old_generation = {
            let mut tasks = manager.tasks.lock().await;
            let entry = tasks.get_mut(&id).unwrap();
            let old = entry.shutdown.clone();
            let (sender, receiver) = watch::channel(false);
            entry.shutdown = sender;
            entry._shutdown_receiver = receiver;
            entry.source = Some(newer.source.clone());
            entry.status = TorrentTaskStatus::Stopped;
            old
        };
        release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while old_generation.receiver_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(store.load().await.unwrap()[&id], newer);
        assert_eq!(
            manager.tasks.lock().await[&id].source.as_ref(),
            Some(&newer.source)
        );
    }

    #[tokio::test]
    async fn pending_manual_peer_survives_restore_and_deduplicates() {
        let directory = tempfile::tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = format!("magnet:?xt=urn:btih:{}", "ab".repeat(20));
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        manager
            .pending_store
            .as_ref()
            .unwrap()
            .upsert(SavedPendingTask {
                id: id.clone(),
                name,
                source: source.clone(),
                source_type,
                is_v2: None,
                created_at: 1,
                state: SavedPendingTaskStatus::Failed {
                    error: "metadata unavailable".into(),
                },
            })
            .await
            .unwrap();
        manager.restore_pending_tasks().await.unwrap();
        manager
            .add_manual_peer(&id, "peer.example:6881")
            .await
            .unwrap();
        manager
            .add_manual_peer(&id, "peer.example:6881")
            .await
            .unwrap();
        let restored = TorrentTaskManager::with_pending_task_store(directory.path());
        restored.restore_pending_tasks().await.unwrap();
        let tasks = restored.tasks.lock().await;
        let saved_source = tasks[&id].source.as_ref().unwrap();
        let magnet = Url::parse(saved_source).unwrap();
        assert_eq!(
            magnet
                .query_pairs()
                .filter(|(key, _)| key == "x.pe")
                .count(),
            1
        );
        assert!(
            magnet
                .query_pairs()
                .any(|(key, value)| key == "x.pe" && value == "peer.example:6881")
        );
        assert!(matches!(
            tasks[&id].status,
            TorrentTaskStatus::Failed { .. }
        ));
    }

    #[tokio::test]
    async fn manual_peer_closed_queue_is_exposed_in_task_diagnostics() {
        let manager = TorrentTaskManager::new();
        let id = "manual-diagnostics".to_owned();
        let (blocker, pending) = tokio::sync::oneshot::channel::<()>();
        manager
            .start(id.clone(), file_manager(&id), move |_, _| async move {
                let _ = pending.await;
                Ok(())
            })
            .await
            .unwrap();

        manager
            .add_manual_peer(&id, "127.0.0.1:6881")
            .await
            .unwrap_err();

        let snapshot = manager.get(&id).await.unwrap();
        assert_eq!(snapshot.peer_diagnostics.len(), 2);
        let diagnostic = &snapshot.peer_diagnostics[0];
        assert_eq!(diagnostic.source, TorrentPeerDiagnosticSource::Manual);
        assert_eq!(diagnostic.status, TorrentPeerDiagnosticStatus::Queued);
        assert_eq!(diagnostic.endpoint, "127.0.0.1:6881");
        assert_eq!(diagnostic.message, "manual peer queued for connection");
        let diagnostic = &snapshot.peer_diagnostics[1];
        assert_eq!(diagnostic.source, TorrentPeerDiagnosticSource::Manual);
        assert_eq!(diagnostic.status, TorrentPeerDiagnosticStatus::Rejected);
        assert_eq!(diagnostic.endpoint, "127.0.0.1:6881");
        assert_eq!(diagnostic.message, "manual peer queue is closed");
        drop(blocker);
    }

    #[tokio::test]
    async fn discovery_policy_snapshot_preserves_public_private_and_pending_identity_rules() {
        let root = tempfile::tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(root.path());
        let public_v1 = "a".repeat(40);
        manager
            .restore_stopped(public_v1.clone(), file_manager(&public_v1), "source".into())
            .await
            .unwrap();
        let public_hybrid = format!("{}-{}", "b".repeat(40), "c".repeat(64));
        let mut public_file = file_manager(&public_hybrid);
        public_file.total_size = 9;
        manager
            .restore_stopped(public_hybrid, public_file, "source".into())
            .await
            .unwrap();
        let private_hybrid = format!("{}-{}", "d".repeat(40), "e".repeat(64));
        let mut private_file = file_manager(&private_hybrid);
        private_file.metainfo.private = true;
        manager
            .restore_stopped(private_hybrid, private_file, "source".into())
            .await
            .unwrap();
        let mut private_v2 = v2_file_manager(root.path().into());
        private_v2.metainfo.private = true;
        private_v2.id = "f".repeat(64);
        manager
            .restore_v2_stopped("f".repeat(64), private_v2, "source".into())
            .await
            .unwrap();
        let mut public_v2 = v2_file_manager(root.path().into());
        public_v2.id = "1".repeat(64);
        manager
            .restore_v2_stopped("1".repeat(64), public_v2, "source".into())
            .await
            .unwrap();
        let pending_id = terminal_magnet_fixture(&manager).await;
        manager
            .set_public_trackers(vec!["https://tracker.example/announce".into()])
            .await;

        let snapshot = manager.discovery_policy().snapshot().await;
        assert_eq!(
            snapshot.public_hashes,
            HashMap::from([(public_v1, 1), ("b".repeat(40), 9)])
        );
        assert_eq!(
            snapshot.private_hashes,
            std::collections::HashSet::from(["d".repeat(40), "e".repeat(40), "f".repeat(40),])
        );
        assert!(!snapshot.public_hashes.contains_key(&pending_id));
        assert_eq!(
            snapshot.public_trackers,
            vec!["https://tracker.example/announce"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_policy_snapshot_never_samples_transfer_rates_or_tracker_telemetry() {
        let manager = TorrentTaskManager::new();
        let id = "a".repeat(40);
        manager
            .restore_stopped(id.clone(), file_manager(&id), "source".into())
            .await
            .unwrap();
        let shared = manager.shared_state(&id).await.unwrap();
        let mut reference = SharedDownloadState::new(file_manager("reference").file().clone());
        // Fallback cumulative sampling is intentionally deferred until the UI
        // asks. A policy read must not attribute this delta to an earlier second.
        shared.lock().await.file_manager.downloaded = 150;
        reference.file_manager.downloaded = 150;
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let telemetry_guard = manager.tracker_telemetry.write().await;
        let snapshot = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            manager.discovery_policy().snapshot(),
        )
        .await
        .expect("policy must not acquire tracker telemetry");
        assert_eq!(snapshot.public_hashes.get(&id), Some(&1));
        drop(telemetry_guard);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        assert_eq!(
            shared.lock().await.sample_transfer_rates(),
            reference.sample_transfer_rates()
        );
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        assert_eq!(
            shared.lock().await.sample_transfer_rates(),
            reference.sample_transfer_rates()
        );
    }

    #[tokio::test]
    async fn discovery_policy_waits_for_task_state_without_holding_the_registry() {
        let manager = TorrentTaskManager::new();
        let id = "a".repeat(40);
        manager
            .restore_stopped(id.clone(), file_manager(&id), "source".into())
            .await
            .unwrap();
        let shared = manager.shared_state(&id).await.unwrap();
        let guard = shared.lock().await;
        let policy = manager.discovery_policy();
        let mut snapshot = Box::pin(policy.snapshot());
        assert!(futures_util::poll!(snapshot.as_mut()).is_pending());
        assert!(manager.tasks.try_lock().is_ok());
        drop(guard);
        assert_eq!(snapshot.await.public_hashes.get(&id), Some(&1));
    }

    #[tokio::test]
    async fn manager_reuses_one_peer_listener_for_all_torrents() {
        let manager = TorrentTaskManager::new();

        let first = manager.peer_listener().await.unwrap();
        let second = manager.peer_listener().await.unwrap();

        assert_eq!(first.local_addr().unwrap(), second.local_addr().unwrap());
        assert_eq!(
            manager
                .network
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
        manager.network.lsd_service.lock().await[0] = Some(service.downgrade());

        let first = manager.lsd_service(&listener).await.unwrap();
        let second = manager.lsd_service(&listener).await.unwrap();
        let _route = first.register([4; 20], 1).await.unwrap();

        assert_eq!(first.listener_port(), listener.local_addr().unwrap().port());
        assert_eq!(second.active_info_hashes().await, vec![[4; 20]]);
        assert_eq!(
            second.register([4; 20], 1).await.unwrap_err(),
            "LSD route is already registered"
        );
        let observer = manager
            .acquire_lsd("0.0.0.0:0".parse().unwrap())
            .await
            .unwrap();
        assert_eq!(observer.listener_port(), first.listener_port());
        assert_eq!(observer.active_info_hashes().await, vec![[4; 20]]);
        drop(observer);
        assert_eq!(first.active_info_hashes().await, vec![[4; 20]]);
        let weak = first.downgrade();
        drop(first);
        drop(second);
        drop(service);
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn download_uses_the_collectors_lazy_dht_pool() {
        let manager = TorrentTaskManager::new();
        let pool = crate::dht::shared::SharedDhtPool::new("127.0.0.1:0".parse().unwrap(), vec![]);
        manager.configure_shared_dht(pool.clone()).await;
        let collector = pool.acquire().await.unwrap();
        let download = manager.download_dht().await.unwrap().unwrap();
        assert_eq!(collector.local_node_id(), download.local_node_id());
        drop(collector);
        assert!(download.routing_health_at(1).await.is_ok());
        let address = download.local_address();
        drop(download);
        pool.wait_if_idle().await;
        let _socket = tokio::net::UdpSocket::bind(address).await.unwrap();
    }

    #[tokio::test]
    async fn lazy_pool_peer_listener_retries_fixed_tcp_port_after_conflict() {
        let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let std::net::SocketAddr::V4(address) = occupied.local_addr().unwrap() else {
            unreachable!()
        };
        let pool = crate::dht::shared::SharedDhtPool::new(address, vec![]);
        let manager = TorrentTaskManager::new();
        manager.configure_shared_dht(pool.clone()).await;
        assert!(
            manager
                .peer_listener()
                .await
                .err()
                .unwrap()
                .contains("failed to bind")
        );
        assert!(manager.network.peer_listener.lock().await.is_none());
        assert!(manager.network.utp_service.lock().await.is_none());
        assert!(manager.network.peer_dht_lease.lock().await.is_none());
        tokio::time::timeout(std::time::Duration::from_secs(2), pool.wait_if_idle())
            .await
            .unwrap();
        // Failed initialization released the DHT socket and did not choose 6882.
        drop(tokio::net::UdpSocket::bind(address).await.unwrap());
        drop(occupied);
        let listener = manager.peer_listener().await.unwrap();
        assert_eq!(
            listener.local_addr().unwrap(),
            std::net::SocketAddr::V4(address)
        );
        let dht = pool.acquire().await.unwrap();
        dht.ping(address).await.unwrap();
        drop(dht);
        drop(listener);
        drop(manager);
        pool.wait_if_idle().await;
    }

    #[tokio::test]
    async fn lazy_pool_peer_listener_shares_port_and_retains_lease() {
        let manager = TorrentTaskManager::new();
        let pool = crate::dht::shared::SharedDhtPool::new("127.0.0.1:0".parse().unwrap(), vec![]);
        manager.configure_shared_dht(pool.clone()).await;
        let collector = pool.acquire().await.unwrap();
        let address = collector.local_address();
        let node_id = collector.local_node_id();
        let (first, second) = tokio::join!(manager.peer_listener(), manager.peer_listener());
        let listener = first.unwrap();
        assert_eq!(
            listener.local_addr().unwrap(),
            std::net::SocketAddr::V4(address)
        );
        assert_eq!(
            second.unwrap().local_addr().unwrap(),
            listener.local_addr().unwrap()
        );
        let service = manager.utp_service(&listener).await.unwrap();
        assert_eq!(
            service.local_addr().unwrap(),
            listener.local_addr().unwrap()
        );
        drop(collector);
        let restarted_collector = pool.acquire().await.unwrap();
        assert_eq!(restarted_collector.local_node_id(), node_id);
        restarted_collector.ping(address).await.unwrap();
        drop(restarted_collector);
        drop(service);
        drop(listener);
        drop(manager);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            pool.wait_if_idle().await;
            loop {
                if let Ok(socket) = tokio::net::UdpSocket::bind(address).await {
                    drop(socket);
                    break;
                }
                tokio::task::yield_now().await;
            }
            tokio::net::TcpListener::bind(address).await.unwrap();
        })
        .await
        .unwrap();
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
                .network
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
    async fn manager_dht_and_utp_share_udp_port() {
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = socket.local_addr().unwrap();
        let (runtime, runtime_task) = crate::dht::runtime::spawn_dht_runtime(
            socket,
            [7; 20],
            vec![],
            std::time::Duration::from_secs(1),
        );
        let manager = TorrentTaskManager::with_dht_runtime(runtime.clone());
        let peer_listener = manager.peer_listener().await.unwrap();
        let mut routed = peer_listener.register([0x44; 20], 1).await.unwrap();
        let utp_service = manager.utp_service(&peer_listener).await.unwrap();
        assert_eq!(
            utp_service.local_addr().unwrap().port(),
            peer_listener.local_addr().unwrap().port()
        );
        assert_eq!(utp_service.local_addr().unwrap(), address);
        assert_eq!(peer_listener.local_addr().unwrap(), address);
        let remote_dht = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (remote_runtime, remote_task) = crate::dht::runtime::spawn_dht_runtime(
            remote_dht,
            [8; 20],
            vec![],
            std::time::Duration::from_secs(1),
        );
        let ping_runtime = remote_runtime.clone();
        let ping = tokio::spawn(async move {
            for _ in 0..8 {
                ping_runtime
                    .ping(address.to_string().parse().unwrap())
                    .await
                    .unwrap();
            }
        });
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

        ping.await.unwrap();
        runtime.shutdown().await;
        runtime_task.await.unwrap();
        // DHT stopping must not stop the shared uTP receive owner.
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        stream.write_all(b"still alive").await.unwrap();
        let mut inbound = inbound;
        let mut payload = [0; 11];
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            inbound.stream.read_exact(&mut payload),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&payload, b"still alive");
        remote_runtime.shutdown().await;
        remote_task.await.unwrap();
        drop(inbound);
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
    async fn manager_dht_and_utp_share_ipv6_udp_port() {
        let peer_listener = crate::peer::session::SharedPeerListener::bind(
            std::net::Ipv6Addr::LOCALHOST.into(),
            &[0],
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let socket6 = tokio::net::UdpSocket::bind(peer_listener.local_addr().unwrap())
            .await
            .unwrap();
        let (runtime, task) = crate::dht::runtime::spawn_dht_runtime_with_ipv6(
            socket,
            socket6,
            [7; 20],
            vec![],
            std::time::Duration::from_secs(1),
        );
        let manager = TorrentTaskManager::with_peer_listener(peer_listener.clone())
            .using_dht_runtime(runtime.clone());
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

        runtime
            .ping6(runtime.local_address6().unwrap())
            .await
            .unwrap();
        runtime.shutdown().await;
        task.await.unwrap();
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

        let (active_sessions, active_session_count) = watch::channel(0_usize);
        manager
            .shared_state("sample")
            .await
            .unwrap()
            .lock()
            .await
            .configure_active_sessions(active_session_count);
        active_sessions.send_replace(3);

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
        assert_eq!(snapshot.connected_peers, 3);
        assert_eq!(snapshot.piece_size, 1);
        assert_eq!(snapshot.file_count, 1);
        assert!(!snapshot.private);
        assert_eq!(snapshot.protocol, "v1");
    }

    #[tokio::test]
    async fn stopped_task_does_not_display_residual_smoothed_rates() {
        let manager = TorrentTaskManager::new();
        let mut file = file_manager("stopped-rates").file().clone();
        file.download_speed = 11;
        file.upload_speed = 3;
        file.downloaded = 40;
        file.uploaded = 7;
        manager
            .restore_stopped(
                "stopped-rates".into(),
                FileManager::new(file),
                "source".into(),
            )
            .await
            .unwrap();
        let snapshot = manager.get("stopped-rates").await.unwrap();
        assert_eq!(
            (
                snapshot.download_bytes_per_second,
                snapshot.upload_bytes_per_second
            ),
            (0, 0)
        );
        assert_eq!(
            (snapshot.downloaded_bytes, snapshot.uploaded_bytes),
            (40, 7)
        );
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
    async fn remove_with_files_v2_deletes_payload_and_partial_cache_only() {
        let root = tempdir().unwrap();
        let manager = TorrentTaskManager::new();
        let file = v2_file_manager(root.path().to_path_buf());
        let id = file.file().id.clone();
        let payload = root.path().join("payload.bin");
        tokio::fs::write(&payload, b"x").await.unwrap();
        use sha2::{Digest as _, Sha256};
        let cache = root
            .path()
            .join(".rbittorrent/partial-pieces")
            .join(hex::encode(Sha256::digest(id.as_bytes())));
        tokio::fs::create_dir_all(&cache).await.unwrap();
        tokio::fs::write(cache.join("0.json"), b"cached")
            .await
            .unwrap();
        tokio::fs::write(cache.join("keep.txt"), b"unrelated")
            .await
            .unwrap();
        manager
            .restore_v2_stopped(id.clone(), file, "source".into())
            .await
            .unwrap();
        manager.remove_with_files(&id, true).await.unwrap();
        assert!(!payload.exists());
        assert!(!cache.join("0.json").exists());
        assert!(cache.join("keep.txt").exists());
    }

    #[tokio::test]
    async fn remove_with_files_keeps_record_on_failure_and_rejects_active_tasks() {
        let root = tempdir().unwrap();
        let manager = TorrentTaskManager::new();
        let mut file = file_manager("delete").file().clone();
        file.dir_path = Some(root.path().to_string_lossy().into_owned());
        let target = root.path().join("delete.bin");
        tokio::fs::create_dir(&target).await.unwrap();
        manager
            .restore_stopped("delete".into(), FileManager::new(file), "source".into())
            .await
            .unwrap();
        assert!(matches!(
            manager.remove_with_files("delete", true).await,
            Err(TorrentTaskRemoveError::PayloadDeletionFailed(_))
        ));
        assert!(manager.get("delete").await.is_some());
        tokio::fs::remove_dir(&target).await.unwrap();
        tokio::fs::write(&target, b"x").await.unwrap();
        manager.remove_with_files("delete", true).await.unwrap();
        assert!(!target.exists());
        assert!(manager.get("delete").await.is_none());
        manager
            .start(
                "active-delete".into(),
                file_manager("active-delete"),
                |_, _| async { std::future::pending::<Result<(), String>>().await },
            )
            .await
            .unwrap();
        assert_eq!(
            manager.remove_with_files("active-delete", true).await,
            Err(TorrentTaskRemoveError::Active)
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
    async fn restart_interrupted_selects_all_tasks_except_user_stopped() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();
        for id in ["user", "shutdown", "unknown"] {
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
            tasks.get_mut("user").unwrap().stop_reason = Some(TorrentTaskStopReason::UserStopped);
            tasks.get_mut("shutdown").unwrap().stop_reason =
                Some(TorrentTaskStopReason::ServiceShutdown);
        }

        let errors = manager
            .restart_interrupted(directory.path().to_path_buf())
            .await;

        assert_eq!(
            errors.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
            vec!["shutdown", "unknown"]
        );
        assert_eq!(
            manager.get("user").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        assert!(matches!(
            manager.get("unknown").await.unwrap().status,
            TorrentTaskStatus::Failed { .. }
        ));
    }

    #[tokio::test]
    async fn cold_start_restarts_a_pending_task_interrupted_by_service_shutdown() {
        let directory = tempdir().unwrap();
        let source = "/missing/interrupted.torrent".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        let first = TorrentTaskManager::with_pending_task_store(directory.path());
        first
            .add_pending_with(
                id.clone(),
                name,
                source_type,
                None,
                source,
                None,
                |_, _, _| async { std::future::pending().await },
            )
            .await
            .unwrap();
        assert!(first.stop_all_for_service_shutdown().await.is_empty());
        assert_eq!(
            first.stop_reason(&id).await,
            Some(TorrentTaskStopReason::ServiceShutdown)
        );
        drop(first);

        let restarted = TorrentTaskManager::with_pending_task_store(directory.path());
        assert_eq!(restarted.restore_pending_tasks().await.unwrap(), 1);
        assert!(
            restarted
                .restart_interrupted(directory.path().to_path_buf())
                .await
                .is_empty()
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if matches!(
                    restarted.get(&id).await.map(|snapshot| snapshot.status),
                    Some(TorrentTaskStatus::Failed { .. })
                ) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(restarted.stop_reason(&id).await, None);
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
    async fn manager_checkpoints_v2_state_before_stop_completes() {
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
                    Ok(())
                }
            })
            .await
            .unwrap();

        updated.notified().await;
        manager.stop(&id).await.unwrap();
        wait_for_status(&manager, &id, TorrentTaskStatus::Stopped).await;
        let state: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(state_path).await.unwrap()).unwrap();
        assert_eq!(state["downloaded"], 7);
        assert_eq!(state["uploaded"], 3);
    }

    #[tokio::test]
    async fn cancelled_v2_stop_cannot_remove_before_resource_checkpoint_finishes() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();
        let mut file_manager = v2_file_manager(directory.path().to_path_buf());
        let id = file_manager.file().id.clone();
        let state_directory = directory.path().join("state");
        file_manager
            .enable_persistence(&state_directory)
            .await
            .unwrap();
        file_manager.persist_state().await.unwrap();
        let state_path = state_directory.join(format!("{id}.v2.json"));
        let checkpoint_guard = crate::file_manager::lock_v2_task_state_writes_for_test(&state_path)
            .await
            .unwrap();
        let (updated, state_updated) = tokio::sync::oneshot::channel();
        let (cancelled, cancellation_observed) = tokio::sync::oneshot::channel();
        manager
            .start_v2(
                id.clone(),
                file_manager,
                move |shared, shutdown| async move {
                    {
                        let mut state = shared.lock().await;
                        state.file_manager.downloaded = 1;
                        state.file_manager.uploaded = 3;
                        state.file_manager.left = 0;
                        state.file_manager.finished_pieces = vec![true];
                        state.file_manager.verified_pieces = vec![true];
                    }
                    updated.send(()).unwrap();
                    let mut shutdown = shutdown.subscribe();
                    shutdown
                        .wait_for(|stop| *stop)
                        .await
                        .map_err(|error| error.to_string())?;
                    cancelled.send(()).unwrap();
                    Ok(())
                },
            )
            .await
            .unwrap();
        state_updated.await.unwrap();
        let mut caller = Box::pin(manager.stop(&id));
        assert!(futures_util::poll!(&mut caller).is_pending());
        drop(caller);
        tokio::time::timeout(std::time::Duration::from_secs(1), cancellation_observed)
            .await
            .expect("accepted Stop must notify the runner after its caller is cancelled")
            .unwrap();
        // Give the owned checkpoint worker a turn. Its lifecycle must stay
        // pending behind the held state-file lock, with no shared-state guard.
        tokio::task::yield_now().await;
        let checkpoint = {
            let entries = manager.tasks.lock().await;
            assert_eq!(entries[&id].status, TorrentTaskStatus::Stopping);
            entries[&id].stop_checkpoint.clone().unwrap()
        };
        assert!(checkpoint.borrow().is_none());
        let shared = manager.v2_shared_state(&id).await.unwrap();
        assert!(shared.try_lock().is_ok());
        let mut terminal = Box::pin(manager.wait_for_terminal(&id));
        assert!(futures_util::poll!(&mut terminal).is_pending());
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), manager.remove(&id))
                .await
                .expect("Remove must reject the stopping task without waiting for disk")
                .unwrap_err(),
            TorrentTaskRemoveError::Active
        );
        let old: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&state_path).await.unwrap()).unwrap();
        assert_eq!(old["downloaded"], 0);
        assert_eq!(old["verified_pieces"], serde_json::json!([false]));

        drop(checkpoint_guard);
        TorrentTaskManager::wait_for_stop_checkpoint(checkpoint)
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut terminal)
            .await
            .expect("terminal state must follow completed checkpoint persistence");
        drop(terminal);
        let saved: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&state_path).await.unwrap()).unwrap();
        assert_eq!(saved["downloaded"], 1);
        assert_eq!(saved["uploaded"], 3);
        assert_eq!(saved["verified_pieces"], serde_json::json!([true]));
        assert_eq!(saved["finished_pieces"], serde_json::json!([true]));
        manager.remove(&id).await.unwrap();
        assert!(manager.get(&id).await.is_none());
        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
        manager.wait_for_all_terminal().await;
        // Manager Remove does not delete checkpoint files. Simulate the storage
        // owner's later explicit deletion only after the lifecycle was drained.
        tokio::fs::remove_file(&state_path).await.unwrap();
        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
        manager.wait_for_all_terminal().await;
        assert!(!tokio::fs::try_exists(&state_path).await.unwrap());
    }

    #[tokio::test]
    async fn cancelled_v1_stop_cannot_remove_before_checkpoint_finishes() {
        let manager = TorrentTaskManager::new();
        let directory = tempdir().unwrap();
        let id = "checkpoint";
        let data_path = directory.path().join("state/files.json");
        let sidecar_path = directory.path().join("checkpoint.bin.rbittorrent");
        let runtime = Arc::new(crate::file_manager::RuntimeDataManager::new(
            data_path.to_string_lossy().into_owned(),
        ));
        let mut file = file_manager(id);
        file.file_mut().dir_path = Some(directory.path().to_string_lossy().into_owned());
        runtime.save_file_state(file.file()).await.unwrap();
        let checkpoint_guard = crate::file_manager::lock_task_state_writes_for_test().await;
        let (updated, state_updated) = tokio::sync::oneshot::channel();
        let (cancelled, cancellation_observed) = tokio::sync::oneshot::channel();
        manager
            .start(id.to_owned(), file, {
                let runtime = Arc::clone(&runtime);
                move |shared, shutdown| async move {
                    {
                        let mut state = shared.lock().await;
                        let (stats, _) =
                            watch::channel(crate::tracker::request_param::TrackerTransferStats {
                                downloaded: 0,
                                uploaded: 0,
                                left: 1,
                            });
                        state.configure_service(None, Some(runtime), stats);
                        let file = state.file_manager.file_mut();
                        file.downloaded = 1;
                        file.uploaded = 3;
                        file.left = 0;
                        file.finished_pieces = vec![true];
                        file.verified_pieces = vec![true];
                    }
                    updated.send(()).unwrap();
                    let mut shutdown = shutdown.subscribe();
                    shutdown
                        .wait_for(|stop| *stop)
                        .await
                        .map_err(|error| error.to_string())?;
                    cancelled.send(()).unwrap();
                    Ok(())
                }
            })
            .await
            .unwrap();
        state_updated.await.unwrap();
        let mut caller = Box::pin(manager.stop(id));
        assert!(futures_util::poll!(&mut caller).is_pending());
        drop(caller);
        tokio::time::timeout(std::time::Duration::from_secs(1), cancellation_observed)
            .await
            .expect("accepted Stop must notify the runner after its caller is cancelled")
            .unwrap();
        // Exercise the owned Stop lifecycle while the real checkpoint write gate
        // is unavailable. Lock-layer tests separately prove resource isolation.
        tokio::task::yield_now().await;
        let checkpoint = {
            let entries = manager.tasks.lock().await;
            assert_eq!(entries[id].status, TorrentTaskStatus::Stopping);
            entries[id].stop_checkpoint.clone().unwrap()
        };
        assert!(checkpoint.borrow().is_none());
        let shared = manager.shared_state(id).await.unwrap();
        assert!(shared.try_lock().is_ok());
        let mut terminal = Box::pin(manager.wait_for_terminal(id));
        assert!(futures_util::poll!(&mut terminal).is_pending());
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), manager.remove(id))
                .await
                .expect("Remove must reject the stopping task without waiting for disk")
                .unwrap_err(),
            TorrentTaskRemoveError::Active
        );
        let old_manifest: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&data_path).await.unwrap()).unwrap();
        let old_sidecar: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&sidecar_path).await.unwrap()).unwrap();
        for old in [&old_manifest[id], &old_sidecar] {
            assert_eq!(old["downloaded"], 0);
            assert_eq!(old["verified_pieces"], serde_json::json!([false]));
        }

        drop(checkpoint_guard);
        TorrentTaskManager::wait_for_stop_checkpoint(checkpoint)
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut terminal)
            .await
            .expect("terminal state must follow both checkpoint writes");
        drop(terminal);
        let saved_manifest: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&data_path).await.unwrap()).unwrap();
        let saved_sidecar: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&sidecar_path).await.unwrap()).unwrap();
        for saved in [&saved_manifest[id], &saved_sidecar] {
            assert_eq!(saved["downloaded"], 1);
            assert_eq!(saved["uploaded"], 3);
            assert_eq!(saved["verified_pieces"], serde_json::json!([true]));
            assert_eq!(saved["finished_pieces"], serde_json::json!([true]));
        }
        assert_eq!(saved_manifest[id], saved_sidecar);
        manager.remove(id).await.unwrap();
        assert!(manager.get(id).await.is_none());
        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
        manager.wait_for_all_terminal().await;
        // Manager Remove does not own checkpoint artifact deletion. Follow its
        // drained lifecycle with the storage owner's explicit cleanup.
        tokio::fs::remove_file(&sidecar_path).await.unwrap();
        let mut storage =
            crate::file_manager::RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        storage.remove_file(id).await.unwrap();
        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
        manager.wait_for_all_terminal().await;
        storage.load_data().await.unwrap();
        assert!(!storage.files.contains_key(id));
        assert!(!tokio::fs::try_exists(&sidecar_path).await.unwrap());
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
        let listener = manager
            .network
            .peer_listener
            .lock()
            .await
            .as_ref()
            .unwrap()
            .clone();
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
        let prepared = crate::torrent_runner::prepare_v2_torrent_file(&source, directory.path())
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
        assert_eq!(
            manager.stop_reason("first").await,
            Some(TorrentTaskStopReason::UserStopped)
        );
    }

    #[tokio::test]
    async fn stopped_runner_remains_active_until_checkpoint_finishes() {
        let manager = TorrentTaskManager::new();
        let (finished, observed) = tokio::sync::oneshot::channel();
        manager
            .start(
                "task".into(),
                file_manager("task"),
                move |_, shutdown| async move {
                    let mut cancel = shutdown.subscribe();
                    cancel
                        .wait_for(|stop| *stop)
                        .await
                        .map_err(|error| error.to_string())?;
                    finished.send(()).unwrap();
                    Ok(())
                },
            )
            .await
            .unwrap();
        let shared = manager.shared_state("task").await.unwrap();
        let blocked_checkpoint = shared.lock().await;
        let checkpoint = manager
            .begin_stop("task", TorrentTaskStopReason::UserStopped)
            .await
            .unwrap()
            .unwrap();
        observed.await.unwrap();
        assert_eq!(
            manager.remove("task").await.unwrap_err(),
            TorrentTaskRemoveError::Active
        );
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(20),
                manager.wait_for_terminal("task")
            )
            .await
            .is_err()
        );
        drop(blocked_checkpoint);
        TorrentTaskManager::wait_for_stop_checkpoint(checkpoint)
            .await
            .unwrap();
        manager.wait_for_terminal("task").await;
        manager.remove("task").await.unwrap();
    }

    #[tokio::test]
    async fn stop_all_notifies_other_tasks_while_first_checkpoint_is_blocked() {
        let manager = TorrentTaskManager::new();
        let (observed, mut received) = tokio::sync::mpsc::unbounded_channel();
        for id in ["first", "second"] {
            let observed = observed.clone();
            manager
                .start(
                    id.to_owned(),
                    file_manager(id),
                    move |_, shutdown| async move {
                        let mut cancel = shutdown.subscribe();
                        cancel
                            .wait_for(|stop| *stop)
                            .await
                            .map_err(|error| error.to_string())?;
                        observed.send(id).unwrap();
                        Ok(())
                    },
                )
                .await
                .unwrap();
        }
        let shared = manager.shared_state("first").await.unwrap();
        let blocked_checkpoint = shared.lock().await;
        let stopping = tokio::spawn({
            let manager = manager.clone();
            async move { manager.stop_all_for_service_shutdown().await }
        });
        let mut observed_ids = Vec::new();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            observed_ids.push(received.recv().await.unwrap());
            observed_ids.push(received.recv().await.unwrap());
        })
        .await
        .expect("checkpoint waits must not delay cancellation of any task");
        observed_ids.sort();
        assert_eq!(observed_ids, ["first", "second"]);
        assert!(!stopping.is_finished());
        drop(blocked_checkpoint);
        assert!(stopping.await.unwrap().is_empty());
        manager.wait_for_all_terminal().await;
    }

    #[tokio::test]
    async fn cold_start_resumes_unmarked_pending_and_failed_but_preserves_user_pause() {
        let directory = tempdir().unwrap();
        let pending = PendingTaskStore::new(directory.path());
        for (id, state) in [
            ("resolving", SavedPendingTaskStatus::ResolvingMetadata),
            (
                "failed",
                SavedPendingTaskStatus::Failed {
                    error: "old failure".into(),
                },
            ),
            ("paused", SavedPendingTaskStatus::Stopped),
        ] {
            pending
                .upsert(SavedPendingTask {
                    id: id.into(),
                    name: id.into(),
                    source: format!("/missing/{id}.torrent"),
                    source_type: TorrentTaskSourceType::TorrentFile,
                    is_v2: Some(false),
                    created_at: 1,
                    state,
                })
                .await
                .unwrap();
        }
        TaskStopReasonStore::new(directory.path())
            .set("paused", TorrentTaskStopReason::UserStopped)
            .await
            .unwrap();
        let restored = TorrentTaskManager::with_pending_task_store(directory.path());
        assert_eq!(restored.restore_pending_tasks().await.unwrap(), 3);
        assert!(
            restored
                .restart_interrupted(directory.path().to_path_buf())
                .await
                .is_empty()
        );
        assert_eq!(
            restored.get("paused").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        assert_eq!(
            restored.stop_reason("paused").await,
            Some(TorrentTaskStopReason::UserStopped)
        );
        // Restart replaces the old pending timestamp; a missing source then fails normally.
        for id in ["resolving", "failed"] {
            assert!(restored.get(id).await.unwrap().started_at > 1);
        }
    }

    #[tokio::test]
    async fn running_registration_clears_old_pause_before_worker_executes() {
        let directory = tempdir().unwrap();
        let store = TaskStopReasonStore::new(directory.path());
        store
            .set("task", TorrentTaskStopReason::UserStopped)
            .await
            .unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let (observed, received) = tokio::sync::oneshot::channel();
        manager
            .start(
                "task".into(),
                file_manager("task"),
                move |_, shutdown| async move {
                    observed.send(store.get("task").await.unwrap()).unwrap();
                    let mut cancel = shutdown.subscribe();
                    cancel
                        .wait_for(|stop| *stop)
                        .await
                        .map_err(|error| error.to_string())?;
                    Ok(())
                },
            )
            .await
            .unwrap();
        assert_eq!(received.await.unwrap(), None);
        manager.stop("task").await.unwrap();
        manager.wait_for_all_terminal().await;
        assert_eq!(
            TaskStopReasonStore::new(directory.path())
                .get("task")
                .await
                .unwrap(),
            Some(TorrentTaskStopReason::UserStopped)
        );
    }

    #[tokio::test]
    async fn service_shutdown_rejects_late_download_and_pending_registration() {
        let manager = TorrentTaskManager::new();
        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
        assert_eq!(
            manager
                .start("late".into(), file_manager("late"), |_, _| async { Ok(()) })
                .await
                .unwrap_err(),
            "service is shutting down"
        );
        assert_eq!(
            manager
                .add_pending_with(
                    "late".into(),
                    "late".into(),
                    TorrentTaskSourceType::TorrentFile,
                    Some(false),
                    "/missing/late.torrent".into(),
                    None,
                    |_, _, _| async { Ok("late".into()) }
                )
                .await
                .unwrap_err(),
            "service is shutting down"
        );
        assert!(manager.list().await.is_empty());
    }

    #[tokio::test]
    async fn service_shutdown_cancels_all_tasks_even_when_reason_store_fails() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        for id in ["first", "second"] {
            manager
                .start(id.into(), file_manager(id), |_, shutdown| async move {
                    let mut cancel = shutdown.subscribe();
                    cancel
                        .wait_for(|stop| *stop)
                        .await
                        .map_err(|error| error.to_string())?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        tokio::fs::create_dir_all(directory.path().join(".rbittorrent"))
            .await
            .unwrap();
        tokio::fs::write(
            directory.path().join(".rbittorrent/task-stop-reasons.json"),
            b"invalid json",
        )
        .await
        .unwrap();
        let errors = manager.stop_all_for_service_shutdown().await;
        assert_eq!(errors.len(), 2);
        assert!(errors.iter().all(|(_, error)| matches!(
            error,
            TorrentTaskStopError::StopReasonPersistenceFailed(_)
        )));
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            manager.wait_for_all_terminal(),
        )
        .await
        .expect("failed bookkeeping must not keep network workers running");
        assert!(
            manager
                .list()
                .await
                .iter()
                .all(|task| task.status == TorrentTaskStatus::Stopped)
        );
    }

    #[tokio::test]
    async fn service_shutdown_records_a_distinct_stop_reason() {
        let manager = TorrentTaskManager::new();
        manager
            .start(
                "task".to_owned(),
                file_manager("task"),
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

        assert!(manager.stop_all_for_service_shutdown().await.is_empty());
        manager.wait_for_all_terminal().await;
        assert_eq!(
            manager.stop_reason("task").await,
            Some(TorrentTaskStopReason::ServiceShutdown)
        );
    }

    #[tokio::test]
    async fn restored_v1_and_v2_tasks_recover_persisted_stop_reasons() {
        let directory = tempdir().unwrap();
        let store = TaskStopReasonStore::new(directory.path());
        store
            .set("v1", TorrentTaskStopReason::UserStopped)
            .await
            .unwrap();
        let v2 = v2_file_manager(directory.path().to_path_buf());
        let v2_id = v2.file().id.clone();
        store
            .set(&v2_id, TorrentTaskStopReason::ServiceShutdown)
            .await
            .unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());

        manager
            .restore_stopped(
                "v1".to_owned(),
                file_manager("v1"),
                "/tmp/v1.torrent".to_owned(),
            )
            .await
            .unwrap();
        manager
            .restore_v2_stopped(v2_id.clone(), v2, "/tmp/v2.torrent".to_owned())
            .await
            .unwrap();

        assert_eq!(
            manager.stop_reason("v1").await,
            Some(TorrentTaskStopReason::UserStopped)
        );
        assert_eq!(
            manager.stop_reason(&v2_id).await,
            Some(TorrentTaskStopReason::ServiceShutdown)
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
                tracker: Arc::new(crate::tracker::tracker_manager::TrackerManager::new()),
                tracker_tiers: Vec::new(),
                started_trackers: std::collections::HashSet::new(),
                selected_tracker: None,
                tracker_source_ips: Vec::new(),
                bootstrap_response: None,
                magnet_tracker_lifecycle: false,
                public_tracker_discovery: false,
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
                manual_peer_batches: None,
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
    async fn rejected_prepared_handoff_stops_its_registered_tracker_session() {
        let manager = TorrentTaskManager::new();
        manager
            .start(
                "duplicate".to_owned(),
                file_manager("duplicate"),
                |_, _| async { std::future::pending().await },
            )
            .await
            .unwrap();
        let (tracker_url, tracker_requests, tracker_task) = spawn_recording_tracker(2).await;
        let tracker = Arc::new(TrackerManager::new());
        let info_hash = [0x51; 20];
        let peer_id = [0x52; 20];
        let mut tracker_tiers = vec![vec![tracker_url]];
        let mut started_trackers = std::collections::HashSet::new();
        tracker
            .request_tiers(
                &mut tracker_tiers,
                &TrackerRequestParam {
                    info_hash,
                    peer_id,
                    ip: None,
                    port: 6881,
                    uploaded: 0,
                    downloaded: 0,
                    left: 1,
                    event: Some(TrackerAnnouncementEvent::Started),
                },
                &mut started_trackers,
            )
            .await
            .unwrap();
        let directory = tempdir().unwrap();
        let listener = crate::peer::session::SharedPeerListener::bind(
            "127.0.0.1".parse().unwrap(),
            &[0],
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
        let routed_inbound = listener.register(info_hash, 20).await.unwrap();
        let lsd_service =
            crate::lsd::SharedLsdService::without_socket(listener.local_addr().unwrap().port());
        let prepared = PreparedTorrent {
            input: crate::torrent_runner::TorrentTaskInput {
                runtime_data_manager: Arc::new(crate::file_manager::RuntimeDataManager::new(
                    directory
                        .path()
                        .join(".rbittorrent/files.json")
                        .to_string_lossy()
                        .into_owned(),
                )),
                tracker,
                tracker_tiers,
                started_trackers,
                selected_tracker: None,
                tracker_source_ips: Vec::new(),
                bootstrap_response: None,
                magnet_tracker_lifecycle: false,
                public_tracker_discovery: false,
                static_peers: Vec::new(),
                listener,
                outbound_connector: crate::peer::transport::OutboundPeerConnector::tcp_only(),
                routed_inbound,
                info_hash,
                local_peer_id: peer_id,
                local_dht_port: None,
                lsd_service,
                lsd_peers: None,
                dht_runtime: None,
                initial_dht_candidates: Vec::new(),
                initial_verified_dht_nodes: Vec::new(),
                initial_verified_dht_nodes6: Vec::new(),
                initial_dht_candidate_failures: Vec::new(),
                manual_peer_batches: None,
                verified_metadata: None,
                shared_state: Arc::new(Mutex::new(SharedDownloadState::from_file_manager(
                    file_manager("duplicate"),
                ))),
            },
            listener_address: "127.0.0.1:0".parse().unwrap(),
        };

        let error = manager
            .start_prepared_with(
                prepared,
                TorrentTaskSourceType::Unknown,
                None,
                |_, _| async { panic!("rejected runner must not start") },
            )
            .await
            .unwrap_err();

        assert_eq!(error, "torrent task is already active");
        tracker_task.await.unwrap();
        let requests = tracker_requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].contains("event=started"));
        assert!(requests[1].contains("event=stopped"));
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
            .add_pending_with(
                pending_id,
                name,
                source_type,
                None,
                source,
                None,
                move |_, _, _| {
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
                },
            )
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
    async fn ordinary_error_with_continuation_text_still_uses_retry_backoff() {
        use crate::magnet_bootstrap::MetadataContinuation;
        for reason in [
            MetadataContinuation::UnfinishedCandidates,
            MetadataContinuation::ActivePeers,
            MetadataContinuation::ActiveTracker,
        ] {
            let manager = TorrentTaskManager::new();
            let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
            let source = format!("magnet:?xt=urn:btih:{}", "bb".repeat(20));
            let (id, name, kind) = pending_source_identity(&source).unwrap();
            manager
                .add_pending_with(id.clone(), name, kind, None, source, None, {
                    let calls = Arc::clone(&calls);
                    move |_, _, _| {
                        calls.fetch_add(1, Ordering::SeqCst);
                        async move { Err(reason.to_string()) }
                    }
                })
                .await
                .unwrap();
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert!(matches!(
                manager.get(&id).await.unwrap().status,
                TorrentTaskStatus::WaitingForRetry { attempt: 1, .. }
            ));
            manager.stop(&id).await.unwrap();
            assert!(manager.stop_all_for_service_shutdown().await.is_empty());
        }
    }

    #[tokio::test]
    async fn shutdown_joins_removed_metadata_worker_without_delaying_other_cancellation() {
        let manager = TorrentTaskManager::new();
        let info_hash = [0x61; 20];
        let source = format!("magnet:?xt=urn:btih:{}", hex::encode(info_hash));
        let (id, name, kind) = pending_source_identity(&source).unwrap();
        let stopped_started = Arc::new(tokio::sync::Notify::new());
        let release_stopped = Arc::new(tokio::sync::Notify::new());
        let (tracker_url, _, tracker_task) = spawn_recording_tracker_with_stop_gate(
            2,
            Some((Arc::clone(&stopped_started), Arc::clone(&release_stopped))),
        )
        .await;
        let tracker = Arc::new(TrackerManager::new());
        let peer_id = [0x62; 20];
        tracker
            .request_tiers(
                &mut [vec![tracker_url]],
                &TrackerRequestParam {
                    info_hash,
                    peer_id,
                    ip: None,
                    port: 6881,
                    uploaded: 0,
                    downloaded: 0,
                    left: 1,
                    event: Some(TrackerAnnouncementEvent::Started),
                },
                &mut std::collections::HashSet::new(),
            )
            .await
            .unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        manager
            .add_pending_with(
                id.clone(),
                name,
                kind,
                None,
                source.clone(),
                Some(TrackerPreparationCleanup::new(tracker, info_hash, peer_id)),
                {
                    let entered = Arc::clone(&entered);
                    move |_, _, _| {
                        let entered = Arc::clone(&entered);
                        async move {
                            entered.notify_one();
                            std::future::pending::<Result<String, String>>().await
                        }
                    }
                },
            )
            .await
            .unwrap();
        entered.notified().await;
        manager.stop(&id).await.unwrap();
        stopped_started.notified().await;
        manager.remove(&id).await.unwrap();
        manager.wait_for_all_terminal().await;
        manager
            .add_pending_with(
                "other".into(),
                "other".into(),
                kind,
                None,
                source,
                None,
                |_, _, _| std::future::pending::<Result<String, String>>(),
            )
            .await
            .unwrap();
        let cancelled = manager.tasks.lock().await["other"].shutdown.subscribe();
        let shutdown = manager.stop_all_for_service_shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        assert!(*cancelled.borrow());
        assert!(manager.tasks.try_lock().is_ok());
        assert!(manager.get(&id).await.is_none());
        release_stopped.notify_one();
        assert!(shutdown.await.is_empty());
        tracker_task.await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_shutdown_waits_for_same_metadata_worker_completion() {
        let manager = TorrentTaskManager::new();
        let release = Arc::new(tokio::sync::Notify::new());
        manager
            .metadata_workers
            .register(
                "shared".into(),
                tokio::spawn({
                    let release = Arc::clone(&release);
                    async move {
                        release.notified().await;
                        panic!("shared worker failure");
                    }
                }),
            )
            .await;
        let first = manager.stop_all_for_service_shutdown();
        tokio::pin!(first);
        assert!(futures_util::poll!(&mut first).is_pending());
        let second = manager.stop_all_for_service_shutdown();
        tokio::pin!(second);
        assert!(
            futures_util::poll!(&mut second).is_pending(),
            "a concurrent shutdown must join the same unfinished metadata worker"
        );
        release.notify_one();
        let first = first.await;
        let second = second.await;
        assert_eq!(first, second);
        assert_eq!(first.len(), 1);
        assert!(
            matches!(&first[0].1, TorrentTaskStopError::WorkerFailed(message)
            if message.contains("shared worker failure"))
        );
    }

    #[tokio::test]
    async fn cancelled_shutdown_cannot_detach_metadata_worker_completion() {
        let manager = TorrentTaskManager::new();
        let release = Arc::new(tokio::sync::Notify::new());
        manager
            .metadata_workers
            .register(
                "retained".into(),
                tokio::spawn({
                    let release = Arc::clone(&release);
                    async move {
                        release.notified().await;
                    }
                }),
            )
            .await;
        let mut first = Box::pin(manager.stop_all_for_service_shutdown());
        assert!(futures_util::poll!(&mut first).is_pending());
        drop(first);
        let second = manager.stop_all_for_service_shutdown();
        tokio::pin!(second);
        assert!(
            futures_util::poll!(&mut second).is_pending(),
            "cancelled shutdown must leave a joinable metadata worker owner"
        );
        release.notify_one();
        assert!(second.await.is_empty());
    }

    #[tokio::test]
    async fn reaped_metadata_worker_panics_remain_observable_at_shutdown() {
        let manager = TorrentTaskManager::new();
        let failed = tokio::spawn(async {
            panic!("metadata cleanup panic fixture");
        });
        while !failed.is_finished() {
            tokio::task::yield_now().await;
        }
        manager
            .metadata_workers
            .register("old".into(), failed)
            .await;
        manager
            .metadata_workers
            .register("next".into(), tokio::spawn(async {}))
            .await;
        let errors = manager.stop_all_for_service_shutdown().await;
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].0, "old");
        assert!(
            matches!(&errors[0].1, TorrentTaskStopError::WorkerFailed(message)
            if message.contains("metadata cleanup panic fixture"))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn incomplete_metadata_sweeps_continue_without_delay_or_backoff_increment() {
        let manager = TorrentTaskManager::new();
        let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let source = "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213".to_owned();
        let (id, name, kind) = pending_source_identity(&source).unwrap();
        let started = tokio::time::Instant::now();
        manager.add_pending_with_outcome(id.clone(), name, kind, None, source, None, {
            let calls = calls.clone();
            move |_, _, _| {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    if n % 4 == 3 {
                        Err("all metadata trackers and peers exhausted; next retry starts a new traversal".to_owned())
                    } else {
                        use crate::magnet_bootstrap::MetadataContinuation::*;
                        Ok(PrepareOutcome::ContinueMetadata(
                            [UnfinishedCandidates, ActivePeers, ActiveTracker][(n % 4) as usize]))
                    }
                }
            }
        }).await.unwrap();
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(tokio::time::Instant::now(), started);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 4);
        assert!(matches!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::WaitingForRetry { attempt: 1, .. }
        ));
        tokio::time::advance(std::time::Duration::from_secs(14)).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 4);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 8);
        assert!(matches!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::WaitingForRetry { attempt: 2, .. }
        ));
        manager.stop(&id).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn continuous_metadata_rounds_remain_cancellable() {
        let manager = TorrentTaskManager::new();
        let source = "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213".to_owned();
        let (id, name, kind) = pending_source_identity(&source).unwrap();
        manager
            .add_pending_with_outcome(
                id.clone(),
                name,
                kind,
                None,
                source,
                None,
                |_, _, _| async {
                    Ok(PrepareOutcome::ContinueMetadata(
                        crate::magnet_bootstrap::MetadataContinuation::ActivePeers,
                    ))
                },
            )
            .await
            .unwrap();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::ResolvingMetadata
        );
        manager.stop(&id).await.unwrap();
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
    }

    #[tokio::test(start_paused = true)]
    async fn magnet_metadata_failure_waits_then_retries_and_can_be_stopped() {
        let manager = TorrentTaskManager::new();
        let attempts = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let source = "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();

        manager
            .add_pending_with(id.clone(), name, source_type, None, source, None, {
                let attempts = Arc::clone(&attempts);
                move |_, source, _| {
                    let attempts = Arc::clone(&attempts);
                    async move {
                        if attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
                            assert!(
                                Url::parse(&source)
                                    .unwrap()
                                    .query_pairs()
                                    .any(|(key, value)| key == "x.pe"
                                        && value == "peer.example:6881")
                            );
                        }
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
        manager
            .add_manual_peer(&id, "peer.example:6881")
            .await
            .unwrap();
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

    async fn add_recorded_pending_tracker(
        manager: &TorrentTaskManager,
        info_hash: [u8; 20],
        peer_id: [u8; 20],
        tracker_url: String,
    ) -> (String, tokio::sync::oneshot::Receiver<Result<(), String>>) {
        let source = format!("magnet:?xt=urn:btih:{}", hex::encode(info_hash));
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        let cleanup =
            TrackerPreparationCleanup::new(Arc::new(TrackerManager::new()), info_hash, peer_id);
        let worker_cleanup = cleanup.clone();
        let (started, started_receiver) = tokio::sync::oneshot::channel();
        let started = Arc::new(std::sync::Mutex::new(Some(started)));
        manager
            .add_pending_with(
                id.clone(),
                name,
                source_type,
                None,
                source,
                Some(cleanup),
                move |_, _, _| {
                    let cleanup = worker_cleanup.clone();
                    let tracker_url = tracker_url.clone();
                    let started = Arc::clone(&started);
                    async move {
                        let outcome = cleanup
                            .tracker()
                            .request_tiers_from_sources(
                                &mut [vec![tracker_url]],
                                &[std::net::Ipv4Addr::LOCALHOST.into()],
                                &TrackerRequestParam {
                                    info_hash,
                                    peer_id,
                                    ip: None,
                                    port: 6881,
                                    uploaded: 0,
                                    downloaded: 0,
                                    left: 1,
                                    event: Some(TrackerAnnouncementEvent::Started),
                                },
                                &mut std::collections::HashSet::new(),
                            )
                            .await
                            .map(|_| ())
                            .map_err(|error| error.to_string());
                        // The first attempt has an outcome even on failure. The
                        // retryable worker factory must not retain an unanswered
                        // sender while the owner waits to initiate Stop.
                        if let Some(sender) = started.lock().unwrap().take() {
                            let _ = sender.send(outcome.clone());
                        }
                        outcome?;
                        std::future::pending::<Result<String, String>>().await
                    }
                },
            )
            .await
            .unwrap();
        (id, started_receiver)
    }

    #[tokio::test]
    async fn pending_tracker_first_failure_is_observed_and_drained_in_isolated_process() {
        const MARKER: &str = "RBITTORRENT_PENDING_TRACKER_FAILURE_CHILD";
        let full_name = concat!(
            module_path!(),
            "::pending_tracker_first_failure_is_observed_and_drained_in_isolated_process"
        );
        let (_, test_name) = full_name.split_once("::").unwrap();
        if std::env::var(MARKER).ok().as_deref() != Some(test_name) {
            let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
            command
                .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
                .env(MARKER, test_name)
                .kill_on_drop(true)
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped());
            let mut child = command.spawn().unwrap();
            async fn capture<R: tokio::io::AsyncRead + Unpin>(
                mut reader: R,
                bytes: Arc<std::sync::Mutex<Vec<u8>>>,
            ) -> std::io::Result<()> {
                let mut buffer = [0_u8; 4096];
                loop {
                    let length = reader.read(&mut buffer).await?;
                    if length == 0 {
                        return Ok(());
                    }
                    bytes.lock().unwrap().extend_from_slice(&buffer[..length]);
                }
            }
            async fn finish_capture(
                mut task: tokio::task::JoinHandle<std::io::Result<()>>,
            ) -> String {
                match tokio::time::timeout(std::time::Duration::from_secs(2), &mut task).await {
                    Ok(result) => format!("{result:?}"),
                    Err(_) => {
                        task.abort();
                        let _ = task.await;
                        "capture deadline exceeded; partial output retained".to_owned()
                    }
                }
            }
            let stdout_bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
            let stderr_bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
            let stdout_task = tokio::spawn(capture(
                child.stdout.take().unwrap(),
                Arc::clone(&stdout_bytes),
            ));
            let stderr_task = tokio::spawn(capture(
                child.stderr.take().unwrap(),
                Arc::clone(&stderr_bytes),
            ));
            let waited =
                tokio::time::timeout(std::time::Duration::from_secs(20), child.wait()).await;
            let reap = if waited.is_err() {
                let killed = child.start_kill();
                let reaped =
                    tokio::time::timeout(std::time::Duration::from_secs(5), child.wait()).await;
                Some(format!("kill={killed:?}, reap={reaped:?}"))
            } else {
                None
            };
            let (stdout_read, stderr_read) =
                tokio::join!(finish_capture(stdout_task), finish_capture(stderr_task),);
            let stdout = String::from_utf8_lossy(&stdout_bytes.lock().unwrap()).into_owned();
            let stderr = String::from_utf8_lossy(&stderr_bytes.lock().unwrap()).into_owned();
            let status = waited
                .unwrap_or_else(|_| {
                    panic!(
                        "pending tracker fixture exceeded child deadline; {reap:?}; \
                         stdout read={stdout_read:?}, stderr read={stderr_read:?}: \
                         {stdout}\n{stderr}"
                    )
                })
                .unwrap();
            assert!(
                status.success(),
                "child failed; stdout read={stdout_read:?}, stderr read={stderr_read:?}: {stdout}\n{stderr}"
            );
            assert!(
                stdout.contains("1 passed"),
                "child filter missed test: {stdout}\n{stderr}"
            );
            return;
        }

        // Use real time and the actual process-wide budget in an isolated child.
        // All sixteen slots for this key stay held: no network request can start.
        let info_hash = [0x41; 20];
        let mut permits = Vec::new();
        for _ in 0..16 {
            permits.push(
                crate::network_budget::process()
                    .tracker
                    .acquire(info_hash)
                    .await,
            );
        }
        let manager = TorrentTaskManager::new();
        let (tracker_url, requests, tracker_task) =
            spawn_recording_tracker_with_deadline(2, None, std::time::Duration::from_secs(2)).await;
        let (id, mut first_attempt) =
            add_recorded_pending_tracker(&manager, info_hash, [0x42; 20], tracker_url).await;
        let first_error = tokio::time::timeout(std::time::Duration::from_secs(6), async {
            loop {
                if let Some(snapshot) = manager.get(&id).await
                    && let TorrentTaskStatus::WaitingForRetry {
                        attempt: 1,
                        last_error,
                        ..
                    } = snapshot.status
                {
                    break last_error;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("saturated real admission must publish the first retry error");
        assert!(
            first_error.contains("tracker admission timed out"),
            "{first_error}"
        );
        let fixture_failure = tokio::time::timeout(std::time::Duration::from_secs(1), tracker_task)
            .await
            .expect("the two-second listener deadline must already have completed")
            .expect_err("the recording listener must fail before admission releases");
        assert!(fixture_failure.is_panic());
        assert!(requests.lock().unwrap().is_empty());
        let notification =
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut first_attempt).await;

        // Complete the real owner lifecycle before asserting the notification.
        tokio::time::timeout(std::time::Duration::from_secs(3), manager.stop(&id))
            .await
            .expect("Stop must cancel the retry delay")
            .unwrap();
        let failures = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            manager.stop_all_for_service_shutdown(),
        )
        .await
        .expect("failed Started fixture must not retain a metadata worker");
        assert!(failures.is_empty(), "{failures:?}");
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        drop(permits);

        let reported = notification
            .expect(
                "first Started failure must reach its fixture owner instead of waiting through retries",
            )
            .expect("first attempt sender must report an outcome before closing")
            .expect_err("saturated admission cannot report successful Started");
        assert!(
            reported.contains("tracker admission timed out"),
            "{reported}"
        );
    }

    #[tokio::test]
    async fn stopping_pending_magnet_cleans_up_started_tracker_before_dropping_worker() {
        let manager = TorrentTaskManager::new();
        let (tracker_url, tracker_requests, mut tracker_task) = spawn_recording_tracker(2).await;
        let (id, mut started_receiver) =
            add_recorded_pending_tracker(&manager, [0x41; 20], [0x42; 20], tracker_url).await;
        let mut tracker_joined = false;
        let workflow = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            let first_attempt = tokio::select! {
                outcome = &mut started_receiver => outcome
                    .map_err(|error| format!("Started outcome sender closed: {error}"))?,
                outcome = &mut tracker_task => {
                    tracker_joined = true;
                    return Err(match outcome {
                        Ok(()) => "tracker fixture ended before Started was observed".to_owned(),
                        Err(error) => format!("tracker fixture failed before Started: {error}"),
                    });
                }
            };
            first_attempt.map_err(|error| format!("Started failed: {error}"))?;
            manager
                .stop(&id)
                .await
                .map_err(|error| format!("Stop failed: {error}"))?;
            let outcome = (&mut tracker_task).await;
            tracker_joined = true;
            outcome.map_err(|error| format!("tracker fixture failed during Stop: {error}"))
        })
        .await
        .unwrap_or_else(|_| Err("Started/Stopped workflow exceeded its deadline".to_owned()));

        // Always drain the production owner before assertions, including a failed
        // Started request or a fixture error. Stop cleanup has its own real budget.
        let drained = tokio::time::timeout(
            std::time::Duration::from_secs(8),
            manager.stop_all_for_service_shutdown(),
        )
        .await;
        let mut errors = Vec::new();
        if let Err(error) = workflow {
            errors.push(error);
        }
        match drained {
            Ok(failures) if failures.is_empty() => {}
            Ok(failures) => errors.push(format!("metadata worker drain failed: {failures:?}")),
            Err(_) => errors.push("metadata worker drain exceeded its deadline".to_owned()),
        }
        if !tracker_joined {
            if !tracker_task.is_finished() {
                tracker_task.abort();
            }
            match tokio::time::timeout(std::time::Duration::from_secs(1), &mut tracker_task).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) if error.is_cancelled() && !errors.is_empty() => {}
                Ok(Err(error)) => errors.push(format!("tracker fixture cleanup failed: {error}")),
                Err(_) => errors.push("tracker fixture did not terminate after abort".to_owned()),
            }
        }
        assert!(errors.is_empty(), "{}", errors.join("; "));

        let requests = tracker_requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].contains("event=started"));
        assert!(requests[1].contains("event=stopped"));
    }

    #[tokio::test]
    async fn stopped_pending_source_restarts_without_waiting_for_prepare() {
        let manager = TorrentTaskManager::new();
        let source = "/missing/retry.torrent".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        manager
            .add_pending_with(
                id.clone(),
                name,
                source_type,
                None,
                source,
                None,
                |_, _, _| async { std::future::pending().await },
            )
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

    #[tokio::test]
    async fn failed_running_intent_restores_original_pending_on_restart() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = "/missing/original.torrent".to_owned();
        let (id, name, kind) = pending_source_identity(&source).unwrap();
        manager
            .add_pending_with(id.clone(), name, kind, None, source, None, |_, _, _| {
                std::future::pending::<Result<String, String>>()
            })
            .await
            .unwrap();
        manager.stop(&id).await.unwrap();
        let store = manager.pending_store.as_ref().unwrap();
        let before = store.load().await.unwrap();
        tokio::fs::write(
            directory.path().join(".rbittorrent/task-stop-reasons.json"),
            b"invalid json",
        )
        .await
        .unwrap();
        let error = manager
            .restart(&id, directory.path().to_path_buf())
            .await
            .unwrap_err();
        assert!(
            matches!(error, TorrentTaskRestartError::StartFailed(message)
            if message.contains("failed to persist task running intent"))
        );
        assert_eq!(store.load().await.unwrap(), before);
        let task = manager.get(&id).await.unwrap();
        assert_eq!(task.status, TorrentTaskStatus::Stopped);
        assert_eq!(task.stop_reason, Some(TorrentTaskStopReason::UserStopped));
    }

    #[tokio::test]
    async fn failed_registration_rollback_keeps_visible_task_and_accepts_source() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let root = directory.path().join(".rbittorrent");
        tokio::fs::create_dir_all(&root).await.unwrap();
        tokio::fs::write(root.join("task-stop-reasons.json"), b"invalid json")
            .await
            .unwrap();
        let reason_guard = manager
            .stop_reason_store
            .as_ref()
            .unwrap()
            .hold_write_lock()
            .await;
        let registering = manager.clone();
        let registration = tokio::spawn(async move {
            registering
                .add_pending_with(
                    "failed".into(),
                    "upload".into(),
                    TorrentTaskSourceType::TorrentFile,
                    Some(false),
                    "/retained/upload.torrent".into(),
                    None,
                    |_, _, _| async { panic!("failed registration must not run") },
                )
                .await
        });
        let pending = manager.pending_store.as_ref().unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if pending.load().await.unwrap().contains_key("failed") {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Fail rollback without destroying the already committed pending record.
        tokio::fs::create_dir(root.join("pending-tasks.json.tmp"))
            .await
            .unwrap();
        drop(reason_guard);
        assert_eq!(registration.await.unwrap().unwrap(), "failed");
        assert!(matches!(manager.get("failed").await.unwrap().status,
            TorrentTaskStatus::Failed { error } if error.contains("pending registration rollback failed")));
        tokio::fs::remove_dir(root.join("pending-tasks.json.tmp"))
            .await
            .unwrap();
        assert_eq!(
            pending.load().await.unwrap()["failed"].source,
            "/retained/upload.torrent"
        );
    }

    #[tokio::test]
    async fn failed_pending_restart_persistence_restores_the_stopped_task() {
        let directory = tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = "/missing/restart-store-failure.torrent".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        manager
            .add_pending_with(
                id.clone(),
                name,
                source_type,
                None,
                source,
                None,
                |_, _, _| async { std::future::pending().await },
            )
            .await
            .unwrap();
        manager.stop(&id).await.unwrap();
        let legacy_temporary = directory.path().join(".rbittorrent/pending-tasks.json.tmp");
        tokio::fs::create_dir(&legacy_temporary).await.unwrap();

        let error = manager
            .restart(&id, directory.path().to_path_buf())
            .await
            .unwrap_err();

        assert!(matches!(error, TorrentTaskRestartError::StartFailed(_)));
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        tokio::fs::remove_dir(legacy_temporary).await.unwrap();
        assert_eq!(
            store.load().await.unwrap()[&id].state,
            SavedPendingTaskStatus::Stopped
        );
    }

    #[tokio::test]
    async fn stopping_pending_source_persists_stopped_state() {
        let directory = tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = "/missing/stopped.torrent".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();

        manager
            .add_pending_with(
                id.clone(),
                name,
                source_type,
                None,
                source,
                None,
                |_, _, _| async { std::future::pending().await },
            )
            .await
            .unwrap();

        manager.stop(&id).await.unwrap();

        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        assert_eq!(
            store.load().await.unwrap()[&id].state,
            SavedPendingTaskStatus::Stopped
        );
        assert_eq!(
            manager.stop_reason(&id).await,
            Some(TorrentTaskStopReason::UserStopped)
        );

        let restored = TorrentTaskManager::with_pending_task_store(directory.path());
        assert_eq!(restored.restore_pending_tasks().await.unwrap(), 1);
        assert_eq!(
            restored.stop_reason(&id).await,
            Some(TorrentTaskStopReason::UserStopped)
        );
    }

    #[tokio::test]
    async fn failed_pending_stop_persistence_does_not_cancel_or_change_memory_state() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = "/missing/still-running.torrent".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        let (started, started_rx) = tokio::sync::oneshot::channel();
        let started = Arc::new(std::sync::Mutex::new(Some(started)));
        let worker_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));

        manager
            .add_pending_with(id.clone(), name, source_type, None, source, None, {
                let started = Arc::clone(&started);
                let worker_dropped = Arc::clone(&worker_dropped);
                move |_, _, _| {
                    let started = Arc::clone(&started);
                    let worker_dropped = Arc::clone(&worker_dropped);
                    async move {
                        struct DropFlag(Arc<std::sync::atomic::AtomicBool>);
                        impl Drop for DropFlag {
                            fn drop(&mut self) {
                                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
                            }
                        }

                        let _drop_flag = DropFlag(worker_dropped);
                        started.lock().unwrap().take().unwrap().send(()).unwrap();
                        std::future::pending().await
                    }
                }
            })
            .await
            .unwrap();
        started_rx.await.unwrap();
        tokio::fs::write(
            directory.path().join(".rbittorrent/pending-tasks.json"),
            b"not json",
        )
        .await
        .unwrap();

        let error = manager.stop(&id).await.unwrap_err();

        assert!(matches!(
            error,
            TorrentTaskStopError::PendingStatePersistenceFailed(_)
        ));
        assert_eq!(
            manager.get(&id).await.unwrap().status,
            TorrentTaskStatus::ResolvingMetadata
        );
        tokio::task::yield_now().await;
        assert!(!worker_dropped.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn removing_terminal_pending_source_deletes_persisted_raw_source() {
        let directory = tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213&tr=https%3A%2F%2Ftracker.example%2Fprivate-passkey%2Fannounce".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();

        manager
            .add_pending_with(
                id.clone(),
                name,
                source_type,
                None,
                source,
                None,
                |_, _, _| async { std::future::pending().await },
            )
            .await
            .unwrap();
        manager.stop(&id).await.unwrap();

        manager.remove(&id).await.unwrap();

        assert!(manager.get(&id).await.is_none());
        assert!(!store.load().await.unwrap().contains_key(&id));
    }

    #[tokio::test]
    async fn failed_pending_remove_persistence_keeps_memory_record_for_retry() {
        let directory = tempdir().unwrap();
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = "/missing/remove-retry.torrent".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();

        manager
            .add_pending_with(
                id.clone(),
                name,
                source_type,
                None,
                source,
                None,
                |_, _, _| async { std::future::pending().await },
            )
            .await
            .unwrap();
        manager.stop(&id).await.unwrap();
        tokio::fs::write(
            directory.path().join(".rbittorrent/pending-tasks.json"),
            b"not json",
        )
        .await
        .unwrap();

        let error = manager.remove(&id).await.unwrap_err();

        assert!(matches!(
            error,
            TorrentTaskRemoveError::PendingStatePersistenceFailed(_)
        ));
        assert!(manager.get(&id).await.is_some());
    }

    #[tokio::test]
    async fn removing_terminal_v2_task_releases_empty_payload_for_another_identity() {
        let directory = tempdir().unwrap();
        let mut first = v2_file_manager(directory.path().to_path_buf());
        first.resume_from_disk().await.unwrap();
        let first_id = first.file().id.clone();
        let mut second_file = first.file().clone();
        second_file.info_hash = [0x66; 32];
        second_file.id = hex::encode(second_file.info_hash);
        let mut second = V2FileManager::new(second_file);
        let manager = TorrentTaskManager::new();
        manager
            .restore_v2_stopped(first_id.clone(), first, "/tmp/first-v2.torrent".to_owned())
            .await
            .unwrap();

        manager.remove(&first_id).await.unwrap();

        second
            .resume_from_disk()
            .await
            .expect("removing the first task must release its empty payload reservation");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn failed_v2_reservation_release_keeps_terminal_task_for_retry() {
        let directory = tempdir().unwrap();
        let download_directory = directory.path().join("download");
        tokio::fs::create_dir(&download_directory).await.unwrap();
        let mut file_manager = v2_file_manager(download_directory.clone());
        file_manager.resume_from_disk().await.unwrap();
        let id = file_manager.file().id.clone();
        let manager = TorrentTaskManager::new();
        manager
            .restore_v2_stopped(id.clone(), file_manager, "/tmp/first-v2.torrent".to_owned())
            .await
            .unwrap();
        tokio::fs::remove_dir(&download_directory).await.unwrap();
        std::os::unix::fs::symlink(&download_directory, &download_directory).unwrap();

        let error = manager.remove(&id).await.unwrap_err();

        assert!(matches!(
            error,
            TorrentTaskRemoveError::PayloadReservationReleaseFailed(_)
        ));
        assert!(manager.get(&id).await.is_some());
    }

    #[tokio::test]
    async fn pending_registration_and_failure_are_persisted() {
        let directory = tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = "/missing/persisted.torrent".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        let (release, release_rx) = tokio::sync::oneshot::channel();
        let release_receiver = Arc::new(std::sync::Mutex::new(Some(release_rx)));

        manager
            .add_pending_with(
                id.clone(),
                name,
                source_type,
                None,
                source,
                None,
                move |_, _, _| {
                    let release_receiver = Arc::clone(&release_receiver);
                    async move {
                        let receiver = release_receiver.lock().unwrap().take().unwrap();
                        receiver.await.unwrap();
                        Err("missing file".to_owned())
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(
            store.load().await.unwrap()[&id].state,
            SavedPendingTaskStatus::ResolvingMetadata
        );

        release.send(()).unwrap();
        wait_for_status(
            &manager,
            &id,
            TorrentTaskStatus::Failed {
                error: "missing file".to_owned(),
            },
        )
        .await;
        loop {
            if matches!(
                store.load().await.unwrap()[&id].state,
                SavedPendingTaskStatus::Failed { .. }
            ) {
                break;
            }
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn cold_start_restores_pending_tasks_without_starting_network_work() {
        let directory = tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        for (id, state) in [
            ("resolving", SavedPendingTaskStatus::ResolvingMetadata),
            (
                "waiting",
                SavedPendingTaskStatus::WaitingForRetry {
                    attempt: 2,
                    next_retry_at: 99,
                    last_error: "early eof".to_owned(),
                },
            ),
            (
                "failed",
                SavedPendingTaskStatus::Failed {
                    error: "invalid metainfo".to_owned(),
                },
            ),
        ] {
            store
                .upsert(SavedPendingTask {
                    id: id.to_owned(),
                    name: format!("{id}.torrent"),
                    source: format!("/tmp/{id}.torrent"),
                    source_type: TorrentTaskSourceType::TorrentFile,
                    is_v2: None,
                    created_at: 42,
                    state,
                })
                .await
                .unwrap();
        }

        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        assert_eq!(manager.restore_pending_tasks().await.unwrap(), 3);
        assert_eq!(
            manager.get("resolving").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        assert_eq!(
            manager.get("waiting").await.unwrap().status,
            TorrentTaskStatus::Stopped
        );
        assert_eq!(
            manager.get("failed").await.unwrap().status,
            TorrentTaskStatus::Failed {
                error: "invalid metainfo".to_owned()
            }
        );
        assert_eq!(manager.get("resolving").await.unwrap().started_at, 42);
        let saved = store.load().await.unwrap();
        assert_eq!(saved["resolving"].state, SavedPendingTaskStatus::Stopped);
        assert_eq!(saved["waiting"].state, SavedPendingTaskStatus::Stopped);
    }

    #[tokio::test]
    async fn same_id_handoff_ignores_closed_pending_shutdown_sender_and_removes_record() {
        let directory = tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        let worker_id = id.clone();
        let handoff_ready = Arc::new(tokio::sync::Notify::new());
        let release_worker = Arc::new(tokio::sync::Notify::new());
        let handoff_observed = Arc::clone(&handoff_ready);
        let release_observed = Arc::clone(&release_worker);

        manager
            .add_pending_with(
                id.clone(),
                name,
                source_type,
                None,
                source,
                None,
                move |manager, _, pending_shutdown| {
                    let worker_id = worker_id.clone();
                    let handoff_ready = Arc::clone(&handoff_ready);
                    let release_worker = Arc::clone(&release_worker);
                    async move {
                        let shared_state = Arc::new(Mutex::new(
                            SharedDownloadState::from_file_manager(file_manager(&worker_id)),
                        ));
                        manager
                            .start_shared(
                                worker_id.clone(),
                                shared_state,
                                pending_shutdown,
                                TorrentTaskSourceType::TorrentFile,
                                None,
                                None,
                                None,
                                |_, _| async { std::future::pending().await },
                            )
                            .await?;
                        handoff_ready.notify_one();
                        release_worker.notified().await;
                        Ok(worker_id)
                    }
                },
            )
            .await
            .unwrap();

        handoff_observed.notified().await;
        let snapshot = manager.get(&id).await.unwrap();
        assert_eq!(snapshot.status, TorrentTaskStatus::Running);
        assert!(store.load().await.unwrap().contains_key(&id));
        release_observed.notify_one();

        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if manager.get(&id).await.unwrap().status == TorrentTaskStatus::Running
                    && !store.load().await.unwrap().contains_key(&id)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("successful handoff must remove the persisted pending record");
    }

    #[tokio::test]
    async fn stopping_pending_id_during_different_id_handoff_stops_real_task() {
        let manager = TorrentTaskManager::new();
        let source = "/tmp/different-id-handoff.torrent".to_owned();
        let (pending_id, name, source_type) = pending_source_identity(&source).unwrap();
        let real_id = "real-info-hash".to_owned();
        let worker_real_id = real_id.clone();
        let handoff_ready = Arc::new(tokio::sync::Notify::new());
        let release_worker = Arc::new(tokio::sync::Notify::new());
        let runner_saw_shutdown = Arc::new(tokio::sync::Notify::new());

        manager
            .add_pending_with(pending_id.clone(), name, source_type, None, source, None, {
                let handoff_ready = Arc::clone(&handoff_ready);
                let release_worker = Arc::clone(&release_worker);
                let runner_saw_shutdown = Arc::clone(&runner_saw_shutdown);
                move |manager, _, pending_shutdown| {
                    let real_id = worker_real_id.clone();
                    let handoff_ready = Arc::clone(&handoff_ready);
                    let release_worker = Arc::clone(&release_worker);
                    let runner_saw_shutdown = Arc::clone(&runner_saw_shutdown);
                    async move {
                        let shared_state = Arc::new(Mutex::new(
                            SharedDownloadState::from_file_manager(file_manager(&real_id)),
                        ));
                        manager
                            .start_shared(
                                real_id.clone(),
                                shared_state,
                                pending_shutdown,
                                TorrentTaskSourceType::TorrentFile,
                                None,
                                None,
                                None,
                                move |_, shutdown| async move {
                                    let mut shutdown = shutdown.subscribe();
                                    if !*shutdown.borrow() {
                                        shutdown.changed().await.unwrap();
                                    }
                                    runner_saw_shutdown.notify_one();
                                    Ok(())
                                },
                            )
                            .await?;
                        handoff_ready.notify_one();
                        release_worker.notified().await;
                        Ok(real_id)
                    }
                }
            })
            .await
            .unwrap();

        handoff_ready.notified().await;
        manager.stop(&pending_id).await.unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runner_saw_shutdown.notified(),
        )
        .await
        .expect("the real task must share the pending cancellation token");
        release_worker.notify_one();

        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let real_stopped = manager
                    .get(&real_id)
                    .await
                    .is_some_and(|snapshot| snapshot.status == TorrentTaskStatus::Stopped);
                let request_stopped = manager
                    .get(&pending_id)
                    .await
                    .is_some_and(|snapshot| snapshot.status == TorrentTaskStatus::Stopped);
                if real_stopped && request_stopped {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("handoff cancellation must stop both the request and real task");
    }

    #[tokio::test]
    async fn same_id_handoff_remove_failure_stops_runner_and_exposes_failure() {
        let directory = tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = "magnet:?xt=urn:btih:101112131415161718191a1b1c1d1e1f20212223".to_owned();
        let (id, name, source_type) = pending_source_identity(&source).unwrap();
        let worker_id = id.clone();
        let handoff_ready = Arc::new(tokio::sync::Notify::new());
        let release_worker = Arc::new(tokio::sync::Notify::new());
        let runner_saw_shutdown = Arc::new(tokio::sync::Notify::new());

        manager
            .add_pending_with(id.clone(), name, source_type, None, source.clone(), None, {
                let handoff_ready = Arc::clone(&handoff_ready);
                let release_worker = Arc::clone(&release_worker);
                let runner_saw_shutdown = Arc::clone(&runner_saw_shutdown);
                move |manager, _, pending_shutdown| {
                    let worker_id = worker_id.clone();
                    let source = source.clone();
                    let handoff_ready = Arc::clone(&handoff_ready);
                    let release_worker = Arc::clone(&release_worker);
                    let runner_saw_shutdown = Arc::clone(&runner_saw_shutdown);
                    async move {
                        let shared_state = Arc::new(Mutex::new(
                            SharedDownloadState::from_file_manager(file_manager(&worker_id)),
                        ));
                        manager
                            .start_shared(
                                worker_id.clone(),
                                shared_state,
                                pending_shutdown,
                                TorrentTaskSourceType::Magnet,
                                Some(source),
                                None,
                                None,
                                move |_, shutdown| async move {
                                    let mut shutdown = shutdown.subscribe();
                                    if !*shutdown.borrow() {
                                        shutdown.changed().await.unwrap();
                                    }
                                    runner_saw_shutdown.notify_one();
                                    Ok(())
                                },
                            )
                            .await?;
                        handoff_ready.notify_one();
                        release_worker.notified().await;
                        Ok(worker_id)
                    }
                }
            })
            .await
            .unwrap();

        handoff_ready.notified().await;
        let legacy_temporary = directory.path().join(".rbittorrent/pending-tasks.json.tmp");
        tokio::fs::create_dir(&legacy_temporary).await.unwrap();
        release_worker.notify_one();

        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runner_saw_shutdown.notified(),
        )
        .await
        .expect("remove failure must stop the handed-off runner");
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if manager.get(&id).await.is_some_and(|snapshot| {
                    matches!(
                        snapshot.status,
                        TorrentTaskStatus::Failed { ref error }
                            if error.contains("failed to remove persisted pending torrent task")
                    )
                }) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("remove failure must become an observable task failure");
        tokio::fs::remove_dir(legacy_temporary).await.unwrap();
        assert_eq!(
            store.load().await.unwrap()[&id].state,
            SavedPendingTaskStatus::ResolvingMetadata
        );
    }

    #[tokio::test]
    async fn different_id_handoff_remove_failure_keeps_request_and_stops_real_runner() {
        let directory = tempdir().unwrap();
        let store = PendingTaskStore::new(directory.path());
        let manager = TorrentTaskManager::with_pending_task_store(directory.path());
        let source = "/tmp/remove-failure-handoff.torrent".to_owned();
        let (pending_id, name, source_type) = pending_source_identity(&source).unwrap();
        let real_id = "real-remove-failure-id".to_owned();
        let worker_real_id = real_id.clone();
        let handoff_ready = Arc::new(tokio::sync::Notify::new());
        let release_worker = Arc::new(tokio::sync::Notify::new());
        let runner_saw_shutdown = Arc::new(tokio::sync::Notify::new());

        manager
            .add_pending_with(
                pending_id.clone(),
                name,
                source_type,
                None,
                source.clone(),
                None,
                {
                    let handoff_ready = Arc::clone(&handoff_ready);
                    let release_worker = Arc::clone(&release_worker);
                    let runner_saw_shutdown = Arc::clone(&runner_saw_shutdown);
                    move |manager, _, pending_shutdown| {
                        let real_id = worker_real_id.clone();
                        let source = source.clone();
                        let handoff_ready = Arc::clone(&handoff_ready);
                        let release_worker = Arc::clone(&release_worker);
                        let runner_saw_shutdown = Arc::clone(&runner_saw_shutdown);
                        async move {
                            let shared_state = Arc::new(Mutex::new(
                                SharedDownloadState::from_file_manager(file_manager(&real_id)),
                            ));
                            manager
                                .start_shared(
                                    real_id.clone(),
                                    shared_state,
                                    pending_shutdown,
                                    TorrentTaskSourceType::TorrentFile,
                                    Some(source),
                                    None,
                                    None,
                                    move |_, shutdown| async move {
                                        let mut shutdown = shutdown.subscribe();
                                        if !*shutdown.borrow() {
                                            shutdown.changed().await.unwrap();
                                        }
                                        runner_saw_shutdown.notify_one();
                                        Ok(())
                                    },
                                )
                                .await?;
                            handoff_ready.notify_one();
                            release_worker.notified().await;
                            Ok(real_id)
                        }
                    }
                },
            )
            .await
            .unwrap();

        handoff_ready.notified().await;
        let legacy_temporary = directory.path().join(".rbittorrent/pending-tasks.json.tmp");
        tokio::fs::create_dir(&legacy_temporary).await.unwrap();
        release_worker.notify_one();

        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runner_saw_shutdown.notified(),
        )
        .await
        .expect("remove failure must stop the real runner");
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let pending_failed = manager.get(&pending_id).await.is_some_and(|snapshot| {
                    matches!(snapshot.status, TorrentTaskStatus::Failed { .. })
                });
                let real_failed = manager.get(&real_id).await.is_some_and(|snapshot| {
                    matches!(snapshot.status, TorrentTaskStatus::Failed { .. })
                });
                if pending_failed && real_failed {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both handoff identities must expose the persistence failure");
        tokio::fs::remove_dir(legacy_temporary).await.unwrap();
        assert_eq!(
            store.load().await.unwrap()[&pending_id].state,
            SavedPendingTaskStatus::ResolvingMetadata
        );
    }
}
