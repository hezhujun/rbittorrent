//! Session scheduling, service composition and cooperative draining.
//! The parent session module owns protocol state; it only re-exports these entry points.
use std::error::Error;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tracing::Instrument;

use crate::file_manager::{FileItem, RuntimeDataManager};
use crate::peer::download_runtime::{
    SharedDownloadState, SharedV2DownloadState, persist_partial_cache,
};
use crate::peer::handshake::Handshake;
use crate::peer::inbound::RoutedInboundPeer;
use crate::peer::membership;
use crate::peer::partial_store::PartialPieceStore;
use crate::peer::transport::PeerTransport;
use crate::tracker::request_param::TrackerTransferStats;
use crate::tracker::response::PeerInfo;

use super::{
    PeerServiceResult, PeerSession, PeerSessionStats, PeerSessionTaskResult, PexPeerRegistry,
    accept_peer_sessions_until_shutdown, accept_routed_peer_sessions_until_shutdown,
    report_download_progress,
};

const UPLOAD_SLOT_RESELECT_INTERVAL: Duration = Duration::from_secs(10);

// Keep scheduler input, shared state, capacity, observations, discovery outputs,
// tracker generation, and shutdown as independently closing async channels.
#[allow(clippy::too_many_arguments)]
pub async fn run_peer_sessions<S>(
    mut accepted_peers: tokio::sync::mpsc::Receiver<(SocketAddr, Handshake, PeerSession<S>)>,
    shared: std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>,
    max_concurrent_sessions: usize,
    active_sessions: tokio::sync::watch::Sender<usize>,
    peer_batches: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
    dht_candidates: Option<tokio::sync::mpsc::Sender<SocketAddr>>,
    tracker_generation: Option<tokio::sync::watch::Receiver<u64>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<Vec<PeerSessionTaskResult>, String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    if max_concurrent_sessions == 0 {
        return Err("peer session concurrency limit must be positive".to_string());
    }
    let task_id = {
        let mut state = shared.lock().await;
        state.partial_downloads.store = state
            .file_manager
            .dir_path
            .as_ref()
            .map(|root| PartialPieceStore::new(root.into(), &state.file_manager.id));
        state.partial_downloads.shutdown = Some(shutdown.clone());
        state.file_manager.id.clone()
    };
    let mut tasks = tokio::task::JoinSet::new();
    let mut results = Vec::new();
    let pex_registry = PexPeerRegistry::new();
    let mut upload_slot_interval = tokio::time::interval(UPLOAD_SLOT_RESELECT_INTERVAL);
    upload_slot_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    upload_slot_interval.tick().await;
    loop {
        if *shutdown.borrow() {
            break;
        }
        if tasks.len() >= max_concurrent_sessions {
            tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                _ = upload_slot_interval.tick() => {
                    let mut shared = shared.lock().await;
                    shared.peer_participation().tick_upload_slots();
                }
                joined = tasks.join_next() => {
                    if let Some(joined) = joined {
                        let result = peer_session_task_result(joined, &task_id);
                        push_bounded_peer_result(&mut results, result);
                        active_sessions.send_replace(tasks.len());
                    }
                }
            }
            continue;
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = upload_slot_interval.tick() => {
                let mut shared = shared.lock().await;
                shared.peer_participation().tick_upload_slots();
            }
            accepted = accepted_peers.recv() => {
                let Some((remote_address, handshake, mut session)) = accepted else {
                    break;
                };
                let shared = std::sync::Arc::clone(&shared);
                // Never wait here: shutdown and completed tasks must still drain.
                let session_slot = if crate::memory_budget::enabled() {
                    let Some(slot) = crate::memory_budget::SESSIONS.take(1) else {
                        if let Err(error) = session.finish_peer_attempt(true).await {
                            tracing::warn!(%error, "failed to release deferred peer attempt");
                        }
                        continue;
                    };
                    Some(slot)
                } else { None };
                let availability_id = shared
                    .lock()
                    .await
                    .allocate_availability_id()
                    .map_err(|error| error.to_string())?;
                let transport = (session.wire.stream() as &dyn std::any::Any).downcast_ref::<PeerTransport>().map(|stream| stream.kind().to_string()).unwrap_or_else(|| "generic".to_string());
                shared
                    .lock()
                    .await
                    .peer_participation().register_active_peer(availability_id, session.active_peer(remote_address, handshake.peer_id, &transport));
                let session_shutdown = shutdown.clone();
                let peer_batches = peer_batches.clone();
                let dht_candidates = dht_candidates.clone();
                let mut tracker_generation = tracker_generation.clone();
                let session_generation = session.tracker_generation.or_else(|| {
                    tracker_generation
                        .as_ref()
                        .map(|generation| *generation.borrow())
                });
                let pex_registry = pex_registry.clone();
                let span = tracing::info_span!(target: "rbittorrent::peer::session", "peer_session", task_id = %task_id,
                    wire_info_hash = %hex::encode(handshake.info_hash),
                    session_id = availability_id, peer = %remote_address, transport = %transport);
                let result_span = span.clone();
                tasks.spawn(async move {
                    let _session_slot = session_slot;
                    let pex_address = session.pex_address(remote_address);
                    let pex_context = tracker_generation
                        .is_none()
                        .then(|| (remote_address, pex_registry.clone()));
                    let session_started = tokio::time::Instant::now();
                    let result = {
                        let mut session_shutdown = session_shutdown.clone();
                        let (graceful_stop, stop_receiver) = tokio::sync::watch::channel(*session_shutdown.borrow());
                        let run = async { session.run_with_shared_state_and_pex(
                            &shared,
                            peer_batches.as_ref(),
                            dht_candidates.as_ref(),
                            stop_receiver,
                            pex_context,
                            availability_id,
                        ).await.map_err(|error| error.to_string()) };
                        tokio::pin!(run);
                        loop {
                            tokio::select! {
                                result = &mut run => break result,
                                changed = session_shutdown.changed() => {
                                    if changed.is_err() || *session_shutdown.borrow() {
                                        graceful_stop.send_replace(true);
                                        break run.await;
                                    }
                                }
                                changed = async {
                                    tracker_generation.as_mut().unwrap().changed().await
                                }, if tracker_generation.is_some() => {
                                    if changed.is_err()
                                        || tracker_generation.as_ref().is_some_and(|generation| {
                                            Some(*generation.borrow()) != session_generation
                                        })
                                    {
                                        break finish_private_tracker_session(
                                            &session_shutdown, &graceful_stop, run,
                                        ).await;
                                    }
                                }
                            }
                        }
                    };
                    let neutral = *session_shutdown.borrow()
                        || shared.lock().await.file_manager.left == 0
                        || tracker_generation.as_ref().is_some_and(|generation| Some(*generation.borrow()) != session_generation)
                        || matches!(session.wait_stage, "payload_wait" | "payload_write" | "checkpoint");
                    let persistence = session.finish_peer_attempt(neutral).await;
                    let result = persistence.and(result);
                    membership::unregister_download_peer(&shared, availability_id).await;
                    shared.lock().await.remove_tex_session(availability_id);
                    shared.lock().await.peer_participation().remove_active_peer(availability_id);
                    let result = match session.cache_and_release_v1(&mut *shared.lock().await) {
                        Ok(()) => result,
                        Err(error) => Err(error.to_string()),
                    };
                    session.report_session(remote_address, &transport, session_started.elapsed(), result.is_err());
                    if let Some(address) = pex_address {
                        pex_registry.unregister(address).await;
                    } else if let Some(address) = session.pex_address(remote_address) {
                        pex_registry.unregister(address).await;
                    }
                    (result_span, PeerSessionTaskResult {
                        remote_address,
                        remote_peer_id: handshake.peer_id,
                        result,
                    })
                }.instrument(span));
                active_sessions.send_replace(tasks.len());
            }
            joined = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(joined) = joined {
                    let result = peer_session_task_result(joined, &task_id);
                    push_bounded_peer_result(&mut results, result);
                    active_sessions.send_replace(tasks.len());
                }
            }
        }
    }

    while let Some(joined) = tasks.join_next().await {
        let result = peer_session_task_result(joined, &task_id);
        push_bounded_peer_result(&mut results, result);
        active_sessions.send_replace(tasks.len());
    }
    let partials = { std::mem::take(&mut shared.lock().await.partial_downloads) };
    let persistence = persist_partial_cache(partials).await;
    if let Err(error) = &persistence {
        shared.lock().await.partial_downloads.persistence_error = Some(error.clone());
    }
    persistence?;
    Ok(results)
}

async fn finish_private_tracker_session(
    shutdown: &tokio::sync::watch::Receiver<bool>,
    graceful_stop: &tokio::sync::watch::Sender<bool>,
    run: impl std::future::Future<Output = Result<PeerSessionStats, String>>,
) -> Result<PeerSessionStats, String> {
    // Shutdown drops the private Tracker reducer and its generation sender.
    // If both watch branches are ready, preserve normal shutdown (and its
    // cleanup errors) rather than misreporting the closed sender as a switch.
    let stopping = *shutdown.borrow() || shutdown.has_changed().is_err();
    graceful_stop.send_replace(true);
    let result = run.await;
    if stopping {
        result
    } else {
        Err("private tracker switched; closing peer session".to_string())
    }
}

fn push_bounded_peer_result(
    results: &mut Vec<PeerSessionTaskResult>,
    result: PeerSessionTaskResult,
) {
    if results.len() == 4096 {
        results.remove(0);
    }
    results.push(result);
}

pub async fn run_v2_peer_sessions<S>(
    mut ready_peers: tokio::sync::mpsc::Receiver<(SocketAddr, Handshake, PeerSession<S>)>,
    shared: std::sync::Arc<tokio::sync::Mutex<SharedV2DownloadState>>,
    max_concurrent_sessions: usize,
    active_sessions: tokio::sync::watch::Sender<usize>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<Vec<PeerSessionTaskResult>, String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    if max_concurrent_sessions == 0 {
        return Err("v2 peer session concurrency limit must be positive".to_owned());
    }
    let task_id = {
        let mut state = shared.lock().await;
        state.partial_downloads.store = Some(PartialPieceStore::new(
            state.file_manager.download_directory.clone(),
            &state.file_manager.id,
        ));
        state.partial_downloads.shutdown = Some(shutdown.clone());
        state.file_manager.id.clone()
    };
    let mut tasks = tokio::task::JoinSet::new();
    let mut results = Vec::new();
    let mut upload_slot_interval = tokio::time::interval(UPLOAD_SLOT_RESELECT_INTERVAL);
    upload_slot_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    upload_slot_interval.tick().await;
    loop {
        if *shutdown.borrow() {
            break;
        }
        if tasks.len() >= max_concurrent_sessions {
            tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                _ = upload_slot_interval.tick() => {
                    let mut shared = shared.lock().await;
                    shared.peer_participation().tick_upload_slots();
                }
                joined = tasks.join_next() => {
                    if let Some(joined) = joined {
                        push_bounded_peer_result(&mut results, peer_session_task_result(joined, &task_id));
                        active_sessions.send_replace(tasks.len());
                    }
                }
            }
            continue;
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = upload_slot_interval.tick() => {
                let mut shared = shared.lock().await;
                shared.peer_participation().tick_upload_slots();
            }
            ready = ready_peers.recv() => {
                let Some((remote_address, handshake, mut session)) = ready else {
                    break;
                };
                let shared = std::sync::Arc::clone(&shared);
                // Never wait here: shutdown and completed tasks must still drain.
                let session_slot = if crate::memory_budget::enabled() {
                    let Some(slot) = crate::memory_budget::SESSIONS.take(1) else {
                        if let Err(error) = session.finish_peer_attempt(true).await {
                            tracing::warn!(%error, "failed to release deferred peer attempt");
                        }
                        continue;
                    };
                    Some(slot)
                } else { None };
                let availability_id = shared
                    .lock()
                    .await
                    .allocate_availability_id()
                    .map_err(|error| error.to_string())?;
                let transport = (session.wire.stream() as &dyn std::any::Any).downcast_ref::<PeerTransport>().map(|stream| stream.kind().to_string()).unwrap_or_else(|| "generic".to_string());
                shared
                    .lock()
                    .await
                    .peer_participation().register_active_peer(availability_id, session.active_peer(remote_address, handshake.peer_id, &transport));
                let session_shutdown = shutdown.clone();
                let span = tracing::info_span!(target: "rbittorrent::peer::session", "peer_session", task_id = %task_id,
                    wire_info_hash = %hex::encode(handshake.info_hash),
                    session_id = availability_id, peer = %remote_address, transport = %transport);
                let result_span = span.clone();
                tasks.spawn(async move {
                    let _session_slot = session_slot;
                    let session_started = tokio::time::Instant::now();
                    let result = session
                        .run_with_shared_v2_state(&shared, session_shutdown.clone(), availability_id)
                        .await
                        .map_err(|error| error.to_string());
                    let state = shared.lock().await;
                    let neutral = *session_shutdown.borrow() || state.file_manager.left == 0
                        || session.tracker_generation.is_some_and(|generation| generation != state.tracker_generation)
                        || matches!(session.wait_stage, "payload_wait" | "payload_write" | "checkpoint");
                    drop(state);
                    let persistence = session.finish_peer_attempt(neutral).await;
                    let result = persistence.and(result);
                    session.report_session(remote_address, &transport, session_started.elapsed(), result.is_err());
                    shared.lock().await.remove_tex_session(availability_id);
                    shared.lock().await.peer_participation().remove_active_peer(availability_id);
                    (result_span, PeerSessionTaskResult {
                        remote_address,
                        remote_peer_id: handshake.peer_id,
                        result,
                    })
                }.instrument(span));
                active_sessions.send_replace(tasks.len());
            }
            joined = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(joined) = joined {
                    push_bounded_peer_result(&mut results, peer_session_task_result(joined, &task_id));
                    active_sessions.send_replace(tasks.len());
                }
            }
        }
    }

    while let Some(joined) = tasks.join_next().await {
        push_bounded_peer_result(&mut results, peer_session_task_result(joined, &task_id));
        active_sessions.send_replace(tasks.len());
    }
    let partials = { std::mem::take(&mut shared.lock().await.partial_downloads) };
    let persistence = persist_partial_cache(partials).await;
    if let Err(error) = &persistence {
        shared.lock().await.partial_downloads.persistence_error = Some(error.clone());
    }
    persistence?;
    Ok(results)
}

fn peer_session_task_result(
    joined: Result<(tracing::Span, PeerSessionTaskResult), tokio::task::JoinError>,
    task_id: &str,
) -> PeerSessionTaskResult {
    let (span, result) = match joined {
        Ok(result) => result,
        Err(error) => (
            tracing::info_span!(target: "rbittorrent::peer::session", "peer_session_join", %task_id),
            PeerSessionTaskResult {
                remote_address: SocketAddr::from(([0, 0, 0, 0], 0)),
                remote_peer_id: [0; 20],
                result: Err(format!("peer session task failed: {error}")),
            },
        ),
    };
    let _entered = span.enter();
    match &result.result {
        Ok(stats) => tracing::info!(target: "rbittorrent::peer::session",
            peer = %result.remote_address,
            received_messages = stats.received_messages,
            downloaded_pieces = stats.downloaded_pieces,
            uploaded_blocks = stats.uploaded_blocks,
            "peer session ended"
        ),
        Err(error) => tracing::error!(target: "rbittorrent::peer::session",
            peer = %result.remote_address,
            %error,
            "peer session failed"
        ),
    }
    result
}

// Keep this convenience wrapper aligned with `run_peer_service`: it builds the
// default shared counters/channels and adds only the initial-session feed.
#[allow(clippy::too_many_arguments)]
pub async fn run_inbound_peer_service(
    listener: &TcpListener,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    file: FileItem,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_inbound_sessions: usize,
    initial_sessions: Vec<(SocketAddr, Handshake, PeerSession<PeerTransport>)>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<PeerServiceResult, Box<dyn Error>> {
    let (accepted_sender, accepted_receiver) =
        tokio::sync::mpsc::channel(max_inbound_sessions.max(1));
    let session_slots = std::sync::Arc::new(tokio::sync::Semaphore::new(max_inbound_sessions));
    let initial_sender = accepted_sender.clone();
    let initial_slots = std::sync::Arc::clone(&session_slots);
    let feed_initial = async move {
        for (address, handshake, mut session) in initial_sessions {
            let permit = std::sync::Arc::clone(&initial_slots)
                .acquire_owned()
                .await
                .map_err(|_| "peer session semaphore is closed")?;
            session.set_admission_permit(permit);
            initial_sender
                .send((address, handshake, session))
                .await
                .map_err(|_| "peer session receiver is closed")?;
        }
        Ok::<(), Box<dyn Error>>(())
    };
    let (transfer_stats, _) = tokio::sync::watch::channel(TrackerTransferStats {
        downloaded: file.downloaded,
        uploaded: file.uploaded,
        left: file.left,
    });
    let (active_sessions, _) = tokio::sync::watch::channel(0);
    let service = run_peer_service(
        listener,
        info_hash,
        local_peer_id,
        None,
        None,
        file,
        max_message_length,
        handshake_timeout,
        message_timeout,
        max_inbound_sessions,
        accepted_sender,
        accepted_receiver,
        session_slots,
        transfer_stats,
        active_sessions,
        None,
        shutdown,
    );
    let (feed_result, service_result) = tokio::join!(feed_initial, service);
    feed_result?;
    service_result
}

#[allow(clippy::too_many_arguments)]
pub async fn run_peer_service(
    listener: &TcpListener,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    verified_metadata: Option<Vec<u8>>,
    file_manager: Option<std::sync::Arc<RuntimeDataManager>>,
    file: FileItem,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_scheduled_sessions: usize,
    accepted_sender: tokio::sync::mpsc::Sender<(SocketAddr, Handshake, PeerSession<PeerTransport>)>,
    accepted_receiver: tokio::sync::mpsc::Receiver<(
        SocketAddr,
        Handshake,
        PeerSession<PeerTransport>,
    )>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    transfer_stats: tokio::sync::watch::Sender<TrackerTransferStats>,
    active_sessions: tokio::sync::watch::Sender<usize>,
    peer_batches: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<PeerServiceResult, Box<dyn Error>> {
    let verified_metadata = verified_metadata.map(std::sync::Arc::<[u8]>::from);
    let shared = std::sync::Arc::new(tokio::sync::Mutex::new(
        SharedDownloadState::new_with_transfer_stats(
            file,
            verified_metadata,
            file_manager,
            transfer_stats,
        ),
    ));
    run_peer_service_with_shared_state(
        listener,
        info_hash,
        local_peer_id,
        None,
        shared,
        max_message_length,
        handshake_timeout,
        message_timeout,
        max_scheduled_sessions,
        accepted_sender,
        accepted_receiver,
        session_slots,
        active_sessions,
        peer_batches,
        None,
        None,
        shutdown,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_peer_service_with_shared_state(
    listener: &TcpListener,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_dht_port: Option<u16>,
    shared: std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_scheduled_sessions: usize,
    accepted_sender: tokio::sync::mpsc::Sender<(SocketAddr, Handshake, PeerSession<PeerTransport>)>,
    accepted_receiver: tokio::sync::mpsc::Receiver<(
        SocketAddr,
        Handshake,
        PeerSession<PeerTransport>,
    )>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    active_sessions: tokio::sync::watch::Sender<usize>,
    peer_batches: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
    dht_candidates: Option<tokio::sync::mpsc::Sender<SocketAddr>>,
    tracker_generation: Option<tokio::sync::watch::Receiver<u64>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<PeerServiceResult, Box<dyn Error>> {
    let (local_metadata_size, allow_pex, enable_v2) = {
        let state = shared.lock().await;
        (
            state
                .verified_metadata
                .as_ref()
                .map(|metadata| u64::try_from(metadata.len()))
                .transpose()?,
            !state.file_manager.file().metainfo.private,
            state.hybrid_v2_metainfo.is_some(),
        )
    };
    let accept_tracker_generation = tracker_generation.clone();
    let accept = async {
        accept_peer_sessions_until_shutdown(
            listener,
            info_hash,
            local_peer_id,
            local_metadata_size,
            local_dht_port,
            allow_pex,
            enable_v2,
            shared.as_ref(),
            max_message_length,
            handshake_timeout,
            message_timeout,
            accepted_sender,
            session_slots,
            accept_tracker_generation,
            shutdown.clone(),
        )
        .await
        .map_err(|error| error.to_string())
    };
    let schedule = run_peer_sessions(
        accepted_receiver,
        std::sync::Arc::clone(&shared),
        max_scheduled_sessions,
        active_sessions,
        peer_batches,
        dht_candidates,
        tracker_generation,
        shutdown.clone(),
    );

    let progress = report_download_progress(std::sync::Arc::clone(&shared), shutdown.clone());
    let (accepted_count, sessions, ()) = tokio::join!(accept, schedule, progress);

    Ok(PeerServiceResult {
        accepted_count: accepted_count.map_err(std::io::Error::other)?,
        sessions: sessions.map_err(|error| -> Box<dyn Error> { error.into() })?,
        shared,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn run_peer_service_with_routed_inbound(
    routed_peers: &mut tokio::sync::mpsc::Receiver<RoutedInboundPeer>,
    local_listen_port: u16,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_dht_port: Option<u16>,
    shared: std::sync::Arc<tokio::sync::Mutex<SharedDownloadState>>,
    max_message_length: usize,
    message_timeout: Duration,
    max_scheduled_sessions: usize,
    accepted_sender: tokio::sync::mpsc::Sender<(SocketAddr, Handshake, PeerSession<PeerTransport>)>,
    accepted_receiver: tokio::sync::mpsc::Receiver<(
        SocketAddr,
        Handshake,
        PeerSession<PeerTransport>,
    )>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    active_sessions: tokio::sync::watch::Sender<usize>,
    peer_batches: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
    dht_candidates: Option<tokio::sync::mpsc::Sender<SocketAddr>>,
    tracker_generation: Option<tokio::sync::watch::Receiver<u64>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<PeerServiceResult, Box<dyn Error>> {
    let (local_metadata_size, allow_pex, enable_v2) = {
        let state = shared.lock().await;
        (
            state
                .verified_metadata
                .as_ref()
                .map(|metadata| u64::try_from(metadata.len()))
                .transpose()?,
            !state.file_manager.file().metainfo.private,
            state.hybrid_v2_metainfo.is_some(),
        )
    };
    let accept_tracker_generation = tracker_generation.clone();
    let accept = async {
        accept_routed_peer_sessions_until_shutdown(
            routed_peers,
            info_hash,
            local_peer_id,
            local_metadata_size,
            local_listen_port,
            local_dht_port,
            allow_pex,
            enable_v2,
            shared.as_ref(),
            max_message_length,
            message_timeout,
            accepted_sender,
            session_slots,
            accept_tracker_generation,
            shutdown.clone(),
        )
        .await
        .map_err(|error| error.to_string())
    };
    let schedule = run_peer_sessions(
        accepted_receiver,
        std::sync::Arc::clone(&shared),
        max_scheduled_sessions,
        active_sessions,
        peer_batches,
        dht_candidates,
        tracker_generation,
        shutdown.clone(),
    );
    let progress = report_download_progress(std::sync::Arc::clone(&shared), shutdown.clone());
    let (accepted_count, sessions, ()) = tokio::join!(accept, schedule, progress);

    Ok(PeerServiceResult {
        accepted_count: accepted_count.map_err(std::io::Error::other)?,
        sessions: sessions.map_err(|error| -> Box<dyn Error> { error.into() })?,
        shared,
    })
}

#[cfg(test)]
mod tests;
