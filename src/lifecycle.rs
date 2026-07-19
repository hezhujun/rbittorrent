use std::error::Error;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

use crate::file_manager::FileItem;
use crate::peer::handshake::Handshake;
use crate::peer::session::{
    InboundPeerServiceResult, PeerSession, connect_peer_session,
    run_inbound_peer_service_with_channel,
};
use crate::tracker::request_param::TrackerRequestParam;
use crate::tracker::request_param::TrackerTransferStats;
use crate::tracker::response::{PeerInfo, TrackerResponse};
use crate::tracker::tracker_manager::{TrackerHttpClient, TrackerManager, TrackerSleeper};

pub struct Bep03LifecycleResult {
    pub latest_tracker_response: TrackerResponse,
    pub peer_service: InboundPeerServiceResult,
    pub outbound_failures: Vec<OutboundPeerFailure>,
}

#[derive(Debug)]
pub struct OutboundPeerFailure {
    pub peer: PeerInfo,
    pub error: String,
}

#[allow(clippy::too_many_arguments)]
async fn connect_tracker_peers(
    peers: Vec<PeerInfo>,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    local_verified_pieces: Vec<bool>,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_outbound_sessions: usize,
    connected: tokio::sync::mpsc::Sender<(std::net::SocketAddr, Handshake, PeerSession<TcpStream>)>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<Vec<OutboundPeerFailure>, String> {
    if max_outbound_sessions == 0 {
        return Err("outbound connection concurrency limit must be positive".to_string());
    }
    let mut failures = Vec::new();
    let mut pending = std::collections::VecDeque::new();
    for peer in peers {
        let port = peer.port;
        match peer.ip.parse() {
            Ok(ip) => pending.push_back((peer, std::net::SocketAddr::new(ip, port))),
            Err(error) => {
                let error = format!("invalid peer IP address: {error}");
                tracing::error!(peer_ip = %peer.ip, peer_port = peer.port, %error, "outbound peer failed");
                failures.push(OutboundPeerFailure { peer, error });
            }
        }
    }
    let verified = std::sync::Arc::new(local_verified_pieces);
    let mut tasks = tokio::task::JoinSet::new();
    while tasks.len() < max_outbound_sessions {
        let Some((peer, address)) = pending.pop_front() else {
            break;
        };
        spawn_outbound_connect(
            &mut tasks,
            peer,
            address,
            info_hash,
            local_peer_id,
            std::sync::Arc::clone(&verified),
            max_message_length,
            connection_timeout,
            handshake_timeout,
            message_timeout,
            connected.clone(),
            std::sync::Arc::clone(&session_slots),
            shutdown.clone(),
        );
    }
    while !tasks.is_empty() {
        let joined = tokio::select! {
            biased;
            _ = shutdown.changed() => {
                tasks.abort_all();
                break;
            }
            joined = tasks.join_next() => joined,
        };
        let Some(Ok((peer, result))) = joined else {
            continue;
        };
        match result {
            Ok(()) => {}
            Err(error) => {
                tracing::error!(peer_ip = %peer.ip, peer_port = peer.port, %error, "outbound peer failed");
                failures.push(OutboundPeerFailure { peer, error });
            }
        }
        if let Some((peer, address)) = pending.pop_front() {
            spawn_outbound_connect(
                &mut tasks,
                peer,
                address,
                info_hash,
                local_peer_id,
                std::sync::Arc::clone(&verified),
                max_message_length,
                connection_timeout,
                handshake_timeout,
                message_timeout,
                connected.clone(),
                std::sync::Arc::clone(&session_slots),
                shutdown.clone(),
            );
        }
    }
    Ok(failures)
}

#[allow(clippy::too_many_arguments)]
fn spawn_outbound_connect(
    tasks: &mut tokio::task::JoinSet<(PeerInfo, Result<(), String>)>,
    peer: PeerInfo,
    address: std::net::SocketAddr,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    verified: std::sync::Arc<Vec<bool>>,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    connected: tokio::sync::mpsc::Sender<(std::net::SocketAddr, Handshake, PeerSession<TcpStream>)>,
    session_slots: std::sync::Arc<tokio::sync::Semaphore>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    tasks.spawn(async move {
        let session_permit = tokio::select! {
            biased;
            _ = shutdown.changed() => return (peer, Ok(())),
            permit = session_slots.acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => return (peer, Ok(())),
            },
        };
        let permit = tokio::select! {
            biased;
            _ = shutdown.changed() => return (peer, Ok(())),
            permit = connected.reserve_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => return (peer, Ok(())),
            },
        };
        let result = tokio::select! {
            biased;
            _ = shutdown.changed() => return (peer, Ok(())),
            result = async {
                connect_peer_session(
                    &peer,
                    info_hash,
                    local_peer_id,
                    &verified,
                    max_message_length,
                    connection_timeout,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())
            } => result,
        };
        match result {
            Ok((remote_handshake, mut session)) => {
                session.set_admission_permit(session_permit);
                permit.send((address, remote_handshake, session));
                (peer, Ok(()))
            }
            Err(error) => (peer, Err(error)),
        }
    });
}

#[allow(clippy::too_many_arguments)]
pub async fn run_bep03_lifecycle<C, S>(
    tracker_manager: &TrackerManager<C>,
    sleeper: &S,
    tracker_tiers: Vec<Vec<String>>,
    started_trackers: std::collections::HashSet<String>,
    tracker_request: &TrackerRequestParam,
    initial_tracker_response: TrackerResponse,
    listener: &TcpListener,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    file: FileItem,
    max_message_length: usize,
    handshake_timeout: Duration,
    message_timeout: Duration,
    max_inbound_sessions: usize,
    max_outbound_sessions: usize,
    connection_timeout: Duration,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<Bep03LifecycleResult, Box<dyn Error>>
where
    C: TrackerHttpClient,
    S: TrackerSleeper,
{
    let tracker_peers = match &initial_tracker_response {
        TrackerResponse::Success(success) => success.peers.clone(),
        TrackerResponse::Failed(_) => Vec::new(),
    };
    let max_scheduled_sessions = max_inbound_sessions.saturating_add(max_outbound_sessions);
    let (accepted_sender, accepted_receiver) =
        tokio::sync::mpsc::channel(max_scheduled_sessions.max(1));
    let outbound_session_slots =
        std::sync::Arc::new(tokio::sync::Semaphore::new(max_outbound_sessions));
    let inbound_session_slots =
        std::sync::Arc::new(tokio::sync::Semaphore::new(max_inbound_sessions));
    let (transfer_stats_sender, transfer_stats_receiver) =
        tokio::sync::watch::channel(TrackerTransferStats {
            downloaded: tracker_request.downloaded,
            uploaded: tracker_request.uploaded,
            left: tracker_request.left,
        });
    let connector = tokio::spawn(connect_tracker_peers(
        tracker_peers,
        info_hash,
        local_peer_id,
        file.verified_pieces.clone(),
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        max_outbound_sessions,
        accepted_sender.clone(),
        outbound_session_slots,
        shutdown.subscribe(),
    ));
    let tracker = tracker_manager.run_periodic_announces(
        tracker_tiers,
        started_trackers,
        tracker_request,
        initial_tracker_response,
        sleeper,
        transfer_stats_receiver,
        shutdown.subscribe(),
    );
    let peers = run_inbound_peer_service_with_channel(
        listener,
        info_hash,
        local_peer_id,
        file,
        max_message_length,
        handshake_timeout,
        message_timeout,
        max_scheduled_sessions,
        accepted_sender,
        accepted_receiver,
        inbound_session_slots,
        transfer_stats_sender,
        shutdown.subscribe(),
    );
    tokio::pin!(tracker);
    tokio::pin!(peers);

    let (latest_tracker_response, peer_service) = tokio::select! {
        biased;
        tracker_result = &mut tracker => {
            let _ = shutdown.send(true);
            (tracker_result, peers.await)
        }
        peer_result = &mut peers => {
            let _ = shutdown.send(true);
            (tracker.await, peer_result)
        }
    };
    let outbound_failures = connector.await??;

    Ok(Bep03LifecycleResult {
        latest_tracker_response: latest_tracker_response?,
        peer_service: peer_service?,
        outbound_failures,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_manager::FileDownloadStatus;
    use crate::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
    use crate::tracker::response::TrackerResponseSuccessInfo;
    use once_cell::sync::OnceCell;
    use sha1::{Digest, Sha1};
    use std::sync::{Arc, Mutex};
    use url::Url;

    struct RecordingStoppedClient {
        urls: Arc<Mutex<Vec<Url>>>,
    }

    impl TrackerHttpClient for RecordingStoppedClient {
        fn get(
            &self,
            url: Url,
        ) -> impl std::future::Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            self.urls.lock().unwrap().push(url);
            async { Ok(b"d8:intervali30e5:peerslee".to_vec()) }
        }
    }

    struct PendingSleeper;

    impl TrackerSleeper for PendingSleeper {
        fn sleep(&self, _duration: Duration) -> impl std::future::Future<Output = ()> + Send {
            std::future::pending()
        }
    }

    #[tokio::test]
    async fn stopped_lifecycle_returns_both_tracker_and_peer_results() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = FileItem {
            id: "lifecycle".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                info: MetainfoContent {
                    name: "file.bin".to_string(),
                    piece_length: 1,
                    pieces: vec![Sha1::digest(b"x").into()],
                    file_info: MetainfoFile::File(MetainfoFileInfo { length: 1 }),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 1,
            downloaded: 0,
            uploaded: 0,
            left: 1,
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let request = TrackerRequestParam {
            info_hash: [1; 20],
            peer_id: [2; 20],
            ip: None,
            port: listener.local_addr().unwrap().port(),
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: None,
        };
        let initial = TrackerResponse::Success(TrackerResponseSuccessInfo {
            interval: 30,
            peers: vec![PeerInfo {
                peer_id: Some([3; 20]),
                ip: "not-an-ip".to_string(),
                port: 6881,
            }],
        });
        let tracker_urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingStoppedClient {
            urls: Arc::clone(&tracker_urls),
        });
        let (shutdown, _) = tokio::sync::watch::channel(true);

        let result = run_bep03_lifecycle(
            &manager,
            &PendingSleeper,
            vec![vec!["http://tracker.example/announce".to_string()]],
            std::collections::HashSet::from(["http://tracker.example/announce".to_string()]),
            &request,
            initial,
            &listener,
            [1; 20],
            [2; 20],
            file,
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            2,
            2,
            Duration::from_secs(1),
            shutdown,
        )
        .await
        .unwrap();

        assert!(matches!(
            result.latest_tracker_response,
            TrackerResponse::Success(_)
        ));
        assert_eq!(result.peer_service.accepted_count, 0);
        assert!(result.peer_service.sessions.is_empty());
        let tracker_urls = tracker_urls.lock().unwrap();
        assert_eq!(tracker_urls.len(), 1);
        assert!(
            tracker_urls[0]
                .query_pairs()
                .any(|(key, value)| key == "event" && value == "stopped")
        );
        assert_eq!(result.outbound_failures.len(), 1);
        assert!(
            result.outbound_failures[0]
                .error
                .starts_with("invalid peer IP address:")
        );
    }

    #[tokio::test]
    async fn outbound_connector_rejects_zero_concurrency_limit() {
        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let (connected, _receiver) = tokio::sync::mpsc::channel(1);
        let session_slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let result = connect_tracker_peers(
            Vec::new(),
            [1; 20],
            [2; 20],
            Vec::new(),
            64,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            0,
            connected,
            session_slots,
            shutdown,
        )
        .await;
        let error = match result {
            Ok(_) => panic!("zero concurrency limit must fail"),
            Err(error) => error,
        };

        assert_eq!(
            error.to_string(),
            "outbound connection concurrency limit must be positive"
        );
    }
}
