use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

use serde::Serialize;
use tokio::sync::{Mutex, watch};

use crate::dht::runtime::DhtRuntimeHandle;
use crate::file_manager::FileManager;
use crate::lsd::SharedLsdService;
use crate::peer::session::SharedDownloadState;
use crate::peer::transport::SharedUtpService;
use crate::torrent_runner::{
    PreparedTorrent, prepare_torrent_with_dht_handle_and_services, run_prepared_torrent,
};

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentTaskStatus {
    Running,
    Stopping,
    Stopped,
    Completed,
    Failed { error: String },
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct TorrentTaskSnapshot {
    pub id: String,
    pub status: TorrentTaskStatus,
}

struct TorrentTaskEntry {
    status: TorrentTaskStatus,
    shutdown: watch::Sender<bool>,
    _shutdown_receiver: watch::Receiver<bool>,
    shared_state: Arc<Mutex<SharedDownloadState>>,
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
        self.start_shared(id, shared_state, shutdown, task).await
    }

    pub async fn start_prepared(&self, prepared: PreparedTorrent) -> Result<String, String> {
        self.start_prepared_with(prepared, |prepared, shutdown| async move {
            run_prepared_torrent(prepared, shutdown)
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        })
        .await
    }

    async fn start_prepared_with<F, Fut>(
        &self,
        prepared: PreparedTorrent,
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
            .start_shared(id.clone(), shared_state, shutdown, move |_, shutdown| {
                let peer_listener = peer_listener.clone();
                let lsd_service = lsd_service.clone();
                async move {
                    let result = runner(prepared, shutdown).await;
                    peer_listener.unregister(&info_hash).await;
                    lsd_service.unregister(&info_hash).await;
                    result
                }
            })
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
        let peer_listener = self.peer_listener().await?;
        let lsd_service = self.lsd_service(&peer_listener).await?;
        let utp_service = self.utp_service(&peer_listener).await?;
        let prepared = prepare_torrent_with_dht_handle_and_services(
            source,
            download_directory,
            self.dht_runtime.clone(),
            peer_listener,
            Some(lsd_service),
            Some(utp_service),
        )
        .await
        .map_err(|error| error.to_string())?;
        self.start_prepared(prepared).await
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
        task: F,
    ) -> Result<(), String>
    where
        F: FnOnce(Arc<Mutex<SharedDownloadState>>, watch::Sender<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        {
            let mut tasks = self.tasks.lock().await;
            if matches!(
                tasks.get(&id).map(|entry| &entry.status),
                Some(TorrentTaskStatus::Running | TorrentTaskStatus::Stopping)
            ) {
                return Err("torrent task is already active".to_string());
            }
            tasks.insert(
                id.clone(),
                TorrentTaskEntry {
                    status: TorrentTaskStatus::Running,
                    shutdown: shutdown.clone(),
                    _shutdown_receiver: shutdown.subscribe(),
                    shared_state: Arc::clone(&shared_state),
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

    pub async fn stop(&self, id: &str) -> Result<(), String> {
        let (shutdown, shared_state) = {
            let mut tasks = self.tasks.lock().await;
            let entry = tasks
                .get_mut(id)
                .ok_or_else(|| "torrent task was not found".to_string())?;
            if entry.status != TorrentTaskStatus::Running {
                return Err("torrent task is not running".to_string());
            }
            entry.status = TorrentTaskStatus::Stopping;
            (entry.shutdown.clone(), Arc::clone(&entry.shared_state))
        };
        let persistence_snapshot = {
            let shared_state = shared_state.lock().await;
            shared_state.publish_transfer_stats();
            shared_state.persistence_snapshot()
        };
        let persistence_result = if let Some((runtime_data_manager, file)) = persistence_snapshot {
            runtime_data_manager
                .save_file_state(&file)
                .await
                .map_err(|error| format!("failed to checkpoint torrent state: {error}"))
        } else {
            Ok(())
        };
        let shutdown_result = shutdown
            .send(true)
            .map_err(|_| "torrent task shutdown receiver was dropped".to_string());
        persistence_result?;
        shutdown_result
    }

    pub async fn get(&self, id: &str) -> Option<TorrentTaskSnapshot> {
        self.tasks
            .lock()
            .await
            .get(id)
            .map(|entry| TorrentTaskSnapshot {
                id: id.to_string(),
                status: entry.status.clone(),
            })
    }

    pub async fn shared_state(&self, id: &str) -> Option<Arc<Mutex<SharedDownloadState>>> {
        self.tasks
            .lock()
            .await
            .get(id)
            .map(|entry| Arc::clone(&entry.shared_state))
    }

    pub async fn list(&self) -> Vec<TorrentTaskSnapshot> {
        let tasks = self.tasks.lock().await;
        let mut snapshots = tasks
            .iter()
            .map(|(id, entry)| TorrentTaskSnapshot {
                id: id.clone(),
                status: entry.status.clone(),
            })
            .collect::<Vec<_>>();
        snapshots.sort_by(|left, right| left.id.cmp(&right.id));
        snapshots
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_manager::{FileDownloadStatus, FileItem};
    use crate::metainfo::{Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo};
    use once_cell::sync::OnceCell;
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
            manager.list().await,
            vec![
                TorrentTaskSnapshot {
                    id: "first".to_string(),
                    status: TorrentTaskStatus::Running,
                },
                TorrentTaskSnapshot {
                    id: "second".to_string(),
                    status: TorrentTaskStatus::Running,
                },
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
                .start_prepared_with(prepared, |_, shutdown| async move {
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
}
