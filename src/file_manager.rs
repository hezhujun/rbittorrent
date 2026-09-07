use once_cell::sync::OnceCell;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom};

use crate::dht::runtime::{RoutingNodeSnapshot, RoutingNodeSnapshot6};
use crate::metainfo::{Metainfo, MetainfoFile, MetainfoV2};
use crate::peer::block::verify_piece_hash;
use crate::tracker::response::PeerInfo;

static TASK_STATE_WRITE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static V2_TASK_STATE_WRITE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static DHT_ROUTING_WRITE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PieceFileChunk {
    file_index: usize,
    file_offset: u64,
    length: u64,
}

impl PieceFileChunk {
    pub fn file_index(&self) -> usize {
        self.file_index
    }

    pub fn file_offset(&self) -> u64 {
        self.file_offset
    }

    pub fn length(&self) -> u64 {
        self.length
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerSource {
    Tracker,
    Explicit,
    Dht,
    SuccessfulConnection,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct CachedPeer {
    pub peer: PeerInfo,
    pub source: PeerSource,
    pub last_successful_at: Option<u64>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum FileDownloadStatus {
    Init,
    Downloading,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileItem {
    pub id: String,
    pub metainfo: Metainfo,
    pub metainfo_file_path: Option<String>,
    pub dir_path: Option<String>,

    pub status: FileDownloadStatus,
    pub total_size: u64,
    pub downloaded: u64,
    pub uploaded: u64,
    pub left: u64,
    #[serde(default)]
    pub selected_pieces: Vec<bool>,
    pub finished_pieces: Vec<bool>,
    pub verified_pieces: Vec<bool>,

    // 1s 内下载速度
    pub download_speed: u64,
    // 1s 内上传速度
    pub upload_speed: u64,

    #[serde(skip)]
    pub piece_to_files_map: OnceCell<HashMap<u64, Vec<PieceFileChunk>>>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct V2FileItem {
    pub id: String,
    pub info_hash: [u8; 32],
    pub metainfo: MetainfoV2,
    pub download_directory: PathBuf,
    pub status: FileDownloadStatus,
    pub total_size: u64,
    pub downloaded: u64,
    pub uploaded: u64,
    pub left: u64,
    pub selected_pieces: Vec<bool>,
    pub finished_pieces: Vec<bool>,
    pub verified_pieces: Vec<bool>,
}

impl V2FileItem {
    pub fn is_partial_seed(&self) -> bool {
        is_partial_seed(self.left, &self.selected_pieces)
    }

    pub fn new(
        metainfo: MetainfoV2,
        info_hash: [u8; 32],
        download_directory: PathBuf,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let total_size = metainfo
            .info
            .files
            .iter()
            .try_fold(0_u64, |total, file| total.checked_add(file.length))
            .ok_or("v2 torrent total length overflow")?;
        let piece_count = metainfo.piece_count();
        Ok(Self {
            id: hex::encode(info_hash),
            info_hash,
            metainfo,
            download_directory,
            status: if total_size == 0 {
                FileDownloadStatus::Completed
            } else {
                FileDownloadStatus::Init
            },
            total_size,
            downloaded: 0,
            uploaded: 0,
            left: total_size,
            selected_pieces: vec![true; piece_count],
            finished_pieces: vec![false; piece_count],
            verified_pieces: vec![false; piece_count],
        })
    }
}

pub struct V2FileManager {
    file: V2FileItem,
    state_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
struct V2ResumeState {
    info_hash: [u8; 32],
    total_size: u64,
    downloaded: u64,
    uploaded: u64,
    selected_pieces: Vec<bool>,
    finished_pieces: Vec<bool>,
    verified_pieces: Vec<bool>,
}

impl V2FileManager {
    pub fn new(file: V2FileItem) -> Self {
        Self {
            file,
            state_path: None,
        }
    }

    pub fn file(&self) -> &V2FileItem {
        &self.file
    }

    pub(crate) fn checkpoint_copy(&self) -> Self {
        Self {
            file: self.file.clone(),
            state_path: self.state_path.clone(),
        }
    }

    pub async fn enable_persistence(
        &mut self,
        state_directory: impl AsRef<Path>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let path = state_directory
            .as_ref()
            .join(format!("{}.v2.json", self.file.id));
        match tokio::fs::read(&path).await {
            Ok(data) => {
                let state: V2ResumeState = serde_json::from_slice(&data)?;
                self.restore_state(state)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        self.state_path = Some(path);
        Ok(())
    }

    fn restore_state(&mut self, state: V2ResumeState) -> Result<(), Box<dyn std::error::Error>> {
        let piece_count = self.file.metainfo.piece_count();
        if state.info_hash != self.file.info_hash || state.total_size != self.file.total_size {
            return Err("v2 resume state identity does not match metainfo".into());
        }
        if state.selected_pieces.len() != piece_count
            || state.finished_pieces.len() != piece_count
            || state.verified_pieces.len() != piece_count
        {
            return Err("v2 resume state piece count does not match metainfo".into());
        }
        self.file.downloaded = state.downloaded;
        self.file.uploaded = state.uploaded;
        self.file.selected_pieces = state.selected_pieces;
        self.file.finished_pieces = state.finished_pieces;
        self.file.verified_pieces = state.verified_pieces;
        Ok(())
    }

    pub async fn persist_state(&self) -> Result<(), Box<dyn std::error::Error>> {
        let Some(path) = &self.state_path else {
            return Ok(());
        };
        let _write_guard = V2_TASK_STATE_WRITE_LOCK.lock().await;
        let directory = path
            .parent()
            .ok_or("v2 resume state path has no parent directory")?;
        tokio::fs::create_dir_all(directory).await?;
        let state = V2ResumeState {
            info_hash: self.file.info_hash,
            total_size: self.file.total_size,
            downloaded: self.file.downloaded,
            uploaded: self.file.uploaded,
            selected_pieces: self.file.selected_pieces.clone(),
            finished_pieces: self.file.finished_pieces.clone(),
            verified_pieces: self.file.verified_pieces.clone(),
        };
        let temporary = path.with_extension("json.tmp");
        tokio::fs::write(&temporary, serde_json::to_vec_pretty(&state)?).await?;
        tokio::fs::rename(temporary, path).await?;
        Ok(())
    }

    pub async fn resume_from_disk(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let verified = FileManager::verify_existing_v2_pieces(
            &self.file.metainfo,
            &self.file.download_directory,
        )
        .await?;
        let verified_bytes = verified
            .iter()
            .enumerate()
            .filter(|(_, verified)| **verified)
            .try_fold(0_u64, |total, (piece_index, _)| {
                let length = self
                    .file
                    .metainfo
                    .piece_location(piece_index)
                    .expect("verified piece indices always have a location")
                    .length;
                total.checked_add(length)
            })
            .ok_or("verified v2 byte count overflow")?;
        self.file.finished_pieces.clone_from(&verified);
        self.file.verified_pieces = verified;
        self.file.left = self.file.total_size.saturating_sub(verified_bytes);
        self.file.status = if self.file.left == 0 {
            FileDownloadStatus::Completed
        } else if verified_bytes > 0 {
            FileDownloadStatus::Downloading
        } else {
            FileDownloadStatus::Init
        };
        self.persist_state().await?;
        Ok(())
    }

    pub async fn verify_and_write_piece(
        &mut self,
        piece_index: usize,
        piece: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let selected = *self
            .file
            .selected_pieces
            .get(piece_index)
            .ok_or("piece index out of range")?;
        if !selected {
            return Err("piece is not selected for download".into());
        }
        if self.file.finished_pieces[piece_index] || self.file.verified_pieces[piece_index] {
            return Err("piece is already completed".into());
        }
        FileManager::verify_and_write_v2_piece(
            &self.file.metainfo,
            &self.file.download_directory,
            piece_index,
            piece,
        )
        .await?;
        let piece_length = u64::try_from(piece.len())?;
        self.file.downloaded = self
            .file
            .downloaded
            .checked_add(piece_length)
            .ok_or("downloaded byte count overflow")?;
        self.file.left = self
            .file
            .left
            .checked_sub(piece_length)
            .ok_or("piece length exceeds bytes left")?;
        self.file.finished_pieces[piece_index] = true;
        self.file.verified_pieces[piece_index] = true;
        self.file.status = if self.file.verified_pieces.iter().all(|verified| *verified) {
            FileDownloadStatus::Completed
        } else {
            FileDownloadStatus::Downloading
        };
        self.persist_state().await?;
        Ok(())
    }
}

impl std::ops::Deref for V2FileManager {
    type Target = V2FileItem;

    fn deref(&self) -> &Self::Target {
        &self.file
    }
}

impl std::ops::DerefMut for V2FileManager {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.file
    }
}

impl FileItem {
    pub fn is_partial_seed(&self) -> bool {
        is_partial_seed(self.left, &self.selected_pieces)
    }

    pub fn get_path(&self) -> Option<PathBuf> {
        self.dir_path.as_deref().map(PathBuf::from)
    }

    fn migrate_missing_piece_selection(&mut self) {
        if self.selected_pieces.is_empty() && !self.metainfo.info.pieces.is_empty() {
            self.selected_pieces = vec![true; self.metainfo.info.pieces.len()];
        }
    }

    fn piece_size(&self, piece_index: usize) -> u64 {
        let piece_length = self.metainfo.info.piece_length as u64;
        let piece_start = (piece_index as u64).saturating_mul(piece_length);
        self.total_size
            .saturating_sub(piece_start)
            .min(piece_length)
    }

    pub fn selected_total_bytes(&self) -> u64 {
        self.selected_pieces
            .iter()
            .enumerate()
            .filter(|(_, selected)| **selected)
            .map(|(index, _)| self.piece_size(index))
            .sum()
    }

    pub fn selected_verified_bytes(&self) -> u64 {
        self.selected_pieces
            .iter()
            .zip(&self.verified_pieces)
            .enumerate()
            .filter(|(_, (selected, verified))| **selected && **verified)
            .map(|(index, _)| self.piece_size(index))
            .sum()
    }

    pub fn refresh_selection_progress(&mut self) {
        self.left = self
            .selected_total_bytes()
            .saturating_sub(self.selected_verified_bytes());
        self.status = if self.left == 0 {
            FileDownloadStatus::Completed
        } else if self.status == FileDownloadStatus::Completed {
            FileDownloadStatus::Downloading
        } else {
            self.status.clone()
        };
    }
}

fn is_partial_seed(left: u64, selected_pieces: &[bool]) -> bool {
    left == 0
        && selected_pieces.iter().any(|selected| *selected)
        && selected_pieces.iter().any(|selected| !selected)
}

impl FileItem {
    /// 初始化 piece_to_files_map
    /// 根据 metainfo 中的文件信息构建 piece 到文件的映射
    pub fn init_piece_to_files_map(&self) {
        if self.piece_to_files_map.get().is_some() {
            return; // 已经初始化过了
        }

        let map = self.build_piece_to_files_map();
        let _ = self.piece_to_files_map.set(map);
    }

    /// 构建 piece 到文件的映射
    /// 返回 piece index 到文件片段列表的映射。
    fn build_piece_to_files_map(&self) -> HashMap<u64, Vec<PieceFileChunk>> {
        let mut map = HashMap::new();
        let piece_length = self.metainfo.info.piece_length as u64;

        match &self.metainfo.info.file_info {
            crate::metainfo::MetainfoFile::File(file_info) => {
                // 单文件模式
                let total_pieces = file_info.length.div_ceil(piece_length);
                for piece_idx in 0..total_pieces {
                    let piece_offset = piece_idx * piece_length;
                    let length = if piece_offset + piece_length > file_info.length {
                        file_info.length - piece_offset
                    } else {
                        piece_length
                    };
                    map.insert(
                        piece_idx,
                        vec![PieceFileChunk {
                            file_index: 0,
                            file_offset: piece_offset,
                            length,
                        }],
                    );
                }
            }
            crate::metainfo::MetainfoFile::Directory(dir_info) => {
                // 多文件模式
                let mut current_piece = 0u64;
                let mut piece_offset_in_file = 0u64;

                for (file_idx, file) in dir_info.files.iter().enumerate() {
                    let mut remaining_file_length = file.length;
                    let mut file_offset = 0u64;

                    while remaining_file_length > 0 {
                        let piece_remaining = piece_length - piece_offset_in_file;
                        let chunk_length = remaining_file_length.min(piece_remaining);

                        map.entry(current_piece)
                            .or_insert_with(Vec::new)
                            .push(PieceFileChunk {
                                file_index: file_idx,
                                file_offset,
                                length: chunk_length,
                            });

                        file_offset += chunk_length;
                        remaining_file_length -= chunk_length;
                        piece_offset_in_file += chunk_length;

                        if piece_offset_in_file >= piece_length {
                            current_piece += 1;
                            piece_offset_in_file = 0;
                        }
                    }
                }
            }
        }

        map
    }
}

impl Metainfo {
    pub fn get_file_path(&self, file_idx: usize) -> Option<PathBuf> {
        match &self.info.file_info {
            MetainfoFile::File(_) => {
                if file_idx != 0 {
                    return None;
                }
                Some(PathBuf::from(self.info.name.clone()))
            }
            MetainfoFile::Directory(inner) => {
                if file_idx >= inner.files.len() {
                    return None;
                }
                let file_info = &inner.files[file_idx];
                let mut path = PathBuf::from(self.info.name.clone());
                path.extend(&file_info.path);
                Some(path)
            }
        }
    }
}

impl FileItem {
    pub fn get_file_relative_path(&self, file_idx: usize) -> Option<PathBuf> {
        self.metainfo.get_file_path(file_idx)
    }

    pub fn get_file_absolute_path(&self, file_idx: usize) -> Option<PathBuf> {
        match &self.dir_path {
            Some(dir_path) => self
                .get_file_relative_path(file_idx)
                .map(|path| Path::new(&dir_path).join(path)),
            None => None,
        }
    }
}

pub struct RuntimeDataManager {
    pub data_path: String,
    pub files: HashMap<String, FileItem>,
}

impl RuntimeDataManager {
    pub fn new(data_path: String) -> Self {
        Self {
            data_path,
            files: HashMap::new(),
        }
    }

    pub async fn load_data(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let data = match tokio::fs::read(&self.data_path).await {
            Ok(data) => data,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.files.clear();
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        let mut files: HashMap<String, FileItem> = serde_json::from_slice(&data)?;
        for file in files.values_mut() {
            file.migrate_missing_piece_selection();
        }
        self.files = files;
        Ok(())
    }

    pub async fn save_data(&self) -> Result<(), Box<dyn std::error::Error>> {
        let _write_guard = TASK_STATE_WRITE_LOCK.lock().await;
        let path = Path::new(&self.data_path);
        let state_directory = path
            .parent()
            .ok_or("file manager data path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;
        let data = serde_json::to_vec_pretty(&self.files)?;
        let temporary_path = path.with_extension("json.tmp");
        tokio::fs::write(&temporary_path, data).await?;
        tokio::fs::rename(temporary_path, path).await?;
        Ok(())
    }

    pub async fn save_file_state(&self, file: &FileItem) -> Result<(), Box<dyn std::error::Error>> {
        let _write_guard = TASK_STATE_WRITE_LOCK.lock().await;
        let mut files: HashMap<String, FileItem> = match tokio::fs::read(&self.data_path).await {
            Ok(data) => serde_json::from_slice(&data)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(error) => return Err(error.into()),
        };
        files.insert(file.id.clone(), file.clone());

        let manifest_path = Path::new(&self.data_path);
        let state_directory = manifest_path
            .parent()
            .ok_or("file manager data path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;
        let manifest_temporary = manifest_path.with_extension("json.tmp");
        tokio::fs::write(&manifest_temporary, serde_json::to_vec_pretty(&files)?).await?;
        tokio::fs::rename(manifest_temporary, manifest_path).await?;

        let download_directory = file.dir_path.as_deref().ok_or("dir path is none")?;
        let task_path =
            Path::new(download_directory).join(format!("{}.rbittorrent", file.metainfo.info.name));
        let task_temporary = task_path.with_extension("rbittorrent.tmp");
        tokio::fs::write(&task_temporary, serde_json::to_vec_pretty(file)?).await?;
        tokio::fs::rename(task_temporary, task_path).await?;
        Ok(())
    }

    pub fn metadata_path(&self, info_hash: [u8; 20]) -> PathBuf {
        let state_directory = Path::new(&self.data_path)
            .parent()
            .unwrap_or_else(|| Path::new(""));
        state_directory.join(format!("{}.metadata", hex::encode(info_hash)))
    }

    pub fn peers_path(&self, info_hash: [u8; 20]) -> PathBuf {
        let state_directory = Path::new(&self.data_path)
            .parent()
            .unwrap_or_else(|| Path::new(""));
        state_directory.join(format!("{}.peers.json", hex::encode(info_hash)))
    }

    pub fn dht_routing_path(&self) -> PathBuf {
        let state_directory = Path::new(&self.data_path)
            .parent()
            .unwrap_or_else(|| Path::new(""));
        state_directory.join("dht-routing.json")
    }

    pub fn dht_routing6_path(&self) -> PathBuf {
        let state_directory = Path::new(&self.data_path)
            .parent()
            .unwrap_or_else(|| Path::new(""));
        state_directory.join("dht-routing6.json")
    }

    pub async fn save_dht_routing_snapshot(
        &self,
        snapshot: &[RoutingNodeSnapshot],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let _write_guard = DHT_ROUTING_WRITE_LOCK.lock().await;
        let snapshot = Self::normalize_dht_routing_snapshot(snapshot.to_vec())?;
        let path = self.dht_routing_path();
        let state_directory = path
            .parent()
            .ok_or("DHT routing snapshot path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;

        let temporary_path = path.with_extension("routing.tmp");
        tokio::fs::write(&temporary_path, serde_json::to_vec_pretty(&snapshot)?).await?;
        tokio::fs::rename(&temporary_path, &path).await?;
        Ok(path)
    }

    pub async fn load_dht_routing_snapshot(
        &self,
    ) -> Result<Vec<RoutingNodeSnapshot>, Box<dyn std::error::Error>> {
        let encoded = match tokio::fs::read(self.dht_routing_path()).await {
            Ok(encoded) => encoded,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let snapshot: Vec<RoutingNodeSnapshot> = serde_json::from_slice(&encoded)?;
        Self::normalize_dht_routing_snapshot(snapshot)
    }

    fn normalize_dht_routing_snapshot(
        mut snapshot: Vec<RoutingNodeSnapshot>,
    ) -> Result<Vec<RoutingNodeSnapshot>, Box<dyn std::error::Error>> {
        let mut node_ids = HashSet::new();
        let mut addresses = HashSet::new();
        for node in &snapshot {
            if node.address.port() == 0 {
                return Err("DHT routing node port must be positive".into());
            }
            if !node_ids.insert(node.id) {
                return Err("DHT routing snapshot contains duplicate node ID".into());
            }
            if !addresses.insert(node.address) {
                return Err("DHT routing snapshot contains duplicate node address".into());
            }
        }
        snapshot.sort_by_key(|node| (node.id, node.address));
        Ok(snapshot)
    }

    pub async fn save_dht_routing_snapshot6(
        &self,
        snapshot: &[RoutingNodeSnapshot6],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let _write_guard = DHT_ROUTING_WRITE_LOCK.lock().await;
        let snapshot = Self::normalize_dht_routing_snapshot6(snapshot.to_vec())?;
        let path = self.dht_routing6_path();
        let state_directory = path
            .parent()
            .ok_or("IPv6 DHT routing snapshot path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;
        let temporary_path = path.with_extension("routing.tmp");
        tokio::fs::write(&temporary_path, serde_json::to_vec_pretty(&snapshot)?).await?;
        tokio::fs::rename(&temporary_path, &path).await?;
        Ok(path)
    }

    pub async fn load_dht_routing_snapshot6(
        &self,
    ) -> Result<Vec<RoutingNodeSnapshot6>, Box<dyn std::error::Error>> {
        let encoded = match tokio::fs::read(self.dht_routing6_path()).await {
            Ok(encoded) => encoded,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let snapshot: Vec<RoutingNodeSnapshot6> = serde_json::from_slice(&encoded)?;
        Self::normalize_dht_routing_snapshot6(snapshot)
    }

    fn normalize_dht_routing_snapshot6(
        mut snapshot: Vec<RoutingNodeSnapshot6>,
    ) -> Result<Vec<RoutingNodeSnapshot6>, Box<dyn std::error::Error>> {
        let mut node_ids = HashSet::new();
        let mut addresses = HashSet::new();
        for node in &snapshot {
            if node.address.port() == 0 {
                return Err("IPv6 DHT routing node port must be positive".into());
            }
            if !node_ids.insert(node.id) {
                return Err("IPv6 DHT routing snapshot contains duplicate node ID".into());
            }
            if !addresses.insert(node.address) {
                return Err("IPv6 DHT routing snapshot contains duplicate node address".into());
            }
        }
        snapshot.sort_by_key(|node| (node.id, node.address));
        Ok(snapshot)
    }

    pub async fn load_peers(
        &self,
        info_hash: [u8; 20],
    ) -> Result<Vec<CachedPeer>, Box<dyn std::error::Error>> {
        let encoded = match tokio::fs::read(self.peers_path(info_hash)).await {
            Ok(encoded) => encoded,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let peers: Vec<CachedPeer> = serde_json::from_slice(&encoded)?;
        Self::normalize_cached_peers(peers)
    }

    pub async fn save_peers(
        &self,
        info_hash: [u8; 20],
        peers: &[CachedPeer],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let peers = Self::normalize_cached_peers(peers.to_vec())?;
        let path = self.peers_path(info_hash);
        let state_directory = path
            .parent()
            .ok_or("peer cache path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;

        let temporary_path = path.with_extension("peers.tmp");
        let encoded = serde_json::to_vec_pretty(&peers)?;
        tokio::fs::write(&temporary_path, encoded).await?;
        tokio::fs::rename(&temporary_path, &path).await?;
        Ok(path)
    }

    pub async fn record_successful_peer(
        &self,
        info_hash: [u8; 20],
        peer: PeerInfo,
        successful_at: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut peers = self.load_peers(info_hash).await?;
        peers.push(CachedPeer {
            peer,
            source: PeerSource::SuccessfulConnection,
            last_successful_at: Some(successful_at),
        });
        self.save_peers(info_hash, &peers).await?;
        Ok(())
    }

    fn normalize_cached_peers(
        peers: Vec<CachedPeer>,
    ) -> Result<Vec<CachedPeer>, Box<dyn std::error::Error>> {
        let mut unique = Vec::<CachedPeer>::new();
        let mut indices = HashMap::<(IpAddr, u16), usize>::new();
        for cached in peers {
            if cached.peer.port == 0 {
                return Err("cached peer port must be positive".into());
            }
            let ip: IpAddr = cached
                .peer
                .ip
                .parse()
                .map_err(|_| "cached peer IP address is invalid")?;
            let key = (ip, cached.peer.port);
            if let Some(index) = indices.get(&key).copied() {
                let existing = &mut unique[index];
                if existing.peer.peer_id.is_none() {
                    existing.peer.peer_id = cached.peer.peer_id;
                }
                existing.last_successful_at =
                    existing.last_successful_at.max(cached.last_successful_at);
            } else {
                indices.insert(key, unique.len());
                unique.push(cached);
            }
        }
        Ok(unique)
    }

    pub async fn load_metadata(
        &self,
        info_hash: [u8; 20],
    ) -> Result<Option<Vec<u8>>, Box<dyn std::error::Error>> {
        let metadata = match tokio::fs::read(self.metadata_path(info_hash)).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        Self::verify_metadata(&metadata, info_hash)?;
        Ok(Some(metadata))
    }

    pub async fn save_metadata(
        &self,
        info_hash: [u8; 20],
        metadata: &[u8],
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        Self::verify_metadata(metadata, info_hash)?;
        let path = self.metadata_path(info_hash);
        let state_directory = path
            .parent()
            .ok_or("metadata cache path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;

        let temporary_path = path.with_extension("metadata.tmp");
        tokio::fs::write(&temporary_path, metadata).await?;
        tokio::fs::rename(&temporary_path, &path).await?;
        Ok(path)
    }

    fn verify_metadata(
        metadata: &[u8],
        expected_info_hash: [u8; 20],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let actual_info_hash: [u8; 20] = Sha1::digest(metadata).into();
        if actual_info_hash != expected_info_hash {
            return Err("cached metadata does not match the expected info hash".into());
        }
        Ok(())
    }
}

impl RuntimeDataManager {
    pub async fn add_file(&mut self, mut file: FileItem) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(restored) = self.files.get(&file.id) {
            Self::validate_restored_file(&file, restored)?;
            let (changed, updated) = {
                let restored = self
                    .files
                    .get_mut(&file.id)
                    .ok_or("restored task disappeared during selection merge")?;
                let changed = Self::merge_piece_selection(restored, &file.selected_pieces)?;
                (changed, restored.clone())
            };
            if changed {
                self.save_file_state(&updated).await?;
            }
            return Ok(());
        }

        let dir_path = match &file.dir_path {
            Some(dir_path) => dir_path,
            None => {
                return Err("dir path is none".into());
            }
        };

        let dir = Path::new(dir_path);

        // 创建下载目录
        if !dir.exists() {
            tokio::fs::create_dir_all(&dir).await?;
        }

        if !dir.is_dir() {
            return Err("dir path is not a directory".into());
        }

        let download_info_filename = format!("{}.rbittorrent", file.metainfo.info.name);
        let download_info_path = dir.join(&download_info_filename);
        if download_info_path.exists() {
            let buffer = tokio::fs::read(&download_info_path).await?;
            let file_item: Result<FileItem, serde_json::Error> = serde_json::from_slice(&buffer);
            match file_item {
                Ok(mut file_item) => {
                    file_item.migrate_missing_piece_selection();
                    if file_item.id != file.id {
                        return Err("file id not match".into());
                    }
                    Self::validate_restored_file(&file, &file_item)?;
                    Self::merge_piece_selection(&mut file_item, &file.selected_pieces)?;
                    file = file_item;
                }
                Err(_e) => {}
            }
        }

        self.files.insert(file.id.clone(), file.clone());
        self.save_file_state(&file).await?;
        Ok(())
    }

    fn merge_piece_selection(
        file: &mut FileItem,
        requested_selection: &[bool],
    ) -> Result<bool, Box<dyn std::error::Error>> {
        if file.selected_pieces.len() != requested_selection.len() {
            return Err("selected piece counts must match when merging tasks".into());
        }
        let mut changed = false;
        for (selected, requested) in file.selected_pieces.iter_mut().zip(requested_selection) {
            if *requested && !*selected {
                *selected = true;
                changed = true;
            }
        }
        if changed {
            file.refresh_selection_progress();
        }
        Ok(changed)
    }

    fn validate_restored_file(
        current: &FileItem,
        restored: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if restored.id != current.id {
            return Err("restored file info hash does not match".into());
        }
        if restored.metainfo.info != current.metainfo.info {
            return Err("restored file metadata does not match".into());
        }
        if restored.dir_path != current.dir_path {
            return Err("restored file download directory does not match".into());
        }
        if restored.total_size != current.total_size {
            return Err("restored file total size does not match".into());
        }
        let piece_count = current.metainfo.info.pieces.len();
        if restored.selected_pieces.len() != piece_count
            || restored.finished_pieces.len() != piece_count
            || restored.verified_pieces.len() != piece_count
        {
            return Err("restored file piece state length does not match metadata".into());
        }
        if restored.finished_pieces != restored.verified_pieces {
            return Err("restored finished and verified piece states differ".into());
        }

        let expected_left = restored
            .selected_total_bytes()
            .saturating_sub(restored.selected_verified_bytes());
        if restored.left != expected_left {
            return Err("restored left bytes do not match verified pieces".into());
        }
        Ok(())
    }

    pub async fn remove_file(&mut self, file_id: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.files.remove(file_id);
        let _write_guard = TASK_STATE_WRITE_LOCK.lock().await;
        let path = Path::new(&self.data_path);
        let mut files: HashMap<String, FileItem> = match tokio::fs::read(path).await {
            Ok(data) => serde_json::from_slice(&data)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        if files.remove(file_id).is_none() {
            return Ok(());
        }
        let state_directory = path
            .parent()
            .ok_or("file manager data path has no parent directory")?;
        tokio::fs::create_dir_all(state_directory).await?;
        let temporary_path = path.with_extension("json.tmp");
        tokio::fs::write(&temporary_path, serde_json::to_vec_pretty(&files)?).await?;
        tokio::fs::rename(temporary_path, path).await?;
        Ok(())
    }
}

pub struct FileManager {
    file: FileItem,
}

fn v2_file_path(
    download_directory: &Path,
    components: &[String],
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    if components.iter().any(|component| {
        component.is_empty()
            || component == "."
            || component == ".."
            || component.contains('/')
            || component.contains('\\')
            || component.contains('\0')
    }) {
        return Err("v2 file path contains an unsafe component".into());
    }
    Ok(components
        .iter()
        .fold(download_directory.to_path_buf(), |path, component| {
            path.join(component)
        }))
}

impl FileManager {
    pub fn new(file: FileItem) -> Self {
        Self { file }
    }

    pub fn file(&self) -> &FileItem {
        &self.file
    }

    pub fn file_mut(&mut self) -> &mut FileItem {
        &mut self.file
    }

    pub async fn read_piece_from_file(
        file: &FileItem,
        piece_idx: u64,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        if piece_idx >= file.metainfo.info.pieces.len() as u64 {
            return Err("piece index out of range".into());
        }
        if file.dir_path.is_none() {
            return Err("dir path is none".into());
        }
        match &file.metainfo.info.file_info {
            MetainfoFile::File(inner) => {
                let piece_size = if piece_idx == file.metainfo.info.pieces.len() as u64 - 1 {
                    inner.length
                        - (file.metainfo.info.pieces.len() - 1) as u64
                            * file.metainfo.info.piece_length as u64
                } else {
                    file.metainfo.info.piece_length as u64
                };

                let file_offset = piece_idx * file.metainfo.info.piece_length as u64;
                if let Some(file_path) = file.get_file_absolute_path(0) {
                    let mut file = tokio::fs::File::options()
                        .read(true)
                        .open(file_path)
                        .await?;
                    file.seek(SeekFrom::Start(file_offset)).await?;
                    let mut buf = vec![0; piece_size as usize];
                    file.read_exact(&mut buf).await?;
                    Ok(buf)
                } else {
                    Err("file path is none".into())
                }
            }
            MetainfoFile::Directory(inner) => {
                file.init_piece_to_files_map();
                let piece_to_files_map = file
                    .piece_to_files_map
                    .get()
                    .ok_or("piece to files map is none")?;
                let chunks = piece_to_files_map
                    .get(&piece_idx)
                    .ok_or("piece index out of range")?;
                let mut piece_offset = 0u64;
                let piece_size = chunks.iter().map(PieceFileChunk::length).sum::<u64>();
                let mut piece = vec![0; usize::try_from(piece_size)?];
                for chunk in chunks {
                    if chunk.file_index >= inner.files.len() {
                        return Err("file index out of range".into());
                    }
                    let file_info = &inner.files[chunk.file_index];
                    if file_info.attributes.padding {
                        piece_offset += chunk.length;
                    } else if let Some(file_path) = file.get_file_absolute_path(chunk.file_index) {
                        let mut file = tokio::fs::File::options()
                            .read(true)
                            .open(file_path)
                            .await?;
                        file.seek(SeekFrom::Start(chunk.file_offset)).await?;
                        file.read_exact(
                            &mut piece
                                [piece_offset as usize..(piece_offset + chunk.length) as usize],
                        )
                        .await?;
                        piece_offset += chunk.length;
                    } else {
                        return Err("file path is none".into());
                    }
                }
                Ok(piece[0..piece_offset as usize].to_vec())
            }
        }
    }

    pub async fn write_piece_to_file(
        file: &mut FileItem,
        piece_idx: u64,
        piece: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        if piece_idx >= file.metainfo.info.pieces.len() as u64 {
            return Err("piece index out of range".into());
        }
        if file.dir_path.is_none() {
            return Err("dir path is none".into());
        }
        match &file.metainfo.info.file_info {
            MetainfoFile::File(inner) => {
                if piece_idx == file.metainfo.info.pieces.len() as u64 - 1 {
                    let expect_size = inner.length
                        - (file.metainfo.info.pieces.len() - 1) as u64
                            * file.metainfo.info.piece_length as u64;
                    if piece.len() as u64 != expect_size {
                        return Err("piece length not match".into());
                    }
                } else {
                    if piece.len() as u64 != file.metainfo.info.piece_length as u64 {
                        return Err("piece length not match".into());
                    }
                }

                let file_offset = piece_idx * file.metainfo.info.piece_length as u64;
                if let Some(file_path) = file.get_file_absolute_path(0) {
                    let mut file = tokio::fs::File::options()
                        .write(true)
                        .create(true)
                        .truncate(false)
                        .open(file_path)
                        .await?;
                    file.seek(SeekFrom::Start(file_offset)).await?;
                    file.write_all(piece).await?;
                    file.flush().await?;
                } else {
                    return Err("file path is none".into());
                }
            }
            MetainfoFile::Directory(inner) => {
                file.init_piece_to_files_map();
                let piece_to_files_map = file
                    .piece_to_files_map
                    .get()
                    .ok_or("piece to files map is none")?;
                let mut piece_offset = 0u64;
                for chunk in piece_to_files_map
                    .get(&piece_idx)
                    .ok_or("piece index out of range")?
                {
                    if chunk.file_index >= inner.files.len() {
                        return Err("file index out of range".into());
                    }
                    let file_info = &inner.files[chunk.file_index];
                    if file_info.attributes.padding {
                        piece_offset += chunk.length;
                    } else if let Some(file_path) = file.get_file_absolute_path(chunk.file_index) {
                        if let Some(parent) = file_path.parent() {
                            tokio::fs::create_dir_all(parent).await?;
                        }
                        let mut file = tokio::fs::File::options()
                            .write(true)
                            .create(true)
                            .truncate(false)
                            .open(file_path)
                            .await?;
                        file.seek(SeekFrom::Start(chunk.file_offset)).await?;
                        file.write_all(
                            &piece[piece_offset as usize..(piece_offset + chunk.length) as usize],
                        )
                        .await?;
                        piece_offset += chunk.length;
                    } else {
                        return Err("file path is none".into());
                    }
                }
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn materialize_symlinks(file: &FileItem) -> Result<(), Box<dyn std::error::Error>> {
        let MetainfoFile::Directory(directory) = &file.metainfo.info.file_info else {
            return Ok(());
        };
        let download_directory = file.dir_path.as_deref().ok_or("dir path is none")?;
        let torrent_root = Path::new(download_directory).join(&file.metainfo.info.name);

        for entry in directory
            .files
            .iter()
            .filter(|entry| entry.attributes.symlink)
        {
            let link_path = torrent_root.join(entry.path.iter().collect::<PathBuf>());
            let target_path = entry
                .symlink_path
                .as_ref()
                .ok_or("symlink path not found")?;
            let mut relative_target = PathBuf::new();
            for _ in 0..entry.path.len().saturating_sub(1) {
                relative_target.push("..");
            }
            relative_target.extend(target_path);

            match tokio::fs::symlink_metadata(&link_path).await {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    if tokio::fs::read_link(&link_path).await? != relative_target {
                        return Err("existing symlink has a different target".into());
                    }
                }
                Ok(_) => return Err("refusing to replace an existing symlink path".into()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    if let Some(parent) = link_path.parent() {
                        tokio::fs::create_dir_all(parent).await?;
                    }
                    tokio::fs::symlink(&relative_target, &link_path).await?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    async fn materialize_symlinks(file: &FileItem) -> Result<(), Box<dyn std::error::Error>> {
        let has_symlink = match &file.metainfo.info.file_info {
            MetainfoFile::File(_) => false,
            MetainfoFile::Directory(directory) => {
                directory.files.iter().any(|entry| entry.attributes.symlink)
            }
        };
        if has_symlink {
            return Err("symlink materialization is unsupported on this platform".into());
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn apply_executable_permissions(
        file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;

        let executable_file_indexes: Vec<usize> = match &file.metainfo.info.file_info {
            MetainfoFile::File(info) if info.attributes.executable => vec![0],
            MetainfoFile::File(_) => Vec::new(),
            MetainfoFile::Directory(directory) => directory
                .files
                .iter()
                .enumerate()
                .filter(|(_, entry)| {
                    entry.attributes.executable
                        && !entry.attributes.symlink
                        && !entry.attributes.padding
                })
                .map(|(index, _)| index)
                .collect(),
        };

        for file_index in executable_file_indexes {
            let path = file
                .get_file_absolute_path(file_index)
                .ok_or("file path is none")?;
            let metadata = tokio::fs::metadata(&path).await?;
            let mode = metadata.permissions().mode();
            if mode & 0o111 != 0o111 {
                let permissions = std::fs::Permissions::from_mode(mode | 0o111);
                tokio::fs::set_permissions(path, permissions).await?;
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    async fn apply_executable_permissions(
        _file: &FileItem,
    ) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }

    pub async fn verify_and_write_v2_piece(
        metainfo: &MetainfoV2,
        download_directory: &Path,
        piece_index: usize,
        piece: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        if !metainfo.verify_piece(piece_index, piece)? {
            return Err("piece hash does not match metainfo".into());
        }
        let location = metainfo
            .piece_location(piece_index)
            .ok_or("piece index out of range")?;
        let file_path = v2_file_path(download_directory, &location.path)?;
        if let Some(parent) = file_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let mut file = tokio::fs::File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(file_path)
            .await?;
        file.seek(SeekFrom::Start(location.offset)).await?;
        file.write_all(piece).await?;
        file.flush().await?;
        Ok(())
    }

    pub async fn verify_existing_v2_pieces(
        metainfo: &MetainfoV2,
        download_directory: &Path,
    ) -> Result<Vec<bool>, Box<dyn std::error::Error>> {
        let mut verified = Vec::with_capacity(metainfo.piece_count());
        for piece_index in 0..metainfo.piece_count() {
            let location = metainfo
                .piece_location(piece_index)
                .expect("piece indices below piece_count always have a location");
            let file_path = v2_file_path(download_directory, &location.path)?;
            let mut file = match tokio::fs::File::open(file_path).await {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    verified.push(false);
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            file.seek(SeekFrom::Start(location.offset)).await?;
            let mut piece = vec![0; usize::try_from(location.length)?];
            match file.read_exact(&mut piece).await {
                Ok(_) => verified.push(metainfo.verify_piece(piece_index, &piece)?),
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                    verified.push(false);
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(verified)
    }

    pub async fn verify_and_write_piece(
        file: &mut FileItem,
        piece_idx: u64,
        piece: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        Self::verify_and_write_piece_with_downloaded_bytes(
            file,
            piece_idx,
            piece,
            u64::try_from(piece.len())?,
        )
        .await
    }

    pub async fn verify_and_write_piece_with_downloaded_bytes(
        file: &mut FileItem,
        piece_idx: u64,
        piece: &[u8],
        downloaded_bytes: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if downloaded_bytes > u64::try_from(piece.len())? {
            return Err("downloaded byte count exceeds piece length".into());
        }
        let piece_index = usize::try_from(piece_idx)?;
        let expected_hash = *file
            .metainfo
            .info
            .pieces
            .get(piece_index)
            .ok_or("piece index out of range")?;
        let finished = *file
            .finished_pieces
            .get(piece_index)
            .ok_or("finished piece state is missing")?;
        let verified = *file
            .verified_pieces
            .get(piece_index)
            .ok_or("verified piece state is missing")?;
        let selected = *file
            .selected_pieces
            .get(piece_index)
            .ok_or("selected piece state is missing")?;
        if !selected {
            return Err("piece is not selected for download".into());
        }
        if finished || verified {
            return Err("piece is already completed".into());
        }
        let downloaded = file
            .downloaded
            .checked_add(downloaded_bytes)
            .ok_or("downloaded byte count overflow")?;
        let left = file
            .left
            .checked_sub(u64::try_from(piece.len())?)
            .ok_or("piece length exceeds bytes left")?;

        if !verify_piece_hash(piece, &expected_hash) {
            return Err("piece hash does not match metainfo".into());
        }

        Self::write_piece_to_file(file, piece_idx, piece).await?;

        let completes_torrent = file
            .verified_pieces
            .iter()
            .enumerate()
            .all(|(index, verified)| index == piece_index || *verified);
        if completes_torrent {
            Self::materialize_symlinks(file).await?;
            Self::apply_executable_permissions(file).await?;
        }

        file.finished_pieces[piece_index] = true;
        file.verified_pieces[piece_index] = true;
        file.downloaded = downloaded;
        file.left = left;
        file.status = if left == 0 {
            FileDownloadStatus::Completed
        } else {
            FileDownloadStatus::Downloading
        };
        Ok(())
    }
}

impl std::ops::Deref for FileManager {
    type Target = FileItem;

    fn deref(&self) -> &Self::Target {
        &self.file
    }
}

impl std::ops::DerefMut for FileManager {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.file
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::{
        MetainfoContent, MetainfoDirectoryFileInfo, MetainfoDirectoryInfo, MetainfoFileInfo,
        MetainfoV2Content, MetainfoV2File, calculate_v2_file_root,
    };
    use sha1::{Digest, Sha1};

    fn sha1(bytes: &[u8]) -> [u8; 20] {
        Sha1::digest(bytes).into()
    }

    #[cfg(unix)]
    fn bep47_symlink_file_item(root: &Path) -> FileItem {
        let symlink_attributes = crate::metainfo::MetainfoFileAttributes {
            symlink: true,
            ..Default::default()
        };
        FileItem {
            id: "symlink-file".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "bundle".to_string(),
                    piece_length: 1,
                    pieces: vec![sha1(b"x")],
                    file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                        files: vec![
                            MetainfoDirectoryFileInfo {
                                length: 1,
                                path: vec!["target.bin".to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            },
                            MetainfoDirectoryFileInfo {
                                length: 0,
                                path: vec!["nested".to_string(), "link".to_string()],
                                attributes: symlink_attributes,
                                sha1: None,
                                symlink_path: Some(vec!["target.bin".to_string()]),
                            },
                        ],
                    }),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(root.to_string_lossy().into_owned()),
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
        }
    }

    #[test]
    fn single_file_piece_map_rounds_up_only_partial_final_piece() {
        let temp_dir = tempfile::tempdir().unwrap();

        for (length, piece_hashes, expected_lengths) in [
            (0, vec![], vec![]),
            (8, vec![[0; 20]; 2], vec![4, 4]),
            (9, vec![[0; 20]; 3], vec![4, 4, 1]),
        ] {
            let file = single_file_item(temp_dir.path(), "pieces.bin", 4, piece_hashes, length);
            let map = file.build_piece_to_files_map();
            let actual_lengths = (0..map.len() as u64)
                .map(|piece_index| map[&piece_index][0].length())
                .collect::<Vec<_>>();

            assert_eq!(actual_lengths, expected_lengths);
        }
    }

    #[test]
    fn file_item_counts_only_selected_piece_bytes_for_remaining_work() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = single_file_item(temp_dir.path(), "selected.bin", 4, vec![[0; 20]; 3], 10);
        file.selected_pieces = vec![false, true, true];
        file.finished_pieces = vec![false, true, false];
        file.verified_pieces = vec![false, true, false];

        file.refresh_selection_progress();

        assert_eq!(file.total_size, 10);
        assert_eq!(file.selected_total_bytes(), 6);
        assert_eq!(file.selected_verified_bytes(), 4);
        assert_eq!(file.left, 2);
    }

    #[tokio::test]
    async fn file_manager_round_trips_verified_raw_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let metadata = b"d4:name5:hello7:privatei0ee";
        let info_hash = sha1(metadata);

        assert_eq!(manager.load_metadata(info_hash).await.unwrap(), None);
        let path = manager.save_metadata(info_hash, metadata).await.unwrap();

        assert_eq!(
            path,
            directory
                .path()
                .join(".rbittorrent")
                .join(format!("{}.metadata", hex::encode(info_hash)))
        );
        assert_eq!(
            manager.load_metadata(info_hash).await.unwrap(),
            Some(metadata.to_vec())
        );
    }

    #[tokio::test]
    async fn file_manager_loads_missing_task_manifest_as_empty() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());

        manager.load_data().await.unwrap();

        assert!(manager.files.is_empty());
    }

    #[tokio::test]
    async fn file_manager_accepts_consistent_restored_download_state() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = single_file_item(
            directory.path(),
            "resume.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );
        let mut restored = single_file_item(
            directory.path(),
            "resume.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );
        restored.finished_pieces[0] = true;
        restored.verified_pieces[0] = true;
        restored.downloaded = 5;
        restored.left = 3;
        manager.files.insert(current.id.clone(), restored);

        manager.add_file(current).await.unwrap();
    }

    #[tokio::test]
    async fn file_manager_merges_new_piece_selection_into_existing_task() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut restored = single_file_item(
            directory.path(),
            "resume.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );
        restored.selected_pieces = vec![true, false];
        restored.finished_pieces = vec![true, false];
        restored.verified_pieces = vec![true, false];
        restored.downloaded = 5;
        restored.left = 0;
        restored.status = FileDownloadStatus::Completed;
        let mut requested = single_file_item(
            directory.path(),
            "resume.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );
        requested.selected_pieces = vec![false, true];
        requested.refresh_selection_progress();
        manager.files.insert(restored.id.clone(), restored);

        manager.add_file(requested.clone()).await.unwrap();
        manager.add_file(requested).await.unwrap();

        let merged = manager.files.get("test").unwrap();
        assert_eq!(merged.selected_pieces, vec![true, true]);
        assert_eq!(merged.finished_pieces, vec![true, false]);
        assert_eq!(merged.left, 3);
        assert_eq!(merged.status, FileDownloadStatus::Downloading);

        let manifest: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(data_path).await.unwrap()).unwrap();
        assert_eq!(manifest["test"].selected_pieces, vec![true, true]);
        let task: FileItem = serde_json::from_slice(
            &tokio::fs::read(directory.path().join("resume.bin.rbittorrent"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(task.selected_pieces, vec![true, true]);
    }

    #[tokio::test]
    async fn file_manager_merges_selection_restored_from_task_sidecar() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut restored = single_file_item(
            directory.path(),
            "resume.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );
        restored.selected_pieces = vec![true, false];
        restored.refresh_selection_progress();
        tokio::fs::write(
            directory.path().join("resume.bin.rbittorrent"),
            serde_json::to_vec_pretty(&restored).unwrap(),
        )
        .await
        .unwrap();
        let mut requested = restored.clone();
        requested.selected_pieces = vec![false, true];
        requested.refresh_selection_progress();

        manager.add_file(requested).await.unwrap();

        assert_eq!(manager.files["test"].selected_pieces, vec![true, true]);
        assert_eq!(manager.files["test"].left, 8);
    }

    #[tokio::test]
    async fn file_manager_rejects_inconsistent_restored_piece_state() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        let mut restored =
            single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        restored.finished_pieces[0] = true;
        manager.files.insert(current.id.clone(), restored);

        assert_eq!(
            manager.add_file(current).await.unwrap_err().to_string(),
            "restored finished and verified piece states differ"
        );
    }

    #[tokio::test]
    async fn file_manager_does_not_require_downloaded_plus_left_to_equal_total() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current = single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        let mut restored =
            single_file_item(directory.path(), "resume.bin", 5, vec![sha1(b"hello")], 5);
        restored.downloaded = 8;
        restored.left = 5;
        manager.files.insert(current.id.clone(), restored);

        manager.add_file(current).await.unwrap();
    }

    #[tokio::test]
    async fn file_manager_atomically_updates_one_task_without_losing_others() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut first = single_file_item(directory.path(), "first.bin", 5, vec![sha1(b"hello")], 5);
        first.id = "first".to_string();
        let mut second = single_file_item(directory.path(), "second.bin", 3, vec![sha1(b"xyz")], 3);
        second.id = "second".to_string();
        manager.save_file_state(&first).await.unwrap();
        manager.save_file_state(&second).await.unwrap();

        first.finished_pieces[0] = true;
        first.verified_pieces[0] = true;
        first.downloaded = 5;
        first.left = 0;
        first.status = FileDownloadStatus::Completed;
        manager.save_file_state(&first).await.unwrap();

        let files: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(&data_path).await.unwrap()).unwrap();
        assert_eq!(files.get("first"), Some(&first));
        assert_eq!(files.get("second"), Some(&second));
        let task_path = directory.path().join("first.bin.rbittorrent");
        let saved_first: FileItem =
            serde_json::from_slice(&tokio::fs::read(task_path).await.unwrap()).unwrap();
        assert_eq!(saved_first, first);
        assert!(!data_path.with_extension("json.tmp").exists());
    }

    #[tokio::test]
    async fn concurrent_runtime_data_managers_do_not_overwrite_each_others_tasks() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let first_manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let second_manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut first = single_file_item(directory.path(), "first.bin", 5, vec![sha1(b"hello")], 5);
        first.id = "first".to_string();
        let mut second =
            single_file_item(directory.path(), "second.bin", 5, vec![sha1(b"world")], 5);
        second.id = "second".to_string();

        let (first_result, second_result) = tokio::join!(
            first_manager.save_file_state(&first),
            second_manager.save_file_state(&second),
        );
        first_result.unwrap();
        second_result.unwrap();

        let persisted: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(data_path).await.unwrap()).unwrap();
        assert_eq!(persisted.len(), 2);
        assert_eq!(persisted["first"].metainfo.info.name, "first.bin");
        assert_eq!(persisted["second"].metainfo.info.name, "second.bin");
    }

    #[tokio::test]
    async fn removing_task_from_stale_manager_preserves_newer_manifest_entries() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let mut stale_manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let current_manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let mut first = single_file_item(directory.path(), "first.bin", 5, vec![sha1(b"hello")], 5);
        first.id = "first".to_string();
        let mut second =
            single_file_item(directory.path(), "second.bin", 5, vec![sha1(b"world")], 5);
        second.id = "second".to_string();

        stale_manager.files.insert(first.id.clone(), first.clone());
        stale_manager.save_file_state(&first).await.unwrap();
        current_manager.save_file_state(&second).await.unwrap();
        stale_manager.remove_file("first").await.unwrap();

        let persisted: HashMap<String, FileItem> =
            serde_json::from_slice(&tokio::fs::read(data_path).await.unwrap()).unwrap();
        assert_eq!(persisted.len(), 1);
        assert_eq!(persisted["second"], second);
    }

    #[tokio::test]
    async fn file_manager_rejects_corrupt_metadata_on_save_and_load() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = sha1(b"expected");

        assert_eq!(
            manager
                .save_metadata(info_hash, b"corrupt")
                .await
                .unwrap_err()
                .to_string(),
            "cached metadata does not match the expected info hash"
        );

        let path = manager.metadata_path(info_hash);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(path, b"corrupt").await.unwrap();
        assert_eq!(
            manager
                .load_metadata(info_hash)
                .await
                .unwrap_err()
                .to_string(),
            "cached metadata does not match the expected info hash"
        );
    }

    #[tokio::test]
    async fn file_manager_loads_and_deduplicates_cached_peers() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [7; 20];
        let path = manager.peers_path(info_hash);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        let peers = vec![
            CachedPeer {
                peer: PeerInfo {
                    peer_id: None,
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::Tracker,
                last_successful_at: Some(10),
            },
            CachedPeer {
                peer: PeerInfo {
                    peer_id: Some([3; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::SuccessfulConnection,
                last_successful_at: Some(20),
            },
            CachedPeer {
                peer: PeerInfo {
                    peer_id: None,
                    ip: "::1".to_string(),
                    port: 6882,
                },
                source: PeerSource::Explicit,
                last_successful_at: None,
            },
        ];
        tokio::fs::write(&path, serde_json::to_vec(&peers).unwrap())
            .await
            .unwrap();

        assert_eq!(
            manager.load_peers(info_hash).await.unwrap(),
            vec![
                CachedPeer {
                    peer: PeerInfo {
                        peer_id: Some([3; 20]),
                        ip: "127.0.0.1".to_string(),
                        port: 6881,
                    },
                    source: PeerSource::Tracker,
                    last_successful_at: Some(20),
                },
                peers[2].clone(),
            ]
        );
    }

    #[tokio::test]
    async fn file_manager_rejects_invalid_cached_peer_address() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [8; 20];
        let path = manager.peers_path(info_hash);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        let invalid = vec![CachedPeer {
            peer: PeerInfo {
                peer_id: None,
                ip: "not-an-ip".to_string(),
                port: 6881,
            },
            source: PeerSource::Tracker,
            last_successful_at: None,
        }];
        tokio::fs::write(path, serde_json::to_vec(&invalid).unwrap())
            .await
            .unwrap();

        assert_eq!(
            manager.load_peers(info_hash).await.unwrap_err().to_string(),
            "cached peer IP address is invalid"
        );
    }

    #[tokio::test]
    async fn file_manager_atomically_saves_normalized_peer_cache() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [9; 20];
        let peers = vec![
            CachedPeer {
                peer: PeerInfo {
                    peer_id: None,
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::Tracker,
                last_successful_at: None,
            },
            CachedPeer {
                peer: PeerInfo {
                    peer_id: Some([4; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::SuccessfulConnection,
                last_successful_at: Some(30),
            },
        ];

        let path = manager.save_peers(info_hash, &peers).await.unwrap();

        assert_eq!(path, manager.peers_path(info_hash));
        assert!(!path.with_extension("peers.tmp").exists());
        assert_eq!(
            manager.load_peers(info_hash).await.unwrap(),
            vec![CachedPeer {
                peer: PeerInfo {
                    peer_id: Some([4; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::Tracker,
                last_successful_at: Some(30),
            }]
        );
    }

    #[tokio::test]
    async fn runtime_data_manager_atomically_saves_dht_routing_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let snapshot = vec![
            RoutingNodeSnapshot {
                id: [2; 20],
                address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7002),
            },
            RoutingNodeSnapshot {
                id: [3; 20],
                address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7003),
            },
        ];

        let path = manager.save_dht_routing_snapshot(&snapshot).await.unwrap();

        assert_eq!(path, directory.path().join(".rbittorrent/dht-routing.json"));
        assert_eq!(
            serde_json::from_slice::<Vec<RoutingNodeSnapshot>>(
                &tokio::fs::read(&path).await.unwrap()
            )
            .unwrap(),
            snapshot
        );
        assert_eq!(manager.load_dht_routing_snapshot().await.unwrap(), snapshot);
        assert!(!path.with_extension("routing.tmp").exists());
    }

    #[tokio::test]
    async fn missing_dht_routing_snapshot_loads_as_empty() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());

        assert!(
            manager
                .load_dht_routing_snapshot()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn ipv6_routing_snapshot_uses_separate_atomic_file_and_validates_duplicates() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let address = |port| std::net::SocketAddrV6::new(std::net::Ipv6Addr::LOCALHOST, port, 0, 0);
        let snapshot = vec![
            RoutingNodeSnapshot6 {
                id: [3; 20],
                address: address(7003),
            },
            RoutingNodeSnapshot6 {
                id: [2; 20],
                address: address(7002),
            },
        ];

        let path = manager.save_dht_routing_snapshot6(&snapshot).await.unwrap();

        assert_eq!(
            path,
            directory.path().join(".rbittorrent/dht-routing6.json")
        );
        assert_eq!(
            manager.load_dht_routing_snapshot6().await.unwrap(),
            vec![snapshot[1], snapshot[0]]
        );
        assert!(!path.with_extension("routing.tmp").exists());
        assert!(
            manager
                .load_dht_routing_snapshot()
                .await
                .unwrap()
                .is_empty()
        );

        let duplicate = [
            RoutingNodeSnapshot6 {
                id: [2; 20],
                address: address(7002),
            },
            RoutingNodeSnapshot6 {
                id: [2; 20],
                address: address(7003),
            },
        ];
        assert_eq!(
            manager
                .save_dht_routing_snapshot6(&duplicate)
                .await
                .unwrap_err()
                .to_string(),
            "IPv6 DHT routing snapshot contains duplicate node ID"
        );
    }

    #[tokio::test]
    async fn missing_ipv6_routing_snapshot_loads_as_empty() {
        let directory = tempfile::tempdir().unwrap();
        let manager = RuntimeDataManager::new(
            directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );

        assert!(
            manager
                .load_dht_routing_snapshot6()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn dht_routing_snapshot_rejects_duplicate_node_ids() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let invalid = vec![
            RoutingNodeSnapshot {
                id: [2; 20],
                address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7002),
            },
            RoutingNodeSnapshot {
                id: [2; 20],
                address: std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 7003),
            },
        ];
        let path = manager.dht_routing_path();
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&path, serde_json::to_vec(&invalid).unwrap())
            .await
            .unwrap();

        assert_eq!(
            manager
                .load_dht_routing_snapshot()
                .await
                .unwrap_err()
                .to_string(),
            "DHT routing snapshot contains duplicate node ID"
        );
    }

    #[tokio::test]
    async fn file_manager_does_not_replace_peer_cache_with_invalid_data() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [10; 20];
        let valid = vec![CachedPeer {
            peer: PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".to_string(),
                port: 6881,
            },
            source: PeerSource::Tracker,
            last_successful_at: None,
        }];
        manager.save_peers(info_hash, &valid).await.unwrap();
        let invalid = vec![CachedPeer {
            peer: PeerInfo {
                peer_id: None,
                ip: "invalid".to_string(),
                port: 6881,
            },
            source: PeerSource::Tracker,
            last_successful_at: None,
        }];

        assert_eq!(
            manager
                .save_peers(info_hash, &invalid)
                .await
                .unwrap_err()
                .to_string(),
            "cached peer IP address is invalid"
        );
        assert_eq!(manager.load_peers(info_hash).await.unwrap(), valid);
    }

    #[tokio::test]
    async fn file_manager_records_successful_peer_id_and_latest_time() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [11; 20];
        manager
            .save_peers(
                info_hash,
                &[CachedPeer {
                    peer: PeerInfo {
                        peer_id: None,
                        ip: "127.0.0.1".to_string(),
                        port: 6881,
                    },
                    source: PeerSource::Tracker,
                    last_successful_at: Some(10),
                }],
            )
            .await
            .unwrap();

        manager
            .record_successful_peer(
                info_hash,
                PeerInfo {
                    peer_id: Some([5; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                20,
            )
            .await
            .unwrap();
        manager
            .record_successful_peer(
                info_hash,
                PeerInfo {
                    peer_id: Some([5; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                15,
            )
            .await
            .unwrap();

        assert_eq!(
            manager.load_peers(info_hash).await.unwrap(),
            vec![CachedPeer {
                peer: PeerInfo {
                    peer_id: Some([5; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 6881,
                },
                source: PeerSource::Tracker,
                last_successful_at: Some(20),
            }]
        );
    }

    #[tokio::test]
    async fn file_manager_records_previously_unknown_successful_peer() {
        let directory = tempfile::tempdir().unwrap();
        let data_path = directory.path().join(".rbittorrent/files.json");
        let manager = RuntimeDataManager::new(data_path.to_string_lossy().into_owned());
        let info_hash = [12; 20];
        let peer = PeerInfo {
            peer_id: Some([6; 20]),
            ip: "::1".to_string(),
            port: 6882,
        };

        manager
            .record_successful_peer(info_hash, peer.clone(), 30)
            .await
            .unwrap();

        assert_eq!(
            manager.load_peers(info_hash).await.unwrap(),
            vec![CachedPeer {
                peer,
                source: PeerSource::SuccessfulConnection,
                last_successful_at: Some(30),
            }]
        );
    }

    fn single_file_item(
        dir_path: &Path,
        name: &str,
        piece_length: i64,
        pieces: Vec<[u8; 20]>,
        total_length: u64,
    ) -> FileItem {
        FileItem {
            id: "test".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: name.to_string(),
                    piece_length,
                    pieces,
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(total_length)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(dir_path.to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: total_length,
            downloaded: 0,
            uploaded: 0,
            left: total_length,
            selected_pieces: vec![true; total_length.div_ceil(piece_length as u64) as usize],
            finished_pieces: vec![false; total_length.div_ceil(piece_length as u64) as usize],
            verified_pieces: vec![false; total_length.div_ceil(piece_length as u64) as usize],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        }
    }

    #[tokio::test]
    async fn verified_write_rejects_corruption_before_touching_disk() {
        let temp_dir = tempfile::tempdir().unwrap();
        let expected_hash = [
            0xaa, 0xf4, 0xc6, 0x1d, 0xdc, 0xc5, 0xe8, 0xa2, 0xda, 0xbe, 0xde, 0x0f, 0x3b, 0x48,
            0x2c, 0xd9, 0xae, 0xa9, 0x43, 0x4d,
        ];
        let mut file = FileItem {
            id: "test".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "piece.bin".to_string(),
                    piece_length: 5,
                    pieces: vec![expected_hash],
                    file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 5,
            downloaded: 0,
            uploaded: 0,
            left: 5,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };
        let output_path = temp_dir.path().join("piece.bin");

        let result = FileManager::verify_and_write_piece(&mut file, 0, b"jello").await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "piece hash does not match metainfo"
        );
        assert!(!output_path.exists());

        FileManager::verify_and_write_piece(&mut file, 0, b"hello")
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(output_path).await.unwrap(), b"hello");
        assert_eq!(file.finished_pieces, vec![true]);
        assert_eq!(file.verified_pieces, vec![true]);
        assert_eq!(file.downloaded, 5);
        assert_eq!(file.left, 0);
        assert_eq!(file.status, FileDownloadStatus::Completed);

        let duplicate = FileManager::verify_and_write_piece(&mut file, 0, b"hello").await;
        assert_eq!(
            duplicate.unwrap_err().to_string(),
            "piece is already completed"
        );
        assert_eq!(file.downloaded, 5);
        assert_eq!(file.left, 0);
    }

    #[tokio::test]
    async fn verified_write_rejects_an_unselected_piece() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = single_file_item(
            temp_dir.path(),
            "unselected.bin",
            5,
            vec![sha1(b"hello")],
            5,
        );
        file.selected_pieces = vec![false];
        file.refresh_selection_progress();

        assert_eq!(
            FileManager::verify_and_write_piece(&mut file, 0, b"hello")
                .await
                .unwrap_err()
                .to_string(),
            "piece is not selected for download"
        );
        assert_eq!(file.left, 0);
        assert_eq!(file.status, FileDownloadStatus::Completed);
        assert!(!temp_dir.path().join("unselected.bin").exists());
    }

    #[tokio::test]
    async fn single_file_pieces_write_and_read_at_piece_offsets() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = single_file_item(
            temp_dir.path(),
            "multi-piece.bin",
            5,
            vec![sha1(b"hello"), sha1(b"xyz")],
            8,
        );

        FileManager::verify_and_write_piece(&mut file, 1, b"xyz")
            .await
            .unwrap();
        FileManager::verify_and_write_piece(&mut file, 0, b"hello")
            .await
            .unwrap();

        assert_eq!(
            tokio::fs::read(temp_dir.path().join("multi-piece.bin"))
                .await
                .unwrap(),
            b"helloxyz"
        );
        assert_eq!(
            FileManager::read_piece_from_file(&file, 0).await.unwrap(),
            b"hello"
        );
        assert_eq!(
            FileManager::read_piece_from_file(&file, 1).await.unwrap(),
            b"xyz"
        );
    }

    #[tokio::test]
    async fn multi_file_piece_writes_across_file_boundary_and_reads_back() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = FileItem {
            id: "multi-file".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "bundle".to_string(),
                    piece_length: 5,
                    pieces: vec![sha1(b"abcde"), sha1(b"fgh")],
                    file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                        files: vec![
                            MetainfoDirectoryFileInfo {
                                length: 3,
                                path: vec!["a.bin".to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            },
                            MetainfoDirectoryFileInfo {
                                length: 5,
                                path: vec!["b.bin".to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            },
                        ],
                    }),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 8,
            downloaded: 0,
            uploaded: 0,
            left: 8,
            selected_pieces: vec![true; 2],
            finished_pieces: vec![false; 2],
            verified_pieces: vec![false; 2],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };

        FileManager::verify_and_write_piece(&mut file, 0, b"abcde")
            .await
            .unwrap();
        FileManager::verify_and_write_piece(&mut file, 1, b"fgh")
            .await
            .unwrap();

        assert_eq!(
            tokio::fs::read(temp_dir.path().join("bundle/a.bin"))
                .await
                .unwrap(),
            b"abc"
        );
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("bundle/b.bin"))
                .await
                .unwrap(),
            b"defgh"
        );
        assert_eq!(
            FileManager::read_piece_from_file(&file, 0).await.unwrap(),
            b"abcde"
        );
        assert_eq!(
            FileManager::read_piece_from_file(&file, 1).await.unwrap(),
            b"fgh"
        );
    }

    #[tokio::test]
    async fn bep47_padding_bytes_remain_in_piece_space_without_creating_a_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let padding_attributes = crate::metainfo::MetainfoFileAttributes {
            padding: true,
            ..Default::default()
        };
        let mut file = FileItem {
            id: "padding-file".to_string(),
            metainfo: Metainfo {
                announce: "http://tracker.example/announce".to_string(),
                announce_list: None,
                nodes: None,
                private: false,
                info: MetainfoContent {
                    name: "bundle".to_string(),
                    piece_length: 5,
                    pieces: vec![sha1(b"abc\0\0"), sha1(b"def")],
                    file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                        files: vec![
                            MetainfoDirectoryFileInfo {
                                length: 3,
                                path: vec!["a.bin".to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            },
                            MetainfoDirectoryFileInfo {
                                length: 2,
                                path: vec![".pad".to_string(), "2".to_string()],
                                attributes: padding_attributes,
                                sha1: None,
                                symlink_path: None,
                            },
                            MetainfoDirectoryFileInfo {
                                length: 3,
                                path: vec!["b.bin".to_string()],
                                attributes: Default::default(),
                                sha1: None,
                                symlink_path: None,
                            },
                        ],
                    }),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 8,
            downloaded: 0,
            uploaded: 0,
            left: 8,
            selected_pieces: vec![true; 2],
            finished_pieces: vec![false; 2],
            verified_pieces: vec![false; 2],
            download_speed: 0,
            upload_speed: 0,
            piece_to_files_map: OnceCell::new(),
        };

        FileManager::verify_and_write_piece(&mut file, 0, b"abc\0\0")
            .await
            .unwrap();
        FileManager::verify_and_write_piece(&mut file, 1, b"def")
            .await
            .unwrap();

        assert_eq!(
            tokio::fs::read(temp_dir.path().join("bundle/a.bin"))
                .await
                .unwrap(),
            b"abc"
        );
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("bundle/b.bin"))
                .await
                .unwrap(),
            b"def"
        );
        assert!(!temp_dir.path().join("bundle/.pad/2").exists());
        assert_eq!(
            FileManager::read_piece_from_file(&file, 0).await.unwrap(),
            b"abc\0\0"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bep47_completed_torrent_materializes_root_relative_symlink() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = bep47_symlink_file_item(temp_dir.path());

        FileManager::verify_and_write_piece(&mut file, 0, b"x")
            .await
            .unwrap();

        let link = temp_dir.path().join("bundle/nested/link");
        assert_eq!(
            tokio::fs::read_link(&link).await.unwrap(),
            Path::new("../target.bin")
        );
        assert_eq!(tokio::fs::read(&link).await.unwrap(), b"x");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bep47_symlink_materialization_never_replaces_an_existing_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut file = bep47_symlink_file_item(temp_dir.path());
        let link = temp_dir.path().join("bundle/nested/link");
        tokio::fs::create_dir_all(link.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&link, b"keep").await.unwrap();

        let error = FileManager::verify_and_write_piece(&mut file, 0, b"x")
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "refusing to replace an existing symlink path"
        );
        assert_eq!(tokio::fs::read(&link).await.unwrap(), b"keep");
        assert_eq!(file.verified_pieces, vec![false]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bep47_completed_torrent_adds_execute_bits_without_replacing_other_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("script.sh");
        tokio::fs::write(&path, b"?").await.unwrap();
        tokio::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640))
            .await
            .unwrap();
        let mut file = single_file_item(temp_dir.path(), "script.sh", 1, vec![sha1(b"x")], 1);
        let MetainfoFile::File(info) = &mut file.metainfo.info.file_info else {
            panic!("expected single-file metainfo")
        };
        info.attributes.executable = true;

        FileManager::verify_and_write_piece(&mut file, 0, b"x")
            .await
            .unwrap();

        let mode = tokio::fs::metadata(path)
            .await
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o751);
    }

    #[tokio::test]
    async fn reading_truncated_piece_returns_unexpected_eof() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file = single_file_item(temp_dir.path(), "truncated.bin", 5, vec![sha1(b"hello")], 5);
        tokio::fs::write(temp_dir.path().join("truncated.bin"), b"hel")
            .await
            .unwrap();

        let error = FileManager::read_piece_from_file(&file, 0)
            .await
            .unwrap_err();

        let io_error = error.downcast_ref::<std::io::Error>().unwrap();
        assert_eq!(io_error.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn v2_piece_is_verified_before_writing_to_its_own_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let first = b"first";
        let second = b"second";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display name".to_owned(),
                piece_length: 16 * 1024,
                files: vec![
                    MetainfoV2File {
                        path: vec!["a.bin".to_owned()],
                        length: first.len() as u64,
                        pieces_root: calculate_v2_file_root(first),
                    },
                    MetainfoV2File {
                        path: vec!["nested".to_owned(), "b.bin".to_owned()],
                        length: second.len() as u64,
                        pieces_root: calculate_v2_file_root(second),
                    },
                ],
            },
            piece_layers: Default::default(),
        };

        FileManager::verify_and_write_v2_piece(&metainfo, temp_dir.path(), 1, second)
            .await
            .unwrap();
        assert_eq!(
            tokio::fs::read(temp_dir.path().join("nested/b.bin"))
                .await
                .unwrap(),
            second
        );

        let error = FileManager::verify_and_write_v2_piece(&metainfo, temp_dir.path(), 0, b"bad!!")
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "piece hash does not match metainfo");
        assert!(!temp_dir.path().join("a.bin").exists());
    }

    #[tokio::test]
    async fn v2_resume_scan_only_marks_existing_valid_pieces() {
        let temp_dir = tempfile::tempdir().unwrap();
        let valid = b"valid";
        let missing = b"missing";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display name".to_owned(),
                piece_length: 16 * 1024,
                files: vec![
                    MetainfoV2File {
                        path: vec!["valid.bin".to_owned()],
                        length: valid.len() as u64,
                        pieces_root: calculate_v2_file_root(valid),
                    },
                    MetainfoV2File {
                        path: vec!["missing.bin".to_owned()],
                        length: missing.len() as u64,
                        pieces_root: calculate_v2_file_root(missing),
                    },
                ],
            },
            piece_layers: Default::default(),
        };
        tokio::fs::write(temp_dir.path().join("valid.bin"), valid)
            .await
            .unwrap();

        assert_eq!(
            FileManager::verify_existing_v2_pieces(&metainfo, temp_dir.path())
                .await
                .unwrap(),
            vec![true, false]
        );

        tokio::fs::write(temp_dir.path().join("valid.bin"), b"bad!!")
            .await
            .unwrap();
        assert_eq!(
            FileManager::verify_existing_v2_pieces(&metainfo, temp_dir.path())
                .await
                .unwrap(),
            vec![false, false]
        );
    }

    #[tokio::test]
    async fn v2_file_manager_updates_progress_only_after_verified_write() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"verified v2";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut manager = V2FileManager::new(
            V2FileItem::new(metainfo, [0x44; 32], temp_dir.path().to_path_buf()).unwrap(),
        );

        let error = manager
            .verify_and_write_piece(0, &vec![0; piece.len()])
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "piece hash does not match metainfo");
        assert_eq!(manager.downloaded, 0);
        assert_eq!(manager.left, piece.len() as u64);
        assert_eq!(manager.verified_pieces, vec![false]);

        manager.verify_and_write_piece(0, piece).await.unwrap();
        assert_eq!(manager.downloaded, piece.len() as u64);
        assert_eq!(manager.left, 0);
        assert_eq!(manager.verified_pieces, vec![true]);
        assert_eq!(manager.status, FileDownloadStatus::Completed);
    }

    #[tokio::test]
    async fn v2_resume_state_is_atomic_and_disk_verification_remains_authoritative() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"persistent v2";
        let info_hash = [0x45; 32];
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let state_directory = temp_dir.path().join(".rbittorrent");
        let mut first = V2FileManager::new(
            V2FileItem::new(metainfo.clone(), info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        first.enable_persistence(&state_directory).await.unwrap();
        first.verify_and_write_piece(0, piece).await.unwrap();
        assert!(
            !state_directory
                .join(format!("{}.v2.json.tmp", hex::encode(info_hash)))
                .exists()
        );

        let mut restored = V2FileManager::new(
            V2FileItem::new(metainfo, info_hash, temp_dir.path().to_path_buf()).unwrap(),
        );
        restored.enable_persistence(&state_directory).await.unwrap();
        restored.resume_from_disk().await.unwrap();

        assert_eq!(restored.downloaded, piece.len() as u64);
        assert_eq!(restored.verified_pieces, vec![true]);
        assert_eq!(restored.left, 0);
    }

    #[tokio::test]
    async fn v2_resume_state_rejects_a_different_full_info_hash() {
        let temp_dir = tempfile::tempdir().unwrap();
        let piece = b"identity";
        let metainfo = MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "display".to_owned(),
                piece_length: 16 * 1024,
                files: vec![MetainfoV2File {
                    path: vec!["file.bin".to_owned()],
                    length: piece.len() as u64,
                    pieces_root: calculate_v2_file_root(piece),
                }],
            },
            piece_layers: Default::default(),
        };
        let state_directory = temp_dir.path().join(".rbittorrent");
        tokio::fs::create_dir_all(&state_directory).await.unwrap();
        let expected_hash = [0x46; 32];
        let path = state_directory.join(format!("{}.v2.json", hex::encode(expected_hash)));
        let invalid = V2ResumeState {
            info_hash: [0x47; 32],
            total_size: piece.len() as u64,
            downloaded: 0,
            uploaded: 0,
            selected_pieces: vec![true],
            finished_pieces: vec![false],
            verified_pieces: vec![false],
        };
        tokio::fs::write(path, serde_json::to_vec(&invalid).unwrap())
            .await
            .unwrap();
        let mut manager = V2FileManager::new(
            V2FileItem::new(metainfo, expected_hash, temp_dir.path().to_path_buf()).unwrap(),
        );

        assert_eq!(
            manager
                .enable_persistence(&state_directory)
                .await
                .unwrap_err()
                .to_string(),
            "v2 resume state identity does not match metainfo"
        );
    }

    #[test]
    fn bep21_partial_seed_requires_a_complete_nonempty_subset() {
        assert!(is_partial_seed(0, &[true, false]));
        assert!(!is_partial_seed(1, &[true, false]));
        assert!(!is_partial_seed(0, &[true, true]));
        assert!(!is_partial_seed(0, &[false, false]));
        assert!(!is_partial_seed(0, &[]));
    }
}
