use once_cell::sync::OnceCell;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom};

use crate::metainfo::{Metainfo, MetainfoFile};
use crate::peer::block::verify_piece_hash;

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FileDownloadStatus {
    Init,
    Downloading,
    Completed,
    Failed,
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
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
    pub finished_pieces: Vec<bool>,
    pub verified_pieces: Vec<bool>,

    // 1s 内下载速度
    pub download_speed: u64,
    // 1s 内上传速度
    pub upload_speed: u64,

    #[serde(skip)]
    pub piece_to_files_map: OnceCell<HashMap<u64, Vec<(usize, u64, u64)>>>,
}

impl FileItem {
    pub fn get_path(&self) -> Option<PathBuf> {
        self.dir_path
            .as_deref()
            .map(|dir_path| PathBuf::from(dir_path))
    }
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
    /// 返回 HashMap<piece_index, Vec<(file_index, file_offset, length)>>
    fn build_piece_to_files_map(&self) -> HashMap<u64, Vec<(usize, u64, u64)>> {
        let mut map = HashMap::new();
        let piece_length = self.metainfo.info.piece_length as u64;

        match &self.metainfo.info.file_info {
            crate::metainfo::MetainfoFile::File(file_info) => {
                // 单文件模式
                let total_pieces = (file_info.length + piece_length - 1) / piece_length;
                for piece_idx in 0..total_pieces {
                    let piece_offset = piece_idx * piece_length;
                    let length = if piece_offset + piece_length > file_info.length {
                        file_info.length - piece_offset
                    } else {
                        piece_length
                    };
                    map.insert(piece_idx, vec![(0, piece_offset, length)]);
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

                        map.entry(current_piece).or_insert_with(Vec::new).push((
                            file_idx,
                            file_offset,
                            chunk_length,
                        ));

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

pub struct FileManager {
    pub data_path: String,
    pub files: HashMap<String, FileItem>,
}

impl FileManager {
    pub fn new(data_path: String) -> Self {
        Self {
            data_path,
            files: HashMap::new(),
        }
    }

    pub async fn load_data(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let data = tokio::fs::read(&self.data_path).await?;
        let files: HashMap<String, FileItem> = serde_json::from_slice(&data)?;
        self.files = files;
        Ok(())
    }

    pub async fn save_data(&self) -> Result<(), Box<dyn std::error::Error>> {
        let data = serde_json::to_vec_pretty(&self.files)?;
        tokio::fs::write(&self.data_path, data).await?;
        Ok(())
    }
}

impl FileManager {
    pub async fn add_file(&mut self, mut file: FileItem) -> Result<(), Box<dyn std::error::Error>> {
        if self.files.contains_key(&file.id) {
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

        let download_info_filename = format!("{}.rbittorrent", &file.metainfo.info.name);
        let download_info_path = dir.join(&download_info_filename);
        if download_info_path.exists() {
            let buffer = tokio::fs::read(&download_info_path).await?;
            let file_item: Result<FileItem, serde_json::Error> = serde_json::from_slice(&buffer);
            match file_item {
                Ok(file_item) => {
                    if file_item.id != file.id {
                        return Err("file id not match".into());
                    }
                    // todo: 更新文件信息
                    file = file_item;
                }
                Err(_e) => {}
            }
        } else {
            let buffer = serde_json::to_vec_pretty(&file)?;
            tokio::fs::write(&download_info_path, buffer).await?;
        }

        self.files.insert(file.id.clone(), file);
        self.save_data().await?;
        Ok(())
    }

    pub async fn remove_file(&mut self, file_id: &str) -> Result<(), Box<dyn std::error::Error>> {
        if !self.files.contains_key(file_id) {
            return Ok(());
        }

        self.files.remove(file_id);
        self.save_data().await?;
        Ok(())
    }
}

impl FileManager {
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
                    inner.length as u64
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
                let piece_size = chunks.iter().map(|(_, _, length)| *length).sum::<u64>();
                let mut piece = vec![0; usize::try_from(piece_size)?];
                for (file_idx, file_offset, chunk_length) in chunks {
                    if *file_idx >= inner.files.len() {
                        return Err("file index out of range".into());
                    }
                    if let Some(file_path) = file.get_file_absolute_path(*file_idx) {
                        let mut file = tokio::fs::File::options()
                            .read(true)
                            .open(file_path)
                            .await?;
                        file.seek(SeekFrom::Start(*file_offset)).await?;
                        file.read_exact(
                            &mut piece
                                [piece_offset as usize..(piece_offset + *chunk_length) as usize],
                        )
                        .await?;
                        piece_offset += *chunk_length;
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
                    let expect_size = inner.length as u64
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
                for (file_idx, file_offset, chunk_length) in piece_to_files_map
                    .get(&piece_idx)
                    .ok_or("piece index out of range")?
                {
                    if *file_idx >= inner.files.len() {
                        return Err("file index out of range".into());
                    }
                    if let Some(file_path) = file.get_file_absolute_path(*file_idx) {
                        if let Some(parent) = file_path.parent() {
                            tokio::fs::create_dir_all(parent).await?;
                        }
                        let mut file = tokio::fs::File::options()
                            .write(true)
                            .create(true)
                            .open(file_path)
                            .await?;
                        file.seek(SeekFrom::Start(*file_offset)).await?;
                        file.write_all(
                            &piece[piece_offset as usize..(piece_offset + *chunk_length) as usize],
                        )
                        .await?;
                        piece_offset += *chunk_length;
                    } else {
                        return Err("file path is none".into());
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn verify_and_write_piece(
        file: &mut FileItem,
        piece_idx: u64,
        piece: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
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
        if finished || verified {
            return Err("piece is already completed".into());
        }
        let downloaded = file
            .downloaded
            .checked_add(u64::try_from(piece.len())?)
            .ok_or("downloaded byte count overflow")?;
        let left = file
            .left
            .checked_sub(u64::try_from(piece.len())?)
            .ok_or("piece length exceeds bytes left")?;

        if !verify_piece_hash(piece, &expected_hash) {
            return Err("piece hash does not match metainfo".into());
        }

        Self::write_piece_to_file(file, piece_idx, piece).await?;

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::{
        MetainfoContent, MetainfoDirectoryFileInfo, MetainfoDirectoryInfo, MetainfoFileInfo,
    };
    use sha1::{Digest, Sha1};

    fn sha1(bytes: &[u8]) -> [u8; 20] {
        Sha1::digest(bytes).into()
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
                info: MetainfoContent {
                    name: name.to_string(),
                    piece_length,
                    pieces,
                    file_info: MetainfoFile::File(MetainfoFileInfo {
                        length: total_length,
                    }),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(dir_path.to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: total_length,
            downloaded: 0,
            uploaded: 0,
            left: total_length,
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
                info: MetainfoContent {
                    name: "piece.bin".to_string(),
                    piece_length: 5,
                    pieces: vec![expected_hash],
                    file_info: MetainfoFile::File(MetainfoFileInfo { length: 5 }),
                },
            },
            metainfo_file_path: None,
            dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
            status: FileDownloadStatus::Init,
            total_size: 5,
            downloaded: 0,
            uploaded: 0,
            left: 5,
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
                info: MetainfoContent {
                    name: "bundle".to_string(),
                    piece_length: 5,
                    pieces: vec![sha1(b"abcde"), sha1(b"fgh")],
                    file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                        files: vec![
                            MetainfoDirectoryFileInfo {
                                length: 3,
                                path: vec!["a.bin".to_string()],
                            },
                            MetainfoDirectoryFileInfo {
                                length: 5,
                                path: vec!["b.bin".to_string()],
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
}
