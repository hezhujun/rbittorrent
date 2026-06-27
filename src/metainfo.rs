use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tokio::fs::{File, read_dir};
use tokio::io::{AsyncReadExt, BufReader};
use sha1::{Sha1, Digest};
use serde::{Deserialize, Serialize};
use hex;
use urlencoding;

use crate::bittorrent_value::BittorrentValue;

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoFileInfo {
    pub length: u64,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoDirectoryFileInfo {
    pub length: u64,
    pub path: Vec<String>,
}

impl TryFrom<BittorrentValue> for MetainfoDirectoryFileInfo {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BittorrentValue) -> Result<Self, Self::Error> {
        match value {
            BittorrentValue::Dict(mut value) => {
                let length = match value.remove("length").ok_or("length not found")? {
                    BittorrentValue::Integer(value) => value as u64,
                    _ => return Err("length must be an integer".into()),
                };

                let path_raw = match value.remove("path").ok_or("path not found")? {
                    BittorrentValue::List(value) => {
                        let mut path = Vec::new();
                        for item in value {
                            match item {
                                BittorrentValue::String(value) => path.push(value),
                                BittorrentValue::Bytes(value) => path.push(String::from_utf8_lossy(&value).to_string()),
                                _ => return Err("path must be a list of strings".into()),
                            }
                        }
                        path
                    },
                    _ => return Err("path must be a list".into()),
                };

                if path_raw.is_empty() {
                    return Err("path must be a non-empty list".into());
                }

                let path = path_raw.into_iter().map(|s| urlencoding::decode(&s).map(|c| c.to_string())).collect::<Result<Vec<_>, _>>()?;

                Ok(MetainfoDirectoryFileInfo {
                    length,
                    path,
                })
            },
            _ => return Err("not a dict".into()),
        }
    }
}

impl From<MetainfoDirectoryFileInfo> for BittorrentValue {
    fn from(value: MetainfoDirectoryFileInfo) -> Self {
        Self::Dict(BTreeMap::from([
                ("length".to_string(), Self::Integer(value.length as i64)),
                ("path".to_string(), Self::List(value.path.into_iter().map(|s| {
                    Self::String(urlencoding::encode(&s).to_string())
                }).collect()))
        ]))
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoDirectoryInfo {
    pub files: Vec<MetainfoDirectoryFileInfo>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MetainfoFile {
    File(MetainfoFileInfo),
    Directory(MetainfoDirectoryInfo),
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoContent {
    pub name: String,
    pub piece_length: i64,
    pub pieces: Vec<[u8; 20]>,
    #[serde(flatten)]
    pub file_info: MetainfoFile,
}

impl TryFrom<BittorrentValue> for MetainfoContent {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BittorrentValue) -> Result<Self, Self::Error> {
        match value {
            BittorrentValue::Dict(mut value) => {
                let name_raw = match value.remove("name").ok_or("name not found")? {
                    BittorrentValue::String(value) => value,
                    BittorrentValue::Bytes(value) => String::from_utf8_lossy(&value).to_string(),
                    _ => return Err("name must be a string".into()),
                };

                let name = urlencoding::decode(&name_raw).map(|c| c.to_string())?;

                let piece_length = match value.remove("piece length").ok_or("piece_length not found")? {
                    BittorrentValue::Integer(value) => value,
                    _ => return Err("piece_length must be an integer".into()),
                };

                let pieces: Vec<[u8; 20]> = match value.remove("pieces").ok_or("pieces not found")? {
                    BittorrentValue::Bytes(value) =>  {
                        if value.len() % 20 != 0 {
                            return Err("pieces must be a list of 20-byte strings".into());
                        }
                        value.chunks_exact(20).map(|v| v.try_into().unwrap()).collect()
                    },
                    _ => return Err("pieces must be a list of 20-byte strings".into()),
                };
                
                let file_info = if value.contains_key("files") {
                    let files: Vec<MetainfoDirectoryFileInfo> = match value.remove("files").ok_or("files not found")? {
                        BittorrentValue::List(value) => value.into_iter()
                            .map(|v| v.try_into())
                            .collect::<Result<Vec<_>, _>>()?,
                        _ => return Err("files must be a list".into()),
                    };
                    MetainfoFile::Directory(MetainfoDirectoryInfo { files })
                } else {
                    let length = match value.remove("length").ok_or("length not found")? {
                        BittorrentValue::Integer(value) => value,
                        _ => return Err("length must be an integer".into()),
                    };
                    assert_eq!((length + piece_length - 1) / piece_length, pieces.len() as i64);
                    MetainfoFile::File(MetainfoFileInfo { length: length as u64 })
                };
                
                Ok(Self {
                    name,
                    piece_length,
                    pieces,
                    file_info,
                })
            },
            _ => return Err("not a dict".into()),
        }
    }
}

impl From<MetainfoContent> for BittorrentValue {
    fn from(value: MetainfoContent) -> Self {
        match value.file_info {
            MetainfoFile::File(info) => Self::Dict(
                BTreeMap::from([
                    ("name".to_string(), Self::String(urlencoding::encode(&value.name).to_string())),
                    ("piece length".to_string(), Self::Integer(value.piece_length)),
                    ("pieces".to_string(), Self::Bytes(value.pieces.concat())),
                    ("length".to_string(), Self::Integer(info.length as i64)),
                ])
            ),
            MetainfoFile::Directory(info) => Self::Dict(
                BTreeMap::from([
                    ("name".to_string(), Self::String(urlencoding::encode(&value.name).to_string())),
                    ("piece length".to_string(), Self::Integer(value.piece_length)),
                    ("pieces".to_string(), Self::Bytes(value.pieces.concat())),
                    ("files".to_string(), Self::List(
                        info.files.into_iter().map(|f| 
                            f.into()
                        ).collect()
                    )),
                ])
            )
        }
    }
}

impl std::fmt::Debug for MetainfoContent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pieces_str = if self.pieces.len() <= 2 {
            format!("{:?}", self.pieces.iter().map(|p| hex::encode(p)).collect::<Vec<_>>())
        } else {
            format!("[{:?}...{:?}]", hex::encode(self.pieces[0]), hex::encode(self.pieces[self.pieces.len() - 1]))
        };
        match &self.file_info {
            MetainfoFile::File(info) => {
                f.debug_struct("MetainfoContent")
                    .field("name", &self.name)
                    .field("piece_length", &self.piece_length)
                    .field("pieces", &pieces_str)
                    .field("length", &info.length)
                    .finish()
            }
            MetainfoFile::Directory(info) => {
                f.debug_struct("MetainfoContent")
                    .field("name", &self.name)
                    .field("piece_length", &self.piece_length)
                    .field("pieces", &pieces_str)
                    .field("files", &info.files)
                    .finish()
            }
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct Metainfo {
    pub announce: String,
    pub info: MetainfoContent,
}

impl TryFrom<BittorrentValue> for Metainfo {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BittorrentValue) -> Result<Self, Self::Error> {
        match value {
            BittorrentValue::Dict(mut value) => {
                let announce = match value.remove("announce").ok_or("announce not found")? {
                    BittorrentValue::String(value) => value,
                    BittorrentValue::Bytes(value) => String::from_utf8_lossy(&value).to_string(),
                    _ => return Err(Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, "announce must be a string"))),
                };
                
                let info = value.remove("info").ok_or("info not found")?.try_into()?;
                
                Ok(Self {
                    announce,
                    info,
                })
            },
            _ => return Err("not a dict".into()),
        }
    }
}

impl From<Metainfo> for BittorrentValue {
    fn from(value: Metainfo) -> Self {
        Self::Dict(
            BTreeMap::from([
                ("announce".to_string(), Self::String(value.announce)),
                ("info".to_string(), value.info.into()),
            ])
        )
    }
}

impl Metainfo {

    pub async fn create_metainfo(announce: String, path: impl AsRef<Path>, piece_size: u64) -> Result<Self, Box<dyn std::error::Error>> {
        if path.as_ref().is_file() {
            Self::create_metainfo_from_file(announce, path, piece_size).await
        } else {
            Self::create_metainfo_from_directory(announce, path, piece_size).await
        }
    }

    async fn create_metainfo_from_file(announce: String, path: impl AsRef<Path>, piece_size: u64) -> Result<Self, Box<dyn std::error::Error>> {
        if !path.as_ref().is_file() {
            return Err("path must be a file".into());
        }
        let filename = path.as_ref().file_name().unwrap().to_string_lossy().to_string();
        let (pieces, file_sizes) = Self::calc_pieces(&vec![path.as_ref().to_path_buf()], piece_size).await?;
        let size = file_sizes[0];

        let info = MetainfoContent {
            name: filename,
            piece_length: piece_size as i64,
            pieces: pieces,
            file_info: MetainfoFile::File(MetainfoFileInfo {
                length: size,
            }),
        };
        Ok(Self {
            announce,
            info,
        })
    }

    async fn create_metainfo_from_directory(announce: String, path: impl AsRef<Path>, piece_size: u64) -> Result<Self, Box<dyn std::error::Error>> {
        if !path.as_ref().is_dir() {
            return Err("path must be a directory".into());
        }
        let dirname = path.as_ref().file_name().unwrap().to_string_lossy().to_string();

        let mut dirs: Vec<(Vec<String>, _)> = vec![(vec![], path.as_ref().to_path_buf())];
        let mut file_infos: Vec<(Vec<String>, PathBuf)> = Vec::new();

        while !dirs.is_empty() {
            let dir = dirs.pop().unwrap();
            let dir_name = dir.1.file_name().unwrap().to_string_lossy().to_string();
            let mut entries = read_dir(dir.1).await?;
            while let Some(entry) = entries.next_entry().await? {
                if entry.path().is_file() {
                    file_infos.push((dir.0.clone(), entry.path()));
                } else if entry.path().is_dir() {
                    let mut sub_dir_name = dir.0.clone();
                    sub_dir_name.push(dir_name.clone());
                    dirs.push((sub_dir_name, entry.path()));
                }
            }
        }

        let (pieces, file_sizes) = Self::calc_pieces(&file_infos.iter().map(|(_, path)| path.clone()).collect::<Vec<_>>(), piece_size).await?;
        let file_values: Vec<MetainfoDirectoryFileInfo> = file_infos.into_iter().enumerate().map(|(idx, (dirpath, filepath))| {
            let mut path = dirpath;
            path.push(filepath.file_name().unwrap().to_string_lossy().to_string());
            MetainfoDirectoryFileInfo {
                length: file_sizes[idx],
                path
            }
        }).collect();
        let info = MetainfoContent {
            name: dirname,
            piece_length: piece_size as i64,
            pieces: pieces,
            file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                files: file_values,
            })
        };
        Ok(Self {
            announce,
            info,
        })
    }

    async fn calc_pieces(files: &Vec<PathBuf>, piece_size: u64) -> Result<(Vec<[u8; 20]>, Vec<u64>), Box<dyn std::error::Error>> {
        // 性能优化：先异步收集所有文件大小，用于预分配 Vec 容量
        let mut file_sizes: Vec<u64> = Vec::new();
        for filepath in files.iter() {
            let metadata = tokio::fs::metadata(filepath).await?;
            file_sizes.push(metadata.len());
        }

        let total_size: u64 = file_sizes.iter().sum();
        let estimated_pieces = ((total_size + piece_size - 1) / piece_size) as usize;
        let mut pieces: Vec<[u8; 20]> = Vec::with_capacity(estimated_pieces);

        if files.is_empty() {
            return Ok((pieces, file_sizes));
        }
        let mut file_iter = files.iter();
        let mut filepath = file_iter.next().unwrap();
        let mut file = File::open(filepath).await?;
        // 性能优化：使用更大的缓冲区（默认 8KB -> 256KB）
        let mut buffer_reader = BufReader::with_capacity(256 * 1024, file);
        let mut buffer = vec![0u8; piece_size as usize];

        let mut total_read = 0;
        loop {
            let mut current_read = 0;
            // 读取完整的 piece_size 或直到文件结束
            while total_read < piece_size as usize {
                current_read = buffer_reader.read(&mut buffer[total_read..]).await?;
                if current_read == 0 {
                    break; // 文件结束
                }
                total_read += current_read;
            }

            if current_read == 0 {
                if let Some(next_filepath) = file_iter.next() {
                    filepath = next_filepath;
                    file = File::open(filepath).await?;
                    // 性能优化：重用相同的缓冲区大小
                    buffer_reader = BufReader::with_capacity(256 * 1024, file);
                    continue; // 切换到下一个文件继续读取
                } else if total_read == 0 {
                    break; // 没有更多数据
                }
            }

            // 对读取的字节计算哈希
            let mut hasher = Sha1::new();
            hasher.update(&buffer[..total_read]);
            let result = hasher.finalize();
            pieces.push(result.into());
            total_read = 0;
        }

        assert_eq!(estimated_pieces,  pieces.len());
        
        Ok((pieces, file_sizes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ============= MetainfoDirectoryFileInfo Tests =============

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_success() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        dict.insert("path".to_string(), BittorrentValue::List(vec![
            BittorrentValue::String("test".to_string()),
            BittorrentValue::String("file.txt".to_string()),
        ]));
        let value = BittorrentValue::Dict(dict);
        
        let info: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(info.length, 1024);
        assert_eq!(info.path, vec!["test", "file.txt"]);
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_bytes_path() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(2048));
        dict.insert("path".to_string(), BittorrentValue::List(vec![
            BittorrentValue::Bytes(b"path".to_vec()),
            BittorrentValue::Bytes(b"to".to_vec()),
            BittorrentValue::Bytes(b"file.dat".to_vec()),
        ]));
        let value = BittorrentValue::Dict(dict);
        
        let info: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(info.length, 2048);
        assert_eq!(info.path, vec!["path", "to", "file.dat"]);
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_missing_length() {
        let mut dict = BTreeMap::new();
        dict.insert("path".to_string(), BittorrentValue::String("file.txt".to_string()));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<MetainfoDirectoryFileInfo, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_missing_path() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<MetainfoDirectoryFileInfo, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_wrong_types() {
        // length 不是 integer
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::String("not a number".to_string()));
        dict.insert("path".to_string(), BittorrentValue::String("file.txt".to_string()));
        let value = BittorrentValue::Dict(dict);
        let result: Result<MetainfoDirectoryFileInfo, _> = value.try_into();
        assert!(result.is_err());
        
        // path 不是 string/bytes
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        dict.insert("path".to_string(), BittorrentValue::Integer(123));
        let value = BittorrentValue::Dict(dict);
        let result: Result<MetainfoDirectoryFileInfo, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_not_dict() {
        let value = BittorrentValue::Integer(123);
        let result: Result<MetainfoDirectoryFileInfo, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_empty_path_list() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        dict.insert("path".to_string(), BittorrentValue::List(vec![]));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<MetainfoDirectoryFileInfo, _> = value.try_into();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("path must be a non-empty list"));
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_invalid_item_in_path_list() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        dict.insert("path".to_string(), BittorrentValue::List(vec![
            BittorrentValue::String("file.txt".to_string()),
            BittorrentValue::Integer(123), // 无效元素
        ]));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<MetainfoDirectoryFileInfo, _> = value.try_into();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("path must be a list of strings"));
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_mixed_types_path_list() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        dict.insert("path".to_string(), BittorrentValue::List(vec![
            BittorrentValue::String("dir".to_string()),
            BittorrentValue::Bytes(b"subdir".to_vec()),
            BittorrentValue::String("file.txt".to_string()),
        ]));
        let value = BittorrentValue::Dict(dict);
        
        let info: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(info.length, 1024);
        assert_eq!(info.path, vec!["dir", "subdir", "file.txt"]);
    }

    #[test]
    fn test_metainfo_directory_file_info_to_bittorrent_value() {
        let info = MetainfoDirectoryFileInfo {
            length: 4096,
            path: vec!["dir".to_string(), "file.bin".to_string()],
        };
        let value: BittorrentValue = info.into();
        
        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(dict.get("length"), Some(&BittorrentValue::Integer(4096)));
                assert_eq!(dict.get("path"), Some(&BittorrentValue::List(vec![
                    BittorrentValue::String("dir".to_string()),
                    BittorrentValue::String("file.bin".to_string()),
                ])));
            }
            _ => panic!("Expected Dict"),
        }
    }

    #[test]
    fn test_metainfo_directory_file_info_roundtrip() {
        let original = MetainfoDirectoryFileInfo {
            length: 8192,
            path: vec!["some".to_string(), "path".to_string(), "to".to_string(), "file.ext".to_string()],
        };
        let value: BittorrentValue = original.clone().into();
        let back: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(original, back);
    }

    // ============= MetainfoContent Tests =============

    #[test]
    fn test_metainfo_content_from_bittorrent_value_file_mode() {
        let pieces: Vec<u8> = (0..40).collect(); // 两个 piece，每个 20 字节
        let mut dict = BTreeMap::new();
        dict.insert("name".to_string(), BittorrentValue::String("test.txt".to_string()));
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert("pieces".to_string(), BittorrentValue::Bytes(pieces.clone()));
        dict.insert("length".to_string(), BittorrentValue::Integer(20000)); // 需要两个 piece
        let value = BittorrentValue::Dict(dict);
        
        let content: MetainfoContent = value.try_into().unwrap();
        assert_eq!(content.name, "test.txt");
        assert_eq!(content.piece_length, 16384);
        assert_eq!(content.pieces.len(), 2);
        match content.file_info {
            MetainfoFile::File(info) => assert_eq!(info.length, 20000),
            _ => panic!("Expected File"),
        }
    }

    #[test]
    fn test_metainfo_content_from_bittorrent_value_directory_mode() {
        let pieces: Vec<u8> = (0..60).collect(); // 三个 pieces
        let mut files_dict1 = BTreeMap::new();
        files_dict1.insert("length".to_string(), BittorrentValue::Integer(1024));
        files_dict1.insert("path".to_string(), BittorrentValue::List(vec![
            BittorrentValue::String("file1.txt".to_string()),
        ]));
        
        let mut files_dict2 = BTreeMap::new();
        files_dict2.insert("length".to_string(), BittorrentValue::Integer(2048));
        files_dict2.insert("path".to_string(), BittorrentValue::List(vec![
            BittorrentValue::String("file2.txt".to_string()),
        ]));
        
        let mut dict = BTreeMap::new();
        dict.insert("name".to_string(), BittorrentValue::String("mydir".to_string()));
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert("pieces".to_string(), BittorrentValue::Bytes(pieces.clone()));
        dict.insert("files".to_string(), BittorrentValue::List(vec![
            BittorrentValue::Dict(files_dict1),
            BittorrentValue::Dict(files_dict2),
        ]));
        let value = BittorrentValue::Dict(dict);
        
        let content: MetainfoContent = value.try_into().unwrap();
        assert_eq!(content.name, "mydir");
        assert_eq!(content.piece_length, 16384);
        assert_eq!(content.pieces.len(), 3);
        match content.file_info {
            MetainfoFile::Directory(info) => {
                assert_eq!(info.files.len(), 2);
                assert_eq!(info.files[0].length, 1024);
                assert_eq!(info.files[0].path, vec!["file1.txt"]);
                assert_eq!(info.files[1].length, 2048);
                assert_eq!(info.files[1].path, vec!["file2.txt"]);
            }
            _ => panic!("Expected Directory"),
        }
    }

    #[test]
    fn test_metainfo_content_from_bittorrent_value_missing_name() {
        let mut dict = BTreeMap::new();
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert("pieces".to_string(), BittorrentValue::Bytes(vec![0u8; 20]));
        dict.insert("length".to_string(), BittorrentValue::Integer(1000));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<MetainfoContent, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_content_from_bittorrent_value_missing_piece_length() {
        let mut dict = BTreeMap::new();
        dict.insert("name".to_string(), BittorrentValue::String("test.txt".to_string()));
        dict.insert("pieces".to_string(), BittorrentValue::Bytes(vec![0u8; 20]));
        dict.insert("length".to_string(), BittorrentValue::Integer(1000));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<MetainfoContent, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_content_from_bittorrent_value_missing_pieces() {
        let mut dict = BTreeMap::new();
        dict.insert("name".to_string(), BittorrentValue::String("test.txt".to_string()));
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert("length".to_string(), BittorrentValue::Integer(1000));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<MetainfoContent, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_content_from_bittorrent_value_invalid_pieces_length() {
        let mut dict = BTreeMap::new();
        dict.insert("name".to_string(), BittorrentValue::String("test.txt".to_string()));
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert("pieces".to_string(), BittorrentValue::Bytes(vec![0u8; 15])); // 不是 20 的倍数
        dict.insert("length".to_string(), BittorrentValue::Integer(1000));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<MetainfoContent, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_content_from_bittorrent_value_not_dict() {
        let value = BittorrentValue::String("not a dict".to_string());
        let result: Result<MetainfoContent, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_content_to_bittorrent_value_file_mode() {
        let content = MetainfoContent {
            name: "file.dat".to_string(),
            piece_length: 32768,
            pieces: vec![[1u8; 20], [2u8; 20]],
            file_info: MetainfoFile::File(MetainfoFileInfo { length: 5000 }),
        };
        let value: BittorrentValue = content.into();
        
        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(dict.get("name"), Some(&BittorrentValue::String("file.dat".to_string())));
                assert_eq!(dict.get("piece length"), Some(&BittorrentValue::Integer(32768)));
                assert_eq!(dict.get("length"), Some(&BittorrentValue::Integer(5000)));
                assert!(!dict.contains_key("files"));
                
                match dict.get("pieces") {
                    Some(BittorrentValue::Bytes(pieces)) => {
                        assert_eq!(pieces.len(), 40);
                    }
                    _ => panic!("Expected Bytes for pieces"),
                }
            }
            _ => panic!("Expected Dict"),
        }
    }

    #[test]
    fn test_metainfo_content_to_bittorrent_value_directory_mode() {
        let content = MetainfoContent {
            name: "mydir".to_string(),
            piece_length: 16384,
            pieces: vec![[0u8; 20]],
            file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                files: vec![
                    MetainfoDirectoryFileInfo { length: 100, path: vec!["a.txt".to_string()] },
                    MetainfoDirectoryFileInfo { length: 200, path: vec!["b.txt".to_string()] },
                ],
            }),
        };
        let value: BittorrentValue = content.into();
        
        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(dict.get("name"), Some(&BittorrentValue::String("mydir".to_string())));
                assert_eq!(dict.get("piece length"), Some(&BittorrentValue::Integer(16384)));
                assert!(!dict.contains_key("length"));
                
                match dict.get("files") {
                    Some(BittorrentValue::List(files)) => {
                        assert_eq!(files.len(), 2);
                    }
                    _ => panic!("Expected List for files"),
                }
            }
            _ => panic!("Expected Dict"),
        }
    }

    // ============= Metainfo Tests =============

    #[test]
    fn test_metainfo_from_bittorrent_value_success() {
        let pieces = vec![[0u8; 20]];
        let mut info_dict = BTreeMap::new();
        info_dict.insert("name".to_string(), BittorrentValue::String("test.torrent".to_string()));
        info_dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        info_dict.insert("pieces".to_string(), BittorrentValue::Bytes(pieces.concat()));
        info_dict.insert("length".to_string(), BittorrentValue::Integer(10000));
        
        let mut dict = BTreeMap::new();
        dict.insert("announce".to_string(), BittorrentValue::String("http://tracker.example.com".to_string()));
        dict.insert("info".to_string(), BittorrentValue::Dict(info_dict));
        let value = BittorrentValue::Dict(dict);
        
        let metainfo: Metainfo = value.try_into().unwrap();
        assert_eq!(metainfo.announce, "http://tracker.example.com");
        assert_eq!(metainfo.info.name, "test.torrent");
        assert_eq!(metainfo.info.piece_length, 16384);
    }

    #[test]
    fn test_metainfo_from_bittorrent_value_announce_as_bytes() {
        let pieces = vec![[0u8; 20]];
        let mut info_dict = BTreeMap::new();
        info_dict.insert("name".to_string(), BittorrentValue::String("test.torrent".to_string()));
        info_dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        info_dict.insert("pieces".to_string(), BittorrentValue::Bytes(pieces.concat()));
        info_dict.insert("length".to_string(), BittorrentValue::Integer(10000));
        
        let mut dict = BTreeMap::new();
        dict.insert("announce".to_string(), BittorrentValue::Bytes(b"http://tracker.example.com".to_vec()));
        dict.insert("info".to_string(), BittorrentValue::Dict(info_dict));
        let value = BittorrentValue::Dict(dict);
        
        let metainfo: Metainfo = value.try_into().unwrap();
        assert_eq!(metainfo.announce, "http://tracker.example.com");
    }

    #[test]
    fn test_metainfo_from_bittorrent_value_missing_announce() {
        let pieces = vec![[0u8; 20]];
        let mut info_dict = BTreeMap::new();
        info_dict.insert("name".to_string(), BittorrentValue::String("test.torrent".to_string()));
        info_dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        info_dict.insert("pieces".to_string(), BittorrentValue::Bytes(pieces.concat()));
        info_dict.insert("length".to_string(), BittorrentValue::Integer(10000));
        
        let mut dict = BTreeMap::new();
        dict.insert("info".to_string(), BittorrentValue::Dict(info_dict));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<Metainfo, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_from_bittorrent_value_missing_info() {
        let mut dict = BTreeMap::new();
        dict.insert("announce".to_string(), BittorrentValue::String("http://tracker.example.com".to_string()));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<Metainfo, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_from_bittorrent_value_announce_wrong_type() {
        let pieces = vec![[0u8; 20]];
        let mut info_dict = BTreeMap::new();
        info_dict.insert("name".to_string(), BittorrentValue::String("test.torrent".to_string()));
        info_dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        info_dict.insert("pieces".to_string(), BittorrentValue::Bytes(pieces.concat()));
        info_dict.insert("length".to_string(), BittorrentValue::Integer(10000));
        
        let mut dict = BTreeMap::new();
        dict.insert("announce".to_string(), BittorrentValue::Integer(12345));
        dict.insert("info".to_string(), BittorrentValue::Dict(info_dict));
        let value = BittorrentValue::Dict(dict);
        
        let result: Result<Metainfo, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_from_bittorrent_value_not_dict() {
        let value = BittorrentValue::List(vec![]);
        let result: Result<Metainfo, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_to_bittorrent_value() {
        let metainfo = Metainfo {
            announce: "http://tracker.test.com/announce".to_string(),
            info: MetainfoContent {
                name: "myfile.bin".to_string(),
                piece_length: 8192,
                pieces: vec![[1u8; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo { length: 12345 }),
            },
        };
        let value: BittorrentValue = metainfo.into();
        
        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(dict.get("announce"), Some(&BittorrentValue::String("http://tracker.test.com/announce".to_string())));
                assert!(dict.contains_key("info"));
            }
            _ => panic!("Expected Dict"),
        }
    }

    #[test]
    fn test_metainfo_roundtrip() {
        let original = Metainfo {
            announce: "udp://tracker.opentrackr.org:1337".to_string(),
            info: MetainfoContent {
                name: "ubuntu.iso".to_string(),
                piece_length: 524288,
                pieces: vec![[0xAA; 20], [0xBB; 20], [0xCC; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo { length: 1500000 }),
            },
        };
        
        let value: BittorrentValue = original.clone().into();
        let back: Metainfo = value.try_into().unwrap();
        assert_eq!(original, back);
    }

    #[test]
    fn test_metainfo_with_directory_roundtrip() {
        let original = Metainfo {
            announce: "http://tracker.example.com/announce".to_string(),
            info: MetainfoContent {
                name: "my_folder".to_string(),
                piece_length: 262144,
                pieces: vec![[0x11; 20]],
                file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                    files: vec![
                        MetainfoDirectoryFileInfo {
                            length: 1024,
                            path: vec!["file1.txt".to_string()],
                        },
                        MetainfoDirectoryFileInfo {
                            length: 2048,
                            path: vec!["subdir".to_string(), "file2.txt".to_string()],
                        },
                    ],
                }),
            },
        };
        
        let value: BittorrentValue = original.clone().into();
        let back: Metainfo = value.try_into().unwrap();
        assert_eq!(original, back);
    }

    // ============= create_metainfo Tests =============

    #[tokio::test]
    async fn test_create_metainfo_single_file() {
        use tokio::fs::File;
        use tokio::io::AsyncWriteExt;
        
        let temp_dir = tempfile::TempDir::new().unwrap();
        let file_path = temp_dir.path().join("test_file.txt");
        
        // 创建测试文件
        let mut file = File::create(&file_path).await.unwrap();
        file.write_all(b"Hello, World! This is a test file content.").await.unwrap();
        file.flush().await.unwrap();
        drop(file);
        
        let announce = "http://tracker.example.com/announce".to_string();
        let piece_size = 16384u64;
        
        let metainfo = Metainfo::create_metainfo(announce.clone(), &file_path, piece_size)
            .await
            .unwrap();
        
        assert_eq!(metainfo.announce, announce);
        assert_eq!(metainfo.info.name, "test_file.txt");
        assert_eq!(metainfo.info.piece_length, piece_size as i64);
        assert!(!metainfo.info.pieces.is_empty());
        
        match metainfo.info.file_info {
            MetainfoFile::File(info) => {
                assert_eq!(info.length, 42); // "Hello, World! This is a test file content.".len()
            }
            _ => panic!("Expected MetainfoFile::File"),
        }
    }

    #[tokio::test]
    async fn test_create_metainfo_directory() {
        use tokio::fs::File;
        use tokio::io::AsyncWriteExt;
        
        let temp_dir = tempfile::TempDir::new().unwrap();
        let test_dir = temp_dir.path().join("test_directory");
        tokio::fs::create_dir(&test_dir).await.unwrap();
        
        // 创建多个测试文件
        let file1_path = test_dir.join("file1.txt");
        let mut file1 = File::create(&file1_path).await.unwrap();
        file1.write_all(b"Content of file 1").await.unwrap();
        file1.flush().await.unwrap();
        drop(file1);
        
        let file2_path = test_dir.join("file2.txt");
        let mut file2 = File::create(&file2_path).await.unwrap();
        file2.write_all(b"Content of file 2").await.unwrap();
        file2.flush().await.unwrap();
        drop(file2);
        
        let announce = "http://tracker.example.com/announce".to_string();
        let piece_size = 16384u64;
        
        let metainfo = Metainfo::create_metainfo(announce.clone(), &test_dir, piece_size)
            .await
            .unwrap();
        
        assert_eq!(metainfo.announce, announce);
        assert_eq!(metainfo.info.name, "test_directory");
        assert_eq!(metainfo.info.piece_length, piece_size as i64);
        assert!(!metainfo.info.pieces.is_empty());
        
        match metainfo.info.file_info {
            MetainfoFile::Directory(info) => {
                assert_eq!(info.files.len(), 2);
                let mut found_files = std::collections::HashSet::new();
                for file_info in info.files {
                    found_files.insert(file_info.path.last().unwrap().clone());
                }
                assert!(found_files.contains("file1.txt"));
                assert!(found_files.contains("file2.txt"));
            }
            _ => panic!("Expected MetainfoFile::Directory"),
        }
    }

    #[tokio::test]
    async fn test_create_metainfo_directory_with_subdirectories() {
        use tokio::fs::File;
        use tokio::io::AsyncWriteExt;
        
        let temp_dir = tempfile::TempDir::new().unwrap();
        let test_dir = temp_dir.path().join("test_directory");
        tokio::fs::create_dir(&test_dir).await.unwrap();
        
        // 创建子目录
        let sub_dir = test_dir.join("subdir");
        tokio::fs::create_dir(&sub_dir).await.unwrap();
        
        // 在子目录中创建文件
        let file_path = sub_dir.join("file_in_subdir.txt");
        let mut file = File::create(&file_path).await.unwrap();
        file.write_all(b"Content in subdirectory").await.unwrap();
        file.flush().await.unwrap();
        drop(file);
        
        let announce = "http://tracker.example.com/announce".to_string();
        let piece_size = 16384u64;
        
        let metainfo = Metainfo::create_metainfo(announce.clone(), &test_dir, piece_size)
            .await
            .unwrap();
        
        assert_eq!(metainfo.announce, announce);
        assert_eq!(metainfo.info.name, "test_directory");
        
        match metainfo.info.file_info {
            MetainfoFile::Directory(info) => {
                assert_eq!(info.files.len(), 1);
                // 验证路径包含子目录信息
                assert!(info.files[0].path.iter().any(|p| p == "subdir" || p.contains("subdir")));
            }
            _ => panic!("Expected MetainfoFile::Directory"),
        }
    }

    #[tokio::test]
    async fn test_create_metainfo_empty_file() {
        use tokio::fs::File;
        
        let temp_dir = tempfile::TempDir::new().unwrap();
        let file_path = temp_dir.path().join("empty_file.txt");
        
        // 创建空文件
        File::create(&file_path).await.unwrap();
        
        let announce = "http://tracker.example.com/announce".to_string();
        let piece_size = 16384u64;
        
        let metainfo = Metainfo::create_metainfo(announce.clone(), &file_path, piece_size)
            .await
            .unwrap();
        
        assert_eq!(metainfo.announce, announce);
        assert_eq!(metainfo.info.name, "empty_file.txt");
        
        match metainfo.info.file_info {
            MetainfoFile::File(info) => {
                assert_eq!(info.length, 0);
            }
            _ => panic!("Expected MetainfoFile::File"),
        }
    }

    #[tokio::test]
    async fn test_create_metainfo_large_file() {
        use tokio::fs::File;
        use tokio::io::AsyncWriteExt;
        
        let temp_dir = tempfile::TempDir::new().unwrap();
        let file_path = temp_dir.path().join("large_file.bin");
        
        // 创建一个大于 piece_size 的文件
        let mut file = File::create(&file_path).await.unwrap();
        let data = vec![0u8; 32768]; // 32KB
        file.write_all(&data).await.unwrap();
        file.flush().await.unwrap();
        drop(file);
        
        let announce = "http://tracker.example.com/announce".to_string();
        let piece_size = 16384u64; // 16KB
        
        let metainfo = Metainfo::create_metainfo(announce.clone(), &file_path, piece_size)
            .await
            .unwrap();
        
        assert_eq!(metainfo.announce, announce);
        assert_eq!(metainfo.info.pieces.len(), 2); // 32KB / 16KB = 2 pieces
        
        match metainfo.info.file_info {
            MetainfoFile::File(info) => {
                assert_eq!(info.length, 32768);
            }
            _ => panic!("Expected MetainfoFile::File"),
        }
    }

    #[tokio::test]
    async fn test_create_metainfo_nonexistent_path() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let nonexistent_path = temp_dir.path().join("nonexistent_file.txt");
        
        let announce = "http://tracker.example.com/announce".to_string();
        let piece_size = 16384u64;
        
        let result = Metainfo::create_metainfo(announce, &nonexistent_path, piece_size).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_create_metainfo_multiple_pieces_calculation() {
        use tokio::fs::File;
        use tokio::io::AsyncWriteExt;
        
        let temp_dir = tempfile::TempDir::new().unwrap();
        let file_path = temp_dir.path().join("multi_piece_file.bin");
        
        // 创建一个文件，大小是 piece_size 的 2.5 倍
        let mut file = File::create(&file_path).await.unwrap();
        let piece_size = 100u64;
        let file_size = piece_size * 2 + piece_size / 2; // 250 字节
        let data = vec![0xABu8; file_size as usize];
        file.write_all(&data).await.unwrap();
        file.flush().await.unwrap();
        drop(file);
        
        let announce = "http://tracker.example.com/announce".to_string();
        
        let metainfo = Metainfo::create_metainfo(announce.clone(), &file_path, piece_size)
            .await
            .unwrap();
        
        // 应该有 3 个 pieces (前两个 100 字节，最后一个 50 字节)
        assert_eq!(metainfo.info.pieces.len(), 3);
        
        match metainfo.info.file_info {
            MetainfoFile::File(info) => {
                assert_eq!(info.length, file_size);
            }
            _ => panic!("Expected MetainfoFile::File"),
        }
    }

    // ============= URL Encoding Tests =============

    #[test]
    fn test_url_encoded_filename_in_file_mode() {
        // 测试包含特殊字符的文件名（单文件模式）
        let pieces = vec![[0u8; 20]];
        let mut dict = BTreeMap::new();
        // 文件名包含空格和特殊字符，已 URL 编码
        dict.insert("name".to_string(), BittorrentValue::String("my%20file%20name.txt".to_string()));
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert("pieces".to_string(), BittorrentValue::Bytes(pieces.concat()));
        dict.insert("length".to_string(), BittorrentValue::Integer(1000));
        let value = BittorrentValue::Dict(dict);
        
        let content: MetainfoContent = value.try_into().unwrap();
        // 解码后应该得到原始文件名
        assert_eq!(content.name, "my file name.txt");
    }

    #[test]
    fn test_url_encoded_filename_in_directory_mode() {
        // 测试包含特殊字符的目录名（目录模式）
        let pieces = vec![[0u8; 20]];
        let mut files_dict = BTreeMap::new();
        files_dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        files_dict.insert("path".to_string(), BittorrentValue::List(vec![
            BittorrentValue::String("file%2Btest.txt".to_string()),
        ]));
        
        let mut dict = BTreeMap::new();
        dict.insert("name".to_string(), BittorrentValue::String("my%23folder".to_string()));
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert("pieces".to_string(), BittorrentValue::Bytes(pieces.concat()));
        dict.insert("files".to_string(), BittorrentValue::List(vec![
            BittorrentValue::Dict(files_dict),
        ]));
        let value = BittorrentValue::Dict(dict);
        
        let content: MetainfoContent = value.try_into().unwrap();
        assert_eq!(content.name, "my#folder"); // %23 解码为 #
        match content.file_info {
            MetainfoFile::Directory(info) => {
                assert_eq!(info.files[0].path, vec!["file+test.txt"]); // %2B 解码为 +
            }
            _ => panic!("Expected Directory"),
        }
    }

    #[test]
    fn test_url_encoded_path_components() {
        // 测试路径组件中的 URL 编码
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(2048));
        dict.insert("path".to_string(), BittorrentValue::List(vec![
            BittorrentValue::String("dir%20with%20spaces".to_string()),
            BittorrentValue::String("sub%2Fdir".to_string()),
            BittorrentValue::String("file%3Fname%26test.dat".to_string()),
        ]));
        let value = BittorrentValue::Dict(dict);
        
        let info: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(info.path, vec![
            "dir with spaces",
            "sub/dir",
            "file?name&test.dat"
        ]);
    }

    #[test]
    fn test_url_encoding_roundtrip_file_mode() {
        // 测试文件名的 URL 编码往返
        let original_name = "test file (2024).txt";
        let content = MetainfoContent {
            name: original_name.to_string(),
            piece_length: 16384,
            pieces: vec![[0u8; 20]],
            file_info: MetainfoFile::File(MetainfoFileInfo { length: 1000 }),
        };
        
        // 转换为 BittorrentValue 时应该编码
        let value: BittorrentValue = content.clone().into();
        match &value {
            BittorrentValue::Dict(dict) => {
                match dict.get("name") {
                    Some(BittorrentValue::String(encoded_name)) => {
                        // 验证已编码
                        assert_eq!(encoded_name, "test%20file%20%282024%29.txt");
                    }
                    _ => panic!("Expected String for name"),
                }
            }
            _ => panic!("Expected Dict"),
        }
        
        // 转换回来时应该解码
        let back: MetainfoContent = value.try_into().unwrap();
        assert_eq!(back.name, original_name);
    }

    #[test]
    fn test_url_encoding_roundtrip_directory_mode() {
        // 测试目录名和路径的 URL 编码往返
        let original_name = "my folder/test";
        let original = MetainfoContent {
            name: original_name.to_string(),
            piece_length: 16384,
            pieces: vec![[0u8; 20]],
            file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                files: vec![
                    MetainfoDirectoryFileInfo {
                        length: 1024,
                        path: vec!["file with spaces.txt".to_string()],
                    },
                    MetainfoDirectoryFileInfo {
                        length: 2048,
                        path: vec!["sub#dir".to_string(), "file?query=value.dat".to_string()],
                    },
                ],
            }),
        };
        
        // 转换为 BittorrentValue
        let value: BittorrentValue = original.clone().into();
        
        // 验证 name 字段已编码
        match &value {
            BittorrentValue::Dict(dict) => {
                match dict.get("name") {
                    Some(BittorrentValue::String(encoded_name)) => {
                        assert_eq!(encoded_name, "my%20folder%2Ftest");
                    }
                    _ => panic!("Expected String for name"),
                }
            }
            _ => panic!("Expected Dict"),
        }
        
        // 转换回来应该解码
        let back: MetainfoContent = value.try_into().unwrap();
        assert_eq!(back.name, original_name);
        match back.file_info {
            MetainfoFile::Directory(info) => {
                assert_eq!(info.files.len(), 2);
                assert_eq!(info.files[0].path, vec!["file with spaces.txt"]);
                assert_eq!(info.files[1].path, vec!["sub#dir", "file?query=value.dat"]);
            }
            _ => panic!("Expected Directory"),
        }
    }

    #[test]
    fn test_special_characters_in_filename() {
        // 测试各种特殊字符的编码和解码
        let special_chars = vec![
            ("file name.txt", "file%20name.txt"),
            ("file%name.txt", "file%25name.txt"),
            ("file&name.txt", "file%26name.txt"),
            ("file=name.txt", "file%3Dname.txt"),
            ("file+name.txt", "file%2Bname.txt"),
            ("file#name.txt", "file%23name.txt"),
        ];
        
        for (original, expected_encoded) in special_chars {
            let mut dict = BTreeMap::new();
            dict.insert("name".to_string(), BittorrentValue::String(expected_encoded.to_string()));
            dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
            dict.insert("pieces".to_string(), BittorrentValue::Bytes(vec![0u8; 20]));
            dict.insert("length".to_string(), BittorrentValue::Integer(1000));
            let value = BittorrentValue::Dict(dict);
            
            let content: MetainfoContent = value.try_into().unwrap();
            assert_eq!(content.name, original, "Failed to decode: {}", expected_encoded);
        }
    }

    #[test]
    fn test_non_ascii_characters_in_path() {
        // 测试非 ASCII 字符（UTF-8）
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        dict.insert("path".to_string(), BittorrentValue::List(vec![
            BittorrentValue::String("中文".to_string()),
            BittorrentValue::String("文件名.txt".to_string()),
        ]));
        let value = BittorrentValue::Dict(dict);
        
        let info: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(info.path, vec!["中文", "文件名.txt"]);
    }

    #[test]
    fn test_directory_file_info_to_bittorrent_value_with_encoding() {
        // 测试转换到 BittorrentValue 时的编码
        let info = MetainfoDirectoryFileInfo {
            length: 4096,
            path: vec!["dir with spaces".to_string(), "file&name.bin".to_string()],
        };
        let value: BittorrentValue = info.into();
        
        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(dict.get("length"), Some(&BittorrentValue::Integer(4096)));
                match dict.get("path") {
                    Some(BittorrentValue::List(path_list)) => {
                        assert_eq!(path_list.len(), 2);
                        assert_eq!(path_list[0], BittorrentValue::String("dir%20with%20spaces".to_string()));
                        assert_eq!(path_list[1], BittorrentValue::String("file%26name.bin".to_string()));
                    }
                    _ => panic!("Expected List for path"),
                }
            }
            _ => panic!("Expected Dict"),
        }
    }

    #[test]
    fn test_full_metainfo_url_encoding_roundtrip() {
        // 测试完整的 Metainfo 往返，包含 URL 编码
        let original = Metainfo {
            announce: "http://tracker.example.com/announce".to_string(),
            info: MetainfoContent {
                name: "ubuntu 22.04 LTS".to_string(),
                piece_length: 524288,
                pieces: vec![[0xAA; 20], [0xBB; 20]],
                file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                    files: vec![
                        MetainfoDirectoryFileInfo {
                            length: 1024,
                            path: vec!["ubuntu-22.04-desktop.iso".to_string()],
                        },
                        MetainfoDirectoryFileInfo {
                            length: 2048,
                            path: vec!["docs".to_string(), "README & INSTALL.txt".to_string()],
                        },
                    ],
                }),
            },
        };
        
        // 转换为 BittorrentValue 并验证编码
        let value: BittorrentValue = original.clone().into();
        
        // 转换回来应该得到原始数据
        let back: Metainfo = value.try_into().unwrap();
        assert_eq!(back.info.name, "ubuntu 22.04 LTS");
        match back.info.file_info {
            MetainfoFile::Directory(info) => {
                assert_eq!(info.files.len(), 2);
                assert_eq!(info.files[0].path, vec!["ubuntu-22.04-desktop.iso"]);
                assert_eq!(info.files[1].path, vec!["docs", "README & INSTALL.txt"]);
            }
            _ => panic!("Expected Directory"),
        }
    }
}
