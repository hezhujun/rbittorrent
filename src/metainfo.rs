use hex;
use rand::seq::SliceRandom;
use serde::{Deserialize, Serialize};
use sha1::{Digest as Sha1Digest, Sha1};
use sha2::{Digest as Sha2Digest, Sha256};
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use tokio::fs::{File, read_dir};
use tokio::io::{AsyncReadExt, BufReader};

use crate::bencode::BencodeValue;
use crate::bittorrent_value::BittorrentValue;

fn is_safe_path_component(component: &str) -> bool {
    !component.is_empty()
        && component != "."
        && component != ".."
        && !component.contains('/')
        && !component.contains('\\')
        && !component.contains('\0')
}

pub fn parse_announce_list(
    value: BittorrentValue,
) -> Result<Vec<Vec<String>>, Box<dyn std::error::Error>> {
    let BittorrentValue::List(tiers) = value else {
        return Err("announce-list must be a list".into());
    };

    tiers
        .into_iter()
        .map(|tier| {
            let BittorrentValue::List(urls) = tier else {
                return Err("each announce-list tier must be a list".into());
            };
            urls.into_iter()
                .map(|url| match url {
                    BittorrentValue::String(url) => Ok(url),
                    BittorrentValue::Bytes(url) => Ok(String::from_utf8(url)?),
                    _ => Err("announce-list URL must be a string".into()),
                })
                .collect()
        })
        .collect()
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoNode {
    pub host: String,
    pub port: u16,
}

pub type MetainfoNodeResolveFuture =
    Pin<Box<dyn Future<Output = std::io::Result<Vec<SocketAddr>>> + Send>>;

pub trait MetainfoNodeResolver {
    fn resolve(&self, host: String, port: u16) -> MetainfoNodeResolveFuture;
}

pub struct TokioMetainfoNodeResolver;

impl MetainfoNodeResolver for TokioMetainfoNodeResolver {
    fn resolve(&self, host: String, port: u16) -> MetainfoNodeResolveFuture {
        Box::pin(async move {
            Ok(tokio::net::lookup_host((host.as_str(), port))
                .await?
                .collect())
        })
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct MetainfoNodeResolutionFailure {
    pub node: MetainfoNode,
    pub error: String,
}

#[derive(Debug, Default, Eq, PartialEq)]
pub struct MetainfoNodeResolution {
    pub addresses: Vec<SocketAddrV4>,
    pub failures: Vec<MetainfoNodeResolutionFailure>,
}

pub fn parse_nodes(
    value: BittorrentValue,
) -> Result<Vec<MetainfoNode>, Box<dyn std::error::Error>> {
    let BittorrentValue::List(nodes) = value else {
        return Err("nodes must be a list".into());
    };
    nodes
        .into_iter()
        .map(|node| {
            let BittorrentValue::List(mut fields) = node else {
                return Err("each nodes entry must be a list".into());
            };
            if fields.len() != 2 {
                return Err("each nodes entry must contain host and port".into());
            }
            let port = match fields.pop().unwrap() {
                BittorrentValue::Integer(port) => u16::try_from(port)
                    .ok()
                    .filter(|port| *port != 0)
                    .ok_or("node port must be between 1 and 65535")?,
                _ => return Err("node port must be an integer".into()),
            };
            let host = match fields.pop().unwrap() {
                BittorrentValue::String(host) => host,
                BittorrentValue::Bytes(host) => String::from_utf8(host)?,
                _ => return Err("node host must be a string".into()),
            };
            if host.is_empty() {
                return Err("node host must not be empty".into());
            }
            Ok(MetainfoNode { host, port })
        })
        .collect()
}

#[derive(Debug, Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoFileAttributes {
    pub symlink: bool,
    pub executable: bool,
    pub hidden: bool,
    pub padding: bool,
}

impl TryFrom<BittorrentValue> for MetainfoFileAttributes {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BittorrentValue) -> Result<Self, Self::Error> {
        let bytes = match value {
            BittorrentValue::String(value) => value.into_bytes(),
            BittorrentValue::Bytes(value) => value,
            _ => return Err("attr must be a string".into()),
        };
        let mut attributes = Self::default();
        for attribute in bytes {
            match attribute {
                b'l' => attributes.symlink = true,
                b'x' => attributes.executable = true,
                b'h' => attributes.hidden = true,
                b'p' => attributes.padding = true,
                _ => {}
            }
        }
        Ok(attributes)
    }
}

impl From<MetainfoFileAttributes> for BittorrentValue {
    fn from(value: MetainfoFileAttributes) -> Self {
        let mut attributes = Vec::with_capacity(4);
        if value.symlink {
            attributes.push(b'l');
        }
        if value.executable {
            attributes.push(b'x');
        }
        if value.hidden {
            attributes.push(b'h');
        }
        if value.padding {
            attributes.push(b'p');
        }
        Self::Bytes(attributes)
    }
}

impl MetainfoFileAttributes {
    pub fn is_empty(&self) -> bool {
        !self.symlink && !self.executable && !self.hidden && !self.padding
    }
}

fn parse_file_sha1(value: BittorrentValue) -> Result<[u8; 20], Box<dyn std::error::Error>> {
    let bytes = match value {
        BittorrentValue::String(value) => value.into_bytes(),
        BittorrentValue::Bytes(value) => value,
        _ => return Err("sha1 must be a 20-byte string".into()),
    };
    bytes
        .try_into()
        .map_err(|_| "sha1 must be a 20-byte string".into())
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoFileInfo {
    pub length: u64,
    #[serde(default)]
    pub attributes: MetainfoFileAttributes,
    #[serde(default)]
    pub sha1: Option<[u8; 20]>,
}

impl MetainfoFileInfo {
    pub fn new(length: u64) -> Self {
        Self {
            length,
            attributes: MetainfoFileAttributes::default(),
            sha1: None,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoDirectoryFileInfo {
    pub length: u64,
    pub path: Vec<String>,
    #[serde(default)]
    pub attributes: MetainfoFileAttributes,
    #[serde(default)]
    pub sha1: Option<[u8; 20]>,
    #[serde(default)]
    pub symlink_path: Option<Vec<String>>,
}

impl TryFrom<BittorrentValue> for MetainfoDirectoryFileInfo {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BittorrentValue) -> Result<Self, Self::Error> {
        match value {
            BittorrentValue::Dict(mut value) => {
                let attributes = value
                    .remove("attr")
                    .map(MetainfoFileAttributes::try_from)
                    .transpose()?
                    .unwrap_or_default();
                let length = match value.remove("length") {
                    Some(BittorrentValue::Integer(value)) if value >= 0 => value as u64,
                    Some(BittorrentValue::Integer(_)) => {
                        return Err("length must be non-negative".into());
                    }
                    Some(_) => return Err("length must be an integer".into()),
                    None if attributes.symlink => 0,
                    None => return Err("length not found".into()),
                };
                if attributes.symlink && length != 0 {
                    return Err("symlink length must be zero".into());
                }

                let path = match value.remove("path") {
                    Some(BittorrentValue::List(value)) => {
                        let mut path = Vec::new();
                        for item in value {
                            match item {
                                BittorrentValue::String(value) => path.push(value),
                                BittorrentValue::Bytes(value) => {
                                    path.push(String::from_utf8(value)?)
                                }
                                _ => return Err("path must be a list of strings".into()),
                            }
                        }
                        path
                    }
                    Some(_) => return Err("path must be a list".into()),
                    None if attributes.padding => Vec::new(),
                    None => return Err("path not found".into()),
                };

                if path.is_empty() && !attributes.padding {
                    return Err("path must be a non-empty list".into());
                }
                if path
                    .iter()
                    .any(|component| !is_safe_path_component(component))
                {
                    return Err("path contains an unsafe component".into());
                }

                let sha1 = value.remove("sha1").map(parse_file_sha1).transpose()?;
                let symlink_path = match value.remove("symlink path") {
                    Some(BittorrentValue::List(value)) => {
                        let mut path = Vec::new();
                        for item in value {
                            match item {
                                BittorrentValue::String(value) => path.push(value),
                                BittorrentValue::Bytes(value) => {
                                    path.push(String::from_utf8(value)?)
                                }
                                _ => {
                                    return Err("symlink path must be a list of strings".into());
                                }
                            }
                        }
                        if path.is_empty() {
                            return Err("symlink path must be a non-empty list".into());
                        }
                        if path
                            .iter()
                            .any(|component| !is_safe_path_component(component))
                        {
                            return Err("symlink path contains an unsafe component".into());
                        }
                        Some(path)
                    }
                    Some(_) => return Err("symlink path must be a list".into()),
                    None => None,
                };
                if attributes.symlink && symlink_path.is_none() {
                    return Err("symlink path not found".into());
                }

                Ok(MetainfoDirectoryFileInfo {
                    length,
                    path,
                    attributes,
                    sha1,
                    symlink_path,
                })
            }
            _ => Err("not a dict".into()),
        }
    }
}

impl From<MetainfoDirectoryFileInfo> for BittorrentValue {
    fn from(value: MetainfoDirectoryFileInfo) -> Self {
        let mut fields =
            BTreeMap::from([("length".to_string(), Self::Integer(value.length as i64))]);
        if !value.path.is_empty() || !value.attributes.padding {
            fields.insert(
                "path".to_string(),
                Self::List(value.path.into_iter().map(Self::String).collect()),
            );
        }
        if !value.attributes.is_empty() {
            fields.insert("attr".to_string(), value.attributes.into());
        }
        if let Some(sha1) = value.sha1 {
            fields.insert("sha1".to_string(), Self::Bytes(sha1.to_vec()));
        }
        if let Some(path) = value.symlink_path {
            fields.insert(
                "symlink path".to_string(),
                Self::List(path.into_iter().map(Self::String).collect()),
            );
        }
        Self::Dict(fields)
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoDirectoryInfo {
    pub files: Vec<MetainfoDirectoryFileInfo>,
}

fn validate_symlink_targets(
    files: &[MetainfoDirectoryFileInfo],
) -> Result<(), Box<dyn std::error::Error>> {
    let regular_file_paths: HashSet<&[String]> = files
        .iter()
        .filter(|file| !file.attributes.symlink && !file.attributes.padding)
        .map(|file| file.path.as_slice())
        .collect();

    for file in files.iter().filter(|file| file.attributes.symlink) {
        let target = file
            .symlink_path
            .as_deref()
            .expect("symlink entries are required to have a target during parsing");
        if !regular_file_paths.contains(target) {
            return Err("symlink target must reference a regular file in the torrent".into());
        }
    }
    Ok(())
}

fn validate_padding_files(
    files: &[MetainfoDirectoryFileInfo],
    piece_length: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut file_start = 0_u64;
    for file in files {
        if file.attributes.padding {
            let offset_in_piece = file_start % piece_length;
            let expected_length = piece_length - offset_in_piece;
            if offset_in_piece == 0 || file.length != expected_length {
                return Err("padding file must fill the remainder of a piece".into());
            }
        }
        file_start = file_start
            .checked_add(file.length)
            .ok_or("torrent total length overflow")?;
    }
    Ok(())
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

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoV2File {
    pub path: Vec<String>,
    pub length: u64,
    pub pieces_root: Option<[u8; 32]>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MetainfoV2PieceLocation {
    pub file_index: usize,
    pub path: Vec<String>,
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoV2Content {
    pub name: String,
    pub piece_length: u64,
    pub files: Vec<MetainfoV2File>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetainfoV2 {
    pub announce: String,
    pub announce_list: Option<Vec<Vec<String>>>,
    pub nodes: Option<Vec<MetainfoNode>>,
    pub private: bool,
    pub info: MetainfoV2Content,
    pub piece_layers: BTreeMap<[u8; 32], Vec<[u8; 32]>>,
}

/// Owned verification inputs for one v2 piece, without copying the file tree or layers.
/// Missing roots/layers retain the parser-invariant checks at verification time.
#[derive(Clone, Copy)]
pub(crate) struct V2PieceVerification {
    root: Option<[u8; 32]>,
    layer: Option<[u8; 32]>,
    single_piece_file: bool,
    piece_length: u64,
    expected_length: u64,
}

impl V2PieceVerification {
    pub(crate) fn verify(&self, data: &[u8]) -> Result<bool, Box<dyn std::error::Error>> {
        if data.len() as u64 != self.expected_length {
            return Err("v2 piece payload length does not match file piece boundary".into());
        }
        let root = self
            .root
            .expect("a non-empty v2 file always has a pieces root after parsing");
        if self.single_piece_file {
            return Ok(calculate_v2_file_root(data) == Some(root));
        }
        let expected_hash = self
            .layer
            .expect("a multi-piece v2 file always has a complete piece layer after parsing");
        Ok(calculate_v2_piece_hash(data, self.piece_length)? == expected_hash)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MetainfoV2Skeleton {
    pub private: bool,
    pub info: MetainfoV2Content,
}

impl MetainfoV2Skeleton {
    pub fn piece_count(&self) -> usize {
        self.info
            .files
            .iter()
            .map(|file| file.length.div_ceil(self.info.piece_length) as usize)
            .sum()
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum MetainfoDocument {
    V1 {
        metainfo: Metainfo,
        info_hash: [u8; 20],
    },
    V2 {
        metainfo: MetainfoV2,
        info_hash: [u8; 32],
        wire_info_hash: [u8; 20],
    },
    Hybrid {
        metainfo_v1: Metainfo,
        metainfo_v2: MetainfoV2,
        v1_info_hash: [u8; 20],
        v2_info_hash: [u8; 32],
    },
}

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq)]
pub enum TorrentIdentity {
    V1([u8; 20]),
    V2([u8; 32]),
    Hybrid { v1: [u8; 20], v2: [u8; 32] },
}

impl TorrentIdentity {
    pub fn wire_info_hash(self) -> [u8; 20] {
        match self {
            Self::V1(info_hash) | Self::Hybrid { v1: info_hash, .. } => info_hash,
            Self::V2(info_hash) => Metainfo::truncate_v2_info_hash(info_hash),
        }
    }

    pub fn persistent_id(self) -> String {
        match self {
            Self::V1(info_hash) => hex::encode(info_hash),
            Self::V2(info_hash) => hex::encode(info_hash),
            Self::Hybrid { v1, v2 } => format!("{}-{}", hex::encode(v1), hex::encode(v2)),
        }
    }
}

impl MetainfoDocument {
    pub fn parse(encoded: &[u8]) -> Result<Self, Box<dyn std::error::Error>> {
        let decoded = BencodeValue::decode(encoded)?;
        let BencodeValue::Dict(top_level) = &decoded else {
            return Err("metainfo must be a dictionary".into());
        };
        let raw_info = top_level.get(b"info".as_slice()).ok_or("info not found")?;
        let version = MetainfoVersion::from_info(&strict_bittorrent_value(raw_info.clone())?)?;

        match version {
            MetainfoVersion::V1 => Ok(Self::V1 {
                metainfo: Metainfo::try_from(strict_bittorrent_value(decoded)?)?,
                info_hash: Metainfo::calculate_info_hash(encoded)?,
            }),
            MetainfoVersion::V2 => {
                let v2_info_hash = Metainfo::calculate_v2_info_hash(encoded)?;
                let metainfo_v2 = MetainfoV2::try_from(decoded.clone())?;
                let is_hybrid = matches!(strict_bittorrent_value(raw_info.clone())?, BittorrentValue::Dict(ref info) if info.contains_key("pieces"));
                if is_hybrid {
                    let metainfo_v1 = parse_hybrid_v1_view(decoded)?;
                    validate_hybrid_file_alignment(&metainfo_v1, &metainfo_v2)?;
                    Ok(Self::Hybrid {
                        metainfo_v1,
                        metainfo_v2,
                        v1_info_hash: Metainfo::calculate_info_hash(encoded)?,
                        v2_info_hash,
                    })
                } else {
                    Ok(Self::V2 {
                        metainfo: metainfo_v2,
                        info_hash: v2_info_hash,
                        wire_info_hash: Metainfo::truncate_v2_info_hash(v2_info_hash),
                    })
                }
            }
        }
    }

    pub fn identity(&self) -> TorrentIdentity {
        match self {
            Self::V1 { info_hash, .. } => TorrentIdentity::V1(*info_hash),
            Self::V2 { info_hash, .. } => TorrentIdentity::V2(*info_hash),
            Self::Hybrid {
                v1_info_hash,
                v2_info_hash,
                ..
            } => TorrentIdentity::Hybrid {
                v1: *v1_info_hash,
                v2: *v2_info_hash,
            },
        }
    }
}

pub(crate) fn parse_hybrid_v1_view(
    mut decoded: BencodeValue,
) -> Result<Metainfo, Box<dyn std::error::Error>> {
    // Piece-layer keys are binary SHA-256 roots, not v1 text dictionary keys.
    // The v2 view validates them independently; discard only this projection's copy.
    if let BencodeValue::Dict(top_level) = &mut decoded {
        top_level.remove(b"piece layers".as_slice());
    }
    let mut metainfo = strict_bittorrent_value(decoded)?;
    let BittorrentValue::Dict(top_level) = &mut metainfo else {
        return Err("metainfo must be a dictionary".into());
    };
    let BittorrentValue::Dict(info) = top_level.get_mut("info").ok_or("info not found")? else {
        return Err("info must be a dictionary".into());
    };
    info.remove("meta version");
    info.remove("file tree");
    Metainfo::try_from(metainfo)
}

pub(crate) fn validate_hybrid_file_alignment(
    metainfo_v1: &Metainfo,
    metainfo_v2: &MetainfoV2,
) -> Result<(), Box<dyn std::error::Error>> {
    if metainfo_v1.info.piece_length as u64 != metainfo_v2.info.piece_length {
        return Err("hybrid v1 and v2 piece lengths must match".into());
    }
    let MetainfoFile::Directory(directory) = &metainfo_v1.info.file_info else {
        return Err("hybrid v1 file view must use multi-file mode".into());
    };
    let mut offset = 0_u64;
    let mut regular_files = Vec::new();
    for file in &directory.files {
        if file.attributes.padding {
            offset = offset
                .checked_add(file.length)
                .ok_or("torrent total length overflow")?;
            continue;
        }
        if file.attributes.symlink {
            return Err("hybrid v1 file view must not contain symlinks".into());
        }
        if !offset.is_multiple_of(metainfo_v2.info.piece_length) {
            return Err("hybrid files must start at piece boundaries".into());
        }
        regular_files.push((&file.path, file.length));
        offset = offset
            .checked_add(file.length)
            .ok_or("torrent total length overflow")?;
    }
    if regular_files.len() != metainfo_v2.info.files.len()
        || regular_files
            .iter()
            .zip(&metainfo_v2.info.files)
            .any(|((path, length), v2)| **path != v2.path || *length != v2.length)
    {
        return Err("hybrid v1 and v2 file views must match".into());
    }
    Ok(())
}

impl TryFrom<BencodeValue> for MetainfoV2 {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BencodeValue) -> Result<Self, Self::Error> {
        let BencodeValue::Dict(mut metainfo) = value else {
            return Err("metainfo must be a dictionary".into());
        };
        let raw_info = metainfo
            .remove(b"info".as_slice())
            .ok_or("info not found")?;
        let (private, info) = take_private_flag(strict_bittorrent_value(raw_info)?)?;
        let info = MetainfoV2Content::try_from(info)?;
        let raw_piece_layers = match metainfo.remove(b"piece layers".as_slice()) {
            Some(BencodeValue::Dict(layers)) => layers,
            Some(_) => return Err("piece layers must be a dictionary".into()),
            None => return Err("piece layers not found".into()),
        };
        let mut piece_layers = BTreeMap::new();
        for (root, hashes) in raw_piece_layers {
            let root: [u8; 32] = root
                .try_into()
                .map_err(|_| "piece layers key must be a 32-byte pieces root")?;
            let BencodeValue::String(hashes) = hashes else {
                return Err("piece layers value must be a byte string".into());
            };
            if hashes.len() % 32 != 0 {
                return Err("piece layers value must contain 32-byte hashes".into());
            }
            let hashes = hashes
                .chunks_exact(32)
                .map(|hash| {
                    hash.try_into()
                        .map_err(|_| "piece layers value must contain 32-byte hashes")
                })
                .collect::<Result<Vec<_>, _>>()?;
            piece_layers.insert(root, hashes);
        }
        validate_v2_piece_layer_structure(&info, &piece_layers)?;
        let announce = match metainfo.remove(b"announce".as_slice()) {
            Some(value) => parse_utf8_string(Some(strict_bittorrent_value(value)?), "announce")?,
            None => String::new(),
        };
        let announce_list = metainfo
            .remove(b"announce-list".as_slice())
            .map(strict_bittorrent_value)
            .transpose()?
            .map(parse_announce_list)
            .transpose()?;
        let nodes = metainfo
            .remove(b"nodes".as_slice())
            .map(strict_bittorrent_value)
            .transpose()?
            .map(parse_nodes)
            .transpose()?;
        Ok(Self {
            announce,
            announce_list,
            nodes,
            private,
            info,
            piece_layers,
        })
    }
}

impl MetainfoV2 {
    pub fn skeleton_from_raw_info(
        raw_info: &[u8],
    ) -> Result<MetainfoV2Skeleton, Box<dyn std::error::Error>> {
        let (private, info) =
            take_private_flag(strict_bittorrent_value(BencodeValue::decode(raw_info)?)?)?;
        Ok(MetainfoV2Skeleton {
            private,
            info: MetainfoV2Content::try_from(info)?,
        })
    }

    pub fn tracker_tiers(&self) -> Vec<Vec<String>> {
        let mut tiers = match &self.announce_list {
            Some(tiers) => tiers.clone(),
            None if self.announce.is_empty() => Vec::new(),
            None => vec![vec![self.announce.clone()]],
        };
        let mut rng = rand::rng();
        for tier in &mut tiers {
            tier.shuffle(&mut rng);
        }
        tiers
    }

    pub fn piece_count(&self) -> usize {
        self.info
            .files
            .iter()
            .map(|file| file.length.div_ceil(self.info.piece_length) as usize)
            .sum()
    }

    pub fn piece_location(&self, piece_index: usize) -> Option<MetainfoV2PieceLocation> {
        let mut remaining_index = piece_index;
        for (file_index, file) in self.info.files.iter().enumerate() {
            let file_piece_count = file.length.div_ceil(self.info.piece_length) as usize;
            if remaining_index >= file_piece_count {
                remaining_index -= file_piece_count;
                continue;
            }
            let offset = remaining_index as u64 * self.info.piece_length;
            return Some(MetainfoV2PieceLocation {
                file_index,
                path: file.path.clone(),
                offset,
                length: (file.length - offset).min(self.info.piece_length),
            });
        }
        None
    }

    pub fn verify_piece(
        &self,
        piece_index: usize,
        data: &[u8],
    ) -> Result<bool, Box<dyn std::error::Error>> {
        self.piece_verification(piece_index)?.verify(data)
    }

    pub(crate) fn piece_verification(
        &self,
        piece_index: usize,
    ) -> Result<V2PieceVerification, Box<dyn std::error::Error>> {
        let mut remaining_index = piece_index;
        for file in &self.info.files {
            let file_piece_count = file.length.div_ceil(self.info.piece_length) as usize;
            if remaining_index >= file_piece_count {
                remaining_index -= file_piece_count;
                continue;
            }
            let piece_offset = remaining_index as u64 * self.info.piece_length;
            return Ok(V2PieceVerification {
                root: file.pieces_root,
                layer: file.pieces_root.and_then(|root| {
                    self.piece_layers
                        .get(&root)
                        .and_then(|hashes| hashes.get(remaining_index))
                        .copied()
                }),
                single_piece_file: file_piece_count == 1,
                piece_length: self.info.piece_length,
                expected_length: (file.length - piece_offset).min(self.info.piece_length),
            });
        }
        Err("v2 piece index is out of range".into())
    }
}

impl MetainfoV2Skeleton {
    pub fn complete(
        self,
        announce: String,
        announce_list: Option<Vec<Vec<String>>>,
        piece_layers: BTreeMap<[u8; 32], Vec<[u8; 32]>>,
    ) -> Result<MetainfoV2, Box<dyn std::error::Error>> {
        validate_v2_piece_layer_structure(&self.info, &piece_layers)?;
        Ok(MetainfoV2 {
            announce,
            announce_list,
            nodes: None,
            private: self.private,
            info: self.info,
            piece_layers,
        })
    }
}

pub fn verify_v2_piece_layer_hash_block(
    pieces_root: [u8; 32],
    total_piece_count: usize,
    index: usize,
    length: usize,
    hashes: &[[u8; 32]],
) -> Result<Vec<[u8; 32]>, Box<dyn std::error::Error>> {
    if total_piece_count < 2 {
        return Err("piece layer hash blocks require a multi-piece file".into());
    }
    let padded_count = total_piece_count.next_power_of_two();
    if length < 2 || !length.is_power_of_two() || length > padded_count {
        return Err("piece layer hash block length must be an in-range power of two".into());
    }
    if !index.is_multiple_of(length) || index + length > padded_count {
        return Err("piece layer hash block index is outside the padded layer".into());
    }
    let tree_layers = padded_count.ilog2() as usize;
    let block_layers = length.ilog2() as usize;
    let proof_count = tree_layers - block_layers;
    if hashes.len() != length + proof_count {
        return Err("piece layer hash response has the wrong proof length".into());
    }
    let mut current = reduce_v2_merkle_layer(hashes[..length].to_vec());
    let mut subtree_index = index / length;
    for uncle in &hashes[length..] {
        current = if subtree_index.is_multiple_of(2) {
            sha256_pair(current, *uncle)
        } else {
            sha256_pair(*uncle, current)
        };
        subtree_index /= 2;
    }
    if current != pieces_root {
        return Err("piece layer hash proof does not match pieces root".into());
    }
    Ok(hashes[..length.min(total_piece_count.saturating_sub(index))].to_vec())
}

fn strict_bittorrent_value(
    value: BencodeValue,
) -> Result<BittorrentValue, Box<dyn std::error::Error>> {
    match value {
        BencodeValue::Integer(value) => Ok(BittorrentValue::Integer(value)),
        BencodeValue::String(value) => Ok(BittorrentValue::Bytes(value)),
        BencodeValue::List(values) => Ok(BittorrentValue::List(
            values
                .into_iter()
                .map(strict_bittorrent_value)
                .collect::<Result<_, _>>()?,
        )),
        BencodeValue::Dict(values) => Ok(BittorrentValue::Dict(
            values
                .into_iter()
                .map(|(key, value)| Ok((String::from_utf8(key)?, strict_bittorrent_value(value)?)))
                .collect::<Result<_, Box<dyn std::error::Error>>>()?,
        )),
    }
}

fn validate_v2_piece_layer_structure(
    info: &MetainfoV2Content,
    piece_layers: &BTreeMap<[u8; 32], Vec<[u8; 32]>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut expected_roots = HashSet::new();
    for file in &info.files {
        let Some(root) = file.pieces_root else {
            continue;
        };
        if file.length > info.piece_length {
            expected_roots.insert(root);
            let hashes = piece_layers
                .get(&root)
                .ok_or("piece layers missing entry for multi-piece file")?;
            let expected_hashes = file.length.div_ceil(info.piece_length) as usize;
            if hashes.len() != expected_hashes {
                return Err("piece layers hash count does not match file piece count".into());
            }
            if calculate_v2_root_from_piece_layer(hashes, file.length, info.piece_length)? != root {
                return Err("piece layer does not match file pieces root".into());
            }
        }
    }
    if piece_layers
        .keys()
        .any(|root| !expected_roots.contains(root))
    {
        return Err("piece layers contains an unexpected entry".into());
    }
    Ok(())
}

pub const V2_LEAF_BLOCK_LENGTH: usize = 16 * 1024;

pub fn calculate_v2_file_root(data: &[u8]) -> Option<[u8; 32]> {
    if data.is_empty() {
        return None;
    }
    let mut hashes = data
        .chunks(V2_LEAF_BLOCK_LENGTH)
        .map(sha256_bytes)
        .collect::<Vec<_>>();
    hashes.resize(hashes.len().next_power_of_two(), [0; 32]);
    Some(reduce_v2_merkle_layer(hashes))
}

pub fn calculate_v2_piece_hash(
    data: &[u8],
    piece_length: u64,
) -> Result<[u8; 32], Box<dyn std::error::Error>> {
    let leaves_per_piece = validate_v2_piece_length(piece_length)?;
    if data.is_empty() || data.len() as u64 > piece_length {
        return Err("v2 piece data length must be between 1 and piece length".into());
    }
    let mut hashes = data
        .chunks(V2_LEAF_BLOCK_LENGTH)
        .map(sha256_bytes)
        .collect::<Vec<_>>();
    hashes.resize(leaves_per_piece, [0; 32]);
    Ok(reduce_v2_merkle_layer(hashes))
}

pub fn calculate_v2_root_from_piece_layer(
    piece_hashes: &[[u8; 32]],
    file_length: u64,
    piece_length: u64,
) -> Result<[u8; 32], Box<dyn std::error::Error>> {
    let leaves_per_piece = validate_v2_piece_length(piece_length)?;
    if file_length <= piece_length {
        return Err("piece layer is only valid for files larger than one piece".into());
    }
    let expected_hashes = file_length.div_ceil(piece_length) as usize;
    if piece_hashes.len() != expected_hashes {
        return Err("piece layers hash count does not match file piece count".into());
    }
    let zero_piece_hash = reduce_v2_merkle_layer(vec![[0; 32]; leaves_per_piece]);
    let mut hashes = piece_hashes.to_vec();
    hashes.resize(hashes.len().next_power_of_two(), zero_piece_hash);
    Ok(reduce_v2_merkle_layer(hashes))
}

fn validate_v2_piece_length(piece_length: u64) -> Result<usize, Box<dyn std::error::Error>> {
    if piece_length < V2_LEAF_BLOCK_LENGTH as u64 || !piece_length.is_power_of_two() {
        return Err("v2 piece length must be a power of two at least 16384".into());
    }
    usize::try_from(piece_length / V2_LEAF_BLOCK_LENGTH as u64)
        .map_err(|_| "v2 piece length is too large for this platform".into())
}

fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn sha256_pair(left: [u8; 32], right: [u8; 32]) -> [u8; 32] {
    let mut pair = [0_u8; 64];
    pair[..32].copy_from_slice(&left);
    pair[32..].copy_from_slice(&right);
    sha256_bytes(&pair)
}

fn reduce_v2_merkle_layer(mut hashes: Vec<[u8; 32]>) -> [u8; 32] {
    debug_assert!(!hashes.is_empty() && hashes.len().is_power_of_two());
    while hashes.len() > 1 {
        hashes = hashes
            .chunks_exact(2)
            .map(|pair| {
                let mut hasher = Sha256::new();
                hasher.update(pair[0]);
                hasher.update(pair[1]);
                hasher.finalize().into()
            })
            .collect();
    }
    hashes[0]
}

impl TryFrom<BittorrentValue> for MetainfoV2Content {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BittorrentValue) -> Result<Self, Self::Error> {
        let BittorrentValue::Dict(mut info) = value else {
            return Err("info must be a dictionary".into());
        };
        if MetainfoVersion::from_info(&BittorrentValue::Dict(info.clone()))? != MetainfoVersion::V2
        {
            return Err("v2 info must contain meta version 2".into());
        }
        info.remove("meta version");
        let name = parse_utf8_string(info.remove("name"), "name")?;
        if !is_safe_path_component(&name) {
            return Err("name is not a safe path component".into());
        }
        let piece_length = match info.remove("piece length") {
            Some(BittorrentValue::Integer(value)) => u64::try_from(value)
                .ok()
                .filter(|value| *value >= 16 * 1024 && value.is_power_of_two())
                .ok_or("v2 piece length must be a power of two at least 16384")?,
            Some(_) => return Err("piece length must be an integer".into()),
            None => return Err("piece length not found".into()),
        };
        let file_tree = match info.remove("file tree") {
            Some(BittorrentValue::Dict(file_tree)) => file_tree,
            Some(_) => return Err("file tree must be a dictionary".into()),
            None => return Err("file tree not found".into()),
        };
        let mut files = Vec::new();
        parse_v2_file_tree(file_tree, &mut Vec::new(), &mut files)?;
        if files.is_empty() {
            return Err("v2 file tree must contain at least one file".into());
        }
        Ok(Self {
            name,
            piece_length,
            files,
        })
    }
}

fn parse_utf8_string(
    value: Option<BittorrentValue>,
    field: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    match value {
        Some(BittorrentValue::String(value)) => Ok(value),
        Some(BittorrentValue::Bytes(value)) => Ok(String::from_utf8(value)?),
        Some(_) => Err(format!("{field} must be a string").into()),
        None => Err(format!("{field} not found").into()),
    }
}

fn parse_v2_file_tree(
    tree: BTreeMap<String, BittorrentValue>,
    path: &mut Vec<String>,
    files: &mut Vec<MetainfoV2File>,
) -> Result<(), Box<dyn std::error::Error>> {
    for (component, node) in tree {
        if !is_safe_path_component(&component) {
            return Err("v2 file tree contains an unsafe path component".into());
        }
        let BittorrentValue::Dict(mut node) = node else {
            return Err("v2 file tree node must be a dictionary".into());
        };
        path.push(component);
        if let Some(properties) = node.remove("") {
            if !node.is_empty() {
                return Err("v2 file node must not contain child entries".into());
            }
            files.push(parse_v2_file_properties(path.clone(), properties)?);
        } else {
            if node.is_empty() {
                return Err("v2 directory node must not be empty".into());
            }
            parse_v2_file_tree(node, path, files)?;
        }
        path.pop();
    }
    Ok(())
}

fn parse_v2_file_properties(
    path: Vec<String>,
    properties: BittorrentValue,
) -> Result<MetainfoV2File, Box<dyn std::error::Error>> {
    let BittorrentValue::Dict(mut properties) = properties else {
        return Err("v2 file properties must be a dictionary".into());
    };
    let length = match properties.remove("length") {
        Some(BittorrentValue::Integer(value)) if value >= 0 => value as u64,
        Some(BittorrentValue::Integer(_)) => {
            return Err("v2 file length must be non-negative".into());
        }
        Some(_) => return Err("v2 file length must be an integer".into()),
        None => return Err("v2 file length not found".into()),
    };
    let pieces_root = match properties.remove("pieces root") {
        Some(BittorrentValue::Bytes(root)) => Some(
            root.try_into()
                .map_err(|_| "pieces root must be a 32-byte string")?,
        ),
        Some(BittorrentValue::String(root)) => Some(
            root.into_bytes()
                .try_into()
                .map_err(|_| "pieces root must be a 32-byte string")?,
        ),
        Some(_) => return Err("pieces root must be a 32-byte string".into()),
        None => None,
    };
    match (length, pieces_root) {
        (0, Some(_)) => return Err("empty v2 file must not contain pieces root".into()),
        (1.., None) => return Err("non-empty v2 file must contain pieces root".into()),
        _ => {}
    }
    Ok(MetainfoV2File {
        path,
        length,
        pieces_root,
    })
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum MetainfoVersion {
    V1,
    V2,
}

impl MetainfoVersion {
    pub fn from_info(info: &BittorrentValue) -> Result<Self, Box<dyn std::error::Error>> {
        let BittorrentValue::Dict(info) = info else {
            return Err("info must be a dictionary".into());
        };
        match info.get("meta version") {
            None => Ok(Self::V1),
            Some(BittorrentValue::Integer(2)) => Ok(Self::V2),
            Some(BittorrentValue::Integer(version)) if *version > 2 => {
                Err(format!("unsupported meta version {version}").into())
            }
            Some(BittorrentValue::Integer(_)) => Err("meta version must be 2 when present".into()),
            Some(_) => Err("meta version must be an integer".into()),
        }
    }
}

impl TryFrom<BittorrentValue> for MetainfoContent {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BittorrentValue) -> Result<Self, Self::Error> {
        match value {
            BittorrentValue::Dict(mut value) => {
                let name = match value.remove("name").ok_or("name not found")? {
                    BittorrentValue::String(value) => value,
                    BittorrentValue::Bytes(value) => String::from_utf8(value)?,
                    _ => return Err("name must be a string".into()),
                };
                if !is_safe_path_component(&name) {
                    return Err("name is not a safe path component".into());
                }

                let piece_length = match value
                    .remove("piece length")
                    .ok_or("piece_length not found")?
                {
                    BittorrentValue::Integer(value) => value,
                    _ => return Err("piece_length must be an integer".into()),
                };
                if piece_length <= 0 {
                    return Err("piece_length must be positive".into());
                }

                let pieces: Vec<[u8; 20]> =
                    match value.remove("pieces").ok_or("pieces not found")? {
                        BittorrentValue::Bytes(value) => {
                            if value.len() % 20 != 0 {
                                return Err("pieces must be a list of 20-byte strings".into());
                            }
                            value
                                .chunks_exact(20)
                                .map(|chunk| {
                                    chunk
                                        .try_into()
                                        .map_err(|_| "pieces must contain 20-byte hashes")
                                })
                                .collect::<Result<Vec<_>, _>>()?
                        }
                        _ => return Err("pieces must be a list of 20-byte strings".into()),
                    };

                let has_length = value.contains_key("length");
                let has_files = value.contains_key("files");
                if has_length == has_files {
                    return Err("info must contain exactly one of length or files".into());
                }

                let file_info = if has_files {
                    let files: Vec<MetainfoDirectoryFileInfo> =
                        match value.remove("files").ok_or("files not found")? {
                            BittorrentValue::List(value) => value
                                .into_iter()
                                .map(|v| v.try_into())
                                .collect::<Result<Vec<_>, _>>()?,
                            _ => return Err("files must be a list".into()),
                        };
                    validate_symlink_targets(&files)?;
                    validate_padding_files(&files, piece_length as u64)?;
                    MetainfoFile::Directory(MetainfoDirectoryInfo { files })
                } else {
                    let length = match value.remove("length").ok_or("length not found")? {
                        BittorrentValue::Integer(value) if value >= 0 => value,
                        BittorrentValue::Integer(_) => {
                            return Err("length must be non-negative".into());
                        }
                        _ => return Err("length must be an integer".into()),
                    };
                    let attributes = value
                        .remove("attr")
                        .map(MetainfoFileAttributes::try_from)
                        .transpose()?
                        .unwrap_or_default();
                    let sha1 = value.remove("sha1").map(parse_file_sha1).transpose()?;
                    MetainfoFile::File(MetainfoFileInfo {
                        length: length as u64,
                        attributes,
                        sha1,
                    })
                };

                let total_length = match &file_info {
                    MetainfoFile::File(info) => info.length,
                    MetainfoFile::Directory(info) => {
                        info.files.iter().try_fold(0u64, |total, file| {
                            total
                                .checked_add(file.length)
                                .ok_or("total length overflow")
                        })?
                    }
                };
                let expected_piece_count = total_length.div_ceil(piece_length as u64);
                if pieces.len() as u64 != expected_piece_count {
                    return Err("piece count does not match total length".into());
                }

                Ok(Self {
                    name,
                    piece_length,
                    pieces,
                    file_info,
                })
            }
            _ => Err("not a dict".into()),
        }
    }
}

impl From<MetainfoContent> for BittorrentValue {
    fn from(value: MetainfoContent) -> Self {
        match value.file_info {
            MetainfoFile::File(info) => {
                let mut fields = BTreeMap::from([
                    ("name".to_string(), Self::String(value.name)),
                    (
                        "piece length".to_string(),
                        Self::Integer(value.piece_length),
                    ),
                    ("pieces".to_string(), Self::Bytes(value.pieces.concat())),
                    ("length".to_string(), Self::Integer(info.length as i64)),
                ]);
                if !info.attributes.is_empty() {
                    fields.insert("attr".to_string(), info.attributes.into());
                }
                if let Some(sha1) = info.sha1 {
                    fields.insert("sha1".to_string(), Self::Bytes(sha1.to_vec()));
                }
                Self::Dict(fields)
            }
            MetainfoFile::Directory(info) => Self::Dict(BTreeMap::from([
                ("name".to_string(), Self::String(value.name)),
                (
                    "piece length".to_string(),
                    Self::Integer(value.piece_length),
                ),
                ("pieces".to_string(), Self::Bytes(value.pieces.concat())),
                (
                    "files".to_string(),
                    Self::List(info.files.into_iter().map(|f| f.into()).collect()),
                ),
            ])),
        }
    }
}

impl std::fmt::Debug for MetainfoContent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pieces_str = if self.pieces.len() <= 2 {
            format!(
                "{:?}",
                self.pieces.iter().map(hex::encode).collect::<Vec<_>>()
            )
        } else {
            format!(
                "[{:?}...{:?}]",
                hex::encode(self.pieces[0]),
                hex::encode(self.pieces[self.pieces.len() - 1])
            )
        };
        match &self.file_info {
            MetainfoFile::File(info) => f
                .debug_struct("MetainfoContent")
                .field("name", &self.name)
                .field("piece_length", &self.piece_length)
                .field("pieces", &pieces_str)
                .field("length", &info.length)
                .finish(),
            MetainfoFile::Directory(info) => f
                .debug_struct("MetainfoContent")
                .field("name", &self.name)
                .field("piece_length", &self.piece_length)
                .field("pieces", &pieces_str)
                .field("files", &info.files)
                .finish(),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct Metainfo {
    pub announce: String,
    #[serde(default)]
    pub announce_list: Option<Vec<Vec<String>>>,
    #[serde(default)]
    pub nodes: Option<Vec<MetainfoNode>>,
    #[serde(default)]
    pub private: bool,
    pub info: MetainfoContent,
}

pub(crate) fn take_private_flag(
    info: BittorrentValue,
) -> Result<(bool, BittorrentValue), Box<dyn std::error::Error>> {
    let BittorrentValue::Dict(mut info) = info else {
        return Ok((false, info));
    };
    let private = match info.remove("private") {
        None | Some(BittorrentValue::Integer(0)) => false,
        Some(BittorrentValue::Integer(1)) => true,
        Some(BittorrentValue::Integer(_)) => return Err("private must be 0 or 1".into()),
        Some(_) => return Err("private must be an integer".into()),
    };
    Ok((private, BittorrentValue::Dict(info)))
}

impl TryFrom<BittorrentValue> for Metainfo {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BittorrentValue) -> Result<Self, Self::Error> {
        match value {
            BittorrentValue::Dict(mut value) => {
                let raw_info = value.remove("info").ok_or("info not found")?;
                if MetainfoVersion::from_info(&raw_info)? == MetainfoVersion::V2 {
                    return Err("v2 metainfo content parsing is not implemented".into());
                }
                let nodes = value.remove("nodes").map(parse_nodes).transpose()?;
                let announce = match value.remove("announce") {
                    Some(BittorrentValue::String(value)) => value,
                    Some(BittorrentValue::Bytes(value)) => String::from_utf8(value)?,
                    Some(_) => {
                        return Err(Box::new(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "announce must be a string",
                        )));
                    }
                    None if nodes.is_some() => String::new(),
                    None => return Err("announce not found".into()),
                };

                let announce_list = value
                    .remove("announce-list")
                    .map(parse_announce_list)
                    .transpose()?;

                let (private, info) = take_private_flag(raw_info)?;
                let info = info.try_into()?;

                Ok(Self {
                    announce,
                    announce_list,
                    nodes,
                    private,
                    info,
                })
            }
            _ => Err("not a dict".into()),
        }
    }
}

impl From<Metainfo> for BittorrentValue {
    fn from(value: Metainfo) -> Self {
        let mut info: BittorrentValue = value.info.into();
        if value.private {
            let BittorrentValue::Dict(info) = &mut info else {
                unreachable!("MetainfoContent always encodes as a dictionary");
            };
            info.insert("private".to_string(), Self::Integer(1));
        }
        let mut dict = BTreeMap::from([("info".to_string(), info)]);
        if !value.announce.is_empty() {
            dict.insert("announce".to_string(), Self::String(value.announce));
        }
        if let Some(tiers) = value.announce_list {
            dict.insert(
                "announce-list".to_string(),
                Self::List(
                    tiers
                        .into_iter()
                        .map(|tier| Self::List(tier.into_iter().map(Self::String).collect()))
                        .collect(),
                ),
            );
        }
        if let Some(nodes) = value.nodes {
            dict.insert(
                "nodes".to_string(),
                Self::List(
                    nodes
                        .into_iter()
                        .map(|node| {
                            Self::List(vec![
                                Self::String(node.host),
                                Self::Integer(i64::from(node.port)),
                            ])
                        })
                        .collect(),
                ),
            );
        }
        Self::Dict(dict)
    }
}

impl Metainfo {
    pub fn ipv4_node_addresses(&self) -> Vec<SocketAddrV4> {
        let mut seen = HashSet::new();
        self.nodes
            .iter()
            .flatten()
            .filter_map(|node| {
                node.host
                    .parse::<Ipv4Addr>()
                    .ok()
                    .map(|ip| SocketAddrV4::new(ip, node.port))
            })
            .filter(|address| seen.insert(*address))
            .collect()
    }

    pub async fn resolve_ipv4_node_addresses<R: MetainfoNodeResolver>(
        &self,
        resolver: &R,
    ) -> MetainfoNodeResolution {
        let mut result = MetainfoNodeResolution::default();
        let mut seen = HashSet::new();
        for node in self.nodes.iter().flatten() {
            if let Ok(ip) = node.host.parse::<IpAddr>() {
                if let IpAddr::V4(ip) = ip {
                    let address = SocketAddrV4::new(ip, node.port);
                    if seen.insert(address) {
                        result.addresses.push(address);
                    }
                }
                continue;
            }
            match resolver.resolve(node.host.clone(), node.port).await {
                Ok(addresses) => {
                    for address in addresses {
                        if let SocketAddr::V4(address) = address
                            && seen.insert(address)
                        {
                            result.addresses.push(address);
                        }
                    }
                }
                Err(error) => result.failures.push(MetainfoNodeResolutionFailure {
                    node: node.clone(),
                    error: error.to_string(),
                }),
            }
        }
        result
    }

    pub fn tracker_tiers(&self) -> Vec<Vec<String>> {
        self.tracker_tiers_with_rng(&mut rand::rng())
    }

    fn tracker_tiers_with_rng<R: rand::Rng + ?Sized>(&self, rng: &mut R) -> Vec<Vec<String>> {
        let mut tiers = match &self.announce_list {
            Some(tiers) => tiers.clone(),
            None if self.announce.is_empty() => Vec::new(),
            None => vec![vec![self.announce.clone()]],
        };
        for tier in &mut tiers {
            tier.shuffle(rng);
        }
        tiers
    }

    /// 对 torrent 文件中原始 bencode `info` 值计算 SHA-1。
    pub fn calculate_info_hash(encoded: &[u8]) -> Result<[u8; 20], Box<dyn std::error::Error>> {
        let (info_start, info_end) = BencodeValue::location_value(encoded, b"info")?;
        let digest = Sha1::digest(&encoded[info_start..info_end]);
        Ok(digest.into())
    }

    /// 对 torrent 文件中原始 bencode `info` 值计算完整 32 字节 v2 SHA-256。
    pub fn calculate_v2_info_hash(encoded: &[u8]) -> Result<[u8; 32], Box<dyn std::error::Error>> {
        let (info_start, info_end) = BencodeValue::location_value(encoded, b"info")?;
        Ok(Sha256::digest(&encoded[info_start..info_end]).into())
    }

    pub fn truncate_v2_info_hash(info_hash: [u8; 32]) -> [u8; 20] {
        info_hash[..20]
            .try_into()
            .expect("a SHA-256 info hash always contains 20 prefix bytes")
    }

    pub async fn create_metainfo(
        announce: String,
        path: impl AsRef<Path>,
        piece_size: u64,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if path.as_ref().is_file() {
            Self::create_metainfo_from_file(announce, path, piece_size).await
        } else {
            Self::create_metainfo_from_directory(announce, path, piece_size).await
        }
    }

    async fn create_metainfo_from_file(
        announce: String,
        path: impl AsRef<Path>,
        piece_size: u64,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if !path.as_ref().is_file() {
            return Err("path must be a file".into());
        }
        let filename = path
            .as_ref()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .to_string();
        let (pieces, file_sizes) =
            Self::calc_pieces(&[path.as_ref().to_path_buf()], piece_size).await?;
        let size = file_sizes[0];

        let info = MetainfoContent {
            name: filename,
            piece_length: piece_size as i64,
            pieces,
            file_info: MetainfoFile::File(MetainfoFileInfo::new(size)),
        };
        Ok(Self {
            announce,
            announce_list: None,
            nodes: None,
            private: false,
            info,
        })
    }

    async fn create_metainfo_from_directory(
        announce: String,
        path: impl AsRef<Path>,
        piece_size: u64,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if !path.as_ref().is_dir() {
            return Err("path must be a directory".into());
        }
        let dirname = path
            .as_ref()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .to_string();

        let mut dirs: Vec<(Vec<String>, _)> = vec![(vec![], path.as_ref().to_path_buf())];
        let mut file_infos: Vec<(Vec<String>, PathBuf)> = Vec::new();

        while let Some(dir) = dirs.pop() {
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

        let (pieces, file_sizes) = Self::calc_pieces(
            &file_infos
                .iter()
                .map(|(_, path)| path.clone())
                .collect::<Vec<_>>(),
            piece_size,
        )
        .await?;
        let file_values: Vec<MetainfoDirectoryFileInfo> = file_infos
            .into_iter()
            .enumerate()
            .map(|(idx, (dirpath, filepath))| {
                let mut path = dirpath;
                path.push(filepath.file_name().unwrap().to_string_lossy().to_string());
                MetainfoDirectoryFileInfo {
                    length: file_sizes[idx],
                    path,
                    attributes: MetainfoFileAttributes::default(),
                    sha1: None,
                    symlink_path: None,
                }
            })
            .collect();
        let info = MetainfoContent {
            name: dirname,
            piece_length: piece_size as i64,
            pieces,
            file_info: MetainfoFile::Directory(MetainfoDirectoryInfo { files: file_values }),
        };
        Ok(Self {
            announce,
            announce_list: None,
            nodes: None,
            private: false,
            info,
        })
    }

    async fn calc_pieces(
        files: &[PathBuf],
        piece_size: u64,
    ) -> Result<(Vec<[u8; 20]>, Vec<u64>), Box<dyn std::error::Error>> {
        // 性能优化：先异步收集所有文件大小，用于预分配 Vec 容量
        let mut file_sizes: Vec<u64> = Vec::new();
        for filepath in files.iter() {
            let metadata = tokio::fs::metadata(filepath).await?;
            file_sizes.push(metadata.len());
        }

        let total_size: u64 = file_sizes.iter().sum();
        let estimated_pieces = total_size.div_ceil(piece_size) as usize;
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

        assert_eq!(estimated_pieces, pieces.len());

        Ok((pieces, file_sizes))
    }

    pub fn is_single_file(&self) -> bool {
        match self.info.file_info {
            MetainfoFile::File(_) => true,
            MetainfoFile::Directory(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_meta_version_selects_v1() {
        let info = BittorrentValue::Dict(BTreeMap::new());

        assert_eq!(
            MetainfoVersion::from_info(&info).unwrap(),
            MetainfoVersion::V1
        );
    }

    #[test]
    fn meta_version_two_selects_v2() {
        let info = BittorrentValue::Dict(BTreeMap::from([(
            "meta version".to_owned(),
            BittorrentValue::Integer(2),
        )]));

        assert_eq!(
            MetainfoVersion::from_info(&info).unwrap(),
            MetainfoVersion::V2
        );
    }

    #[test]
    fn invalid_or_future_meta_version_is_rejected_before_content_fields() {
        for (version, expected) in [
            (-1, "meta version must be 2 when present"),
            (0, "meta version must be 2 when present"),
            (1, "meta version must be 2 when present"),
            (3, "unsupported meta version 3"),
        ] {
            let info = BittorrentValue::Dict(BTreeMap::from([(
                "meta version".to_owned(),
                BittorrentValue::Integer(version),
            )]));

            assert_eq!(
                MetainfoVersion::from_info(&info).unwrap_err().to_string(),
                expected
            );
        }
    }

    #[test]
    fn non_integer_meta_version_is_rejected() {
        let info = BittorrentValue::Dict(BTreeMap::from([(
            "meta version".to_owned(),
            BittorrentValue::Bytes(b"2".to_vec()),
        )]));

        assert_eq!(
            MetainfoVersion::from_info(&info).unwrap_err().to_string(),
            "meta version must be an integer"
        );
    }

    #[test]
    fn top_level_parser_reports_v2_before_unrelated_v1_fields() {
        let metainfo = BittorrentValue::Dict(BTreeMap::from([(
            "info".to_owned(),
            BittorrentValue::Dict(BTreeMap::from([(
                "meta version".to_owned(),
                BittorrentValue::Integer(2),
            )])),
        )]));

        assert_eq!(
            Metainfo::try_from(metainfo).unwrap_err().to_string(),
            "v2 metainfo content parsing is not implemented"
        );
    }

    fn v2_file_properties(length: i64, pieces_root: Option<Vec<u8>>) -> BittorrentValue {
        let mut properties =
            BTreeMap::from([("length".to_owned(), BittorrentValue::Integer(length))]);
        if let Some(pieces_root) = pieces_root {
            properties.insert(
                "pieces root".to_owned(),
                BittorrentValue::Bytes(pieces_root),
            );
        }
        BittorrentValue::Dict(BTreeMap::from([(
            String::new(),
            BittorrentValue::Dict(properties),
        )]))
    }

    fn v2_info(file_tree: BTreeMap<String, BittorrentValue>) -> BittorrentValue {
        BittorrentValue::Dict(BTreeMap::from([
            ("file tree".to_owned(), BittorrentValue::Dict(file_tree)),
            ("meta version".to_owned(), BittorrentValue::Integer(2)),
            (
                "name".to_owned(),
                BittorrentValue::Bytes(b"bundle".to_vec()),
            ),
            (
                "piece length".to_owned(),
                BittorrentValue::Integer(32 * 1024),
            ),
        ]))
    }

    fn hybrid_metainfo(include_padding: bool, v2_second_length: i64) -> Vec<u8> {
        let mut v1_files = vec![BittorrentValue::Dict(BTreeMap::from([
            ("length".to_owned(), BittorrentValue::Integer(1)),
            (
                "path".to_owned(),
                BittorrentValue::List(vec![BittorrentValue::Bytes(b"a.bin".to_vec())]),
            ),
        ]))];
        if include_padding {
            v1_files.push(BittorrentValue::Dict(BTreeMap::from([
                ("attr".to_owned(), BittorrentValue::Bytes(b"p".to_vec())),
                ("length".to_owned(), BittorrentValue::Integer(16_383)),
                (
                    "path".to_owned(),
                    BittorrentValue::List(vec![
                        BittorrentValue::Bytes(b".pad".to_vec()),
                        BittorrentValue::Bytes(b"16383".to_vec()),
                    ]),
                ),
            ])));
        }
        v1_files.push(BittorrentValue::Dict(BTreeMap::from([
            ("length".to_owned(), BittorrentValue::Integer(1)),
            (
                "path".to_owned(),
                BittorrentValue::List(vec![BittorrentValue::Bytes(b"b.bin".to_vec())]),
            ),
        ])));
        let info = BittorrentValue::Dict(BTreeMap::from([
            (
                "file tree".to_owned(),
                BittorrentValue::Dict(BTreeMap::from([
                    (
                        "a.bin".to_owned(),
                        v2_file_properties(1, Some([0xaa; 32].to_vec())),
                    ),
                    (
                        "b.bin".to_owned(),
                        v2_file_properties(v2_second_length, Some([0xbb; 32].to_vec())),
                    ),
                ])),
            ),
            ("files".to_owned(), BittorrentValue::List(v1_files)),
            ("meta version".to_owned(), BittorrentValue::Integer(2)),
            (
                "name".to_owned(),
                BittorrentValue::Bytes(b"bundle".to_vec()),
            ),
            (
                "piece length".to_owned(),
                BittorrentValue::Integer(16 * 1024),
            ),
            (
                "pieces".to_owned(),
                BittorrentValue::Bytes(vec![0; if include_padding { 40 } else { 20 }]),
            ),
        ]));
        BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([
            (
                "announce".to_owned(),
                BittorrentValue::Bytes(b"http://tracker.example/announce".to_vec()),
            ),
            ("info".to_owned(), info),
            (
                "piece layers".to_owned(),
                BittorrentValue::Dict(BTreeMap::new()),
            ),
        ])))
        .encode()
    }

    fn multi_piece_hybrid_with_binary_layer() -> (BencodeValue, Vec<u8>) {
        let data: Vec<u8> = (0..40_000).map(|index| (index % 251) as u8).collect();
        let root = calculate_v2_file_root(&data).unwrap();
        assert!(std::str::from_utf8(&root).is_err());
        let BittorrentValue::Dict(mut info) = v2_info(BTreeMap::from([(
            "payload.bin".to_owned(),
            v2_file_properties(data.len() as i64, Some(root.to_vec())),
        )])) else {
            unreachable!();
        };
        info.insert(
            "files".to_owned(),
            BittorrentValue::List(vec![BittorrentValue::Dict(BTreeMap::from([
                (
                    "length".to_owned(),
                    BittorrentValue::Integer(data.len() as i64),
                ),
                (
                    "path".to_owned(),
                    BittorrentValue::List(vec![BittorrentValue::Bytes(b"payload.bin".to_vec())]),
                ),
            ]))]),
        );
        info.insert(
            "pieces".to_owned(),
            BittorrentValue::Bytes(
                data.chunks(32 * 1024)
                    .flat_map(|piece| Sha1::digest(piece).to_vec())
                    .collect(),
            ),
        );
        let layer: Vec<u8> = data
            .chunks(32 * 1024)
            .flat_map(|piece| calculate_v2_piece_hash(piece, 32 * 1024).unwrap())
            .collect();
        let mut metainfo = raw_v2_metainfo(
            BittorrentValue::Dict(info),
            BTreeMap::from([(root.to_vec(), BencodeValue::String(layer))]),
        );
        let BencodeValue::Dict(top_level) = &mut metainfo else {
            unreachable!();
        };
        top_level.insert(
            b"announce".to_vec(),
            BencodeValue::String(b"https://tracker.example/announce".to_vec()),
        );
        (metainfo, data)
    }

    #[test]
    fn hybrid_binary_piece_layers_preserve_raw_hashes_and_both_views() {
        let (decoded, data) = multi_piece_hybrid_with_binary_layer();
        // Prove this is a valid v2 layer before exercising the hybrid projection.
        let expected_v2 = MetainfoV2::try_from(decoded.clone()).unwrap();
        let BencodeValue::Dict(top_level) = &decoded else {
            unreachable!();
        };
        let raw_info = top_level[b"info".as_slice()].encode();
        let expected_v1_hash: [u8; 20] = Sha1::digest(&raw_info).into();
        let expected_v2_hash: [u8; 32] = Sha256::digest(&raw_info).into();
        let encoded = decoded.encode();
        let document = MetainfoDocument::parse(&encoded).unwrap();
        assert_eq!(
            document.identity(),
            TorrentIdentity::Hybrid {
                v1: expected_v1_hash,
                v2: expected_v2_hash,
            }
        );
        let MetainfoDocument::Hybrid {
            metainfo_v1,
            metainfo_v2,
            ..
        } = document
        else {
            panic!("expected hybrid metainfo");
        };
        assert_eq!(metainfo_v2.piece_layers, expected_v2.piece_layers);
        assert_eq!(metainfo_v1.info.pieces.len(), 2);
        assert_eq!(metainfo_v2.piece_count(), 2);
        validate_hybrid_file_alignment(&metainfo_v1, &metainfo_v2).unwrap();
        for (index, piece) in data.chunks(32 * 1024).enumerate() {
            let hash: [u8; 20] = Sha1::digest(piece).into();
            assert_eq!(metainfo_v1.info.pieces[index], hash);
            assert!(metainfo_v2.verify_piece(index, piece).unwrap());
        }
    }

    #[test]
    fn hybrid_binary_piece_layers_still_reject_invalid_v2_root() {
        let (mut decoded, _) = multi_piece_hybrid_with_binary_layer();
        let BencodeValue::Dict(top_level) = &mut decoded else {
            unreachable!();
        };
        let BencodeValue::Dict(layers) = top_level.get_mut(b"piece layers".as_slice()).unwrap()
        else {
            unreachable!();
        };
        let BencodeValue::String(layer) = layers.values_mut().next().unwrap() else {
            unreachable!();
        };
        layer[0] ^= 1;
        assert_eq!(
            MetainfoDocument::parse(&decoded.encode())
                .unwrap_err()
                .to_string(),
            "piece layer does not match file pieces root"
        );
    }

    #[test]
    fn hybrid_metainfo_preserves_v1_and_v2_identities() {
        let encoded = hybrid_metainfo(true, 1);
        let document = MetainfoDocument::parse(&encoded).unwrap();
        let identity = document.identity();
        let MetainfoDocument::Hybrid {
            metainfo_v1,
            metainfo_v2,
            v1_info_hash,
            v2_info_hash,
        } = document
        else {
            panic!("expected hybrid metainfo")
        };

        assert_eq!(
            v1_info_hash,
            Metainfo::calculate_info_hash(&encoded).unwrap()
        );
        assert_eq!(
            v2_info_hash,
            Metainfo::calculate_v2_info_hash(&encoded).unwrap()
        );
        assert_eq!(metainfo_v1.info.pieces.len(), 2);
        assert_eq!(metainfo_v2.info.files.len(), 2);
        assert_eq!(
            identity,
            TorrentIdentity::Hybrid {
                v1: v1_info_hash,
                v2: v2_info_hash,
            }
        );
    }

    #[test]
    fn hybrid_metainfo_rejects_mismatched_file_views_and_missing_alignment_padding() {
        assert_eq!(
            MetainfoDocument::parse(&hybrid_metainfo(true, 2))
                .unwrap_err()
                .to_string(),
            "hybrid v1 and v2 file views must match"
        );
        assert_eq!(
            MetainfoDocument::parse(&hybrid_metainfo(false, 1))
                .unwrap_err()
                .to_string(),
            "hybrid files must start at piece boundaries"
        );
    }

    #[test]
    fn v2_file_tree_parses_single_and_nested_files_in_raw_key_order() {
        let root_a = [0xaa; 32];
        let root_b = [0xbb; 32];
        let info = v2_info(BTreeMap::from([
            (
                "a.bin".to_owned(),
                v2_file_properties(40_000, Some(root_a.to_vec())),
            ),
            (
                "dir".to_owned(),
                BittorrentValue::Dict(BTreeMap::from([(
                    "b.bin".to_owned(),
                    v2_file_properties(1, Some(root_b.to_vec())),
                )])),
            ),
            ("empty".to_owned(), v2_file_properties(0, None)),
        ]));

        let parsed = MetainfoV2Content::try_from(info).unwrap();

        assert_eq!(parsed.name, "bundle");
        assert_eq!(parsed.piece_length, 32 * 1024);
        assert_eq!(
            parsed.files,
            vec![
                MetainfoV2File {
                    path: vec!["a.bin".to_owned()],
                    length: 40_000,
                    pieces_root: Some(root_a),
                },
                MetainfoV2File {
                    path: vec!["dir".to_owned(), "b.bin".to_owned()],
                    length: 1,
                    pieces_root: Some(root_b),
                },
                MetainfoV2File {
                    path: vec!["empty".to_owned()],
                    length: 0,
                    pieces_root: None,
                },
            ]
        );
    }

    #[test]
    fn v2_file_tree_rejects_file_directory_conflict_and_unsafe_paths() {
        let conflict = v2_info(BTreeMap::from([(
            "file".to_owned(),
            BittorrentValue::Dict(BTreeMap::from([
                (
                    String::new(),
                    BittorrentValue::Dict(BTreeMap::from([(
                        "length".to_owned(),
                        BittorrentValue::Integer(0),
                    )])),
                ),
                ("child".to_owned(), v2_file_properties(0, None)),
            ])),
        )]));
        assert_eq!(
            MetainfoV2Content::try_from(conflict)
                .unwrap_err()
                .to_string(),
            "v2 file node must not contain child entries"
        );

        for component in ["", ".", "..", "a/b", "a\\b"] {
            let info = v2_info(BTreeMap::from([(
                component.to_owned(),
                v2_file_properties(0, None),
            )]));
            assert!(
                MetainfoV2Content::try_from(info).is_err(),
                "accepted unsafe path component {component:?}"
            );
        }
    }

    #[test]
    fn v2_file_tree_enforces_length_and_pieces_root_rules() {
        let cases = [
            (
                v2_file_properties(-1, None),
                "v2 file length must be non-negative",
            ),
            (
                v2_file_properties(1, None),
                "non-empty v2 file must contain pieces root",
            ),
            (
                v2_file_properties(0, Some(vec![0; 32])),
                "empty v2 file must not contain pieces root",
            ),
            (
                v2_file_properties(1, Some(vec![0; 31])),
                "pieces root must be a 32-byte string",
            ),
        ];
        for (file, expected) in cases {
            let info = v2_info(BTreeMap::from([("file".to_owned(), file)]));
            assert_eq!(
                MetainfoV2Content::try_from(info).unwrap_err().to_string(),
                expected
            );
        }
    }

    #[test]
    fn v2_piece_length_must_be_a_power_of_two_at_least_16_kib() {
        for piece_length in [0, 16_383, 24_576] {
            let BittorrentValue::Dict(mut info) = v2_info(BTreeMap::from([(
                "empty".to_owned(),
                v2_file_properties(0, None),
            )])) else {
                unreachable!();
            };
            info.insert(
                "piece length".to_owned(),
                BittorrentValue::Integer(piece_length),
            );
            assert!(MetainfoV2Content::try_from(BittorrentValue::Dict(info)).is_err());
        }
    }

    fn raw_v2_metainfo(
        info: BittorrentValue,
        piece_layers: BTreeMap<Vec<u8>, BencodeValue>,
    ) -> BencodeValue {
        BencodeValue::Dict(BTreeMap::from([
            (b"info".to_vec(), info.into()),
            (b"piece layers".to_vec(), BencodeValue::Dict(piece_layers)),
        ]))
    }

    #[test]
    fn v2_piece_layers_preserve_binary_roots_and_split_hashes() {
        let first_hash = [1; 32];
        let second_hash = [2; 32];
        let root =
            calculate_v2_root_from_piece_layer(&[first_hash, second_hash], 40_000, 32 * 1024)
                .unwrap();
        let info = v2_info(BTreeMap::from([(
            "large.bin".to_owned(),
            v2_file_properties(40_000, Some(root.to_vec())),
        )]));
        let metainfo = raw_v2_metainfo(
            info,
            BTreeMap::from([(
                root.to_vec(),
                BencodeValue::String([first_hash, second_hash].concat()),
            )]),
        );

        let parsed = MetainfoV2::try_from(metainfo).unwrap();

        assert_eq!(
            parsed.piece_layers.get(&root).unwrap(),
            &vec![first_hash, second_hash]
        );
    }

    #[test]
    fn v2_piece_layers_require_exact_entries_for_multi_piece_files() {
        let root = [3; 32];
        let large_info = v2_info(BTreeMap::from([(
            "large.bin".to_owned(),
            v2_file_properties(40_000, Some(root.to_vec())),
        )]));
        assert_eq!(
            MetainfoV2::try_from(raw_v2_metainfo(large_info, BTreeMap::new()))
                .unwrap_err()
                .to_string(),
            "piece layers missing entry for multi-piece file"
        );

        let small_root = [4; 32];
        let small_info = v2_info(BTreeMap::from([(
            "small.bin".to_owned(),
            v2_file_properties(1, Some(small_root.to_vec())),
        )]));
        assert_eq!(
            MetainfoV2::try_from(raw_v2_metainfo(
                small_info,
                BTreeMap::from([(small_root.to_vec(), BencodeValue::String(vec![0; 32]),)]),
            ))
            .unwrap_err()
            .to_string(),
            "piece layers contains an unexpected entry"
        );
    }

    #[test]
    fn v2_piece_layers_validate_binary_key_value_and_piece_count() {
        let root = [5; 32];
        let make_info = || {
            v2_info(BTreeMap::from([(
                "large.bin".to_owned(),
                v2_file_properties(40_000, Some(root.to_vec())),
            )]))
        };
        let cases = [
            (
                BTreeMap::from([(vec![0; 31], BencodeValue::String(vec![0; 64]))]),
                "piece layers key must be a 32-byte pieces root",
            ),
            (
                BTreeMap::from([(root.to_vec(), BencodeValue::Integer(1))]),
                "piece layers value must be a byte string",
            ),
            (
                BTreeMap::from([(root.to_vec(), BencodeValue::String(vec![0; 63]))]),
                "piece layers value must contain 32-byte hashes",
            ),
            (
                BTreeMap::from([(root.to_vec(), BencodeValue::String(vec![0; 32]))]),
                "piece layers hash count does not match file piece count",
            ),
        ];
        for (layers, expected) in cases {
            assert_eq!(
                MetainfoV2::try_from(raw_v2_metainfo(make_info(), layers))
                    .unwrap_err()
                    .to_string(),
                expected
            );
        }
    }

    #[test]
    fn v2_single_leaf_file_root_is_sha256_without_piece_length_padding() {
        let root = calculate_v2_file_root(b"abc").unwrap();

        assert_eq!(
            hex::encode(root),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(calculate_v2_file_root(b""), None);
    }

    #[test]
    fn v2_piece_layer_reconstructs_the_same_root_as_file_bytes() {
        let piece_length = 32 * 1024;
        let data: Vec<_> = (0..80 * 1024).map(|index| (index % 251) as u8).collect();
        let piece_hashes = data
            .chunks(piece_length)
            .map(|piece| calculate_v2_piece_hash(piece, piece_length as u64).unwrap())
            .collect::<Vec<_>>();

        assert_eq!(piece_hashes.len(), 3);
        assert_eq!(
            calculate_v2_root_from_piece_layer(
                &piece_hashes,
                data.len() as u64,
                piece_length as u64,
            )
            .unwrap(),
            calculate_v2_file_root(&data).unwrap()
        );
    }

    #[test]
    fn v2_piece_layer_hash_blocks_verify_each_aligned_subtree_proof() {
        let pieces = [
            sha256_bytes(b"piece 0"),
            sha256_bytes(b"piece 1"),
            sha256_bytes(b"piece 2"),
            sha256_bytes(b"piece 3"),
        ];
        let left = sha256_pair(pieces[0], pieces[1]);
        let right = sha256_pair(pieces[2], pieces[3]);
        let root = sha256_pair(left, right);

        assert_eq!(
            verify_v2_piece_layer_hash_block(root, 4, 0, 2, &[pieces[0], pieces[1], right],)
                .unwrap(),
            pieces[..2]
        );
        assert_eq!(
            verify_v2_piece_layer_hash_block(root, 4, 2, 2, &[pieces[2], pieces[3], left],)
                .unwrap(),
            pieces[2..]
        );

        let mut corrupt = right;
        corrupt[0] ^= 1;
        assert_eq!(
            verify_v2_piece_layer_hash_block(root, 4, 0, 2, &[pieces[0], pieces[1], corrupt],)
                .unwrap_err()
                .to_string(),
            "piece layer hash proof does not match pieces root"
        );
    }

    #[test]
    fn v2_merkle_helpers_reject_invalid_lengths_and_corrupted_piece_layer() {
        assert!(calculate_v2_piece_hash(&vec![0; 16_385], 16 * 1024).is_err());
        assert!(calculate_v2_piece_hash(&[], 24 * 1024).is_err());
        assert!(calculate_v2_root_from_piece_layer(&[], 40_000, 32 * 1024).is_err());

        let data = vec![7; 40_000];
        let mut hashes = data
            .chunks(32 * 1024)
            .map(|piece| calculate_v2_piece_hash(piece, 32 * 1024).unwrap())
            .collect::<Vec<_>>();
        hashes[0][0] ^= 1;
        assert_ne!(
            calculate_v2_root_from_piece_layer(&hashes, 40_000, 32 * 1024).unwrap(),
            calculate_v2_file_root(&data).unwrap()
        );
    }

    #[test]
    fn v2_metainfo_rejects_piece_layer_that_does_not_match_pieces_root() {
        let root = [9; 32];
        let info = v2_info(BTreeMap::from([(
            "large.bin".to_owned(),
            v2_file_properties(40_000, Some(root.to_vec())),
        )]));
        let metainfo = raw_v2_metainfo(
            info,
            BTreeMap::from([(root.to_vec(), BencodeValue::String(vec![0; 64]))]),
        );

        assert_eq!(
            MetainfoV2::try_from(metainfo).unwrap_err().to_string(),
            "piece layer does not match file pieces root"
        );
    }

    fn valid_v2_file_entry(data: &[u8], piece_length: usize) -> (BittorrentValue, Vec<[u8; 32]>) {
        let root = calculate_v2_file_root(data).unwrap();
        let hashes = data
            .chunks(piece_length)
            .map(|piece| calculate_v2_piece_hash(piece, piece_length as u64).unwrap())
            .collect::<Vec<_>>();
        (
            v2_file_properties(data.len() as i64, Some(root.to_vec())),
            hashes,
        )
    }

    #[test]
    fn v2_piece_verification_handles_single_piece_file_without_piece_layer() {
        let data = b"small file";
        let root = calculate_v2_file_root(data).unwrap();
        let info = v2_info(BTreeMap::from([(
            "small.bin".to_owned(),
            v2_file_properties(data.len() as i64, Some(root.to_vec())),
        )]));
        let metainfo = MetainfoV2::try_from(raw_v2_metainfo(info, BTreeMap::new())).unwrap();

        assert_eq!(metainfo.piece_count(), 1);
        assert!(metainfo.verify_piece(0, data).unwrap());
        assert!(!metainfo.verify_piece(0, b"corrupt!!!").unwrap());
        assert!(metainfo.verify_piece(1, data).is_err());
    }

    #[test]
    fn v2_piece_indices_align_each_non_empty_file_to_a_piece_boundary() {
        let piece_length = 32 * 1024;
        let first = vec![1; 40_000];
        let second = vec![2; 10];
        let (first_entry, first_hashes) = valid_v2_file_entry(&first, piece_length);
        let (second_entry, _) = valid_v2_file_entry(&second, piece_length);
        let first_root = calculate_v2_file_root(&first).unwrap();
        let info = v2_info(BTreeMap::from([
            ("first.bin".to_owned(), first_entry),
            ("second.bin".to_owned(), second_entry),
        ]));
        let metainfo = MetainfoV2::try_from(raw_v2_metainfo(
            info,
            BTreeMap::from([(
                first_root.to_vec(),
                BencodeValue::String(first_hashes.concat()),
            )]),
        ))
        .unwrap();

        assert_eq!(metainfo.piece_count(), 3);
        assert!(metainfo.verify_piece(0, &first[..piece_length]).unwrap());
        assert!(metainfo.verify_piece(1, &first[piece_length..]).unwrap());
        assert!(metainfo.verify_piece(2, &second).unwrap());
        assert!(metainfo.verify_piece(1, &second).is_err());
    }

    #[test]
    fn v2_piece_location_never_crosses_a_file_boundary() {
        let piece_length = 32 * 1024;
        let first = vec![1; 40_000];
        let second = vec![2; 10];
        let (first_entry, first_hashes) = valid_v2_file_entry(&first, piece_length);
        let (second_entry, _) = valid_v2_file_entry(&second, piece_length);
        let first_root = calculate_v2_file_root(&first).unwrap();
        let info = v2_info(BTreeMap::from([
            ("first.bin".to_owned(), first_entry),
            ("second.bin".to_owned(), second_entry),
        ]));
        let metainfo = MetainfoV2::try_from(raw_v2_metainfo(
            info,
            BTreeMap::from([(
                first_root.to_vec(),
                BencodeValue::String(first_hashes.concat()),
            )]),
        ))
        .unwrap();

        assert_eq!(
            metainfo.piece_location(1).unwrap(),
            MetainfoV2PieceLocation {
                file_index: 0,
                path: vec!["first.bin".to_owned()],
                offset: piece_length as u64,
                length: (40_000 - piece_length) as u64,
            }
        );
        assert_eq!(
            metainfo.piece_location(2).unwrap(),
            MetainfoV2PieceLocation {
                file_index: 1,
                path: vec!["second.bin".to_owned()],
                offset: 0,
                length: 10,
            }
        );
        assert!(metainfo.piece_location(3).is_none());
    }

    #[test]
    fn v2_top_level_parser_keeps_tracker_nodes_and_private_scope() {
        let root = calculate_v2_file_root(b"x").unwrap();
        let BittorrentValue::Dict(mut info) = v2_info(BTreeMap::from([(
            "x.bin".to_owned(),
            v2_file_properties(1, Some(root.to_vec())),
        )])) else {
            unreachable!();
        };
        info.insert("private".to_owned(), BittorrentValue::Integer(1));
        let BencodeValue::Dict(mut metainfo) =
            raw_v2_metainfo(BittorrentValue::Dict(info), BTreeMap::new())
        else {
            unreachable!();
        };
        metainfo.insert(
            b"announce".to_vec(),
            BencodeValue::String(b"https://tracker.example/announce".to_vec()),
        );
        metainfo.insert(
            b"announce-list".to_vec(),
            BencodeValue::List(vec![BencodeValue::List(vec![BencodeValue::String(
                b"udp://tracker.example:80".to_vec(),
            )])]),
        );
        metainfo.insert(
            b"nodes".to_vec(),
            BencodeValue::List(vec![BencodeValue::List(vec![
                BencodeValue::String(b"node.example".to_vec()),
                BencodeValue::Integer(6881),
            ])]),
        );

        let parsed = MetainfoV2::try_from(BencodeValue::Dict(metainfo)).unwrap();

        assert_eq!(parsed.announce, "https://tracker.example/announce");
        assert_eq!(
            parsed.announce_list,
            Some(vec![vec!["udp://tracker.example:80".to_owned()]])
        );
        assert_eq!(
            parsed.nodes,
            Some(vec![MetainfoNode {
                host: "node.example".to_owned(),
                port: 6881,
            }])
        );
        assert!(parsed.private);
    }

    #[test]
    fn metainfo_document_parses_v1_and_v2_without_losing_full_v2_identity() {
        let v1 = BencodeValue::Dict(BTreeMap::from([
            (
                b"announce".to_vec(),
                BencodeValue::String(b"http://tracker".to_vec()),
            ),
            (
                b"info".to_vec(),
                BencodeValue::Dict(BTreeMap::from([
                    (b"length".to_vec(), BencodeValue::Integer(1)),
                    (b"name".to_vec(), BencodeValue::String(b"x".to_vec())),
                    (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
                    (b"pieces".to_vec(), BencodeValue::String(vec![0; 20])),
                ])),
            ),
        ]))
        .encode();
        assert!(matches!(
            MetainfoDocument::parse(&v1).unwrap(),
            MetainfoDocument::V1 { .. }
        ));

        let root = calculate_v2_file_root(b"x").unwrap();
        let v2 = raw_v2_metainfo(
            v2_info(BTreeMap::from([(
                "x".to_owned(),
                v2_file_properties(1, Some(root.to_vec())),
            )])),
            BTreeMap::new(),
        )
        .encode();
        let expected_full = Metainfo::calculate_v2_info_hash(&v2).unwrap();
        let MetainfoDocument::V2 {
            info_hash,
            wire_info_hash,
            ..
        } = MetainfoDocument::parse(&v2).unwrap()
        else {
            panic!("expected v2 metainfo document");
        };
        assert_eq!(info_hash, expected_full);
        assert_eq!(
            wire_info_hash,
            Metainfo::truncate_v2_info_hash(expected_full)
        );
    }

    #[test]
    fn torrent_identity_keeps_persistent_and_wire_hashes_distinct() {
        let v1 = [0x11; 20];
        let v2 = [0x22; 32];

        assert_eq!(TorrentIdentity::V1(v1).wire_info_hash(), v1);
        assert_eq!(TorrentIdentity::V1(v1).persistent_id(), hex::encode(v1));
        assert_eq!(
            TorrentIdentity::V2(v2).wire_info_hash(),
            Metainfo::truncate_v2_info_hash(v2)
        );
        assert_eq!(TorrentIdentity::V2(v2).persistent_id(), hex::encode(v2));
        assert_eq!(TorrentIdentity::Hybrid { v1, v2 }.wire_info_hash(), v1);
        assert_eq!(
            TorrentIdentity::Hybrid { v1, v2 }.persistent_id(),
            format!("{}-{}", hex::encode(v1), hex::encode(v2))
        );
    }

    #[test]
    fn test_calculate_info_hash_from_raw_info_bytes() {
        let torrent = b"d4:infod4:name4:testee";

        let info_hash = Metainfo::calculate_info_hash(torrent).unwrap();

        assert_eq!(
            hex::encode(info_hash),
            "1ade8a1a581f338e4fce4ce784da3f7d03f81f3a"
        );
    }

    #[test]
    fn calculate_v2_info_hash_uses_raw_info_bytes_and_truncates_only_for_wire_identity() {
        let torrent = b"d4:infod4:name4:testee";

        let full = Metainfo::calculate_v2_info_hash(torrent).unwrap();

        assert_eq!(
            hex::encode(full),
            "2103314417747750314a4161e1ca02f92c1c020f24ad3739f2b67d88005aca05"
        );
        assert_eq!(
            hex::encode(Metainfo::truncate_v2_info_hash(full)),
            "2103314417747750314a4161e1ca02f92c1c020f"
        );
    }

    // ============= MetainfoDirectoryFileInfo Tests =============

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_success() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        dict.insert(
            "path".to_string(),
            BittorrentValue::List(vec![
                BittorrentValue::String("test".to_string()),
                BittorrentValue::String("file.txt".to_string()),
            ]),
        );
        let value = BittorrentValue::Dict(dict);

        let info: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(info.length, 1024);
        assert_eq!(info.path, vec!["test", "file.txt"]);
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_bytes_path() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(2048));
        dict.insert(
            "path".to_string(),
            BittorrentValue::List(vec![
                BittorrentValue::Bytes(b"path".to_vec()),
                BittorrentValue::Bytes(b"to".to_vec()),
                BittorrentValue::Bytes(b"file.dat".to_vec()),
            ]),
        );
        let value = BittorrentValue::Dict(dict);

        let info: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(info.length, 2048);
        assert_eq!(info.path, vec!["path", "to", "file.dat"]);
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_missing_length() {
        let mut dict = BTreeMap::new();
        dict.insert(
            "path".to_string(),
            BittorrentValue::String("file.txt".to_string()),
        );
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
        dict.insert(
            "length".to_string(),
            BittorrentValue::String("not a number".to_string()),
        );
        dict.insert(
            "path".to_string(),
            BittorrentValue::String("file.txt".to_string()),
        );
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
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("path must be a non-empty list")
        );
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_invalid_item_in_path_list() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        dict.insert(
            "path".to_string(),
            BittorrentValue::List(vec![
                BittorrentValue::String("file.txt".to_string()),
                BittorrentValue::Integer(123), // 无效元素
            ]),
        );
        let value = BittorrentValue::Dict(dict);

        let result: Result<MetainfoDirectoryFileInfo, _> = value.try_into();
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("path must be a list of strings")
        );
    }

    #[test]
    fn test_metainfo_directory_file_info_from_bittorrent_value_mixed_types_path_list() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        dict.insert(
            "path".to_string(),
            BittorrentValue::List(vec![
                BittorrentValue::String("dir".to_string()),
                BittorrentValue::Bytes(b"subdir".to_vec()),
                BittorrentValue::String("file.txt".to_string()),
            ]),
        );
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
            attributes: Default::default(),
            sha1: None,
            symlink_path: None,
        };
        let value: BittorrentValue = info.into();

        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(dict.get("length"), Some(&BittorrentValue::Integer(4096)));
                assert!(!dict.contains_key("attr"));
                assert!(!dict.contains_key("sha1"));
                assert_eq!(
                    dict.get("path"),
                    Some(&BittorrentValue::List(vec![
                        BittorrentValue::String("dir".to_string()),
                        BittorrentValue::String("file.bin".to_string()),
                    ]))
                );
            }
            _ => panic!("Expected Dict"),
        }
    }

    #[test]
    fn test_metainfo_directory_file_info_roundtrip() {
        let original = MetainfoDirectoryFileInfo {
            length: 8192,
            path: vec![
                "some".to_string(),
                "path".to_string(),
                "to".to_string(),
                "file.ext".to_string(),
            ],
            attributes: Default::default(),
            sha1: None,
            symlink_path: None,
        };
        let value: BittorrentValue = original.clone().into();
        let back: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(original, back);
    }

    #[test]
    fn bep47_multifile_entry_parses_and_encodes_attributes() {
        let value = BittorrentValue::Dict(BTreeMap::from([
            ("length".to_string(), BittorrentValue::Integer(4)),
            (
                "path".to_string(),
                BittorrentValue::List(vec![BittorrentValue::String("file.bin".to_string())]),
            ),
            ("attr".to_string(), BittorrentValue::Bytes(b"p?x".to_vec())),
            ("sha1".to_string(), BittorrentValue::Bytes(vec![7; 20])),
        ]));

        let info = MetainfoDirectoryFileInfo::try_from(value).unwrap();
        assert!(info.attributes.padding);
        assert!(info.attributes.executable);
        assert!(!info.attributes.symlink);
        assert!(!info.attributes.hidden);
        assert_eq!(info.sha1, Some([7; 20]));

        let BittorrentValue::Dict(encoded) = BittorrentValue::from(info) else {
            panic!("multi-file entry must encode as a dictionary")
        };
        assert_eq!(
            encoded.get("attr"),
            Some(&BittorrentValue::Bytes(b"xp".to_vec()))
        );
        assert_eq!(
            encoded.get("sha1"),
            Some(&BittorrentValue::Bytes(vec![7; 20]))
        );
    }

    #[test]
    fn bep47_symlink_accepts_omitted_zero_length_and_safe_target() {
        let value = BittorrentValue::Dict(BTreeMap::from([
            (
                "path".to_string(),
                BittorrentValue::List(vec![BittorrentValue::String("link".to_string())]),
            ),
            ("attr".to_string(), BittorrentValue::Bytes(b"l".to_vec())),
            (
                "symlink path".to_string(),
                BittorrentValue::List(vec![
                    BittorrentValue::String("dir".to_string()),
                    BittorrentValue::String("target.bin".to_string()),
                ]),
            ),
        ]));

        let info = MetainfoDirectoryFileInfo::try_from(value).unwrap();
        assert_eq!(info.length, 0);
        assert_eq!(
            info.symlink_path,
            Some(vec!["dir".to_string(), "target.bin".to_string()])
        );
        let BittorrentValue::Dict(encoded) = BittorrentValue::from(info) else {
            panic!("symlink entry must encode as a dictionary")
        };
        assert_eq!(encoded.get("length"), Some(&BittorrentValue::Integer(0)));
        assert!(encoded.contains_key("symlink path"));
    }

    #[test]
    fn bep47_symlink_rejects_nonzero_length_missing_or_unsafe_target() {
        let entry = |length: Option<i64>, target: Option<Vec<&str>>| {
            let mut fields = BTreeMap::from([
                (
                    "path".to_string(),
                    BittorrentValue::List(vec![BittorrentValue::String("link".to_string())]),
                ),
                ("attr".to_string(), BittorrentValue::Bytes(b"l".to_vec())),
            ]);
            if let Some(length) = length {
                fields.insert("length".to_string(), BittorrentValue::Integer(length));
            }
            if let Some(target) = target {
                fields.insert(
                    "symlink path".to_string(),
                    BittorrentValue::List(
                        target
                            .into_iter()
                            .map(|component| BittorrentValue::String(component.to_string()))
                            .collect(),
                    ),
                );
            }
            BittorrentValue::Dict(fields)
        };

        assert_eq!(
            MetainfoDirectoryFileInfo::try_from(entry(Some(1), Some(vec!["target"])))
                .unwrap_err()
                .to_string(),
            "symlink length must be zero"
        );
        assert_eq!(
            MetainfoDirectoryFileInfo::try_from(entry(None, None))
                .unwrap_err()
                .to_string(),
            "symlink path not found"
        );
        assert_eq!(
            MetainfoDirectoryFileInfo::try_from(entry(None, Some(vec!["..", "target"])))
                .unwrap_err()
                .to_string(),
            "symlink path contains an unsafe component"
        );
    }

    #[test]
    fn bep47_symlink_target_must_reference_a_regular_file_in_the_torrent() {
        let regular = MetainfoDirectoryFileInfo {
            length: 1,
            path: vec!["dir".to_string(), "target.bin".to_string()],
            attributes: MetainfoFileAttributes::default(),
            sha1: None,
            symlink_path: None,
        };
        let symlink = |target: Vec<&str>| MetainfoDirectoryFileInfo {
            length: 0,
            path: vec!["link".to_string()],
            attributes: MetainfoFileAttributes {
                symlink: true,
                ..MetainfoFileAttributes::default()
            },
            sha1: None,
            symlink_path: Some(target.into_iter().map(str::to_string).collect()),
        };

        validate_symlink_targets(&[regular.clone(), symlink(vec!["dir", "target.bin"])]).unwrap();

        for invalid_target in [vec!["missing.bin"], vec!["link"]] {
            assert_eq!(
                validate_symlink_targets(&[regular.clone(), symlink(invalid_target)])
                    .unwrap_err()
                    .to_string(),
                "symlink target must reference a regular file in the torrent"
            );
        }
    }

    #[test]
    fn bep47_symlink_target_cannot_reference_padding_or_another_symlink() {
        let file = |path: &str, attributes: MetainfoFileAttributes| MetainfoDirectoryFileInfo {
            length: 0,
            path: vec![path.to_string()],
            symlink_path: attributes.symlink.then(|| vec!["other-target".to_string()]),
            attributes,
            sha1: None,
        };
        let link = MetainfoDirectoryFileInfo {
            length: 0,
            path: vec!["link".to_string()],
            attributes: MetainfoFileAttributes {
                symlink: true,
                ..MetainfoFileAttributes::default()
            },
            sha1: None,
            symlink_path: Some(vec!["target".to_string()]),
        };

        for target_attributes in [
            MetainfoFileAttributes {
                padding: true,
                ..MetainfoFileAttributes::default()
            },
            MetainfoFileAttributes {
                symlink: true,
                ..MetainfoFileAttributes::default()
            },
        ] {
            assert_eq!(
                validate_symlink_targets(&[file("target", target_attributes), link.clone()])
                    .unwrap_err()
                    .to_string(),
                "symlink target must reference a regular file in the torrent"
            );
        }
    }

    #[test]
    fn bep47_metainfo_content_runs_cross_entry_symlink_validation() {
        let symlink = BittorrentValue::Dict(BTreeMap::from([
            (
                "path".to_string(),
                BittorrentValue::List(vec![BittorrentValue::String("link".to_string())]),
            ),
            ("attr".to_string(), BittorrentValue::Bytes(b"l".to_vec())),
            (
                "symlink path".to_string(),
                BittorrentValue::List(vec![BittorrentValue::String("missing".to_string())]),
            ),
        ]));
        let info = BittorrentValue::Dict(BTreeMap::from([
            (
                "name".to_string(),
                BittorrentValue::String("root".to_string()),
            ),
            ("piece length".to_string(), BittorrentValue::Integer(16)),
            ("pieces".to_string(), BittorrentValue::Bytes(Vec::new())),
            ("files".to_string(), BittorrentValue::List(vec![symlink])),
        ]));

        assert_eq!(
            MetainfoContent::try_from(info).unwrap_err().to_string(),
            "symlink target must reference a regular file in the torrent"
        );
    }

    #[test]
    fn bep47_padding_entry_accepts_and_preserves_an_omitted_path() {
        let value = BittorrentValue::Dict(BTreeMap::from([
            ("length".to_string(), BittorrentValue::Integer(2)),
            ("attr".to_string(), BittorrentValue::Bytes(b"p".to_vec())),
        ]));

        let info = MetainfoDirectoryFileInfo::try_from(value).unwrap();
        assert!(info.path.is_empty());
        assert!(info.attributes.padding);

        let BittorrentValue::Dict(encoded) = BittorrentValue::from(info) else {
            panic!("padding entry must encode as a dictionary")
        };
        assert!(!encoded.contains_key("path"));
        assert_eq!(encoded.get("length"), Some(&BittorrentValue::Integer(2)));
    }

    #[test]
    fn bep47_padding_file_must_fill_exactly_to_the_next_piece_boundary() {
        let regular = |length| MetainfoDirectoryFileInfo {
            length,
            path: vec!["data.bin".to_string()],
            attributes: MetainfoFileAttributes::default(),
            sha1: None,
            symlink_path: None,
        };
        let padding = |length| MetainfoDirectoryFileInfo {
            length,
            path: Vec::new(),
            attributes: MetainfoFileAttributes {
                padding: true,
                ..MetainfoFileAttributes::default()
            },
            sha1: None,
            symlink_path: None,
        };

        validate_padding_files(&[regular(3), padding(2), regular(1)], 5).unwrap();

        for files in [
            vec![padding(5), regular(1)],
            vec![regular(3), padding(0), regular(1)],
            vec![regular(3), padding(1), regular(1)],
            vec![regular(3), padding(3), regular(1)],
        ] {
            assert_eq!(
                validate_padding_files(&files, 5).unwrap_err().to_string(),
                "padding file must fill the remainder of a piece"
            );
        }
    }

    // ============= MetainfoContent Tests =============

    #[test]
    fn test_metainfo_content_from_bittorrent_value_file_mode() {
        let pieces: Vec<u8> = (0..40).collect(); // 两个 piece，每个 20 字节
        let mut dict = BTreeMap::new();
        dict.insert(
            "name".to_string(),
            BittorrentValue::String("test.txt".to_string()),
        );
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
    fn bep47_single_file_info_parses_and_encodes_attributes() {
        let value = BittorrentValue::Dict(BTreeMap::from([
            (
                "name".to_string(),
                BittorrentValue::String("script.bin".to_string()),
            ),
            ("piece length".to_string(), BittorrentValue::Integer(1)),
            ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            ("length".to_string(), BittorrentValue::Integer(1)),
            ("attr".to_string(), BittorrentValue::Bytes(b"h?x".to_vec())),
            ("sha1".to_string(), BittorrentValue::Bytes(vec![8; 20])),
        ]));

        let content = MetainfoContent::try_from(value).unwrap();
        let MetainfoFile::File(info) = &content.file_info else {
            panic!("expected single-file metainfo")
        };
        assert!(info.attributes.hidden);
        assert!(info.attributes.executable);
        assert!(!info.attributes.padding);
        assert!(!info.attributes.symlink);
        assert_eq!(info.sha1, Some([8; 20]));

        let BittorrentValue::Dict(encoded) = BittorrentValue::from(content) else {
            panic!("single-file info must encode as a dictionary")
        };
        assert_eq!(
            encoded.get("attr"),
            Some(&BittorrentValue::Bytes(b"xh".to_vec()))
        );
        assert_eq!(
            encoded.get("sha1"),
            Some(&BittorrentValue::Bytes(vec![8; 20]))
        );
    }

    #[test]
    fn bep47_sha1_hint_requires_exactly_twenty_bytes() {
        assert_eq!(
            parse_file_sha1(BittorrentValue::String("12345678901234567890".to_string())).unwrap(),
            *b"12345678901234567890"
        );
        for invalid in [
            BittorrentValue::Bytes(vec![0; 19]),
            BittorrentValue::Bytes(vec![0; 21]),
            BittorrentValue::Integer(20),
        ] {
            assert_eq!(
                parse_file_sha1(invalid).unwrap_err().to_string(),
                "sha1 must be a 20-byte string"
            );
        }
    }

    #[test]
    fn test_metainfo_content_from_bittorrent_value_directory_mode() {
        let pieces: Vec<u8> = (0..20).collect(); // 总长度小于 piece length，只有一个 piece
        let mut files_dict1 = BTreeMap::new();
        files_dict1.insert("length".to_string(), BittorrentValue::Integer(1024));
        files_dict1.insert(
            "path".to_string(),
            BittorrentValue::List(vec![BittorrentValue::String("file1.txt".to_string())]),
        );

        let mut files_dict2 = BTreeMap::new();
        files_dict2.insert("length".to_string(), BittorrentValue::Integer(2048));
        files_dict2.insert(
            "path".to_string(),
            BittorrentValue::List(vec![BittorrentValue::String("file2.txt".to_string())]),
        );

        let mut dict = BTreeMap::new();
        dict.insert(
            "name".to_string(),
            BittorrentValue::String("mydir".to_string()),
        );
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert("pieces".to_string(), BittorrentValue::Bytes(pieces.clone()));
        dict.insert(
            "files".to_string(),
            BittorrentValue::List(vec![
                BittorrentValue::Dict(files_dict1),
                BittorrentValue::Dict(files_dict2),
            ]),
        );
        let value = BittorrentValue::Dict(dict);

        let content: MetainfoContent = value.try_into().unwrap();
        assert_eq!(content.name, "mydir");
        assert_eq!(content.piece_length, 16384);
        assert_eq!(content.pieces.len(), 1);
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
        dict.insert(
            "name".to_string(),
            BittorrentValue::String("test.txt".to_string()),
        );
        dict.insert("pieces".to_string(), BittorrentValue::Bytes(vec![0u8; 20]));
        dict.insert("length".to_string(), BittorrentValue::Integer(1000));
        let value = BittorrentValue::Dict(dict);

        let result: Result<MetainfoContent, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_content_rejects_non_positive_piece_length() {
        for piece_length in [0, -1] {
            let value = BittorrentValue::Dict(BTreeMap::from([
                (
                    "name".to_string(),
                    BittorrentValue::String("test.bin".to_string()),
                ),
                (
                    "piece length".to_string(),
                    BittorrentValue::Integer(piece_length),
                ),
                ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
                ("length".to_string(), BittorrentValue::Integer(1)),
            ]));

            let result = MetainfoContent::try_from(value);
            assert!(result.is_err());
            assert_eq!(
                result.unwrap_err().to_string(),
                "piece_length must be positive"
            );
        }
    }

    #[test]
    fn test_metainfo_rejects_negative_file_lengths() {
        let single_file = BittorrentValue::Dict(BTreeMap::from([
            (
                "name".to_string(),
                BittorrentValue::String("test.bin".to_string()),
            ),
            ("piece length".to_string(), BittorrentValue::Integer(16)),
            ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            ("length".to_string(), BittorrentValue::Integer(-1)),
        ]));
        let single_result = MetainfoContent::try_from(single_file);
        assert_eq!(
            single_result.unwrap_err().to_string(),
            "length must be non-negative"
        );

        let directory_file = BittorrentValue::Dict(BTreeMap::from([
            ("length".to_string(), BittorrentValue::Integer(-1)),
            (
                "path".to_string(),
                BittorrentValue::List(vec![BittorrentValue::String("test.bin".to_string())]),
            ),
        ]));
        let directory_result = MetainfoDirectoryFileInfo::try_from(directory_file);
        assert_eq!(
            directory_result.unwrap_err().to_string(),
            "length must be non-negative"
        );
    }

    #[test]
    fn test_metainfo_content_requires_exactly_one_file_mode() {
        let common_fields = || {
            BTreeMap::from([
                (
                    "name".to_string(),
                    BittorrentValue::String("test".to_string()),
                ),
                ("piece length".to_string(), BittorrentValue::Integer(16)),
                ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            ])
        };

        let mut both = common_fields();
        both.insert("length".to_string(), BittorrentValue::Integer(1));
        both.insert("files".to_string(), BittorrentValue::List(Vec::new()));

        let neither = common_fields();

        for value in [BittorrentValue::Dict(both), BittorrentValue::Dict(neither)] {
            let result = MetainfoContent::try_from(value);
            assert!(result.is_err());
            assert_eq!(
                result.unwrap_err().to_string(),
                "info must contain exactly one of length or files"
            );
        }
    }

    #[test]
    fn test_metainfo_content_rejects_incorrect_piece_count() {
        let single_file = BittorrentValue::Dict(BTreeMap::from([
            (
                "name".to_string(),
                BittorrentValue::String("test.bin".to_string()),
            ),
            ("piece length".to_string(), BittorrentValue::Integer(16)),
            ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            ("length".to_string(), BittorrentValue::Integer(17)),
        ]));

        let directory_file = BittorrentValue::Dict(BTreeMap::from([
            ("length".to_string(), BittorrentValue::Integer(17)),
            (
                "path".to_string(),
                BittorrentValue::List(vec![BittorrentValue::String("test.bin".to_string())]),
            ),
        ]));
        let directory = BittorrentValue::Dict(BTreeMap::from([
            (
                "name".to_string(),
                BittorrentValue::String("test".to_string()),
            ),
            ("piece length".to_string(), BittorrentValue::Integer(16)),
            ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            (
                "files".to_string(),
                BittorrentValue::List(vec![directory_file]),
            ),
        ]));

        for value in [single_file, directory] {
            let result = MetainfoContent::try_from(value);
            assert!(result.is_err());
            assert_eq!(
                result.unwrap_err().to_string(),
                "piece count does not match total length"
            );
        }
    }

    #[test]
    fn test_metainfo_content_from_bittorrent_value_missing_pieces() {
        let mut dict = BTreeMap::new();
        dict.insert(
            "name".to_string(),
            BittorrentValue::String("test.txt".to_string()),
        );
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert("length".to_string(), BittorrentValue::Integer(1000));
        let value = BittorrentValue::Dict(dict);

        let result: Result<MetainfoContent, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_content_from_bittorrent_value_invalid_pieces_length() {
        let mut dict = BTreeMap::new();
        dict.insert(
            "name".to_string(),
            BittorrentValue::String("test.txt".to_string()),
        );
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
            file_info: MetainfoFile::File(MetainfoFileInfo::new(5000)),
        };
        let value: BittorrentValue = content.into();

        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(
                    dict.get("name"),
                    Some(&BittorrentValue::String("file.dat".to_string()))
                );
                assert_eq!(
                    dict.get("piece length"),
                    Some(&BittorrentValue::Integer(32768))
                );
                assert_eq!(dict.get("length"), Some(&BittorrentValue::Integer(5000)));
                assert!(!dict.contains_key("attr"));
                assert!(!dict.contains_key("sha1"));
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
                    MetainfoDirectoryFileInfo {
                        length: 100,
                        path: vec!["a.txt".to_string()],
                        attributes: Default::default(),
                        sha1: None,
                        symlink_path: None,
                    },
                    MetainfoDirectoryFileInfo {
                        length: 200,
                        path: vec!["b.txt".to_string()],
                        attributes: Default::default(),
                        sha1: None,
                        symlink_path: None,
                    },
                ],
            }),
        };
        let value: BittorrentValue = content.into();

        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(
                    dict.get("name"),
                    Some(&BittorrentValue::String("mydir".to_string()))
                );
                assert_eq!(
                    dict.get("piece length"),
                    Some(&BittorrentValue::Integer(16384))
                );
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
    fn parse_announce_list_preserves_tiers_and_url_order() {
        let value = BittorrentValue::List(vec![
            BittorrentValue::List(vec![
                BittorrentValue::Bytes(b"http://tracker-a/announce".to_vec()),
                BittorrentValue::String("http://tracker-b/announce".to_string()),
            ]),
            BittorrentValue::List(vec![BittorrentValue::Bytes(
                b"http://backup/announce".to_vec(),
            )]),
        ]);

        assert_eq!(
            parse_announce_list(value).unwrap(),
            vec![
                vec![
                    "http://tracker-a/announce".to_string(),
                    "http://tracker-b/announce".to_string(),
                ],
                vec!["http://backup/announce".to_string()],
            ]
        );
    }

    #[test]
    fn parse_announce_list_rejects_invalid_nesting_or_url_bytes() {
        assert!(parse_announce_list(BittorrentValue::String("not-a-list".into())).is_err());
        assert!(
            parse_announce_list(BittorrentValue::List(vec![BittorrentValue::String(
                "not-a-tier".into()
            )]))
            .is_err()
        );
        assert!(
            parse_announce_list(BittorrentValue::List(vec![BittorrentValue::List(vec![
                BittorrentValue::Bytes(vec![0xff]),
            ])]))
            .is_err()
        );
    }

    #[test]
    fn metainfo_nodes_preserve_host_and_valid_port() {
        let nodes = parse_nodes(BittorrentValue::List(vec![
            BittorrentValue::List(vec![
                BittorrentValue::Bytes(b"router.example".to_vec()),
                BittorrentValue::Integer(6881),
            ]),
            BittorrentValue::List(vec![
                BittorrentValue::String("192.0.2.10".to_string()),
                BittorrentValue::Integer(49_001),
            ]),
        ]))
        .unwrap();

        assert_eq!(
            nodes,
            vec![
                MetainfoNode {
                    host: "router.example".to_string(),
                    port: 6881,
                },
                MetainfoNode {
                    host: "192.0.2.10".to_string(),
                    port: 49_001,
                },
            ]
        );
    }

    #[test]
    fn metainfo_nodes_reject_invalid_shape_host_and_port() {
        for value in [
            BittorrentValue::String("not-a-list".to_string()),
            BittorrentValue::List(vec![BittorrentValue::String("not-an-entry".to_string())]),
            BittorrentValue::List(vec![BittorrentValue::List(vec![BittorrentValue::String(
                "router.example".to_string(),
            )])]),
            BittorrentValue::List(vec![BittorrentValue::List(vec![
                BittorrentValue::String(String::new()),
                BittorrentValue::Integer(6881),
            ])]),
            BittorrentValue::List(vec![BittorrentValue::List(vec![
                BittorrentValue::String("router.example".to_string()),
                BittorrentValue::Integer(0),
            ])]),
            BittorrentValue::List(vec![BittorrentValue::List(vec![
                BittorrentValue::String("router.example".to_string()),
                BittorrentValue::Integer(65_536),
            ])]),
        ] {
            assert!(parse_nodes(value).is_err());
        }
    }

    #[test]
    fn metainfo_nodes_support_trackerless_parse_and_encode_without_announce() {
        let info = BittorrentValue::Dict(BTreeMap::from([
            (
                "name".to_string(),
                BittorrentValue::String("test.bin".to_string()),
            ),
            ("piece length".to_string(), BittorrentValue::Integer(16)),
            ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            ("length".to_string(), BittorrentValue::Integer(1)),
        ]));
        let value = BittorrentValue::Dict(BTreeMap::from([
            (
                "nodes".to_string(),
                BittorrentValue::List(vec![BittorrentValue::List(vec![
                    BittorrentValue::String("router.example".to_string()),
                    BittorrentValue::Integer(6881),
                ])]),
            ),
            ("info".to_string(), info),
        ]));

        let metainfo = Metainfo::try_from(value).unwrap();
        assert!(metainfo.announce.is_empty());
        assert_eq!(metainfo.tracker_tiers(), Vec::<Vec<String>>::new());
        assert_eq!(
            metainfo.nodes,
            Some(vec![MetainfoNode {
                host: "router.example".to_string(),
                port: 6881,
            }])
        );

        let BittorrentValue::Dict(encoded) = BittorrentValue::from(metainfo) else {
            panic!("metainfo must encode as a dictionary")
        };
        assert!(!encoded.contains_key("announce"));
        assert!(encoded.contains_key("nodes"));
    }

    #[test]
    fn metainfo_nodes_extract_unique_ipv4_literal_addresses() {
        let metainfo = Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: Some(vec![
                MetainfoNode {
                    host: "192.0.2.10".to_string(),
                    port: 6881,
                },
                MetainfoNode {
                    host: "router.example".to_string(),
                    port: 6881,
                },
                MetainfoNode {
                    host: "2001:db8::1".to_string(),
                    port: 6881,
                },
                MetainfoNode {
                    host: "192.0.2.10".to_string(),
                    port: 6881,
                },
                MetainfoNode {
                    host: "192.0.2.10".to_string(),
                    port: 6882,
                },
            ]),
            private: false,
            info: MetainfoContent {
                name: "test.bin".to_string(),
                piece_length: 1,
                pieces: vec![[0; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
            },
        };

        assert_eq!(
            metainfo.ipv4_node_addresses(),
            vec![
                SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 10), 6881),
                SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 10), 6882),
            ]
        );
    }

    struct RecordingNodeResolver {
        calls: std::sync::Mutex<Vec<(String, u16)>>,
    }

    impl MetainfoNodeResolver for RecordingNodeResolver {
        fn resolve(&self, host: String, port: u16) -> MetainfoNodeResolveFuture {
            self.calls.lock().unwrap().push((host.clone(), port));
            Box::pin(async move {
                match host.as_str() {
                    "router.example" => Ok(vec![
                        "[2001:db8::10]:6881".parse().unwrap(),
                        "192.0.2.11:6881".parse().unwrap(),
                        "192.0.2.10:6881".parse().unwrap(),
                    ]),
                    _ => Err(std::io::Error::other("host not found")),
                }
            })
        }
    }

    #[tokio::test]
    async fn metainfo_nodes_resolve_dns_to_unique_ipv4_without_resolving_ip_literals() {
        let metainfo = Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: Some(vec![
                MetainfoNode {
                    host: "192.0.2.10".to_string(),
                    port: 6881,
                },
                MetainfoNode {
                    host: "2001:db8::1".to_string(),
                    port: 6881,
                },
                MetainfoNode {
                    host: "router.example".to_string(),
                    port: 6881,
                },
                MetainfoNode {
                    host: "missing.example".to_string(),
                    port: 6882,
                },
            ]),
            private: false,
            info: MetainfoContent {
                name: "test.bin".to_string(),
                piece_length: 1,
                pieces: vec![[0; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
            },
        };
        let resolver = RecordingNodeResolver {
            calls: std::sync::Mutex::new(Vec::new()),
        };

        let result = metainfo.resolve_ipv4_node_addresses(&resolver).await;

        assert_eq!(
            result.addresses,
            vec![
                "192.0.2.10:6881".parse::<std::net::SocketAddrV4>().unwrap(),
                "192.0.2.11:6881".parse::<std::net::SocketAddrV4>().unwrap(),
            ]
        );
        assert_eq!(result.failures.len(), 1);
        assert_eq!(result.failures[0].node.host, "missing.example");
        assert_eq!(result.failures[0].error, "host not found");
        assert_eq!(
            *resolver.calls.lock().unwrap(),
            vec![
                ("router.example".to_string(), 6881),
                ("missing.example".to_string(), 6882),
            ]
        );
    }

    #[test]
    fn metainfo_parses_and_encodes_optional_announce_list() {
        let announce_list = BittorrentValue::List(vec![
            BittorrentValue::List(vec![BittorrentValue::Bytes(
                b"http://primary/announce".to_vec(),
            )]),
            BittorrentValue::List(vec![BittorrentValue::Bytes(
                b"http://backup/announce".to_vec(),
            )]),
        ]);
        let info = BittorrentValue::Dict(BTreeMap::from([
            (
                "name".to_string(),
                BittorrentValue::String("test.bin".to_string()),
            ),
            ("piece length".to_string(), BittorrentValue::Integer(16)),
            ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            ("length".to_string(), BittorrentValue::Integer(1)),
        ]));
        let value = BittorrentValue::Dict(BTreeMap::from([
            (
                "announce".to_string(),
                BittorrentValue::String("http://fallback/announce".to_string()),
            ),
            ("announce-list".to_string(), announce_list),
            ("info".to_string(), info),
        ]));

        let metainfo = Metainfo::try_from(value).unwrap();
        assert_eq!(
            metainfo.announce_list,
            Some(vec![
                vec!["http://primary/announce".to_string()],
                vec!["http://backup/announce".to_string()],
            ])
        );

        let BittorrentValue::Dict(encoded) = BittorrentValue::from(metainfo) else {
            panic!("metainfo must encode as a dictionary");
        };
        assert!(matches!(
            encoded.get("announce-list"),
            Some(BittorrentValue::List(tiers)) if tiers.len() == 2
        ));
    }

    #[test]
    fn tracker_tiers_prefer_announce_list_and_fall_back_to_announce() {
        let info = MetainfoContent {
            name: "test.bin".to_string(),
            piece_length: 1,
            pieces: vec![[0; 20]],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
        };
        let bep12 = Metainfo {
            announce: "http://ignored/announce".to_string(),
            announce_list: Some(vec![
                vec!["http://primary/announce".to_string()],
                vec!["http://backup/announce".to_string()],
            ]),
            nodes: None,
            private: false,
            info: info.clone(),
        };
        let bep03 = Metainfo {
            announce: "http://only/announce".to_string(),
            announce_list: None,
            nodes: None,
            private: false,
            info,
        };

        assert_eq!(
            bep12.tracker_tiers(),
            vec![
                vec!["http://primary/announce".to_string()],
                vec!["http://backup/announce".to_string()],
            ]
        );
        assert_eq!(
            bep03.tracker_tiers(),
            vec![vec!["http://only/announce".to_string()]]
        );
    }

    #[test]
    fn tracker_tiers_shuffle_each_tier_with_injected_random_source() {
        use rand::{SeedableRng, rngs::StdRng};

        let metainfo = Metainfo {
            announce: "http://ignored/announce".to_string(),
            announce_list: Some(vec![
                vec!["a".to_string(), "b".to_string(), "c".to_string()],
                vec!["d".to_string(), "e".to_string()],
            ]),
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "test.bin".to_string(),
                piece_length: 1,
                pieces: vec![[0; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(1)),
            },
        };
        let mut first_rng = StdRng::seed_from_u64(12);
        let mut second_rng = StdRng::seed_from_u64(12);

        let shuffled = metainfo.tracker_tiers_with_rng(&mut first_rng);
        assert_eq!(
            shuffled,
            metainfo.tracker_tiers_with_rng(&mut second_rng),
            "the injected seed makes the test deterministic"
        );
        let mut first_tier = shuffled[0].clone();
        first_tier.sort();
        let mut second_tier = shuffled[1].clone();
        second_tier.sort();
        assert_eq!(first_tier, vec!["a", "b", "c"]);
        assert_eq!(second_tier, vec!["d", "e"]);
    }

    #[test]
    fn test_metainfo_from_bittorrent_value_success() {
        let pieces = [[0u8; 20]];
        let mut info_dict = BTreeMap::new();
        info_dict.insert(
            "name".to_string(),
            BittorrentValue::String("test.torrent".to_string()),
        );
        info_dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        info_dict.insert(
            "pieces".to_string(),
            BittorrentValue::Bytes(pieces.concat()),
        );
        info_dict.insert("length".to_string(), BittorrentValue::Integer(10000));

        let mut dict = BTreeMap::new();
        dict.insert(
            "announce".to_string(),
            BittorrentValue::String("http://tracker.example.com".to_string()),
        );
        dict.insert("info".to_string(), BittorrentValue::Dict(info_dict));
        let value = BittorrentValue::Dict(dict);

        let metainfo: Metainfo = value.try_into().unwrap();
        assert_eq!(metainfo.announce, "http://tracker.example.com");
        assert_eq!(metainfo.announce_list, None);
        assert_eq!(metainfo.info.name, "test.torrent");
        assert_eq!(metainfo.info.piece_length, 16384);
    }

    #[test]
    fn test_metainfo_from_bittorrent_value_announce_as_bytes() {
        let pieces = [[0u8; 20]];
        let mut info_dict = BTreeMap::new();
        info_dict.insert(
            "name".to_string(),
            BittorrentValue::String("test.torrent".to_string()),
        );
        info_dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        info_dict.insert(
            "pieces".to_string(),
            BittorrentValue::Bytes(pieces.concat()),
        );
        info_dict.insert("length".to_string(), BittorrentValue::Integer(10000));

        let mut dict = BTreeMap::new();
        dict.insert(
            "announce".to_string(),
            BittorrentValue::Bytes(b"http://tracker.example.com".to_vec()),
        );
        dict.insert("info".to_string(), BittorrentValue::Dict(info_dict));
        let value = BittorrentValue::Dict(dict);

        let metainfo: Metainfo = value.try_into().unwrap();
        assert_eq!(metainfo.announce, "http://tracker.example.com");
    }

    #[test]
    fn test_metainfo_rejects_invalid_utf8_announce() {
        let info = BittorrentValue::Dict(BTreeMap::from([
            (
                "name".to_string(),
                BittorrentValue::String("test.bin".to_string()),
            ),
            ("piece length".to_string(), BittorrentValue::Integer(16)),
            ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            ("length".to_string(), BittorrentValue::Integer(1)),
        ]));
        let value = BittorrentValue::Dict(BTreeMap::from([
            ("announce".to_string(), BittorrentValue::Bytes(vec![0xff])),
            ("info".to_string(), info),
        ]));

        let result = Metainfo::try_from(value);
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_from_bittorrent_value_missing_announce() {
        let pieces = [[0u8; 20]];
        let mut info_dict = BTreeMap::new();
        info_dict.insert(
            "name".to_string(),
            BittorrentValue::String("test.torrent".to_string()),
        );
        info_dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        info_dict.insert(
            "pieces".to_string(),
            BittorrentValue::Bytes(pieces.concat()),
        );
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
        dict.insert(
            "announce".to_string(),
            BittorrentValue::String("http://tracker.example.com".to_string()),
        );
        let value = BittorrentValue::Dict(dict);

        let result: Result<Metainfo, _> = value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_metainfo_from_bittorrent_value_announce_wrong_type() {
        let pieces = [[0u8; 20]];
        let mut info_dict = BTreeMap::new();
        info_dict.insert(
            "name".to_string(),
            BittorrentValue::String("test.torrent".to_string()),
        );
        info_dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        info_dict.insert(
            "pieces".to_string(),
            BittorrentValue::Bytes(pieces.concat()),
        );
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
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "myfile.bin".to_string(),
                piece_length: 8192,
                pieces: vec![[1u8; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(12345)),
            },
        };
        let value: BittorrentValue = metainfo.into();

        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(
                    dict.get("announce"),
                    Some(&BittorrentValue::String(
                        "http://tracker.test.com/announce".to_string()
                    ))
                );
                assert!(dict.contains_key("info"));
            }
            _ => panic!("Expected Dict"),
        }
    }

    #[test]
    fn test_metainfo_roundtrip() {
        let original = Metainfo {
            announce: "udp://tracker.opentrackr.org:1337".to_string(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "ubuntu.iso".to_string(),
                piece_length: 524288,
                pieces: vec![[0xAA; 20], [0xBB; 20], [0xCC; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(1500000)),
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
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "my_folder".to_string(),
                piece_length: 262144,
                pieces: vec![[0x11; 20]],
                file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                    files: vec![
                        MetainfoDirectoryFileInfo {
                            length: 1024,
                            path: vec!["file1.txt".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
                        },
                        MetainfoDirectoryFileInfo {
                            length: 2048,
                            path: vec!["subdir".to_string(), "file2.txt".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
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
        file.write_all(b"Hello, World! This is a test file content.")
            .await
            .unwrap();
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
                assert!(
                    info.files[0]
                        .path
                        .iter()
                        .any(|p| p == "subdir" || p.contains("subdir"))
                );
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
    fn test_name_preserves_percent_sequences_in_file_mode() {
        let pieces = [[0u8; 20]];
        let mut dict = BTreeMap::new();
        dict.insert(
            "name".to_string(),
            BittorrentValue::String("my%20file%20name.txt".to_string()),
        );
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert(
            "pieces".to_string(),
            BittorrentValue::Bytes(pieces.concat()),
        );
        dict.insert("length".to_string(), BittorrentValue::Integer(1000));
        let value = BittorrentValue::Dict(dict);

        let content: MetainfoContent = value.try_into().unwrap();
        assert_eq!(content.name, "my%20file%20name.txt");
    }

    #[test]
    fn test_name_and_path_preserve_percent_sequences_in_directory_mode() {
        // 测试包含特殊字符的目录名（目录模式）
        let pieces = [[0u8; 20]];
        let mut files_dict = BTreeMap::new();
        files_dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        files_dict.insert(
            "path".to_string(),
            BittorrentValue::List(vec![BittorrentValue::String("file%2Btest.txt".to_string())]),
        );

        let mut dict = BTreeMap::new();
        dict.insert(
            "name".to_string(),
            BittorrentValue::String("my%23folder".to_string()),
        );
        dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
        dict.insert(
            "pieces".to_string(),
            BittorrentValue::Bytes(pieces.concat()),
        );
        dict.insert(
            "files".to_string(),
            BittorrentValue::List(vec![BittorrentValue::Dict(files_dict)]),
        );
        let value = BittorrentValue::Dict(dict);

        let content: MetainfoContent = value.try_into().unwrap();
        assert_eq!(content.name, "my%23folder");
        match content.file_info {
            MetainfoFile::Directory(info) => {
                assert_eq!(info.files[0].path, vec!["file%2Btest.txt"]);
            }
            _ => panic!("Expected Directory"),
        }
    }

    #[test]
    fn test_path_components_preserve_percent_sequences() {
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(2048));
        dict.insert(
            "path".to_string(),
            BittorrentValue::List(vec![
                BittorrentValue::String("dir%20with%20spaces".to_string()),
                BittorrentValue::String("sub%2Fdir".to_string()),
                BittorrentValue::String("file%3Fname%26test.dat".to_string()),
            ]),
        );
        let value = BittorrentValue::Dict(dict);

        let info: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(
            info.path,
            vec!["dir%20with%20spaces", "sub%2Fdir", "file%3Fname%26test.dat"]
        );
    }

    #[test]
    fn test_utf8_name_roundtrip_file_mode() {
        let original_name = "test file (2024).txt";
        let content = MetainfoContent {
            name: original_name.to_string(),
            piece_length: 16384,
            pieces: vec![[0u8; 20]],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(1000)),
        };

        let value: BittorrentValue = content.clone().into();
        match &value {
            BittorrentValue::Dict(dict) => match dict.get("name") {
                Some(BittorrentValue::String(name)) => {
                    assert_eq!(name, original_name);
                }
                _ => panic!("Expected String for name"),
            },
            _ => panic!("Expected Dict"),
        }

        let back: MetainfoContent = value.try_into().unwrap();
        assert_eq!(back.name, original_name);
    }

    #[test]
    fn test_utf8_name_and_path_roundtrip_directory_mode() {
        let original_name = "my folder-test";
        let original = MetainfoContent {
            name: original_name.to_string(),
            piece_length: 16384,
            pieces: vec![[0u8; 20]],
            file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                files: vec![
                    MetainfoDirectoryFileInfo {
                        length: 1024,
                        path: vec!["file with spaces.txt".to_string()],
                        attributes: Default::default(),
                        sha1: None,
                        symlink_path: None,
                    },
                    MetainfoDirectoryFileInfo {
                        length: 2048,
                        path: vec!["sub#dir".to_string(), "file?query=value.dat".to_string()],
                        attributes: Default::default(),
                        sha1: None,
                        symlink_path: None,
                    },
                ],
            }),
        };

        // 转换为 BittorrentValue
        let value: BittorrentValue = original.clone().into();

        // name 是 UTF-8 文本，不进行 URL 编码；path 暂时仍保留旧行为。
        match &value {
            BittorrentValue::Dict(dict) => match dict.get("name") {
                Some(BittorrentValue::String(name)) => {
                    assert_eq!(name, original_name);
                }
                _ => panic!("Expected String for name"),
            },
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
        let names = vec![
            "file name.txt",
            "file%name.txt",
            "file&name.txt",
            "file=name.txt",
            "file+name.txt",
            "file#name.txt",
        ];

        for name in names {
            let mut dict = BTreeMap::new();
            dict.insert(
                "name".to_string(),
                BittorrentValue::String(name.to_string()),
            );
            dict.insert("piece length".to_string(), BittorrentValue::Integer(16384));
            dict.insert("pieces".to_string(), BittorrentValue::Bytes(vec![0u8; 20]));
            dict.insert("length".to_string(), BittorrentValue::Integer(1000));
            let value = BittorrentValue::Dict(dict);

            let content: MetainfoContent = value.try_into().unwrap();
            assert_eq!(content.name, name);
        }
    }

    #[test]
    fn test_name_rejects_invalid_utf8_bytes() {
        let value = BittorrentValue::Dict(BTreeMap::from([
            ("name".to_string(), BittorrentValue::Bytes(vec![0xff])),
            ("piece length".to_string(), BittorrentValue::Integer(16)),
            ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            ("length".to_string(), BittorrentValue::Integer(1)),
        ]));

        let result = MetainfoContent::try_from(value);
        assert!(result.is_err());
    }

    #[test]
    fn test_name_rejects_unsafe_path_components() {
        for name in ["", ".", "..", "dir/file", "dir\\file", "file\0name"] {
            let value = BittorrentValue::Dict(BTreeMap::from([
                (
                    "name".to_string(),
                    BittorrentValue::String(name.to_string()),
                ),
                ("piece length".to_string(), BittorrentValue::Integer(16)),
                ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
                ("length".to_string(), BittorrentValue::Integer(1)),
            ]));

            let result = MetainfoContent::try_from(value);
            assert!(result.is_err(), "{name:?} should be rejected");
            assert_eq!(
                result.unwrap_err().to_string(),
                "name is not a safe path component"
            );
        }
    }

    #[test]
    fn test_non_ascii_characters_in_path() {
        // 测试非 ASCII 字符（UTF-8）
        let mut dict = BTreeMap::new();
        dict.insert("length".to_string(), BittorrentValue::Integer(1024));
        dict.insert(
            "path".to_string(),
            BittorrentValue::List(vec![
                BittorrentValue::String("中文".to_string()),
                BittorrentValue::String("文件名.txt".to_string()),
            ]),
        );
        let value = BittorrentValue::Dict(dict);

        let info: MetainfoDirectoryFileInfo = value.try_into().unwrap();
        assert_eq!(info.path, vec!["中文", "文件名.txt"]);
    }

    #[test]
    fn test_path_rejects_invalid_utf8_bytes() {
        let value = BittorrentValue::Dict(BTreeMap::from([
            ("length".to_string(), BittorrentValue::Integer(1)),
            (
                "path".to_string(),
                BittorrentValue::List(vec![BittorrentValue::Bytes(vec![0xff])]),
            ),
        ]));

        let result = MetainfoDirectoryFileInfo::try_from(value);
        assert!(result.is_err());
    }

    #[test]
    fn test_path_rejects_unsafe_components() {
        for component in ["", ".", "..", "dir/file", "dir\\file", "file\0name"] {
            let value = BittorrentValue::Dict(BTreeMap::from([
                ("length".to_string(), BittorrentValue::Integer(1)),
                (
                    "path".to_string(),
                    BittorrentValue::List(vec![BittorrentValue::String(component.to_string())]),
                ),
            ]));

            let result = MetainfoDirectoryFileInfo::try_from(value);
            assert!(result.is_err(), "{component:?} should be rejected");
            assert_eq!(
                result.unwrap_err().to_string(),
                "path contains an unsafe component"
            );
        }
    }

    #[test]
    fn test_directory_file_info_to_bittorrent_value_preserves_utf8() {
        let info = MetainfoDirectoryFileInfo {
            length: 4096,
            path: vec!["dir with spaces".to_string(), "file&name.bin".to_string()],
            attributes: Default::default(),
            sha1: None,
            symlink_path: None,
        };
        let value: BittorrentValue = info.into();

        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(dict.get("length"), Some(&BittorrentValue::Integer(4096)));
                match dict.get("path") {
                    Some(BittorrentValue::List(path_list)) => {
                        assert_eq!(path_list.len(), 2);
                        assert_eq!(
                            path_list[0],
                            BittorrentValue::String("dir with spaces".to_string())
                        );
                        assert_eq!(
                            path_list[1],
                            BittorrentValue::String("file&name.bin".to_string())
                        );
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
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "ubuntu 22.04 LTS".to_string(),
                piece_length: 524288,
                pieces: vec![[0xAA; 20]],
                file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                    files: vec![
                        MetainfoDirectoryFileInfo {
                            length: 1024,
                            path: vec!["ubuntu-22.04-desktop.iso".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
                        },
                        MetainfoDirectoryFileInfo {
                            length: 2048,
                            path: vec!["docs".to_string(), "README & INSTALL.txt".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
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

    #[test]
    fn private_flag_parses_from_info_and_encodes_back_inside_info() {
        let info = BittorrentValue::Dict(BTreeMap::from([
            ("length".to_string(), BittorrentValue::Integer(1)),
            (
                "name".to_string(),
                BittorrentValue::String("private.bin".to_string()),
            ),
            ("piece length".to_string(), BittorrentValue::Integer(1)),
            ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            ("private".to_string(), BittorrentValue::Integer(1)),
        ]));
        let metainfo = Metainfo::try_from(BittorrentValue::Dict(BTreeMap::from([
            (
                "announce".to_string(),
                BittorrentValue::String("http://tracker/announce".to_string()),
            ),
            ("info".to_string(), info),
        ])))
        .unwrap();

        assert!(metainfo.private);
        let BittorrentValue::Dict(mut encoded) = BittorrentValue::from(metainfo) else {
            panic!("metainfo must encode as a dictionary")
        };
        let BittorrentValue::Dict(info) = encoded.remove("info").unwrap() else {
            panic!("info must encode as a dictionary")
        };
        assert_eq!(info.get("private"), Some(&BittorrentValue::Integer(1)));
        assert!(!encoded.contains_key("private"));
    }

    #[test]
    fn private_flag_defaults_to_public_and_rejects_ambiguous_values() {
        let info = || {
            BTreeMap::from([
                ("length".to_string(), BittorrentValue::Integer(1)),
                (
                    "name".to_string(),
                    BittorrentValue::String("public.bin".to_string()),
                ),
                ("piece length".to_string(), BittorrentValue::Integer(1)),
                ("pieces".to_string(), BittorrentValue::Bytes(vec![0; 20])),
            ])
        };
        let top = |info| {
            BittorrentValue::Dict(BTreeMap::from([
                (
                    "announce".to_string(),
                    BittorrentValue::String("http://tracker/announce".to_string()),
                ),
                ("info".to_string(), BittorrentValue::Dict(info)),
            ]))
        };

        assert!(!Metainfo::try_from(top(info())).unwrap().private);
        for invalid in [
            BittorrentValue::Integer(-1),
            BittorrentValue::Integer(2),
            BittorrentValue::String("1".to_string()),
        ] {
            let mut invalid_info = info();
            invalid_info.insert("private".to_string(), invalid);
            assert!(Metainfo::try_from(top(invalid_info)).is_err());
        }
    }

    #[test]
    fn bep47_file_attributes_parse_known_flags_and_ignore_unknown_flags() {
        let attributes =
            MetainfoFileAttributes::try_from(BittorrentValue::Bytes(b"p?lhxlp".to_vec())).unwrap();

        assert_eq!(
            attributes,
            MetainfoFileAttributes {
                symlink: true,
                executable: true,
                hidden: true,
                padding: true,
            }
        );
        assert_eq!(
            BittorrentValue::from(attributes),
            BittorrentValue::Bytes(b"lxhp".to_vec())
        );
    }

    #[test]
    fn bep47_file_attributes_accept_empty_string_and_reject_non_string() {
        assert_eq!(
            MetainfoFileAttributes::try_from(BittorrentValue::String(String::new())).unwrap(),
            MetainfoFileAttributes::default()
        );
        assert!(
            MetainfoFileAttributes::try_from(BittorrentValue::Integer(1))
                .unwrap_err()
                .to_string()
                .contains("attr must be a string")
        );
    }
}
