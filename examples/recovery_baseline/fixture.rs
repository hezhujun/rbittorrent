use super::AnyResult;
use once_cell::sync::OnceCell;
use rbittorrent::{
    bencode::BencodeValue as B,
    file_manager::{FileDownloadStatus, FileItem},
    metainfo::{Metainfo, MetainfoDocument, calculate_v2_file_root, calculate_v2_piece_hash},
};
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use sha2::{Digest as _, Sha256};
use std::{collections::BTreeMap, path::Path};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Payload {
    pub relative_path: String,
    pub length: u64,
    pub sha256: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fixture {
    pub schema_version: u32,
    pub root: String,
    pub kind: String,
    pub layout: String,
    pub condition: String,
    pub mib: usize,
    pub piece_kib: usize,
    pub identity: String,
    pub source_sha256: String,
    pub bytes: u64,
    pub payload_bytes: u64,
    pub piece_lengths: Vec<u64>,
    pub expected_valid: Vec<bool>,
    pub payloads: Vec<Payload>,
}

pub fn payload(length: usize, index: usize) -> Vec<u8> {
    let mut state = 0x95e4_5a39_b70c_12d3_u64 ^ (index as u64 * 0x0101_0101);
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}
pub fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

type FixtureParts = (Vec<u8>, Vec<Vec<u8>>, Vec<u64>);

pub fn build(kind: &str, layout: &str, bytes: usize, piece: usize) -> AnyResult<FixtureParts> {
    let lengths = if layout == "single" {
        vec![bytes]
    } else {
        vec![bytes / 2 + 123, bytes - (bytes / 2 + 123)]
    };
    let files: Vec<_> = lengths
        .iter()
        .enumerate()
        .map(|(index, length)| payload(*length, index))
        .collect();
    let string = |value: &[u8]| B::String(value.to_vec());
    let mut info = BTreeMap::from([
        (b"name".to_vec(), string(b"bundle")),
        (b"piece length".to_vec(), B::Integer(piece as i64)),
        (b"private".to_vec(), B::Integer(1)),
    ]);
    let mut top = BTreeMap::from([(b"announce".to_vec(), string(b"http://127.0.0.1:9/unused"))]);
    let mut logical = Vec::new();
    if kind != "v2" {
        let mut list = Vec::new();
        for (index, data) in files.iter().enumerate() {
            let name = format!("file-{index}.bin");
            list.push(B::Dict(BTreeMap::from([
                (b"length".to_vec(), B::Integer(data.len() as i64)),
                (b"path".to_vec(), B::List(vec![string(name.as_bytes())])),
            ])));
            logical.extend_from_slice(data);
            if kind == "hybrid" && index + 1 != files.len() && !logical.len().is_multiple_of(piece)
            {
                let padding = piece - logical.len() % piece;
                list.push(B::Dict(BTreeMap::from([
                    (b"attr".to_vec(), string(b"p")),
                    (b"length".to_vec(), B::Integer(padding as i64)),
                    (
                        b"path".to_vec(),
                        B::List(vec![
                            string(b".pad"),
                            string(format!("{index}-{padding}").as_bytes()),
                        ]),
                    ),
                ])));
                logical.resize(logical.len() + padding, 0);
            }
        }
        if kind == "v1" && layout == "single" {
            info.insert(b"name".to_vec(), string(b"file-0.bin"));
            info.insert(b"length".to_vec(), B::Integer(bytes as i64));
        } else {
            info.insert(b"files".to_vec(), B::List(list));
        }
        info.insert(
            b"pieces".to_vec(),
            B::String(
                logical
                    .chunks(piece)
                    .flat_map(|chunk| Sha1::digest(chunk).to_vec())
                    .collect(),
            ),
        );
    }
    if kind != "v1" {
        let mut tree = BTreeMap::new();
        let mut layers = BTreeMap::new();
        for (index, data) in files.iter().enumerate() {
            let root = calculate_v2_file_root(data).ok_or("empty file")?;
            tree.insert(
                format!("file-{index}.bin").into_bytes(),
                B::Dict(BTreeMap::from([(
                    vec![],
                    B::Dict(BTreeMap::from([
                        (b"length".to_vec(), B::Integer(data.len() as i64)),
                        (b"pieces root".to_vec(), string(&root)),
                    ])),
                )])),
            );
            if data.len() > piece {
                let mut layer = Vec::new();
                for chunk in data.chunks(piece) {
                    layer.extend(calculate_v2_piece_hash(chunk, piece as u64)?);
                }
                layers.insert(root.to_vec(), B::String(layer));
            }
        }
        info.insert(b"meta version".to_vec(), B::Integer(2));
        info.insert(b"file tree".to_vec(), B::Dict(tree));
        top.insert(b"piece layers".to_vec(), B::Dict(layers));
    }
    top.insert(b"info".to_vec(), B::Dict(info));
    let encoded = B::Dict(top).encode();
    // Parse the actual bencoded document and verify both hash views before saving claims.
    match MetainfoDocument::parse(&encoded)? {
        MetainfoDocument::V1 { metainfo, .. } => verify_v1(&metainfo, &logical, piece)?,
        MetainfoDocument::Hybrid {
            metainfo_v1,
            metainfo_v2,
            ..
        } => {
            verify_v1(&metainfo_v1, &logical, piece)?;
            for index in 0..metainfo_v2.piece_count() {
                let location = metainfo_v2
                    .piece_location(index)
                    .ok_or("missing hybrid piece")?;
                let file_index = location.path[0]
                    .strip_prefix("file-")
                    .and_then(|name| name.strip_suffix(".bin"))
                    .ok_or("invalid fixture path")?
                    .parse::<usize>()?;
                let start = location.offset as usize;
                if !metainfo_v2.verify_piece(
                    index,
                    &files[file_index][start..start + location.length as usize],
                )? {
                    return Err("hybrid SHA256 verification failed".into());
                }
            }
        }
        MetainfoDocument::V2 { metainfo, .. } => {
            for index in 0..metainfo.piece_count() {
                let location = metainfo.piece_location(index).ok_or("missing v2 piece")?;
                let file_index = location.path[0]
                    .strip_prefix("file-")
                    .and_then(|name| name.strip_suffix(".bin"))
                    .ok_or("invalid fixture path")?
                    .parse::<usize>()?;
                let start = location.offset as usize;
                if !metainfo.verify_piece(
                    index,
                    &files[file_index][start..start + location.length as usize],
                )? {
                    return Err("v2 SHA256 verification failed".into());
                }
            }
        }
    }
    let piece_lengths = if kind == "v2" {
        files
            .iter()
            .flat_map(|data| data.chunks(piece).map(|chunk| chunk.len() as u64))
            .collect()
    } else {
        logical
            .chunks(piece)
            .map(|chunk| chunk.len() as u64)
            .collect()
    };
    Ok((encoded, files, piece_lengths))
}
fn verify_v1(metainfo: &Metainfo, logical: &[u8], piece: usize) -> AnyResult<()> {
    for (chunk, expected) in logical.chunks(piece).zip(&metainfo.info.pieces) {
        let actual: [u8; 20] = Sha1::digest(chunk).into();
        if &actual != expected {
            return Err("v1 SHA1 verification failed".into());
        }
    }
    Ok(())
}
pub fn v1_file(metainfo: Metainfo, fixture: &Fixture, root: &Path, claimed: bool) -> FileItem {
    let mut file = FileItem {
        id: fixture.identity.clone(),
        metainfo,
        metainfo_file_path: Some(root.join("source.torrent").to_string_lossy().into_owned()),
        dir_path: Some(root.join("download").to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size: fixture.bytes,
        downloaded: if claimed { fixture.payload_bytes } else { 0 },
        uploaded: if claimed { 17 } else { 0 },
        left: fixture.bytes,
        selected_pieces: vec![true; fixture.piece_lengths.len()],
        finished_pieces: vec![claimed; fixture.piece_lengths.len()],
        verified_pieces: vec![claimed; fixture.piece_lengths.len()],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    };
    file.refresh_selection_progress();
    file
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixture_documents_cover_real_cross_file_and_bep52_layers() {
        for kind in ["v1", "hybrid", "v2"] {
            for layout in ["single", "multi"] {
                let (encoded, files, lengths) =
                    build(kind, layout, 1024 * 1024, 256 * 1024).unwrap();
                assert_eq!(files.iter().map(Vec::len).sum::<usize>(), 1024 * 1024);
                assert!(!lengths.is_empty());
                let document = MetainfoDocument::parse(&encoded).unwrap();
                match &document {
                    MetainfoDocument::V1 { metainfo, .. } => {
                        assert_eq!(
                            matches!(
                                metainfo.info.file_info,
                                rbittorrent::metainfo::MetainfoFile::File(_)
                            ),
                            layout == "single"
                        );
                    }
                    MetainfoDocument::Hybrid { metainfo_v1, .. } => {
                        assert!(matches!(
                            metainfo_v1.info.file_info,
                            rbittorrent::metainfo::MetainfoFile::Directory(_)
                        ));
                    }
                    _ => {}
                }
                match document {
                    MetainfoDocument::V1 { metainfo, .. } if layout == "multi" => {
                        assert!(
                            !files[0]
                                .len()
                                .is_multiple_of(metainfo.info.piece_length as usize)
                        );
                    }
                    MetainfoDocument::Hybrid {
                        metainfo_v1,
                        metainfo_v2,
                        ..
                    } if layout == "multi" => {
                        assert_eq!(metainfo_v2.info.files.len(), 2);
                        let rbittorrent::metainfo::MetainfoFile::Directory(directory) =
                            metainfo_v1.info.file_info
                        else {
                            panic!("hybrid must be multifile")
                        };
                        assert!(directory.files.iter().any(|file| file.attributes.padding));
                    }
                    _ => {}
                }
            }
        }
    }
}
