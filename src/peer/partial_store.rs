use std::{
    collections::BTreeSet,
    error::Error,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

use super::{
    download::{ExpectedPieceHash, PieceDownloadPlan},
    message::PeerMessage,
};

#[derive(Clone)]
pub(super) struct PartialPieceStore {
    root: PathBuf,
    identity: String,
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    version: u32,
    piece_index: u32,
    piece_length: u32,
    expected_hash: ExpectedPieceHash,
    blocks: Vec<SavedBlock>,
}

#[derive(Serialize, Deserialize)]
struct SavedBlock {
    begin: u32,
    data: String,
    sha256: String,
}

impl PartialPieceStore {
    pub(super) fn new(root: PathBuf, identity: &str) -> Self {
        Self {
            root,
            identity: hex::encode(Sha256::digest(identity.as_bytes())),
        }
    }

    async fn directory(&self, create: bool) -> Result<Option<PathBuf>, Box<dyn Error>> {
        if create {
            tokio::fs::create_dir_all(&self.root).await?;
        }
        let mut path = match tokio::fs::canonicalize(&self.root).await {
            Ok(path) => path,
            Err(error) if !create && error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        for part in [".rbittorrent", "partial-pieces", &self.identity] {
            path.push(part);
            match tokio::fs::symlink_metadata(&path).await {
                Ok(meta) if meta.file_type().is_symlink() || !meta.is_dir() => {
                    return Err("partial piece cache directory is not a real directory".into());
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    if !create {
                        return Ok(None);
                    }
                    let mut builder = tokio::fs::DirBuilder::new();
                    #[cfg(unix)]
                    builder.mode(0o700);
                    builder.create(&path).await?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(Some(path))
    }

    async fn check_file(path: &Path) -> Result<Option<u64>, Box<dyn Error>> {
        match tokio::fs::symlink_metadata(path).await {
            Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() => {
                Err("partial piece cache is not a regular file".into())
            }
            Ok(meta) => Ok(Some(meta.len())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub(super) async fn save(&self, plan: &PieceDownloadPlan) -> Result<(), Box<dyn Error>> {
        if plan.received_bytes() == 0 || plan.received_bytes() >= u64::from(plan.piece_length) {
            return Ok(());
        }
        let blocks: Vec<_> = plan
            .assembler
            .received_blocks()
            .map(|(begin, data)| SavedBlock {
                begin,
                data: hex::encode(data),
                sha256: hex::encode(Sha256::digest(data)),
            })
            .collect();
        if blocks.is_empty() {
            return Ok(());
        }
        let snapshot = Snapshot {
            version: 1,
            piece_index: plan.piece_index,
            piece_length: plan.piece_length,
            expected_hash: plan.expected_hash,
            blocks,
        };
        let directory = self.directory(true).await?.expect("created directory");
        let path = directory.join(format!("{}.json", plan.piece_index));
        Self::check_file(&path).await?;
        crate::file_manager::write_owner_only_atomic(&path, &serde_json::to_vec(&snapshot)?)
            .await?;
        tokio::fs::File::open(directory).await?.sync_all().await?;
        Ok(())
    }

    pub(super) async fn restore(&self, plan: &mut PieceDownloadPlan) -> Result<(), Box<dyn Error>> {
        if plan.received_bytes() != 0 {
            return Ok(());
        }
        let Some(directory) = self.directory(false).await? else {
            return Ok(());
        };
        let path = directory.join(format!("{}.json", plan.piece_index));
        let Some(length) = Self::check_file(&path).await? else {
            return Ok(());
        };
        let limit = u64::from(plan.piece_length) * 2 + plan.requests.len() as u64 * 160 + 4096;
        if length > limit {
            return Err("partial piece cache exceeds piece size bound".into());
        }
        let mut data = Vec::new();
        tokio::fs::File::open(&path)
            .await?
            .take(limit + 1)
            .read_to_end(&mut data)
            .await?;
        if data.len() as u64 > limit {
            return Err("partial piece cache exceeds piece size bound".into());
        }
        let snapshot: Snapshot = serde_json::from_slice(&data)?;
        if snapshot.version != 1
            || snapshot.piece_index != plan.piece_index
            || snapshot.piece_length != plan.piece_length
            || snapshot.expected_hash != plan.expected_hash
            || snapshot.blocks.len() >= plan.requests.len()
        {
            return Err("partial piece cache does not match unfinished plan".into());
        }
        let mut seen = BTreeSet::new();
        let mut messages = Vec::new();
        // Validate the entire snapshot before changing the fresh assembler.
        for saved in snapshot.blocks {
            let request = plan.requests.iter().find(|request| {
                matches!(request,
                PeerMessage::Request { begin, .. } if *begin == saved.begin)
            });
            let Some(PeerMessage::Request { length, .. }) = request else {
                return Err("partial piece cache block is outside request plan".into());
            };
            if !seen.insert(saved.begin) || saved.data.len() != *length as usize * 2 {
                return Err("partial piece cache block layout is invalid".into());
            }
            let block = hex::decode(saved.data)?;
            if hex::encode(Sha256::digest(&block)) != saved.sha256 {
                return Err("partial piece cache block checksum mismatch".into());
            }
            messages.push(PeerMessage::Piece {
                piece_index: plan.piece_index,
                begin: saved.begin,
                block,
            });
        }
        if plan.pending_requests().iter().all(|request| {
            matches!(request,
            PeerMessage::Request { begin, .. } if seen.contains(begin))
        }) {
            return Err("partial piece cache would complete the assembler".into());
        }
        // Consumption prevents reusing a stale cache after a later piece hash failure.
        tokio::fs::remove_file(path).await?;
        for message in messages {
            plan.apply_piece_message(&message)?;
        }
        Ok(())
    }
}

pub(super) async fn restore_partial(
    store: Option<PartialPieceStore>,
    mut plan: PieceDownloadPlan,
) -> PieceDownloadPlan {
    if let Some(store) = store
        && let Err(error) = store.restore(&mut plan).await
    {
        tracing::warn!(piece_index = plan.piece_index, %error, "ignoring partial piece cache");
    }
    plan
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::{MetainfoContent, MetainfoFile, MetainfoFileInfo};
    use sha1::{Digest as _, Sha1};

    fn plan() -> PieceDownloadPlan {
        PieceDownloadPlan::from_metainfo(
            &MetainfoContent {
                name: "fixture".into(),
                piece_length: 32768,
                pieces: vec![Sha1::digest(vec![7; 32768]).into()],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(32768)),
            },
            0,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn partial_store_cold_restore_requests_only_missing_and_verifies_whole_piece() {
        let directory = tempfile::tempdir().unwrap();
        let store = PartialPieceStore::new(directory.path().to_owned(), "hash");
        let mut original = plan();
        original
            .apply_piece_message(&PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: vec![7; 16384],
            })
            .unwrap();
        store.save(&original).await.unwrap();
        drop(original);
        let mut restored = plan();
        PartialPieceStore::new(directory.path().to_owned(), "hash")
            .restore(&mut restored)
            .await
            .unwrap();
        assert_eq!(restored.received_bytes(), 16384);
        assert_eq!(
            restored.pending_requests(),
            vec![PeerMessage::Request {
                piece_index: 0,
                begin: 16384,
                length: 16384
            }]
        );
        assert_eq!(
            restored
                .apply_piece_message(&PeerMessage::Piece {
                    piece_index: 0,
                    begin: 16384,
                    block: vec![7; 16384],
                })
                .unwrap()
                .unwrap(),
            vec![7; 32768]
        );
        assert!(
            !store
                .directory(false)
                .await
                .unwrap()
                .unwrap()
                .join("0.json")
                .exists()
        );
    }

    #[tokio::test]
    async fn partial_store_rejects_corruption_and_wrong_identity() {
        let directory = tempfile::tempdir().unwrap();
        let store = PartialPieceStore::new(directory.path().to_owned(), "hash");
        let mut original = plan();
        original
            .apply_piece_message(&PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: vec![7; 16384],
            })
            .unwrap();
        store.save(&original).await.unwrap();
        let mut fresh = plan();
        PartialPieceStore::new(directory.path().to_owned(), "other")
            .restore(&mut fresh)
            .await
            .unwrap();
        assert_eq!(fresh.received_bytes(), 0);
        fresh.expected_hash = ExpectedPieceHash::V1([0; 20]);
        assert!(store.restore(&mut fresh).await.is_err());
        let path = store
            .directory(false)
            .await
            .unwrap()
            .unwrap()
            .join("0.json");
        let mut snapshot: Snapshot =
            serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
        snapshot.blocks[0].data.replace_range(..2, "ff");
        tokio::fs::write(&path, serde_json::to_vec(&snapshot).unwrap())
            .await
            .unwrap();
        let mut fresh = plan();
        assert!(store.restore(&mut fresh).await.is_err());
        assert_eq!(fresh.received_bytes(), 0);
    }

    #[tokio::test]
    async fn partial_store_roundtrips_v2_and_hybrid_without_trusting_bad_piece_data() {
        let directory = tempfile::tempdir().unwrap();
        let root = crate::metainfo::calculate_v2_file_root(&vec![7; 32768]).unwrap();
        for (index, expected_hash) in [
            ExpectedPieceHash::V2FileRoot(root),
            ExpectedPieceHash::Hybrid {
                v1: Sha1::digest(vec![7; 32768]).into(),
                v2: root,
                v2_data_length: 32768,
                v2_standard_piece_length: 32768,
                v2_file_root: true,
            },
        ]
        .into_iter()
        .enumerate()
        {
            let store = PartialPieceStore::new(directory.path().to_owned(), &index.to_string());
            let mut original = plan();
            original.expected_hash = expected_hash;
            original
                .apply_piece_message(&PeerMessage::Piece {
                    piece_index: 0,
                    begin: 0,
                    block: vec![7; 16384],
                })
                .unwrap();
            store.save(&original).await.unwrap();
            let mut fresh = plan();
            fresh.expected_hash = expected_hash;
            store.restore(&mut fresh).await.unwrap();
            assert!(
                fresh
                    .apply_piece_message(&PeerMessage::Piece {
                        piece_index: 0,
                        begin: 16384,
                        block: vec![8; 16384]
                    })
                    .is_err()
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn partial_store_rejects_symlinks_and_writes_owner_only() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let directory = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let store = PartialPieceStore::new(directory.path().to_owned(), "hash");
        let mut original = plan();
        original
            .apply_piece_message(&PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: vec![7; 16384],
            })
            .unwrap();
        symlink(other.path(), directory.path().join(".rbittorrent")).unwrap();
        assert!(store.save(&original).await.is_err());
        assert!(store.restore(&mut plan()).await.is_err());
        std::fs::remove_file(directory.path().join(".rbittorrent")).unwrap();
        store.save(&original).await.unwrap();
        let parent = store.directory(false).await.unwrap().unwrap();
        let path = parent.join("0.json");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(&parent).unwrap().permissions().mode() & 0o777,
            0o700
        );
        std::fs::remove_file(&path).unwrap();
        symlink(other.path().join("untouched"), &path).unwrap();
        assert!(store.save(&original).await.is_err());
        assert!(store.restore(&mut plan()).await.is_err());
        assert!(!other.path().join("untouched").exists());
    }
}
