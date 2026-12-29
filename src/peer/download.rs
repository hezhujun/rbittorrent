use std::error::Error;

use crate::metainfo::{
    MetainfoContent, MetainfoFile, MetainfoV2, calculate_v2_file_root, calculate_v2_piece_hash,
};
use crate::peer::block::{
    PieceAssembler, create_piece_requests, piece_length_at, verify_piece_hash,
};
use crate::peer::message::PeerMessage;

#[derive(Debug)]
pub struct PieceDownloadPlan {
    pub piece_index: u32,
    pub piece_length: u32,
    pub expected_hash: ExpectedPieceHash,
    pub requests: Vec<PeerMessage>,
    pub assembler: PieceAssembler,
    received_bytes: u64,
    _piece_slot: Option<tokio::sync::OwnedSemaphorePermit>,
    pub(super) cache_slot: Option<tokio::sync::OwnedSemaphorePermit>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ExpectedPieceHash {
    V1([u8; 20]),
    V2FileRoot([u8; 32]),
    V2PieceLayer {
        hash: [u8; 32],
        piece_length: u64,
    },
    Hybrid {
        v1: [u8; 20],
        v2: [u8; 32],
        v2_data_length: u64,
        v2_standard_piece_length: u64,
        v2_file_root: bool,
    },
}

impl ExpectedPieceHash {
    fn verify(self, piece: &[u8]) -> Result<bool, Box<dyn Error>> {
        Ok(match self {
            Self::V1(hash) => verify_piece_hash(piece, &hash),
            Self::V2FileRoot(root) => calculate_v2_file_root(piece) == Some(root),
            Self::V2PieceLayer { hash, piece_length } => {
                calculate_v2_piece_hash(piece, piece_length)? == hash
            }
            Self::Hybrid {
                v1,
                v2,
                v2_data_length,
                v2_standard_piece_length,
                v2_file_root,
            } => {
                let v2_piece = piece
                    .get(..usize::try_from(v2_data_length)?)
                    .ok_or("hybrid v2 piece length exceeds wire piece length")?;
                verify_piece_hash(piece, &v1)
                    && if v2_file_root {
                        calculate_v2_file_root(v2_piece) == Some(v2)
                    } else {
                        calculate_v2_piece_hash(v2_piece, v2_standard_piece_length)? == v2
                    }
            }
        })
    }
}

impl PieceDownloadPlan {
    pub fn from_metainfo(info: &MetainfoContent, piece_index: u32) -> Result<Self, Box<dyn Error>> {
        let standard_piece_length = u32::try_from(info.piece_length)?;
        let total_length = match &info.file_info {
            MetainfoFile::File(file) => file.length,
            MetainfoFile::Directory(directory) => directory
                .files
                .iter()
                .try_fold(0_u64, |total, file| total.checked_add(file.length))
                .ok_or("torrent total length overflow")?,
        };
        let piece_length = piece_length_at(total_length, standard_piece_length, piece_index)?;
        let expected_hash = ExpectedPieceHash::V1(
            *info
                .pieces
                .get(usize::try_from(piece_index)?)
                .ok_or("piece index out of range")?,
        );
        let slot = crate::memory_budget::reserve_piece(piece_length)?;
        let requests = create_piece_requests(piece_index, piece_length)?;
        let mut assembler = PieceAssembler::new(piece_index, piece_length)?;
        if let MetainfoFile::Directory(directory) = &info.file_info {
            let piece_start = u64::from(piece_index) * u64::from(standard_piece_length);
            let mut file_start = 0_u64;
            for file in &directory.files {
                let file_end = file_start
                    .checked_add(file.length)
                    .ok_or("torrent file offset overflow")?;
                if file.attributes.padding {
                    for request in &requests {
                        let PeerMessage::Request { begin, length, .. } = request else {
                            unreachable!("piece requests contain only request messages");
                        };
                        let block_start = piece_start + u64::from(*begin);
                        let block_end = block_start + u64::from(*length);
                        if block_start >= file_start && block_end <= file_end {
                            assembler.apply_piece_message(&PeerMessage::Piece {
                                piece_index,
                                begin: *begin,
                                block: vec![0; usize::try_from(*length)?],
                            })?;
                        }
                    }
                }
                file_start = file_end;
            }
        }

        Ok(Self {
            piece_index,
            piece_length,
            expected_hash,
            requests,
            assembler,
            received_bytes: 0,
            _piece_slot: slot,
            cache_slot: None,
        })
    }

    pub fn from_v2_metainfo(
        metainfo: &MetainfoV2,
        piece_index: u32,
    ) -> Result<Self, Box<dyn Error>> {
        let location = metainfo
            .piece_location(usize::try_from(piece_index)?)
            .ok_or("piece index out of range")?;
        let file = &metainfo.info.files[location.file_index];
        let file_piece_index = location.offset / metainfo.info.piece_length;
        let file_piece_count = file.length.div_ceil(metainfo.info.piece_length);
        let root = file
            .pieces_root
            .expect("a non-empty v2 file always has a pieces root after parsing");
        let expected_hash = if file_piece_count == 1 {
            ExpectedPieceHash::V2FileRoot(root)
        } else {
            ExpectedPieceHash::V2PieceLayer {
                hash: *metainfo
                    .piece_layers
                    .get(&root)
                    .and_then(|hashes| hashes.get(file_piece_index as usize))
                    .expect("a multi-piece v2 file always has a complete piece layer"),
                piece_length: metainfo.info.piece_length,
            }
        };
        let piece_length = u32::try_from(location.length)?;
        let slot = crate::memory_budget::reserve_piece(piece_length)?;
        Ok(Self {
            piece_index,
            piece_length,
            expected_hash,
            requests: create_piece_requests(piece_index, piece_length)?,
            assembler: PieceAssembler::new(piece_index, piece_length)?,
            received_bytes: 0,
            _piece_slot: slot,
            cache_slot: None,
        })
    }

    pub fn from_hybrid_metainfo(
        v1: &MetainfoContent,
        v2: &MetainfoV2,
        piece_index: u32,
    ) -> Result<Self, Box<dyn Error>> {
        let mut plan = Self::from_metainfo(v1, piece_index)?;
        let location = v2
            .piece_location(usize::try_from(piece_index)?)
            .ok_or("hybrid v2 piece index out of range")?;
        let file = &v2.info.files[location.file_index];
        let file_piece_index = location.offset / v2.info.piece_length;
        let file_piece_count = file.length.div_ceil(v2.info.piece_length);
        let root = file
            .pieces_root
            .expect("a non-empty v2 file always has a pieces root after parsing");
        let (v2_hash, v2_file_root) = if file_piece_count == 1 {
            (root, true)
        } else {
            (
                *v2.piece_layers
                    .get(&root)
                    .and_then(|hashes| hashes.get(file_piece_index as usize))
                    .expect("a multi-piece v2 file always has a complete piece layer"),
                false,
            )
        };
        let ExpectedPieceHash::V1(v1_hash) = plan.expected_hash else {
            unreachable!("v1 download plans always carry a SHA-1 hash")
        };
        plan.expected_hash = ExpectedPieceHash::Hybrid {
            v1: v1_hash,
            v2: v2_hash,
            v2_data_length: location.length,
            v2_standard_piece_length: v2.info.piece_length,
            v2_file_root,
        };
        Ok(plan)
    }

    pub fn apply_piece_message(
        &mut self,
        message: &PeerMessage,
    ) -> Result<Option<Vec<u8>>, Box<dyn Error>> {
        let PeerMessage::Piece { begin, block, .. } = message else {
            return Err("piece download plan requires a piece message".into());
        };
        let was_missing = self.assembler.is_block_missing(*begin);
        self.assembler.apply_piece_message(message)?;
        if was_missing {
            self.received_bytes = self
                .received_bytes
                .checked_add(u64::try_from(block.len())?)
                .ok_or("received byte count overflow")?;
        }
        let Some(piece) = self.assembler.take_assembled_piece() else {
            return Ok(None);
        };
        if !self.expected_hash.verify(&piece)? {
            return Err("assembled piece hash does not match metainfo".into());
        }
        Ok(Some(piece))
    }

    pub fn pending_requests(&self) -> Vec<PeerMessage> {
        self.requests
            .iter()
            .filter(|request| {
                matches!(
                    request,
                    PeerMessage::Request { begin, .. }
                        if self.assembler.is_block_missing(*begin)
                )
            })
            .cloned()
            .collect()
    }

    pub fn pending_cancels(&self) -> Vec<PeerMessage> {
        self.pending_requests()
            .into_iter()
            .map(|request| match request {
                PeerMessage::Request {
                    piece_index,
                    begin,
                    length,
                } => PeerMessage::Cancel {
                    piece_index,
                    begin,
                    length,
                },
                _ => unreachable!("piece download plans contain only request messages"),
            })
            .collect()
    }

    pub fn received_bytes(&self) -> u64 {
        self.received_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::{
        MetainfoDirectoryFileInfo, MetainfoDirectoryInfo, MetainfoFileAttributes, MetainfoFileInfo,
        MetainfoV2Content, MetainfoV2File,
    };
    use sha1::{Digest, Sha1};

    #[test]
    fn final_piece_plan_uses_short_length_for_requests_and_assembler() {
        let info = MetainfoContent {
            name: "file.bin".to_string(),
            piece_length: 16 * 1024,
            pieces: vec![[1; 20], [2; 20]],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(16 * 1024 + 3)),
        };

        let mut plan = PieceDownloadPlan::from_metainfo(&info, 1).unwrap();

        assert_eq!(plan.piece_index, 1);
        assert_eq!(plan.piece_length, 3);
        assert_eq!(plan.expected_hash, ExpectedPieceHash::V1([2; 20]));
        assert_eq!(
            plan.requests,
            vec![PeerMessage::Request {
                piece_index: 1,
                begin: 0,
                length: 3,
            }]
        );

        plan.assembler
            .apply_piece_message(&PeerMessage::Piece {
                piece_index: 1,
                begin: 0,
                block: b"end".to_vec(),
            })
            .unwrap();
        assert_eq!(plan.assembler.assembled_piece().unwrap(), b"end");
    }

    #[test]
    fn pending_cancels_mirror_only_blocks_that_have_not_arrived() {
        let info = MetainfoContent {
            name: "file.bin".to_string(),
            piece_length: 20_000,
            pieces: vec![[1; 20]],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(20_000)),
        };
        let mut plan = PieceDownloadPlan::from_metainfo(&info, 0).unwrap();
        plan.assembler
            .apply_piece_message(&PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: vec![0; 16 * 1024],
            })
            .unwrap();

        assert_eq!(
            plan.pending_cancels(),
            vec![PeerMessage::Cancel {
                piece_index: 0,
                begin: 16 * 1024,
                length: 3_616,
            }]
        );
    }

    #[test]
    fn piece_download_plan_rejects_out_of_range_index() {
        let info = MetainfoContent {
            name: "file.bin".to_string(),
            piece_length: 5,
            pieces: vec![[1; 20]],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
        };

        let result = PieceDownloadPlan::from_metainfo(&info, 1);

        assert_eq!(result.unwrap_err().to_string(), "piece index out of range");
    }

    #[test]
    fn piece_download_plan_returns_piece_only_after_hash_matches() {
        let info = MetainfoContent {
            name: "file.bin".to_string(),
            piece_length: 5,
            pieces: vec![Sha1::digest(b"hello").into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
        };
        let mut plan = PieceDownloadPlan::from_metainfo(&info, 0).unwrap();

        let piece = plan
            .apply_piece_message(&PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: b"hello".to_vec(),
            })
            .unwrap();

        assert_eq!(piece, Some(b"hello".to_vec()));
    }

    #[test]
    fn piece_download_plan_rejects_completed_piece_with_wrong_hash() {
        let info = MetainfoContent {
            name: "file.bin".to_string(),
            piece_length: 5,
            pieces: vec![Sha1::digest(b"hello").into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(5)),
        };
        let mut plan = PieceDownloadPlan::from_metainfo(&info, 0).unwrap();

        let result = plan.apply_piece_message(&PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: b"jello".to_vec(),
        });

        assert_eq!(
            result.unwrap_err().to_string(),
            "assembled piece hash does not match metainfo"
        );
    }

    #[test]
    fn hybrid_hash_requires_v1_full_piece_and_v2_file_prefix_to_both_match() {
        let mut wire_piece = vec![0_u8; 16 * 1024];
        wire_piece[0] = b'a';
        let expected_v1: [u8; 20] = Sha1::digest(&wire_piece).into();
        let expected_v2 = calculate_v2_file_root(b"a").unwrap();
        let expected = ExpectedPieceHash::Hybrid {
            v1: expected_v1,
            v2: expected_v2,
            v2_data_length: 1,
            v2_standard_piece_length: 16 * 1024,
            v2_file_root: true,
        };

        assert!(expected.verify(&wire_piece).unwrap());

        let mut wrong_padding = wire_piece.clone();
        wrong_padding[1] = 1;
        assert!(!expected.verify(&wrong_padding).unwrap());

        let mut wrong_file_data = wire_piece;
        wrong_file_data[0] = b'b';
        let v1_only_matches = ExpectedPieceHash::Hybrid {
            v1: Sha1::digest(&wrong_file_data).into(),
            v2: expected_v2,
            v2_data_length: 1,
            v2_standard_piece_length: 16 * 1024,
            v2_file_root: true,
        };
        assert!(!v1_only_matches.verify(&wrong_file_data).unwrap());
    }

    #[test]
    fn v2_piece_download_plan_reuses_block_assembly_with_sha256_verification() {
        let piece = b"hello v2";
        let root = calculate_v2_file_root(piece).unwrap();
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
                    pieces_root: Some(root),
                }],
            },
            piece_layers: Default::default(),
        };
        let mut plan = PieceDownloadPlan::from_v2_metainfo(&metainfo, 0).unwrap();

        assert_eq!(plan.expected_hash, ExpectedPieceHash::V2FileRoot(root));
        assert_eq!(
            plan.apply_piece_message(&PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: piece.to_vec(),
            })
            .unwrap(),
            Some(piece.to_vec())
        );
    }

    #[test]
    fn piece_download_plan_returns_none_until_all_blocks_arrive() {
        let mut piece = vec![1; 16 * 1024];
        piece.push(2);
        let info = MetainfoContent {
            name: "file.bin".to_string(),
            piece_length: piece.len() as i64,
            pieces: vec![Sha1::digest(&piece).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo::new(piece.len() as u64)),
        };
        let mut plan = PieceDownloadPlan::from_metainfo(&info, 0).unwrap();

        let first_result = plan
            .apply_piece_message(&PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: vec![1; 16 * 1024],
            })
            .unwrap();
        assert_eq!(first_result, None);

        let final_result = plan
            .apply_piece_message(&PeerMessage::Piece {
                piece_index: 0,
                begin: 16 * 1024,
                block: vec![2],
            })
            .unwrap();
        assert_eq!(final_result, Some(piece));
    }

    #[test]
    fn bep47_piece_plan_prefills_and_skips_blocks_fully_inside_padding() {
        let piece_length = 32 * 1024;
        let padding_attributes = MetainfoFileAttributes {
            padding: true,
            ..Default::default()
        };
        let mut expected_piece = vec![b'x'];
        expected_piece.resize(piece_length, 0);
        let info = MetainfoContent {
            name: "bundle".to_string(),
            piece_length: piece_length as i64,
            pieces: vec![
                Sha1::digest(&expected_piece).into(),
                Sha1::digest(b"y").into(),
            ],
            file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                files: vec![
                    MetainfoDirectoryFileInfo {
                        length: 1,
                        path: vec!["x.bin".to_string()],
                        attributes: Default::default(),
                        sha1: None,
                        symlink_path: None,
                    },
                    MetainfoDirectoryFileInfo {
                        length: piece_length as u64 - 1,
                        path: vec![".pad".to_string(), (piece_length - 1).to_string()],
                        attributes: padding_attributes,
                        sha1: None,
                        symlink_path: None,
                    },
                    MetainfoDirectoryFileInfo {
                        length: 1,
                        path: vec!["y.bin".to_string()],
                        attributes: Default::default(),
                        sha1: None,
                        symlink_path: None,
                    },
                ],
            }),
        };

        let mut plan = PieceDownloadPlan::from_metainfo(&info, 0).unwrap();

        assert_eq!(
            plan.pending_requests(),
            vec![PeerMessage::Request {
                piece_index: 0,
                begin: 0,
                length: 16 * 1024,
            }]
        );
        assert_eq!(plan.received_bytes(), 0);
        let mut first_block = vec![b'x'];
        first_block.resize(16 * 1024, 0);
        assert_eq!(
            plan.apply_piece_message(&PeerMessage::Piece {
                piece_index: 0,
                begin: 0,
                block: first_block,
            })
            .unwrap(),
            Some(expected_piece)
        );
        assert_eq!(plan.received_bytes(), 16 * 1024);
    }
}
