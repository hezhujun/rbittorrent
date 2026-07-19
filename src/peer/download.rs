use std::error::Error;

use crate::metainfo::{MetainfoContent, MetainfoFile};
use crate::peer::block::{
    PieceAssembler, create_piece_requests, piece_length_at, verify_piece_hash,
};
use crate::peer::message::PeerMessage;

#[derive(Debug)]
pub struct PieceDownloadPlan {
    pub piece_index: u32,
    pub piece_length: u32,
    pub expected_hash: [u8; 20],
    pub requests: Vec<PeerMessage>,
    pub assembler: PieceAssembler,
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
        let expected_hash = *info
            .pieces
            .get(usize::try_from(piece_index)?)
            .ok_or("piece index out of range")?;
        let requests = create_piece_requests(piece_index, piece_length)?;
        let assembler = PieceAssembler::new(piece_index, piece_length)?;

        Ok(Self {
            piece_index,
            piece_length,
            expected_hash,
            requests,
            assembler,
        })
    }

    pub fn apply_piece_message(
        &mut self,
        message: &PeerMessage,
    ) -> Result<Option<Vec<u8>>, Box<dyn Error>> {
        self.assembler.apply_piece_message(message)?;
        let Some(piece) = self.assembler.assembled_piece() else {
            return Ok(None);
        };
        if !verify_piece_hash(&piece, &self.expected_hash) {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::MetainfoFileInfo;
    use sha1::{Digest, Sha1};

    #[test]
    fn final_piece_plan_uses_short_length_for_requests_and_assembler() {
        let info = MetainfoContent {
            name: "file.bin".to_string(),
            piece_length: 16 * 1024,
            pieces: vec![[1; 20], [2; 20]],
            file_info: MetainfoFile::File(MetainfoFileInfo {
                length: 16 * 1024 + 3,
            }),
        };

        let mut plan = PieceDownloadPlan::from_metainfo(&info, 1).unwrap();

        assert_eq!(plan.piece_index, 1);
        assert_eq!(plan.piece_length, 3);
        assert_eq!(plan.expected_hash, [2; 20]);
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
    fn piece_download_plan_rejects_out_of_range_index() {
        let info = MetainfoContent {
            name: "file.bin".to_string(),
            piece_length: 5,
            pieces: vec![[1; 20]],
            file_info: MetainfoFile::File(MetainfoFileInfo { length: 5 }),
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
            file_info: MetainfoFile::File(MetainfoFileInfo { length: 5 }),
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
            file_info: MetainfoFile::File(MetainfoFileInfo { length: 5 }),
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
    fn piece_download_plan_returns_none_until_all_blocks_arrive() {
        let mut piece = vec![1; 16 * 1024];
        piece.push(2);
        let info = MetainfoContent {
            name: "file.bin".to_string(),
            piece_length: piece.len() as i64,
            pieces: vec![Sha1::digest(&piece).into()],
            file_info: MetainfoFile::File(MetainfoFileInfo {
                length: piece.len() as u64,
            }),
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
}
