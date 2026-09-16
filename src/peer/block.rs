use std::error::Error;

use sha1::{Digest, Sha1};

use crate::peer::message::PeerMessage;

pub const BLOCK_LENGTH: u32 = 16 * 1024;

pub fn piece_length_at(
    total_length: u64,
    piece_length: u32,
    piece_index: u32,
) -> Result<u32, Box<dyn Error>> {
    if piece_length == 0 {
        return Err("piece length must be positive".into());
    }

    let piece_length = u64::from(piece_length);
    let piece_count = total_length.div_ceil(piece_length);
    if u64::from(piece_index) >= piece_count {
        return Err("piece index out of range".into());
    }

    let piece_offset = u64::from(piece_index) * piece_length;
    let actual_length = (total_length - piece_offset).min(piece_length);
    Ok(u32::try_from(actual_length)?)
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct BlockRequest {
    pub begin: u32,
    pub length: u32,
}

#[derive(Debug)]
struct BlockSlot {
    request: BlockRequest,
    received: bool,
}

#[derive(Debug)]
pub struct PieceAssembler {
    piece_index: u32,
    piece: Option<Vec<u8>>,
    blocks: Vec<BlockSlot>,
}

impl PieceAssembler {
    pub(crate) fn received_blocks(&self) -> impl Iterator<Item = (u32, &[u8])> {
        self.blocks.iter().filter_map(|slot| {
            if !slot.received {
                return None;
            }
            let begin = slot.request.begin as usize;
            self.piece.as_ref().map(|piece| {
                (
                    slot.request.begin,
                    &piece[begin..begin + slot.request.length as usize],
                )
            })
        })
    }

    pub fn new(piece_index: u32, piece_length: u32) -> Result<Self, Box<dyn Error>> {
        let blocks = split_piece_into_blocks(piece_length)?
            .into_iter()
            .map(|request| BlockSlot {
                request,
                received: false,
            })
            .collect();
        Ok(Self {
            piece_index,
            piece: Some(vec![0; usize::try_from(piece_length)?]),
            blocks,
        })
    }

    pub fn apply_piece_message(&mut self, message: &PeerMessage) -> Result<(), Box<dyn Error>> {
        let PeerMessage::Piece {
            piece_index,
            begin,
            block,
        } = message
        else {
            return Err("piece assembler requires a piece message".into());
        };
        if *piece_index != self.piece_index {
            return Err("piece message index does not match assembler".into());
        }

        let slot = self
            .blocks
            .iter_mut()
            .find(|slot| slot.request.begin == *begin)
            .ok_or("piece block was not requested")?;
        if block.len() != usize::try_from(slot.request.length)? {
            return Err("piece block length does not match request".into());
        }
        if slot.received {
            return Ok(());
        }

        let begin = usize::try_from(slot.request.begin)?;
        let end = begin + block.len();
        self.piece
            .as_mut()
            .ok_or("assembled piece has already been taken")?[begin..end]
            .copy_from_slice(block);
        slot.received = true;
        Ok(())
    }

    pub fn assembled_piece(&self) -> Option<Vec<u8>> {
        if self.blocks.iter().any(|slot| !slot.received) {
            return None;
        }
        self.piece.clone()
    }

    pub fn take_assembled_piece(&mut self) -> Option<Vec<u8>> {
        if self.blocks.iter().any(|slot| !slot.received) {
            return None;
        }
        self.piece.take()
    }

    pub fn is_block_missing(&self, begin: u32) -> bool {
        self.blocks
            .iter()
            .find(|slot| slot.request.begin == begin)
            .is_some_and(|slot| !slot.received)
    }
}

pub fn split_piece_into_blocks(piece_length: u32) -> Result<Vec<BlockRequest>, Box<dyn Error>> {
    if piece_length == 0 {
        return Err("piece length must be positive".into());
    }

    let mut blocks = Vec::new();
    let mut begin = 0;
    while begin < piece_length {
        let remaining = piece_length - begin;
        let length = remaining.min(BLOCK_LENGTH);
        blocks.push(BlockRequest { begin, length });
        begin += length;
    }

    Ok(blocks)
}

pub fn create_piece_requests(
    piece_index: u32,
    piece_length: u32,
) -> Result<Vec<PeerMessage>, Box<dyn Error>> {
    Ok(split_piece_into_blocks(piece_length)?
        .into_iter()
        .map(|block| PeerMessage::Request {
            piece_index,
            begin: block.begin,
            length: block.length,
        })
        .collect())
}

pub fn verify_piece_hash(piece: &[u8], expected_hash: &[u8; 20]) -> bool {
    let actual_hash: [u8; 20] = Sha1::digest(piece).into();
    &actual_hash == expected_hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn piece_is_split_into_16_kib_blocks_and_short_final_block() {
        let blocks = split_piece_into_blocks(BLOCK_LENGTH * 2 + 123).unwrap();

        assert_eq!(
            blocks,
            vec![
                BlockRequest {
                    begin: 0,
                    length: BLOCK_LENGTH,
                },
                BlockRequest {
                    begin: BLOCK_LENGTH,
                    length: BLOCK_LENGTH,
                },
                BlockRequest {
                    begin: BLOCK_LENGTH * 2,
                    length: 123,
                },
            ]
        );
    }

    #[test]
    fn piece_length_uses_standard_size_and_short_final_size() {
        assert_eq!(piece_length_at(12, 5, 0).unwrap(), 5);
        assert_eq!(piece_length_at(12, 5, 1).unwrap(), 5);
        assert_eq!(piece_length_at(12, 5, 2).unwrap(), 2);
        assert_eq!(piece_length_at(10, 5, 1).unwrap(), 5);
    }

    #[test]
    fn piece_length_rejects_zero_size_and_out_of_range_index() {
        assert_eq!(
            piece_length_at(10, 0, 0).unwrap_err().to_string(),
            "piece length must be positive"
        );
        assert_eq!(
            piece_length_at(10, 5, 2).unwrap_err().to_string(),
            "piece index out of range"
        );
        assert_eq!(
            piece_length_at(0, 5, 0).unwrap_err().to_string(),
            "piece index out of range"
        );
    }

    #[test]
    fn zero_length_piece_does_not_create_block_request() {
        let result = split_piece_into_blocks(0);

        assert_eq!(
            result.unwrap_err().to_string(),
            "piece length must be positive"
        );
    }

    #[test]
    fn block_plan_creates_request_messages_for_one_piece() {
        let requests = create_piece_requests(7, BLOCK_LENGTH + 123).unwrap();

        assert_eq!(
            requests,
            vec![
                PeerMessage::Request {
                    piece_index: 7,
                    begin: 0,
                    length: BLOCK_LENGTH,
                },
                PeerMessage::Request {
                    piece_index: 7,
                    begin: BLOCK_LENGTH,
                    length: 123,
                },
            ]
        );
    }

    #[test]
    fn zero_length_piece_does_not_create_request_messages() {
        let result = create_piece_requests(7, 0);

        assert_eq!(
            result.unwrap_err().to_string(),
            "piece length must be positive"
        );
    }

    #[test]
    fn piece_assembler_accepts_out_of_order_blocks_and_joins_in_offset_order() {
        let mut assembler = PieceAssembler::new(7, BLOCK_LENGTH + 3).unwrap();
        let final_block = PeerMessage::Piece {
            piece_index: 7,
            begin: BLOCK_LENGTH,
            block: vec![2; 3],
        };
        let first_block = PeerMessage::Piece {
            piece_index: 7,
            begin: 0,
            block: vec![1; BLOCK_LENGTH as usize],
        };

        assembler.apply_piece_message(&final_block).unwrap();
        assert_eq!(assembler.assembled_piece(), None);
        assembler.apply_piece_message(&first_block).unwrap();

        let piece = assembler.assembled_piece().unwrap();
        assert_eq!(piece.len(), BLOCK_LENGTH as usize + 3);
        assert_eq!(
            &piece[..BLOCK_LENGTH as usize],
            vec![1; BLOCK_LENGTH as usize]
        );
        assert_eq!(&piece[BLOCK_LENGTH as usize..], &[2; 3]);
    }

    #[test]
    fn piece_assembler_rejects_unexpected_blocks_and_ignores_valid_duplicates() {
        let mut assembler = PieceAssembler::new(7, 3).unwrap();

        let wrong_index = PeerMessage::Piece {
            piece_index: 8,
            begin: 0,
            block: vec![1; 3],
        };
        assert_eq!(
            assembler
                .apply_piece_message(&wrong_index)
                .unwrap_err()
                .to_string(),
            "piece message index does not match assembler"
        );

        let unrequested = PeerMessage::Piece {
            piece_index: 7,
            begin: 1,
            block: vec![1; 2],
        };
        assert_eq!(
            assembler
                .apply_piece_message(&unrequested)
                .unwrap_err()
                .to_string(),
            "piece block was not requested"
        );

        let wrong_length = PeerMessage::Piece {
            piece_index: 7,
            begin: 0,
            block: vec![1; 2],
        };
        assert_eq!(
            assembler
                .apply_piece_message(&wrong_length)
                .unwrap_err()
                .to_string(),
            "piece block length does not match request"
        );

        let valid = PeerMessage::Piece {
            piece_index: 7,
            begin: 0,
            block: vec![1; 3],
        };
        assembler.apply_piece_message(&valid).unwrap();
        let duplicate = PeerMessage::Piece {
            piece_index: 7,
            begin: 0,
            block: vec![2; 3],
        };
        assembler.apply_piece_message(&duplicate).unwrap();
        assert_eq!(assembler.assembled_piece(), Some(vec![1; 3]));
    }

    #[test]
    fn completed_piece_buffer_can_be_taken_only_once() {
        let mut assembler = PieceAssembler::new(7, 3).unwrap();
        assembler
            .apply_piece_message(&PeerMessage::Piece {
                piece_index: 7,
                begin: 0,
                block: vec![1, 2, 3],
            })
            .unwrap();

        assert_eq!(assembler.take_assembled_piece(), Some(vec![1, 2, 3]));
        assert_eq!(assembler.take_assembled_piece(), None);
        assert_eq!(assembler.assembled_piece(), None);
    }

    #[test]
    fn assembled_piece_hash_detects_valid_and_corrupted_data() {
        let expected_hash = [
            0xaa, 0xf4, 0xc6, 0x1d, 0xdc, 0xc5, 0xe8, 0xa2, 0xda, 0xbe, 0xde, 0x0f, 0x3b, 0x48,
            0x2c, 0xd9, 0xae, 0xa9, 0x43, 0x4d,
        ];

        assert!(verify_piece_hash(b"hello", &expected_hash));
        assert!(!verify_piece_hash(b"jello", &expected_hash));
    }
}
