use std::collections::BTreeMap;
use std::error::Error;

use sha1::{Digest, Sha1};
use sha2::{Digest as Sha256Digest, Sha256};

use crate::bencode::BencodeValue;
use crate::peer::message::PeerMessage;

const REQUEST_TYPE: i64 = 0;
const DATA_TYPE: i64 = 1;
const REJECT_TYPE: i64 = 2;
const METADATA_BLOCK_SIZE: u64 = 16 * 1024;
pub const UT_METADATA_EXTENSION_ID: u8 = 1;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MetadataRequestPlan {
    piece_count: u32,
    next_piece: u32,
}

impl MetadataRequestPlan {
    pub fn new(total_size: u64) -> Result<Self, Box<dyn Error>> {
        if total_size == 0 {
            return Err("metadata size must be positive".into());
        }
        let piece_count = u32::try_from(total_size.div_ceil(METADATA_BLOCK_SIZE))
            .map_err(|_| "metadata requires more pieces than the wire format can represent")?;
        Ok(Self {
            piece_count,
            next_piece: 0,
        })
    }

    pub fn piece_count(&self) -> u32 {
        self.piece_count
    }

    pub fn request(&self, piece: u32) -> Result<MetadataMessage, Box<dyn Error>> {
        if piece >= self.piece_count {
            return Err("metadata request piece is outside metadata_size".into());
        }
        Ok(MetadataMessage::Request { piece })
    }

    pub fn next_request(&mut self) -> Option<MetadataMessage> {
        if self.next_piece == self.piece_count {
            return None;
        }
        let piece = self.next_piece;
        self.next_piece += 1;
        Some(MetadataMessage::Request { piece })
    }
}

#[derive(Debug)]
pub struct MetadataCollector {
    total_size: u64,
    piece_count: u32,
    expected_info_hash: MetadataInfoHash,
    blocks: BTreeMap<u32, Vec<u8>>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum MetadataInfoHash {
    V1([u8; 20]),
    V2([u8; 32]),
    /// Discovery only: callers must validate the info structure and retain the full identity.
    DiscoveryWire([u8; 20]),
}

impl MetadataCollector {
    pub fn new(total_size: u64, expected_info_hash: [u8; 20]) -> Result<Self, Box<dyn Error>> {
        Self::with_hash(total_size, MetadataInfoHash::V1(expected_info_hash))
    }

    pub fn new_v2(total_size: u64, expected_info_hash: [u8; 32]) -> Result<Self, Box<dyn Error>> {
        Self::with_hash(total_size, MetadataInfoHash::V2(expected_info_hash))
    }

    pub(crate) fn with_hash(
        total_size: u64,
        expected_info_hash: MetadataInfoHash,
    ) -> Result<Self, Box<dyn Error>> {
        let plan = MetadataRequestPlan::new(total_size)?;
        Ok(Self {
            total_size,
            piece_count: plan.piece_count(),
            expected_info_hash,
            blocks: BTreeMap::new(),
        })
    }

    pub fn add_message(
        &mut self,
        message: MetadataMessage,
    ) -> Result<Option<Vec<u8>>, Box<dyn Error>> {
        let MetadataMessage::Data {
            piece,
            total_size,
            block,
        } = message
        else {
            return Err("metadata collector only accepts data messages".into());
        };
        if total_size != self.total_size {
            return Err("metadata data total_size differs from the download plan".into());
        }
        let expected_len = expected_metadata_block_len(total_size, piece)?;
        if block.len() as u64 != expected_len {
            return Err(format!(
                "metadata block length must be {expected_len} bytes, got {}",
                block.len()
            )
            .into());
        }
        if let Some(existing) = self.blocks.get(&piece) {
            if existing == &block {
                return Ok(None);
            }
            return Err("peer sent conflicting data for the same metadata piece".into());
        }

        self.blocks.insert(piece, block);
        if self.blocks.len() != self.piece_count as usize {
            return Ok(None);
        }

        let mut metadata = Vec::new();
        for block in self.blocks.values() {
            metadata.extend_from_slice(block);
        }
        let matches = match self.expected_info_hash {
            MetadataInfoHash::V1(expected) => <[u8; 20]>::from(Sha1::digest(&metadata)) == expected,
            MetadataInfoHash::V2(expected) => {
                <[u8; 32]>::from(<Sha256 as Sha256Digest>::digest(&metadata)) == expected
            }
            MetadataInfoHash::DiscoveryWire(expected) => {
                Sha1::digest(&metadata)[..] == expected
                    || <Sha256 as Sha256Digest>::digest(&metadata)[..20] == expected
            }
        };
        if !matches {
            return Err("downloaded metadata does not match the magnet info hash".into());
        }
        Ok(Some(metadata))
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum MetadataMessage {
    Request {
        piece: u32,
    },
    Data {
        piece: u32,
        total_size: u64,
        block: Vec<u8>,
    },
    Reject {
        piece: u32,
    },
}

impl MetadataMessage {
    pub fn response_for_request(
        &self,
        verified_metadata: Option<&[u8]>,
    ) -> Result<Self, Box<dyn Error>> {
        let Self::Request { piece } = self else {
            return Err("only a metadata request can produce a response".into());
        };
        let Some(metadata) = verified_metadata else {
            return Ok(Self::Reject { piece: *piece });
        };
        let total_size = u64::try_from(metadata.len()).map_err(|_| "metadata size exceeds u64")?;
        if total_size == 0 || total_size > i64::MAX as u64 {
            return Ok(Self::Reject { piece: *piece });
        }
        let block_start = u64::from(*piece) * METADATA_BLOCK_SIZE;
        if block_start >= total_size {
            return Ok(Self::Reject { piece: *piece });
        }
        let block_end = (block_start + METADATA_BLOCK_SIZE).min(total_size);
        let block_start = usize::try_from(block_start)?;
        let block_end = usize::try_from(block_end)?;
        Ok(Self::Data {
            piece: *piece,
            total_size,
            block: metadata[block_start..block_end].to_vec(),
        })
    }

    pub fn encode(&self, extension_id: u8) -> PeerMessage {
        let (message_type, piece, total_size, block) = match self {
            Self::Request { piece } => (REQUEST_TYPE, *piece, None, &[][..]),
            Self::Data {
                piece,
                total_size,
                block,
            } => (DATA_TYPE, *piece, Some(*total_size), block.as_slice()),
            Self::Reject { piece } => (REJECT_TYPE, *piece, None, &[][..]),
        };
        let mut fields = BTreeMap::from([
            (b"msg_type".to_vec(), BencodeValue::Integer(message_type)),
            (b"piece".to_vec(), BencodeValue::Integer(i64::from(piece))),
        ]);
        if let Some(total_size) = total_size {
            fields.insert(
                b"total_size".to_vec(),
                BencodeValue::Integer(
                    i64::try_from(total_size).expect("metadata size exceeds i64"),
                ),
            );
        }
        let mut payload = BencodeValue::Dict(fields).encode();
        payload.extend_from_slice(block);
        PeerMessage::Extended {
            extension_id,
            payload,
        }
    }

    pub fn decode(
        message: &PeerMessage,
        local_extension_id: u8,
    ) -> Result<Option<Self>, Box<dyn Error>> {
        let PeerMessage::Extended {
            extension_id,
            payload,
        } = message
        else {
            return Err("expected extended peer message".into());
        };
        if *extension_id != local_extension_id {
            return Err("metadata message uses a different extension id".into());
        }
        let (header, header_len) = BencodeValue::decode_prefix(payload)?;
        let BencodeValue::Dict(mut fields) = header else {
            return Err("metadata message payload must be a dictionary".into());
        };
        let message_type = match fields.remove(b"msg_type".as_slice()) {
            Some(BencodeValue::Integer(message_type)) => message_type,
            Some(_) => return Err("metadata msg_type must be an integer".into()),
            None => return Err("metadata message must contain msg_type".into()),
        };
        if !matches!(message_type, REQUEST_TYPE | DATA_TYPE | REJECT_TYPE) {
            return Ok(None);
        }
        let piece = match fields.remove(b"piece".as_slice()) {
            Some(BencodeValue::Integer(piece)) => u32::try_from(piece)
                .map_err(|_| "metadata piece index must be between 0 and 4294967295")?,
            Some(_) => return Err("metadata piece must be an integer".into()),
            None => return Err("metadata message must contain piece".into()),
        };

        let trailing_data = &payload[header_len..];
        Ok(Some(match message_type {
            REQUEST_TYPE if trailing_data.is_empty() => Self::Request { piece },
            DATA_TYPE => {
                let total_size = match fields.remove(b"total_size".as_slice()) {
                    Some(BencodeValue::Integer(total_size)) => u64::try_from(total_size)
                        .ok()
                        .filter(|size| *size > 0)
                        .ok_or("metadata total_size must be a positive integer")?,
                    Some(_) => return Err("metadata total_size must be an integer".into()),
                    None => return Err("metadata data message must contain total_size".into()),
                };
                let expected_block_len = expected_metadata_block_len(total_size, piece)?;
                if trailing_data.len() as u64 != expected_block_len {
                    return Err(format!(
                        "metadata block length must be {expected_block_len} bytes, got {}",
                        trailing_data.len()
                    )
                    .into());
                }
                Self::Data {
                    piece,
                    total_size,
                    block: trailing_data.to_vec(),
                }
            }
            REJECT_TYPE if trailing_data.is_empty() => Self::Reject { piece },
            REQUEST_TYPE => return Err("metadata request must not contain trailing data".into()),
            REJECT_TYPE => return Err("metadata reject must not contain trailing data".into()),
            _ => unreachable!(),
        }))
    }
}

fn expected_metadata_block_len(total_size: u64, piece: u32) -> Result<u64, Box<dyn Error>> {
    let block_start = u64::from(piece) * METADATA_BLOCK_SIZE;
    if block_start >= total_size {
        return Err("metadata piece index is outside total_size".into());
    }
    Ok((total_size - block_start).min(METADATA_BLOCK_SIZE))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_request_plan_produces_each_piece_once() {
        let mut plan = MetadataRequestPlan::new(32_769).unwrap();

        assert_eq!(plan.piece_count(), 3);
        assert_eq!(
            plan.next_request(),
            Some(MetadataMessage::Request { piece: 0 })
        );
        assert_eq!(
            plan.next_request(),
            Some(MetadataMessage::Request { piece: 1 })
        );
        assert_eq!(
            plan.next_request(),
            Some(MetadataMessage::Request { piece: 2 })
        );
        assert_eq!(plan.next_request(), None);
        assert_eq!(plan.next_request(), None);
    }

    #[test]
    fn metadata_request_plan_handles_size_boundaries() {
        assert_eq!(MetadataRequestPlan::new(16_384).unwrap().piece_count(), 1);
        assert_eq!(MetadataRequestPlan::new(16_385).unwrap().piece_count(), 2);
        assert_eq!(
            MetadataRequestPlan::new(0).unwrap_err().to_string(),
            "metadata size must be positive"
        );

        let too_large = (u64::from(u32::MAX) + 1) * METADATA_BLOCK_SIZE;
        assert_eq!(
            MetadataRequestPlan::new(too_large).unwrap_err().to_string(),
            "metadata requires more pieces than the wire format can represent"
        );
    }

    #[test]
    fn metadata_collector_assembles_out_of_order_blocks() {
        let expected_metadata = [vec![1; 16_384], vec![2, 3]].concat();
        let expected_info_hash = Sha1::digest(&expected_metadata).into();
        let mut collector = MetadataCollector::new(16_386, expected_info_hash).unwrap();
        let last_block = MetadataMessage::Data {
            piece: 1,
            total_size: 16_386,
            block: vec![2, 3],
        };
        assert_eq!(collector.add_message(last_block).unwrap(), None);

        let first_block = MetadataMessage::Data {
            piece: 0,
            total_size: 16_386,
            block: vec![1; 16_384],
        };
        let metadata = collector.add_message(first_block).unwrap().unwrap();

        assert_eq!(metadata, expected_metadata);
    }

    #[test]
    fn metadata_collector_rejects_inconsistent_or_conflicting_blocks() {
        let expected_info_hash = Sha1::digest([1, 2]).into();
        let mut collector = MetadataCollector::new(2, expected_info_hash).unwrap();
        let first = MetadataMessage::Data {
            piece: 0,
            total_size: 2,
            block: vec![1, 2],
        };
        assert!(collector.add_message(first.clone()).unwrap().is_some());
        assert_eq!(collector.add_message(first).unwrap(), None);

        let conflicting = MetadataMessage::Data {
            piece: 0,
            total_size: 2,
            block: vec![2, 1],
        };
        assert_eq!(
            collector.add_message(conflicting).unwrap_err().to_string(),
            "peer sent conflicting data for the same metadata piece"
        );

        let wrong_size = MetadataMessage::Data {
            piece: 0,
            total_size: 3,
            block: vec![1, 2, 3],
        };
        assert_eq!(
            collector.add_message(wrong_size).unwrap_err().to_string(),
            "metadata data total_size differs from the download plan"
        );
    }

    #[test]
    fn metadata_collector_rejects_wrong_info_hash() {
        let mut collector = MetadataCollector::new(3, [0; 20]).unwrap();

        let result = collector.add_message(MetadataMessage::Data {
            piece: 0,
            total_size: 3,
            block: b"abc".to_vec(),
        });

        assert_eq!(
            result.unwrap_err().to_string(),
            "downloaded metadata does not match the magnet info hash"
        );
    }

    #[test]
    fn v2_metadata_collector_verifies_the_full_sha256_digest() {
        let metadata = b"v2 info dictionary";
        let expected = <[u8; 32]>::from(<Sha256 as Sha256Digest>::digest(metadata));
        let mut collector = MetadataCollector::new_v2(metadata.len() as u64, expected).unwrap();

        assert_eq!(
            collector
                .add_message(MetadataMessage::Data {
                    piece: 0,
                    total_size: metadata.len() as u64,
                    block: metadata.to_vec(),
                })
                .unwrap(),
            Some(metadata.to_vec())
        );

        let mut wrong = MetadataCollector::new_v2(metadata.len() as u64, [0; 32]).unwrap();
        assert_eq!(
            wrong
                .add_message(MetadataMessage::Data {
                    piece: 0,
                    total_size: metadata.len() as u64,
                    block: metadata.to_vec(),
                })
                .unwrap_err()
                .to_string(),
            "downloaded metadata does not match the magnet info hash"
        );
    }

    #[test]
    fn metadata_request_and_reject_encode_and_decode_with_peer_extension_id() {
        for message in [
            MetadataMessage::Request { piece: 0 },
            MetadataMessage::Reject { piece: 7 },
        ] {
            let encoded = message.encode(3);

            assert!(matches!(
                &encoded,
                PeerMessage::Extended {
                    extension_id: 3,
                    ..
                }
            ));
            assert_eq!(MetadataMessage::decode(&encoded, 3).unwrap(), Some(message));
        }
        assert_eq!(
            MetadataMessage::Request { piece: 0 }.encode(3),
            PeerMessage::Extended {
                extension_id: 3,
                payload: b"d8:msg_typei0e5:piecei0ee".to_vec(),
            }
        );
    }

    #[test]
    fn metadata_request_response_returns_requested_raw_block() {
        let metadata = [vec![1; 16_384], vec![2, 3]].concat();

        assert_eq!(
            MetadataMessage::Request { piece: 0 }
                .response_for_request(Some(&metadata))
                .unwrap(),
            MetadataMessage::Data {
                piece: 0,
                total_size: 16_386,
                block: vec![1; 16_384],
            }
        );
        assert_eq!(
            MetadataMessage::Request { piece: 1 }
                .response_for_request(Some(&metadata))
                .unwrap(),
            MetadataMessage::Data {
                piece: 1,
                total_size: 16_386,
                block: vec![2, 3],
            }
        );
    }

    #[test]
    fn metadata_request_response_rejects_unavailable_or_out_of_range_piece() {
        assert_eq!(
            MetadataMessage::Request { piece: 7 }
                .response_for_request(None)
                .unwrap(),
            MetadataMessage::Reject { piece: 7 }
        );
        assert_eq!(
            MetadataMessage::Request { piece: 1 }
                .response_for_request(Some(b"abc"))
                .unwrap(),
            MetadataMessage::Reject { piece: 1 }
        );
        assert_eq!(
            MetadataMessage::Data {
                piece: 0,
                total_size: 1,
                block: vec![0],
            }
            .response_for_request(Some(b"abc"))
            .unwrap_err()
            .to_string(),
            "only a metadata request can produce a response"
        );
    }

    #[test]
    fn metadata_message_ignores_unknown_type() {
        let message = PeerMessage::Extended {
            extension_id: 1,
            payload: b"d8:msg_typei99ee".to_vec(),
        };

        assert_eq!(MetadataMessage::decode(&message, 1).unwrap(), None);
    }

    #[test]
    fn metadata_message_rejects_wrong_extension_or_piece_index() {
        let request = MetadataMessage::Request { piece: 0 }.encode(4);
        assert_eq!(
            MetadataMessage::decode(&request, 3)
                .unwrap_err()
                .to_string(),
            "metadata message uses a different extension id"
        );

        let invalid_piece = PeerMessage::Extended {
            extension_id: 3,
            payload: b"d8:msg_typei0e5:piecei-1ee".to_vec(),
        };
        assert_eq!(
            MetadataMessage::decode(&invalid_piece, 3)
                .unwrap_err()
                .to_string(),
            "metadata piece index must be between 0 and 4294967295"
        );
    }

    #[test]
    fn metadata_data_preserves_raw_block_after_bencoded_header() {
        let message = MetadataMessage::Data {
            piece: 2,
            total_size: 32_772,
            block: vec![0, 255, b'e', 0],
        };

        let encoded = message.encode(5);

        assert_eq!(MetadataMessage::decode(&encoded, 5).unwrap(), Some(message));
        assert_eq!(
            encoded,
            PeerMessage::Extended {
                extension_id: 5,
                payload: [
                    b"d8:msg_typei1e5:piecei2e10:total_sizei32772ee".as_slice(),
                    &[0, 255, b'e', 0],
                ]
                .concat(),
            }
        );
    }

    #[test]
    fn metadata_data_requires_positive_total_size() {
        let invalid = PeerMessage::Extended {
            extension_id: 5,
            payload: b"d8:msg_typei1e5:piecei0e10:total_sizei0eeabc".to_vec(),
        };

        assert_eq!(
            MetadataMessage::decode(&invalid, 5)
                .unwrap_err()
                .to_string(),
            "metadata total_size must be a positive integer"
        );
    }

    #[test]
    fn metadata_data_requires_exact_block_length() {
        let short_first_block = MetadataMessage::Data {
            piece: 0,
            total_size: 16_385,
            block: vec![0; 16_383],
        }
        .encode(5);
        assert_eq!(
            MetadataMessage::decode(&short_first_block, 5)
                .unwrap_err()
                .to_string(),
            "metadata block length must be 16384 bytes, got 16383"
        );

        let empty_last_block = MetadataMessage::Data {
            piece: 1,
            total_size: 16_385,
            block: vec![],
        }
        .encode(5);
        assert_eq!(
            MetadataMessage::decode(&empty_last_block, 5)
                .unwrap_err()
                .to_string(),
            "metadata block length must be 1 bytes, got 0"
        );
    }

    #[test]
    fn metadata_data_rejects_piece_outside_total_size() {
        let invalid_piece = MetadataMessage::Data {
            piece: 1,
            total_size: 16_384,
            block: vec![0],
        }
        .encode(5);

        assert_eq!(
            MetadataMessage::decode(&invalid_piece, 5)
                .unwrap_err()
                .to_string(),
            "metadata piece index is outside total_size"
        );
    }
}
