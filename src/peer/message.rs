use std::error::Error;
use std::fmt::{Display, Formatter};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Debug, Eq, PartialEq)]
pub enum PeerMessageReadError {
    ConnectionClosed,
}

impl Display for PeerMessageReadError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConnectionClosed => write!(formatter, "peer closed between messages"),
        }
    }
}

impl Error for PeerMessageReadError {}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct PeerHashRequest {
    pub pieces_root: [u8; 32],
    pub base_layer: u32,
    pub index: u32,
    pub length: u32,
    pub proof_layers: u32,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum PeerMessage {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have {
        piece_index: u32,
    },
    Bitfield {
        bytes: Vec<u8>,
    },
    Request {
        piece_index: u32,
        begin: u32,
        length: u32,
    },
    Piece {
        piece_index: u32,
        begin: u32,
        block: Vec<u8>,
    },
    Cancel {
        piece_index: u32,
        begin: u32,
        length: u32,
    },
    Port {
        port: u16,
    },
    SuggestPiece {
        piece_index: u32,
    },
    HaveAll,
    HaveNone,
    RejectRequest {
        piece_index: u32,
        begin: u32,
        length: u32,
    },
    AllowedFast {
        piece_index: u32,
    },
    Extended {
        extension_id: u8,
        payload: Vec<u8>,
    },
    HashRequest(PeerHashRequest),
    Hashes {
        request: PeerHashRequest,
        hashes: Vec<[u8; 32]>,
    },
    HashReject(PeerHashRequest),
}

impl PeerMessage {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::KeepAlive => 0_u32.to_be_bytes().to_vec(),
            Self::Choke => encode_state_message(0),
            Self::Unchoke => encode_state_message(1),
            Self::Interested => encode_state_message(2),
            Self::NotInterested => encode_state_message(3),
            Self::Have { piece_index } => {
                let mut encoded = 5_u32.to_be_bytes().to_vec();
                encoded.push(4);
                encoded.extend_from_slice(&piece_index.to_be_bytes());
                encoded
            }
            Self::Bitfield { bytes } => {
                let length = 1 + bytes.len() as u32;
                let mut encoded = length.to_be_bytes().to_vec();
                encoded.push(5);
                encoded.extend_from_slice(bytes);
                encoded
            }
            Self::Request {
                piece_index,
                begin,
                length,
            } => {
                let mut encoded = 13_u32.to_be_bytes().to_vec();
                encoded.push(6);
                encoded.extend_from_slice(&piece_index.to_be_bytes());
                encoded.extend_from_slice(&begin.to_be_bytes());
                encoded.extend_from_slice(&length.to_be_bytes());
                encoded
            }
            Self::Piece {
                piece_index,
                begin,
                block,
            } => {
                let length = 9 + block.len() as u32;
                let mut encoded = length.to_be_bytes().to_vec();
                encoded.push(7);
                encoded.extend_from_slice(&piece_index.to_be_bytes());
                encoded.extend_from_slice(&begin.to_be_bytes());
                encoded.extend_from_slice(block);
                encoded
            }
            Self::Cancel {
                piece_index,
                begin,
                length,
            } => {
                let mut encoded = 13_u32.to_be_bytes().to_vec();
                encoded.push(8);
                encoded.extend_from_slice(&piece_index.to_be_bytes());
                encoded.extend_from_slice(&begin.to_be_bytes());
                encoded.extend_from_slice(&length.to_be_bytes());
                encoded
            }
            Self::Port { port } => {
                let mut encoded = 3_u32.to_be_bytes().to_vec();
                encoded.push(9);
                encoded.extend_from_slice(&port.to_be_bytes());
                encoded
            }
            Self::SuggestPiece { piece_index } => encode_piece_index_message(13, *piece_index),
            Self::HaveAll => encode_state_message(14),
            Self::HaveNone => encode_state_message(15),
            Self::RejectRequest {
                piece_index,
                begin,
                length,
            } => encode_block_range_message(16, *piece_index, *begin, *length),
            Self::AllowedFast { piece_index } => encode_piece_index_message(17, *piece_index),
            Self::Extended {
                extension_id,
                payload,
            } => {
                let length = 2 + payload.len() as u32;
                let mut encoded = length.to_be_bytes().to_vec();
                encoded.push(20);
                encoded.push(*extension_id);
                encoded.extend_from_slice(payload);
                encoded
            }
            Self::HashRequest(request) => encode_hash_message(21, request, &[]),
            Self::Hashes { request, hashes } => encode_hash_message(22, request, &hashes.concat()),
            Self::HashReject(request) => encode_hash_message(23, request, &[]),
        }
    }

    pub fn decode(encoded: &[u8]) -> Result<Self, Box<dyn Error>> {
        if encoded.len() < 4 {
            return Err("peer message must contain a 4-byte length prefix".into());
        }

        let length = u32::from_be_bytes(encoded[..4].try_into()?);
        let frame_length = 4 + usize::try_from(length)?;
        if encoded.len() != frame_length {
            return Err("peer message length prefix does not match frame length".into());
        }
        if length == 0 {
            return Ok(Self::KeepAlive);
        }
        match encoded[4] {
            id @ 0..=3 => {
                if length != 1 {
                    return Err("state peer message length prefix must be 1".into());
                }
                match id {
                    0 => Ok(Self::Choke),
                    1 => Ok(Self::Unchoke),
                    2 => Ok(Self::Interested),
                    3 => Ok(Self::NotInterested),
                    _ => unreachable!(),
                }
            }
            4 => {
                if length != 5 {
                    return Err("have message length prefix must be 5".into());
                }
                let piece_index = u32::from_be_bytes(encoded[5..9].try_into()?);
                Ok(Self::Have { piece_index })
            }
            5 => Ok(Self::Bitfield {
                bytes: encoded[5..].to_vec(),
            }),
            6 => {
                if length != 13 {
                    return Err("request message length prefix must be 13".into());
                }
                let piece_index = u32::from_be_bytes(encoded[5..9].try_into()?);
                let begin = u32::from_be_bytes(encoded[9..13].try_into()?);
                let length = u32::from_be_bytes(encoded[13..17].try_into()?);
                Ok(Self::Request {
                    piece_index,
                    begin,
                    length,
                })
            }
            7 => {
                if length < 9 {
                    return Err("piece message length prefix must be at least 9".into());
                }
                let piece_index = u32::from_be_bytes(encoded[5..9].try_into()?);
                let begin = u32::from_be_bytes(encoded[9..13].try_into()?);
                let block = encoded[13..].to_vec();
                Ok(Self::Piece {
                    piece_index,
                    begin,
                    block,
                })
            }
            8 => {
                if length != 13 {
                    return Err("cancel message length prefix must be 13".into());
                }
                let piece_index = u32::from_be_bytes(encoded[5..9].try_into()?);
                let begin = u32::from_be_bytes(encoded[9..13].try_into()?);
                let length = u32::from_be_bytes(encoded[13..17].try_into()?);
                Ok(Self::Cancel {
                    piece_index,
                    begin,
                    length,
                })
            }
            9 => {
                if length != 3 {
                    return Err("port message length prefix must be 3".into());
                }
                let port = u16::from_be_bytes(encoded[5..7].try_into()?);
                if port == 0 {
                    return Err("DHT port must be greater than zero".into());
                }
                Ok(Self::Port { port })
            }
            id @ (13 | 17) => {
                if length != 5 {
                    return Err("fast piece index message length prefix must be 5".into());
                }
                let piece_index = u32::from_be_bytes(encoded[5..9].try_into()?);
                if id == 13 {
                    Ok(Self::SuggestPiece { piece_index })
                } else {
                    Ok(Self::AllowedFast { piece_index })
                }
            }
            id @ (14 | 15) => {
                if length != 1 {
                    return Err("have all and have none message length prefix must be 1".into());
                }
                if id == 14 {
                    Ok(Self::HaveAll)
                } else {
                    Ok(Self::HaveNone)
                }
            }
            16 => {
                if length != 13 {
                    return Err("reject request message length prefix must be 13".into());
                }
                Ok(Self::RejectRequest {
                    piece_index: u32::from_be_bytes(encoded[5..9].try_into()?),
                    begin: u32::from_be_bytes(encoded[9..13].try_into()?),
                    length: u32::from_be_bytes(encoded[13..17].try_into()?),
                })
            }
            20 => {
                if length < 2 {
                    return Err("extended message must contain an extension id".into());
                }
                Ok(Self::Extended {
                    extension_id: encoded[5],
                    payload: encoded[6..].to_vec(),
                })
            }
            id @ (21 | 23) => {
                if length != 49 {
                    return Err("hash request and reject messages must have length 49".into());
                }
                let request = decode_hash_request(&encoded[5..53])?;
                if id == 21 {
                    Ok(Self::HashRequest(request))
                } else {
                    Ok(Self::HashReject(request))
                }
            }
            22 => {
                if length < 49 || (length - 49) % 32 != 0 {
                    return Err("hashes message must contain complete 32-byte hashes".into());
                }
                let request = decode_hash_request(&encoded[5..53])?;
                let hashes = encoded[53..]
                    .chunks_exact(32)
                    .map(|hash| hash.try_into())
                    .collect::<Result<Vec<[u8; 32]>, _>>()?;
                if hashes.len() < usize::try_from(request.length)? {
                    return Err("hashes message contains fewer base hashes than requested".into());
                }
                Ok(Self::Hashes { request, hashes })
            }
            _ => Err("unsupported peer message id".into()),
        }
    }

    pub async fn read_from<R>(
        reader: &mut R,
        max_message_length: usize,
    ) -> Result<Self, Box<dyn Error>>
    where
        R: AsyncRead + Unpin,
    {
        let mut length_prefix = [0; 4];
        if reader.read(&mut length_prefix[..1]).await? == 0 {
            return Err(PeerMessageReadError::ConnectionClosed.into());
        }
        reader.read_exact(&mut length_prefix[1..]).await?;

        let message_length = usize::try_from(u32::from_be_bytes(length_prefix))?;
        if message_length > max_message_length {
            return Err("peer message exceeds configured maximum length".into());
        }

        let mut encoded = Vec::with_capacity(4 + message_length);
        encoded.extend_from_slice(&length_prefix);
        encoded.resize(4 + message_length, 0);
        reader.read_exact(&mut encoded[4..]).await?;

        Self::decode(&encoded)
    }

    pub async fn write_to<W>(&self, writer: &mut W) -> Result<(), Box<dyn Error>>
    where
        W: AsyncWrite + Unpin,
    {
        writer.write_all(&self.encode()).await?;
        Ok(())
    }
}

fn encode_state_message(id: u8) -> Vec<u8> {
    let mut encoded = 1_u32.to_be_bytes().to_vec();
    encoded.push(id);
    encoded
}

fn encode_piece_index_message(id: u8, piece_index: u32) -> Vec<u8> {
    let mut encoded = 5_u32.to_be_bytes().to_vec();
    encoded.push(id);
    encoded.extend_from_slice(&piece_index.to_be_bytes());
    encoded
}

fn encode_block_range_message(id: u8, piece_index: u32, begin: u32, length: u32) -> Vec<u8> {
    let mut encoded = 13_u32.to_be_bytes().to_vec();
    encoded.push(id);
    encoded.extend_from_slice(&piece_index.to_be_bytes());
    encoded.extend_from_slice(&begin.to_be_bytes());
    encoded.extend_from_slice(&length.to_be_bytes());
    encoded
}

fn encode_hash_message(id: u8, request: &PeerHashRequest, hashes: &[u8]) -> Vec<u8> {
    let length = 49 + u32::try_from(hashes.len()).expect("hash payload length must fit in u32");
    let mut encoded = length.to_be_bytes().to_vec();
    encoded.push(id);
    encoded.extend_from_slice(&request.pieces_root);
    encoded.extend_from_slice(&request.base_layer.to_be_bytes());
    encoded.extend_from_slice(&request.index.to_be_bytes());
    encoded.extend_from_slice(&request.length.to_be_bytes());
    encoded.extend_from_slice(&request.proof_layers.to_be_bytes());
    encoded.extend_from_slice(hashes);
    encoded
}

fn decode_hash_request(encoded: &[u8]) -> Result<PeerHashRequest, Box<dyn Error>> {
    let request = PeerHashRequest {
        pieces_root: encoded[0..32].try_into()?,
        base_layer: u32::from_be_bytes(encoded[32..36].try_into()?),
        index: u32::from_be_bytes(encoded[36..40].try_into()?),
        length: u32::from_be_bytes(encoded[40..44].try_into()?),
        proof_layers: u32::from_be_bytes(encoded[44..48].try_into()?),
    };
    if request.length < 2 || !request.length.is_power_of_two() {
        return Err("hash request length must be a power of two and at least 2".into());
    }
    if !request.index.is_multiple_of(request.length) {
        return Err("hash request index must be a multiple of length".into());
    }
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_extension_messages_round_trip_their_network_byte_order_layouts() {
        let cases = [
            (
                13,
                PeerMessage::SuggestPiece {
                    piece_index: 0x0102_0304,
                },
            ),
            (14, PeerMessage::HaveAll),
            (15, PeerMessage::HaveNone),
            (
                16,
                PeerMessage::RejectRequest {
                    piece_index: 0x0102_0304,
                    begin: 0x0506_0708,
                    length: 0x090a_0b0c,
                },
            ),
            (
                17,
                PeerMessage::AllowedFast {
                    piece_index: 0x0506_0708,
                },
            ),
        ];

        for (expected_id, message) in cases {
            let encoded = message.encode();
            assert_eq!(encoded[4], expected_id);
            assert_eq!(PeerMessage::decode(&encoded).unwrap(), message);
        }
    }

    #[test]
    fn fast_extension_messages_reject_wrong_fixed_lengths() {
        for encoded in [
            vec![0, 0, 0, 1, 13],
            vec![0, 0, 0, 5, 14, 0, 0, 0, 0],
            vec![0, 0, 0, 5, 15, 0, 0, 0, 0],
            vec![0, 0, 0, 5, 16, 0, 0, 0, 0],
            vec![0, 0, 0, 1, 17],
        ] {
            assert!(PeerMessage::decode(&encoded).is_err());
        }
    }

    #[test]
    fn v2_hash_messages_round_trip_the_fixed_header_and_binary_hashes() {
        let request = PeerHashRequest {
            pieces_root: [0x11; 32],
            base_layer: 1,
            index: 4,
            length: 4,
            proof_layers: 3,
        };
        let cases = [
            PeerMessage::HashRequest(request),
            PeerMessage::Hashes {
                request,
                hashes: vec![[0x22; 32], [0x33; 32], [0x44; 32], [0x55; 32]],
            },
            PeerMessage::HashReject(request),
        ];

        for (expected_id, message) in (21_u8..=23).zip(cases) {
            let encoded = message.encode();
            assert_eq!(encoded[4], expected_id);
            assert_eq!(PeerMessage::decode(&encoded).unwrap(), message);
        }
    }

    #[test]
    fn v2_hash_request_rejects_non_power_of_two_length_and_misaligned_index() {
        let mut encoded = vec![0, 0, 0, 49, 21];
        encoded.extend_from_slice(&[0; 32]);
        encoded.extend_from_slice(&0_u32.to_be_bytes());
        encoded.extend_from_slice(&1_u32.to_be_bytes());
        encoded.extend_from_slice(&3_u32.to_be_bytes());
        encoded.extend_from_slice(&0_u32.to_be_bytes());
        assert_eq!(
            PeerMessage::decode(&encoded).unwrap_err().to_string(),
            "hash request length must be a power of two and at least 2"
        );

        encoded[41..45].copy_from_slice(&3_u32.to_be_bytes());
        encoded[45..49].copy_from_slice(&4_u32.to_be_bytes());
        assert_eq!(
            PeerMessage::decode(&encoded).unwrap_err().to_string(),
            "hash request index must be a multiple of length"
        );
    }

    #[test]
    fn keepalive_encodes_and_decodes_four_zero_bytes() {
        let encoded = PeerMessage::KeepAlive.encode();

        assert_eq!(encoded, vec![0, 0, 0, 0]);
        assert_eq!(
            PeerMessage::decode(&encoded).unwrap(),
            PeerMessage::KeepAlive
        );
    }

    #[test]
    fn keepalive_rejects_invalid_frame() {
        assert_eq!(
            PeerMessage::decode(&[0, 0, 0]).unwrap_err().to_string(),
            "peer message must contain a 4-byte length prefix"
        );
        assert_eq!(
            PeerMessage::decode(&[0, 0, 0, 1]).unwrap_err().to_string(),
            "peer message length prefix does not match frame length"
        );
    }

    #[test]
    fn state_messages_encode_and_decode_length_and_id() {
        let cases = [
            (PeerMessage::Choke, 0),
            (PeerMessage::Unchoke, 1),
            (PeerMessage::Interested, 2),
            (PeerMessage::NotInterested, 3),
        ];

        for (message, id) in cases {
            let encoded = message.encode();

            assert_eq!(encoded, vec![0, 0, 0, 1, id]);
            assert_eq!(PeerMessage::decode(&encoded).unwrap(), message);
        }
    }

    #[test]
    fn state_messages_reject_payload_and_unknown_id() {
        assert_eq!(
            PeerMessage::decode(&[0, 0, 0, 2, 0, 99])
                .unwrap_err()
                .to_string(),
            "state peer message length prefix must be 1"
        );
        assert_eq!(
            PeerMessage::decode(&[0, 0, 0, 1, 10])
                .unwrap_err()
                .to_string(),
            "unsupported peer message id"
        );
    }

    #[test]
    fn have_encodes_and_decodes_piece_index() {
        let message = PeerMessage::Have {
            piece_index: 0x0102_0304,
        };

        let encoded = message.encode();

        assert_eq!(encoded, vec![0, 0, 0, 5, 4, 1, 2, 3, 4]);
        assert_eq!(PeerMessage::decode(&encoded).unwrap(), message);
    }

    #[test]
    fn have_rejects_wrong_payload_length() {
        let encoded = [0, 0, 0, 1, 4];

        assert_eq!(
            PeerMessage::decode(&encoded).unwrap_err().to_string(),
            "have message length prefix must be 5"
        );
    }

    #[test]
    fn bitfield_encodes_and_decodes_raw_bytes() {
        let cases = [
            PeerMessage::Bitfield {
                bytes: vec![0b1010_0000, 0xff, 0x00],
            },
            PeerMessage::Bitfield { bytes: Vec::new() },
        ];

        for message in cases {
            let encoded = message.encode();

            assert_eq!(PeerMessage::decode(&encoded).unwrap(), message);
        }

        assert_eq!(
            PeerMessage::Bitfield {
                bytes: vec![0b1010_0000, 0xff, 0x00],
            }
            .encode(),
            vec![0, 0, 0, 4, 5, 0b1010_0000, 0xff, 0x00]
        );
    }

    #[test]
    fn request_encodes_and_decodes_block_range() {
        let message = PeerMessage::Request {
            piece_index: 0x0102_0304,
            begin: 0x0506_0708,
            length: 16 * 1024,
        };

        let encoded = message.encode();

        assert_eq!(
            encoded,
            vec![0, 0, 0, 13, 6, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 64, 0,]
        );
        assert_eq!(PeerMessage::decode(&encoded).unwrap(), message);
    }

    #[test]
    fn request_rejects_wrong_payload_length() {
        let encoded = [0, 0, 0, 1, 6];

        assert_eq!(
            PeerMessage::decode(&encoded).unwrap_err().to_string(),
            "request message length prefix must be 13"
        );
    }

    #[test]
    fn piece_encodes_and_decodes_raw_block() {
        let message = PeerMessage::Piece {
            piece_index: 0x0102_0304,
            begin: 0x0506_0708,
            block: vec![0x00, 0xff, 0x80, b'%'],
        };

        let encoded = message.encode();

        assert_eq!(
            encoded,
            vec![
                0, 0, 0, 13, 7, 1, 2, 3, 4, 5, 6, 7, 8, 0x00, 0xff, 0x80, b'%',
            ]
        );
        assert_eq!(PeerMessage::decode(&encoded).unwrap(), message);
    }

    #[test]
    fn piece_rejects_missing_fixed_payload_fields() {
        let encoded = [0, 0, 0, 1, 7];

        assert_eq!(
            PeerMessage::decode(&encoded).unwrap_err().to_string(),
            "piece message length prefix must be at least 9"
        );
    }

    #[test]
    fn cancel_encodes_and_decodes_block_range() {
        let message = PeerMessage::Cancel {
            piece_index: 0x0102_0304,
            begin: 0x0506_0708,
            length: 16 * 1024,
        };

        let encoded = message.encode();

        assert_eq!(
            encoded,
            vec![0, 0, 0, 13, 8, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 64, 0,]
        );
        assert_eq!(PeerMessage::decode(&encoded).unwrap(), message);
    }

    #[test]
    fn cancel_rejects_wrong_payload_length() {
        let encoded = [0, 0, 0, 1, 8];

        assert_eq!(
            PeerMessage::decode(&encoded).unwrap_err().to_string(),
            "cancel message length prefix must be 13"
        );
    }

    #[test]
    fn port_encodes_and_decodes_udp_port_in_network_byte_order() {
        let message = PeerMessage::Port { port: 0x1a_e1 };

        let encoded = message.encode();

        assert_eq!(encoded, vec![0, 0, 0, 3, 9, 0x1a, 0xe1]);
        assert_eq!(PeerMessage::decode(&encoded).unwrap(), message);
    }

    #[test]
    fn port_rejects_wrong_payload_length_or_zero_port() {
        for (encoded, expected_error) in [
            (
                [0, 0, 0, 1, 9].as_slice(),
                "port message length prefix must be 3",
            ),
            (
                [0, 0, 0, 3, 9, 0, 0].as_slice(),
                "DHT port must be greater than zero",
            ),
        ] {
            assert_eq!(
                PeerMessage::decode(encoded).unwrap_err().to_string(),
                expected_error
            );
        }
    }

    #[test]
    fn extended_message_encodes_and_decodes_extension_id_and_raw_payload() {
        let message = PeerMessage::Extended {
            extension_id: 0,
            payload: b"d1:md11:ut_metadatai1eee".to_vec(),
        };

        let encoded = message.encode();

        assert_eq!(u32::from_be_bytes(encoded[..4].try_into().unwrap()), 26);
        assert_eq!(encoded[4], 20);
        assert_eq!(encoded[5], 0);
        assert_eq!(&encoded[6..], b"d1:md11:ut_metadatai1eee");
        assert_eq!(PeerMessage::decode(&encoded).unwrap(), message);
    }

    #[test]
    fn extended_message_rejects_missing_extension_id() {
        assert_eq!(
            PeerMessage::decode(&[0, 0, 0, 1, 20])
                .unwrap_err()
                .to_string(),
            "extended message must contain an extension id"
        );
    }

    #[tokio::test]
    async fn peer_message_stream_reads_fragmented_frame() {
        let expected = PeerMessage::Piece {
            piece_index: 2,
            begin: 16 * 1024,
            block: vec![0x00, 0xff, 0x80, b'%'],
        };
        let encoded = expected.encode();
        let (mut client, mut mock_peer) = tokio::io::duplex(encoded.len());

        let mock = tokio::spawn(async move {
            mock_peer.write_all(&encoded[..2]).await.unwrap();
            mock_peer.write_all(&encoded[2..7]).await.unwrap();
            mock_peer.write_all(&encoded[7..]).await.unwrap();
        });

        let received = PeerMessage::read_from(&mut client, 16 * 1024 + 9)
            .await
            .unwrap();

        mock.await.unwrap();
        assert_eq!(received, expected);
    }

    #[tokio::test]
    async fn peer_message_stream_reads_keepalive_without_body() {
        let (mut client, mut mock_peer) = tokio::io::duplex(4);
        mock_peer.write_all(&[0; 4]).await.unwrap();

        let received = PeerMessage::read_from(&mut client, 16 * 1024 + 9)
            .await
            .unwrap();

        assert_eq!(received, PeerMessage::KeepAlive);
    }

    #[tokio::test]
    async fn peer_message_stream_rejects_truncated_body() {
        let (mut client, mut mock_peer) = tokio::io::duplex(8);
        mock_peer
            .write_all(&[0, 0, 0, 5, 4, 0, 0, 0])
            .await
            .unwrap();
        drop(mock_peer);

        let error = PeerMessage::read_from(&mut client, 16 * 1024 + 9)
            .await
            .unwrap_err();

        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }

    #[tokio::test]
    async fn peer_message_stream_distinguishes_clean_close_from_truncated_prefix() {
        let (mut clean_client, clean_peer) = tokio::io::duplex(4);
        drop(clean_peer);

        let clean_error = PeerMessage::read_from(&mut clean_client, 64)
            .await
            .unwrap_err();

        assert_eq!(
            clean_error.downcast_ref::<PeerMessageReadError>(),
            Some(&PeerMessageReadError::ConnectionClosed)
        );

        let (mut truncated_client, mut truncated_peer) = tokio::io::duplex(4);
        truncated_peer.write_all(&[0, 0]).await.unwrap();
        drop(truncated_peer);

        let truncated_error = PeerMessage::read_from(&mut truncated_client, 64)
            .await
            .unwrap_err();

        assert_eq!(
            truncated_error
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }

    #[tokio::test]
    async fn peer_message_stream_rejects_length_above_limit() {
        let (mut client, mut mock_peer) = tokio::io::duplex(4);
        mock_peer.write_all(&100_u32.to_be_bytes()).await.unwrap();

        assert_eq!(
            PeerMessage::read_from(&mut client, 99)
                .await
                .unwrap_err()
                .to_string(),
            "peer message exceeds configured maximum length"
        );
    }

    #[tokio::test]
    async fn peer_message_stream_writes_complete_frame_under_backpressure() {
        let expected = PeerMessage::Piece {
            piece_index: 3,
            begin: 0,
            block: vec![0x55; 32],
        };
        let (mut client, mut mock_peer) = tokio::io::duplex(3);
        let sent = expected.clone();

        let writer = tokio::spawn(async move { sent.write_to(&mut client).await.unwrap() });
        let received = PeerMessage::read_from(&mut mock_peer, 64).await.unwrap();

        writer.await.unwrap();
        assert_eq!(received, expected);
    }

    #[tokio::test]
    async fn peer_message_stream_reports_closed_writer() {
        let (mut client, mock_peer) = tokio::io::duplex(4);
        drop(mock_peer);

        let error = PeerMessage::Interested
            .write_to(&mut client)
            .await
            .unwrap_err();

        assert!(error.downcast_ref::<std::io::Error>().is_some());
    }
}
