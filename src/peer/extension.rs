use std::collections::BTreeMap;
use std::error::Error;

use crate::bencode::BencodeValue;
use crate::peer::message::PeerMessage;

pub const EXTENDED_HANDSHAKE_ID: u8 = 0;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ExtendedHandshake {
    pub extensions: BTreeMap<Vec<u8>, u8>,
    pub metadata_size: Option<u64>,
}

impl ExtendedHandshake {
    pub fn encode_message(&self) -> Result<PeerMessage, Box<dyn Error>> {
        let extensions = self
            .extensions
            .iter()
            .map(|(name, id)| (name.clone(), BencodeValue::Integer(i64::from(*id))))
            .collect();
        let mut fields = BTreeMap::from([(b"m".to_vec(), BencodeValue::Dict(extensions))]);
        if let Some(metadata_size) = self.metadata_size {
            if metadata_size == 0 {
                return Err("metadata_size must be positive".into());
            }
            let metadata_size = i64::try_from(metadata_size)
                .map_err(|_| "metadata_size exceeds the bencode integer range")?;
            fields.insert(
                b"metadata_size".to_vec(),
                BencodeValue::Integer(metadata_size),
            );
        }
        let payload = BencodeValue::Dict(fields).encode();

        Ok(PeerMessage::Extended {
            extension_id: EXTENDED_HANDSHAKE_ID,
            payload,
        })
    }

    pub fn decode_message(message: &PeerMessage) -> Result<Self, Box<dyn Error>> {
        let PeerMessage::Extended {
            extension_id,
            payload,
        } = message
        else {
            return Err("expected extended peer message".into());
        };
        if *extension_id != EXTENDED_HANDSHAKE_ID {
            return Err("extended handshake message id must be 0".into());
        }

        let BencodeValue::Dict(mut fields) = BencodeValue::decode(payload)? else {
            return Err("extended handshake payload must be a dictionary".into());
        };
        let extensions = match fields.remove(b"m".as_slice()) {
            None => BTreeMap::new(),
            Some(BencodeValue::Dict(extensions)) => extensions
                .into_iter()
                .map(|(name, value)| {
                    let BencodeValue::Integer(id) = value else {
                        return Err("extended message id must be an integer".into());
                    };
                    let id = u8::try_from(id)
                        .map_err(|_| "extended message id must be between 0 and 255")?;
                    Ok((name, id))
                })
                .collect::<Result<_, Box<dyn Error>>>()?,
            Some(_) => return Err("extended handshake m field must be a dictionary".into()),
        };
        let metadata_size = match fields.remove(b"metadata_size".as_slice()) {
            None => None,
            Some(BencodeValue::Integer(size)) => {
                let size = u64::try_from(size).map_err(|_| "metadata_size must be positive")?;
                if size == 0 {
                    return Err("metadata_size must be positive".into());
                }
                Some(size)
            }
            Some(_) => return Err("metadata_size must be an integer".into()),
        };

        Ok(Self {
            extensions,
            metadata_size,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extended_handshake_encodes_and_decodes_raw_extension_names_and_ids() {
        let handshake = ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 1), (vec![0xff, b'x'], 0)]),
            metadata_size: Some(31_235),
        };

        let message = handshake.encode_message().unwrap();

        assert_eq!(
            ExtendedHandshake::decode_message(&message).unwrap(),
            handshake
        );
        assert!(matches!(
            message,
            PeerMessage::Extended {
                extension_id: 0,
                ..
            }
        ));
    }

    #[test]
    fn extended_handshake_ignores_unknown_fields_and_allows_missing_m() {
        let message = PeerMessage::Extended {
            extension_id: 0,
            payload: b"d1:vi7ee".to_vec(),
        };

        assert_eq!(
            ExtendedHandshake::decode_message(&message).unwrap(),
            ExtendedHandshake {
                extensions: BTreeMap::new(),
                metadata_size: None,
            }
        );
    }

    #[test]
    fn extended_handshake_rejects_invalid_metadata_size() {
        for payload in [
            b"d13:metadata_sizei0ee".as_slice(),
            b"d13:metadata_sizei-1ee".as_slice(),
        ] {
            let message = PeerMessage::Extended {
                extension_id: 0,
                payload: payload.to_vec(),
            };
            assert_eq!(
                ExtendedHandshake::decode_message(&message)
                    .unwrap_err()
                    .to_string(),
                "metadata_size must be positive"
            );
        }
    }

    #[test]
    fn extended_handshake_rejects_invalid_payload_or_extension_ids() {
        let cases = [
            (
                PeerMessage::Extended {
                    extension_id: 0,
                    payload: b"le".to_vec(),
                },
                "extended handshake payload must be a dictionary",
            ),
            (
                PeerMessage::Extended {
                    extension_id: 0,
                    payload: b"d1:mi1ee".to_vec(),
                },
                "extended handshake m field must be a dictionary",
            ),
            (
                PeerMessage::Extended {
                    extension_id: 0,
                    payload: b"d1:md1:xi256eee".to_vec(),
                },
                "extended message id must be between 0 and 255",
            ),
        ];

        for (message, expected_error) in cases {
            assert_eq!(
                ExtendedHandshake::decode_message(&message)
                    .unwrap_err()
                    .to_string(),
                expected_error
            );
        }
    }
}
