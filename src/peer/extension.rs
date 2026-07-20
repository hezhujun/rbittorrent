use std::collections::BTreeMap;
use std::error::Error;

use crate::bencode::BencodeValue;
use crate::peer::message::PeerMessage;

pub const EXTENDED_HANDSHAKE_ID: u8 = 0;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ExtendedHandshake {
    pub extensions: BTreeMap<Vec<u8>, u8>,
}

impl ExtendedHandshake {
    pub fn encode_message(&self) -> PeerMessage {
        let extensions = self
            .extensions
            .iter()
            .map(|(name, id)| (name.clone(), BencodeValue::Integer(i64::from(*id))))
            .collect();
        let payload = BencodeValue::Dict(BTreeMap::from([(
            b"m".to_vec(),
            BencodeValue::Dict(extensions),
        )]))
        .encode();

        PeerMessage::Extended {
            extension_id: EXTENDED_HANDSHAKE_ID,
            payload,
        }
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

        Ok(Self { extensions })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extended_handshake_encodes_and_decodes_raw_extension_names_and_ids() {
        let handshake = ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 1), (vec![0xff, b'x'], 0)]),
        };

        let message = handshake.encode_message();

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
            }
        );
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
