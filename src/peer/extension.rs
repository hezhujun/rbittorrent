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
        self.encode_message_with_listen_port(None)
    }

    pub fn encode_upload_only_message(&self) -> Result<PeerMessage, Box<dyn Error>> {
        self.encode_advertisement(None, None, true)
    }

    pub fn decode_upload_only(message: &PeerMessage) -> Result<bool, Box<dyn Error>> {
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
        let BencodeValue::Dict(mut fields) = BencodeValue::decode_peer_extension(payload)? else {
            return Err("extended handshake payload must be a dictionary".into());
        };
        match fields.remove(b"upload_only".as_slice()) {
            None | Some(BencodeValue::Integer(0)) => Ok(false),
            Some(BencodeValue::Integer(1)) => Ok(true),
            Some(BencodeValue::Integer(_)) => Err("upload_only must be 0 or 1".into()),
            Some(_) => Err("upload_only must be an integer".into()),
        }
    }

    pub fn encode_message_with_listen_port(
        &self,
        listen_port: Option<u16>,
    ) -> Result<PeerMessage, Box<dyn Error>> {
        self.encode_advertisement(listen_port, None, false)
    }

    pub fn encode_message_with_tracker_hash(
        &self,
        listen_port: Option<u16>,
        tracker_hash: Option<[u8; 20]>,
    ) -> Result<PeerMessage, Box<dyn Error>> {
        self.encode_advertisement(listen_port, tracker_hash, false)
    }

    pub(crate) fn encode_advertisement(
        &self,
        listen_port: Option<u16>,
        tracker_hash: Option<[u8; 20]>,
        upload_only: bool,
    ) -> Result<PeerMessage, Box<dyn Error>> {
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
        if let Some(listen_port) = listen_port {
            if listen_port == 0 {
                return Err("extended handshake p must be between 1 and 65535".into());
            }
            fields.insert(b"p".to_vec(), BencodeValue::Integer(i64::from(listen_port)));
        }
        if let Some(tracker_hash) = tracker_hash {
            fields.insert(b"tr".to_vec(), BencodeValue::String(tracker_hash.to_vec()));
        }
        if upload_only {
            fields.insert(b"upload_only".to_vec(), BencodeValue::Integer(1));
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

        let BencodeValue::Dict(mut fields) = BencodeValue::decode_peer_extension(payload)? else {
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
        match fields.remove(b"p".as_slice()) {
            None => None,
            Some(BencodeValue::Integer(port)) => Some(
                u16::try_from(port)
                    .ok()
                    .filter(|port| *port != 0)
                    .ok_or("extended handshake p must be between 1 and 65535")?,
            ),
            Some(_) => return Err("extended handshake p must be an integer".into()),
        };

        Ok(Self {
            extensions,
            metadata_size,
        })
    }

    pub fn decode_request_queue_limit(
        message: &PeerMessage,
    ) -> Result<Option<usize>, Box<dyn Error>> {
        let PeerMessage::Extended {
            extension_id: EXTENDED_HANDSHAKE_ID,
            payload,
        } = message
        else {
            return Err("expected extended handshake".into());
        };
        let BencodeValue::Dict(mut fields) = BencodeValue::decode_peer_extension(payload)? else {
            return Err("extended handshake payload must be a dictionary".into());
        };
        match fields.remove(b"reqq".as_slice()) {
            None => Ok(None),
            Some(BencodeValue::Integer(n)) if n > 0 => {
                Ok(Some(usize::try_from(n).unwrap_or(usize::MAX)))
            }
            Some(_) => Err("extended handshake reqq must be a positive integer".into()),
        }
    }

    pub fn decode_listen_port(message: &PeerMessage) -> Result<Option<u16>, Box<dyn Error>> {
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
        let BencodeValue::Dict(mut fields) = BencodeValue::decode_peer_extension(payload)? else {
            return Err("extended handshake payload must be a dictionary".into());
        };
        match fields.remove(b"p".as_slice()) {
            None => Ok(None),
            Some(BencodeValue::Integer(port)) => Ok(Some(
                u16::try_from(port)
                    .ok()
                    .filter(|port| *port != 0)
                    .ok_or("extended handshake p must be between 1 and 65535")?,
            )),
            Some(_) => Err("extended handshake p must be an integer".into()),
        }
    }

    pub fn decode_tracker_hash(message: &PeerMessage) -> Result<Option<[u8; 20]>, Box<dyn Error>> {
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
        let BencodeValue::Dict(mut fields) = BencodeValue::decode_peer_extension(payload)? else {
            return Err("extended handshake payload must be a dictionary".into());
        };
        match fields.remove(b"tr".as_slice()) {
            None => Ok(None),
            Some(BencodeValue::String(hash)) => Ok(Some(
                hash.try_into()
                    .map_err(|_| "extended handshake tr must be 20 bytes")?,
            )),
            Some(_) => Err("extended handshake tr must be a byte string".into()),
        }
    }
}

#[cfg(test)]
mod advertisement_regression_tests {
    use super::*;

    #[test]
    fn upload_only_preserves_metadata_advertisement() {
        let handshake = ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 1)]),
            metadata_size: Some(8180),
        };
        let message = handshake.encode_upload_only_message().unwrap();
        assert_eq!(
            ExtendedHandshake::decode_message(&message).unwrap(),
            handshake
        );
        assert!(ExtendedHandshake::decode_upload_only(&message).unwrap());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshake_accepts_unsorted_keys_without_relaxing_metainfo_decoder() {
        let payload = b"d1:pi31943e1:md6:ut_pexi1e11:ut_metadatai2ee4:reqqi16e11:upload_onlyi1ee";
        assert!(BencodeValue::decode(payload).is_err());
        assert!(BencodeValue::decode_prefix(payload).is_err());
        assert!(BencodeValue::location_value(payload, b"m").is_err());
        let message = PeerMessage::Extended {
            extension_id: 0,
            payload: payload.to_vec(),
        };
        let handshake = ExtendedHandshake::decode_message(&message).unwrap();
        assert_eq!(handshake.extensions[b"ut_pex".as_slice()], 1);
        assert_eq!(handshake.extensions[b"ut_metadata".as_slice()], 2);
        assert_eq!(
            ExtendedHandshake::decode_listen_port(&message).unwrap(),
            Some(31943)
        );
        assert_eq!(
            ExtendedHandshake::decode_request_queue_limit(&message).unwrap(),
            Some(16)
        );
        assert!(ExtendedHandshake::decode_upload_only(&message).unwrap());
        assert_eq!(
            ExtendedHandshake::decode_tracker_hash(&message).unwrap(),
            None
        );
    }

    #[test]
    fn handshake_still_rejects_duplicate_keys_and_malformed_bencode() {
        for (index, payload) in [
            b"d1:pi1e1:mde1:pi2ee".as_slice(),
            b"d1:md6:ut_pexi1e11:ut_metadatai2e6:ut_pexi3eee",
            b"d1:md6:ut_pexi01eee",
            b"d1:md6:ut_pexi-0eee",
            b"d1:md6:ut_pexi1ee",
            b"d1:md6:ut_pexi1eeetrash",
            b"d1:md6:ut_pexi256eee",
            b"d1:md6:ut_pex1:xee",
        ]
        .into_iter()
        .enumerate()
        {
            let message = PeerMessage::Extended {
                extension_id: 0,
                payload: payload.to_vec(),
            };
            let error = ExtendedHandshake::decode_message(&message).unwrap_err();
            if index < 2 {
                assert_eq!(error.to_string(), "duplicate dict key");
            }
        }
    }

    #[test]
    fn request_queue_limit_accepts_positive_values_only_and_is_optional() {
        for (payload, expected) in [
            (b"de".as_slice(), None),
            (b"d4:reqqi2ee".as_slice(), Some(2)),
        ] {
            let message = PeerMessage::Extended {
                extension_id: 0,
                payload: payload.to_vec(),
            };
            assert_eq!(
                ExtendedHandshake::decode_request_queue_limit(&message).unwrap(),
                expected
            );
        }
        for payload in [
            b"d4:reqqi0ee".as_slice(),
            b"d4:reqqi-1ee".as_slice(),
            b"d4:reqq1:xe".as_slice(),
        ] {
            let message = PeerMessage::Extended {
                extension_id: 0,
                payload: payload.to_vec(),
            };
            assert!(ExtendedHandshake::decode_request_queue_limit(&message).is_err());
        }
    }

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
    fn bep21_upload_only_round_trips_and_rejects_invalid_values() {
        let handshake = ExtendedHandshake {
            extensions: BTreeMap::new(),
            metadata_size: None,
        };
        let message = handshake.encode_upload_only_message().unwrap();
        assert!(ExtendedHandshake::decode_upload_only(&message).unwrap());

        for payload in [
            b"d11:upload_onlyi2ee".as_slice(),
            b"d11:upload_only3:yese".as_slice(),
        ] {
            let message = PeerMessage::Extended {
                extension_id: 0,
                payload: payload.to_vec(),
            };
            assert!(ExtendedHandshake::decode_upload_only(&message).is_err());
        }
    }

    #[test]
    fn extended_handshake_rejects_invalid_listen_port() {
        for (payload, expected_error) in [
            (
                b"d1:pi0ee".as_slice(),
                "extended handshake p must be between 1 and 65535",
            ),
            (
                b"d1:pi65536ee".as_slice(),
                "extended handshake p must be between 1 and 65535",
            ),
            (
                b"d1:p1:xe".as_slice(),
                "extended handshake p must be an integer",
            ),
        ] {
            let message = PeerMessage::Extended {
                extension_id: 0,
                payload: payload.to_vec(),
            };
            assert_eq!(
                ExtendedHandshake::decode_message(&message)
                    .unwrap_err()
                    .to_string(),
                expected_error
            );
        }
    }

    #[test]
    fn extended_handshake_decodes_listen_port() {
        let message = PeerMessage::Extended {
            extension_id: 0,
            payload: b"d1:pi6881ee".to_vec(),
        };

        assert_eq!(
            ExtendedHandshake::decode_listen_port(&message).unwrap(),
            Some(6881)
        );
    }

    #[test]
    fn extended_handshake_encodes_listen_port() {
        let handshake = ExtendedHandshake {
            extensions: BTreeMap::new(),
            metadata_size: None,
        };
        let message = handshake
            .encode_message_with_listen_port(Some(6881))
            .unwrap();

        assert_eq!(
            ExtendedHandshake::decode_listen_port(&message).unwrap(),
            Some(6881)
        );
    }

    #[test]
    fn extended_handshake_encodes_and_decodes_binary_tracker_hash() {
        let handshake = ExtendedHandshake {
            extensions: BTreeMap::from([(b"lt_tex".to_vec(), 3)]),
            metadata_size: None,
        };
        let tracker_hash = [0xa5; 20];

        let message = handshake
            .encode_message_with_tracker_hash(Some(6881), Some(tracker_hash))
            .unwrap();

        assert_eq!(
            ExtendedHandshake::decode_tracker_hash(&message).unwrap(),
            Some(tracker_hash)
        );
        assert_eq!(
            ExtendedHandshake::decode_listen_port(&message).unwrap(),
            Some(6881)
        );
    }

    #[test]
    fn extended_handshake_rejects_non_binary_or_wrong_length_tracker_hash() {
        for (payload, expected) in [
            (
                b"d2:tri1ee".as_slice(),
                "extended handshake tr must be a byte string",
            ),
            (
                b"d2:tr19:abcdefghijklmnopqrse".as_slice(),
                "extended handshake tr must be 20 bytes",
            ),
        ] {
            let message = PeerMessage::Extended {
                extension_id: 0,
                payload: payload.to_vec(),
            };
            assert_eq!(
                ExtendedHandshake::decode_tracker_hash(&message)
                    .unwrap_err()
                    .to_string(),
                expected
            );
        }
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
