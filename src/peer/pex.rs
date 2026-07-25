use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::error::Error;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use crate::bencode::BencodeValue;
use crate::peer::message::PeerMessage;

const COMPACT_IPV4_CONTACT_LEN: usize = 6;
const COMPACT_IPV6_CONTACT_LEN: usize = 18;
pub const UT_PEX_EXTENSION_ID: u8 = 2;
pub const PEX_FLAG_OUTGOING: u8 = 0x10;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PexPeerEvent {
    Connected(SocketAddr, u8),
    Disconnected(SocketAddr),
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PexContact {
    pub address: SocketAddrV4,
    pub flags: u8,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PexContact6 {
    pub address: SocketAddrV6,
    pub flags: u8,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PexMessage {
    pub added: Vec<PexContact>,
    pub dropped: Vec<SocketAddrV4>,
    pub added6: Vec<PexContact6>,
    pub dropped6: Vec<SocketAddrV6>,
}

#[derive(Debug, Default)]
pub struct PexEventQueue {
    announced: BTreeMap<SocketAddr, u8>,
    pending_added: BTreeMap<SocketAddr, u8>,
    pending_dropped: BTreeSet<SocketAddr>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct PreparedPex {
    message: PexMessage,
    added: Vec<(SocketAddr, u8)>,
    dropped: Vec<SocketAddr>,
}

impl PreparedPex {
    pub fn message(&self) -> &PexMessage {
        &self.message
    }
}

impl PexEventQueue {
    pub fn connected(&mut self, address: SocketAddr, flags: u8) {
        if self.pending_dropped.remove(&address) {
            return;
        }
        if self.announced.contains_key(&address) {
            return;
        }
        self.pending_added.insert(address, flags);
    }

    pub fn disconnected(&mut self, address: SocketAddr) {
        if self.pending_added.remove(&address).is_some() {
            return;
        }
        if self.announced.contains_key(&address) {
            self.pending_dropped.insert(address);
        }
    }

    pub fn prepare(&self, is_initial: bool) -> Option<PreparedPex> {
        let limit = if is_initial { usize::MAX } else { 50 };
        let added = self
            .pending_added
            .iter()
            .take(limit)
            .map(|(address, flags)| (*address, *flags))
            .collect::<Vec<_>>();
        let dropped = self
            .pending_dropped
            .iter()
            .take(limit)
            .copied()
            .collect::<Vec<_>>();
        if added.is_empty() && dropped.is_empty() {
            return None;
        }

        let mut message = PexMessage {
            added: Vec::new(),
            dropped: Vec::new(),
            added6: Vec::new(),
            dropped6: Vec::new(),
        };
        for (address, flags) in &added {
            match address {
                SocketAddr::V4(address) => {
                    message.added.push(PexContact {
                        address: *address,
                        flags: *flags,
                    });
                }
                SocketAddr::V6(address) => {
                    message.added6.push(PexContact6 {
                        address: *address,
                        flags: *flags,
                    });
                }
            }
        }
        for address in &dropped {
            match address {
                SocketAddr::V4(address) => message.dropped.push(*address),
                SocketAddr::V6(address) => message.dropped6.push(*address),
            }
        }
        Some(PreparedPex {
            message,
            added,
            dropped,
        })
    }

    pub fn commit(&mut self, prepared: PreparedPex) {
        for (address, flags) in prepared.added {
            self.pending_added.remove(&address);
            self.announced.insert(address, flags);
        }
        for address in prepared.dropped {
            self.pending_dropped.remove(&address);
            self.announced.remove(&address);
        }
    }
}

impl PexMessage {
    pub fn encode(
        &self,
        extension_id: u8,
        is_initial: bool,
    ) -> Result<PeerMessage, Box<dyn Error>> {
        self.validate(is_initial)?;
        if self.added.is_empty()
            && self.dropped.is_empty()
            && self.added6.is_empty()
            && self.dropped6.is_empty()
        {
            return Err("PEX message must contain added or dropped contacts".into());
        }

        let mut fields = BTreeMap::new();
        if !self.added.is_empty() {
            let addresses = self
                .added
                .iter()
                .map(|contact| contact.address)
                .collect::<Vec<_>>();
            fields.insert(
                b"added".to_vec(),
                BencodeValue::String(encode_compact_ipv4(&addresses)?),
            );
            fields.insert(
                b"added.f".to_vec(),
                BencodeValue::String(self.added.iter().map(|contact| contact.flags).collect()),
            );
        }
        if !self.dropped.is_empty() {
            fields.insert(
                b"dropped".to_vec(),
                BencodeValue::String(encode_compact_ipv4(&self.dropped)?),
            );
        }
        if !self.added6.is_empty() {
            let addresses = self
                .added6
                .iter()
                .map(|contact| contact.address)
                .collect::<Vec<_>>();
            fields.insert(
                b"added6".to_vec(),
                BencodeValue::String(encode_compact_ipv6(&addresses)?),
            );
            fields.insert(
                b"added6.f".to_vec(),
                BencodeValue::String(self.added6.iter().map(|contact| contact.flags).collect()),
            );
        }
        if !self.dropped6.is_empty() {
            fields.insert(
                b"dropped6".to_vec(),
                BencodeValue::String(encode_compact_ipv6(&self.dropped6)?),
            );
        }

        Ok(PeerMessage::Extended {
            extension_id,
            payload: BencodeValue::Dict(fields).encode(),
        })
    }

    pub fn decode(
        message: &PeerMessage,
        local_extension_id: u8,
        is_initial: bool,
    ) -> Result<Self, Box<dyn Error>> {
        let PeerMessage::Extended {
            extension_id,
            payload,
        } = message
        else {
            return Err("expected extended peer message".into());
        };
        if *extension_id != local_extension_id {
            return Err("PEX message uses a different extension id".into());
        }
        let BencodeValue::Dict(mut fields) = BencodeValue::decode(payload)? else {
            return Err("PEX message payload must be a dictionary".into());
        };

        let added_addresses = decode_optional_contacts(&mut fields, b"added", "PEX added")?;
        let added_flags = match fields.remove(b"added.f".as_slice()) {
            None => vec![0; added_addresses.len()],
            Some(BencodeValue::String(flags)) => {
                if flags.len() != added_addresses.len() {
                    return Err("PEX added.f length must match the number of added contacts".into());
                }
                flags
            }
            Some(_) => return Err("PEX added.f must be a byte string".into()),
        };
        let dropped = decode_optional_contacts(&mut fields, b"dropped", "PEX dropped")?;
        let added6_addresses = decode_optional_contacts6(&mut fields, b"added6", "PEX added6")?;
        let added6_flags = match fields.remove(b"added6.f".as_slice()) {
            None => vec![0; added6_addresses.len()],
            Some(BencodeValue::String(flags)) => {
                if flags.len() != added6_addresses.len() {
                    return Err(
                        "PEX added6.f length must match the number of added6 contacts".into(),
                    );
                }
                flags
            }
            Some(_) => return Err("PEX added6.f must be a byte string".into()),
        };
        let dropped6 = decode_optional_contacts6(&mut fields, b"dropped6", "PEX dropped6")?;
        if added_addresses.is_empty()
            && dropped.is_empty()
            && added6_addresses.is_empty()
            && dropped6.is_empty()
        {
            return Err("PEX message must contain added or dropped contacts".into());
        }

        let added = added_addresses
            .into_iter()
            .zip(added_flags)
            .map(|(address, flags)| PexContact { address, flags })
            .collect();
        let added6 = added6_addresses
            .into_iter()
            .zip(added6_flags)
            .map(|(address, flags)| PexContact6 { address, flags })
            .collect();
        let message = Self {
            added,
            dropped,
            added6,
            dropped6,
        };
        message.validate(is_initial)?;
        Ok(message)
    }

    fn validate(&self, is_initial: bool) -> Result<(), Box<dyn Error>> {
        if !is_initial && self.added.len() + self.added6.len() > 50 {
            return Err("non-initial PEX message must not add more than 50 contacts".into());
        }
        if !is_initial && self.dropped.len() + self.dropped6.len() > 50 {
            return Err("non-initial PEX message must not drop more than 50 contacts".into());
        }

        let added = self
            .added
            .iter()
            .map(|contact| contact.address)
            .collect::<HashSet<_>>();
        if added.len() != self.added.len() {
            return Err("PEX added contacts must not contain duplicates".into());
        }
        let dropped = self.dropped.iter().copied().collect::<HashSet<_>>();
        if dropped.len() != self.dropped.len() {
            return Err("PEX dropped contacts must not contain duplicates".into());
        }
        if !added.is_disjoint(&dropped) {
            return Err("PEX contact must not be added and dropped in the same message".into());
        }

        let added6 = self
            .added6
            .iter()
            .map(|contact| contact.address)
            .collect::<HashSet<_>>();
        if added6.len() != self.added6.len() {
            return Err("PEX added6 contacts must not contain duplicates".into());
        }
        let dropped6 = self.dropped6.iter().copied().collect::<HashSet<_>>();
        if dropped6.len() != self.dropped6.len() {
            return Err("PEX dropped6 contacts must not contain duplicates".into());
        }
        if !added6.is_disjoint(&dropped6) {
            return Err("PEX contact must not be added and dropped in the same message".into());
        }
        Ok(())
    }
}

fn decode_optional_contacts6(
    fields: &mut BTreeMap<Vec<u8>, BencodeValue>,
    key: &[u8],
    field_name: &str,
) -> Result<Vec<SocketAddrV6>, Box<dyn Error>> {
    match fields.remove(key) {
        None => Ok(Vec::new()),
        Some(BencodeValue::String(encoded)) => decode_compact_ipv6(&encoded, field_name),
        Some(_) => Err(format!("{field_name} must be a byte string").into()),
    }
}

fn decode_optional_contacts(
    fields: &mut BTreeMap<Vec<u8>, BencodeValue>,
    key: &[u8],
    field_name: &str,
) -> Result<Vec<SocketAddrV4>, Box<dyn Error>> {
    match fields.remove(key) {
        None => Ok(Vec::new()),
        Some(BencodeValue::String(encoded)) => decode_compact_ipv4(&encoded, field_name),
        Some(_) => Err(format!("{field_name} must be a byte string").into()),
    }
}

fn decode_compact_ipv4(
    encoded: &[u8],
    field_name: &str,
) -> Result<Vec<SocketAddrV4>, Box<dyn Error>> {
    if !encoded.len().is_multiple_of(COMPACT_IPV4_CONTACT_LEN) {
        return Err(format!("{field_name} length must be a multiple of 6").into());
    }
    encoded
        .chunks_exact(COMPACT_IPV4_CONTACT_LEN)
        .map(|contact| {
            let port = u16::from_be_bytes([contact[4], contact[5]]);
            if port == 0 {
                return Err(format!("{field_name} contact port must be positive").into());
            }
            Ok(SocketAddrV4::new(
                Ipv4Addr::new(contact[0], contact[1], contact[2], contact[3]),
                port,
            ))
        })
        .collect()
}

fn encode_compact_ipv4(contacts: &[SocketAddrV4]) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut encoded = Vec::with_capacity(contacts.len() * COMPACT_IPV4_CONTACT_LEN);
    for contact in contacts {
        if contact.port() == 0 {
            return Err("PEX contact port must be positive".into());
        }
        encoded.extend_from_slice(&contact.ip().octets());
        encoded.extend_from_slice(&contact.port().to_be_bytes());
    }
    Ok(encoded)
}

fn decode_compact_ipv6(
    encoded: &[u8],
    field_name: &str,
) -> Result<Vec<SocketAddrV6>, Box<dyn Error>> {
    if !encoded.len().is_multiple_of(COMPACT_IPV6_CONTACT_LEN) {
        return Err(format!("{field_name} length must be a multiple of 18").into());
    }
    encoded
        .chunks_exact(COMPACT_IPV6_CONTACT_LEN)
        .map(|contact| {
            let port = u16::from_be_bytes([contact[16], contact[17]]);
            if port == 0 {
                return Err(format!("{field_name} contact port must be positive").into());
            }
            let address: [u8; 16] = contact[..16].try_into()?;
            Ok(SocketAddrV6::new(Ipv6Addr::from(address), port, 0, 0))
        })
        .collect()
}

fn encode_compact_ipv6(contacts: &[SocketAddrV6]) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut encoded = Vec::with_capacity(contacts.len() * COMPACT_IPV6_CONTACT_LEN);
    for contact in contacts {
        if contact.port() == 0 {
            return Err("PEX contact port must be positive".into());
        }
        encoded.extend_from_slice(&contact.ip().octets());
        encoded.extend_from_slice(&contact.port().to_be_bytes());
    }
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv6Addr, SocketAddrV6};

    #[test]
    fn pex_contacts_encode_and_decode_ipv4_ipv6_addresses_and_flags() {
        let pex = PexMessage {
            added: vec![
                PexContact {
                    address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6881),
                    flags: 0x12,
                },
                PexContact {
                    address: SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 2), 51413),
                    flags: 0,
                },
            ],
            dropped: vec![SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 3), 6889)],
            added6: vec![PexContact6 {
                address: SocketAddrV6::new("2001:db8::1".parse::<Ipv6Addr>().unwrap(), 6881, 0, 0),
                flags: 0x04,
            }],
            dropped6: vec![SocketAddrV6::new(
                "2001:db8::2".parse::<Ipv6Addr>().unwrap(),
                51413,
                0,
                0,
            )],
        };

        let encoded = pex.encode(7, true).unwrap();

        assert_eq!(PexMessage::decode(&encoded, 7, true).unwrap(), pex);
    }

    #[test]
    fn pex_contacts_reject_invalid_compact_or_flag_lengths() {
        let cases = [
            (
                b"d5:added5:abcde7:added.f1:\0e".as_slice(),
                "PEX added length must be a multiple of 6",
            ),
            (
                b"d5:added6:\x7f\0\0\x01\x1a\xe17:added.f2:\0\0e".as_slice(),
                "PEX added.f length must match the number of added contacts",
            ),
            (
                b"d7:dropped5:abcdee".as_slice(),
                "PEX dropped length must be a multiple of 6",
            ),
            (
                b"d6:added617:abcdefghijklmnopqe".as_slice(),
                "PEX added6 length must be a multiple of 18",
            ),
            (
                b"d6:added618:abcdefghijklmnop\x1a\xe18:added6.f2:\0\0e".as_slice(),
                "PEX added6.f length must match the number of added6 contacts",
            ),
            (
                b"d8:dropped617:abcdefghijklmnopqe".as_slice(),
                "PEX dropped6 length must be a multiple of 18",
            ),
        ];

        for (payload, expected_error) in cases {
            let message = PeerMessage::Extended {
                extension_id: 7,
                payload: payload.to_vec(),
            };
            assert_eq!(
                PexMessage::decode(&message, 7, false)
                    .unwrap_err()
                    .to_string(),
                expected_error
            );
        }
    }

    #[test]
    fn pex_message_rejects_duplicates_overlap_and_non_initial_overflow() {
        let ipv4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881);
        let duplicate = PexMessage {
            added: vec![
                PexContact {
                    address: ipv4,
                    flags: 0,
                },
                PexContact {
                    address: ipv4,
                    flags: 0x04,
                },
            ],
            dropped: Vec::new(),
            added6: Vec::new(),
            dropped6: Vec::new(),
        };
        assert_eq!(
            duplicate.encode(7, true).unwrap_err().to_string(),
            "PEX added contacts must not contain duplicates"
        );

        let overlap = PexMessage {
            added: vec![PexContact {
                address: ipv4,
                flags: 0,
            }],
            dropped: vec![ipv4],
            added6: Vec::new(),
            dropped6: Vec::new(),
        };
        assert_eq!(
            overlap.encode(7, true).unwrap_err().to_string(),
            "PEX contact must not be added and dropped in the same message"
        );

        let overflow = PexMessage {
            added: (1..=51)
                .map(|last_octet| PexContact {
                    address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, last_octet), 6881),
                    flags: 0,
                })
                .collect(),
            dropped: Vec::new(),
            added6: Vec::new(),
            dropped6: Vec::new(),
        };
        assert_eq!(
            overflow.encode(7, false).unwrap_err().to_string(),
            "non-initial PEX message must not add more than 50 contacts"
        );
        assert!(overflow.encode(7, true).is_ok());
    }

    #[test]
    fn pex_event_queue_elides_transient_connection_changes() {
        let address: SocketAddrV4 = "192.0.2.1:6881".parse().unwrap();
        let mut queue = PexEventQueue::default();

        queue.connected(address.into(), 0x10);
        queue.disconnected(address.into());
        assert_eq!(queue.prepare(true), None);

        queue.connected(address.into(), 0x10);
        let initial = queue.prepare(true).unwrap();
        assert_eq!(initial.message().added[0].address, address);
        queue.commit(initial);

        queue.disconnected(address.into());
        queue.connected(address.into(), 0x10);
        assert_eq!(queue.prepare(false), None);

        queue.disconnected(address.into());
        let dropped = queue.prepare(false).unwrap();
        assert_eq!(dropped.message().dropped, vec![address]);
        queue.commit(dropped);
        assert_eq!(queue.prepare(false), None);
    }

    #[test]
    fn pex_event_queue_keeps_prepared_updates_until_commit() {
        let address: SocketAddrV4 = "192.0.2.1:6881".parse().unwrap();
        let mut queue = PexEventQueue::default();
        queue.connected(address.into(), 0x10);

        let first_attempt = queue.prepare(false).unwrap();
        assert_eq!(first_attempt.message().added[0].address, address);

        let retry = queue.prepare(false).unwrap();
        assert_eq!(retry.message(), first_attempt.message());
        queue.commit(retry);

        assert_eq!(queue.prepare(false), None);
    }

    #[test]
    fn pex_event_queue_batches_non_initial_updates_by_fifty() {
        let mut queue = PexEventQueue::default();
        for last_octet in 1..=51 {
            queue.connected(
                SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, last_octet), 6881).into(),
                0,
            );
        }

        let first = queue.prepare(false).unwrap();
        assert_eq!(first.message().added.len(), 50);
        queue.commit(first);

        let second = queue.prepare(false).unwrap();
        assert_eq!(second.message().added.len(), 1);
        queue.commit(second);

        assert_eq!(queue.prepare(false), None);
    }
}
