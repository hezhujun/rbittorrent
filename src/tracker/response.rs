use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use crate::bittorrent_value::BittorrentValue;
use crate::compact::{COMPACT_IPV6_LEN, decode_ipv4_list, decode_ipv6};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CompactPeerInfo {
    pub ip: Ipv4Addr,
    pub port: u16,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CompactPeerInfo6 {
    pub ip: Ipv6Addr,
    pub port: u16,
}

pub fn parse_compact_ipv4_peers(
    encoded: &[u8],
) -> Result<Vec<CompactPeerInfo>, Box<dyn std::error::Error>> {
    if !encoded.len().is_multiple_of(6) {
        return Err("compact peer list length must be divisible by 6".into());
    }

    decode_ipv4_list(encoded)?
        .into_iter()
        .map(|peer| {
            Ok(CompactPeerInfo {
                ip: *peer.ip(),
                port: peer.port(),
            })
        })
        .collect()
}

pub fn parse_compact_ipv6_peers(
    encoded: &[u8],
) -> Result<Vec<CompactPeerInfo6>, Box<dyn std::error::Error>> {
    if !encoded.len().is_multiple_of(COMPACT_IPV6_LEN) {
        return Err("compact IPv6 peer list length must be divisible by 18".into());
    }

    encoded
        .chunks_exact(COMPACT_IPV6_LEN)
        .map(|contact| {
            let peer = decode_ipv6(contact)?;
            Ok(CompactPeerInfo6 {
                ip: *peer.ip(),
                port: peer.port(),
            })
        })
        .collect()
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct PeerInfo {
    pub peer_id: Option<[u8; 20]>,
    pub ip: String,
    pub port: u16,
}

impl TryFrom<BittorrentValue> for PeerInfo {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BittorrentValue) -> Result<Self, Self::Error> {
        match value {
            BittorrentValue::Dict(mut dict) => {
                let peer_id = match dict.remove("peer id").ok_or("peer id is missing")? {
                    BittorrentValue::String(peer_id) => peer_id.into_bytes(),
                    BittorrentValue::Bytes(peer_id) => peer_id,
                    _ => return Err("peer id must be a string or bytes".into()),
                };
                if peer_id.len() != 20 {
                    return Err("peer id must be 20 bytes long".into());
                }
                let peer_id: [u8; 20] = peer_id
                    .try_into()
                    .map_err(|_| "peer id must be 20 bytes long")?;
                let ip = match dict.remove("ip").ok_or("ip is missing")? {
                    BittorrentValue::String(ip) => ip,
                    BittorrentValue::Bytes(ip) => String::from_utf8(ip)?,
                    _ => return Err("ip must be a string or bytes".into()),
                };
                let port: u16 = match dict.remove("port").ok_or("port is missing")? {
                    BittorrentValue::Integer(port) => port.try_into()?,
                    _ => return Err("port must be an int".into()),
                };
                if port == 0 {
                    return Err("port must be positive".into());
                }

                Ok(PeerInfo {
                    peer_id: Some(peer_id),
                    ip,
                    port,
                })
            }
            _ => Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "peer must be a dict",
            ))),
        }
    }
}

impl From<PeerInfo> for BittorrentValue {
    fn from(peer_info: PeerInfo) -> Self {
        let mut dict = BTreeMap::from([
            ("ip".to_string(), BittorrentValue::String(peer_info.ip)),
            (
                "port".to_string(),
                BittorrentValue::Integer(peer_info.port as i64),
            ),
        ]);
        if let Some(peer_id) = peer_info.peer_id {
            dict.insert(
                "peer id".to_string(),
                BittorrentValue::Bytes(peer_id.to_vec()),
            );
        }
        BittorrentValue::Dict(dict)
    }
}

#[derive(Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TrackerResponseSuccessInfo {
    pub interval: i64,
    pub peers: Vec<PeerInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub complete: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub downloaded: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_ip: Option<IpAddr>,
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TrackerResponseFailInfo {
    pub fail_reason: String,
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "untagged")]
pub enum TrackerResponse {
    Success(TrackerResponseSuccessInfo),
    Failed(TrackerResponseFailInfo),
}

impl TryFrom<BittorrentValue> for TrackerResponse {
    type Error = Box<dyn std::error::Error>;

    fn try_from(value: BittorrentValue) -> Result<Self, Self::Error> {
        match value {
            BittorrentValue::Dict(mut dict) => {
                if dict.contains_key("failure reason") {
                    let fail_reason = match dict
                        .remove("failure reason")
                        .ok_or("failure reason is missing")?
                    {
                        BittorrentValue::String(fail_reason) => fail_reason,
                        BittorrentValue::Bytes(fail_reason) => String::from_utf8(fail_reason)?,
                        _ => return Err("failure reason must be a string or bytes".into()),
                    };
                    Ok(TrackerResponse::Failed(TrackerResponseFailInfo {
                        fail_reason,
                    }))
                } else {
                    let interval = match dict.remove("interval").ok_or("interval is missing")? {
                        BittorrentValue::Integer(interval) => interval,
                        _ => return Err("interval must be an int".into()),
                    };
                    if interval <= 0 {
                        return Err("interval must be positive".into());
                    }
                    let mut peers: Vec<PeerInfo> =
                        match dict.remove("peers").ok_or("peers is missing")? {
                            BittorrentValue::List(peers) => peers
                                .into_iter()
                                .map(|peer| peer.try_into())
                                .collect::<Result<Vec<_>, _>>()?,
                            BittorrentValue::Bytes(peers) => {
                                let peers = parse_compact_ipv4_peers(&peers)?;
                                tracing::info!(
                                    peers = peers.len(),
                                    "tracker returned compact IPv4 peer list"
                                );
                                peers
                                    .into_iter()
                                    .map(|peer| PeerInfo {
                                        peer_id: None,
                                        ip: peer.ip.to_string(),
                                        port: peer.port,
                                    })
                                    .collect()
                            }
                            _ => return Err("peers must be a list or compact byte string".into()),
                        };
                    if let Some(peers6) = dict.remove("peers6") {
                        let BittorrentValue::Bytes(peers6) = peers6 else {
                            return Err("peers6 must be a compact byte string".into());
                        };
                        let peers6 = parse_compact_ipv6_peers(&peers6)?;
                        tracing::info!(
                            peers = peers6.len(),
                            "tracker returned compact IPv6 peer list"
                        );
                        peers.extend(peers6.into_iter().map(|peer| PeerInfo {
                            peer_id: None,
                            ip: peer.ip.to_string(),
                            port: peer.port,
                        }));
                    }
                    let external_ip = dict
                        .remove("external ip")
                        .map(parse_external_ip)
                        .transpose()?;
                    let complete = take_optional_non_negative_count(&mut dict, "complete")?;
                    let incomplete = take_optional_non_negative_count(&mut dict, "incomplete")?;
                    let downloaded = take_optional_non_negative_count(&mut dict, "downloaded")?;
                    Ok(TrackerResponse::Success(TrackerResponseSuccessInfo {
                        interval,
                        peers,
                        complete,
                        incomplete,
                        downloaded,
                        external_ip,
                    }))
                }
            }
            _ => Err("Tracker response must be a dict".into()),
        }
    }
}

fn take_optional_non_negative_count(
    dict: &mut BTreeMap<String, BittorrentValue>,
    key: &str,
) -> Result<Option<u32>, Box<dyn std::error::Error>> {
    let Some(value) = dict.remove(key) else {
        return Ok(None);
    };
    let BittorrentValue::Integer(value) = value else {
        return Err(format!("{key} must be an int").into());
    };
    Ok(Some(value.try_into().map_err(|_| {
        format!("{key} must be a non-negative 32-bit integer")
    })?))
}

impl From<TrackerResponse> for BittorrentValue {
    fn from(tracker_response: TrackerResponse) -> Self {
        match tracker_response {
            TrackerResponse::Success(info) => {
                let mut dict = BTreeMap::from([
                    (
                        "interval".to_string(),
                        BittorrentValue::Integer(info.interval),
                    ),
                    (
                        "peers".to_string(),
                        BittorrentValue::List(info.peers.into_iter().map(Into::into).collect()),
                    ),
                ]);
                if let Some(external_ip) = info.external_ip {
                    let bytes = match external_ip {
                        IpAddr::V4(ip) => ip.octets().to_vec(),
                        IpAddr::V6(ip) => ip.octets().to_vec(),
                    };
                    dict.insert("external ip".to_owned(), BittorrentValue::Bytes(bytes));
                }
                if let Some(complete) = info.complete {
                    dict.insert(
                        "complete".to_owned(),
                        BittorrentValue::Integer(complete.into()),
                    );
                }
                if let Some(incomplete) = info.incomplete {
                    dict.insert(
                        "incomplete".to_owned(),
                        BittorrentValue::Integer(incomplete.into()),
                    );
                }
                if let Some(downloaded) = info.downloaded {
                    dict.insert(
                        "downloaded".to_owned(),
                        BittorrentValue::Integer(downloaded.into()),
                    );
                }
                BittorrentValue::Dict(dict)
            }
            TrackerResponse::Failed(info) => BittorrentValue::Dict(BTreeMap::from([(
                "failure reason".to_string(),
                BittorrentValue::String(info.fail_reason),
            )])),
        }
    }
}

fn parse_external_ip(value: BittorrentValue) -> Result<IpAddr, Box<dyn std::error::Error>> {
    let BittorrentValue::Bytes(bytes) = value else {
        return Err("external ip must be packed binary bytes".into());
    };
    match bytes.as_slice() {
        [a, b, c, d] => Ok(Ipv4Addr::new(*a, *b, *c, *d).into()),
        bytes if bytes.len() == 16 => {
            let octets: [u8; 16] = bytes
                .try_into()
                .map_err(|_| "external ip must contain 4 or 16 bytes")?;
            Ok(Ipv6Addr::from(octets).into())
        }
        _ => Err("external ip must contain 4 or 16 bytes".into()),
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;

    use super::*;

    fn create_test_peer_info() -> PeerInfo {
        PeerInfo {
            peer_id: Some([
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
            ]),
            ip: "192.0.2.1".to_string(),
            port: 6881,
        }
    }

    #[test]
    fn parses_compact_ipv4_peers_in_network_byte_order() {
        let encoded = [
            127, 0, 0, 1, 0x1a, 0xe1, // 6881
            192, 0, 2, 2, 0x01, 0xbb, // 443
        ];

        let peers = parse_compact_ipv4_peers(&encoded).unwrap();

        assert_eq!(
            peers,
            vec![
                CompactPeerInfo {
                    ip: Ipv4Addr::new(127, 0, 0, 1),
                    port: 6881,
                },
                CompactPeerInfo {
                    ip: Ipv4Addr::new(192, 0, 2, 2),
                    port: 443,
                },
            ]
        );
    }

    #[test]
    fn rejects_truncated_compact_peer_or_zero_port() {
        assert!(parse_compact_ipv4_peers(&[127, 0, 0, 1, 0x1a]).is_err());
        assert!(parse_compact_ipv4_peers(&[127, 0, 0, 1, 0, 0]).is_err());
    }

    #[test]
    fn parses_compact_ipv6_peers_in_network_byte_order() {
        let first = "2001:db8::1".parse::<Ipv6Addr>().unwrap();
        let second = Ipv6Addr::LOCALHOST;
        let encoded = [
            first.octets().as_slice(),
            6881_u16.to_be_bytes().as_slice(),
            second.octets().as_slice(),
            443_u16.to_be_bytes().as_slice(),
        ]
        .concat();

        assert_eq!(
            parse_compact_ipv6_peers(&encoded).unwrap(),
            vec![
                CompactPeerInfo6 {
                    ip: first,
                    port: 6881,
                },
                CompactPeerInfo6 {
                    ip: second,
                    port: 443,
                },
            ]
        );
    }

    #[test]
    fn rejects_truncated_compact_ipv6_peer_or_zero_port() {
        assert!(parse_compact_ipv6_peers(&[0; 17]).is_err());
        assert!(parse_compact_ipv6_peers(&[0; 18]).is_err());
    }

    #[test]
    fn tracker_response_accepts_compact_peer_byte_string_without_peer_id() {
        let value = BittorrentValue::Dict(BTreeMap::from([
            ("interval".to_string(), BittorrentValue::Integer(1800)),
            (
                "peers".to_string(),
                BittorrentValue::Bytes(vec![127, 0, 0, 1, 0x1a, 0xe1]),
            ),
        ]));

        let response = TrackerResponse::try_from(value).unwrap();

        let TrackerResponse::Success(success) = response else {
            panic!("expected successful tracker response");
        };
        assert_eq!(
            success.peers,
            vec![PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".to_string(),
                port: 6881,
            }]
        );
    }

    #[test]
    fn tracker_response_appends_compact_ipv6_peers_after_ipv4_peers() {
        let peer6 = "2001:db8::7".parse::<Ipv6Addr>().unwrap();
        let peers6 = [peer6.octets().as_slice(), 6882_u16.to_be_bytes().as_slice()].concat();
        let value = BittorrentValue::Dict(BTreeMap::from([
            ("interval".to_string(), BittorrentValue::Integer(1800)),
            (
                "peers".to_string(),
                BittorrentValue::Bytes(vec![127, 0, 0, 1, 0x1a, 0xe1]),
            ),
            ("peers6".to_string(), BittorrentValue::Bytes(peers6)),
        ]));

        let TrackerResponse::Success(success) = TrackerResponse::try_from(value).unwrap() else {
            panic!("expected successful tracker response");
        };

        assert_eq!(
            success.peers,
            vec![
                PeerInfo {
                    peer_id: None,
                    ip: "127.0.0.1".to_owned(),
                    port: 6881,
                },
                PeerInfo {
                    peer_id: None,
                    ip: peer6.to_string(),
                    port: 6882,
                },
            ]
        );
    }

    #[test]
    fn tracker_response_rejects_non_bytes_or_truncated_peers6() {
        for peers6 in [
            BittorrentValue::List(Vec::new()),
            BittorrentValue::Bytes(vec![0; 17]),
        ] {
            let value = BittorrentValue::Dict(BTreeMap::from([
                ("interval".to_string(), BittorrentValue::Integer(1800)),
                ("peers".to_string(), BittorrentValue::Bytes(Vec::new())),
                ("peers6".to_string(), peers6),
            ]));

            assert!(TrackerResponse::try_from(value).is_err());
        }
    }

    #[test]
    fn test_peer_info_to_bittorrent_value() {
        let peer_info = create_test_peer_info();
        let value: BittorrentValue = peer_info.into();

        match value {
            BittorrentValue::Dict(dict) => {
                assert!(dict.contains_key("peer id"));
                assert!(dict.contains_key("ip"));
                assert!(dict.contains_key("port"));
                assert_eq!(
                    dict.get("ip").unwrap(),
                    &BittorrentValue::String("192.0.2.1".to_string())
                );
                assert_eq!(dict.get("port").unwrap(), &BittorrentValue::Integer(6881));
            }
            _ => panic!("Expected Dict"),
        }
    }

    #[test]
    fn test_peer_info_from_bittorrent_value() {
        let original_peer = create_test_peer_info();
        let value: BittorrentValue = original_peer.clone().into();
        let peer_info: PeerInfo = value.try_into().unwrap();

        assert_eq!(peer_info.peer_id, original_peer.peer_id);
        assert_eq!(peer_info.ip, original_peer.ip);
        assert_eq!(peer_info.port, original_peer.port);
    }

    #[test]
    fn test_peer_info_missing_peer_id() {
        let mut dict = BTreeMap::new();
        dict.insert(
            "ip".to_string(),
            BittorrentValue::String("192.0.2.1".to_string()),
        );
        dict.insert("port".to_string(), BittorrentValue::Integer(6881));

        let result: Result<PeerInfo, _> = BittorrentValue::Dict(dict).try_into();
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("peer id is missing")
        );
    }

    #[test]
    fn test_peer_info_invalid_peer_id_length() {
        let mut dict = BTreeMap::new();
        dict.insert("peer id".to_string(), BittorrentValue::Bytes(vec![1, 2, 3]));
        dict.insert(
            "ip".to_string(),
            BittorrentValue::String("192.0.2.1".to_string()),
        );
        dict.insert("port".to_string(), BittorrentValue::Integer(6881));

        let result: Result<PeerInfo, _> = BittorrentValue::Dict(dict).try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_peer_info_missing_ip() {
        let mut dict = BTreeMap::new();
        dict.insert("peer id".to_string(), BittorrentValue::Bytes(vec![1; 20]));
        dict.insert("port".to_string(), BittorrentValue::Integer(6881));

        let result: Result<PeerInfo, _> = BittorrentValue::Dict(dict).try_into();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("ip is missing"));
    }

    #[test]
    fn test_peer_info_rejects_invalid_utf8_ip() {
        let value = BittorrentValue::Dict(BTreeMap::from([
            ("peer id".to_string(), BittorrentValue::Bytes(vec![1; 20])),
            ("ip".to_string(), BittorrentValue::Bytes(vec![0xff])),
            ("port".to_string(), BittorrentValue::Integer(6881)),
        ]));

        let result = PeerInfo::try_from(value);

        assert!(result.is_err());
    }

    #[test]
    fn test_peer_info_missing_port() {
        let mut dict = BTreeMap::new();
        dict.insert("peer id".to_string(), BittorrentValue::Bytes(vec![1; 20]));
        dict.insert(
            "ip".to_string(),
            BittorrentValue::String("192.0.2.1".to_string()),
        );

        let result: Result<PeerInfo, _> = BittorrentValue::Dict(dict).try_into();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("port is missing"));
    }

    #[test]
    fn test_peer_info_rejects_zero_port() {
        let value = BittorrentValue::Dict(BTreeMap::from([
            ("peer id".to_string(), BittorrentValue::Bytes(vec![1; 20])),
            (
                "ip".to_string(),
                BittorrentValue::String("192.0.2.1".to_string()),
            ),
            ("port".to_string(), BittorrentValue::Integer(0)),
        ]));

        let result = PeerInfo::try_from(value);

        assert!(result.is_err());
        assert_eq!(result.unwrap_err().to_string(), "port must be positive");
    }

    #[test]
    fn test_peer_info_preserves_raw_peer_id_bytes() {
        let raw_peer_id: [u8; 20] = [
            b'%', b'2', b'0', 0, 0xff, b'%', b'2', b'F', b'+', b'&', b'=', b'[', b']', b'{', b'}',
            b'|', b'\\', b'/', b'?', b'#',
        ];

        let peer_info = PeerInfo {
            peer_id: Some(raw_peer_id),
            ip: "192.0.2.1".to_string(),
            port: 6881,
        };

        let value: BittorrentValue = peer_info.clone().into();

        let BittorrentValue::Dict(dict) = &value else {
            panic!("Expected Dict");
        };
        assert_eq!(
            dict.get("peer id"),
            Some(&BittorrentValue::Bytes(raw_peer_id.to_vec()))
        );

        let decoded: PeerInfo = value.try_into().unwrap();

        assert_eq!(decoded.peer_id, Some(raw_peer_id));
    }

    #[test]
    fn test_tracker_response_success() {
        let peer1 = create_test_peer_info();
        let peer2 = PeerInfo {
            peer_id: Some([2; 20]),
            ip: "10.0.0.1".to_string(),
            port: 6882,
        };

        let success_info = TrackerResponseSuccessInfo {
            interval: 1800,
            peers: vec![peer1, peer2],
            external_ip: None,
            ..Default::default()
        };

        let response = TrackerResponse::Success(success_info);
        let value: BittorrentValue = response.into();

        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(
                    dict.get("interval").unwrap(),
                    &BittorrentValue::Integer(1800)
                );
                assert!(dict.contains_key("peers"));
            }
            _ => panic!("Expected Dict"),
        }
    }

    #[test]
    fn test_tracker_response_failed() {
        let fail_info = TrackerResponseFailInfo {
            fail_reason: "Invalid info_hash".to_string(),
        };

        let response = TrackerResponse::Failed(fail_info);
        let value: BittorrentValue = response.into();

        match value {
            BittorrentValue::Dict(dict) => {
                assert_eq!(
                    dict.get("failure reason").unwrap(),
                    &BittorrentValue::String("Invalid info_hash".to_string())
                );
            }
            _ => panic!("Expected Dict"),
        }
    }

    #[test]
    fn test_tracker_response_from_bittorrent_value_success() {
        let peer = create_test_peer_info();
        let peer_value: BittorrentValue = peer.into();

        let mut dict = BTreeMap::new();
        dict.insert("interval".to_string(), BittorrentValue::Integer(1800));
        dict.insert("peers".to_string(), BittorrentValue::List(vec![peer_value]));

        let response: TrackerResponse = BittorrentValue::Dict(dict).try_into().unwrap();

        match response {
            TrackerResponse::Success(info) => {
                assert_eq!(info.interval, 1800);
                assert_eq!(info.peers.len(), 1);
            }
            TrackerResponse::Failed(_) => panic!("Expected Success"),
        }
    }

    #[test]
    fn tracker_response_parses_swarm_counts_without_inventing_missing_values() {
        let response = TrackerResponse::try_from(BittorrentValue::Dict(BTreeMap::from([
            ("interval".to_owned(), BittorrentValue::Integer(1800)),
            ("peers".to_owned(), BittorrentValue::Bytes(Vec::new())),
            ("complete".to_owned(), BittorrentValue::Integer(12)),
            ("incomplete".to_owned(), BittorrentValue::Integer(34)),
            ("downloaded".to_owned(), BittorrentValue::Integer(56)),
        ])))
        .unwrap();

        let TrackerResponse::Success(success) = response else {
            panic!("expected successful tracker response");
        };
        assert_eq!(success.complete, Some(12));
        assert_eq!(success.incomplete, Some(34));
        assert_eq!(success.downloaded, Some(56));

        let without_counts = TrackerResponse::try_from(BittorrentValue::Dict(BTreeMap::from([
            ("interval".to_owned(), BittorrentValue::Integer(1800)),
            ("peers".to_owned(), BittorrentValue::Bytes(Vec::new())),
        ])))
        .unwrap();
        let TrackerResponse::Success(without_counts) = without_counts else {
            panic!("expected successful tracker response");
        };
        assert_eq!(without_counts.complete, None);
        assert_eq!(without_counts.incomplete, None);
        assert_eq!(without_counts.downloaded, None);
    }

    #[test]
    fn tracker_response_rejects_invalid_swarm_counts() {
        for (key, value) in [
            ("complete", BittorrentValue::Integer(-1)),
            ("incomplete", BittorrentValue::String("many".to_owned())),
            (
                "downloaded",
                BittorrentValue::Integer(i64::from(u32::MAX) + 1),
            ),
        ] {
            let result = TrackerResponse::try_from(BittorrentValue::Dict(BTreeMap::from([
                ("interval".to_owned(), BittorrentValue::Integer(1800)),
                ("peers".to_owned(), BittorrentValue::Bytes(Vec::new())),
                (key.to_owned(), value),
            ])));
            assert!(result.is_err(), "{key} should reject an invalid count");
        }
    }

    #[test]
    fn test_tracker_response_rejects_non_dict_peer_list_item() {
        let valid_peer: BittorrentValue = create_test_peer_info().into();
        let value = BittorrentValue::Dict(BTreeMap::from([
            ("interval".to_string(), BittorrentValue::Integer(1800)),
            (
                "peers".to_string(),
                BittorrentValue::List(vec![valid_peer, BittorrentValue::Integer(1)]),
            ),
        ]));

        let result = TrackerResponse::try_from(value);

        assert!(result.is_err());
        assert_eq!(result.unwrap_err().to_string(), "peer must be a dict");
    }

    #[test]
    fn test_tracker_response_from_bittorrent_value_failed() {
        let mut dict = BTreeMap::new();
        dict.insert(
            "failure reason".to_string(),
            BittorrentValue::String("Invalid request".to_string()),
        );

        let response: TrackerResponse = BittorrentValue::Dict(dict).try_into().unwrap();

        match response {
            TrackerResponse::Failed(info) => {
                assert_eq!(info.fail_reason, "Invalid request");
            }
            TrackerResponse::Success(_) => panic!("Expected Failed"),
        }
    }

    #[test]
    fn test_tracker_response_rejects_misspelled_failure_reason() {
        let value = BittorrentValue::Dict(BTreeMap::from([(
            "fail reason".to_string(),
            BittorrentValue::String("Invalid request".to_string()),
        )]));

        let result = TrackerResponse::try_from(value);
        assert!(result.is_err());
    }

    #[test]
    fn test_tracker_response_rejects_invalid_utf8_failure_reason() {
        let value = BittorrentValue::Dict(BTreeMap::from([(
            "failure reason".to_string(),
            BittorrentValue::Bytes(vec![0xff]),
        )]));

        let result = TrackerResponse::try_from(value);
        assert!(result.is_err());
    }

    #[test]
    fn test_tracker_response_missing_interval() {
        let peer = create_test_peer_info();
        let peer_value: BittorrentValue = peer.into();

        let mut dict = BTreeMap::new();
        dict.insert("peers".to_string(), BittorrentValue::List(vec![peer_value]));

        let result: Result<TrackerResponse, _> = BittorrentValue::Dict(dict).try_into();
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("interval is missing")
        );
    }

    #[test]
    fn test_tracker_response_rejects_non_positive_interval() {
        for interval in [0, -1] {
            let value = BittorrentValue::Dict(BTreeMap::from([
                ("interval".to_string(), BittorrentValue::Integer(interval)),
                ("peers".to_string(), BittorrentValue::List(Vec::new())),
            ]));

            let result = TrackerResponse::try_from(value);
            assert!(result.is_err());
            assert_eq!(result.unwrap_err().to_string(), "interval must be positive");
        }
    }

    #[test]
    fn test_tracker_response_missing_peers() {
        let mut dict = BTreeMap::new();
        dict.insert("interval".to_string(), BittorrentValue::Integer(1800));

        let result: Result<TrackerResponse, _> = BittorrentValue::Dict(dict).try_into();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("peers is missing"));
    }

    #[test]
    fn test_tracker_response_invalid_type() {
        let result: Result<TrackerResponse, _> =
            BittorrentValue::String("test".to_string()).try_into();
        assert!(result.is_err());
    }

    #[test]
    fn test_peer_info_serialization_deserialization() {
        let peer = create_test_peer_info();

        let json = serde_json::to_string(&peer).unwrap();
        let deserialized: PeerInfo = serde_json::from_str(&json).unwrap();

        assert_eq!(peer, deserialized);
    }

    #[test]
    fn test_tracker_response_serialization() {
        let peer = create_test_peer_info();
        let success_info = TrackerResponseSuccessInfo {
            interval: 1800,
            peers: vec![peer],
            external_ip: None,
            ..Default::default()
        };
        let response = TrackerResponse::Success(success_info);

        let json = serde_json::to_string(&response).unwrap();
        let deserialized: TrackerResponse = serde_json::from_str(&json).unwrap();

        assert_eq!(response, deserialized);
    }

    #[test]
    fn bep24_tracker_response_parses_packed_ipv4_and_ipv6_external_ip() {
        for (bytes, expected) in [
            (
                Ipv4Addr::new(203, 0, 113, 7).octets().to_vec(),
                "203.0.113.7".parse::<IpAddr>().unwrap(),
            ),
            (
                "2001:db8::7".parse::<Ipv6Addr>().unwrap().octets().to_vec(),
                "2001:db8::7".parse::<IpAddr>().unwrap(),
            ),
        ] {
            let value = BittorrentValue::Dict(BTreeMap::from([
                ("interval".to_owned(), BittorrentValue::Integer(1800)),
                ("peers".to_owned(), BittorrentValue::Bytes(Vec::new())),
                ("external ip".to_owned(), BittorrentValue::Bytes(bytes)),
            ]));
            let TrackerResponse::Success(success) = TrackerResponse::try_from(value).unwrap()
            else {
                panic!("expected successful tracker response");
            };
            assert_eq!(success.external_ip, Some(expected));

            let BittorrentValue::Dict(encoded) =
                BittorrentValue::from(TrackerResponse::Success(success))
            else {
                panic!("expected tracker response dictionary");
            };
            let expected_bytes = match expected {
                IpAddr::V4(ip) => ip.octets().to_vec(),
                IpAddr::V6(ip) => ip.octets().to_vec(),
            };
            assert_eq!(
                encoded.get("external ip"),
                Some(&BittorrentValue::Bytes(expected_bytes))
            );
        }
    }

    #[test]
    fn bep24_tracker_response_omits_missing_external_ip_and_rejects_invalid_values() {
        let without_external_ip = BittorrentValue::Dict(BTreeMap::from([
            ("interval".to_owned(), BittorrentValue::Integer(1800)),
            ("peers".to_owned(), BittorrentValue::Bytes(Vec::new())),
        ]));
        let TrackerResponse::Success(success) =
            TrackerResponse::try_from(without_external_ip).unwrap()
        else {
            panic!("expected successful tracker response");
        };
        assert_eq!(success.external_ip, None);

        for invalid in [
            BittorrentValue::String("203.0.113.7".to_owned()),
            BittorrentValue::Bytes(vec![0; 3]),
            BittorrentValue::Bytes(vec![0; 5]),
            BittorrentValue::Bytes(vec![0; 15]),
            BittorrentValue::Bytes(vec![0; 17]),
        ] {
            let value = BittorrentValue::Dict(BTreeMap::from([
                ("interval".to_owned(), BittorrentValue::Integer(1800)),
                ("peers".to_owned(), BittorrentValue::Bytes(Vec::new())),
                ("external ip".to_owned(), invalid),
            ]));
            assert!(TrackerResponse::try_from(value).is_err());
        }
    }
}
