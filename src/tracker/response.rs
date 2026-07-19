use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::net::Ipv4Addr;

use crate::bittorrent_value::BittorrentValue;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CompactPeerInfo {
    pub ip: Ipv4Addr,
    pub port: u16,
}

pub fn parse_compact_ipv4_peers(
    encoded: &[u8],
) -> Result<Vec<CompactPeerInfo>, Box<dyn std::error::Error>> {
    if encoded.len() % 6 != 0 {
        return Err("compact peer list length must be divisible by 6".into());
    }

    encoded
        .chunks_exact(6)
        .map(|peer| {
            let port = u16::from_be_bytes([peer[4], peer[5]]);
            if port == 0 {
                return Err("compact peer port must be positive".into());
            }
            Ok(CompactPeerInfo {
                ip: Ipv4Addr::new(peer[0], peer[1], peer[2], peer[3]),
                port,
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

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TrackerResponseSuccessInfo {
    pub interval: i64,
    pub peers: Vec<PeerInfo>,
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
                    let peers: Vec<PeerInfo> =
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
                    Ok(TrackerResponse::Success(TrackerResponseSuccessInfo {
                        interval,
                        peers,
                    }))
                }
            }
            _ => Err("Tracker response must be a dict".into()),
        }
    }
}

impl From<TrackerResponse> for BittorrentValue {
    fn from(tracker_response: TrackerResponse) -> Self {
        match tracker_response {
            TrackerResponse::Success(info) => BittorrentValue::Dict(BTreeMap::from([
                (
                    "interval".to_string(),
                    BittorrentValue::Integer(info.interval),
                ),
                (
                    "peers".to_string(),
                    BittorrentValue::List(info.peers.into_iter().map(Into::into).collect()),
                ),
            ])),
            TrackerResponse::Failed(info) => BittorrentValue::Dict(BTreeMap::from([(
                "failure reason".to_string(),
                BittorrentValue::String(info.fail_reason),
            )])),
        }
    }
}

#[cfg(test)]
mod tests {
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
        };
        let response = TrackerResponse::Success(success_info);

        let json = serde_json::to_string(&response).unwrap();
        let deserialized: TrackerResponse = serde_json::from_str(&json).unwrap();

        assert_eq!(response, deserialized);
    }
}
