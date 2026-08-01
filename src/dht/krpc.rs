use std::collections::BTreeMap;
use std::error::Error;
use std::io;
use std::net::SocketAddrV4;

use crate::bencode::BencodeValue;

use super::compact::{CompactNode, decode_nodes, decode_peer, encode_nodes, encode_peer};
use super::routing::RoutingTable;

pub type NodeId = [u8; 20];
pub const CLIENT_VERSION: &[u8; 4] = b"RB01";

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(i64)]
pub enum KrpcErrorCode {
    Generic = 201,
    Server = 202,
    Protocol = 203,
    MethodUnknown = 204,
}

impl TryFrom<i64> for KrpcErrorCode {
    type Error = io::Error;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        match value {
            201 => Ok(Self::Generic),
            202 => Ok(Self::Server),
            203 => Ok(Self::Protocol),
            204 => Ok(Self::MethodUnknown),
            _ => Err(invalid_data("unsupported KRPC error code")),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum KrpcMessage {
    Error {
        transaction_id: Vec<u8>,
        code: KrpcErrorCode,
        message: String,
    },
    PingQuery {
        transaction_id: Vec<u8>,
        node_id: NodeId,
    },
    PingResponse {
        transaction_id: Vec<u8>,
        node_id: NodeId,
    },
    FindNodeQuery {
        transaction_id: Vec<u8>,
        node_id: NodeId,
        target: NodeId,
    },
    FindNodeResponse {
        transaction_id: Vec<u8>,
        node_id: NodeId,
        nodes: Vec<CompactNode>,
    },
    GetPeersQuery {
        transaction_id: Vec<u8>,
        node_id: NodeId,
        info_hash: NodeId,
    },
    GetPeersResponseNodes {
        transaction_id: Vec<u8>,
        node_id: NodeId,
        token: Vec<u8>,
        nodes: Vec<CompactNode>,
    },
    GetPeersResponseValues {
        transaction_id: Vec<u8>,
        node_id: NodeId,
        token: Vec<u8>,
        values: Vec<SocketAddrV4>,
    },
    AnnouncePeerQuery {
        transaction_id: Vec<u8>,
        node_id: NodeId,
        info_hash: NodeId,
        port: u16,
        implied_port: bool,
        token: Vec<u8>,
    },
}

impl KrpcMessage {
    pub fn transaction_id(&self) -> &[u8] {
        match self {
            Self::Error { transaction_id, .. }
            | Self::PingQuery { transaction_id, .. }
            | Self::PingResponse { transaction_id, .. }
            | Self::FindNodeQuery { transaction_id, .. }
            | Self::FindNodeResponse { transaction_id, .. }
            | Self::GetPeersQuery { transaction_id, .. }
            | Self::GetPeersResponseNodes { transaction_id, .. }
            | Self::GetPeersResponseValues { transaction_id, .. }
            | Self::AnnouncePeerQuery { transaction_id, .. } => transaction_id,
        }
    }

    pub fn set_transaction_id(&mut self, value: Vec<u8>) {
        match self {
            Self::Error { transaction_id, .. }
            | Self::PingQuery { transaction_id, .. }
            | Self::PingResponse { transaction_id, .. }
            | Self::FindNodeQuery { transaction_id, .. }
            | Self::FindNodeResponse { transaction_id, .. }
            | Self::GetPeersQuery { transaction_id, .. }
            | Self::GetPeersResponseNodes { transaction_id, .. }
            | Self::GetPeersResponseValues { transaction_id, .. }
            | Self::AnnouncePeerQuery { transaction_id, .. } => *transaction_id = value,
        }
    }

    pub fn announce_peer_response(transaction_id: Vec<u8>, node_id: NodeId) -> Self {
        Self::PingResponse {
            transaction_id,
            node_id,
        }
    }

    pub fn announced_peer_address(&self, source: SocketAddrV4) -> Option<SocketAddrV4> {
        let Self::AnnouncePeerQuery {
            port, implied_port, ..
        } = self
        else {
            return None;
        };
        Some(SocketAddrV4::new(
            *source.ip(),
            if *implied_port { source.port() } else { *port },
        ))
    }

    pub fn find_node_response(
        transaction_id: Vec<u8>,
        node_id: NodeId,
        target: NodeId,
        routing_table: &RoutingTable,
        now_seconds: u64,
    ) -> Self {
        let nodes = routing_table
            .closest_good_nodes(target, now_seconds)
            .into_iter()
            .map(|node| CompactNode {
                id: node.id,
                address: node.address,
            })
            .collect();
        Self::FindNodeResponse {
            transaction_id,
            node_id,
            nodes,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, Box<dyn Error>> {
        if let Self::Error {
            transaction_id,
            code,
            message,
        } = self
        {
            return Ok(BencodeValue::Dict(BTreeMap::from([
                (
                    b"e".to_vec(),
                    BencodeValue::List(vec![
                        BencodeValue::Integer(*code as i64),
                        BencodeValue::String(message.as_bytes().to_vec()),
                    ]),
                ),
                (b"t".to_vec(), BencodeValue::String(transaction_id.clone())),
                (b"v".to_vec(), BencodeValue::String(CLIENT_VERSION.to_vec())),
                (b"y".to_vec(), BencodeValue::String(b"e".to_vec())),
            ]))
            .encode());
        }
        let (transaction_id, message_type, body_key, body) = match self {
            Self::Error { .. } => unreachable!("error messages return before query encoding"),
            Self::PingQuery {
                transaction_id,
                node_id,
            } => (
                transaction_id,
                b"q".as_slice(),
                b"a".as_slice(),
                BTreeMap::from([(b"id".to_vec(), BencodeValue::String(node_id.to_vec()))]),
            ),
            Self::PingResponse {
                transaction_id,
                node_id,
            } => (
                transaction_id,
                b"r".as_slice(),
                b"r".as_slice(),
                BTreeMap::from([(b"id".to_vec(), BencodeValue::String(node_id.to_vec()))]),
            ),
            Self::FindNodeQuery {
                transaction_id,
                node_id,
                target,
            } => (
                transaction_id,
                b"q".as_slice(),
                b"a".as_slice(),
                BTreeMap::from([
                    (b"id".to_vec(), BencodeValue::String(node_id.to_vec())),
                    (b"target".to_vec(), BencodeValue::String(target.to_vec())),
                ]),
            ),
            Self::FindNodeResponse {
                transaction_id,
                node_id,
                nodes,
            } => (
                transaction_id,
                b"r".as_slice(),
                b"r".as_slice(),
                BTreeMap::from([
                    (b"id".to_vec(), BencodeValue::String(node_id.to_vec())),
                    (
                        b"nodes".to_vec(),
                        BencodeValue::String(encode_nodes(nodes)?),
                    ),
                ]),
            ),
            Self::GetPeersQuery {
                transaction_id,
                node_id,
                info_hash,
            } => (
                transaction_id,
                b"q".as_slice(),
                b"a".as_slice(),
                BTreeMap::from([
                    (b"id".to_vec(), BencodeValue::String(node_id.to_vec())),
                    (
                        b"info_hash".to_vec(),
                        BencodeValue::String(info_hash.to_vec()),
                    ),
                ]),
            ),
            Self::GetPeersResponseNodes {
                transaction_id,
                node_id,
                token,
                nodes,
            } => (
                transaction_id,
                b"r".as_slice(),
                b"r".as_slice(),
                BTreeMap::from([
                    (b"id".to_vec(), BencodeValue::String(node_id.to_vec())),
                    (
                        b"nodes".to_vec(),
                        BencodeValue::String(encode_nodes(nodes)?),
                    ),
                    (b"token".to_vec(), BencodeValue::String(token.clone())),
                ]),
            ),
            Self::GetPeersResponseValues {
                transaction_id,
                node_id,
                token,
                values,
            } => (
                transaction_id,
                b"r".as_slice(),
                b"r".as_slice(),
                BTreeMap::from([
                    (b"id".to_vec(), BencodeValue::String(node_id.to_vec())),
                    (b"token".to_vec(), BencodeValue::String(token.clone())),
                    (
                        b"values".to_vec(),
                        BencodeValue::List(
                            values
                                .iter()
                                .map(|address| {
                                    encode_peer(*address)
                                        .map(|encoded| BencodeValue::String(encoded.to_vec()))
                                })
                                .collect::<Result<Vec<_>, _>>()?,
                        ),
                    ),
                ]),
            ),
            Self::AnnouncePeerQuery {
                transaction_id,
                node_id,
                info_hash,
                port,
                implied_port,
                token,
            } => (
                transaction_id,
                b"q".as_slice(),
                b"a".as_slice(),
                BTreeMap::from([
                    (b"id".to_vec(), BencodeValue::String(node_id.to_vec())),
                    (
                        b"implied_port".to_vec(),
                        BencodeValue::Integer(i64::from(*implied_port)),
                    ),
                    (
                        b"info_hash".to_vec(),
                        BencodeValue::String(info_hash.to_vec()),
                    ),
                    (b"port".to_vec(), BencodeValue::Integer(i64::from(*port))),
                    (b"token".to_vec(), BencodeValue::String(token.clone())),
                ]),
            ),
        };

        let mut message = BTreeMap::from([
            (body_key.to_vec(), BencodeValue::Dict(body)),
            (b"t".to_vec(), BencodeValue::String(transaction_id.clone())),
            (b"v".to_vec(), BencodeValue::String(CLIENT_VERSION.to_vec())),
            (b"y".to_vec(), BencodeValue::String(message_type.to_vec())),
        ]);
        match self {
            Self::PingQuery { .. } => {
                message.insert(b"q".to_vec(), BencodeValue::String(b"ping".to_vec()));
            }
            Self::FindNodeQuery { .. } => {
                message.insert(b"q".to_vec(), BencodeValue::String(b"find_node".to_vec()));
            }
            Self::GetPeersQuery { .. } => {
                message.insert(b"q".to_vec(), BencodeValue::String(b"get_peers".to_vec()));
            }
            Self::AnnouncePeerQuery { .. } => {
                message.insert(
                    b"q".to_vec(),
                    BencodeValue::String(b"announce_peer".to_vec()),
                );
            }
            _ => {}
        }
        Ok(BencodeValue::Dict(message).encode())
    }

    pub fn decode(encoded: &[u8]) -> Result<Self, Box<dyn Error>> {
        let value = BencodeValue::decode(encoded)?;
        let message = expect_dict(&value, "KRPC message")?;
        let transaction_id =
            expect_bytes(required(message, b"t", "transaction id")?, "transaction id")?.to_vec();
        let message_type = expect_bytes(required(message, b"y", "message type")?, "message type")?;

        match message_type {
            b"q" => {
                let query_name =
                    expect_bytes(required(message, b"q", "query name")?, "query name")?;
                let arguments = expect_dict(
                    required(message, b"a", "query arguments")?,
                    "query arguments",
                )?;
                let node_id = decode_node_id(required(arguments, b"id", "query node id")?)?;
                match query_name {
                    b"ping" => Ok(Self::PingQuery {
                        transaction_id,
                        node_id,
                    }),
                    b"find_node" => {
                        let target =
                            decode_node_id(required(arguments, b"target", "find_node target")?)?;
                        Ok(Self::FindNodeQuery {
                            transaction_id,
                            node_id,
                            target,
                        })
                    }
                    b"get_peers" => {
                        let info_hash = decode_node_id(required(
                            arguments,
                            b"info_hash",
                            "get_peers info_hash",
                        )?)?;
                        Ok(Self::GetPeersQuery {
                            transaction_id,
                            node_id,
                            info_hash,
                        })
                    }
                    b"announce_peer" => {
                        let info_hash = decode_node_id(required(
                            arguments,
                            b"info_hash",
                            "announce_peer info_hash",
                        )?)?;
                        let port =
                            decode_port(required(arguments, b"port", "announce_peer port")?)?;
                        let implied_port = match arguments.get(b"implied_port".as_slice()) {
                            Some(value) => match expect_integer(value, "implied_port")? {
                                0 => false,
                                1 => true,
                                _ => {
                                    return Err(invalid_data("implied_port must be 0 or 1").into());
                                }
                            },
                            None => false,
                        };
                        let token = expect_bytes(
                            required(arguments, b"token", "announce_peer token")?,
                            "announce_peer token",
                        )?
                        .to_vec();
                        Ok(Self::AnnouncePeerQuery {
                            transaction_id,
                            node_id,
                            info_hash,
                            port,
                            implied_port,
                            token,
                        })
                    }
                    _ => Err(invalid_data("unsupported KRPC query").into()),
                }
            }
            b"r" => {
                let response = expect_dict(
                    required(message, b"r", "response values")?,
                    "response values",
                )?;
                let node_id = decode_node_id(required(response, b"id", "response node id")?)?;
                if let Some(token) = response.get(b"token".as_slice()) {
                    let token = expect_bytes(token, "get_peers token")?.to_vec();
                    if let Some(values) = response.get(b"values".as_slice()) {
                        let values = expect_list(values, "get_peers values")?
                            .iter()
                            .map(|value| decode_peer(expect_bytes(value, "compact peer")?))
                            .collect::<Result<Vec<_>, _>>()?;
                        Ok(Self::GetPeersResponseValues {
                            transaction_id,
                            node_id,
                            token,
                            values,
                        })
                    } else {
                        let nodes = decode_nodes(expect_bytes(
                            required(response, b"nodes", "get_peers nodes")?,
                            "get_peers nodes",
                        )?)?;
                        Ok(Self::GetPeersResponseNodes {
                            transaction_id,
                            node_id,
                            token,
                            nodes,
                        })
                    }
                } else if let Some(nodes) = response.get(b"nodes".as_slice()) {
                    let nodes = decode_nodes(expect_bytes(nodes, "find_node nodes")?)?;
                    Ok(Self::FindNodeResponse {
                        transaction_id,
                        node_id,
                        nodes,
                    })
                } else {
                    Ok(Self::PingResponse {
                        transaction_id,
                        node_id,
                    })
                }
            }
            b"e" => {
                let error = expect_list(required(message, b"e", "error values")?, "error values")?;
                if error.len() != 2 {
                    return Err(invalid_data("KRPC error must contain code and message").into());
                }
                let code = KrpcErrorCode::try_from(expect_integer(&error[0], "error code")?)?;
                let message = std::str::from_utf8(expect_bytes(&error[1], "error message")?)
                    .map_err(|_| invalid_data("error message must be UTF-8"))?
                    .to_owned();
                Ok(Self::Error {
                    transaction_id,
                    code,
                    message,
                })
            }
            _ => Err(invalid_data("unsupported KRPC message type").into()),
        }
    }
}

fn required<'a>(
    values: &'a BTreeMap<Vec<u8>, BencodeValue>,
    key: &[u8],
    field: &str,
) -> Result<&'a BencodeValue, Box<dyn Error>> {
    values
        .get(key)
        .ok_or_else(|| invalid_data(format!("missing {field}")).into())
}

fn expect_dict<'a>(
    value: &'a BencodeValue,
    field: &str,
) -> Result<&'a BTreeMap<Vec<u8>, BencodeValue>, Box<dyn Error>> {
    match value {
        BencodeValue::Dict(value) => Ok(value),
        _ => Err(invalid_data(format!("{field} must be a dictionary")).into()),
    }
}

fn expect_bytes<'a>(value: &'a BencodeValue, field: &str) -> Result<&'a [u8], Box<dyn Error>> {
    match value {
        BencodeValue::String(value) => Ok(value),
        _ => Err(invalid_data(format!("{field} must be a byte string")).into()),
    }
}

fn expect_list<'a>(
    value: &'a BencodeValue,
    field: &str,
) -> Result<&'a [BencodeValue], Box<dyn Error>> {
    match value {
        BencodeValue::List(value) => Ok(value),
        _ => Err(invalid_data(format!("{field} must be a list")).into()),
    }
}

fn expect_integer(value: &BencodeValue, field: &str) -> Result<i64, Box<dyn Error>> {
    match value {
        BencodeValue::Integer(value) => Ok(*value),
        _ => Err(invalid_data(format!("{field} must be an integer")).into()),
    }
}

fn decode_port(value: &BencodeValue) -> Result<u16, Box<dyn Error>> {
    let port = expect_integer(value, "announce_peer port")?;
    u16::try_from(port)
        .ok()
        .filter(|port| *port > 0)
        .ok_or_else(|| invalid_data("announce_peer port must be between 1 and 65535").into())
}

fn decode_node_id(value: &BencodeValue) -> Result<NodeId, Box<dyn Error>> {
    let bytes = expect_bytes(value, "node id")?;
    bytes
        .try_into()
        .map_err(|_| invalid_data("node id must contain exactly 20 bytes").into())
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddrV4};

    use crate::dht::routing::DhtNode;

    use super::*;

    const QUERY_NODE_ID: NodeId = *b"abcdefghij0123456789";
    const RESPONSE_NODE_ID: NodeId = *b"mnopqrstuvwxyz123456";

    #[test]
    fn ping_query_extends_bep5_example_with_version_and_round_trips_binary_transaction_id() {
        let query = KrpcMessage::PingQuery {
            transaction_id: vec![0, 0xff],
            node_id: QUERY_NODE_ID,
        };
        let encoded = query.encode().unwrap();

        assert_eq!(
            encoded,
            b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:\0\xff1:v4:RB011:y1:qe"
        );
        assert_eq!(KrpcMessage::decode(&encoded).unwrap(), query);
    }

    #[test]
    fn decoder_accepts_missing_or_unknown_binary_client_version() {
        let expected = KrpcMessage::PingQuery {
            transaction_id: b"aa".to_vec(),
            node_id: QUERY_NODE_ID,
        };
        let without_version = b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:qe";
        let unknown_binary_version =
            b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:v2:\0\xff1:y1:qe";

        assert_eq!(KrpcMessage::decode(without_version).unwrap(), expected);
        assert_eq!(
            KrpcMessage::decode(unknown_binary_version).unwrap(),
            expected
        );
    }

    #[test]
    fn ping_response_extends_bep5_example_with_version_and_echoes_transaction_id() {
        let response = KrpcMessage::PingResponse {
            transaction_id: b"aa".to_vec(),
            node_id: RESPONSE_NODE_ID,
        };

        assert_eq!(
            response.encode().unwrap(),
            b"d1:rd2:id20:mnopqrstuvwxyz123456e1:t2:aa1:v4:RB011:y1:re"
        );
        assert_eq!(
            KrpcMessage::decode(b"d1:rd2:id20:mnopqrstuvwxyz123456e1:t2:aa1:y1:re").unwrap(),
            response
        );
    }

    #[test]
    fn ping_rejects_node_id_with_wrong_length() {
        let error = KrpcMessage::decode(b"d1:ad2:id19:abcdefghij012345678e1:q4:ping1:t2:aa1:y1:qe")
            .unwrap_err();

        assert_eq!(error.to_string(), "node id must contain exactly 20 bytes");
    }

    #[test]
    fn ping_rejects_missing_or_wrong_typed_envelope_fields() {
        for encoded in [
            b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:y1:qe".as_slice(),
            b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:ti1e1:y1:qe".as_slice(),
            b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:xe".as_slice(),
            b"d1:q4:ping1:t2:aa1:y1:qe".as_slice(),
            b"d1:t2:aa1:y1:re".as_slice(),
        ] {
            assert!(KrpcMessage::decode(encoded).is_err(), "{encoded:?}");
        }
    }

    #[test]
    fn ping_rejects_unknown_query_and_non_dictionary_top_level() {
        assert!(
            KrpcMessage::decode(b"d1:ad2:id20:abcdefghij0123456789e1:q9:find_node1:t2:aa1:y1:qe")
                .is_err()
        );
        assert!(KrpcMessage::decode(b"4:ping").is_err());
    }

    #[test]
    fn find_node_query_contains_binary_target_and_round_trips() {
        let query = KrpcMessage::FindNodeQuery {
            transaction_id: vec![0, 0xff],
            node_id: QUERY_NODE_ID,
            target: [0x80; 20],
        };
        let encoded = query.encode().unwrap();

        assert_eq!(
            encoded,
            b"d1:ad2:id20:abcdefghij01234567896:target20:\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80e1:q9:find_node1:t2:\0\xff1:v4:RB011:y1:qe"
        );
        assert_eq!(KrpcMessage::decode(&encoded).unwrap(), query);
    }

    #[test]
    fn find_node_response_round_trips_compact_nodes() {
        let response = KrpcMessage::FindNodeResponse {
            transaction_id: b"aa".to_vec(),
            node_id: RESPONSE_NODE_ID,
            nodes: vec![CompactNode {
                id: QUERY_NODE_ID,
                address: SocketAddrV4::new(Ipv4Addr::new(10, 20, 30, 40), 6881),
            }],
        };
        let encoded = response.encode().unwrap();

        assert_eq!(KrpcMessage::decode(&encoded).unwrap(), response);
        assert!(encoded.windows(26).any(|bytes| {
            bytes[..20] == QUERY_NODE_ID && bytes[20..] == [10, 20, 30, 40, 0x1a, 0xe1]
        }));
    }

    #[test]
    fn find_node_response_uses_closest_good_routing_nodes() {
        let mut table = RoutingTable::new([0xff; 20]);
        for distance in [3, 1, 2] {
            let mut id = [0; 20];
            id[19] = distance;
            let mut node = DhtNode::new(
                id,
                SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6000 + u16::from(distance)),
            );
            node.record_response(100);
            table.insert(node, 100);
        }
        table.insert(
            DhtNode::new([4; 20], SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6004)),
            100,
        );

        let response =
            KrpcMessage::find_node_response(b"aa".to_vec(), QUERY_NODE_ID, [0; 20], &table, 100);

        let KrpcMessage::FindNodeResponse { nodes, .. } = response else {
            panic!("expected find_node response");
        };
        assert_eq!(
            nodes.iter().map(|node| node.id[19]).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn find_node_rejects_wrong_target_and_compact_node_lengths() {
        let wrong_target =
            b"d1:ad2:id20:abcdefghij01234567896:target19:abcdefghij012345678e1:q9:find_node1:t2:aa1:y1:qe";
        let truncated_nodes = b"d1:rd2:id20:mnopqrstuvwxyz1234565:nodes1:xe1:t2:aa1:y1:re";

        assert_eq!(
            KrpcMessage::decode(wrong_target).unwrap_err().to_string(),
            "node id must contain exactly 20 bytes"
        );
        assert_eq!(
            KrpcMessage::decode(truncated_nodes)
                .unwrap_err()
                .to_string(),
            "compact node list length must be a multiple of 26"
        );
    }

    #[test]
    fn get_peers_query_round_trips_binary_info_hash() {
        let query = KrpcMessage::GetPeersQuery {
            transaction_id: b"aa".to_vec(),
            node_id: QUERY_NODE_ID,
            info_hash: [0xff; 20],
        };

        assert_eq!(
            KrpcMessage::decode(&query.encode().unwrap()).unwrap(),
            query
        );
    }

    #[test]
    fn get_peers_response_round_trips_nodes_or_peer_values() {
        let nodes_response = KrpcMessage::GetPeersResponseNodes {
            transaction_id: b"aa".to_vec(),
            node_id: RESPONSE_NODE_ID,
            token: vec![0, 0xff],
            nodes: vec![CompactNode {
                id: QUERY_NODE_ID,
                address: SocketAddrV4::new(Ipv4Addr::new(10, 20, 30, 40), 6881),
            }],
        };
        let values_response = KrpcMessage::GetPeersResponseValues {
            transaction_id: b"bb".to_vec(),
            node_id: RESPONSE_NODE_ID,
            token: vec![1, 0xfe],
            values: vec![
                SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 51413),
                SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 2), 6881),
            ],
        };

        assert_eq!(
            KrpcMessage::decode(&nodes_response.encode().unwrap()).unwrap(),
            nodes_response
        );
        assert_eq!(
            KrpcMessage::decode(&values_response.encode().unwrap()).unwrap(),
            values_response
        );
    }

    #[test]
    fn get_peers_rejects_invalid_hash_and_response_payloads() {
        let short_hash =
            b"d1:ad2:id20:abcdefghij01234567899:info_hash1:xe1:q9:get_peers1:t2:aa1:y1:qe";
        let missing_result = b"d1:rd2:id20:mnopqrstuvwxyz1234565:token2:aae1:t2:aa1:y1:re";
        let truncated_peer =
            b"d1:rd2:id20:mnopqrstuvwxyz1234565:token2:aa6:valuesl5:abcdeee1:t2:aa1:y1:re";

        assert_eq!(
            KrpcMessage::decode(short_hash).unwrap_err().to_string(),
            "node id must contain exactly 20 bytes"
        );
        assert_eq!(
            KrpcMessage::decode(missing_result).unwrap_err().to_string(),
            "missing get_peers nodes"
        );
        assert_eq!(
            KrpcMessage::decode(truncated_peer).unwrap_err().to_string(),
            "compact IPv4 contact must contain exactly 6 bytes"
        );
    }

    #[test]
    fn announce_peer_query_extends_bep5_example_with_version_and_round_trips() {
        let query = KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"aa".to_vec(),
            node_id: QUERY_NODE_ID,
            info_hash: RESPONSE_NODE_ID,
            port: 6881,
            implied_port: true,
            token: b"aoeusnth".to_vec(),
        };
        let encoded = query.encode().unwrap();

        assert_eq!(
            encoded,
            b"d1:ad2:id20:abcdefghij012345678912:implied_porti1e9:info_hash20:mnopqrstuvwxyz1234564:porti6881e5:token8:aoeusnthe1:q13:announce_peer1:t2:aa1:v4:RB011:y1:qe"
        );
        assert_eq!(KrpcMessage::decode(&encoded).unwrap(), query);
    }

    #[test]
    fn announce_peer_uses_source_port_only_when_implied_port_is_set() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50000);
        let mut query = KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"aa".to_vec(),
            node_id: QUERY_NODE_ID,
            info_hash: RESPONSE_NODE_ID,
            port: 6881,
            implied_port: false,
            token: b"token".to_vec(),
        };

        assert_eq!(
            query.announced_peer_address(source).unwrap(),
            SocketAddrV4::new(*source.ip(), 6881)
        );
        let KrpcMessage::AnnouncePeerQuery { implied_port, .. } = &mut query else {
            unreachable!();
        };
        *implied_port = true;
        assert_eq!(query.announced_peer_address(source).unwrap(), source);
    }

    #[test]
    fn announce_peer_defaults_implied_port_to_false_and_rejects_invalid_numbers() {
        let without_implied_port =
            b"d1:ad2:id20:abcdefghij01234567899:info_hash20:mnopqrstuvwxyz1234564:porti6881e5:token5:tokene1:q13:announce_peer1:t2:aa1:y1:qe";
        let decoded = KrpcMessage::decode(without_implied_port).unwrap();
        assert_eq!(
            decoded.announced_peer_address(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50000)),
            Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881))
        );

        for encoded in [
            b"d1:ad2:id20:abcdefghij012345678912:implied_porti2e9:info_hash20:mnopqrstuvwxyz1234564:porti6881e5:token5:tokene1:q13:announce_peer1:t2:aa1:y1:qe".as_slice(),
            b"d1:ad2:id20:abcdefghij01234567899:info_hash20:mnopqrstuvwxyz1234564:porti0e5:token5:tokene1:q13:announce_peer1:t2:aa1:y1:qe".as_slice(),
            b"d1:ad2:id20:abcdefghij01234567899:info_hash20:mnopqrstuvwxyz1234564:porti65536e5:token5:tokene1:q13:announce_peer1:t2:aa1:y1:qe".as_slice(),
        ] {
            assert!(KrpcMessage::decode(encoded).is_err(), "{encoded:?}");
        }
    }

    #[test]
    fn announce_peer_success_uses_shared_id_only_response_shape() {
        let response = KrpcMessage::announce_peer_response(b"aa".to_vec(), RESPONSE_NODE_ID);

        assert_eq!(
            response.encode().unwrap(),
            b"d1:rd2:id20:mnopqrstuvwxyz123456e1:t2:aa1:v4:RB011:y1:re"
        );
    }

    #[test]
    fn generic_error_extends_bep5_example_with_version() {
        let error = KrpcMessage::Error {
            transaction_id: b"aa".to_vec(),
            code: KrpcErrorCode::Generic,
            message: "A Generic Error Ocurred".to_owned(),
        };
        let encoded = error.encode().unwrap();

        assert_eq!(
            encoded,
            b"d1:eli201e23:A Generic Error Ocurrede1:t2:aa1:v4:RB011:y1:ee"
        );
        assert_eq!(KrpcMessage::decode(&encoded).unwrap(), error);
    }

    #[test]
    fn all_defined_krpc_error_codes_round_trip() {
        for code in [
            KrpcErrorCode::Generic,
            KrpcErrorCode::Server,
            KrpcErrorCode::Protocol,
            KrpcErrorCode::MethodUnknown,
        ] {
            let error = KrpcMessage::Error {
                transaction_id: vec![0, 0xff],
                code,
                message: format!("{code:?}"),
            };
            assert_eq!(
                KrpcMessage::decode(&error.encode().unwrap()).unwrap(),
                error
            );
        }
    }

    #[test]
    fn krpc_error_rejects_unknown_code_and_wrong_list_shape() {
        for encoded in [
            b"d1:eli999e7:unknowne1:t2:aa1:y1:ee".as_slice(),
            b"d1:eli201ee1:t2:aa1:y1:ee".as_slice(),
            b"d1:eli201e7:message5:extrae1:t2:aa1:y1:ee".as_slice(),
            b"d1:e7:message1:t2:aa1:y1:ee".as_slice(),
        ] {
            assert!(KrpcMessage::decode(encoded).is_err(), "{encoded:?}");
        }
    }
}
