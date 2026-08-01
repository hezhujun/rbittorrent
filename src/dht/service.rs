use std::collections::BTreeMap;
use std::error::Error;
use std::net::SocketAddrV4;

use crate::bencode::BencodeValue;

use super::krpc::{KrpcErrorCode, KrpcMessage, NodeId, NodeWant};
use super::peer_store::PeerStore;
use super::routing::RoutingTable;
use super::token::TokenManager;

#[derive(Debug, Clone)]
pub struct DhtService {
    local_node_id: NodeId,
    routing_table: RoutingTable,
    token_manager: TokenManager,
    peer_store: PeerStore,
}

impl DhtService {
    pub fn new(local_node_id: NodeId, now_seconds: u64) -> Self {
        Self {
            local_node_id,
            routing_table: RoutingTable::new(local_node_id),
            token_manager: TokenManager::new(now_seconds),
            peer_store: PeerStore::default(),
        }
    }

    pub fn routing_table_mut(&mut self) -> &mut RoutingTable {
        &mut self.routing_table
    }

    pub fn peer_store(&self) -> &PeerStore {
        &self.peer_store
    }

    pub fn dispatch_query(
        &mut self,
        message: &KrpcMessage,
        source: SocketAddrV4,
        now_seconds: u64,
    ) -> KrpcMessage {
        let transaction_id = message.transaction_id().to_vec();
        match message {
            KrpcMessage::PingQuery { .. } => KrpcMessage::PingResponse {
                transaction_id,
                node_id: self.local_node_id,
            },
            KrpcMessage::FindNodeQuery { target, want, .. } => KrpcMessage::find_node_response(
                transaction_id,
                self.local_node_id,
                *target,
                want.unwrap_or(NodeWant::IPV4),
                &self.routing_table,
                now_seconds,
            ),
            KrpcMessage::GetPeersQuery { .. } => self
                .peer_store
                .handle_get_peers(
                    message,
                    source,
                    self.local_node_id,
                    &self.routing_table,
                    &mut self.token_manager,
                    now_seconds,
                )
                .expect("get_peers variant must be accepted by its handler"),
            KrpcMessage::AnnouncePeerQuery { .. } => {
                match self.peer_store.handle_announce(
                    message,
                    source,
                    &mut self.token_manager,
                    now_seconds,
                ) {
                    Ok(()) => {
                        KrpcMessage::announce_peer_response(transaction_id, self.local_node_id)
                    }
                    Err(_) => KrpcMessage::Error {
                        transaction_id,
                        code: KrpcErrorCode::Protocol,
                        message: "invalid announce_peer token".to_owned(),
                    },
                }
            }
            _ => KrpcMessage::Error {
                transaction_id,
                code: KrpcErrorCode::Protocol,
                message: "expected KRPC query".to_owned(),
            },
        }
    }

    pub fn handle_query_datagram(
        &mut self,
        encoded: &[u8],
        source: SocketAddrV4,
        now_seconds: u64,
    ) -> Result<Vec<u8>, Box<dyn Error>> {
        let context = datagram_context(encoded);
        let response = match KrpcMessage::decode(encoded) {
            Ok(message) => self.dispatch_query(&message, source, now_seconds),
            Err(error) => KrpcMessage::Error {
                transaction_id: context.transaction_id,
                code: if context.unknown_query {
                    KrpcErrorCode::MethodUnknown
                } else {
                    KrpcErrorCode::Protocol
                },
                message: error.to_string(),
            },
        };
        response.encode()
    }
}

#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct DatagramContext {
    pub transaction_id: Vec<u8>,
    pub is_query: bool,
    pub unknown_query: bool,
}

pub(crate) fn datagram_context(encoded: &[u8]) -> DatagramContext {
    let Ok(BencodeValue::Dict(message)) = BencodeValue::decode(encoded) else {
        return DatagramContext::default();
    };
    let is_query = raw_bytes(&message, b"y") == Some(b"q");
    DatagramContext {
        transaction_id: raw_bytes(&message, b"t").unwrap_or_default().to_vec(),
        is_query,
        unknown_query: is_query
            && raw_bytes(&message, b"q").is_some_and(|query| {
                !matches!(
                    query,
                    b"ping" | b"find_node" | b"get_peers" | b"announce_peer"
                )
            }),
    }
}

fn raw_bytes<'a>(message: &'a BTreeMap<Vec<u8>, BencodeValue>, key: &[u8]) -> Option<&'a [u8]> {
    match message.get(key) {
        Some(BencodeValue::String(value)) => Some(value),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddrV4};

    use super::*;

    const LOCAL_ID: NodeId = [9; 20];
    const REMOTE_ID: NodeId = [1; 20];
    const INFO_HASH: NodeId = [7; 20];

    #[test]
    fn dispatcher_routes_ping_and_echoes_transaction_id() {
        let mut service = DhtService::new(LOCAL_ID, 0);

        assert_eq!(
            service.dispatch_query(
                &KrpcMessage::PingQuery {
                    transaction_id: vec![0, 0xff],
                    node_id: REMOTE_ID,
                },
                SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50000),
                0,
            ),
            KrpcMessage::PingResponse {
                transaction_id: vec![0, 0xff],
                node_id: LOCAL_ID,
            }
        );
    }

    #[test]
    fn dispatcher_selects_node_response_fields_from_want() {
        let source = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50000);
        let mut service = DhtService::new(LOCAL_ID, 0);

        for (want, expected) in [
            (None, NodeWant::IPV4),
            (Some(NodeWant::IPV6), NodeWant::IPV6),
            (Some(NodeWant::BOTH), NodeWant::BOTH),
        ] {
            let find = service.dispatch_query(
                &KrpcMessage::FindNodeQuery {
                    transaction_id: b"fn".to_vec(),
                    node_id: REMOTE_ID,
                    target: INFO_HASH,
                    want,
                },
                source,
                0,
            );
            let encoded = find.encode().unwrap();
            assert_eq!(
                encoded.windows(9).any(|bytes| bytes == b"5:nodes0:"),
                expected.ipv4
            );
            assert_eq!(
                encoded.windows(10).any(|bytes| bytes == b"6:nodes60:"),
                expected.ipv6
            );
            let KrpcMessage::FindNodeResponse {
                families,
                nodes,
                nodes6,
                ..
            } = find
            else {
                panic!("expected find_node response");
            };
            assert_eq!(families, expected);
            assert!(nodes.is_empty());
            assert!(nodes6.is_empty());

            let get_peers = service.dispatch_query(
                &KrpcMessage::GetPeersQuery {
                    transaction_id: b"gp".to_vec(),
                    node_id: REMOTE_ID,
                    info_hash: INFO_HASH,
                    want,
                },
                source,
                0,
            );
            let KrpcMessage::GetPeersResponseNodes {
                families,
                nodes,
                nodes6,
                ..
            } = get_peers
            else {
                panic!("expected get_peers node response");
            };
            assert_eq!(families, expected);
            assert!(nodes.is_empty());
            assert!(nodes6.is_empty());
        }
    }

    #[test]
    fn get_peers_token_can_authorize_following_announce() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50000);
        let mut service = DhtService::new(LOCAL_ID, 0);
        let get_peers = KrpcMessage::GetPeersQuery {
            transaction_id: b"gp".to_vec(),
            node_id: REMOTE_ID,
            info_hash: INFO_HASH,
            want: None,
        };
        let response = service.dispatch_query(&get_peers, source, 0);
        let KrpcMessage::GetPeersResponseNodes { token, .. } = response else {
            panic!("empty peer store must return nodes");
        };
        let announce = KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"ap".to_vec(),
            node_id: REMOTE_ID,
            info_hash: INFO_HASH,
            port: 6881,
            implied_port: false,
            token,
        };

        assert_eq!(
            service.dispatch_query(&announce, source, 0),
            KrpcMessage::PingResponse {
                transaction_id: b"ap".to_vec(),
                node_id: LOCAL_ID,
            }
        );
        assert_eq!(
            service.peer_store().peers(INFO_HASH),
            &[SocketAddrV4::new(*source.ip(), 6881)]
        );
    }

    #[test]
    fn invalid_announce_token_becomes_protocol_error_without_store_write() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50000);
        let mut service = DhtService::new(LOCAL_ID, 0);
        let announce = KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"ap".to_vec(),
            node_id: REMOTE_ID,
            info_hash: INFO_HASH,
            port: 6881,
            implied_port: false,
            token: vec![0; 20],
        };

        assert_eq!(
            service.dispatch_query(&announce, source, 0),
            KrpcMessage::Error {
                transaction_id: b"ap".to_vec(),
                code: KrpcErrorCode::Protocol,
                message: "invalid announce_peer token".to_owned(),
            }
        );
        assert!(service.peer_store().peers(INFO_HASH).is_empty());
    }

    #[test]
    fn datagram_boundary_decodes_dispatches_and_encodes_query() {
        let mut service = DhtService::new(LOCAL_ID, 0);
        let source = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50000);
        let query = KrpcMessage::PingQuery {
            transaction_id: vec![0, 0xff],
            node_id: REMOTE_ID,
        }
        .encode()
        .unwrap();

        let response = service.handle_query_datagram(&query, source, 0).unwrap();

        assert_eq!(
            KrpcMessage::decode(&response).unwrap(),
            KrpcMessage::PingResponse {
                transaction_id: vec![0, 0xff],
                node_id: LOCAL_ID,
            }
        );
    }

    #[test]
    fn unknown_query_becomes_204_and_preserves_transaction_id() {
        let mut service = DhtService::new(LOCAL_ID, 0);
        let source = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50000);
        let unknown = b"d1:ad2:id20:abcdefghij0123456789e1:q7:unknown1:t2:\0\xff1:y1:qe";

        let response = service.handle_query_datagram(unknown, source, 0).unwrap();

        let KrpcMessage::Error {
            transaction_id,
            code,
            ..
        } = KrpcMessage::decode(&response).unwrap()
        else {
            panic!("expected error response");
        };
        assert_eq!(transaction_id, [0, 0xff]);
        assert_eq!(code, KrpcErrorCode::MethodUnknown);
    }

    #[test]
    fn malformed_known_query_becomes_203_with_best_effort_transaction_id() {
        let mut service = DhtService::new(LOCAL_ID, 0);
        let source = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50000);
        let missing_node_id = b"d1:ade1:q4:ping1:t2:aa1:y1:qe";

        let response = service
            .handle_query_datagram(missing_node_id, source, 0)
            .unwrap();

        let KrpcMessage::Error {
            transaction_id,
            code,
            ..
        } = KrpcMessage::decode(&response).unwrap()
        else {
            panic!("expected error response");
        };
        assert_eq!(transaction_id, b"aa");
        assert_eq!(code, KrpcErrorCode::Protocol);
    }

    #[test]
    fn invalid_bencode_uses_empty_transaction_id_in_protocol_error() {
        let mut service = DhtService::new(LOCAL_ID, 0);
        let source = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50000);

        let response = service
            .handle_query_datagram(b"not bencode", source, 0)
            .unwrap();

        let KrpcMessage::Error {
            transaction_id,
            code,
            ..
        } = KrpcMessage::decode(&response).unwrap()
        else {
            panic!("expected error response");
        };
        assert!(transaction_id.is_empty());
        assert_eq!(code, KrpcErrorCode::Protocol);
    }
}
