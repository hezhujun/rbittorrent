use std::collections::HashMap;
use std::net::{IpAddr, SocketAddrV4};

use super::compact::CompactNode;
use super::krpc::{KrpcMessage, NodeId};
use super::routing::RoutingTable;
use super::token::TokenManager;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum AnnounceError {
    NotAnnouncePeerQuery,
    InvalidToken,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum GetPeersError {
    NotGetPeersQuery,
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct PeerStore {
    peers_by_info_hash: HashMap<NodeId, Vec<SocketAddrV4>>,
    announced_at: HashMap<(NodeId, SocketAddrV4), u64>,
}

impl PeerStore {
    pub fn peers(&self, info_hash: NodeId) -> &[SocketAddrV4] {
        self.peers_by_info_hash
            .get(&info_hash)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    pub fn handle_announce(
        &mut self,
        message: &KrpcMessage,
        source: SocketAddrV4,
        token_manager: &mut TokenManager,
        now_seconds: u64,
    ) -> Result<(), AnnounceError> {
        let KrpcMessage::AnnouncePeerQuery {
            info_hash, token, ..
        } = message
        else {
            return Err(AnnounceError::NotAnnouncePeerQuery);
        };
        if !token_manager.validate(IpAddr::V4(*source.ip()), token, now_seconds) {
            return Err(AnnounceError::InvalidToken);
        }
        let address = message
            .announced_peer_address(source)
            .expect("announce_peer query must resolve an address");
        // Bound memory even when a public node receives a flood of valid announcements.
        if !self.announced_at.contains_key(&(*info_hash, address))
            && self.announced_at.len() >= 65_536
        {
            return Ok(());
        }
        if !self.peers_by_info_hash.contains_key(info_hash) && self.peers_by_info_hash.len() >= 4096
        {
            return Ok(());
        }
        let peers = self.peers_by_info_hash.entry(*info_hash).or_default();
        if !peers.contains(&address) && peers.len() >= 64 {
            return Ok(());
        }
        if !peers.contains(&address) {
            peers.push(address);
        }
        self.announced_at.insert((*info_hash, address), now_seconds);
        Ok(())
    }

    pub fn cleanup_expired(&mut self, now_seconds: u64, ttl_seconds: u64) -> usize {
        let before = self.announced_at.len();
        self.announced_at
            .retain(|_, announced_at| now_seconds.saturating_sub(*announced_at) <= ttl_seconds);
        let announced_at = &self.announced_at;
        self.peers_by_info_hash.retain(|info_hash, peers| {
            peers.retain(|address| announced_at.contains_key(&(*info_hash, *address)));
            !peers.is_empty()
        });
        before - self.announced_at.len()
    }

    pub fn handle_get_peers(
        &self,
        message: &KrpcMessage,
        source: SocketAddrV4,
        local_node_id: NodeId,
        routing_table: &RoutingTable,
        token_manager: &mut TokenManager,
        now_seconds: u64,
    ) -> Result<KrpcMessage, GetPeersError> {
        let KrpcMessage::GetPeersQuery {
            transaction_id,
            info_hash,
            want,
            ..
        } = message
        else {
            return Err(GetPeersError::NotGetPeersQuery);
        };
        let token = token_manager
            .issue(IpAddr::V4(*source.ip()), now_seconds)
            .to_vec();
        let peers = self.peers(*info_hash);
        if !peers.is_empty() {
            return Ok(KrpcMessage::GetPeersResponseValues {
                transaction_id: transaction_id.clone(),
                node_id: local_node_id,
                token,
                values: peers.to_vec(),
                values6: Vec::new(),
            });
        }
        let families = want.unwrap_or(super::krpc::NodeWant::IPV4);
        let nodes = if families.ipv4 {
            routing_table
                .closest_good_nodes(*info_hash, now_seconds)
                .into_iter()
                .map(|node| CompactNode {
                    id: node.id,
                    address: node.address,
                })
                .collect()
        } else {
            Vec::new()
        };
        Ok(KrpcMessage::GetPeersResponseNodes {
            transaction_id: transaction_id.clone(),
            node_id: local_node_id,
            token,
            families,
            nodes,
            nodes6: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use super::*;

    const INFO_HASH: NodeId = [7; 20];

    fn announce(token: Vec<u8>, port: u16, implied_port: bool) -> KrpcMessage {
        KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"aa".to_vec(),
            node_id: [1; 20],
            info_hash: INFO_HASH,
            port,
            implied_port,
            token,
        }
    }

    #[test]
    fn announcement_flood_keeps_per_hash_peer_storage_bounded() {
        let source = "127.0.0.1:9000".parse().unwrap();
        let mut tokens = TokenManager::new(0);
        let token = tokens
            .issue(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0)
            .to_vec();
        let mut store = PeerStore::default();
        for port in 1..100 {
            store
                .handle_announce(
                    &announce(token.clone(), port, false),
                    source,
                    &mut tokens,
                    0,
                )
                .unwrap();
        }
        assert_eq!(store.peers(INFO_HASH).len(), 64);
        assert_eq!(store.announced_at.len(), 64);
        assert_eq!(store.cleanup_expired(1801, 1800), 64);
    }

    #[test]
    fn valid_announce_is_stored_under_its_info_hash() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50000);
        let mut tokens = TokenManager::from_secret([3; 20], 0);
        let token = tokens.issue(IpAddr::V4(*source.ip()), 0);
        let mut store = PeerStore::default();

        store
            .handle_announce(
                &announce(token.to_vec(), 6881, false),
                source,
                &mut tokens,
                0,
            )
            .unwrap();

        assert_eq!(
            store.peers(INFO_HASH),
            &[SocketAddrV4::new(*source.ip(), 6881)]
        );
    }

    #[test]
    fn invalid_token_does_not_write_peer_store() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50000);
        let mut tokens = TokenManager::from_secret([3; 20], 0);
        let mut store = PeerStore::default();

        assert_eq!(
            store.handle_announce(&announce(vec![0; 20], 6881, false), source, &mut tokens, 0),
            Err(AnnounceError::InvalidToken)
        );
        assert!(store.peers(INFO_HASH).is_empty());
    }

    #[test]
    fn implied_source_address_is_deduplicated() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50000);
        let mut tokens = TokenManager::from_secret([3; 20], 0);
        let token = tokens.issue(IpAddr::V4(*source.ip()), 0);
        let message = announce(token.to_vec(), 6881, true);
        let mut store = PeerStore::default();

        store
            .handle_announce(&message, source, &mut tokens, 0)
            .unwrap();
        store
            .handle_announce(&message, source, &mut tokens, 0)
            .unwrap();

        assert_eq!(store.peers(INFO_HASH), &[source]);
    }

    #[test]
    fn non_announce_message_is_rejected() {
        let mut store = PeerStore::default();
        let mut tokens = TokenManager::from_secret([3; 20], 0);
        let source = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50000);

        assert_eq!(
            store.handle_announce(
                &KrpcMessage::PingQuery {
                    transaction_id: b"aa".to_vec(),
                    node_id: [1; 20],
                },
                source,
                &mut tokens,
                0,
            ),
            Err(AnnounceError::NotAnnouncePeerQuery)
        );
    }

    #[test]
    fn get_peers_returns_stored_values_and_ip_bound_token() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50000);
        let mut tokens = TokenManager::from_secret([3; 20], 0);
        let announce_token = tokens.issue(IpAddr::V4(*source.ip()), 0);
        let mut store = PeerStore::default();
        store
            .handle_announce(
                &announce(announce_token.to_vec(), 6881, false),
                source,
                &mut tokens,
                0,
            )
            .unwrap();
        let query = KrpcMessage::GetPeersQuery {
            transaction_id: b"xy".to_vec(),
            node_id: [2; 20],
            info_hash: INFO_HASH,
            want: None,
        };

        let response = store
            .handle_get_peers(
                &query,
                source,
                [9; 20],
                &RoutingTable::new([9; 20]),
                &mut tokens,
                0,
            )
            .unwrap();

        let KrpcMessage::GetPeersResponseValues {
            transaction_id,
            node_id,
            token,
            values,
            ..
        } = response
        else {
            panic!("expected peer values");
        };
        assert_eq!(transaction_id, b"xy");
        assert_eq!(node_id, [9; 20]);
        assert_eq!(values, [SocketAddrV4::new(*source.ip(), 6881)]);
        assert!(tokens.validate(IpAddr::V4(*source.ip()), &token, 0));
        assert!(!tokens.validate(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2)), &token, 0));
    }

    #[test]
    fn get_peers_without_values_returns_closest_good_nodes() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50000);
        let mut tokens = TokenManager::from_secret([3; 20], 0);
        let store = PeerStore::default();
        let mut routing = RoutingTable::new([9; 20]);
        for distance in [3, 1, 2] {
            let mut id = INFO_HASH;
            id[19] ^= distance;
            let mut node = super::super::routing::DhtNode::new(
                id,
                SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6000 + u16::from(distance)),
            );
            node.record_response(0);
            routing.insert(node, 0);
        }
        let query = KrpcMessage::GetPeersQuery {
            transaction_id: b"xy".to_vec(),
            node_id: [2; 20],
            info_hash: INFO_HASH,
            want: None,
        };

        let response = store
            .handle_get_peers(&query, source, [9; 20], &routing, &mut tokens, 0)
            .unwrap();

        let KrpcMessage::GetPeersResponseNodes { nodes, .. } = response else {
            panic!("expected closest nodes");
        };
        assert_eq!(
            nodes.iter().map(|node| node.id[19]).collect::<Vec<_>>(),
            vec![INFO_HASH[19] ^ 1, INFO_HASH[19] ^ 2, INFO_HASH[19] ^ 3]
        );
    }

    #[test]
    fn get_peers_handler_rejects_other_message_types() {
        let store = PeerStore::default();
        let mut tokens = TokenManager::from_secret([3; 20], 0);

        assert_eq!(
            store.handle_get_peers(
                &KrpcMessage::PingQuery {
                    transaction_id: b"aa".to_vec(),
                    node_id: [1; 20],
                },
                SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50000),
                [9; 20],
                &RoutingTable::new([9; 20]),
                &mut tokens,
                0,
            ),
            Err(GetPeersError::NotGetPeersQuery)
        );
    }

    #[test]
    fn peer_expires_only_after_ttl_boundary() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50000);
        let mut tokens = TokenManager::from_secret([3; 20], 100);
        let token = tokens.issue(IpAddr::V4(*source.ip()), 100);
        let mut store = PeerStore::default();
        store
            .handle_announce(
                &announce(token.to_vec(), 6881, false),
                source,
                &mut tokens,
                100,
            )
            .unwrap();

        assert_eq!(store.cleanup_expired(160, 60), 0);
        assert_eq!(store.peers(INFO_HASH).len(), 1);
        assert_eq!(store.cleanup_expired(161, 60), 1);
        assert!(store.peers(INFO_HASH).is_empty());
        assert!(store.peers_by_info_hash.is_empty());
    }

    #[test]
    fn repeated_announce_refreshes_peer_timestamp() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50000);
        let mut tokens = TokenManager::from_secret([3; 20], 100);
        let token = tokens.issue(IpAddr::V4(*source.ip()), 100);
        let message = announce(token.to_vec(), 6881, false);
        let mut store = PeerStore::default();
        store
            .handle_announce(&message, source, &mut tokens, 100)
            .unwrap();
        store
            .handle_announce(&message, source, &mut tokens, 150)
            .unwrap();

        assert_eq!(store.cleanup_expired(161, 60), 0);
        assert_eq!(store.peers(INFO_HASH).len(), 1);
        assert_eq!(store.cleanup_expired(211, 60), 1);
        assert!(store.peers(INFO_HASH).is_empty());
    }
}
