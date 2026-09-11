use std::collections::HashMap;
use std::net::{IpAddr, SocketAddrV6};

use super::krpc::{KrpcMessage, NodeId};
use super::peer_store::AnnounceError;
use super::token::TokenManager;

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct PeerStore6 {
    peers_by_info_hash: HashMap<NodeId, Vec<SocketAddrV6>>,
    announced_at: HashMap<(NodeId, SocketAddrV6), u64>,
}

impl PeerStore6 {
    pub fn peers(&self, info_hash: NodeId) -> &[SocketAddrV6] {
        self.peers_by_info_hash
            .get(&info_hash)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    pub fn handle_announce(
        &mut self,
        message: &KrpcMessage,
        source: SocketAddrV6,
        token_manager: &mut TokenManager,
        now_seconds: u64,
    ) -> Result<(), AnnounceError> {
        let KrpcMessage::AnnouncePeerQuery {
            info_hash,
            port,
            implied_port,
            token,
            ..
        } = message
        else {
            return Err(AnnounceError::NotAnnouncePeerQuery);
        };
        if !token_manager.validate(IpAddr::V6(*source.ip()), token, now_seconds) {
            return Err(AnnounceError::InvalidToken);
        }
        let mut address = source;
        if !implied_port {
            address.set_port(*port);
        }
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
}

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;

    use super::*;

    const INFO_HASH: NodeId = [7; 20];

    fn source() -> SocketAddrV6 {
        SocketAddrV6::new(Ipv6Addr::LOCALHOST, 50_000, 0, 0)
    }

    fn announce(token: Vec<u8>, port: u16, implied_port: bool) -> KrpcMessage {
        KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"a6".to_vec(),
            node_id: [1; 20],
            info_hash: INFO_HASH,
            port,
            implied_port,
            token,
        }
    }

    #[test]
    fn valid_explicit_and_implied_announces_use_the_expected_port() {
        let source = source();
        let mut tokens = TokenManager::from_secret([3; 20], 0);
        let token = tokens.issue(IpAddr::V6(*source.ip()), 0).to_vec();
        let mut store = PeerStore6::default();

        store
            .handle_announce(
                &announce(token.clone(), 6881, false),
                source,
                &mut tokens,
                0,
            )
            .unwrap();
        store
            .handle_announce(&announce(token, 6882, true), source, &mut tokens, 0)
            .unwrap();

        let mut explicit = source;
        explicit.set_port(6881);
        assert_eq!(store.peers(INFO_HASH), [explicit, source]);
    }

    #[test]
    fn invalid_token_does_not_write_peer_store() {
        let mut store = PeerStore6::default();
        let mut tokens = TokenManager::from_secret([3; 20], 0);

        assert_eq!(
            store.handle_announce(
                &announce(vec![0; 20], 6881, false),
                source(),
                &mut tokens,
                0
            ),
            Err(AnnounceError::InvalidToken)
        );
        assert!(store.peers(INFO_HASH).is_empty());
    }

    #[test]
    fn duplicate_announce_refreshes_timestamp_and_expires_after_ttl() {
        let source = source();
        let mut tokens = TokenManager::from_secret([3; 20], 100);
        let token = tokens.issue(IpAddr::V6(*source.ip()), 100).to_vec();
        let message = announce(token, 6881, false);
        let mut store = PeerStore6::default();
        store
            .handle_announce(&message, source, &mut tokens, 100)
            .unwrap();
        store
            .handle_announce(&message, source, &mut tokens, 150)
            .unwrap();

        assert_eq!(store.peers(INFO_HASH).len(), 1);
        assert_eq!(store.cleanup_expired(210, 60), 0);
        assert_eq!(store.cleanup_expired(211, 60), 1);
        assert!(store.peers(INFO_HASH).is_empty());
    }
}
