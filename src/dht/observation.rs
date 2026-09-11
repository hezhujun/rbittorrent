//! Bounded, non-blocking observations of incoming DHT queries. No peer IP history is persisted.
use super::{krpc::KrpcMessage, runtime::IncomingKrpc, token::TokenManager};
use std::net::SocketAddr;

#[derive(Debug, Clone)]
pub struct DhtObservation {
    pub key: [u8; 20],
    pub peer: Option<SocketAddr>,
    pub seen_at: u64,
}

pub(super) fn observe(
    incoming: &IncomingKrpc,
    source: SocketAddr,
    tokens: &mut TokenManager,
    now: u64,
) -> Option<DhtObservation> {
    match incoming {
        IncomingKrpc::Query(KrpcMessage::GetPeersQuery { info_hash, .. }) => Some(DhtObservation {
            key: *info_hash,
            peer: None,
            seen_at: now,
        }),
        IncomingKrpc::Query(KrpcMessage::AnnouncePeerQuery {
            info_hash,
            token,
            port,
            implied_port,
            ..
        }) if tokens.validate(source.ip(), token, now) => {
            let port = if *implied_port { source.port() } else { *port };
            (port != 0).then_some(DhtObservation {
                key: *info_hash,
                peer: Some(SocketAddr::new(source.ip(), port)),
                seen_at: now,
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn queries_are_not_peers_and_announces_require_token() {
        let source = "127.0.0.1:9876".parse().unwrap();
        let mut tokens = TokenManager::new(0);
        let query = IncomingKrpc::Query(KrpcMessage::GetPeersQuery {
            transaction_id: vec![1],
            node_id: [2; 20],
            info_hash: [3; 20],
            want: None,
        });
        assert!(
            observe(&query, source, &mut tokens, 0)
                .unwrap()
                .peer
                .is_none()
        );
        let announce = |token, implied_port| {
            IncomingKrpc::Query(KrpcMessage::AnnouncePeerQuery {
                transaction_id: vec![1],
                node_id: [2; 20],
                info_hash: [3; 20],
                token,
                port: 1234,
                implied_port,
            })
        };
        assert!(observe(&announce(vec![], false), source, &mut tokens, 0).is_none());
        let token = tokens.issue(source.ip(), 0).to_vec();
        assert_eq!(
            observe(&announce(token.clone(), false), source, &mut tokens, 0)
                .unwrap()
                .peer
                .unwrap()
                .port(),
            1234
        );
        assert_eq!(
            observe(&announce(token, true), source, &mut tokens, 0)
                .unwrap()
                .peer,
            Some(source)
        );
    }
}
