use std::collections::{HashMap, HashSet};
use std::net::SocketAddrV4;

use super::compact::CompactNode;
use super::id::compare_distance;
use super::krpc::{KrpcErrorCode, KrpcMessage, NodeId};
use super::routing::BUCKET_SIZE;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AnnounceToken {
    pub node: CompactNode,
    pub token: Vec<u8>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct GetPeersResult {
    pub peers: Vec<SocketAddrV4>,
    pub tokens: Vec<AnnounceToken>,
    pub closest_nodes: Vec<CompactNode>,
    pub queried_nodes: usize,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct FindNodeResult {
    pub closest_nodes: Vec<CompactNode>,
    pub queried_nodes: usize,
    pub successful_responses: usize,
}

pub fn single_get_peers_result(
    info_hash: NodeId,
    responder_address: SocketAddrV4,
    response: KrpcMessage,
) -> Result<GetPeersResult, String> {
    let (responder_id, token, returned_nodes, values) = match response {
        KrpcMessage::GetPeersResponseNodes {
            node_id,
            token,
            nodes,
            ..
        } => (node_id, token, nodes, Vec::new()),
        KrpcMessage::GetPeersResponseValues {
            node_id,
            token,
            values,
            ..
        } => (node_id, token, Vec::new(), values),
        KrpcMessage::Error { code, message, .. } => {
            return Err(format!("get_peers KRPC error {code:?}: {message}"));
        }
        _ => return Err("unexpected response to get_peers".to_owned()),
    };
    let responder = CompactNode {
        id: responder_id,
        address: responder_address,
    };
    let mut peers: Vec<_> = values
        .into_iter()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    peers.sort();
    let mut candidates = HashMap::from([(responder.id, responder)]);
    for node in returned_nodes {
        candidates.entry(node.id).or_insert(node);
    }
    let mut closest_nodes: Vec<_> = candidates.into_values().collect();
    closest_nodes.sort_by(|left, right| compare_distance(info_hash, left.id, right.id));
    closest_nodes.truncate(BUCKET_SIZE);
    Ok(GetPeersResult {
        peers,
        tokens: vec![AnnounceToken {
            node: responder,
            token,
        }],
        closest_nodes,
        queried_nodes: 1,
    })
}

pub fn merge_get_peers_results(
    info_hash: NodeId,
    results: impl IntoIterator<Item = GetPeersResult>,
) -> GetPeersResult {
    let mut peers = HashSet::new();
    let mut tokens = HashMap::new();
    let mut candidates = HashMap::new();
    let mut queried_nodes = 0;
    for result in results {
        peers.extend(result.peers);
        for token in result.tokens {
            tokens.entry(token.node.id).or_insert(token);
        }
        for node in result.closest_nodes {
            candidates.entry(node.id).or_insert(node);
        }
        queried_nodes += result.queried_nodes;
    }
    let mut peers: Vec<_> = peers.into_iter().collect();
    peers.sort();
    let mut tokens: Vec<_> = tokens.into_values().collect();
    tokens.sort_by(|left, right| compare_distance(info_hash, left.node.id, right.node.id));
    let mut closest_nodes: Vec<_> = candidates.into_values().collect();
    closest_nodes.sort_by(|left, right| compare_distance(info_hash, left.id, right.id));
    closest_nodes.truncate(BUCKET_SIZE);
    GetPeersResult {
        peers,
        tokens,
        closest_nodes,
        queried_nodes,
    }
}

pub(crate) fn next_lookup_candidate(
    info_hash: NodeId,
    candidates: &HashMap<NodeId, CompactNode>,
    queried: &HashSet<NodeId>,
) -> Option<CompactNode> {
    let mut shortlist: Vec<_> = candidates.values().copied().collect();
    shortlist.sort_by(|left, right| compare_distance(info_hash, left.id, right.id));
    shortlist.truncate(BUCKET_SIZE);
    shortlist
        .into_iter()
        .find(|candidate| !queried.contains(&candidate.id))
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum AnnounceFailureKind {
    TimedOut,
    Krpc(KrpcErrorCode),
    UnexpectedResponse,
    Io(String),
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AnnounceFailure {
    pub node: CompactNode,
    pub kind: AnnounceFailureKind,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AnnounceResult {
    pub successful_nodes: Vec<CompactNode>,
    pub failures: Vec<AnnounceFailure>,
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddrV4};

    use super::*;

    const TARGET: NodeId = [0; 20];

    fn id_with_distance(distance: u8) -> NodeId {
        let mut id = TARGET;
        id[19] = distance;
        id
    }

    #[test]
    fn single_get_peers_values_deduplicates_peers_and_binds_token_to_responder() {
        let responder = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6881);
        let peer = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 51413);

        let result = single_get_peers_result(
            TARGET,
            responder,
            KrpcMessage::GetPeersResponseValues {
                transaction_id: b"gp".to_vec(),
                node_id: id_with_distance(2),
                token: vec![0, 0xff],
                values: vec![peer, peer],
            },
        )
        .unwrap();

        assert_eq!(result.peers, [peer]);
        assert_eq!(result.tokens[0].token, [0, 0xff]);
        assert_eq!(result.tokens[0].node.address, responder);
        assert_eq!(result.closest_nodes, [result.tokens[0].node]);
        assert_eq!(result.queried_nodes, 1);
    }

    #[test]
    fn single_get_peers_nodes_preserves_returned_candidates_by_distance() {
        let responder = CompactNode {
            id: id_with_distance(8),
            address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 8), 6881),
        };
        let closer = CompactNode {
            id: id_with_distance(1),
            address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6881),
        };

        let result = single_get_peers_result(
            TARGET,
            responder.address,
            KrpcMessage::GetPeersResponseNodes {
                transaction_id: b"gp".to_vec(),
                node_id: responder.id,
                token: b"token".to_vec(),
                nodes: vec![closer],
            },
        )
        .unwrap();

        assert!(result.peers.is_empty());
        assert_eq!(result.closest_nodes, [closer, responder]);
    }

    #[test]
    fn merging_get_peers_results_deduplicates_nodes_tokens_and_peers() {
        let node = CompactNode {
            id: id_with_distance(1),
            address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6881),
        };
        let peer = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 51413);
        let result = GetPeersResult {
            peers: vec![peer],
            tokens: vec![AnnounceToken {
                node,
                token: b"token".to_vec(),
            }],
            closest_nodes: vec![node],
            queried_nodes: 1,
        };

        let merged = merge_get_peers_results(TARGET, [result.clone(), result]);

        assert_eq!(merged.peers, [peer]);
        assert_eq!(merged.tokens.len(), 1);
        assert_eq!(merged.closest_nodes, [node]);
        assert_eq!(merged.queried_nodes, 2);
    }
}
