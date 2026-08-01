use std::collections::{HashMap, HashSet};
use std::net::{SocketAddrV4, SocketAddrV6};

use super::compact::{CompactNode, CompactNode6};
use super::id::compare_distance;
use super::krpc::{KrpcErrorCode, KrpcMessage, NodeId};
use super::routing::BUCKET_SIZE;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AnnounceToken {
    pub node: CompactNode,
    pub token: Vec<u8>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AnnounceToken6 {
    pub node: CompactNode6,
    pub token: Vec<u8>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct GetPeersResult {
    pub peers: Vec<SocketAddrV4>,
    pub peers6: Vec<SocketAddrV6>,
    pub tokens: Vec<AnnounceToken>,
    pub tokens6: Vec<AnnounceToken6>,
    pub closest_nodes: Vec<CompactNode>,
    pub closest_nodes6: Vec<CompactNode6>,
    pub queried_nodes: usize,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct FindNodeResult {
    pub closest_nodes: Vec<CompactNode>,
    pub queried_nodes: usize,
    pub successful_responses: usize,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct FindNodeResult6 {
    pub closest_nodes6: Vec<CompactNode6>,
    pub queried_nodes: usize,
    pub successful_responses: usize,
}

pub fn single_get_peers_result(
    info_hash: NodeId,
    responder_address: SocketAddrV4,
    response: KrpcMessage,
) -> Result<GetPeersResult, String> {
    let (responder_id, token, returned_nodes, returned_nodes6, values, values6) = match response {
        KrpcMessage::GetPeersResponseNodes {
            node_id,
            token,
            nodes,
            nodes6,
            ..
        } => (node_id, token, nodes, nodes6, Vec::new(), Vec::new()),
        KrpcMessage::GetPeersResponseValues {
            node_id,
            token,
            values,
            values6,
            ..
        } => (node_id, token, Vec::new(), Vec::new(), values, values6),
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
    let mut peers6: Vec<_> = values6
        .into_iter()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    peers6.sort();
    let mut candidates = HashMap::from([(responder.id, responder)]);
    for node in returned_nodes {
        candidates.entry(node.id).or_insert(node);
    }
    let mut closest_nodes: Vec<_> = candidates.into_values().collect();
    closest_nodes.sort_by(|left, right| compare_distance(info_hash, left.id, right.id));
    closest_nodes.truncate(BUCKET_SIZE);
    let mut candidates6 = HashMap::new();
    for node in returned_nodes6 {
        candidates6.entry(node.id).or_insert(node);
    }
    let mut closest_nodes6: Vec<_> = candidates6.into_values().collect();
    closest_nodes6.sort_by(|left, right| compare_distance(info_hash, left.id, right.id));
    closest_nodes6.truncate(BUCKET_SIZE);
    Ok(GetPeersResult {
        peers,
        peers6,
        tokens: vec![AnnounceToken {
            node: responder,
            token,
        }],
        tokens6: Vec::new(),
        closest_nodes,
        closest_nodes6,
        queried_nodes: 1,
    })
}

pub fn single_get_peers_result6(
    info_hash: NodeId,
    responder_address: SocketAddrV6,
    response: KrpcMessage,
) -> Result<GetPeersResult, String> {
    let (responder_id, token, returned_nodes, returned_nodes6, values, values6) = match response {
        KrpcMessage::GetPeersResponseNodes {
            node_id,
            token,
            nodes,
            nodes6,
            ..
        } => (node_id, token, nodes, nodes6, Vec::new(), Vec::new()),
        KrpcMessage::GetPeersResponseValues {
            node_id,
            token,
            values,
            values6,
            ..
        } => (node_id, token, Vec::new(), Vec::new(), values, values6),
        KrpcMessage::Error { code, message, .. } => {
            return Err(format!("get_peers KRPC error {code:?}: {message}"));
        }
        _ => return Err("unexpected response to get_peers".to_owned()),
    };
    let responder = CompactNode6 {
        id: responder_id,
        address: responder_address,
    };
    let mut peers: Vec<_> = values
        .into_iter()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    peers.sort();
    let mut peers6: Vec<_> = values6
        .into_iter()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    peers6.sort();
    let mut candidates: HashMap<_, _> = returned_nodes
        .into_iter()
        .map(|node| (node.id, node))
        .collect();
    let mut closest_nodes: Vec<_> = candidates.drain().map(|(_, node)| node).collect();
    closest_nodes.sort_by(|left, right| compare_distance(info_hash, left.id, right.id));
    closest_nodes.truncate(BUCKET_SIZE);
    let mut candidates6 = HashMap::from([(responder.id, responder)]);
    for node in returned_nodes6 {
        candidates6.entry(node.id).or_insert(node);
    }
    let mut closest_nodes6: Vec<_> = candidates6.into_values().collect();
    closest_nodes6.sort_by(|left, right| compare_distance(info_hash, left.id, right.id));
    closest_nodes6.truncate(BUCKET_SIZE);
    Ok(GetPeersResult {
        peers,
        peers6,
        tokens: Vec::new(),
        tokens6: vec![AnnounceToken6 {
            node: responder,
            token,
        }],
        closest_nodes,
        closest_nodes6,
        queried_nodes: 1,
    })
}

pub fn merge_get_peers_results(
    info_hash: NodeId,
    results: impl IntoIterator<Item = GetPeersResult>,
) -> GetPeersResult {
    let mut peers = HashSet::new();
    let mut peers6 = HashSet::new();
    let mut tokens = HashMap::new();
    let mut tokens6 = HashMap::new();
    let mut candidates = HashMap::new();
    let mut candidates6 = HashMap::new();
    let mut queried_nodes = 0;
    for result in results {
        peers.extend(result.peers);
        peers6.extend(result.peers6);
        for token in result.tokens {
            tokens.entry(token.node.id).or_insert(token);
        }
        for token in result.tokens6 {
            tokens6.entry(token.node.id).or_insert(token);
        }
        for node in result.closest_nodes {
            candidates.entry(node.id).or_insert(node);
        }
        for node in result.closest_nodes6 {
            candidates6.entry(node.id).or_insert(node);
        }
        queried_nodes += result.queried_nodes;
    }
    let mut peers: Vec<_> = peers.into_iter().collect();
    peers.sort();
    let mut peers6: Vec<_> = peers6.into_iter().collect();
    peers6.sort();
    let mut tokens: Vec<_> = tokens.into_values().collect();
    tokens.sort_by(|left, right| compare_distance(info_hash, left.node.id, right.node.id));
    let mut tokens6: Vec<_> = tokens6.into_values().collect();
    tokens6.sort_by(|left, right| compare_distance(info_hash, left.node.id, right.node.id));
    let mut closest_nodes: Vec<_> = candidates.into_values().collect();
    closest_nodes.sort_by(|left, right| compare_distance(info_hash, left.id, right.id));
    closest_nodes.truncate(BUCKET_SIZE);
    let mut closest_nodes6: Vec<_> = candidates6.into_values().collect();
    closest_nodes6.sort_by(|left, right| compare_distance(info_hash, left.id, right.id));
    closest_nodes6.truncate(BUCKET_SIZE);
    GetPeersResult {
        peers,
        peers6,
        tokens,
        tokens6,
        closest_nodes,
        closest_nodes6,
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

pub fn next_lookup_candidate6(
    info_hash: NodeId,
    candidates: &HashMap<NodeId, CompactNode6>,
    queried: &HashSet<NodeId>,
) -> Option<CompactNode6> {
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
pub struct AnnounceFailure6 {
    pub node: CompactNode6,
    pub kind: AnnounceFailureKind,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AnnounceResult {
    pub successful_nodes: Vec<CompactNode>,
    pub failures: Vec<AnnounceFailure>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AnnounceResult6 {
    pub successful_nodes: Vec<CompactNode6>,
    pub failures: Vec<AnnounceFailure6>,
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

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
        let peer6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 51414, 0, 0);

        let result = single_get_peers_result(
            TARGET,
            responder,
            KrpcMessage::GetPeersResponseValues {
                transaction_id: b"gp".to_vec(),
                node_id: id_with_distance(2),
                token: vec![0, 0xff],
                values: vec![peer, peer],
                values6: vec![peer6, peer6],
            },
        )
        .unwrap();

        assert_eq!(result.peers, [peer]);
        assert_eq!(result.peers6, [peer6]);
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
        let closer6 = CompactNode6 {
            id: id_with_distance(2),
            address: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6882, 0, 0),
        };
        let farther6 = CompactNode6 {
            id: id_with_distance(3),
            address: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6883, 0, 0),
        };

        let result = single_get_peers_result(
            TARGET,
            responder.address,
            KrpcMessage::GetPeersResponseNodes {
                transaction_id: b"gp".to_vec(),
                node_id: responder.id,
                token: b"token".to_vec(),
                families: crate::dht::krpc::NodeWant::BOTH,
                nodes: vec![closer],
                nodes6: vec![farther6, closer6, closer6],
            },
        )
        .unwrap();

        assert!(result.peers.is_empty());
        assert!(result.peers6.is_empty());
        assert_eq!(result.closest_nodes, [closer, responder]);
        assert_eq!(result.closest_nodes6, [closer6, farther6]);
    }

    #[test]
    fn merging_get_peers_results_deduplicates_nodes_tokens_and_peers() {
        let node = CompactNode {
            id: id_with_distance(1),
            address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6881),
        };
        let peer = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 51413);
        let peer6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 51414, 0, 0);
        let node6 = CompactNode6 {
            id: id_with_distance(2),
            address: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6882, 0, 0),
        };
        let result = GetPeersResult {
            peers: vec![peer],
            peers6: vec![peer6],
            tokens: vec![AnnounceToken {
                node,
                token: b"token".to_vec(),
            }],
            tokens6: vec![AnnounceToken6 {
                node: node6,
                token: b"token6".to_vec(),
            }],
            closest_nodes: vec![node],
            closest_nodes6: vec![node6],
            queried_nodes: 1,
        };

        let merged = merge_get_peers_results(TARGET, [result.clone(), result]);

        assert_eq!(merged.peers, [peer]);
        assert_eq!(merged.peers6, [peer6]);
        assert_eq!(merged.tokens.len(), 1);
        assert_eq!(merged.tokens6.len(), 1);
        assert_eq!(merged.closest_nodes, [node]);
        assert_eq!(merged.closest_nodes6, [node6]);
        assert_eq!(merged.queried_nodes, 2);
    }

    #[test]
    fn single_ipv6_get_peers_binds_token_and_responder_to_ipv6_result() {
        let responder = CompactNode6 {
            id: id_with_distance(8),
            address: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6888, 0, 0),
        };
        let closer4 = CompactNode {
            id: id_with_distance(1),
            address: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881),
        };
        let closer6 = CompactNode6 {
            id: id_with_distance(2),
            address: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6882, 0, 0),
        };

        let result = single_get_peers_result6(
            TARGET,
            responder.address,
            KrpcMessage::GetPeersResponseNodes {
                transaction_id: b"g6".to_vec(),
                node_id: responder.id,
                token: b"token6".to_vec(),
                families: crate::dht::krpc::NodeWant::BOTH,
                nodes: vec![closer4],
                nodes6: vec![closer6],
            },
        )
        .unwrap();

        assert!(result.tokens.is_empty());
        assert_eq!(
            result.tokens6,
            [AnnounceToken6 {
                node: responder,
                token: b"token6".to_vec(),
            }]
        );
        assert_eq!(result.closest_nodes, [closer4]);
        assert_eq!(result.closest_nodes6, [closer6, responder]);
        assert_eq!(result.queried_nodes, 1);
    }

    #[test]
    fn next_ipv6_candidate_uses_nearest_unqueried_node_within_k_shortlist() {
        let candidates: HashMap<_, _> = (1_u8..=9)
            .map(|distance| {
                let node = CompactNode6 {
                    id: id_with_distance(distance),
                    address: SocketAddrV6::new(
                        Ipv6Addr::LOCALHOST,
                        6000 + u16::from(distance),
                        0,
                        0,
                    ),
                };
                (node.id, node)
            })
            .collect();
        let mut queried = HashSet::from([id_with_distance(1)]);

        assert_eq!(
            next_lookup_candidate6(TARGET, &candidates, &queried)
                .unwrap()
                .id,
            id_with_distance(2)
        );

        queried.extend((2_u8..=8).map(id_with_distance));
        assert_eq!(next_lookup_candidate6(TARGET, &candidates, &queried), None);
        assert!(!queried.contains(&id_with_distance(9)));
    }
}
