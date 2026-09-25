use std::collections::{HashMap, HashSet};
use std::net::{SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::observation::{DhtObservation, observe};
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde::{Deserialize, Serialize};
use tokio::net::UdpSocket;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Interval, MissedTickBehavior};

use super::compact::{CompactNode, CompactNode6};
use super::id::compare_distance;
use super::krpc::{KrpcErrorCode, KrpcMessage, NodeId, NodeWant};
use super::lookup::{
    AnnounceFailure, AnnounceFailure6, AnnounceFailureKind, AnnounceResult, AnnounceResult6,
    AnnounceToken, AnnounceToken6, FindNodeResult, FindNodeResult6, GetPeersResult,
    single_get_peers_result6,
};
use super::peer_store::PeerStore;
use super::peer_store6::PeerStore6;
use super::routing::{
    BUCKET_REFRESH_INTERVAL_SECONDS, BUCKET_SIZE, BucketRange, BucketRefreshPlan, NodeHealth,
    RoutingTable, RoutingTableInsertResult,
};
use super::routing6::RoutingTable6;
use super::token::TokenManager;
use super::transaction::TransactionManager;

const GET_PEERS_CONCURRENCY: usize = 3;

async fn stream_lookup_peers(result: &GetPeersResult, sender: Option<&mpsc::Sender<SocketAddr>>) {
    let Some(sender) = sender else { return };
    for peer in result
        .peers
        .iter()
        .copied()
        .map(SocketAddr::V4)
        .chain(result.peers6.iter().copied().map(SocketAddr::V6))
    {
        if sender.send(peer).await.is_err() {
            return;
        }
    }
}

#[derive(Debug, Clone)]
pub struct DhtRuntimeHandle {
    shared_owner: Option<Arc<super::shared::DhtLeaseOwner>>,
    udp_endpoints: Vec<std::sync::Weak<crate::shared_udp::SharedUdp>>,
    observations: broadcast::Sender<DhtObservation>,
    requests: mpsc::Sender<RuntimeRequest>,
    seeds: Arc<Vec<CompactNode>>,
    seeds6: Arc<Vec<CompactNode6>>,
    local_node_id: NodeId,
    local_address: SocketAddrV4,
    local_address6: Option<std::net::SocketAddrV6>,
}

#[derive(Debug)]
pub struct DhtRuntimeState {
    pub routing_table: RoutingTable,
    pub routing_table6: RoutingTable6,
    pub peer_store: PeerStore,
    pub peer_store6: PeerStore6,
    pub token_manager: TokenManager,
    pub transactions: TransactionManager,
    pub maintenance_ticks: u64,
    pub served_queries: u64,
    pub pending_response_waiters: usize,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct MaintenanceConfig {
    pub interval: Duration,
    pub peer_ttl: Duration,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct BucketRefreshConfig {
    pub interval: Duration,
}

struct DhtRuntimeSchedules {
    maintenance: Option<MaintenanceConfig>,
    bucket_refresh: Option<BucketRefreshConfig>,
}

impl BucketRefreshConfig {
    pub fn bep5_default() -> Self {
        Self {
            interval: Duration::from_secs(BUCKET_REFRESH_INTERVAL_SECONDS),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DiscoveryAndAnnounceResult {
    pub discovery: GetPeersResult,
    pub announce: AnnounceResult,
    pub announce6: AnnounceResult6,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum IncomingKrpc {
    Query(KrpcMessage),
    MatchedResponse(KrpcMessage),
    Error(KrpcMessage),
    Ignored,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct MaintenanceResult {
    pub pinged: usize,
    pub responded: usize,
    pub failed: usize,
    pub expired_peers: usize,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct RoutingNodeSnapshot {
    pub id: NodeId,
    pub address: SocketAddrV4,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct RoutingNodeSnapshot6 {
    pub id: NodeId,
    pub address: std::net::SocketAddrV6,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct BucketRefreshResult {
    pub plan: BucketRefreshPlan,
    pub lookup: FindNodeResult,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct BucketRefreshResult6 {
    pub plan: BucketRefreshPlan,
    pub lookup: FindNodeResult6,
}

/// Current routing evidence, not a guarantee of Internet connectivity.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct RoutingHealth {
    pub good_nodes: usize,
    /// Latest response among nodes still retained in either routing table.
    pub last_response_at: Option<u64>,
}

enum RuntimeRequest {
    RoutingHealth {
        now_seconds: u64,
        response: oneshot::Sender<RoutingHealth>,
    },
    Shutdown,
    AnnounceToNode {
        info_hash: NodeId,
        peer_port: u16,
        entry: AnnounceToken,
        response: oneshot::Sender<Result<(), AnnounceFailureKind>>,
    },
    AnnounceToNode6 {
        info_hash: NodeId,
        peer_port: u16,
        entry: AnnounceToken6,
        response: oneshot::Sender<Result<(), AnnounceFailureKind>>,
    },
    Maintain {
        response: oneshot::Sender<MaintenanceResult>,
    },
    Ping {
        remote: SocketAddrV4,
        response: oneshot::Sender<Result<KrpcMessage, String>>,
    },
    Ping6 {
        remote: std::net::SocketAddrV6,
        response: oneshot::Sender<Result<KrpcMessage, String>>,
    },
    GetPeersFrom {
        remote: SocketAddrV4,
        info_hash: NodeId,
        response: oneshot::Sender<Result<KrpcMessage, String>>,
    },
    GetPeersFrom6 {
        remote: std::net::SocketAddrV6,
        info_hash: NodeId,
        response: oneshot::Sender<Result<KrpcMessage, String>>,
    },
    FindNodeFrom {
        remote: SocketAddrV4,
        target: NodeId,
        response: oneshot::Sender<Result<KrpcMessage, String>>,
    },
    FindNodeFrom6 {
        remote: std::net::SocketAddrV6,
        target: NodeId,
        response: oneshot::Sender<Result<KrpcMessage, String>>,
    },
    NodeHealth {
        node_id: NodeId,
        response: oneshot::Sender<Option<NodeHealth>>,
    },
    RecordVerifiedNode {
        node: CompactNode,
        response: oneshot::Sender<RoutingTableInsertResult>,
    },
    PlanBucketRefreshes {
        now_seconds: u64,
        response: oneshot::Sender<Vec<BucketRefreshPlan>>,
    },
    PlanBucketRefreshes6 {
        now_seconds: u64,
        response: oneshot::Sender<Vec<BucketRefreshPlan>>,
    },
    RecordBucketRefresh {
        range: BucketRange,
        successful_responses: usize,
        now_seconds: u64,
        response: oneshot::Sender<bool>,
    },
    RecordBucketRefresh6 {
        range: BucketRange,
        successful_responses: usize,
        now_seconds: u64,
        response: oneshot::Sender<bool>,
    },
    RoutingSeeds {
        target: NodeId,
        response: oneshot::Sender<Vec<CompactNode>>,
    },
    RoutingSeeds6 {
        target: NodeId,
        response: oneshot::Sender<Vec<CompactNode6>>,
    },
    RoutingSnapshot {
        now_seconds: u64,
        response: oneshot::Sender<Vec<RoutingNodeSnapshot>>,
    },
    RoutingSnapshot6 {
        now_seconds: u64,
        response: oneshot::Sender<Vec<RoutingNodeSnapshot6>>,
    },
}

enum ResponseWaiter {
    PingCaller(oneshot::Sender<Result<KrpcMessage, String>>),
    GetPeersCaller(oneshot::Sender<Result<KrpcMessage, String>>),
    FindNodeCaller(oneshot::Sender<Result<KrpcMessage, String>>),
    AnnounceCaller {
        node_id: NodeId,
        response: oneshot::Sender<Result<(), AnnounceFailureKind>>,
    },
    Maintenance {
        node_id: NodeId,
        batch: Option<Arc<Mutex<MaintenanceBatch>>>,
    },
}

type ResponseKey = (SocketAddr, Vec<u8>);

struct MaintenanceBatch {
    remaining: usize,
    result: MaintenanceResult,
    response: Option<oneshot::Sender<MaintenanceResult>>,
}

pub fn classify_incoming_datagram<A: Into<SocketAddr>>(
    encoded: &[u8],
    source: A,
    transactions: &mut TransactionManager,
    now_seconds: u64,
) -> IncomingKrpc {
    let source = source.into();
    let message = match KrpcMessage::decode(encoded) {
        Ok(message) => message,
        Err(error) => {
            let context = super::service::datagram_context(encoded);
            if !context.is_query {
                return IncomingKrpc::Ignored;
            }
            return IncomingKrpc::Error(KrpcMessage::Error {
                transaction_id: context.transaction_id,
                code: if context.unknown_query {
                    KrpcErrorCode::MethodUnknown
                } else {
                    KrpcErrorCode::Protocol
                },
                message: error.to_string(),
            });
        }
    };
    if matches!(
        message,
        KrpcMessage::PingQuery { .. }
            | KrpcMessage::FindNodeQuery { .. }
            | KrpcMessage::GetPeersQuery { .. }
            | KrpcMessage::AnnouncePeerQuery { .. }
    ) {
        return IncomingKrpc::Query(message);
    }
    if transactions.complete(source, &message, now_seconds).is_ok() {
        IncomingKrpc::MatchedResponse(message)
    } else {
        IncomingKrpc::Ignored
    }
}

impl DhtRuntimeHandle {
    pub(crate) fn with_shared_owner(mut self, owner: Arc<super::shared::DhtLeaseOwner>) -> Self {
        self.shared_owner = Some(owner);
        self
    }
    pub fn shared_bootstrap(
        &self,
    ) -> Option<watch::Receiver<super::bootstrap::BootstrapDiagnostics>> {
        self.shared_owner
            .as_ref()
            .map(|owner| owner.bootstrap.clone())
    }

    pub(crate) fn shared_routing_ready(&self) -> Option<watch::Receiver<bool>> {
        self.shared_owner
            .as_ref()
            .map(|owner| owner.routing_ready.clone())
    }
    pub(crate) fn shared_udp(
        &self,
        address: SocketAddr,
    ) -> Option<Arc<crate::shared_udp::SharedUdp>> {
        self.udp_endpoints
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .find(|endpoint| endpoint.socket().local_addr().ok() == Some(address))
    }

    pub fn is_closed(&self) -> bool {
        self.requests.is_closed()
    }
    pub fn subscribe_observations(&self) -> broadcast::Receiver<DhtObservation> {
        self.observations.subscribe()
    }
    pub async fn shutdown(&self) {
        let _ = self.requests.send(RuntimeRequest::Shutdown).await;
    }

    pub fn local_node_id(&self) -> NodeId {
        self.local_node_id
    }

    pub fn local_address(&self) -> SocketAddrV4 {
        self.local_address
    }

    pub fn local_address6(&self) -> Option<std::net::SocketAddrV6> {
        self.local_address6
    }

    pub async fn discover(&self, info_hash: NodeId) -> Result<GetPeersResult, String> {
        self.discover_streaming(info_hash, None).await
    }

    async fn discover_streaming(
        &self,
        info_hash: NodeId,
        peers: Option<&mpsc::Sender<SocketAddr>>,
    ) -> Result<GetPeersResult, String> {
        let mut seeds = self.seeds.as_ref().clone();
        if seeds.is_empty() {
            seeds = self.routing_seeds(info_hash).await?;
        }
        Ok(self
            .get_peers_iterative_streaming(info_hash, seeds, peers)
            .await)
    }

    pub async fn discover6(&self, info_hash: NodeId) -> Result<GetPeersResult, String> {
        self.discover6_streaming(info_hash, None).await
    }

    async fn discover6_streaming(
        &self,
        info_hash: NodeId,
        peers: Option<&mpsc::Sender<SocketAddr>>,
    ) -> Result<GetPeersResult, String> {
        let mut seeds = self.seeds6.as_ref().clone();
        if seeds.is_empty() {
            seeds = self.routing_seeds6(info_hash).await?;
        }
        Ok(self
            .get_peers_iterative6_streaming(info_hash, seeds, peers)
            .await)
    }

    pub async fn discover_and_announce(
        &self,
        info_hash: NodeId,
        peer_port: u16,
    ) -> Result<DiscoveryAndAnnounceResult, String> {
        self.discover_and_announce_streaming(info_hash, peer_port, None)
            .await
    }

    pub(crate) async fn discover_and_announce_streaming(
        &self,
        info_hash: NodeId,
        peer_port: u16,
        peers: Option<&mpsc::Sender<SocketAddr>>,
    ) -> Result<DiscoveryAndAnnounceResult, String> {
        let (discovery4, discovery6) = tokio::join!(
            self.discover_streaming(info_hash, peers),
            self.discover6_streaming(info_hash, peers)
        );
        let discovery =
            super::lookup::merge_get_peers_results(info_hash, [discovery4?, discovery6?]);
        let mut announce = AnnounceResult {
            successful_nodes: Vec::new(),
            failures: Vec::new(),
        };
        for entry in discovery.tokens.iter().cloned() {
            match self.announce_to_node(info_hash, peer_port, entry).await {
                Ok(node) => announce.successful_nodes.push(node),
                Err(failure) => announce.failures.push(failure),
            }
        }
        let mut announce6 = AnnounceResult6 {
            successful_nodes: Vec::new(),
            failures: Vec::new(),
        };
        for entry in discovery.tokens6.iter().cloned() {
            match self.announce_to_node6(info_hash, peer_port, entry).await {
                Ok(node) => announce6.successful_nodes.push(node),
                Err(failure) => announce6.failures.push(failure),
            }
        }
        Ok(DiscoveryAndAnnounceResult {
            discovery,
            announce,
            announce6,
        })
    }

    pub async fn discover_and_announce_from(
        &self,
        info_hash: NodeId,
        peer_port: u16,
        seeds: impl IntoIterator<Item = CompactNode>,
    ) -> Result<DiscoveryAndAnnounceResult, String> {
        let discovery = self.get_peers_iterative(info_hash, seeds).await;
        let mut announce = AnnounceResult {
            successful_nodes: Vec::new(),
            failures: Vec::new(),
        };
        for entry in discovery.tokens.iter().cloned() {
            match self.announce_to_node(info_hash, peer_port, entry).await {
                Ok(node) => announce.successful_nodes.push(node),
                Err(failure) => announce.failures.push(failure),
            }
        }
        Ok(DiscoveryAndAnnounceResult {
            discovery,
            announce,
            announce6: AnnounceResult6 {
                successful_nodes: Vec::new(),
                failures: Vec::new(),
            },
        })
    }

    pub async fn maintain(&self) -> Result<MaintenanceResult, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::Maintain { response })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())
    }

    pub async fn ping(&self, remote: SocketAddrV4) -> Result<KrpcMessage, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::Ping { remote, response })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())?
    }

    pub async fn ping6(&self, remote: std::net::SocketAddrV6) -> Result<KrpcMessage, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::Ping6 { remote, response })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())?
    }

    pub async fn get_peers_from(
        &self,
        remote: SocketAddrV4,
        info_hash: NodeId,
    ) -> Result<KrpcMessage, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::GetPeersFrom {
                remote,
                info_hash,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())?
    }

    pub async fn get_peers_from6(
        &self,
        remote: std::net::SocketAddrV6,
        info_hash: NodeId,
    ) -> Result<GetPeersResult, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::GetPeersFrom6 {
                remote,
                info_hash,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        let response = receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())??;
        single_get_peers_result6(info_hash, remote, response)
    }

    pub async fn find_node_from(
        &self,
        remote: SocketAddrV4,
        target: NodeId,
    ) -> Result<KrpcMessage, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::FindNodeFrom {
                remote,
                target,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())?
    }

    pub async fn bootstrap_from_endpoint(
        &self,
        remote: SocketAddrV4,
    ) -> Result<FindNodeResult, String> {
        let response = self.find_node_from(remote, self.local_node_id).await?;
        let KrpcMessage::FindNodeResponse {
            node_id, mut nodes, ..
        } = response
        else {
            return Err("DHT bootstrap endpoint did not return a find_node response".to_owned());
        };
        nodes.push(CompactNode {
            id: node_id,
            address: remote,
        });
        let mut node_ids = HashSet::new();
        let mut addresses = HashSet::new();
        nodes.retain(|node| node_ids.insert(node.id) && addresses.insert(node.address));
        nodes.sort_by(|left, right| compare_distance(self.local_node_id, left.id, right.id));
        nodes.truncate(BUCKET_SIZE);
        Ok(FindNodeResult {
            closest_nodes: nodes,
            queried_nodes: 1,
            successful_responses: 1,
        })
    }

    pub async fn find_node_from6(
        &self,
        remote: std::net::SocketAddrV6,
        target: NodeId,
    ) -> Result<KrpcMessage, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::FindNodeFrom6 {
                remote,
                target,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())?
    }

    pub async fn announce_to_node(
        &self,
        info_hash: NodeId,
        peer_port: u16,
        entry: AnnounceToken,
    ) -> Result<CompactNode, AnnounceFailure> {
        let node = entry.node;
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::AnnounceToNode {
                info_hash,
                peer_port,
                entry,
                response,
            })
            .await
            .map_err(|error| AnnounceFailure {
                node,
                kind: AnnounceFailureKind::Io(error.to_string()),
            })?;
        match receiver.await {
            Ok(Ok(())) => Ok(node),
            Ok(Err(kind)) => Err(AnnounceFailure { node, kind }),
            Err(error) => Err(AnnounceFailure {
                node,
                kind: AnnounceFailureKind::Io(error.to_string()),
            }),
        }
    }

    pub async fn announce_to_node6(
        &self,
        info_hash: NodeId,
        peer_port: u16,
        entry: AnnounceToken6,
    ) -> Result<CompactNode6, AnnounceFailure6> {
        let node = entry.node;
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::AnnounceToNode6 {
                info_hash,
                peer_port,
                entry,
                response,
            })
            .await
            .map_err(|error| AnnounceFailure6 {
                node,
                kind: AnnounceFailureKind::Io(error.to_string()),
            })?;
        match receiver.await {
            Ok(Ok(())) => Ok(node),
            Ok(Err(kind)) => Err(AnnounceFailure6 { node, kind }),
            Err(error) => Err(AnnounceFailure6 {
                node,
                kind: AnnounceFailureKind::Io(error.to_string()),
            }),
        }
    }

    pub async fn get_peers_result_from(
        &self,
        remote: SocketAddrV4,
        info_hash: NodeId,
    ) -> Result<GetPeersResult, String> {
        let response = self.get_peers_from(remote, info_hash).await?;
        super::lookup::single_get_peers_result(info_hash, remote, response)
    }

    pub async fn get_peers_two_hop(
        &self,
        seed: CompactNode,
        info_hash: NodeId,
    ) -> Result<GetPeersResult, String> {
        let first = self.get_peers_result_from(seed.address, info_hash).await?;
        let responder_id = first
            .tokens
            .first()
            .map(|token| token.node.id)
            .unwrap_or(seed.id);
        let Some(next) = first
            .closest_nodes
            .iter()
            .copied()
            .find(|node| node.id != responder_id)
        else {
            return Ok(first);
        };
        let second = self.get_peers_result_from(next.address, info_hash).await?;
        Ok(super::lookup::merge_get_peers_results(
            info_hash,
            [first, second],
        ))
    }

    pub async fn get_peers_iterative(
        &self,
        info_hash: NodeId,
        seeds: impl IntoIterator<Item = CompactNode>,
    ) -> GetPeersResult {
        self.get_peers_iterative_streaming(info_hash, seeds, None)
            .await
    }

    async fn get_peers_iterative_streaming(
        &self,
        info_hash: NodeId,
        seeds: impl IntoIterator<Item = CompactNode>,
        peers: Option<&mpsc::Sender<SocketAddr>>,
    ) -> GetPeersResult {
        let mut candidates: HashMap<_, _> = seeds.into_iter().map(|node| (node.id, node)).collect();
        let mut queried = HashSet::new();
        let mut successful_results = Vec::new();
        let mut pending = FuturesUnordered::new();
        loop {
            while pending.len() < GET_PEERS_CONCURRENCY {
                let Some(candidate) =
                    super::lookup::next_lookup_candidate(info_hash, &candidates, &queried)
                else {
                    break;
                };
                queried.insert(candidate.id);
                pending.push(self.get_peers_result_from(candidate.address, info_hash));
            }
            let Some(result) = pending.next().await else {
                break;
            };
            let Ok(result) = result else {
                continue;
            };
            stream_lookup_peers(&result, peers).await;
            for node in &result.closest_nodes {
                candidates.entry(node.id).or_insert(*node);
            }
            successful_results.push(result);
        }
        successful_results.push(GetPeersResult {
            peers: Vec::new(),
            peers6: Vec::new(),
            tokens: Vec::new(),
            tokens6: Vec::new(),
            closest_nodes: candidates.into_values().collect(),
            closest_nodes6: Vec::new(),
            queried_nodes: 0,
        });
        let mut merged = super::lookup::merge_get_peers_results(info_hash, successful_results);
        merged.queried_nodes = queried.len();
        merged
    }

    pub async fn get_peers_iterative6(
        &self,
        info_hash: NodeId,
        seeds: impl IntoIterator<Item = CompactNode6>,
    ) -> GetPeersResult {
        self.get_peers_iterative6_streaming(info_hash, seeds, None)
            .await
    }

    async fn get_peers_iterative6_streaming(
        &self,
        info_hash: NodeId,
        seeds: impl IntoIterator<Item = CompactNode6>,
        peers: Option<&mpsc::Sender<SocketAddr>>,
    ) -> GetPeersResult {
        let mut candidates: HashMap<_, _> = seeds.into_iter().map(|node| (node.id, node)).collect();
        let mut queried = HashSet::new();
        let mut successful_results = Vec::new();
        let mut pending = FuturesUnordered::new();
        loop {
            while pending.len() < GET_PEERS_CONCURRENCY {
                let Some(candidate) =
                    super::lookup::next_lookup_candidate6(info_hash, &candidates, &queried)
                else {
                    break;
                };
                queried.insert(candidate.id);
                pending.push(self.get_peers_from6(candidate.address, info_hash));
            }
            let Some(result) = pending.next().await else {
                break;
            };
            let Ok(result) = result else {
                continue;
            };
            stream_lookup_peers(&result, peers).await;
            for node in &result.closest_nodes6 {
                candidates.entry(node.id).or_insert(*node);
            }
            successful_results.push(result);
        }
        successful_results.push(GetPeersResult {
            peers: Vec::new(),
            peers6: Vec::new(),
            tokens: Vec::new(),
            tokens6: Vec::new(),
            closest_nodes: Vec::new(),
            closest_nodes6: candidates.into_values().collect(),
            queried_nodes: 0,
        });
        let mut merged = super::lookup::merge_get_peers_results(info_hash, successful_results);
        merged.queried_nodes = queried.len();
        merged
    }

    pub async fn find_node_iterative(
        &self,
        target: NodeId,
        seeds: impl IntoIterator<Item = CompactNode>,
    ) -> FindNodeResult {
        let mut candidates: HashMap<_, _> = seeds.into_iter().map(|node| (node.id, node)).collect();
        let mut queried = HashSet::new();
        let mut successful_responses = 0;
        while queried.len() < BUCKET_SIZE
            && let Some(candidate) =
                super::lookup::next_lookup_candidate(target, &candidates, &queried)
        {
            queried.insert(candidate.id);
            let Ok(KrpcMessage::FindNodeResponse { node_id, nodes, .. }) =
                self.find_node_from(candidate.address, target).await
            else {
                continue;
            };
            successful_responses += 1;
            candidates.entry(node_id).or_insert(CompactNode {
                id: node_id,
                address: candidate.address,
            });
            for node in nodes {
                candidates.entry(node.id).or_insert(node);
            }
        }
        let mut closest_nodes: Vec<_> = candidates.into_values().collect();
        closest_nodes.sort_by(|left, right| compare_distance(target, left.id, right.id));
        closest_nodes.truncate(BUCKET_SIZE);
        FindNodeResult {
            closest_nodes,
            queried_nodes: queried.len(),
            successful_responses,
        }
    }

    pub async fn find_node_iterative6(
        &self,
        target: NodeId,
        seeds: impl IntoIterator<Item = CompactNode6>,
    ) -> FindNodeResult6 {
        let mut candidates: HashMap<_, _> = seeds.into_iter().map(|node| (node.id, node)).collect();
        let mut queried = HashSet::new();
        let mut successful_responses = 0;
        while queried.len() < BUCKET_SIZE
            && let Some(candidate) =
                super::lookup::next_lookup_candidate6(target, &candidates, &queried)
        {
            queried.insert(candidate.id);
            let Ok(KrpcMessage::FindNodeResponse {
                node_id, nodes6, ..
            }) = self.find_node_from6(candidate.address, target).await
            else {
                continue;
            };
            successful_responses += 1;
            candidates.entry(node_id).or_insert(CompactNode6 {
                id: node_id,
                address: candidate.address,
            });
            for node in nodes6 {
                candidates.entry(node.id).or_insert(node);
            }
        }
        let mut closest_nodes6: Vec<_> = candidates.into_values().collect();
        closest_nodes6.sort_by(|left, right| compare_distance(target, left.id, right.id));
        closest_nodes6.truncate(BUCKET_SIZE);
        FindNodeResult6 {
            closest_nodes6,
            queried_nodes: queried.len(),
            successful_responses,
        }
    }

    pub async fn node_health(&self, node_id: NodeId) -> Result<Option<NodeHealth>, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::NodeHealth { node_id, response })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())
    }

    pub async fn record_verified_node(
        &self,
        node: CompactNode,
    ) -> Result<RoutingTableInsertResult, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::RecordVerifiedNode { node, response })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())
    }

    pub async fn plan_bucket_refreshes_at(
        &self,
        now_seconds: u64,
    ) -> Result<Vec<BucketRefreshPlan>, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::PlanBucketRefreshes {
                now_seconds,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())
    }

    pub async fn plan_bucket_refreshes6_at(
        &self,
        now_seconds: u64,
    ) -> Result<Vec<BucketRefreshPlan>, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::PlanBucketRefreshes6 {
                now_seconds,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())
    }

    pub async fn routing_health_at(&self, now_seconds: u64) -> Result<RoutingHealth, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::RoutingHealth {
                now_seconds,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())
    }

    pub async fn routing_snapshot_at(
        &self,
        now_seconds: u64,
    ) -> Result<Vec<RoutingNodeSnapshot>, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::RoutingSnapshot {
                now_seconds,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())
    }

    pub async fn routing_seeds(&self, target: NodeId) -> Result<Vec<CompactNode>, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::RoutingSeeds { target, response })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())
    }

    pub async fn routing_snapshot6_at(
        &self,
        now_seconds: u64,
    ) -> Result<Vec<RoutingNodeSnapshot6>, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::RoutingSnapshot6 {
                now_seconds,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())
    }

    pub async fn routing_seeds6(&self, target: NodeId) -> Result<Vec<CompactNode6>, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::RoutingSeeds6 { target, response })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())
    }

    pub async fn refresh_bucket(&self, plan: BucketRefreshPlan) -> Result<FindNodeResult, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::RoutingSeeds {
                target: plan.target,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        let seeds = receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())?;
        let result = self.find_node_iterative(plan.target, seeds).await;
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::RecordBucketRefresh {
                range: plan.range,
                successful_responses: result.successful_responses,
                now_seconds: unix_time_seconds(),
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())?;
        Ok(result)
    }

    pub async fn refresh_bucket6(
        &self,
        plan: BucketRefreshPlan,
    ) -> Result<FindNodeResult6, String> {
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::RoutingSeeds6 {
                target: plan.target,
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        let seeds = receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())?;
        let result = self.find_node_iterative6(plan.target, seeds).await;
        let (response, receiver) = oneshot::channel();
        self.requests
            .send(RuntimeRequest::RecordBucketRefresh6 {
                range: plan.range,
                successful_responses: result.successful_responses,
                now_seconds: unix_time_seconds(),
                response,
            })
            .await
            .map_err(|_| "DHT runtime has stopped".to_owned())?;
        receiver
            .await
            .map_err(|_| "DHT runtime stopped before replying".to_owned())?;
        Ok(result)
    }

    pub async fn refresh_stale_buckets_at(
        &self,
        now_seconds: u64,
    ) -> Result<Vec<BucketRefreshResult>, String> {
        let plans = self.plan_bucket_refreshes_at(now_seconds).await?;
        let mut results = Vec::with_capacity(plans.len());
        for plan in plans {
            let lookup = self.refresh_bucket(plan).await?;
            results.push(BucketRefreshResult { plan, lookup });
        }
        Ok(results)
    }

    pub async fn refresh_stale_buckets6_at(
        &self,
        now_seconds: u64,
    ) -> Result<Vec<BucketRefreshResult6>, String> {
        let plans = self.plan_bucket_refreshes6_at(now_seconds).await?;
        let mut results = Vec::with_capacity(plans.len());
        for plan in plans {
            let lookup = self.refresh_bucket6(plan).await?;
            results.push(BucketRefreshResult6 { plan, lookup });
        }
        Ok(results)
    }

    pub async fn refresh_stale_buckets_both_at(
        &self,
        now_seconds: u64,
    ) -> Result<(Vec<BucketRefreshResult>, Vec<BucketRefreshResult6>), String> {
        let results4 = self.refresh_stale_buckets_at(now_seconds).await?;
        let results6 = self.refresh_stale_buckets6_at(now_seconds).await?;
        Ok((results4, results6))
    }
}

pub fn spawn_dht_runtime(
    socket: UdpSocket,
    local_node_id: NodeId,
    seeds: Vec<CompactNode>,
    query_timeout: Duration,
) -> (DhtRuntimeHandle, JoinHandle<DhtRuntimeState>) {
    spawn_dht_runtime_with_options(
        socket,
        local_node_id,
        seeds,
        query_timeout,
        None,
        Some(BucketRefreshConfig::bep5_default()),
    )
}

pub fn spawn_dht_runtime_with_maintenance(
    socket: UdpSocket,
    local_node_id: NodeId,
    seeds: Vec<CompactNode>,
    query_timeout: Duration,
    maintenance: Option<MaintenanceConfig>,
) -> (DhtRuntimeHandle, JoinHandle<DhtRuntimeState>) {
    spawn_dht_runtime_with_options(
        socket,
        local_node_id,
        seeds,
        query_timeout,
        maintenance,
        None,
    )
}

pub fn spawn_dht_runtime_with_options(
    socket: UdpSocket,
    local_node_id: NodeId,
    seeds: Vec<CompactNode>,
    query_timeout: Duration,
    maintenance: Option<MaintenanceConfig>,
    bucket_refresh: Option<BucketRefreshConfig>,
) -> (DhtRuntimeHandle, JoinHandle<DhtRuntimeState>) {
    spawn_dht_runtime_with_sockets(
        socket,
        None,
        local_node_id,
        seeds,
        Vec::new(),
        query_timeout,
        DhtRuntimeSchedules {
            maintenance,
            bucket_refresh,
        },
    )
}

pub fn spawn_dht_runtime_with_ipv6(
    socket: UdpSocket,
    socket6: UdpSocket,
    local_node_id: NodeId,
    seeds: Vec<CompactNode>,
    query_timeout: Duration,
) -> (DhtRuntimeHandle, JoinHandle<DhtRuntimeState>) {
    spawn_dht_runtime_with_sockets(
        socket,
        Some(socket6),
        local_node_id,
        seeds,
        Vec::new(),
        query_timeout,
        DhtRuntimeSchedules {
            maintenance: None,
            bucket_refresh: Some(BucketRefreshConfig::bep5_default()),
        },
    )
}

pub fn spawn_dht_runtime_with_ipv6_seeds(
    socket: UdpSocket,
    socket6: UdpSocket,
    local_node_id: NodeId,
    seeds: Vec<CompactNode>,
    seeds6: Vec<CompactNode6>,
    query_timeout: Duration,
) -> (DhtRuntimeHandle, JoinHandle<DhtRuntimeState>) {
    spawn_dht_runtime_with_sockets(
        socket,
        Some(socket6),
        local_node_id,
        seeds,
        seeds6,
        query_timeout,
        DhtRuntimeSchedules {
            maintenance: None,
            bucket_refresh: Some(BucketRefreshConfig::bep5_default()),
        },
    )
}

/// Long-lived service node: expire peer announcements and refresh routing even with no downloads.
pub fn spawn_maintained_dht_runtime(
    socket: UdpSocket,
    socket6: Option<UdpSocket>,
    local_node_id: NodeId,
    query_timeout: Duration,
) -> (DhtRuntimeHandle, JoinHandle<DhtRuntimeState>) {
    spawn_dht_runtime_with_sockets(
        socket,
        socket6,
        local_node_id,
        vec![],
        vec![],
        query_timeout,
        DhtRuntimeSchedules {
            maintenance: Some(MaintenanceConfig {
                interval: Duration::from_secs(60),
                peer_ttl: Duration::from_secs(1800),
            }),
            bucket_refresh: Some(BucketRefreshConfig::bep5_default()),
        },
    )
}

fn spawn_dht_runtime_with_sockets(
    socket: UdpSocket,
    socket6: Option<UdpSocket>,
    local_node_id: NodeId,
    seeds: Vec<CompactNode>,
    seeds6: Vec<CompactNode6>,
    query_timeout: Duration,
    schedules: DhtRuntimeSchedules,
) -> (DhtRuntimeHandle, JoinHandle<DhtRuntimeState>) {
    let DhtRuntimeSchedules {
        maintenance,
        bucket_refresh,
    } = schedules;
    let local_address = match socket
        .local_addr()
        .expect("bound DHT UDP socket must have a local address")
    {
        SocketAddr::V4(address) => address,
        SocketAddr::V6(_) => panic!("BEP 5 runtime requires an IPv4 UDP socket"),
    };
    let local_address6 = socket6.as_ref().map(|socket| {
        match socket
            .local_addr()
            .expect("bound BEP 32 UDP socket must have a local address")
        {
            SocketAddr::V6(address) => address,
            SocketAddr::V4(_) => panic!("BEP 32 runtime requires an IPv6 UDP socket"),
        }
    });
    let endpoint = crate::shared_udp::SharedUdp::new(socket);
    let mut datagrams = endpoint
        .subscribe(crate::shared_udp::Protocol::Dht)
        .unwrap();
    let socket = endpoint.socket();
    let mut udp_endpoints = vec![Arc::downgrade(&endpoint)];
    let mut datagrams6 = socket6.map(|socket| {
        let endpoint = crate::shared_udp::SharedUdp::new(socket);
        udp_endpoints.push(Arc::downgrade(&endpoint));
        endpoint
            .subscribe(crate::shared_udp::Protocol::Dht)
            .unwrap()
    });
    let socket6 = datagrams6.as_ref().map(|input| input.endpoint.socket());
    drop(endpoint);
    let (requests, mut receiver) = mpsc::channel::<RuntimeRequest>(16);
    let (observations, _) = broadcast::channel(1024);
    let event_sender = observations.clone();
    let startup_seeds = seeds.clone();
    let handle_seeds = Arc::new(seeds);
    let handle_seeds6 = Arc::new(seeds6);
    let (timeout_events, mut timeout_receiver) = mpsc::unbounded_channel::<ResponseKey>();
    let (runtime_alive, mut runtime_closed) = watch::channel(());
    let task = tokio::spawn(async move {
        let _runtime_alive = runtime_alive;
        let socket6 = socket6;
        let mut routing_table = RoutingTable::new(local_node_id);
        let mut routing_table6 = RoutingTable6::new(local_node_id);
        let mut peer_store = PeerStore::default();
        let mut peer_store6 = PeerStore6::default();
        let mut token_manager = TokenManager::new(unix_time_seconds());
        let mut transactions = TransactionManager::default();
        let mut interval = maintenance.map(|config| {
            let mut interval = tokio::time::interval(config.interval);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            interval
        });
        if let Some(interval) = interval.as_mut() {
            interval.tick().await;
        }
        let mut maintenance_ticks = 0;
        let mut served_queries = 0;
        let mut response_waiters: HashMap<ResponseKey, ResponseWaiter> = HashMap::new();
        let mut pending_maintenance_nodes = HashSet::new();
        let mut receive_buffer = [0; 2048];
        let mut receive_buffer6 = [0; 2048];
        loop {
            tokio::select! {
                biased;
                request = receiver.recv() => {
                    let Some(request) = request else {
                        break;
                    };
                    match request {
                RuntimeRequest::Shutdown => break,
                RuntimeRequest::AnnounceToNode {
                    info_hash,
                    peer_port,
                    entry,
                    response,
                } => {
                    match super::udp::send_registered_query(
                        &socket,
                        &mut transactions,
                        entry.node.address,
                        KrpcMessage::AnnouncePeerQuery {
                            transaction_id: Vec::new(),
                            node_id: local_node_id,
                            info_hash,
                            port: peer_port,
                            implied_port: false,
                            token: entry.token,
                        },
                        query_timeout,
                    )
                    .await
                    {
                        Ok(transaction_id) => {
                            let key = (SocketAddr::V4(entry.node.address), transaction_id);
                            response_waiters.insert(
                                key.clone(),
                                ResponseWaiter::AnnounceCaller {
                                    node_id: entry.node.id,
                                    response,
                                },
                            );
                            let timeout_events = timeout_events.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(query_timeout).await;
                                let _ = timeout_events.send(key);
                            });
                        }
                        Err(error) => {
                            let _ = response
                                .send(Err(AnnounceFailureKind::Io(error.to_string())));
                        }
                    }
                }
                RuntimeRequest::AnnounceToNode6 {
                    info_hash,
                    peer_port,
                    entry,
                    response,
                } => {
                    let Some(socket6) = socket6.as_ref() else {
                        let _ = response.send(Err(AnnounceFailureKind::Io(
                            "DHT runtime has no IPv6 socket".to_owned(),
                        )));
                        continue;
                    };
                    match super::udp::send_registered_query(
                        socket6,
                        &mut transactions,
                        entry.node.address,
                        KrpcMessage::AnnouncePeerQuery {
                            transaction_id: Vec::new(),
                            node_id: local_node_id,
                            info_hash,
                            port: peer_port,
                            implied_port: false,
                            token: entry.token,
                        },
                        query_timeout,
                    )
                    .await
                    {
                        Ok(transaction_id) => {
                            let key = (SocketAddr::V6(entry.node.address), transaction_id);
                            response_waiters.insert(
                                key.clone(),
                                ResponseWaiter::AnnounceCaller {
                                    node_id: entry.node.id,
                                    response,
                                },
                            );
                            let timeout_events = timeout_events.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(query_timeout).await;
                                let _ = timeout_events.send(key);
                            });
                        }
                        Err(error) => {
                            let _ = response
                                .send(Err(AnnounceFailureKind::Io(error.to_string())));
                        }
                    }
                }
                RuntimeRequest::Maintain { response } => {
                    let batch = Arc::new(Mutex::new(MaintenanceBatch {
                        remaining: 0,
                        result: MaintenanceResult::default(),
                        response: Some(response),
                    }));
                    let now_seconds = unix_time_seconds();
                    let mut result = schedule_maintenance(
                        &socket,
                        &mut transactions,
                        &mut routing_table,
                        &mut response_waiters,
                        &mut pending_maintenance_nodes,
                        &timeout_events,
                        local_node_id,
                        query_timeout,
                        now_seconds,
                        Some(batch.clone()),
                    )
                    .await;
                    if let Some(config) = maintenance {
                        result.expired_peers = cleanup_peer_stores(
                            &mut peer_store,
                            &mut peer_store6,
                            now_seconds,
                            config.peer_ttl.as_secs(),
                        );
                    }
                    finish_scheduling_maintenance(&batch, result);
                }
                RuntimeRequest::Ping { remote, response } => {
                    match super::udp::send_registered_query(
                        &socket,
                        &mut transactions,
                        remote,
                        KrpcMessage::PingQuery {
                            transaction_id: Vec::new(),
                            node_id: local_node_id,
                        },
                        query_timeout,
                    )
                    .await
                    {
                        Ok(transaction_id) => {
                            let key = (SocketAddr::V4(remote), transaction_id);
                            response_waiters
                                .insert(key.clone(), ResponseWaiter::PingCaller(response));
                            let timeout_events = timeout_events.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(query_timeout).await;
                                let _ = timeout_events.send(key);
                            });
                        }
                        Err(error) => {
                            let _ = response.send(Err(error.to_string()));
                        }
                    }
                }
                RuntimeRequest::Ping6 { remote, response } => {
                    let Some(socket6) = socket6.as_ref() else {
                        let _ = response.send(Err("DHT runtime has no IPv6 socket".to_owned()));
                        continue;
                    };
                    match super::udp::send_registered_query(
                        socket6,
                        &mut transactions,
                        remote,
                        KrpcMessage::PingQuery {
                            transaction_id: Vec::new(),
                            node_id: local_node_id,
                        },
                        query_timeout,
                    )
                    .await
                    {
                        Ok(transaction_id) => {
                            let key = (SocketAddr::V6(remote), transaction_id);
                            response_waiters
                                .insert(key.clone(), ResponseWaiter::PingCaller(response));
                            let timeout_events = timeout_events.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(query_timeout).await;
                                let _ = timeout_events.send(key);
                            });
                        }
                        Err(error) => {
                            let _ = response.send(Err(error.to_string()));
                        }
                    }
                }
                RuntimeRequest::GetPeersFrom {
                    remote,
                    info_hash,
                    response,
                } => {
                    match super::udp::send_registered_query(
                        &socket,
                        &mut transactions,
                        remote,
                        KrpcMessage::GetPeersQuery {
                            transaction_id: Vec::new(),
                            node_id: local_node_id,
                            info_hash,
                            want: None,
                        },
                        query_timeout,
                    )
                    .await
                    {
                        Ok(transaction_id) => {
                            let key = (SocketAddr::V4(remote), transaction_id);
                            response_waiters
                                .insert(key.clone(), ResponseWaiter::GetPeersCaller(response));
                            let timeout_events = timeout_events.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(query_timeout).await;
                                let _ = timeout_events.send(key);
                            });
                        }
                        Err(error) => {
                            let _ = response.send(Err(error.to_string()));
                        }
                    }
                }
                RuntimeRequest::GetPeersFrom6 {
                    remote,
                    info_hash,
                    response,
                } => {
                    let Some(socket6) = socket6.as_ref() else {
                        let _ = response.send(Err("DHT runtime has no IPv6 socket".to_owned()));
                        continue;
                    };
                    match super::udp::send_registered_query(
                        socket6,
                        &mut transactions,
                        remote,
                        KrpcMessage::GetPeersQuery {
                            transaction_id: Vec::new(),
                            node_id: local_node_id,
                            info_hash,
                            want: Some(NodeWant::IPV6),
                        },
                        query_timeout,
                    )
                    .await
                    {
                        Ok(transaction_id) => {
                            let key = (SocketAddr::V6(remote), transaction_id);
                            response_waiters
                                .insert(key.clone(), ResponseWaiter::GetPeersCaller(response));
                            let timeout_events = timeout_events.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(query_timeout).await;
                                let _ = timeout_events.send(key);
                            });
                        }
                        Err(error) => {
                            let _ = response.send(Err(error.to_string()));
                        }
                    }
                }
                RuntimeRequest::FindNodeFrom {
                    remote,
                    target,
                    response,
                } => {
                    match super::udp::send_registered_query(
                        &socket,
                        &mut transactions,
                        remote,
                        KrpcMessage::FindNodeQuery {
                            transaction_id: Vec::new(),
                            node_id: local_node_id,
                            target,
                            want: None,
                        },
                        query_timeout,
                    )
                    .await
                    {
                        Ok(transaction_id) => {
                            let key = (SocketAddr::V4(remote), transaction_id);
                            response_waiters
                                .insert(key.clone(), ResponseWaiter::FindNodeCaller(response));
                            let timeout_events = timeout_events.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(query_timeout).await;
                                let _ = timeout_events.send(key);
                            });
                        }
                        Err(error) => {
                            let _ = response.send(Err(error.to_string()));
                        }
                    }
                }
                RuntimeRequest::FindNodeFrom6 {
                    remote,
                    target,
                    response,
                } => {
                    let Some(socket6) = socket6.as_ref() else {
                        let _ = response.send(Err("DHT runtime has no IPv6 socket".to_owned()));
                        continue;
                    };
                    match super::udp::send_registered_query(
                        socket6,
                        &mut transactions,
                        remote,
                        KrpcMessage::FindNodeQuery {
                            transaction_id: Vec::new(),
                            node_id: local_node_id,
                            target,
                            want: Some(NodeWant::IPV6),
                        },
                        query_timeout,
                    )
                    .await
                    {
                        Ok(transaction_id) => {
                            let key = (SocketAddr::V6(remote), transaction_id);
                            response_waiters
                                .insert(key.clone(), ResponseWaiter::FindNodeCaller(response));
                            let timeout_events = timeout_events.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(query_timeout).await;
                                let _ = timeout_events.send(key);
                            });
                        }
                        Err(error) => {
                            let _ = response.send(Err(error.to_string()));
                        }
                    }
                }
                RuntimeRequest::NodeHealth { node_id, response } => {
                    let health = routing_table
                        .buckets()
                        .iter()
                        .flat_map(|bucket| bucket.nodes())
                        .find(|node| node.id == node_id)
                        .map(|node| node.health_at(unix_time_seconds()));
                    let _ = response.send(health);
                }
                RuntimeRequest::RecordVerifiedNode { node, response } => {
                    let result = routing_table.record_response_from(
                        node.id,
                        node.address,
                        unix_time_seconds(),
                    );
                    let _ = response.send(result);
                }
                RuntimeRequest::PlanBucketRefreshes {
                    now_seconds,
                    response,
                } => {
                    let plans = routing_table
                        .plan_stale_bucket_refreshes(now_seconds, rand::random::<[u8; 20]>);
                    let _ = response.send(plans);
                }
                RuntimeRequest::PlanBucketRefreshes6 {
                    now_seconds,
                    response,
                } => {
                    let plans = routing_table6
                        .plan_stale_bucket_refreshes(now_seconds, rand::random::<[u8; 20]>);
                    let _ = response.send(plans);
                }
                RuntimeRequest::RecordBucketRefresh {
                    range,
                    successful_responses,
                    now_seconds,
                    response,
                } => {
                    let recorded = routing_table.record_bucket_refresh(
                        range,
                        successful_responses,
                        now_seconds,
                    );
                    let _ = response.send(recorded);
                }
                RuntimeRequest::RecordBucketRefresh6 {
                    range,
                    successful_responses,
                    now_seconds,
                    response,
                } => {
                    let recorded = routing_table6.record_bucket_refresh(
                        range,
                        successful_responses,
                        now_seconds,
                    );
                    let _ = response.send(recorded);
                }
                RuntimeRequest::RoutingSeeds { target, response } => {
                    let seeds = routing_table
                        .closest_good_nodes(target, unix_time_seconds())
                        .into_iter()
                        .map(|node| CompactNode {
                            id: node.id,
                            address: node.address,
                        })
                        .collect();
                    let _ = response.send(seeds);
                }
                RuntimeRequest::RoutingSeeds6 { target, response } => {
                    let seeds = routing_table6
                        .closest_good_nodes(target, unix_time_seconds())
                        .into_iter()
                        .map(|node| CompactNode6 {
                            id: node.id,
                            address: node.address,
                        })
                        .collect();
                    let _ = response.send(seeds);
                }
                RuntimeRequest::RoutingHealth { now_seconds, response } => {
                    let last_response_at = routing_table.buckets().iter().flat_map(|bucket| bucket.nodes())
                        .filter_map(|node| node.last_responded_at)
                        .chain(routing_table6.buckets().iter().flat_map(|bucket| bucket.nodes())
                            .filter_map(|node| node.last_responded_at)).max();
                    let _ = response.send(RoutingHealth {
                        good_nodes: routing_table.good_nodes(now_seconds).len() + routing_table6.good_nodes(now_seconds).len(),
                        last_response_at,
                    });
                }
                RuntimeRequest::RoutingSnapshot {
                    now_seconds,
                    response,
                } => {
                    let snapshot = unique_routing_snapshot(&routing_table, now_seconds);
                    let _ = response.send(snapshot);
                }
                RuntimeRequest::RoutingSnapshot6 {
                    now_seconds,
                    response,
                } => {
                    let snapshot = unique_routing_snapshot6(&routing_table6, now_seconds);
                    let _ = response.send(snapshot);
                }
                    }
                }
                _ = wait_for_maintenance_tick(&mut interval) => {
                    let now_seconds = unix_time_seconds();
                    schedule_maintenance(
                        &socket,
                        &mut transactions,
                        &mut routing_table,
                        &mut response_waiters,
                        &mut pending_maintenance_nodes,
                        &timeout_events,
                        local_node_id,
                        query_timeout,
                        now_seconds,
                        None,
                    )
                    .await;
                    if let Some(config) = maintenance {
                        cleanup_peer_stores(
                            &mut peer_store,
                            &mut peer_store6,
                            now_seconds,
                            config.peer_ttl.as_secs(),
                        );
                    }
                    maintenance_ticks += 1;
                }
                received = datagrams.recv_from(&mut receive_buffer) => {
                    let Ok((size, SocketAddr::V4(source))) = received else {
                        continue;
                    };
                    let incoming = classify_incoming_datagram(
                        &receive_buffer[..size],
                        source,
                        &mut transactions,
                        unix_time_seconds(),
                    );
                    if let Some(event) = observe(&incoming, source.into(), &mut token_manager, unix_time_seconds()) { let _ = event_sender.send(event); }
                    match incoming {
                        IncomingKrpc::MatchedResponse(response) => {
                            let key = (
                                SocketAddr::V4(source),
                                response.transaction_id().to_vec(),
                            );
                            if let Some(waiter) = response_waiters.remove(&key) {
                                match waiter {
                                    ResponseWaiter::PingCaller(waiter) => {
                                        let _ = waiter.send(Ok(response));
                                    }
                                    ResponseWaiter::GetPeersCaller(waiter) => match &response {
                                        KrpcMessage::GetPeersResponseNodes { node_id, .. }
                                        | KrpcMessage::GetPeersResponseValues { node_id, .. } => {
                                            routing_table.record_response_from(
                                                *node_id,
                                                source,
                                                unix_time_seconds(),
                                            );
                                            let _ = waiter.send(Ok(response));
                                        }
                                        KrpcMessage::Error { .. } => {
                                            let _ = waiter.send(Ok(response));
                                        }
                                        _ => {
                                            let _ = waiter.send(Err(
                                                "unexpected response to get_peers".to_owned(),
                                            ));
                                        }
                                    },
                                    ResponseWaiter::FindNodeCaller(waiter) => match &response {
                                        KrpcMessage::FindNodeResponse { node_id, .. } => {
                                            routing_table.record_response_from(
                                                *node_id,
                                                source,
                                                unix_time_seconds(),
                                            );
                                            let _ = waiter.send(Ok(response));
                                        }
                                        KrpcMessage::Error { .. } => {
                                            let _ = waiter.send(Ok(response));
                                        }
                                        _ => {
                                            let _ = waiter.send(Err(
                                                "unexpected response to find_node".to_owned(),
                                            ));
                                        }
                                    },
                                    ResponseWaiter::AnnounceCaller {
                                        node_id: expected_node_id,
                                        response: waiter,
                                    } => {
                                        let result = match response {
                                            KrpcMessage::PingResponse { node_id, .. }
                                                if node_id == expected_node_id =>
                                            {
                                                Ok(())
                                            }
                                            KrpcMessage::Error { code, .. } => {
                                                Err(AnnounceFailureKind::Krpc(code))
                                            }
                                            _ => Err(AnnounceFailureKind::UnexpectedResponse),
                                        };
                                        let _ = waiter.send(result);
                                    }
                                    ResponseWaiter::Maintenance {
                                        node_id: expected_node_id,
                                        batch,
                                    } => {
                                        pending_maintenance_nodes.remove(&expected_node_id);
                                        let responded = matches!(
                                            response,
                                            KrpcMessage::PingResponse { node_id, .. }
                                                if node_id == expected_node_id
                                        );
                                        if responded {
                                            routing_table.record_response(
                                                expected_node_id,
                                                unix_time_seconds(),
                                            );
                                        } else {
                                            routing_table.record_query_failure(expected_node_id);
                                        }
                                        finish_maintenance_ping(batch, responded);
                                    }
                                }
                            }
                        }
                        incoming => {
                            if serve_classified_incoming(
                                &socket,
                                incoming,
                                source,
                                IncomingQueryContext {
                                    routing_table: &mut routing_table,
                                    peer_store: &mut peer_store,
                                    token_manager: &mut token_manager,
                                    local_node_id,
                                    now_seconds: unix_time_seconds(),
                                },
                            )
                            .await
                            {
                                served_queries += 1;
                            }
                        }
                    }
                }
                received = receive_optional_datagram(datagrams6.as_mut(), &mut receive_buffer6) => {
                    let Some((size, SocketAddr::V6(source))) = received else {
                        continue;
                    };
                    let incoming = classify_incoming_datagram(
                        &receive_buffer6[..size],
                        source,
                        &mut transactions,
                        unix_time_seconds(),
                    );
                    if let Some(event) = observe(&incoming, source.into(), &mut token_manager, unix_time_seconds()) { let _ = event_sender.send(event); }
                    match incoming {
                        IncomingKrpc::MatchedResponse(response) => {
                            let key = (
                                SocketAddr::V6(source),
                                response.transaction_id().to_vec(),
                            );
                            if let Some(waiter) = response_waiters.remove(&key) {
                                match waiter {
                                    ResponseWaiter::PingCaller(waiter) => {
                                        if let KrpcMessage::PingResponse { node_id, .. } = &response {
                                            routing_table6.record_response_from(
                                                *node_id,
                                                source,
                                                unix_time_seconds(),
                                            );
                                        }
                                        let _ = waiter.send(Ok(response));
                                    }
                                    ResponseWaiter::GetPeersCaller(waiter) => match response {
                                        response @ (KrpcMessage::GetPeersResponseNodes {
                                            node_id,
                                            ..
                                        }
                                        | KrpcMessage::GetPeersResponseValues {
                                            node_id,
                                            ..
                                        }) => {
                                            routing_table6.record_response_from(
                                                node_id,
                                                source,
                                                unix_time_seconds(),
                                            );
                                            let _ = waiter.send(Ok(response));
                                        }
                                        response @ KrpcMessage::Error { .. } => {
                                            let _ = waiter.send(Ok(response));
                                        }
                                        _ => {
                                            let _ = waiter.send(Err(
                                                "unexpected response to IPv6 get_peers".to_owned(),
                                            ));
                                        }
                                    },
                                    ResponseWaiter::FindNodeCaller(waiter) => match response {
                                        response @ KrpcMessage::FindNodeResponse {
                                            node_id,
                                            ..
                                        } => {
                                            routing_table6.record_response_from(
                                                node_id,
                                                source,
                                                unix_time_seconds(),
                                            );
                                            let _ = waiter.send(Ok(response));
                                        }
                                        response @ KrpcMessage::Error { .. } => {
                                            let _ = waiter.send(Ok(response));
                                        }
                                        _ => {
                                            let _ = waiter.send(Err(
                                                "unexpected response to IPv6 find_node".to_owned(),
                                            ));
                                        }
                                    },
                                    ResponseWaiter::AnnounceCaller {
                                        node_id: expected_node_id,
                                        response: waiter,
                                    } => {
                                        let result = match response {
                                            KrpcMessage::PingResponse { node_id, .. }
                                                if node_id == expected_node_id =>
                                            {
                                                Ok(())
                                            }
                                            KrpcMessage::Error { code, .. } => {
                                                Err(AnnounceFailureKind::Krpc(code))
                                            }
                                            _ => Err(AnnounceFailureKind::UnexpectedResponse),
                                        };
                                        let _ = waiter.send(result);
                                    }
                                    _ => {}
                                }
                            }
                        }
                        IncomingKrpc::Query(KrpcMessage::PingQuery {
                            transaction_id,
                            node_id,
                        }) => {
                            routing_table6.record_query(
                                node_id,
                                source,
                                unix_time_seconds(),
                            );
                            let response = KrpcMessage::PingResponse {
                                transaction_id,
                                node_id: local_node_id,
                            };
                            let Ok(encoded) = response.encode() else {
                                continue;
                            };
                            let Some(socket6) = socket6.as_ref() else {
                                continue;
                            };
                            if socket6.send_to(&encoded, source).await.is_ok() {
                                served_queries += 1;
                            }
                        }
                        IncomingKrpc::Query(KrpcMessage::FindNodeQuery {
                            transaction_id,
                            node_id,
                            target,
                            ..
                        }) => {
                            let now_seconds = unix_time_seconds();
                            routing_table6.record_query(node_id, source, now_seconds);
                            let nodes6 = routing_table6
                                .closest_good_nodes(target, now_seconds)
                                .into_iter()
                                .map(|node| CompactNode6 {
                                    id: node.id,
                                    address: node.address,
                                })
                                .collect();
                            let response = KrpcMessage::FindNodeResponse {
                                transaction_id,
                                node_id: local_node_id,
                                families: NodeWant::IPV6,
                                nodes: Vec::new(),
                                nodes6,
                            };
                            let Ok(encoded) = response.encode() else {
                                continue;
                            };
                            let Some(socket6) = socket6.as_ref() else {
                                continue;
                            };
                            if socket6.send_to(&encoded, source).await.is_ok() {
                                served_queries += 1;
                            }
                        }
                        IncomingKrpc::Query(KrpcMessage::GetPeersQuery {
                            transaction_id,
                            node_id,
                            info_hash,
                            ..
                        }) => {
                            let now_seconds = unix_time_seconds();
                            routing_table6.record_query(node_id, source, now_seconds);
                            let token = token_manager
                                .issue(std::net::IpAddr::V6(*source.ip()), now_seconds)
                                .to_vec();
                            let peers6 = peer_store6.peers(info_hash);
                            let response = if peers6.is_empty() {
                                let nodes6 = routing_table6
                                    .closest_good_nodes(info_hash, now_seconds)
                                    .into_iter()
                                    .map(|node| CompactNode6 {
                                        id: node.id,
                                        address: node.address,
                                    })
                                    .collect();
                                KrpcMessage::GetPeersResponseNodes {
                                    transaction_id,
                                    node_id: local_node_id,
                                    token,
                                    families: NodeWant::IPV6,
                                    nodes: Vec::new(),
                                    nodes6,
                                }
                            } else {
                                KrpcMessage::GetPeersResponseValues {
                                    transaction_id,
                                    node_id: local_node_id,
                                    token,
                                    values: Vec::new(),
                                    values6: peers6.to_vec(),
                                }
                            };
                            let Ok(encoded) = response.encode() else {
                                continue;
                            };
                            let Some(socket6) = socket6.as_ref() else {
                                continue;
                            };
                            if socket6.send_to(&encoded, source).await.is_ok() {
                                served_queries += 1;
                            }
                        }
                        IncomingKrpc::Query(message @ KrpcMessage::AnnouncePeerQuery {
                            node_id, ..
                        }) => {
                            let now_seconds = unix_time_seconds();
                            routing_table6.record_query(node_id, source, now_seconds);
                            let transaction_id = message.transaction_id().to_vec();
                            let response = match peer_store6.handle_announce(
                                &message,
                                source,
                                &mut token_manager,
                                now_seconds,
                            ) {
                                Ok(()) => KrpcMessage::announce_peer_response(
                                    transaction_id,
                                    local_node_id,
                                ),
                                Err(_) => KrpcMessage::Error {
                                    transaction_id,
                                    code: KrpcErrorCode::Protocol,
                                    message: "invalid announce_peer token".to_owned(),
                                },
                            };
                            let Ok(encoded) = response.encode() else {
                                continue;
                            };
                            let Some(socket6) = socket6.as_ref() else {
                                continue;
                            };
                            if socket6.send_to(&encoded, source).await.is_ok() {
                                served_queries += 1;
                            }
                        }
                        _ => {}
                    }
                }
                Some((remote, transaction_id)) = timeout_receiver.recv() => {
                    let key = (remote, transaction_id);
                    if let Some(waiter) = response_waiters.remove(&key) {
                        transactions.cancel(key.0, &key.1);
                        match waiter {
                            ResponseWaiter::PingCaller(waiter)
                            | ResponseWaiter::GetPeersCaller(waiter)
                            | ResponseWaiter::FindNodeCaller(waiter) => {
                                let _ = waiter.send(Err("DHT query timed out".to_owned()));
                            }
                            ResponseWaiter::AnnounceCaller {
                                response: waiter, ..
                            } => {
                                let _ = waiter.send(Err(AnnounceFailureKind::TimedOut));
                            }
                            ResponseWaiter::Maintenance { node_id, batch } => {
                                pending_maintenance_nodes.remove(&node_id);
                                routing_table.record_query_failure(node_id);
                                finish_maintenance_ping(batch, false);
                            }
                        }
                    }
                }
            }
        }
        drop(socket6);
        DhtRuntimeState {
            routing_table,
            routing_table6,
            peer_store,
            peer_store6,
            token_manager,
            transactions,
            maintenance_ticks,
            served_queries,
            pending_response_waiters: response_waiters.len(),
        }
    });
    let handle = DhtRuntimeHandle {
        shared_owner: None,
        udp_endpoints,
        observations: observations.clone(),
        requests,
        seeds: handle_seeds,
        seeds6: handle_seeds6,
        local_node_id,
        local_address,
        local_address6,
    };
    if !startup_seeds.is_empty() {
        let startup_handle = handle.clone();
        tokio::spawn(async move {
            startup_handle
                .find_node_iterative(local_node_id, startup_seeds)
                .await;
        });
    }
    if let Some(config) = bucket_refresh {
        assert!(
            !config.interval.is_zero(),
            "bucket refresh interval must be positive"
        );
        let weak_requests = handle.requests.downgrade();
        let driver_endpoints = handle.udp_endpoints.clone();
        let driver_seeds = handle.seeds.clone();
        let driver_seeds6 = handle.seeds6.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(config.interval);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            interval.tick().await;
            loop {
                tokio::select! { _=runtime_closed.changed()=>break, _=interval.tick()=>{} }
                let Some(requests) = weak_requests.upgrade() else {
                    break;
                };
                let driver_handle = DhtRuntimeHandle {
                    shared_owner: None,
                    udp_endpoints: driver_endpoints.clone(),
                    observations: observations.clone(),
                    requests,
                    seeds: driver_seeds.clone(),
                    seeds6: driver_seeds6.clone(),
                    local_node_id,
                    local_address,
                    local_address6,
                };
                if driver_handle
                    .refresh_stale_buckets_both_at(unix_time_seconds())
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
    }
    (handle, task)
}

fn unique_routing_snapshot(table: &RoutingTable, now: u64) -> Vec<RoutingNodeSnapshot> {
    let mut nodes = table.good_nodes(now);
    // A verified endpoint may rotate node IDs while the older ID is still good.
    // Persist only the most recently responding identity for each endpoint.
    nodes.sort_by_key(|node| (std::cmp::Reverse(node.last_responded_at), node.id));
    let mut addresses = std::collections::HashSet::new();
    nodes
        .into_iter()
        .filter(|node| addresses.insert(node.address))
        .map(|node| RoutingNodeSnapshot {
            id: node.id,
            address: node.address,
        })
        .collect()
}

fn unique_routing_snapshot6(table: &RoutingTable6, now: u64) -> Vec<RoutingNodeSnapshot6> {
    let mut nodes = table.good_nodes(now);
    // A verified endpoint may rotate node IDs while the older ID is still good.
    // Persist only the most recently responding identity for each endpoint.
    nodes.sort_by_key(|node| (std::cmp::Reverse(node.last_responded_at), node.id));
    let mut addresses = std::collections::HashSet::new();
    nodes
        .into_iter()
        .filter(|node| addresses.insert(node.address))
        .map(|node| RoutingNodeSnapshot6 {
            id: node.id,
            address: node.address,
        })
        .collect()
}

struct IncomingQueryContext<'a> {
    routing_table: &'a mut RoutingTable,
    peer_store: &'a mut PeerStore,
    token_manager: &'a mut TokenManager,
    local_node_id: NodeId,
    now_seconds: u64,
}

#[cfg(test)]
async fn serve_incoming_query(
    socket: &UdpSocket,
    encoded: &[u8],
    source: SocketAddrV4,
    transactions: &mut TransactionManager,
    context: IncomingQueryContext<'_>,
) -> bool {
    let incoming = classify_incoming_datagram(encoded, source, transactions, context.now_seconds);
    serve_classified_incoming(socket, incoming, source, context).await
}

async fn serve_classified_incoming(
    socket: &UdpSocket,
    incoming: IncomingKrpc,
    source: SocketAddrV4,
    context: IncomingQueryContext<'_>,
) -> bool {
    let IncomingQueryContext {
        routing_table,
        peer_store,
        token_manager,
        local_node_id,
        now_seconds,
    } = context;
    let query = match incoming {
        IncomingKrpc::Query(query) => query,
        IncomingKrpc::Error(response) => {
            let Ok(response) = response.encode() else {
                return false;
            };
            return socket.send_to(&response, source).await.is_ok();
        }
        IncomingKrpc::MatchedResponse(_) | IncomingKrpc::Ignored => return false,
    };
    let remote_node_id = match &query {
        KrpcMessage::PingQuery { node_id, .. }
        | KrpcMessage::FindNodeQuery { node_id, .. }
        | KrpcMessage::GetPeersQuery { node_id, .. }
        | KrpcMessage::AnnouncePeerQuery { node_id, .. } => *node_id,
        _ => unreachable!("classifier only returns query variants"),
    };
    routing_table.record_query(remote_node_id, source, now_seconds);
    let response = match query {
        KrpcMessage::PingQuery { transaction_id, .. } => KrpcMessage::PingResponse {
            transaction_id,
            node_id: local_node_id,
        },
        KrpcMessage::FindNodeQuery {
            transaction_id,
            target,
            want,
            ..
        } => KrpcMessage::find_node_response(
            transaction_id,
            local_node_id,
            target,
            want.unwrap_or(NodeWant::IPV4),
            routing_table,
            now_seconds,
        ),
        query @ KrpcMessage::GetPeersQuery { .. } => peer_store
            .handle_get_peers(
                &query,
                source,
                local_node_id,
                routing_table,
                token_manager,
                now_seconds,
            )
            .expect("get_peers query must be accepted by its handler"),
        query @ KrpcMessage::AnnouncePeerQuery { .. } => {
            let transaction_id = query.transaction_id().to_vec();
            match peer_store.handle_announce(&query, source, token_manager, now_seconds) {
                Ok(()) => KrpcMessage::announce_peer_response(transaction_id, local_node_id),
                Err(_) => KrpcMessage::Error {
                    transaction_id,
                    code: KrpcErrorCode::Protocol,
                    message: "invalid announce_peer token".to_owned(),
                },
            }
        }
        _ => return false,
    };
    let Ok(response) = response.encode() else {
        return false;
    };
    socket.send_to(&response, source).await.is_ok()
}

async fn wait_for_maintenance_tick(interval: &mut Option<Interval>) {
    match interval {
        Some(interval) => {
            interval.tick().await;
        }
        None => std::future::pending().await,
    }
}

async fn receive_optional_datagram(
    socket: Option<&mut crate::shared_udp::DatagramReceiver>,
    buffer: &mut [u8],
) -> Option<(usize, SocketAddr)> {
    match socket {
        Some(socket) => socket.recv_from(buffer).await.ok(),
        None => std::future::pending().await,
    }
}

// Keep independently owned actor state as short, explicit borrows across this
// scheduling call instead of hiding multiple mutable borrows in a context bag.
#[allow(clippy::too_many_arguments)]
async fn schedule_maintenance(
    socket: &UdpSocket,
    transactions: &mut TransactionManager,
    routing_table: &mut RoutingTable,
    response_waiters: &mut HashMap<ResponseKey, ResponseWaiter>,
    pending_nodes: &mut HashSet<NodeId>,
    timeout_events: &mpsc::UnboundedSender<ResponseKey>,
    local_node_id: NodeId,
    query_timeout: Duration,
    now_seconds: u64,
    batch: Option<Arc<Mutex<MaintenanceBatch>>>,
) -> MaintenanceResult {
    let nodes = routing_table.questionable_nodes(now_seconds);
    let mut result = MaintenanceResult::default();
    for node in nodes {
        if pending_nodes.contains(&node.id) {
            continue;
        }
        result.pinged += 1;
        match super::udp::send_registered_query(
            socket,
            transactions,
            node.address,
            KrpcMessage::PingQuery {
                transaction_id: Vec::new(),
                node_id: local_node_id,
            },
            query_timeout,
        )
        .await
        {
            Ok(transaction_id) => {
                let key = (SocketAddr::V4(node.address), transaction_id);
                response_waiters.insert(
                    key.clone(),
                    ResponseWaiter::Maintenance {
                        node_id: node.id,
                        batch: batch.clone(),
                    },
                );
                if let Some(batch) = &batch {
                    batch.lock().unwrap().remaining += 1;
                }
                pending_nodes.insert(node.id);
                let timeout_events = timeout_events.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(query_timeout).await;
                    let _ = timeout_events.send(key);
                });
            }
            Err(_) => {
                routing_table.record_query_failure(node.id);
                result.failed += 1;
            }
        }
    }
    result
}

fn cleanup_peer_stores(
    peer_store: &mut PeerStore,
    peer_store6: &mut PeerStore6,
    now_seconds: u64,
    ttl_seconds: u64,
) -> usize {
    peer_store.cleanup_expired(now_seconds, ttl_seconds)
        + peer_store6.cleanup_expired(now_seconds, ttl_seconds)
}

fn finish_scheduling_maintenance(
    batch: &Arc<Mutex<MaintenanceBatch>>,
    scheduled: MaintenanceResult,
) {
    let mut batch = batch.lock().unwrap();
    batch.result.pinged += scheduled.pinged;
    batch.result.failed += scheduled.failed;
    batch.result.expired_peers += scheduled.expired_peers;
    if batch.remaining == 0
        && let Some(response) = batch.response.take()
    {
        let _ = response.send(batch.result);
    }
}

fn finish_maintenance_ping(batch: Option<Arc<Mutex<MaintenanceBatch>>>, responded: bool) {
    let Some(batch) = batch else {
        return;
    };
    let mut batch = batch.lock().unwrap();
    if responded {
        batch.result.responded += 1;
    } else {
        batch.result.failed += 1;
    }
    batch.remaining -= 1;
    if batch.remaining == 0
        && let Some(response) = batch.response.take()
    {
        let _ = response.send(batch.result);
    }
}

fn unix_time_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    #[test]
    fn routing_cache_snapshot_keeps_latest_identity_per_endpoint() {
        let address = "192.0.2.1:6881".parse().unwrap();
        let mut table = super::RoutingTable::new([0; 20]);
        table.record_response_from([1; 20], address, 10);
        table.record_response_from([2; 20], address, 11);
        assert_eq!(table.good_nodes(11).len(), 2);
        assert_eq!(
            super::unique_routing_snapshot(&table, 11),
            vec![super::RoutingNodeSnapshot {
                id: [2; 20],
                address
            }]
        );
        let address = "[2001:db8::1]:6881".parse().unwrap();
        let mut table = super::RoutingTable6::new([0; 20]);
        table.record_response_from([1; 20], address, 10);
        table.record_response_from([2; 20], address, 11);
        assert_eq!(table.good_nodes(11).len(), 2);
        assert_eq!(
            super::unique_routing_snapshot6(&table, 11),
            vec![super::RoutingNodeSnapshot6 {
                id: [2; 20],
                address
            }]
        );
    }

    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

    use super::*;
    use crate::dht::krpc::KrpcMessage;
    use crate::dht::routing::{GOOD_NODE_WINDOW_SECONDS, NodeHealth};
    use crate::dht::token::TokenManager;

    #[test]
    fn maintenance_ping_sends_summary_only_after_last_result() {
        let (response, mut result) = oneshot::channel();
        let batch = Arc::new(Mutex::new(MaintenanceBatch {
            remaining: 2,
            result: MaintenanceResult {
                pinged: 2,
                ..MaintenanceResult::default()
            },
            response: Some(response),
        }));

        finish_maintenance_ping(Some(batch.clone()), true);
        assert!(matches!(
            result.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        finish_maintenance_ping(Some(batch), false);
        assert_eq!(
            result.try_recv().unwrap(),
            MaintenanceResult {
                pinged: 2,
                responded: 1,
                failed: 1,
                expired_peers: 0,
            }
        );
    }

    #[test]
    fn bep5_bucket_refresh_config_uses_routing_stale_window() {
        assert_eq!(
            BucketRefreshConfig::bep5_default().interval,
            Duration::from_secs(BUCKET_REFRESH_INTERVAL_SECONDS)
        );
    }

    #[tokio::test]
    async fn runtime_handle_exposes_bound_ipv4_udp_address_across_clones() {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let expected = match socket.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let (handle, runtime) =
            spawn_dht_runtime(socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let cloned = handle.clone();

        assert_eq!(handle.local_address(), expected);
        assert_eq!(cloned.local_address(), expected);
        assert_eq!(handle.local_address6(), None);
        assert_eq!(cloned.local_address6(), None);

        drop(handle);
        drop(cloned);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn runtime_can_own_ipv4_and_ipv6_sockets_across_clones() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(expected6) = socket6.local_addr().unwrap() else {
            unreachable!();
        };
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let cloned = handle.clone();

        assert_eq!(handle.local_address6(), Some(expected6));
        assert_eq!(cloned.local_address6(), Some(expected6));

        drop(handle);
        drop(cloned);
        tokio::time::timeout(Duration::from_secs(1), runtime)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn actor_ipv6_ping_waiter_ignores_wrong_source_then_accepts_target() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let target = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(target_address) = target.local_addr().unwrap() else {
            unreachable!();
        };
        let rogue = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let mock = tokio::spawn(async move {
            let mut request = [0; 2048];
            let (size, actor_source) = target.recv_from(&mut request).await.unwrap();
            let query = KrpcMessage::decode(&request[..size]).unwrap();
            assert!(matches!(
                query,
                KrpcMessage::PingQuery { node_id, .. } if node_id == [1; 20]
            ));
            let response = KrpcMessage::PingResponse {
                transaction_id: query.transaction_id().to_vec(),
                node_id: [2; 20],
            }
            .encode()
            .unwrap();
            rogue.send_to(&response, actor_source).await.unwrap();
            target.send_to(&response, actor_source).await.unwrap();
        });

        let response = handle.ping6(target_address).await.unwrap();

        mock.await.unwrap();
        assert!(matches!(
            response,
            KrpcMessage::PingResponse { node_id, .. } if node_id == [2; 20]
        ));
        drop(handle);
        assert_eq!(runtime.await.unwrap().pending_response_waiters, 0);
    }

    #[tokio::test]
    async fn actor_ipv6_get_peers_uses_n6_waiter_and_converts_values_and_token() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let target = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(target_address) = target.local_addr().unwrap() else {
            unreachable!();
        };
        let peer = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0);
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let mock = tokio::spawn(async move {
            let mut request = [0; 2048];
            let (size, actor_source) = target.recv_from(&mut request).await.unwrap();
            let query = KrpcMessage::decode(&request[..size]).unwrap();
            assert!(matches!(
                query,
                KrpcMessage::GetPeersQuery {
                    node_id,
                    info_hash,
                    want: Some(NodeWant::IPV6),
                    ..
                } if node_id == [1; 20] && info_hash == [3; 20]
            ));
            target
                .send_to(
                    &KrpcMessage::GetPeersResponseValues {
                        transaction_id: query.transaction_id().to_vec(),
                        node_id: [2; 20],
                        token: b"token6".to_vec(),
                        values: Vec::new(),
                        values6: vec![peer],
                    }
                    .encode()
                    .unwrap(),
                    actor_source,
                )
                .await
                .unwrap();
        });

        let result = handle
            .get_peers_from6(target_address, [3; 20])
            .await
            .unwrap();

        mock.await.unwrap();
        assert_eq!(result.peers6, [peer]);
        assert_eq!(result.tokens6.len(), 1);
        assert_eq!(result.tokens6[0].node.address, target_address);
        assert_eq!(result.tokens6[0].token, b"token6");
        drop(handle);
        assert_eq!(runtime.await.unwrap().pending_response_waiters, 0);
    }

    #[tokio::test]
    async fn actor_ipv6_get_peers_rejects_an_unexpected_response_type() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let target = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(target_address) = target.local_addr().unwrap() else {
            unreachable!();
        };
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let mock = tokio::spawn(async move {
            let mut request = [0; 2048];
            let (size, actor_source) = target.recv_from(&mut request).await.unwrap();
            let query = KrpcMessage::decode(&request[..size]).unwrap();
            target
                .send_to(
                    &KrpcMessage::PingResponse {
                        transaction_id: query.transaction_id().to_vec(),
                        node_id: [2; 20],
                    }
                    .encode()
                    .unwrap(),
                    actor_source,
                )
                .await
                .unwrap();
        });

        let error = handle
            .get_peers_from6(target_address, [3; 20])
            .await
            .unwrap_err();

        mock.await.unwrap();
        assert_eq!(error, "unexpected response to IPv6 get_peers");
        drop(handle);
        assert_eq!(runtime.await.unwrap().pending_response_waiters, 0);
    }

    #[tokio::test]
    async fn actor_ipv6_iterative_get_peers_follows_closer_node_and_merges_results() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let first_server = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let second_server = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let node = |distance, socket: &UdpSocket| {
            let mut id = [0; 20];
            id[19] = distance;
            CompactNode6 {
                id,
                address: match socket.local_addr().unwrap() {
                    SocketAddr::V6(address) => address,
                    SocketAddr::V4(_) => unreachable!(),
                },
            }
        };
        let first = node(8, &first_server);
        let second = node(2, &second_server);
        let peer = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0);
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let lookup_handle = handle.clone();
        let waiting =
            tokio::spawn(async move { lookup_handle.get_peers_iterative6([0; 20], [first]).await });
        let mut request = [0; 2048];

        let (size, actor_source) = first_server.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        assert!(matches!(
            query,
            KrpcMessage::GetPeersQuery {
                want: Some(NodeWant::IPV6),
                ..
            }
        ));
        first_server
            .send_to(
                &KrpcMessage::GetPeersResponseNodes {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: first.id,
                    token: b"first".to_vec(),
                    families: NodeWant::IPV6,
                    nodes: Vec::new(),
                    nodes6: vec![second],
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        let (size, actor_source) = second_server.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        second_server
            .send_to(
                &KrpcMessage::GetPeersResponseValues {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: second.id,
                    token: b"second".to_vec(),
                    values: Vec::new(),
                    values6: vec![peer],
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let result = waiting.await.unwrap();
        assert_eq!(result.peers6, [peer]);
        assert_eq!(result.queried_nodes, 2);
        assert_eq!(result.closest_nodes6, [second, first]);
        assert_eq!(
            result
                .tokens6
                .iter()
                .map(|token| (token.node, token.token.as_slice()))
                .collect::<Vec<_>>(),
            [(second, b"second".as_slice()), (first, b"first".as_slice())]
        );
        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn actor_ipv6_iterative_get_peers_continues_after_timeout() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let silent_server = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let responding_server = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let node = |distance, socket: &UdpSocket| {
            let mut id = [0; 20];
            id[19] = distance;
            CompactNode6 {
                id,
                address: match socket.local_addr().unwrap() {
                    SocketAddr::V6(address) => address,
                    SocketAddr::V4(_) => unreachable!(),
                },
            }
        };
        let silent = node(1, &silent_server);
        let responding = node(2, &responding_server);
        let peer = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0);
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_millis(20),
        );
        let lookup_handle = handle.clone();
        let waiting = tokio::spawn(async move {
            lookup_handle
                .get_peers_iterative6([0; 20], [silent, responding])
                .await
        });
        let mut request = [0; 2048];

        silent_server.recv_from(&mut request).await.unwrap();
        let (size, actor_source) = tokio::time::timeout(
            Duration::from_secs(1),
            responding_server.recv_from(&mut request),
        )
        .await
        .unwrap()
        .unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        responding_server
            .send_to(
                &KrpcMessage::GetPeersResponseValues {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: responding.id,
                    token: b"responding".to_vec(),
                    values: Vec::new(),
                    values6: vec![peer],
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let result = waiting.await.unwrap();
        assert_eq!(result.peers6, [peer]);
        assert_eq!(result.queried_nodes, 2);
        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn configured_ipv6_seed_drives_discover6() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let seed_socket = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(seed_address) = seed_socket.local_addr().unwrap() else {
            unreachable!();
        };
        let seed = CompactNode6 {
            id: [2; 20],
            address: seed_address,
        };
        let peer = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0);
        let (handle, runtime) = spawn_dht_runtime_with_ipv6_seeds(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            vec![seed],
            Duration::from_secs(1),
        );
        let discover_handle = handle.clone();
        let waiting = tokio::spawn(async move { discover_handle.discover6([3; 20]).await });
        let mut request = [0; 2048];
        let (size, actor_source) = seed_socket.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        assert!(matches!(
            query,
            KrpcMessage::GetPeersQuery {
                info_hash,
                want: Some(NodeWant::IPV6),
                ..
            } if info_hash == [3; 20]
        ));
        seed_socket
            .send_to(
                &KrpcMessage::GetPeersResponseValues {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: seed.id,
                    token: b"seed".to_vec(),
                    values: Vec::new(),
                    values6: vec![peer],
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let result = waiting.await.unwrap().unwrap();
        assert_eq!(result.peers6, [peer]);
        assert_eq!(result.queried_nodes, 1);
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn discover6_with_no_configured_seeds_returns_empty_immediately() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );

        let result = handle.discover6([3; 20]).await.unwrap();

        assert!(result.peers6.is_empty());
        assert_eq!(result.queried_nodes, 0);
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn ipv6_socket_answers_ping_and_rejects_invalid_announce_token() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let client = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let target = handle.local_address6().unwrap();
        let ping = KrpcMessage::PingQuery {
            transaction_id: b"p6".to_vec(),
            node_id: [2; 20],
        }
        .encode()
        .unwrap();
        client.send_to(&ping, target).await.unwrap();
        let mut response = [0; 2048];
        let (size, source) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();

        assert_eq!(source, SocketAddr::V6(target));
        assert_eq!(
            KrpcMessage::decode(&response[..size]).unwrap(),
            KrpcMessage::PingResponse {
                transaction_id: b"p6".to_vec(),
                node_id: [1; 20],
            }
        );

        let unsupported = KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"a6".to_vec(),
            node_id: [2; 20],
            info_hash: [3; 20],
            port: 6881,
            implied_port: false,
            token: b"not-valid".to_vec(),
        }
        .encode()
        .unwrap();
        client.send_to(&unsupported, target).await.unwrap();
        let (size, _) = client.recv_from(&mut response).await.unwrap();
        assert!(matches!(
            KrpcMessage::decode(&response[..size]).unwrap(),
            KrpcMessage::Error {
                transaction_id,
                code: KrpcErrorCode::Protocol,
                ..
            } if transaction_id == b"a6"
        ));

        drop(handle);
        assert_eq!(runtime.await.unwrap().served_queries, 2);
    }

    #[tokio::test]
    async fn ipv6_get_peers_returns_announced_values6() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let client = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(client_address) = client.local_addr().unwrap() else {
            unreachable!();
        };
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let target = handle.local_address6().unwrap();
        let info_hash = [7; 20];
        let mut buffer = [0; 2048];
        let get_peers = |transaction_id: &[u8]| {
            KrpcMessage::GetPeersQuery {
                transaction_id: transaction_id.to_vec(),
                node_id: [3; 20],
                info_hash,
                want: Some(NodeWant::IPV6),
            }
            .encode()
            .unwrap()
        };

        client.send_to(&get_peers(b"miss"), target).await.unwrap();
        let (size, _) = client.recv_from(&mut buffer).await.unwrap();
        let KrpcMessage::GetPeersResponseNodes { token, .. } =
            KrpcMessage::decode(&buffer[..size]).unwrap()
        else {
            panic!("expected miss response");
        };
        let announce = KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"a6".to_vec(),
            node_id: [3; 20],
            info_hash,
            port: 6881,
            implied_port: false,
            token,
        }
        .encode()
        .unwrap();
        client.send_to(&announce, target).await.unwrap();
        let (size, _) = client.recv_from(&mut buffer).await.unwrap();
        assert!(matches!(
            KrpcMessage::decode(&buffer[..size]).unwrap(),
            KrpcMessage::PingResponse { transaction_id, .. } if transaction_id == b"a6"
        ));

        client.send_to(&get_peers(b"hit"), target).await.unwrap();
        let (size, _) = client.recv_from(&mut buffer).await.unwrap();
        let KrpcMessage::GetPeersResponseValues {
            values, values6, ..
        } = KrpcMessage::decode(&buffer[..size]).unwrap()
        else {
            panic!("expected values response");
        };
        let mut announced = client_address;
        announced.set_port(6881);
        assert!(values.is_empty());
        assert_eq!(values6, [announced]);

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.peer_store6.peers(info_hash), [announced]);
        assert_eq!(state.served_queries, 3);
    }

    #[tokio::test]
    async fn ipv6_find_node_returns_closest_verified_nodes6_and_allows_empty_table() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let client = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let verified_server = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(verified_address) = verified_server.local_addr().unwrap() else {
            unreachable!();
        };
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let target = handle.local_address6().unwrap();
        let query = |transaction_id: &[u8]| {
            KrpcMessage::FindNodeQuery {
                transaction_id: transaction_id.to_vec(),
                node_id: [3; 20],
                target: [2; 20],
                want: Some(NodeWant::IPV6),
            }
            .encode()
            .unwrap()
        };
        let mut response = [0; 2048];

        client.send_to(&query(b"empty"), target).await.unwrap();
        let (size, _) = client.recv_from(&mut response).await.unwrap();
        assert_eq!(
            KrpcMessage::decode(&response[..size]).unwrap(),
            KrpcMessage::FindNodeResponse {
                transaction_id: b"empty".to_vec(),
                node_id: [1; 20],
                families: NodeWant::IPV6,
                nodes: Vec::new(),
                nodes6: Vec::new(),
            }
        );

        let ping_handle = handle.clone();
        let waiting = tokio::spawn(async move { ping_handle.ping6(verified_address).await });
        let (size, actor_source) = verified_server.recv_from(&mut response).await.unwrap();
        let ping = KrpcMessage::decode(&response[..size]).unwrap();
        verified_server
            .send_to(
                &KrpcMessage::PingResponse {
                    transaction_id: ping.transaction_id().to_vec(),
                    node_id: [2; 20],
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        waiting.await.unwrap().unwrap();

        client.send_to(&query(b"filled"), target).await.unwrap();
        let (size, _) = client.recv_from(&mut response).await.unwrap();
        assert_eq!(
            KrpcMessage::decode(&response[..size]).unwrap(),
            KrpcMessage::FindNodeResponse {
                transaction_id: b"filled".to_vec(),
                node_id: [1; 20],
                families: NodeWant::IPV6,
                nodes: Vec::new(),
                nodes6: vec![CompactNode6 {
                    id: [2; 20],
                    address: verified_address,
                }],
            }
        );
        assert_eq!(
            handle
                .routing_snapshot6_at(unix_time_seconds())
                .await
                .unwrap(),
            [RoutingNodeSnapshot6 {
                id: [2; 20],
                address: verified_address,
            }]
        );

        drop(handle);
        let state = runtime.await.unwrap();
        assert!(
            state
                .routing_table6
                .buckets()
                .iter()
                .flat_map(|bucket| bucket.nodes())
                .any(|node| node.id == [2; 20])
        );
        assert_eq!(state.served_queries, 2);
    }

    #[tokio::test]
    async fn ipv6_get_peers_miss_returns_nodes6_and_ip_bound_token() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let client = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(client_address) = client.local_addr().unwrap() else {
            unreachable!();
        };
        let verified_server = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(verified_address) = verified_server.local_addr().unwrap() else {
            unreachable!();
        };
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let target = handle.local_address6().unwrap();
        let ping_handle = handle.clone();
        let waiting = tokio::spawn(async move { ping_handle.ping6(verified_address).await });
        let mut response = [0; 2048];
        let (size, actor_source) = verified_server.recv_from(&mut response).await.unwrap();
        let ping = KrpcMessage::decode(&response[..size]).unwrap();
        verified_server
            .send_to(
                &KrpcMessage::PingResponse {
                    transaction_id: ping.transaction_id().to_vec(),
                    node_id: [2; 20],
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        waiting.await.unwrap().unwrap();

        let query = KrpcMessage::GetPeersQuery {
            transaction_id: b"g6".to_vec(),
            node_id: [3; 20],
            info_hash: [2; 20],
            want: Some(NodeWant::IPV6),
        }
        .encode()
        .unwrap();
        client.send_to(&query, target).await.unwrap();
        let (size, _) = client.recv_from(&mut response).await.unwrap();
        let KrpcMessage::GetPeersResponseNodes {
            token,
            families,
            nodes,
            nodes6,
            ..
        } = KrpcMessage::decode(&response[..size]).unwrap()
        else {
            panic!("expected IPv6 get_peers nodes response");
        };

        assert_eq!(families, NodeWant::IPV6);
        assert!(nodes.is_empty());
        assert_eq!(
            nodes6,
            [CompactNode6 {
                id: [2; 20],
                address: verified_address,
            }]
        );
        drop(handle);
        let mut state = runtime.await.unwrap();
        assert!(state.token_manager.validate(
            IpAddr::V6(*client_address.ip()),
            &token,
            unix_time_seconds(),
        ));
        assert_eq!(state.served_queries, 1);
    }

    #[tokio::test]
    async fn periodic_bucket_refresh_driver_does_not_keep_runtime_alive() {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) = spawn_dht_runtime_with_options(
            socket,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
            None,
            Some(BucketRefreshConfig {
                interval: Duration::from_secs(60),
            }),
        );

        drop(handle);

        tokio::time::timeout(Duration::from_millis(100), runtime)
            .await
            .expect("weak refresh driver must not keep the actor alive")
            .unwrap();
    }

    #[tokio::test]
    async fn runtime_startup_finds_its_own_node_id_from_configured_seeds() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed_socket.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let local_node_id = [1; 20];
        let seed = CompactNode {
            id: [2; 20],
            address: seed_address,
        };

        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            local_node_id,
            vec![seed],
            Duration::from_secs(1),
        );
        let mut buffer = [0; 2048];
        let (length, actor_source) = seed_socket.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..length]).unwrap();
        assert!(matches!(
            &query,
            KrpcMessage::FindNodeQuery { target, .. } if *target == local_node_id
        ));
        seed_socket
            .send_to(
                &KrpcMessage::FindNodeResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: seed.id,
                    families: NodeWant::IPV4,
                    nodes: Vec::new(),
                    nodes6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.routing_table.buckets()[0].nodes()[0].id, seed.id);
        assert_eq!(state.pending_response_waiters, 0);
    }

    #[tokio::test]
    async fn actor_returns_random_targets_only_for_stale_buckets() {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) =
            spawn_dht_runtime(socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let node = CompactNode {
            id: [2; 20],
            address: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881),
        };
        handle.record_verified_node(node).await.unwrap();

        assert!(handle.plan_bucket_refreshes_at(0).await.unwrap().is_empty());
        let plans = handle.plan_bucket_refreshes_at(u64::MAX).await.unwrap();
        assert_eq!(plans.len(), 1);
        assert!(plans[0].range.contains(plans[0].target));
        assert_eq!(
            handle
                .plan_bucket_refreshes_at(u64::MAX)
                .await
                .unwrap()
                .len(),
            1
        );

        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn actor_exports_only_good_routing_nodes_in_stable_snapshot_order() {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) =
            spawn_dht_runtime(socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let later_id = CompactNode {
            id: [3; 20],
            address: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 7003),
        };
        let earlier_id = CompactNode {
            id: [2; 20],
            address: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 7002),
        };
        handle.record_verified_node(later_id).await.unwrap();
        handle.record_verified_node(earlier_id).await.unwrap();
        let now = unix_time_seconds();

        let health = handle.routing_health_at(now).await.unwrap();
        assert_eq!(health.good_nodes, 2);
        assert!(health.last_response_at.is_some());
        let stale_health = handle
            .routing_health_at(now + GOOD_NODE_WINDOW_SECONDS + 1)
            .await
            .unwrap();
        assert_eq!(stale_health.good_nodes, 0);
        assert_eq!(stale_health.last_response_at, health.last_response_at);

        let snapshot = handle.routing_snapshot_at(now).await.unwrap();
        assert_eq!(
            snapshot,
            vec![
                RoutingNodeSnapshot {
                    id: earlier_id.id,
                    address: earlier_id.address,
                },
                RoutingNodeSnapshot {
                    id: later_id.id,
                    address: later_id.address,
                },
            ]
        );
        let encoded = serde_json::to_vec(&snapshot).unwrap();
        assert_eq!(
            serde_json::from_slice::<Vec<RoutingNodeSnapshot>>(&encoded).unwrap(),
            snapshot
        );
        assert!(
            handle
                .routing_snapshot_at(now + GOOD_NODE_WINDOW_SECONDS + 1)
                .await
                .unwrap()
                .is_empty()
        );

        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn bucket_refresh_uses_good_routing_nodes_as_find_node_seeds() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let seed_node = CompactNode {
            id: [2; 20],
            address: seed_address,
        };
        let target = [7; 20];
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        handle.record_verified_node(seed_node).await.unwrap();
        let refresh_handle = handle.clone();
        let refresh = tokio::spawn(async move {
            refresh_handle
                .refresh_bucket(BucketRefreshPlan {
                    range: super::super::routing::BucketRange::root(),
                    target,
                })
                .await
        });
        let mut buffer = [0; 2048];
        let (length, actor_source) = seed.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..length]).unwrap();
        assert!(matches!(
            &query,
            KrpcMessage::FindNodeQuery { target: value, .. } if *value == target
        ));
        seed.send_to(
            &KrpcMessage::FindNodeResponse {
                transaction_id: query.transaction_id().to_vec(),
                node_id: seed_node.id,
                families: NodeWant::IPV4,
                nodes: Vec::new(),
                nodes6: Vec::new(),
            }
            .encode()
            .unwrap(),
            actor_source,
        )
        .await
        .unwrap();

        let result = refresh.await.unwrap().unwrap();
        assert_eq!(result.queried_nodes, 1);
        assert_eq!(result.closest_nodes, vec![seed_node]);
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn ipv6_bucket_refresh_uses_good_ipv6_routing_nodes() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let seed_socket = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(seed_address) = seed_socket.local_addr().unwrap() else {
            unreachable!();
        };
        let seed_id = [2; 20];
        let target = [7; 20];
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        assert!(
            handle
                .refresh_stale_buckets6_at(unix_time_seconds())
                .await
                .unwrap()
                .is_empty()
        );

        let ping_handle = handle.clone();
        let ping = tokio::spawn(async move { ping_handle.ping6(seed_address).await });
        let mut buffer = [0; 2048];
        let (length, actor_source) = seed_socket.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..length]).unwrap();
        seed_socket
            .send_to(
                &KrpcMessage::PingResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: seed_id,
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        ping.await.unwrap().unwrap();

        let refresh_handle = handle.clone();
        let refresh = tokio::spawn(async move {
            refresh_handle
                .refresh_bucket6(BucketRefreshPlan {
                    range: BucketRange::root(),
                    target,
                })
                .await
        });
        let (length, actor_source) = seed_socket.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..length]).unwrap();
        assert!(matches!(
            &query,
            KrpcMessage::FindNodeQuery { target: value, want, .. }
                if *value == target && *want == Some(NodeWant::IPV6)
        ));
        seed_socket
            .send_to(
                &KrpcMessage::FindNodeResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: seed_id,
                    families: NodeWant::IPV6,
                    nodes: Vec::new(),
                    nodes6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let result = refresh.await.unwrap().unwrap();
        assert_eq!(result.queried_nodes, 1);
        assert_eq!(result.successful_responses, 1);
        assert_eq!(result.closest_nodes6.len(), 1);
        assert_eq!(result.closest_nodes6[0].id, seed_id);

        let coordinator_handle = handle.clone();
        let coordinator = tokio::spawn(async move {
            coordinator_handle
                .refresh_stale_buckets_both_at(u64::MAX)
                .await
        });
        let (length, actor_source) = seed_socket.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..length]).unwrap();
        let coordinator_target = match &query {
            KrpcMessage::FindNodeQuery { target, .. } => *target,
            message => panic!("expected IPv6 find_node query, got {message:?}"),
        };
        seed_socket
            .send_to(
                &KrpcMessage::FindNodeResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: seed_id,
                    families: NodeWant::IPV6,
                    nodes: Vec::new(),
                    nodes6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        let (results4, results6) = coordinator.await.unwrap().unwrap();
        assert!(results4.is_empty());
        assert_eq!(results6.len(), 1);
        assert_eq!(results6[0].plan.target, coordinator_target);
        assert_eq!(results6[0].lookup.successful_responses, 1);
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn stale_bucket_coordinator_plans_and_runs_each_refresh_in_order() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed_socket.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let seed = CompactNode {
            id: [2; 20],
            address: seed_address,
        };
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        handle.record_verified_node(seed).await.unwrap();
        assert!(
            handle
                .refresh_stale_buckets_at(unix_time_seconds())
                .await
                .unwrap()
                .is_empty()
        );

        let refresh_handle = handle.clone();
        let refresh =
            tokio::spawn(async move { refresh_handle.refresh_stale_buckets_at(u64::MAX).await });
        let mut buffer = [0; 2048];
        let (length, actor_source) = seed_socket.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..length]).unwrap();
        let target = match &query {
            KrpcMessage::FindNodeQuery { target, .. } => *target,
            message => panic!("expected find_node query, got {message:?}"),
        };
        seed_socket
            .send_to(
                &KrpcMessage::FindNodeResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: seed.id,
                    families: NodeWant::IPV4,
                    nodes: Vec::new(),
                    nodes6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let results = refresh.await.unwrap().unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].plan.target, target);
        assert_eq!(results[0].lookup.queried_nodes, 1);
        assert_eq!(results[0].lookup.successful_responses, 1);
        drop(handle);
        runtime.await.unwrap();
    }

    #[test]
    fn incoming_datagram_classifier_routes_queries_and_only_matching_responses() {
        let source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6881);
        let other_source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 2), 6881);
        let mut transactions = TransactionManager::default();
        let transaction_id = transactions.begin(source, 10, 5).unwrap();
        let query = KrpcMessage::PingQuery {
            transaction_id: b"query".to_vec(),
            node_id: [2; 20],
        };
        let response = KrpcMessage::PingResponse {
            transaction_id,
            node_id: [3; 20],
        };

        assert_eq!(
            classify_incoming_datagram(
                &query.encode().unwrap(),
                other_source,
                &mut transactions,
                11
            ),
            IncomingKrpc::Query(query)
        );
        assert_eq!(
            classify_incoming_datagram(
                &response.encode().unwrap(),
                other_source,
                &mut transactions,
                11
            ),
            IncomingKrpc::Ignored
        );
        assert_eq!(
            classify_incoming_datagram(&response.encode().unwrap(), source, &mut transactions, 11),
            IncomingKrpc::MatchedResponse(response)
        );
        assert_eq!(transactions.pending_len(), 0);
        assert_eq!(
            classify_incoming_datagram(b"not bencode", source, &mut transactions, 11),
            IncomingKrpc::Ignored
        );
    }

    #[test]
    fn incoming_datagram_classifier_matches_an_ipv6_response() {
        let source = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0);
        let other_source = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6882, 0, 0);
        let mut transactions = TransactionManager::default();
        let transaction_id = transactions.begin(source, 10, 5).unwrap();
        let response = KrpcMessage::PingResponse {
            transaction_id,
            node_id: [3; 20],
        };

        assert_eq!(
            classify_incoming_datagram(
                &response.encode().unwrap(),
                other_source,
                &mut transactions,
                11
            ),
            IncomingKrpc::Ignored
        );
        assert_eq!(transactions.pending_len(), 1);
        assert_eq!(
            classify_incoming_datagram(&response.encode().unwrap(), source, &mut transactions, 11),
            IncomingKrpc::MatchedResponse(response)
        );
        assert_eq!(transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn idle_actor_responds_to_ping_on_its_owned_socket() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let local_node_id = [1; 20];
        let query = KrpcMessage::PingQuery {
            transaction_id: vec![0, 0xff],
            node_id: [2; 20],
        };
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            local_node_id,
            Vec::new(),
            Duration::from_secs(1),
        );

        client
            .send_to(&query.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut response = [0; 2048];
        let (size, source) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();

        assert_eq!(source, actor_address);
        assert_eq!(
            KrpcMessage::decode(&response[..size]).unwrap(),
            KrpcMessage::PingResponse {
                transaction_id: vec![0, 0xff],
                node_id: local_node_id,
            }
        );
        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.served_queries, 1);
    }

    #[tokio::test]
    async fn idle_actor_answers_find_node_from_its_verified_routing_table() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let seed = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let seed_id = [9; 20];
        let mock = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = seed.recv_from(&mut buffer).await.unwrap();
            let query = KrpcMessage::decode(&buffer[..size]).unwrap();
            seed.send_to(
                &KrpcMessage::GetPeersResponseValues {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: seed_id,
                    token: b"token".to_vec(),
                    values: Vec::new(),
                    values6: Vec::new(),
                }
                .encode()
                .unwrap(),
                source,
            )
            .await
            .unwrap();
        });
        let local_node_id = [1; 20];
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            local_node_id,
            vec![CompactNode {
                id: seed_id,
                address: seed_address,
            }],
            Duration::from_secs(1),
        );
        handle.discover([7; 20]).await.unwrap();
        mock.await.unwrap();

        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let query = KrpcMessage::FindNodeQuery {
            transaction_id: b"fn".to_vec(),
            node_id: [2; 20],
            target: seed_id,
            want: None,
        };
        client
            .send_to(&query.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut response = [0; 2048];
        let (size, _) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();

        assert_eq!(
            KrpcMessage::decode(&response[..size]).unwrap(),
            KrpcMessage::FindNodeResponse {
                transaction_id: b"fn".to_vec(),
                node_id: local_node_id,
                families: NodeWant::IPV4,
                nodes: vec![CompactNode {
                    id: seed_id,
                    address: seed_address,
                }],
                nodes6: Vec::new(),
            }
        );
        drop(handle);
        assert_eq!(runtime.await.unwrap().served_queries, 1);
    }

    #[tokio::test]
    async fn discovery_uses_verified_routing_node_without_static_seed() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let seed_node = CompactNode {
            id: [9; 20],
            address: seed_address,
        };
        let info_hash = [7; 20];
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        handle.record_verified_node(seed_node).await.unwrap();

        let discovery_handle = handle.clone();
        let discovery = tokio::spawn(async move { discovery_handle.discover(info_hash).await });
        let mut buffer = [0; 2048];
        let (size, source) = seed.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..size]).unwrap();
        assert!(matches!(
            &query,
            KrpcMessage::GetPeersQuery {
                info_hash: query_hash,
                ..
            } if *query_hash == info_hash
        ));
        seed.send_to(
            &KrpcMessage::GetPeersResponseValues {
                transaction_id: query.transaction_id().to_vec(),
                node_id: seed_node.id,
                token: b"token".to_vec(),
                values: Vec::new(),
                values6: Vec::new(),
            }
            .encode()
            .unwrap(),
            source,
        )
        .await
        .unwrap();

        let result = discovery.await.unwrap().unwrap();
        assert_eq!(result.queried_nodes, 1);
        assert_eq!(result.tokens[0].node, seed_node);
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn idle_actor_get_peers_miss_returns_nodes_and_ip_bound_token() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let seed = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let seed_id = [9; 20];
        let mock = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = seed.recv_from(&mut buffer).await.unwrap();
            let query = KrpcMessage::decode(&buffer[..size]).unwrap();
            seed.send_to(
                &KrpcMessage::GetPeersResponseValues {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: seed_id,
                    token: b"seed-token".to_vec(),
                    values: Vec::new(),
                    values6: Vec::new(),
                }
                .encode()
                .unwrap(),
                source,
            )
            .await
            .unwrap();
        });
        let local_node_id = [1; 20];
        let info_hash = [7; 20];
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            local_node_id,
            vec![CompactNode {
                id: seed_id,
                address: seed_address,
            }],
            Duration::from_secs(1),
        );
        handle.discover(info_hash).await.unwrap();
        mock.await.unwrap();

        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let client_ip = match client.local_addr().unwrap() {
            SocketAddr::V4(address) => IpAddr::V4(*address.ip()),
            SocketAddr::V6(_) => unreachable!(),
        };
        let query = KrpcMessage::GetPeersQuery {
            transaction_id: b"gp".to_vec(),
            node_id: [2; 20],
            info_hash,
            want: None,
        };
        client
            .send_to(&query.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut response = [0; 2048];
        let (size, _) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();
        let response = KrpcMessage::decode(&response[..size]).unwrap();
        let KrpcMessage::GetPeersResponseNodes { token, nodes, .. } = response else {
            panic!("expected get_peers nodes response");
        };

        assert_eq!(
            nodes,
            vec![CompactNode {
                id: seed_id,
                address: seed_address,
            }]
        );
        drop(handle);
        let mut state = runtime.await.unwrap();
        assert!(
            state
                .token_manager
                .validate(client_ip, &token, unix_time_seconds())
        );
        assert!(!state.token_manager.validate(
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)),
            &token,
            unix_time_seconds()
        ));
    }

    #[tokio::test]
    async fn actor_get_peers_hit_returns_values_instead_of_nodes() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let source = match client.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let announced_source = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 10), 50_000);
        let info_hash = [7; 20];
        let mut token_manager = TokenManager::from_secret([3; 20], 0);
        let announce_token = token_manager
            .issue(IpAddr::V4(*announced_source.ip()), 0)
            .to_vec();
        let mut peer_store = PeerStore::default();
        peer_store
            .handle_announce(
                &KrpcMessage::AnnouncePeerQuery {
                    transaction_id: b"ap".to_vec(),
                    node_id: [2; 20],
                    info_hash,
                    port: 6881,
                    implied_port: false,
                    token: announce_token,
                },
                announced_source,
                &mut token_manager,
                0,
            )
            .unwrap();
        let query = KrpcMessage::GetPeersQuery {
            transaction_id: b"gp".to_vec(),
            node_id: [4; 20],
            info_hash,
            want: None,
        };
        let mut transactions = TransactionManager::default();
        let mut routing_table = RoutingTable::new([1; 20]);

        assert!(
            serve_incoming_query(
                &actor_socket,
                &query.encode().unwrap(),
                source,
                &mut transactions,
                IncomingQueryContext {
                    routing_table: &mut routing_table,
                    peer_store: &mut peer_store,
                    token_manager: &mut token_manager,
                    local_node_id: [1; 20],
                    now_seconds: 0,
                },
            )
            .await
        );
        let mut response = [0; 2048];
        let (size, _) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();

        let KrpcMessage::GetPeersResponseValues { values, .. } =
            KrpcMessage::decode(&response[..size]).unwrap()
        else {
            panic!("expected get_peers values response");
        };
        assert_eq!(
            values,
            vec![SocketAddrV4::new(*announced_source.ip(), 6881)]
        );
    }

    #[tokio::test]
    async fn actor_announce_peer_stores_explicit_port_and_rejects_invalid_token() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let client_ip = match client.local_addr().unwrap() {
            SocketAddr::V4(address) => *address.ip(),
            SocketAddr::V6(_) => unreachable!(),
        };
        let local_node_id = [1; 20];
        let info_hash = [7; 20];
        let rejected_info_hash = [8; 20];
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            local_node_id,
            Vec::new(),
            Duration::from_secs(1),
        );
        let get_peers = KrpcMessage::GetPeersQuery {
            transaction_id: b"gp".to_vec(),
            node_id: [2; 20],
            info_hash,
            want: None,
        };
        client
            .send_to(&get_peers.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut response = [0; 2048];
        let (size, _) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();
        let KrpcMessage::GetPeersResponseNodes { token, .. } =
            KrpcMessage::decode(&response[..size]).unwrap()
        else {
            panic!("expected get_peers nodes response");
        };

        let announce = KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"ap".to_vec(),
            node_id: [2; 20],
            info_hash,
            port: 6881,
            implied_port: false,
            token,
        };
        client
            .send_to(&announce.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let (size, _) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            KrpcMessage::decode(&response[..size]).unwrap(),
            KrpcMessage::PingResponse {
                transaction_id: b"ap".to_vec(),
                node_id: local_node_id,
            }
        );

        let invalid = KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"no".to_vec(),
            node_id: [2; 20],
            info_hash: rejected_info_hash,
            port: 6882,
            implied_port: false,
            token: b"invalid".to_vec(),
        };
        client
            .send_to(&invalid.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let (size, _) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            KrpcMessage::decode(&response[..size]).unwrap(),
            KrpcMessage::Error {
                transaction_id: b"no".to_vec(),
                code: KrpcErrorCode::Protocol,
                message: "invalid announce_peer token".to_owned(),
            }
        );

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(
            state.peer_store.peers(info_hash),
            &[SocketAddrV4::new(client_ip, 6881)]
        );
        assert!(state.peer_store.peers(rejected_info_hash).is_empty());
        assert_eq!(state.served_queries, 3);
    }

    #[tokio::test]
    async fn actor_announce_peer_implied_port_uses_udp_source_port() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let client_address = match client.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let message_port = if client_address.port() == 6881 {
            6882
        } else {
            6881
        };
        let info_hash = [7; 20];
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let get_peers = KrpcMessage::GetPeersQuery {
            transaction_id: b"g1".to_vec(),
            node_id: [2; 20],
            info_hash,
            want: None,
        };
        client
            .send_to(&get_peers.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut response = [0; 2048];
        let (size, _) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();
        let KrpcMessage::GetPeersResponseNodes { token, .. } =
            KrpcMessage::decode(&response[..size]).unwrap()
        else {
            panic!("expected get_peers nodes response");
        };

        let announce = KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"ap".to_vec(),
            node_id: [2; 20],
            info_hash,
            port: message_port,
            implied_port: true,
            token,
        };
        client
            .send_to(&announce.encode().unwrap(), actor_address)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
            .await
            .unwrap()
            .unwrap();

        let get_peers = KrpcMessage::GetPeersQuery {
            transaction_id: b"g2".to_vec(),
            node_id: [3; 20],
            info_hash,
            want: None,
        };
        client
            .send_to(&get_peers.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let (size, _) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();
        let KrpcMessage::GetPeersResponseValues { values, .. } =
            KrpcMessage::decode(&response[..size]).unwrap()
        else {
            panic!("expected get_peers values response");
        };

        assert_eq!(values, vec![client_address]);
        assert_ne!(client_address.port(), message_port);
        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.peer_store.peers(info_hash), &[client_address]);
    }

    #[tokio::test]
    async fn actor_returns_203_for_malformed_query_and_204_for_unknown_method() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let malformed = b"d1:ade1:q4:ping1:t2:\0\xff1:y1:qe";
        client.send_to(malformed, actor_address).await.unwrap();
        let mut response = [0; 2048];
        let (size, _) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();
        let KrpcMessage::Error {
            transaction_id,
            code,
            ..
        } = KrpcMessage::decode(&response[..size]).unwrap()
        else {
            panic!("expected protocol error");
        };
        assert_eq!(transaction_id, [0, 0xff]);
        assert_eq!(code, KrpcErrorCode::Protocol);

        let unknown = b"d1:ad2:id20:abcdefghij0123456789e1:q7:unknown1:t2:zz1:y1:qe";
        client.send_to(unknown, actor_address).await.unwrap();
        let (size, _) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
                .await
                .unwrap()
                .unwrap();
        let KrpcMessage::Error {
            transaction_id,
            code,
            ..
        } = KrpcMessage::decode(&response[..size]).unwrap()
        else {
            panic!("expected method unknown error");
        };
        assert_eq!(transaction_id, b"zz");
        assert_eq!(code, KrpcErrorCode::MethodUnknown);

        drop(handle);
        assert_eq!(runtime.await.unwrap().served_queries, 2);
    }

    #[tokio::test]
    async fn empty_manual_maintenance_returns_immediately_without_waiters() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));

        let result = tokio::time::timeout(Duration::from_millis(100), handle.maintain())
            .await
            .expect("empty maintenance batch should not wait for a response")
            .unwrap();
        assert_eq!(result, MaintenanceResult::default());

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn overlapping_manual_maintenance_skips_node_owned_by_first_batch() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let remote = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let remote_node_id = [2; 20];
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let mut buffer = [0; 2048];

        remote
            .send_to(
                &KrpcMessage::PingQuery {
                    transaction_id: b"learn".to_vec(),
                    node_id: remote_node_id,
                }
                .encode()
                .unwrap(),
                actor_address,
            )
            .await
            .unwrap();
        remote.recv_from(&mut buffer).await.unwrap();

        let first_handle = handle.clone();
        let first = tokio::spawn(async move { first_handle.maintain().await.unwrap() });
        let (size, actor_source) = remote.recv_from(&mut buffer).await.unwrap();
        let first_query = KrpcMessage::decode(&buffer[..size]).unwrap();

        let second = tokio::time::timeout(Duration::from_millis(100), handle.maintain())
            .await
            .expect("second batch should skip the pending node")
            .unwrap();
        assert_eq!(second, MaintenanceResult::default());
        assert!(!first.is_finished());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), remote.recv_from(&mut buffer))
                .await
                .is_err(),
            "second batch must not send a duplicate ping"
        );

        remote
            .send_to(
                &KrpcMessage::PingResponse {
                    transaction_id: first_query.transaction_id().to_vec(),
                    node_id: remote_node_id,
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        assert_eq!(
            first.await.unwrap(),
            MaintenanceResult {
                pinged: 1,
                responded: 1,
                failed: 0,
                expired_peers: 0,
            }
        );

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn actor_records_querying_node_then_marks_it_good_after_ping_response() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let client_address = match client.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let remote_node_id = [2; 20];
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let query = KrpcMessage::PingQuery {
            transaction_id: b"in".to_vec(),
            node_id: remote_node_id,
        };
        client
            .send_to(&query.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut response = [0; 2048];
        tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut response))
            .await
            .unwrap()
            .unwrap();

        let responder = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = client.recv_from(&mut buffer).await.unwrap();
            let query = KrpcMessage::decode(&buffer[..size]).unwrap();
            client
                .send_to(
                    &KrpcMessage::PingResponse {
                        transaction_id: query.transaction_id().to_vec(),
                        node_id: remote_node_id,
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
            client
                .send_to(
                    &KrpcMessage::PingQuery {
                        transaction_id: b"barrier".to_vec(),
                        node_id: remote_node_id,
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
            client.recv_from(&mut buffer).await.unwrap();
        });
        assert_eq!(
            handle.maintain().await.unwrap(),
            MaintenanceResult {
                pinged: 1,
                responded: 1,
                failed: 0,
                expired_peers: 0,
            }
        );
        responder.await.unwrap();

        drop(handle);
        let state = runtime.await.unwrap();
        let node = state
            .routing_table
            .buckets()
            .iter()
            .flat_map(|bucket| bucket.nodes())
            .find(|node| node.id == remote_node_id)
            .unwrap();
        assert_eq!(node.address, client_address);
        assert_eq!(node.health_at(unix_time_seconds()), NodeHealth::Good);
        assert_eq!(state.pending_response_waiters, 0);
    }

    #[tokio::test]
    async fn manual_maintenance_waits_for_success_and_timeout_before_returning() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let responder = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let silent = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let responder_id = [2; 20];
        let silent_id = [3; 20];
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            [1; 20],
            Vec::new(),
            Duration::from_millis(100),
        );
        let mut buffer = [0; 2048];

        for (socket, node_id, transaction_id) in [
            (&responder, responder_id, b"learn-responder".as_slice()),
            (&silent, silent_id, b"learn-silent".as_slice()),
        ] {
            socket
                .send_to(
                    &KrpcMessage::PingQuery {
                        transaction_id: transaction_id.to_vec(),
                        node_id,
                    }
                    .encode()
                    .unwrap(),
                    actor_address,
                )
                .await
                .unwrap();
            socket.recv_from(&mut buffer).await.unwrap();
        }

        let maintenance_handle = handle.clone();
        let maintenance = tokio::spawn(async move { maintenance_handle.maintain().await.unwrap() });
        let (size, actor_source) = responder.recv_from(&mut buffer).await.unwrap();
        let responder_query = KrpcMessage::decode(&buffer[..size]).unwrap();
        silent.recv_from(&mut buffer).await.unwrap();

        responder
            .send_to(
                &KrpcMessage::PingResponse {
                    transaction_id: responder_query.transaction_id().to_vec(),
                    node_id: responder_id,
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        tokio::task::yield_now().await;
        assert!(
            !maintenance.is_finished(),
            "batch must keep waiting for the silent node"
        );

        assert_eq!(
            maintenance.await.unwrap(),
            MaintenanceResult {
                pinged: 2,
                responded: 1,
                failed: 1,
                expired_peers: 0,
            }
        );
        assert_eq!(
            handle.node_health(responder_id).await.unwrap(),
            Some(NodeHealth::Good)
        );
        assert_eq!(
            handle.node_health(silent_id).await.unwrap(),
            Some(NodeHealth::Questionable)
        );

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn maintenance_rejects_response_with_mismatched_node_id() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let remote = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let expected_node_id = [2; 20];
        let unexpected_node_id = [3; 20];
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let mut buffer = [0; 2048];

        remote
            .send_to(
                &KrpcMessage::PingQuery {
                    transaction_id: b"learn".to_vec(),
                    node_id: expected_node_id,
                }
                .encode()
                .unwrap(),
                actor_address,
            )
            .await
            .unwrap();
        remote.recv_from(&mut buffer).await.unwrap();

        let maintenance_handle = handle.clone();
        let maintenance = tokio::spawn(async move { maintenance_handle.maintain().await.unwrap() });
        let (size, actor_source) = remote.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..size]).unwrap();
        remote
            .send_to(
                &KrpcMessage::PingResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: unexpected_node_id,
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        assert_eq!(
            maintenance.await.unwrap(),
            MaintenanceResult {
                pinged: 1,
                responded: 0,
                failed: 1,
                expired_peers: 0,
            }
        );
        assert_eq!(
            handle.node_health(expected_node_id).await.unwrap(),
            Some(NodeHealth::Questionable)
        );
        assert_eq!(handle.node_health(unexpected_node_id).await.unwrap(), None);

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn maintenance_krpc_error_fails_batch_without_waiting_for_timeout() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let remote = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let remote_node_id = [2; 20];
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let mut buffer = [0; 2048];

        remote
            .send_to(
                &KrpcMessage::PingQuery {
                    transaction_id: b"learn".to_vec(),
                    node_id: remote_node_id,
                }
                .encode()
                .unwrap(),
                actor_address,
            )
            .await
            .unwrap();
        remote.recv_from(&mut buffer).await.unwrap();

        let maintenance_handle = handle.clone();
        let maintenance = tokio::spawn(async move { maintenance_handle.maintain().await.unwrap() });
        let (size, actor_source) = remote.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..size]).unwrap();
        remote
            .send_to(
                &KrpcMessage::Error {
                    transaction_id: query.transaction_id().to_vec(),
                    code: KrpcErrorCode::Server,
                    message: "temporarily unavailable".to_owned(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let result = tokio::time::timeout(Duration::from_millis(100), maintenance)
            .await
            .expect("KRPC error should finish maintenance before query timeout")
            .unwrap();
        assert_eq!(
            result,
            MaintenanceResult {
                pinged: 1,
                responded: 0,
                failed: 1,
                expired_peers: 0,
            }
        );
        assert_eq!(
            handle.node_health(remote_node_id).await.unwrap(),
            Some(NodeHealth::Questionable)
        );

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn silent_maintenance_node_becomes_bad_after_two_non_blocking_timeouts() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let remote = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let remote_node_id = [2; 20];
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_millis(20));
        let inbound = KrpcMessage::PingQuery {
            transaction_id: b"learn".to_vec(),
            node_id: remote_node_id,
        };
        remote
            .send_to(&inbound.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut buffer = [0; 2048];
        remote.recv_from(&mut buffer).await.unwrap();

        assert_eq!(
            handle.maintain().await.unwrap(),
            MaintenanceResult {
                pinged: 1,
                responded: 0,
                failed: 1,
                expired_peers: 0,
            }
        );
        remote.recv_from(&mut buffer).await.unwrap();
        assert_eq!(
            handle.node_health(remote_node_id).await.unwrap(),
            Some(NodeHealth::Questionable)
        );

        let maintenance_handle = handle.clone();
        let second = tokio::spawn(async move { maintenance_handle.maintain().await.unwrap() });
        remote.recv_from(&mut buffer).await.unwrap();

        let during_timeout = KrpcMessage::PingQuery {
            transaction_id: b"still-alive".to_vec(),
            node_id: remote_node_id,
        };
        remote
            .send_to(&during_timeout.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let (size, _) = remote.recv_from(&mut buffer).await.unwrap();
        assert!(matches!(
            KrpcMessage::decode(&buffer[..size]).unwrap(),
            KrpcMessage::PingResponse { .. }
        ));
        assert_eq!(
            second.await.unwrap(),
            MaintenanceResult {
                pinged: 1,
                responded: 0,
                failed: 1,
                expired_peers: 0,
            }
        );
        assert_eq!(
            handle.node_health(remote_node_id).await.unwrap(),
            Some(NodeHealth::Bad)
        );

        drop(handle);
        let state = runtime.await.unwrap();
        let node = state
            .routing_table
            .buckets()
            .iter()
            .flat_map(|bucket| bucket.nodes())
            .find(|node| node.id == remote_node_id)
            .unwrap();
        assert_eq!(node.failed_queries, 2);
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn actor_ping_waiter_is_woken_by_shared_receive_loop() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let remote = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let remote_address = match remote.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let inbound_client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let local_node_id = [1; 20];
        let remote_node_id = [9; 20];
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            local_node_id,
            Vec::new(),
            Duration::from_secs(1),
        );
        let ping_handle = handle.clone();
        let waiting = tokio::spawn(async move { ping_handle.ping(remote_address).await });
        let mut outbound = [0; 2048];
        let (size, actor_source) = remote.recv_from(&mut outbound).await.unwrap();
        let outbound_query = KrpcMessage::decode(&outbound[..size]).unwrap();

        let inbound_query = KrpcMessage::PingQuery {
            transaction_id: b"in".to_vec(),
            node_id: [2; 20],
        };
        inbound_client
            .send_to(&inbound_query.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut inbound_response = [0; 2048];
        tokio::time::timeout(
            Duration::from_secs(1),
            inbound_client.recv_from(&mut inbound_response),
        )
        .await
        .unwrap()
        .unwrap();

        remote
            .send_to(
                &KrpcMessage::PingResponse {
                    transaction_id: outbound_query.transaction_id().to_vec(),
                    node_id: remote_node_id,
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        let KrpcMessage::PingResponse { node_id, .. } = waiting.await.unwrap().unwrap() else {
            panic!("expected ping response");
        };
        assert_eq!(node_id, remote_node_id);

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.served_queries, 1);
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn actor_ping_timeout_cancels_waiter_and_ignores_late_response() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let remote = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let remote_address = match remote.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let inbound_client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_millis(20));
        let ping_handle = handle.clone();
        let waiting = tokio::spawn(async move { ping_handle.ping(remote_address).await });
        let mut outbound = [0; 2048];
        let (size, actor_source) = remote.recv_from(&mut outbound).await.unwrap();
        let query = KrpcMessage::decode(&outbound[..size]).unwrap();

        assert_eq!(
            waiting.await.unwrap(),
            Err("DHT query timed out".to_owned())
        );
        remote
            .send_to(
                &KrpcMessage::PingResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: [9; 20],
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        let inbound = KrpcMessage::PingQuery {
            transaction_id: b"ok".to_vec(),
            node_id: [2; 20],
        };
        inbound_client
            .send_to(&inbound.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut response = [0; 2048];
        tokio::time::timeout(
            Duration::from_secs(1),
            inbound_client.recv_from(&mut response),
        )
        .await
        .unwrap()
        .unwrap();

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
        assert_eq!(state.served_queries, 1);
    }

    #[tokio::test]
    async fn actor_single_seed_get_peers_uses_waiter_without_blocking_inbound_query() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let seed = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let inbound_client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let local_node_id = [1; 20];
        let seed_node_id = [9; 20];
        let info_hash = [7; 20];
        let peer = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 7), 6881);
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            local_node_id,
            Vec::new(),
            Duration::from_secs(1),
        );
        let lookup_handle = handle.clone();
        let waiting = tokio::spawn(async move {
            lookup_handle
                .get_peers_result_from(seed_address, info_hash)
                .await
        });
        let mut request = [0; 2048];
        let (size, actor_source) = seed.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        assert!(matches!(
            &query,
            KrpcMessage::GetPeersQuery {
                node_id,
                info_hash: target,
                ..
            } if *node_id == local_node_id && *target == info_hash
        ));

        let inbound = KrpcMessage::PingQuery {
            transaction_id: b"in".to_vec(),
            node_id: [2; 20],
        };
        inbound_client
            .send_to(&inbound.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut inbound_response = [0; 2048];
        tokio::time::timeout(
            Duration::from_secs(1),
            inbound_client.recv_from(&mut inbound_response),
        )
        .await
        .unwrap()
        .unwrap();

        seed.send_to(
            &KrpcMessage::GetPeersResponseValues {
                transaction_id: query.transaction_id().to_vec(),
                node_id: seed_node_id,
                token: b"token".to_vec(),
                values: vec![peer],
                values6: Vec::new(),
            }
            .encode()
            .unwrap(),
            actor_source,
        )
        .await
        .unwrap();
        let result = waiting.await.unwrap().unwrap();
        assert_eq!(result.peers, [peer]);
        assert_eq!(result.queried_nodes, 1);
        assert_eq!(
            result.tokens[0].node,
            CompactNode {
                id: seed_node_id,
                address: seed_address,
            }
        );
        assert_eq!(result.tokens[0].token, b"token");
        assert_eq!(
            result.closest_nodes,
            [CompactNode {
                id: seed_node_id,
                address: seed_address,
            }]
        );

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.served_queries, 1);
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
        let seed_node = state
            .routing_table
            .buckets()
            .iter()
            .flat_map(|bucket| bucket.nodes())
            .find(|node| node.id == seed_node_id)
            .unwrap();
        assert_eq!(seed_node.address, seed_address);
        assert_eq!(seed_node.health_at(unix_time_seconds()), NodeHealth::Good);
    }

    #[tokio::test]
    async fn actor_find_node_waiter_ignores_wrong_source_and_records_responder() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let imposter = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let local_node_id = [1; 20];
        let seed_node_id = [9; 20];
        let target = [7; 20];
        let returned_node = CompactNode {
            id: [8; 20],
            address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 8), 6881),
        };
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            local_node_id,
            Vec::new(),
            Duration::from_secs(1),
        );
        let find_handle = handle.clone();
        let mut waiting =
            tokio::spawn(async move { find_handle.find_node_from(seed_address, target).await });
        let mut request = [0; 2048];
        let (size, actor_source) = seed.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        assert!(matches!(
            &query,
            KrpcMessage::FindNodeQuery {
                node_id,
                target: query_target,
                ..
            } if *node_id == local_node_id && *query_target == target
        ));
        let response = KrpcMessage::FindNodeResponse {
            transaction_id: query.transaction_id().to_vec(),
            node_id: seed_node_id,
            families: NodeWant::IPV4,
            nodes: vec![returned_node],
            nodes6: Vec::new(),
        };
        imposter
            .send_to(&response.encode().unwrap(), actor_source)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut waiting)
                .await
                .is_err()
        );

        seed.send_to(&response.encode().unwrap(), actor_source)
            .await
            .unwrap();
        assert_eq!(waiting.await.unwrap().unwrap(), response);
        assert_eq!(
            handle.node_health(seed_node_id).await.unwrap(),
            Some(NodeHealth::Good)
        );

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn bootstrap_endpoint_discovers_responder_without_preconfigured_node_id() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let bootstrap_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let bootstrap_address = match bootstrap_socket.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let local_node_id = [1; 20];
        let bootstrap_node_id = [2; 20];
        let returned_node = CompactNode {
            id: [3; 20],
            address: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 3), 6881),
        };
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            local_node_id,
            Vec::new(),
            Duration::from_secs(1),
        );

        let bootstrap_handle = handle.clone();
        let bootstrap = tokio::spawn(async move {
            bootstrap_handle
                .bootstrap_from_endpoint(bootstrap_address)
                .await
        });
        let mut buffer = [0; 2048];
        let (length, actor_source) = bootstrap_socket.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..length]).unwrap();
        assert!(matches!(
            &query,
            KrpcMessage::FindNodeQuery { target, .. } if *target == local_node_id
        ));
        bootstrap_socket
            .send_to(
                &KrpcMessage::FindNodeResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: bootstrap_node_id,
                    families: NodeWant::IPV4,
                    nodes: vec![returned_node],
                    nodes6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let result = bootstrap.await.unwrap().unwrap();
        assert_eq!(result.queried_nodes, 1);
        assert_eq!(result.successful_responses, 1);
        assert_eq!(
            result.closest_nodes,
            vec![
                returned_node,
                CompactNode {
                    id: bootstrap_node_id,
                    address: bootstrap_address,
                },
            ]
        );
        assert_eq!(
            handle.node_health(bootstrap_node_id).await.unwrap(),
            Some(NodeHealth::Good)
        );
        assert_eq!(handle.node_health(returned_node.id).await.unwrap(), None);

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn bootstrap_endpoint_rejects_krpc_error_without_creating_a_seed() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let bootstrap_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let bootstrap_address = match bootstrap_socket.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));

        let bootstrap_handle = handle.clone();
        let bootstrap = tokio::spawn(async move {
            bootstrap_handle
                .bootstrap_from_endpoint(bootstrap_address)
                .await
        });
        let mut buffer = [0; 2048];
        let (length, actor_source) = bootstrap_socket.recv_from(&mut buffer).await.unwrap();
        let query = KrpcMessage::decode(&buffer[..length]).unwrap();
        bootstrap_socket
            .send_to(
                &KrpcMessage::Error {
                    transaction_id: query.transaction_id().to_vec(),
                    code: KrpcErrorCode::Server,
                    message: "bootstrap unavailable".to_owned(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        assert_eq!(
            bootstrap.await.unwrap().unwrap_err(),
            "DHT bootstrap endpoint did not return a find_node response"
        );

        drop(handle);
        let state = runtime.await.unwrap();
        assert!(state.routing_table.buckets()[0].nodes().is_empty());
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn iterative_find_node_follows_closer_returned_node() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let first = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let first_address = match first.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let second = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let second_address = match second.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let first_node = CompactNode {
            id: [0x80; 20],
            address: first_address,
        };
        let second_node = CompactNode {
            id: [0x01; 20],
            address: second_address,
        };
        let target = [0; 20];
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [9; 20], Vec::new(), Duration::from_secs(1));
        let lookup_handle = handle.clone();
        let lookup = tokio::spawn(async move {
            lookup_handle
                .find_node_iterative(target, [first_node])
                .await
        });
        let mut buffer = [0; 2048];
        let (length, actor_source) = first.recv_from(&mut buffer).await.unwrap();
        let first_query = KrpcMessage::decode(&buffer[..length]).unwrap();
        assert!(matches!(
            &first_query,
            KrpcMessage::FindNodeQuery { target: value, .. } if *value == target
        ));
        first
            .send_to(
                &KrpcMessage::FindNodeResponse {
                    transaction_id: first_query.transaction_id().to_vec(),
                    node_id: first_node.id,
                    families: NodeWant::IPV4,
                    nodes: vec![second_node],
                    nodes6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let (length, actor_source) = second.recv_from(&mut buffer).await.unwrap();
        let second_query = KrpcMessage::decode(&buffer[..length]).unwrap();
        second
            .send_to(
                &KrpcMessage::Error {
                    transaction_id: second_query.transaction_id().to_vec(),
                    code: KrpcErrorCode::Server,
                    message: "busy".to_string(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let result = lookup.await.unwrap();
        assert_eq!(result.queried_nodes, 2);
        assert_eq!(result.successful_responses, 1);
        assert_eq!(result.closest_nodes, vec![second_node, first_node]);
        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn actor_get_peers_preserves_krpc_error_and_rejects_unexpected_response() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let error_handle = handle.clone();
        let error_waiting =
            tokio::spawn(async move { error_handle.get_peers_from(seed_address, [7; 20]).await });
        let mut request = [0; 2048];
        let (size, actor_source) = seed.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        let error = KrpcMessage::Error {
            transaction_id: query.transaction_id().to_vec(),
            code: KrpcErrorCode::Generic,
            message: "try another node".to_owned(),
        };
        seed.send_to(&error.encode().unwrap(), actor_source)
            .await
            .unwrap();
        assert_eq!(error_waiting.await.unwrap().unwrap(), error);

        let unexpected_handle = handle.clone();
        let unexpected_waiting = tokio::spawn(async move {
            unexpected_handle
                .get_peers_from(seed_address, [8; 20])
                .await
        });
        let (size, actor_source) = seed.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        seed.send_to(
            &KrpcMessage::PingResponse {
                transaction_id: query.transaction_id().to_vec(),
                node_id: [9; 20],
            }
            .encode()
            .unwrap(),
            actor_source,
        )
        .await
        .unwrap();
        assert_eq!(
            unexpected_waiting.await.unwrap(),
            Err("unexpected response to get_peers".to_owned())
        );

        drop(handle);
        let state = runtime.await.unwrap();
        assert!(
            !state
                .routing_table
                .buckets()
                .iter()
                .flat_map(|bucket| bucket.nodes())
                .any(|node| node.id == [9; 20])
        );
    }

    #[tokio::test]
    async fn actor_two_hop_get_peers_follows_closer_node_and_merges_results() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let first_server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let second_server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let mut first_id = [0; 20];
        first_id[19] = 8;
        let mut second_id = [0; 20];
        second_id[19] = 1;
        let first = CompactNode {
            id: first_id,
            address: match first_server.local_addr().unwrap() {
                SocketAddr::V4(address) => address,
                SocketAddr::V6(_) => unreachable!(),
            },
        };
        let second = CompactNode {
            id: second_id,
            address: match second_server.local_addr().unwrap() {
                SocketAddr::V4(address) => address,
                SocketAddr::V6(_) => unreachable!(),
            },
        };
        let peer = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 6881);
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let lookup_handle = handle.clone();
        let waiting =
            tokio::spawn(async move { lookup_handle.get_peers_two_hop(first, [0; 20]).await });

        let mut request = [0; 2048];
        let (size, actor_source) = first_server.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        first_server
            .send_to(
                &KrpcMessage::GetPeersResponseNodes {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: first.id,
                    token: b"first".to_vec(),
                    families: NodeWant::IPV4,
                    nodes: vec![second],
                    nodes6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        let (size, actor_source) = second_server.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        second_server
            .send_to(
                &KrpcMessage::GetPeersResponseValues {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: second.id,
                    token: b"second".to_vec(),
                    values: vec![peer, peer],
                    values6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let result = waiting.await.unwrap().unwrap();
        assert_eq!(result.peers, [peer]);
        assert_eq!(result.queried_nodes, 2);
        assert_eq!(result.closest_nodes, [second, first]);
        assert_eq!(
            result
                .tokens
                .iter()
                .map(|token| (token.node, token.token.as_slice()))
                .collect::<Vec<_>>(),
            [(second, b"second".as_slice()), (first, b"first".as_slice())]
        );
        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn actor_iterative_get_peers_converges_and_continues_after_timeout() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let first_server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let second_server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let silent_server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let third_server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let node = |distance, socket: &UdpSocket| {
            let mut id = [0; 20];
            id[19] = distance;
            CompactNode {
                id,
                address: match socket.local_addr().unwrap() {
                    SocketAddr::V4(address) => address,
                    SocketAddr::V6(_) => unreachable!(),
                },
            }
        };
        let first = node(8, &first_server);
        let second = node(4, &second_server);
        let silent = node(1, &silent_server);
        let third = node(2, &third_server);
        let peer = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 2), 6881);
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_millis(20));
        let lookup_handle = handle.clone();
        let waiting =
            tokio::spawn(async move { lookup_handle.get_peers_iterative([0; 20], [first]).await });
        let mut request = [0; 2048];

        let (size, actor_source) = first_server.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        first_server
            .send_to(
                &KrpcMessage::GetPeersResponseNodes {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: first.id,
                    token: b"first".to_vec(),
                    families: NodeWant::IPV4,
                    nodes: vec![second],
                    nodes6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        let (size, actor_source) = second_server.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        second_server
            .send_to(
                &KrpcMessage::GetPeersResponseNodes {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: second.id,
                    token: b"second".to_vec(),
                    families: NodeWant::IPV4,
                    nodes: vec![silent, third],
                    nodes6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        silent_server.recv_from(&mut request).await.unwrap();
        let (size, actor_source) =
            tokio::time::timeout(Duration::from_secs(1), third_server.recv_from(&mut request))
                .await
                .unwrap()
                .unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        third_server
            .send_to(
                &KrpcMessage::GetPeersResponseValues {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: third.id,
                    token: b"third".to_vec(),
                    values: vec![peer, peer],
                    values6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();

        let result = waiting.await.unwrap();
        assert_eq!(result.peers, [peer]);
        assert_eq!(result.queried_nodes, 4);
        assert_eq!(result.closest_nodes, [silent, third, second, first]);
        assert_eq!(
            result
                .tokens
                .iter()
                .map(|token| token.node)
                .collect::<Vec<_>>(),
            [third, second, first]
        );
        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn discover_uses_waiters_and_keeps_actor_available_for_inbound_ping() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let seed = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let inbound_client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_node_id = [9; 20];
        let info_hash = [7; 20];
        let peer = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 7), 6881);
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            [1; 20],
            vec![CompactNode {
                id: seed_node_id,
                address: seed_address,
            }],
            Duration::from_secs(1),
        );
        let discover_handle = handle.clone();
        let waiting = tokio::spawn(async move { discover_handle.discover(info_hash).await });
        let mut request = [0; 2048];

        let inbound = KrpcMessage::PingQuery {
            transaction_id: b"in".to_vec(),
            node_id: [2; 20],
        };
        inbound_client
            .send_to(&inbound.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut response = [0; 2048];
        tokio::time::timeout(
            Duration::from_secs(1),
            inbound_client.recv_from(&mut response),
        )
        .await
        .unwrap()
        .unwrap();

        for _ in 0..2 {
            let (size, actor_source) = seed.recv_from(&mut request).await.unwrap();
            let query = KrpcMessage::decode(&request[..size]).unwrap();
            let response = match query {
                KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                    KrpcMessage::FindNodeResponse {
                        transaction_id,
                        node_id: seed_node_id,
                        families: NodeWant::IPV4,
                        nodes: Vec::new(),
                        nodes6: Vec::new(),
                    }
                }
                KrpcMessage::GetPeersQuery { transaction_id, .. } => {
                    KrpcMessage::GetPeersResponseValues {
                        transaction_id,
                        node_id: seed_node_id,
                        token: b"token".to_vec(),
                        values: vec![peer],
                        values6: Vec::new(),
                    }
                }
                message => panic!("unexpected startup/discovery query: {message:?}"),
            };
            seed.send_to(&response.encode().unwrap(), actor_source)
                .await
                .unwrap();
        }
        let result = waiting.await.unwrap().unwrap();
        assert_eq!(result.peers, [peer]);
        assert_eq!(result.queried_nodes, 1);

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.served_queries, 1);
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn discover6_uses_verified_live_route_without_static_seeds() {
        let socket4 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let socket6 = UdpSocket::bind("[::1]:0").await.unwrap();
        let server = UdpSocket::bind("[::1]:0").await.unwrap();
        let SocketAddr::V6(address) = server.local_addr().unwrap() else {
            unreachable!()
        };
        let (handle, runtime) = spawn_dht_runtime_with_ipv6(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
        );
        let mock = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            loop {
                let (size, source) = server.recv_from(&mut buffer).await.unwrap();
                let message = KrpcMessage::decode(&buffer[..size]).unwrap();
                let reply = match message {
                    KrpcMessage::PingQuery { transaction_id, .. } => KrpcMessage::PingResponse {
                        transaction_id,
                        node_id: [2; 20],
                    },
                    KrpcMessage::GetPeersQuery { transaction_id, .. } => {
                        KrpcMessage::GetPeersResponseValues {
                            transaction_id,
                            node_id: [2; 20],
                            token: vec![1],
                            values: Vec::new(),
                            values6: vec!["[2001:db8::1]:6881".parse().unwrap()],
                        }
                    }
                    other => panic!("unexpected query: {other:?}"),
                };
                server
                    .send_to(&reply.encode().unwrap(), source)
                    .await
                    .unwrap();
            }
        });
        handle.ping6(address).await.unwrap();
        let result = handle.discover6([7; 20]).await.unwrap();
        assert_eq!(
            result.peers6,
            vec![
                "[2001:db8::1]:6881"
                    .parse::<std::net::SocketAddrV6>()
                    .unwrap()
            ]
        );
        mock.abort();
        let _ = mock.await;
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn get_peers_lookup_has_three_in_flight_and_refills() {
        let actor = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut servers = Vec::new();
        let mut seeds = Vec::new();
        for id in 1..=4 {
            let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let SocketAddr::V4(address) = socket.local_addr().unwrap() else {
                unreachable!()
            };
            seeds.push(CompactNode {
                id: [id; 20],
                address,
            });
            servers.push(socket);
        }
        let (handle, runtime) =
            spawn_dht_runtime(actor, [9; 20], Vec::new(), Duration::from_secs(2));
        let lookup_handle = handle.clone();
        let (sender, mut early_peers) = mpsc::channel(1);
        let lookup = tokio::spawn(async move {
            lookup_handle
                .get_peers_iterative_streaming([0; 20], seeds, Some(&sender))
                .await
        });
        let mut buffer = [0; 2048];
        let mut requests = Vec::new();
        for server in &servers[..3] {
            let (size, source) =
                tokio::time::timeout(Duration::from_millis(200), server.recv_from(&mut buffer))
                    .await
                    .expect("three requests must start without waiting for a response")
                    .unwrap();
            requests.push((
                KrpcMessage::decode(&buffer[..size])
                    .unwrap()
                    .transaction_id()
                    .to_vec(),
                source,
            ));
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(30), servers[3].recv_from(&mut buffer))
                .await
                .is_err()
        );
        // Leave the nearest node silent; a different completion must refill the window.
        servers[1]
            .send_to(
                &KrpcMessage::GetPeersResponseValues {
                    transaction_id: requests[1].0.clone(),
                    node_id: [2; 20],
                    token: vec![1],
                    values: vec!["192.0.2.50:6881".parse().unwrap()],
                    values6: Vec::new(),
                }
                .encode()
                .unwrap(),
                requests[1].1,
            )
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_millis(200),
            servers[3].recv_from(&mut buffer),
        )
        .await
        .expect("completion must refill the window before the nearest node times out")
        .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(200), early_peers.recv())
                .await
                .unwrap()
                .unwrap(),
            "192.0.2.50:6881".parse::<SocketAddr>().unwrap()
        );
        lookup.abort();
        let _ = lookup.await;
        drop(handle);
        tokio::time::timeout(Duration::from_secs(3), runtime)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn discover_and_announce_uses_waiter_discovery_then_preserves_token_and_port() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let seed = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_address = match seed.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let inbound_client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let seed_node_id = [9; 20];
        let info_hash = [7; 20];
        let peer_port = 51413;
        let token = vec![0, 0xff];
        let seed_node = CompactNode {
            id: seed_node_id,
            address: seed_address,
        };
        let (handle, runtime) = spawn_dht_runtime(
            actor_socket,
            [1; 20],
            vec![seed_node],
            Duration::from_secs(1),
        );
        let announce_handle = handle.clone();
        let waiting = tokio::spawn(async move {
            announce_handle
                .discover_and_announce(info_hash, peer_port)
                .await
        });
        let mut request = [0; 2048];

        let inbound = KrpcMessage::PingQuery {
            transaction_id: b"in".to_vec(),
            node_id: [2; 20],
        };
        inbound_client
            .send_to(&inbound.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let mut response = [0; 2048];
        inbound_client.recv_from(&mut response).await.unwrap();

        let (announce, actor_source) = loop {
            let (size, actor_source) = seed.recv_from(&mut request).await.unwrap();
            let query = KrpcMessage::decode(&request[..size]).unwrap();
            match query {
                KrpcMessage::FindNodeQuery { transaction_id, .. } => {
                    seed.send_to(
                        &KrpcMessage::FindNodeResponse {
                            transaction_id,
                            node_id: seed_node_id,
                            families: NodeWant::IPV4,
                            nodes: Vec::new(),
                            nodes6: Vec::new(),
                        }
                        .encode()
                        .unwrap(),
                        actor_source,
                    )
                    .await
                    .unwrap();
                }
                KrpcMessage::GetPeersQuery { transaction_id, .. } => {
                    seed.send_to(
                        &KrpcMessage::GetPeersResponseValues {
                            transaction_id,
                            node_id: seed_node_id,
                            token: token.clone(),
                            values: Vec::new(),
                            values6: Vec::new(),
                        }
                        .encode()
                        .unwrap(),
                        actor_source,
                    )
                    .await
                    .unwrap();
                }
                announce @ KrpcMessage::AnnouncePeerQuery { .. } => {
                    break (announce, actor_source);
                }
                message => panic!("unexpected discovery/announce query: {message:?}"),
            }
        };
        assert!(matches!(
            &announce,
            KrpcMessage::AnnouncePeerQuery {
                info_hash: target,
                port,
                implied_port: false,
                token: received_token,
                ..
            } if *target == info_hash
                && *port == peer_port
                && *received_token == token
        ));

        let inbound_during_announce = KrpcMessage::PingQuery {
            transaction_id: b"during-announce".to_vec(),
            node_id: [3; 20],
        };
        inbound_client
            .send_to(&inbound_during_announce.encode().unwrap(), actor_address)
            .await
            .unwrap();
        let (size, _) = tokio::time::timeout(
            Duration::from_millis(100),
            inbound_client.recv_from(&mut response),
        )
        .await
        .expect("actor should serve inbound ping while announce waits")
        .unwrap();
        assert!(matches!(
            KrpcMessage::decode(&response[..size]).unwrap(),
            KrpcMessage::PingResponse {
                transaction_id,
                node_id,
            } if transaction_id == b"during-announce" && node_id == [1; 20]
        ));

        seed.send_to(
            &KrpcMessage::announce_peer_response(announce.transaction_id().to_vec(), seed_node_id)
                .encode()
                .unwrap(),
            actor_source,
        )
        .await
        .unwrap();

        let result = waiting.await.unwrap().unwrap();
        assert_eq!(result.discovery.queried_nodes, 1);
        assert_eq!(result.announce.successful_nodes, [seed_node]);
        assert!(result.announce.failures.is_empty());
        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.served_queries, 2);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn shared_discover_and_announce_keeps_ipv6_discovery_results() {
        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let seed6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V6(seed_address6) = seed6.local_addr().unwrap() else {
            unreachable!();
        };
        let seed_node = CompactNode6 {
            id: [9; 20],
            address: seed_address6,
        };
        let peer6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 51413, 0, 0);
        let (handle, runtime) = spawn_dht_runtime_with_ipv6_seeds(
            socket4,
            socket6,
            [1; 20],
            Vec::new(),
            vec![seed_node],
            Duration::from_secs(1),
        );
        let info_hash = [7; 20];
        let mock = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = seed6.recv_from(&mut buffer).await.unwrap();
            let query = KrpcMessage::decode(&buffer[..size]).unwrap();
            assert!(matches!(
                &query,
                KrpcMessage::GetPeersQuery {
                    info_hash: value,
                    want: Some(NodeWant::IPV6),
                    ..
                } if *value == info_hash
            ));
            seed6
                .send_to(
                    &KrpcMessage::GetPeersResponseValues {
                        transaction_id: query.transaction_id().to_vec(),
                        node_id: seed_node.id,
                        token: b"token6".to_vec(),
                        values: Vec::new(),
                        values6: vec![peer6],
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
            let (size, source) = seed6.recv_from(&mut buffer).await.unwrap();
            let announce = KrpcMessage::decode(&buffer[..size]).unwrap();
            assert!(matches!(
                &announce,
                KrpcMessage::AnnouncePeerQuery {
                    info_hash: value,
                    port: 6881,
                    implied_port: false,
                    token,
                    ..
                } if *value == info_hash && token == b"token6"
            ));
            seed6
                .send_to(
                    &KrpcMessage::announce_peer_response(
                        announce.transaction_id().to_vec(),
                        seed_node.id,
                    )
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });

        let result = handle.discover_and_announce(info_hash, 6881).await.unwrap();

        assert_eq!(result.discovery.peers6, [peer6]);
        assert_eq!(result.discovery.tokens6.len(), 1);
        assert!(result.announce.successful_nodes.is_empty());
        assert!(result.announce.failures.is_empty());
        assert_eq!(result.announce6.successful_nodes, [seed_node]);
        assert!(result.announce6.failures.is_empty());
        mock.await.unwrap();
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn announce_to_node_waiter_classifies_success_error_unexpected_and_timeout() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let node = CompactNode {
            id: [9; 20],
            address: match server.local_addr().unwrap() {
                SocketAddr::V4(address) => address,
                SocketAddr::V6(_) => unreachable!(),
            },
        };
        let info_hash = [7; 20];
        let peer_port = 51413;
        let (handle, runtime) =
            spawn_dht_runtime(actor_socket, [1; 20], Vec::new(), Duration::from_millis(20));
        let mut request = [0; 2048];

        let success_handle = handle.clone();
        let success = tokio::spawn(async move {
            success_handle
                .announce_to_node(
                    info_hash,
                    peer_port,
                    AnnounceToken {
                        node,
                        token: b"success".to_vec(),
                    },
                )
                .await
        });
        let (size, actor_source) = server.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        assert!(matches!(
            &query,
            KrpcMessage::AnnouncePeerQuery {
                port,
                implied_port: false,
                token,
                ..
            } if *port == peer_port && token == b"success"
        ));
        server
            .send_to(
                &KrpcMessage::announce_peer_response(query.transaction_id().to_vec(), node.id)
                    .encode()
                    .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        assert_eq!(success.await.unwrap(), Ok(node));

        let error_handle = handle.clone();
        let krpc_error = tokio::spawn(async move {
            error_handle
                .announce_to_node(
                    info_hash,
                    peer_port,
                    AnnounceToken {
                        node,
                        token: b"error".to_vec(),
                    },
                )
                .await
        });
        let (size, actor_source) = server.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        server
            .send_to(
                &KrpcMessage::Error {
                    transaction_id: query.transaction_id().to_vec(),
                    code: KrpcErrorCode::Protocol,
                    message: "bad token".to_owned(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        assert_eq!(
            krpc_error.await.unwrap(),
            Err(AnnounceFailure {
                node,
                kind: AnnounceFailureKind::Krpc(KrpcErrorCode::Protocol),
            })
        );

        let unexpected_handle = handle.clone();
        let unexpected = tokio::spawn(async move {
            unexpected_handle
                .announce_to_node(
                    info_hash,
                    peer_port,
                    AnnounceToken {
                        node,
                        token: b"unexpected".to_vec(),
                    },
                )
                .await
        });
        let (size, actor_source) = server.recv_from(&mut request).await.unwrap();
        let query = KrpcMessage::decode(&request[..size]).unwrap();
        server
            .send_to(
                &KrpcMessage::FindNodeResponse {
                    transaction_id: query.transaction_id().to_vec(),
                    node_id: node.id,
                    families: NodeWant::IPV4,
                    nodes: Vec::new(),
                    nodes6: Vec::new(),
                }
                .encode()
                .unwrap(),
                actor_source,
            )
            .await
            .unwrap();
        assert_eq!(
            unexpected.await.unwrap(),
            Err(AnnounceFailure {
                node,
                kind: AnnounceFailureKind::UnexpectedResponse,
            })
        );

        let timeout_handle = handle.clone();
        let timeout = tokio::spawn(async move {
            timeout_handle
                .announce_to_node(
                    info_hash,
                    peer_port,
                    AnnounceToken {
                        node,
                        token: b"timeout".to_vec(),
                    },
                )
                .await
        });
        server.recv_from(&mut request).await.unwrap();
        assert_eq!(
            timeout.await.unwrap(),
            Err(AnnounceFailure {
                node,
                kind: AnnounceFailureKind::TimedOut,
            })
        );

        drop(handle);
        let state = runtime.await.unwrap();
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn ipv6_announce_requires_an_ipv6_runtime_socket() {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) =
            spawn_dht_runtime(socket, [1; 20], Vec::new(), Duration::from_secs(1));
        let node = CompactNode6 {
            id: [9; 20],
            address: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0),
        };

        let failure = handle
            .announce_to_node6(
                [7; 20],
                51413,
                AnnounceToken6 {
                    node,
                    token: b"token6".to_vec(),
                },
            )
            .await
            .unwrap_err();

        assert_eq!(failure.node, node);
        assert_eq!(
            failure.kind,
            AnnounceFailureKind::Io("DHT runtime has no IPv6 socket".to_owned())
        );
        drop(handle);
        runtime.await.unwrap();
    }

    #[tokio::test]
    async fn cloned_handles_share_one_socket_and_serialize_discovery_requests() {
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server_address = match server.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let server_id = [9; 20];
        let mock = tokio::spawn(async move {
            for _ in 0..2 {
                let mut buffer = [0; 2048];
                let (size, source) = server.recv_from(&mut buffer).await.unwrap();
                let query = KrpcMessage::decode(&buffer[..size]).unwrap();
                let KrpcMessage::GetPeersQuery { info_hash, .. } = query else {
                    panic!("expected get_peers");
                };
                server
                    .send_to(
                        &KrpcMessage::GetPeersResponseValues {
                            transaction_id: query.transaction_id().to_vec(),
                            node_id: server_id,
                            token: vec![info_hash[19]],
                            values: vec![SocketAddrV4::new(
                                Ipv4Addr::new(198, 51, 100, info_hash[19]),
                                6881,
                            )],
                            values6: Vec::new(),
                        }
                        .encode()
                        .unwrap(),
                        source,
                    )
                    .await
                    .unwrap();
            }
        });
        let (handle, runtime) = spawn_dht_runtime(
            client,
            [1; 20],
            vec![CompactNode {
                id: server_id,
                address: server_address,
            }],
            Duration::from_secs(1),
        );
        let second_handle = handle.clone();

        let (first, second) =
            tokio::join!(handle.discover([7; 20]), second_handle.discover([8; 20]));

        assert_eq!(first.unwrap().tokens[0].token, [7]);
        assert_eq!(second.unwrap().tokens[0].token, [8]);
        mock.await.unwrap();
        drop(handle);
        drop(second_handle);
        let state = runtime.await.unwrap();
        assert_eq!(
            state
                .routing_table
                .closest_good_nodes([0; 20], unix_time_seconds())
                .len(),
            1
        );
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn configured_interval_runs_automatically_and_stops_with_last_handle() {
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let (handle, runtime) = spawn_dht_runtime_with_maintenance(
            client,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
            Some(MaintenanceConfig {
                interval: Duration::from_millis(10),
                peer_ttl: Duration::from_secs(30 * 60),
            }),
        );

        tokio::time::sleep(Duration::from_millis(35)).await;
        drop(handle);
        let state = runtime.await.unwrap();

        assert!(state.maintenance_ticks >= 1);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn actor_maintenance_cleans_expired_peers_with_configured_ttl() {
        let actor_socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let actor_address = actor_socket.local_addr().unwrap();
        let peer = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let info_hash = [7; 20];
        let peer_node_id = [2; 20];
        let (handle, runtime) = spawn_dht_runtime_with_maintenance(
            actor_socket,
            [1; 20],
            Vec::new(),
            Duration::from_secs(1),
            Some(MaintenanceConfig {
                interval: Duration::from_secs(60 * 60),
                peer_ttl: Duration::ZERO,
            }),
        );
        let mut buffer = [0; 2048];

        peer.send_to(
            &KrpcMessage::GetPeersQuery {
                transaction_id: b"get".to_vec(),
                node_id: peer_node_id,
                info_hash,
                want: None,
            }
            .encode()
            .unwrap(),
            actor_address,
        )
        .await
        .unwrap();
        let (size, _) = peer.recv_from(&mut buffer).await.unwrap();
        let token = match KrpcMessage::decode(&buffer[..size]).unwrap() {
            KrpcMessage::GetPeersResponseNodes { token, .. }
            | KrpcMessage::GetPeersResponseValues { token, .. } => token,
            response => panic!("expected get_peers response, got {response:?}"),
        };
        peer.send_to(
            &KrpcMessage::AnnouncePeerQuery {
                transaction_id: b"announce".to_vec(),
                node_id: peer_node_id,
                info_hash,
                port: 6881,
                implied_port: false,
                token,
            }
            .encode()
            .unwrap(),
            actor_address,
        )
        .await
        .unwrap();
        peer.recv_from(&mut buffer).await.unwrap();

        let announced_at = unix_time_seconds();
        while unix_time_seconds() == announced_at {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let maintenance_handle = handle.clone();
        let maintenance = tokio::spawn(async move { maintenance_handle.maintain().await.unwrap() });
        let (size, actor_source) = peer.recv_from(&mut buffer).await.unwrap();
        let ping = KrpcMessage::decode(&buffer[..size]).unwrap();
        peer.send_to(
            &KrpcMessage::PingResponse {
                transaction_id: ping.transaction_id().to_vec(),
                node_id: peer_node_id,
            }
            .encode()
            .unwrap(),
            actor_source,
        )
        .await
        .unwrap();

        let result = maintenance.await.unwrap();
        assert_eq!(result.expired_peers, 1);
        assert_eq!(result.responded, 1);
        drop(handle);
        let state = runtime.await.unwrap();
        assert!(state.peer_store.peers(info_hash).is_empty());
        assert_eq!(state.pending_response_waiters, 0);
        assert_eq!(state.transactions.pending_len(), 0);
    }

    #[test]
    fn maintenance_cleanup_counts_ipv4_and_ipv6_peers_at_same_ttl_boundary() {
        let source4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50_000);
        let source6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 50_001, 0, 0);
        let mut tokens = TokenManager::from_secret([3; 20], 100);
        let mut store4 = PeerStore::default();
        let mut store6 = PeerStore6::default();
        let announce = |info_hash, token| KrpcMessage::AnnouncePeerQuery {
            transaction_id: b"announce".to_vec(),
            node_id: [2; 20],
            info_hash,
            port: 6881,
            implied_port: false,
            token,
        };
        let token4 = tokens.issue(IpAddr::V4(*source4.ip()), 100).to_vec();
        let token6 = tokens.issue(IpAddr::V6(*source6.ip()), 100).to_vec();
        store4
            .handle_announce(&announce([4; 20], token4), source4, &mut tokens, 100)
            .unwrap();
        store6
            .handle_announce(&announce([6; 20], token6), source6, &mut tokens, 100)
            .unwrap();

        assert_eq!(cleanup_peer_stores(&mut store4, &mut store6, 160, 60), 0);
        assert_eq!(cleanup_peer_stores(&mut store4, &mut store6, 161, 60), 2);
        assert!(store4.peers([4; 20]).is_empty());
        assert!(store6.peers([6; 20]).is_empty());
    }
}
