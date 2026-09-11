use std::collections::HashSet;
use std::error::Error;
use std::future::Future;
use std::net::{IpAddr, SocketAddr, SocketAddrV4};

use tokio::net::lookup_host;

use super::compact::CompactNode;
use super::lookup::FindNodeResult;
use super::runtime::DhtRuntimeHandle;

pub const DEFAULT_DHT_BOOTSTRAP_HOSTS: [(&str, u16); 3] = [
    ("dht.transmissionbt.com", 6881),
    ("router.bittorrent.com", 6881),
    ("dht.libtorrent.org", 25401),
];

pub fn default_dht_bootstrap_hosts() -> Vec<DhtBootstrapHost> {
    DEFAULT_DHT_BOOTSTRAP_HOSTS
        .into_iter()
        .map(|(host, port)| {
            DhtBootstrapHost::new(host, port).expect("default bootstrap endpoints must be valid")
        })
        .collect()
}

#[derive(Debug, Clone, Eq, Hash, PartialEq)]
pub struct DhtBootstrapHost {
    pub host: String,
    pub port: u16,
}

impl DhtBootstrapHost {
    pub fn new(host: impl Into<String>, port: u16) -> Result<Self, &'static str> {
        let host = host.into();
        if host.trim().is_empty() {
            return Err("DHT bootstrap host must not be empty");
        }
        if port == 0 {
            return Err("DHT bootstrap port must be non-zero");
        }
        Ok(Self { host, port })
    }
}

pub trait DhtBootstrapResolver: Sync {
    fn resolve(
        &self,
        host: &str,
        port: u16,
    ) -> impl Future<Output = Result<Vec<SocketAddr>, Box<dyn Error>>> + Send;
}

pub struct TokioDhtBootstrapResolver;

impl DhtBootstrapResolver for TokioDhtBootstrapResolver {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, Box<dyn Error>> {
        Ok(lookup_host((host, port)).await?.collect())
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DhtBootstrapResolutionFailure {
    pub endpoint: DhtBootstrapHost,
    pub error: String,
}

#[derive(Debug, Default, Eq, PartialEq)]
pub struct DhtBootstrapResolution {
    pub addresses: Vec<SocketAddrV4>,
    pub failures: Vec<DhtBootstrapResolutionFailure>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DhtBootstrapQueryFailure {
    pub address: SocketAddrV4,
    pub error: String,
}

#[derive(Debug, Eq, PartialEq)]
pub struct DhtBootstrapResult {
    pub resolution: DhtBootstrapResolution,
    pub query_failures: Vec<DhtBootstrapQueryFailure>,
    pub lookup: FindNodeResult,
}

pub async fn resolve_ipv4_bootstrap_hosts<R: DhtBootstrapResolver>(
    endpoints: &[DhtBootstrapHost],
    resolver: &R,
) -> DhtBootstrapResolution {
    let mut resolution = DhtBootstrapResolution::default();
    let mut seen = HashSet::new();
    for endpoint in endpoints {
        if let Ok(ip) = endpoint.host.parse::<IpAddr>() {
            match ip {
                IpAddr::V4(ip) => push_address(
                    &mut resolution,
                    &mut seen,
                    SocketAddrV4::new(ip, endpoint.port),
                ),
                IpAddr::V6(_) => resolution.failures.push(DhtBootstrapResolutionFailure {
                    endpoint: endpoint.clone(),
                    error: "DHT bootstrap host resolved only to IPv6".to_owned(),
                }),
            }
            continue;
        }
        match resolver.resolve(&endpoint.host, endpoint.port).await {
            Ok(addresses) => {
                let mut found_ipv4 = false;
                for address in addresses {
                    if let SocketAddr::V4(address) = address {
                        found_ipv4 = true;
                        push_address(&mut resolution, &mut seen, address);
                    }
                }
                if !found_ipv4 {
                    resolution.failures.push(DhtBootstrapResolutionFailure {
                        endpoint: endpoint.clone(),
                        error: "DHT bootstrap host resolved to no IPv4 addresses".to_owned(),
                    });
                }
            }
            Err(error) => resolution.failures.push(DhtBootstrapResolutionFailure {
                endpoint: endpoint.clone(),
                error: error.to_string(),
            }),
        }
    }
    resolution
}

fn push_address(
    resolution: &mut DhtBootstrapResolution,
    seen: &mut HashSet<SocketAddrV4>,
    address: SocketAddrV4,
) {
    if seen.insert(address) {
        resolution.addresses.push(address);
    }
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BootstrapOutcome {
    #[default]
    NotStarted,
    Running,
    Succeeded,
    Failed,
    TimedOut,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BootstrapStage {
    Dns,
    EntryQuery,
    Lookup,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BootstrapStep {
    pub stage: BootstrapStage,
    pub endpoint: Option<String>,
    pub outcome: BootstrapOutcome,
    pub elapsed_ms: u64,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BootstrapDiagnostics {
    pub outcome: BootstrapOutcome,
    pub steps: Vec<BootstrapStep>,
}

/// Publish each step before awaiting it so cancellation retains partial evidence.
/// This report belongs only to bootstrap; it says nothing about runtime availability.
pub async fn bootstrap_ipv4_diagnosed<R: DhtBootstrapResolver>(
    runtime: &DhtRuntimeHandle,
    endpoints: &[DhtBootstrapHost],
    resolver: &R,
    budget: std::time::Duration,
    progress: &tokio::sync::watch::Sender<BootstrapDiagnostics>,
) {
    progress.send_replace(BootstrapDiagnostics {
        outcome: BootstrapOutcome::Running,
        steps: Vec::new(),
    });
    let mut started = tokio::time::Instant::now();
    let result = tokio::time::timeout(
        budget,
        bootstrap_ipv4_observed(runtime, endpoints, resolver, |stage, endpoint, result| {
            progress.send_modify(|report| match result {
                None => {
                    started = tokio::time::Instant::now();
                    report.steps.push(BootstrapStep {
                        stage,
                        endpoint,
                        outcome: BootstrapOutcome::Running,
                        elapsed_ms: 0,
                        error: None,
                    });
                }
                Some(result) => {
                    if let Some(step) = report.steps.last_mut() {
                        step.elapsed_ms = started.elapsed().as_millis() as u64;
                        step.outcome = if result.is_ok() {
                            BootstrapOutcome::Succeeded
                        } else {
                            BootstrapOutcome::Failed
                        };
                        step.error = result.err();
                    }
                }
            });
        }),
    )
    .await;
    progress.send_modify(|report| {
        report.outcome = match result {
            Ok(ref result) if result.lookup.successful_responses > 0 => BootstrapOutcome::Succeeded,
            Ok(_) => BootstrapOutcome::Failed,
            Err(_) => {
                if let Some(step) = report.steps.last_mut() {
                    step.outcome = BootstrapOutcome::TimedOut;
                    step.elapsed_ms = started.elapsed().as_millis() as u64;
                    step.error = Some("Overall bootstrap budget exhausted during this step".into());
                }
                BootstrapOutcome::TimedOut
            }
        };
    });
}

pub async fn bootstrap_ipv4<R: DhtBootstrapResolver>(
    runtime: &DhtRuntimeHandle,
    endpoints: &[DhtBootstrapHost],
    resolver: &R,
) -> DhtBootstrapResult {
    bootstrap_ipv4_observed(runtime, endpoints, resolver, |_, _, _| {}).await
}

async fn bootstrap_ipv4_observed<R: DhtBootstrapResolver>(
    runtime: &DhtRuntimeHandle,
    endpoints: &[DhtBootstrapHost],
    resolver: &R,
    mut observe: impl FnMut(BootstrapStage, Option<String>, Option<Result<(), String>>),
) -> DhtBootstrapResult {
    let mut resolution = DhtBootstrapResolution::default();
    let mut seen = HashSet::new();
    for endpoint in endpoints {
        let label = Some(format!("{}:{}", endpoint.host, endpoint.port));
        observe(BootstrapStage::Dns, label.clone(), None);
        let resolved = resolve_ipv4_bootstrap_hosts(std::slice::from_ref(endpoint), resolver).await;
        let result = resolved
            .failures
            .first()
            .map_or(Ok(()), |failure| Err(failure.error.clone()));
        observe(BootstrapStage::Dns, label, Some(result));
        for address in resolved.addresses {
            push_address(&mut resolution, &mut seen, address);
        }
        resolution.failures.extend(resolved.failures);
    }
    let mut query_failures = Vec::new();
    let mut candidates = Vec::<CompactNode>::new();
    let mut node_ids = HashSet::new();
    let mut addresses = HashSet::new();
    for &address in &resolution.addresses {
        let label = Some(address.to_string());
        observe(BootstrapStage::EntryQuery, label.clone(), None);
        match runtime.bootstrap_from_endpoint(address).await {
            Ok(result) => {
                observe(BootstrapStage::EntryQuery, label, Some(Ok(())));
                for node in result.closest_nodes {
                    if node_ids.insert(node.id) && addresses.insert(node.address) {
                        candidates.push(node);
                    }
                }
            }
            Err(error) => {
                observe(BootstrapStage::EntryQuery, label, Some(Err(error.clone())));
                query_failures.push(DhtBootstrapQueryFailure { address, error });
            }
        }
    }
    observe(BootstrapStage::Lookup, None, None);
    let lookup = runtime
        .find_node_iterative(runtime.local_node_id(), candidates)
        .await;
    observe(
        BootstrapStage::Lookup,
        None,
        Some(if lookup.successful_responses > 0 {
            Ok(())
        } else {
            Err("Iterative lookup received no successful responses".into())
        }),
    );
    DhtBootstrapResult {
        resolution,
        query_failures,
        lookup,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io;

    use tokio::net::UdpSocket;

    use crate::dht::krpc::{KrpcErrorCode, KrpcMessage, NodeWant};
    use crate::dht::runtime::spawn_dht_runtime;

    use super::*;

    #[tokio::test]
    async fn diagnostic_timeout_preserves_dns_failure_and_active_stage() {
        struct SlowResolver;
        impl DhtBootstrapResolver for SlowResolver {
            async fn resolve(&self, host: &str, _: u16) -> Result<Vec<SocketAddr>, Box<dyn Error>> {
                if host == "failed.example" {
                    return Err(io::Error::other("DNS failed").into());
                }
                std::future::pending().await
            }
        }
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (runtime, task) = spawn_dht_runtime(
            socket,
            [1; 20],
            vec![],
            std::time::Duration::from_millis(20),
        );
        let (progress, _) = tokio::sync::watch::channel(BootstrapDiagnostics::default());
        bootstrap_ipv4_diagnosed(
            &runtime,
            &[
                DhtBootstrapHost::new("failed.example", 1).unwrap(),
                DhtBootstrapHost::new("slow.example", 1).unwrap(),
            ],
            &SlowResolver,
            std::time::Duration::from_millis(30),
            &progress,
        )
        .await;
        let report = progress.borrow().clone();
        assert_eq!(report.outcome, BootstrapOutcome::TimedOut);
        assert_eq!(report.steps.len(), 2);
        assert_eq!(report.steps[0].outcome, BootstrapOutcome::Failed);
        assert_eq!(report.steps[1].stage, BootstrapStage::Dns);
        assert_eq!(report.steps[1].outcome, BootstrapOutcome::TimedOut);
        runtime.shutdown().await;
        task.await.unwrap();
    }

    #[tokio::test]
    async fn diagnostics_distinguish_entry_timeout_lookup_timeout_and_empty_lookup() {
        for (responses, budget, query_timeout, expected_stage, expected_outcome) in [
            (
                0,
                200,
                500,
                BootstrapStage::EntryQuery,
                BootstrapOutcome::TimedOut,
            ),
            (
                1,
                200,
                500,
                BootstrapStage::Lookup,
                BootstrapOutcome::TimedOut,
            ),
            (
                1,
                1000,
                20,
                BootstrapStage::Lookup,
                BootstrapOutcome::Failed,
            ),
            (
                2,
                1000,
                500,
                BootstrapStage::Lookup,
                BootstrapOutcome::Succeeded,
            ),
        ] {
            let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let port = peer.local_addr().unwrap().port();
            let (runtime, task) = spawn_dht_runtime(
                socket,
                [1; 20],
                vec![],
                std::time::Duration::from_millis(query_timeout),
            );
            let responder = tokio::spawn(async move {
                let mut buffer = [0; 2048];
                for _ in 0..responses {
                    let (length, source) = peer.recv_from(&mut buffer).await.unwrap();
                    let query = KrpcMessage::decode(&buffer[..length]).unwrap();
                    peer.send_to(
                        &KrpcMessage::FindNodeResponse {
                            transaction_id: query.transaction_id().to_vec(),
                            node_id: [2; 20],
                            families: NodeWant::IPV4,
                            nodes: vec![],
                            nodes6: vec![],
                        }
                        .encode()
                        .unwrap(),
                        source,
                    )
                    .await
                    .unwrap();
                }
                std::future::pending::<()>().await;
            });
            let (progress, _) = tokio::sync::watch::channel(BootstrapDiagnostics::default());
            bootstrap_ipv4_diagnosed(
                &runtime,
                &[DhtBootstrapHost::new("127.0.0.1", port).unwrap()],
                &TokioDhtBootstrapResolver,
                std::time::Duration::from_millis(budget),
                &progress,
            )
            .await;
            let report = progress.borrow().clone();
            assert_eq!(report.outcome, expected_outcome);
            assert_eq!(report.steps.last().unwrap().stage, expected_stage);
            if responses > 0 {
                assert_eq!(report.steps[1].outcome, BootstrapOutcome::Succeeded);
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs();
                let health = runtime.routing_health_at(now).await.unwrap();
                assert_eq!(health.good_nodes, 1);
                assert!(health.last_response_at.is_some());
            }
            runtime.shutdown().await;
            task.await.unwrap();
            responder.abort();
        }
    }

    struct MockResolver {
        results: HashMap<String, Result<Vec<SocketAddr>, String>>,
    }

    impl DhtBootstrapResolver for MockResolver {
        async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<SocketAddr>, Box<dyn Error>> {
            match self.results.get(host).unwrap() {
                Ok(addresses) => Ok(addresses.clone()),
                Err(error) => Err(io::Error::other(error.clone()).into()),
            }
        }
    }

    #[tokio::test]
    async fn resolution_keeps_unique_ipv4_addresses_and_reports_each_failure() {
        let resolver = MockResolver {
            results: HashMap::from([
                (
                    "mixed.example".to_owned(),
                    Ok(vec![
                        "[2001:db8::1]:6881".parse().unwrap(),
                        "192.0.2.1:6881".parse().unwrap(),
                    ]),
                ),
                (
                    "v6.example".to_owned(),
                    Ok(vec!["[2001:db8::2]:6881".parse().unwrap()]),
                ),
                ("failed.example".to_owned(), Err("DNS failed".to_owned())),
            ]),
        };
        let endpoints = vec![
            DhtBootstrapHost::new("192.0.2.1", 6881).unwrap(),
            DhtBootstrapHost::new("mixed.example", 6881).unwrap(),
            DhtBootstrapHost::new("v6.example", 6881).unwrap(),
            DhtBootstrapHost::new("failed.example", 6881).unwrap(),
        ];

        let resolution = resolve_ipv4_bootstrap_hosts(&endpoints, &resolver).await;

        assert_eq!(
            resolution.addresses,
            ["192.0.2.1:6881".parse::<SocketAddrV4>().unwrap()]
        );
        assert_eq!(resolution.failures.len(), 2);
        assert_eq!(resolution.failures[0].endpoint.host, "v6.example");
        assert_eq!(
            resolution.failures[0].error,
            "DHT bootstrap host resolved to no IPv4 addresses"
        );
        assert_eq!(resolution.failures[1].endpoint.host, "failed.example");
        assert_eq!(resolution.failures[1].error, "DNS failed");
    }

    #[test]
    fn bootstrap_host_rejects_empty_host_and_zero_port() {
        assert_eq!(
            DhtBootstrapHost::new(" ", 6881).unwrap_err(),
            "DHT bootstrap host must not be empty"
        );
        assert_eq!(
            DhtBootstrapHost::new("router.example", 0).unwrap_err(),
            "DHT bootstrap port must be non-zero"
        );
    }

    #[tokio::test]
    async fn bootstrap_continues_after_failed_endpoint_and_runs_iterative_lookup() {
        let actor_socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let failed_socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let successful_socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let failed_address = failed_socket.local_addr().unwrap();
        let successful_address = successful_socket.local_addr().unwrap();
        let resolver = MockResolver {
            results: HashMap::from([
                ("failed.example".to_owned(), Ok(vec![failed_address])),
                (
                    "successful.example".to_owned(),
                    Ok(vec![successful_address]),
                ),
            ]),
        };
        let endpoints = vec![
            DhtBootstrapHost::new("failed.example", failed_address.port()).unwrap(),
            DhtBootstrapHost::new("successful.example", successful_address.port()).unwrap(),
        ];
        let local_node_id = [1; 20];
        let bootstrap_node_id = [2; 20];
        let (handle, actor) = spawn_dht_runtime(
            actor_socket,
            local_node_id,
            Vec::new(),
            std::time::Duration::from_secs(1),
        );
        let failed_server = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (length, source) = failed_socket.recv_from(&mut buffer).await.unwrap();
            let query = KrpcMessage::decode(&buffer[..length]).unwrap();
            failed_socket
                .send_to(
                    &KrpcMessage::Error {
                        transaction_id: query.transaction_id().to_vec(),
                        code: KrpcErrorCode::Server,
                        message: "unavailable".to_owned(),
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });
        let successful_server = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            for _ in 0..2 {
                let (length, source) = successful_socket.recv_from(&mut buffer).await.unwrap();
                let query = KrpcMessage::decode(&buffer[..length]).unwrap();
                successful_socket
                    .send_to(
                        &KrpcMessage::FindNodeResponse {
                            transaction_id: query.transaction_id().to_vec(),
                            node_id: bootstrap_node_id,
                            families: NodeWant::IPV4,
                            nodes: Vec::new(),
                            nodes6: Vec::new(),
                        }
                        .encode()
                        .unwrap(),
                        source,
                    )
                    .await
                    .unwrap();
            }
        });

        let result = bootstrap_ipv4(&handle, &endpoints, &resolver).await;

        assert_eq!(result.query_failures.len(), 1);
        assert_eq!(
            result.query_failures[0].address,
            match failed_address {
                SocketAddr::V4(address) => address,
                SocketAddr::V6(_) => unreachable!(),
            }
        );
        assert_eq!(result.lookup.queried_nodes, 1);
        assert_eq!(result.lookup.successful_responses, 1);
        assert_eq!(result.lookup.closest_nodes[0].id, bootstrap_node_id);

        failed_server.await.unwrap();
        successful_server.await.unwrap();
        drop(handle);
        actor.await.unwrap();
    }
}
