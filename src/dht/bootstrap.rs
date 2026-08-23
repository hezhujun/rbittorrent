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

pub async fn bootstrap_ipv4<R: DhtBootstrapResolver>(
    runtime: &DhtRuntimeHandle,
    endpoints: &[DhtBootstrapHost],
    resolver: &R,
) -> DhtBootstrapResult {
    let resolution = resolve_ipv4_bootstrap_hosts(endpoints, resolver).await;
    let mut query_failures = Vec::new();
    let mut candidates = Vec::<CompactNode>::new();
    let mut node_ids = HashSet::new();
    let mut addresses = HashSet::new();
    for &address in &resolution.addresses {
        match runtime.bootstrap_from_endpoint(address).await {
            Ok(result) => {
                for node in result.closest_nodes {
                    if node_ids.insert(node.id) && addresses.insert(node.address) {
                        candidates.push(node);
                    }
                }
            }
            Err(error) => query_failures.push(DhtBootstrapQueryFailure { address, error }),
        }
    }
    let lookup = runtime
        .find_node_iterative(runtime.local_node_id(), candidates)
        .await;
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
