//! Verify a user-supplied DHT endpoint against the running node before reporting admission.
use super::{krpc::KrpcMessage, runtime::DhtRuntimeHandle};
use futures_util::{StreamExt, stream};
use serde::Serialize;
use std::{
    net::{IpAddr, SocketAddr},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum AddNodeError {
    InvalidAddress,
    NoUsableAddress,
    Unavailable,
    Unresponsive,
    NotRetained,
    TimedOut,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AddedNode {
    pub address: String,
    pub node_id: String,
}

fn endpoint(value: &str) -> Result<(String, u16), AddNodeError> {
    let value = value.trim();
    if value.is_empty() || value.len() > 320 {
        return Err(AddNodeError::InvalidAddress);
    }
    if let Ok(address) = value.parse::<SocketAddr>() {
        if !usable(address) {
            return Err(AddNodeError::InvalidAddress);
        }
        return Ok((address.ip().to_string(), address.port()));
    }
    let (host, port) = value.rsplit_once(':').ok_or(AddNodeError::InvalidAddress)?;
    let port = port
        .parse::<u16>()
        .ok()
        .filter(|p| *p > 0)
        .ok_or(AddNodeError::InvalidAddress)?;
    let host = host.trim_end_matches('.');
    if host.len() > 253
        || host.split('.').any(|label| {
            label.is_empty()
                || label.len() > 63
                || label.starts_with('-')
                || label.ends_with('-')
                || !label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Err(AddNodeError::InvalidAddress);
    }
    // Reject malformed IP literals rather than treating them as hostnames.
    if host.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Err(AddNodeError::InvalidAddress);
    }
    Ok((host.to_ascii_lowercase(), port))
}
fn usable(address: SocketAddr) -> bool {
    if address.port() == 0 {
        return false;
    }
    match address.ip() {
        IpAddr::V4(ip) => !ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast(),
        IpAddr::V6(ip) => {
            !ip.is_unspecified() && !ip.is_multicast() && ip.to_ipv4_mapped().is_none()
        }
    }
}

pub async fn add_node(
    runtime: &DhtRuntimeHandle,
    address: &str,
) -> Result<AddedNode, AddNodeError> {
    let (host, port) = endpoint(address)?;
    if runtime.is_closed() {
        return Err(AddNodeError::Unavailable);
    }
    tokio::time::timeout(Duration::from_secs(8), async {
        let addresses = tokio::net::lookup_host((host.as_str(), port))
            .await
            .map_err(|_| AddNodeError::NoUsableAddress)?;
        let mut candidates = Vec::new();
        for address in addresses.filter(|address| {
            usable(*address) && (!address.is_ipv6() || runtime.local_address6().is_some())
        }) {
            if !candidates.contains(&address) {
                candidates.push(address);
            }
            if candidates.len() == 4 {
                break;
            }
        }
        if candidates.is_empty() {
            return Err(AddNodeError::NoUsableAddress);
        }
        let mut attempts = stream::iter(candidates)
            .map(|address| verify(runtime, address))
            .buffer_unordered(4);
        let mut error = AddNodeError::Unresponsive;
        while let Some(result) = attempts.next().await {
            match result {
                Ok(node) => return Ok(node),
                Err(failure) => {
                    if failure == AddNodeError::NotRetained {
                        error = failure;
                    }
                }
            }
        }
        if runtime.is_closed() {
            error = AddNodeError::Unavailable;
        }
        Err(error)
    })
    .await
    .map_err(|_| AddNodeError::TimedOut)?
}

async fn verify(
    runtime: &DhtRuntimeHandle,
    address: SocketAddr,
) -> Result<AddedNode, AddNodeError> {
    let reply = match address {
        SocketAddr::V4(address) => {
            runtime
                .find_node_from(address, runtime.local_node_id())
                .await
        }
        SocketAddr::V6(address) => {
            runtime
                .find_node_from6(address, runtime.local_node_id())
                .await
        }
    }
    .map_err(|_| AddNodeError::Unresponsive)?;
    let KrpcMessage::FindNodeResponse { node_id, .. } = reply else {
        return Err(AddNodeError::Unresponsive);
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    // A full healthy bucket may legally decline admission; do not claim it was added.
    let retained = match address {
        SocketAddr::V4(address) => runtime
            .routing_snapshot_at(now)
            .await
            .map_err(|_| AddNodeError::Unavailable)?
            .iter()
            .any(|node| node.id == node_id && node.address == address),
        SocketAddr::V6(address) => runtime
            .routing_snapshot6_at(now)
            .await
            .map_err(|_| AddNodeError::Unavailable)?
            .iter()
            .any(|node| node.id == node_id && node.address == address),
    };
    if !retained {
        return Err(AddNodeError::NotRetained);
    }
    Ok(AddedNode {
        address: address.to_string(),
        node_id: hex::encode(node_id),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dht::{krpc::NodeWant, runtime::spawn_dht_runtime_with_ipv6};
    #[test]
    fn endpoint_validation_accepts_hosts_and_dual_stack_without_urls() {
        assert_eq!(
            endpoint(" Router.Example:6881 ").unwrap(),
            ("router.example".into(), 6881)
        );
        assert!(endpoint("127.0.0.1:6881").is_ok());
        assert!(endpoint("[::1]:6881").is_ok());
        for value in [
            "",
            "node.example",
            "http://node.example:80",
            "node.example:0",
            "0.0.0.0:1",
            "255.255.255.255:1",
            "224.0.0.1:1",
            "[::]:1",
            "[ff02::1]:1",
            "999.1.2.3:1",
            "user@node.example:1",
            "node.example/path:1",
        ] {
            assert!(endpoint(value).is_err(), "{value}");
        }
    }
    #[tokio::test]
    async fn verifies_and_reuses_ipv4_and_ipv6_nodes_in_the_existing_runtime() {
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let socket6 = tokio::net::UdpSocket::bind("[::1]:0").await.unwrap();
        let (runtime, task) = spawn_dht_runtime_with_ipv6(
            socket,
            socket6,
            [0; 20],
            vec![],
            Duration::from_millis(100),
        );
        for (bind, families) in [("127.0.0.1:0", NodeWant::IPV4), ("[::1]:0", NodeWant::IPV6)] {
            let peer = tokio::net::UdpSocket::bind(bind).await.unwrap();
            let address = peer.local_addr().unwrap();
            let responder = tokio::spawn(async move {
                for _ in 0..2 {
                    let mut buffer = [0; 2048];
                    let (size, source) = peer.recv_from(&mut buffer).await.unwrap();
                    let KrpcMessage::FindNodeQuery {
                        transaction_id,
                        target,
                        ..
                    } = KrpcMessage::decode(&buffer[..size]).unwrap()
                    else {
                        panic!("expected find_node")
                    };
                    assert_eq!(target, [0; 20]);
                    let response = KrpcMessage::FindNodeResponse {
                        transaction_id,
                        node_id: [7; 20],
                        families,
                        nodes: vec![],
                        nodes6: vec![],
                    };
                    peer.send_to(&response.encode().unwrap(), source)
                        .await
                        .unwrap();
                }
            });
            for _ in 0..2 {
                let added = add_node(&runtime, &address.to_string()).await.unwrap();
                assert_eq!(added.node_id, hex::encode([7; 20]));
                assert_eq!(added.address, address.to_string());
            }
            responder.await.unwrap();
        }
        runtime.shutdown().await;
        task.await.unwrap();
        assert_eq!(
            add_node(&runtime, "127.0.0.1:1").await.unwrap_err(),
            AddNodeError::Unavailable
        );
    }
    #[tokio::test(start_paused = true)]
    async fn overall_budget_includes_waiting_for_the_runtime() {
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (runtime, task) = crate::dht::runtime::spawn_dht_runtime(
            socket,
            [0; 20],
            vec![],
            Duration::from_secs(60),
        );
        let start = tokio::time::Instant::now();
        assert_eq!(
            add_node(&runtime, &peer.local_addr().unwrap().to_string())
                .await
                .unwrap_err(),
            AddNodeError::TimedOut
        );
        assert_eq!(start.elapsed(), Duration::from_secs(8));
        runtime.shutdown().await;
        task.await.unwrap();
    }

    #[tokio::test]
    async fn local_node_response_is_not_reported_as_routing_admission() {
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (runtime, task) = crate::dht::runtime::spawn_dht_runtime(
            socket,
            [0; 20],
            vec![],
            Duration::from_millis(100),
        );
        assert_eq!(
            add_node(&runtime, &runtime.local_address().to_string())
                .await
                .unwrap_err(),
            AddNodeError::NotRetained
        );
        assert!(runtime.routing_snapshot_at(0).await.unwrap().is_empty());
        runtime.shutdown().await;
        task.await.unwrap();
    }

    #[tokio::test]
    async fn silent_node_is_not_reported_as_added() {
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (runtime, task) = crate::dht::runtime::spawn_dht_runtime(
            socket,
            [0; 20],
            vec![],
            Duration::from_millis(30),
        );
        assert_eq!(
            add_node(&runtime, &peer.local_addr().unwrap().to_string())
                .await
                .unwrap_err(),
            AddNodeError::Unresponsive
        );
        assert!(runtime.routing_snapshot_at(0).await.unwrap().is_empty());
        runtime.shutdown().await;
        task.await.unwrap();
    }
}
