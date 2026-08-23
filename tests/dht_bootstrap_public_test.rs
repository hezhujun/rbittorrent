use std::time::Duration;

use rbittorrent::dht::bootstrap::{
    TokioDhtBootstrapResolver, bootstrap_ipv4, default_dht_bootstrap_hosts,
};
use rbittorrent::dht::runtime::spawn_dht_runtime;
use tokio::net::UdpSocket;

#[tokio::test]
#[ignore = "contacts public Mainline DHT bootstrap services"]
async fn default_public_bootstrap_returns_verified_nodes() {
    let socket = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    let (handle, actor) =
        spawn_dht_runtime(socket, rand::random(), Vec::new(), Duration::from_secs(3));

    let result = bootstrap_ipv4(
        &handle,
        &default_dht_bootstrap_hosts(),
        &TokioDhtBootstrapResolver,
    )
    .await;

    assert!(
        result.lookup.successful_responses > 0,
        "no public bootstrap endpoint returned a valid find_node response: resolution failures={:?}, query failures={:?}",
        result.resolution.failures,
        result.query_failures
    );
    assert!(
        !handle
            .routing_seeds(handle.local_node_id())
            .await
            .unwrap()
            .is_empty()
    );

    drop(handle);
    actor.await.unwrap();
}
