use super::*;

fn peer(ip: &str, port: u16) -> PeerInfo {
    PeerInfo {
        peer_id: None,
        ip: ip.into(),
        port,
    }
}

#[test]
fn scope_and_local_filter_do_not_spend_supplier_priority() {
    let endpoint = ("127.0.0.1".to_owned(), 6881);
    let mut verified = HashSet::from([endpoint.clone()]);
    let static_peers = HashSet::from([endpoint.clone()]);
    let allowed = HashSet::from([endpoint]);
    let mut ingress = CandidateIngress::new(&mut verified, &static_peers);
    assert!(matches!(
        ingress.admit_live(
            peer("127.0.0.1", 6881),
            Some(&HashSet::new()),
            "0.0.0.0:7000".parse().unwrap()
        ),
        CandidateAdmission::Ignored
    ));
    assert!(matches!(
        ingress.admit_live(
            peer("127.0.0.1", 6881),
            Some(&allowed),
            "0.0.0.0:6881".parse().unwrap()
        ),
        CandidateAdmission::Ignored
    ));
    for high in [true, false] {
        let CandidateAdmission::Queued((_, actual_high, fixed)) = ingress.admit_live(
            peer("127.0.0.1", 6881),
            Some(&allowed),
            "0.0.0.0:7000".parse().unwrap(),
        ) else {
            panic!("eligible peer not admitted")
        };
        assert_eq!(actual_high, high);
        assert!(fixed);
    }
}

#[test]
fn shutdown_validation_keeps_its_distinct_error_order() {
    let mut verified = HashSet::new();
    let static_peers = HashSet::new();
    let mut ingress = CandidateIngress::new(&mut verified, &static_peers);
    let listener = "0.0.0.0:6881".parse().unwrap();
    assert!(matches!(
        ingress.admit_live(peer("", 0), Some(&HashSet::new()), listener),
        CandidateAdmission::Ignored
    ));
    let result = ingress.admit_draining(
        peer("", 0),
        |_| panic!("scope must not run before invalid endpoint rejection"),
        listener,
    );
    assert!(matches!(
        result,
        CandidateAdmission::Rejected {
            error: "invalid peer hostname: empty or contains NUL",
            ..
        }
    ));
    assert!(matches!(
        ingress.admit_draining(peer("peer.example", 6881), |_| false, listener),
        CandidateAdmission::Ignored
    ));
    assert!(matches!(
        ingress.admit_live(peer("peer.example", 6881), None, listener),
        CandidateAdmission::Queued(_)
    ));
    assert!(matches!(
        ingress.admit_live(peer("224.0.0.1", 6881), None, listener),
        CandidateAdmission::Rejected {
            error: "unusable peer endpoint",
            ..
        }
    ));
}

#[test]
fn v2_sources_keep_static_discovery_separate_from_pex_and_shutdown() {
    let endpoints = HashSet::from([("peer.example".into(), 6881)]);
    for (policy, fixed) in [
        (DiscoveryBatchPolicy::RuntimeDiscovery(&endpoints), true),
        (DiscoveryBatchPolicy::PeerExchange, false),
        (DiscoveryBatchPolicy::ShutdownDrain, false),
    ] {
        let queued = discovery_candidates([peer("peer.example", 6881)], policy);
        assert!(!queued[0].1);
        assert_eq!(queued[0].2, fixed);
    }
}

#[tokio::test]
async fn peer_merge_drop_releases_idle_sources() {
    let (a, ar) = tokio::sync::mpsc::channel(1);
    let (b, br) = tokio::sync::mpsc::channel(1);
    let merged = merge_discovered_peer_receivers([Some(ar), Some(br)]).unwrap();
    drop(merged);
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        tokio::join!(a.closed(), b.closed());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn batch_merge_keeps_existing_wait_for_upstream_close_policy() {
    let (a, ar) = tokio::sync::mpsc::channel(1);
    let (b, br) = tokio::sync::mpsc::channel(1);
    let merged = merge_peer_batch_receivers(ar, Some(br));
    drop(merged);
    tokio::task::yield_now().await;
    assert!(!a.is_closed() && !b.is_closed());
    a.send(vec![peer("peer.example", 6881)]).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), a.closed())
        .await
        .unwrap();
    assert!(!b.is_closed());
    b.send(Vec::new()).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), b.closed())
        .await
        .unwrap();
}

#[tokio::test]
async fn forwarding_waits_for_capacity_then_shutdown_drops_pending_batch() {
    let (source, input) = tokio::sync::mpsc::channel(1);
    let (output, mut receiver) = tokio::sync::mpsc::channel(1);
    output.send(vec![peer("first.example", 1)]).await.unwrap();
    source.send(vec![peer("pending.example", 2)]).await.unwrap();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let mut forward = Box::pin(forward_peer_batches(input, output, shutdown));
    assert!(futures_util::poll!(forward.as_mut()).is_pending());
    stop.send_replace(true);
    forward.await.unwrap();
    assert_eq!(receiver.recv().await.unwrap()[0].ip, "first.example");
    assert!(receiver.recv().await.is_none());
}
