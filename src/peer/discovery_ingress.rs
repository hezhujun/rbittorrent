//! Discovery handoff and candidate admission, separate from retry-pool ownership.
//!
//! Source policies stay explicit: cooperative v1 delivery waits, v2 rounds own
//! their cancellable waits, and PEX keeps its congestion policy in the session.
//! The merge helpers preserve existing forwarding tasks; they add no refresh owner.
use std::collections::HashSet;
use std::net::SocketAddr;

use crate::tracker::response::PeerInfo;

use super::delivery::{self, DeliveryOutcome};

type Endpoint = (String, u16);
pub(crate) type QueuedCandidate = (PeerInfo, bool, bool);

pub(crate) enum CandidateAdmission {
    Queued(QueuedCandidate),
    Ignored,
    Rejected { peer: PeerInfo, error: &'static str },
}

/// Borrow the runtime's evidence; rediscovery may consume supplier priority once
/// but must not reset the durable pool's failure history or static retry policy.
pub(crate) struct CandidateIngress<'a> {
    verified_suppliers: &'a mut HashSet<Endpoint>,
    static_endpoints: &'a HashSet<Endpoint>,
}

impl<'a> CandidateIngress<'a> {
    pub(crate) fn new(
        verified_suppliers: &'a mut HashSet<Endpoint>,
        static_endpoints: &'a HashSet<Endpoint>,
    ) -> Self {
        Self {
            verified_suppliers,
            static_endpoints,
        }
    }

    // During normal operation, out-of-scope/local entries were ignored before
    // validation. In particular, they must not consume verified-supplier evidence.
    pub(crate) fn admit_live(
        &mut self,
        peer: PeerInfo,
        allowed: Option<&HashSet<Endpoint>>,
        listener: SocketAddr,
    ) -> CandidateAdmission {
        if allowed.is_some_and(|scope| !scope.contains(&(peer.ip.clone(), peer.port)))
            || is_local_listener_peer(&peer, listener)
        {
            return CandidateAdmission::Ignored;
        }
        if let Some(error) = endpoint_error(&peer) {
            return CandidateAdmission::Rejected { peer, error };
        }
        self.queue(peer)
    }

    // Shutdown keeps the old validation-before-scope order. Evaluate the live
    // watch scope only after validation, rather than freezing an older generation.
    pub(crate) fn admit_draining(
        &mut self,
        peer: PeerInfo,
        allows_scope: impl FnOnce(&PeerInfo) -> bool,
        listener: SocketAddr,
    ) -> CandidateAdmission {
        if let Some(error) = endpoint_error(&peer) {
            return CandidateAdmission::Rejected { peer, error };
        }
        if !allows_scope(&peer) || is_local_listener_peer(&peer, listener) {
            return CandidateAdmission::Ignored;
        }
        self.queue(peer)
    }

    fn queue(&mut self, peer: PeerInfo) -> CandidateAdmission {
        let endpoint = (peer.ip.clone(), peer.port);
        CandidateAdmission::Queued((
            peer,
            self.verified_suppliers.remove(&endpoint),
            self.static_endpoints.contains(&endpoint),
        ))
    }
}

/// v2 source policy is intentionally distinct from v1 supplier-priority seeding.
pub(crate) enum DiscoveryBatchPolicy<'a> {
    RuntimeDiscovery(&'a HashSet<Endpoint>),
    PeerExchange,
    ShutdownDrain,
}

pub(crate) fn discovery_candidates(
    peers: impl IntoIterator<Item = PeerInfo>,
    policy: DiscoveryBatchPolicy<'_>,
) -> Vec<QueuedCandidate> {
    peers
        .into_iter()
        .map(|peer| {
            let fixed = match policy {
                DiscoveryBatchPolicy::RuntimeDiscovery(endpoints) => {
                    endpoints.contains(&(peer.ip.clone(), peer.port))
                }
                DiscoveryBatchPolicy::PeerExchange | DiscoveryBatchPolicy::ShutdownDrain => false,
            };
            // DurableCandidates remains the final endpoint validator for these batches.
            (peer, false, fixed)
        })
        .collect()
}

pub(crate) fn endpoint_error(peer: &PeerInfo) -> Option<&'static str> {
    if peer.ip.is_empty() || peer.ip.contains('\0') {
        Some("invalid peer hostname: empty or contains NUL")
    } else if !crate::magnet::is_usable_magnet_peer(peer) {
        Some("unusable peer endpoint")
    } else {
        None
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum PeerBatchSendStatus {
    Sent,
    Shutdown,
}

pub(crate) async fn send_peer_batch_until_shutdown(
    peer_batches: &tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    batch: Vec<PeerInfo>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
    receiver_closed_error: &'static str,
) -> Result<PeerBatchSendStatus, String> {
    match delivery::send_with_shutdown(peer_batches, batch, shutdown).await {
        DeliveryOutcome::Sent => Ok(PeerBatchSendStatus::Sent),
        DeliveryOutcome::Shutdown => Ok(PeerBatchSendStatus::Shutdown),
        DeliveryOutcome::Closed | DeliveryOutcome::Full => Err(receiver_closed_error.to_owned()),
    }
}

pub(crate) async fn forward_discovered_peers(
    mut discovered: tokio::sync::mpsc::Receiver<PeerInfo>,
    peer_batches: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            peer = discovered.recv() => match peer {
                Some(peer) => {
                    if send_peer_batch_until_shutdown(
                        &peer_batches,
                        vec![peer],
                        &mut shutdown,
                        "peer batch receiver was dropped",
                    )
                    .await?
                        == PeerBatchSendStatus::Shutdown
                    {
                        return Ok(());
                    }
                }
                None => return Ok(()),
            }
        }
    }
}

pub(crate) async fn forward_peer_batches(
    mut batches: tokio::sync::mpsc::Receiver<Vec<PeerInfo>>,
    peer_batches: tokio::sync::mpsc::Sender<Vec<PeerInfo>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            batch = batches.recv() => match batch {
                Some(batch) => {
                    if send_peer_batch_until_shutdown(
                        &peer_batches,
                        batch,
                        &mut shutdown,
                        "peer batch receiver was dropped",
                    )
                    .await?
                        == PeerBatchSendStatus::Shutdown
                    {
                        return Ok(());
                    }
                }
                None => return Ok(()),
            }
        }
    }
}

pub(crate) fn is_local_listener_peer(peer: &PeerInfo, listener: std::net::SocketAddr) -> bool {
    let Ok(peer_ip) = peer.ip.parse::<std::net::IpAddr>() else {
        return false;
    };
    is_local_listener_address(std::net::SocketAddr::new(peer_ip, peer.port), listener)
}

pub(crate) fn is_local_listener_address(
    peer: std::net::SocketAddr,
    listener: std::net::SocketAddr,
) -> bool {
    if peer.port() != listener.port() {
        return false;
    }
    if peer.ip() == listener.ip() {
        return true;
    }
    listener.ip().is_unspecified()
        && peer.ip().is_loopback()
        && matches!(
            (listener.ip(), peer.ip()),
            (std::net::IpAddr::V4(_), std::net::IpAddr::V4(_))
                | (std::net::IpAddr::V6(_), std::net::IpAddr::V6(_))
        )
}

pub(crate) fn retain_unique_usable_dht_peers(peers: &mut Vec<PeerInfo>) {
    let mut seen = HashSet::new();
    peers.retain(|peer| {
        crate::magnet::is_usable_magnet_peer(peer) && seen.insert((peer.ip.clone(), peer.port))
    });
}

pub(crate) fn merge_discovered_peer_receivers(
    receivers: impl IntoIterator<Item = Option<tokio::sync::mpsc::Receiver<PeerInfo>>>,
) -> Option<tokio::sync::mpsc::Receiver<PeerInfo>> {
    let mut receivers = receivers.into_iter().flatten().collect::<Vec<_>>();
    if receivers.is_empty() {
        return None;
    }
    if receivers.len() == 1 {
        return receivers.pop();
    }
    let (peers, merged) = tokio::sync::mpsc::channel(256);
    for mut receiver in receivers {
        let peers = peers.clone();
        tokio::spawn(async move {
            loop {
                let peer = tokio::select! {
                    biased;
                    _ = peers.closed() => return,
                    peer = receiver.recv() => peer,
                };
                let Some(peer) = peer else {
                    return;
                };
                if peers.send(peer).await.is_err() {
                    return;
                }
            }
        });
    }
    drop(peers);
    Some(merged)
}

pub(crate) fn merge_peer_batch_receivers(
    primary: tokio::sync::mpsc::Receiver<Vec<PeerInfo>>,
    secondary: Option<tokio::sync::mpsc::Receiver<Vec<PeerInfo>>>,
) -> tokio::sync::mpsc::Receiver<Vec<PeerInfo>> {
    let Some(mut secondary) = secondary else {
        return primary;
    };
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    let mut primary = primary;
    let primary_sender = sender.clone();
    tokio::spawn(async move {
        while let Some(batch) = primary.recv().await {
            if primary_sender.send(batch).await.is_err() {
                return;
            }
        }
    });
    tokio::spawn(async move {
        while let Some(batch) = secondary.recv().await {
            if sender.send(batch).await.is_err() {
                return;
            }
        }
    });
    receiver
}

#[cfg(test)]
mod tests;
