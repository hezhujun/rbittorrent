use super::store::DiscoveryStore;
#[cfg(test)]
use super::store::MAX_METADATA;

const MAX_CACHED_PEER_HASHES: usize = 10_000;
use crate::{
    dht::runtime::DhtRuntimeHandle, peer::transport::OutboundPeerConnector,
    tracker::response::PeerInfo,
};
use futures_util::{StreamExt, stream};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{RwLock, broadcast, watch};

#[derive(Clone, Default)]
pub struct DiscoveryControl {
    pub dropped: Arc<AtomicU64>,
    pub active: Arc<AtomicU64>,
    pub error: Arc<RwLock<Option<String>>>,
    pub private_hashes: Arc<RwLock<HashSet<String>>>,
    pub public_hashes: Arc<RwLock<HashMap<String, u64>>>,
    pub public_trackers: Arc<RwLock<Vec<String>>>,
}
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

async fn public_tracker_total(control: &DiscoveryControl, key: [u8; 20]) -> Option<u64> {
    let id = hex::encode(key);
    if control.private_hashes.read().await.contains(&id) {
        return None;
    }
    control.public_hashes.read().await.get(&id).copied()
}

async fn forward_lsd(
    service: crate::lsd::SharedLsdService,
    sender: tokio::sync::mpsc::Sender<crate::dht::observation::DhtObservation>,
    dropped: Arc<AtomicU64>,
) {
    let mut events = service.subscribe();
    loop {
        let received = match events.recv().await {
            Ok(event) => Some(event),
            Err(broadcast::error::RecvError::Lagged(count)) => {
                dropped.fetch_add(count, Ordering::Relaxed);
                None
            }
            Err(broadcast::error::RecvError::Closed) => break,
        };
        if let Some(peer) = received {
            for key in peer.info_hashes {
                if sender
                    .send(crate::dht::observation::DhtObservation {
                        key,
                        peer: Some(peer.address),
                        seen_at: now(),
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    }
}

/// Four hash jobs with at most two simultaneous metadata connections each.
pub async fn collect(
    runtime: &DhtRuntimeHandle,
    connector: &OutboundPeerConnector,
    key: [u8; 20],
    peers: Vec<SocketAddr>,
) -> Result<Vec<u8>, String> {
    collect_with_options(
        runtime,
        connector,
        key,
        peers,
        &super::options::CollectorOptions {
            dht_sniff: true,
            metadata_fetch: true,
            ..Default::default()
        },
    )
    .await
}

async fn collect_with_options(
    runtime: &DhtRuntimeHandle,
    connector: &OutboundPeerConnector,
    key: [u8; 20],
    mut peers: Vec<SocketAddr>,
    options: &super::options::CollectorOptions,
) -> Result<Vec<u8>, String> {
    if !peers.is_empty()
        && let Ok(Ok(raw)) = tokio::time::timeout(
            Duration::from_secs(8),
            try_peers(
                connector,
                key,
                peers.clone(),
                options.pex,
                options.max_metadata_bytes,
            ),
        )
        .await
    {
        return Ok(raw);
    }
    if !options.dht_sniff {
        return Err("metadata unavailable from enabled sources".into());
    }
    let lookup = tokio::time::timeout(Duration::from_secs(12), async {
        let (v4, v6) = tokio::join!(runtime.discover(key), runtime.discover6(key));
        for result in [v4, v6].into_iter().flatten() {
            peers.extend(result.peers.into_iter().map(SocketAddr::V4));
            peers.extend(result.peers6.into_iter().map(SocketAddr::V6));
        }
    })
    .await;
    if lookup.is_err() && peers.is_empty() {
        return Err("DHT lookup timed out".into());
    }
    try_peers(
        connector,
        key,
        peers,
        options.pex,
        options.max_metadata_bytes,
    )
    .await
}

async fn try_peers(
    connector: &OutboundPeerConnector,
    key: [u8; 20],
    mut peers: Vec<SocketAddr>,
    allow_pex: bool,
    metadata_limit: usize,
) -> Result<Vec<u8>, String> {
    peers.sort();
    peers.dedup();
    let candidates: Vec<_> = peers
        .into_iter()
        .map(|peer| PeerInfo {
            peer_id: None,
            ip: peer.ip().to_string(),
            port: peer.port(),
        })
        .filter(crate::magnet::is_usable_magnet_peer)
        .take(32)
        .collect();
    try_peer_candidates(connector, key, candidates, allow_pex, metadata_limit).await
}

async fn try_peer_candidates(
    connector: &OutboundPeerConnector,
    key: [u8; 20],
    mut candidates: Vec<PeerInfo>,
    allow_pex: bool,
    metadata_limit: usize,
) -> Result<Vec<u8>, String> {
    let (pex_tx, mut pex_rx) = tokio::sync::mpsc::channel(32);
    let mut seen = HashSet::new();
    for _ in 0..2 {
        candidates.retain(|peer| {
            crate::magnet::is_usable_magnet_peer(peer)
                && seen.len() < 32
                && seen.insert((peer.ip.clone(), peer.port))
        });
        let pex_tx = &pex_tx;
        let mut attempts = stream::iter(std::mem::take(&mut candidates))
            .map(|peer| async move {
                crate::peer::session::download_discovery_metadata_with_pex(
                    connector,
                    &peer,
                    key,
                    rand::random(),
                    64 * 1024,
                    Duration::from_secs(3),
                    Duration::from_secs(3),
                    Duration::from_secs(3),
                    metadata_limit,
                    allow_pex.then(|| pex_tx.clone()),
                )
                .await
                .map_err(|e| e.to_string())
            })
            .buffer_unordered(2);
        while let Some(result) = attempts.next().await {
            if let Ok(raw) = result
                && super::validate_metadata_with_limit(&hex::encode(key), &raw, metadata_limit)
                    .is_ok()
            {
                return Ok(raw);
            }
        }
        while let Ok(peers) = pex_rx.try_recv() {
            candidates.extend(peers);
        }
        if candidates.is_empty() {
            break;
        }
    }
    Err("metadata unavailable".into())
}

pub async fn run(
    store: DiscoveryStore,
    runtime: DhtRuntimeHandle,
    connector: OutboundPeerConnector,
    control: DiscoveryControl,
    shutdown: watch::Receiver<bool>,
) {
    run_with_options(
        store,
        runtime,
        connector,
        control,
        shutdown,
        super::options::CollectorOptions {
            dht_sniff: true,
            metadata_fetch: true,
            ..Default::default()
        },
    )
    .await;
}

pub async fn run_with_options(
    store: DiscoveryStore,
    runtime: DhtRuntimeHandle,
    connector: OutboundPeerConnector,
    control: DiscoveryControl,
    shutdown: watch::Receiver<bool>,
    options: super::options::CollectorOptions,
) {
    let lsd = if options.lsd {
        crate::lsd::SharedLsdService::bind_shared("0.0.0.0:0".parse().unwrap())
            .await
            .ok()
    } else {
        None
    };
    run_with_shared_lsd(store, runtime, connector, control, shutdown, options, lsd).await;
}

pub async fn run_with_shared_lsd(
    store: DiscoveryStore,
    runtime: DhtRuntimeHandle,
    connector: OutboundPeerConnector,
    control: DiscoveryControl,
    mut shutdown: watch::Receiver<bool>,
    options: super::options::CollectorOptions,
    lsd: Option<crate::lsd::SharedLsdService>,
) {
    let mut events = runtime.subscribe_observations();
    let (local_tx, mut local_events) = tokio::sync::mpsc::channel(128);
    let mut listeners = tokio::task::JoinSet::new();
    if let Some(service) = lsd {
        listeners.spawn(forward_lsd(service, local_tx, control.dropped.clone()));
    }
    let mut jobs: tokio::task::JoinSet<(String, Result<Vec<u8>, String>)> =
        tokio::task::JoinSet::new();
    let mut peers: HashMap<String, (u64, Vec<SocketAddr>)> = HashMap::new();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut enabled = store.enabled().await.unwrap_or(false);
    let mut storage_failed = false;
    let mut next_prune = 0;
    let mut job_abort = HashMap::<String, tokio::task::AbortHandle>::new();
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            changed=shutdown.changed()=>{if changed.is_err()||*shutdown.borrow(){break;}},
            Some(result)=jobs.join_next(),if !jobs.is_empty()=>{
                control.active.store(jobs.len() as u64,Ordering::Relaxed);
                match result {
                    Ok((id,result))=> {
                        job_abort.remove(&id);
                        if control.private_hashes.read().await.contains(&id) {if let Err(error)=store.exclude(id).await{*control.error.write().await=Some(error);}continue;}
                        let saved=match result {Ok(raw)=>store.save_metadata(id.clone(),raw).await,Err(_)=>store.failed(id.clone(),now()).await};
                        if let Err(error)=saved { *control.error.write().await=Some(format!("Metadata storage paused: {error}"));storage_failed=true;let _=store.reset_fetching().await; }
                    }
                    Err(error) if error.is_cancelled()=>{},
                    Err(error)=>{job_abort.retain(|_,handle|handle.id()!=error.id());*control.error.write().await=Some(error.to_string());}
                }
            },
            _=tick.tick()=>{
                if runtime.is_closed() {*control.error.write().await=Some("DHT runtime closed unexpectedly".into());break;}
                match store.enabled().await {Ok(value)=>enabled=value,Err(error)=>{enabled=false;*control.error.write().await=Some(error);}}
                if !enabled {
                    jobs.abort_all();while jobs.join_next().await.is_some(){} job_abort.clear(); control.active.store(0,Ordering::Relaxed);
                    if let Err(error)=store.reset_fetching().await{*control.error.write().await=Some(error);} peers.clear(); continue;
                }
                peers.retain(|_,(seen,_)|now().saturating_sub(*seen)<600);
                if now()>=next_prune {
                    match store.prune_failed(now()).await {
                        Ok(ids)=>{
                            next_prune=now()+if ids.len()==super::store::PRUNE_BATCH_SIZE {1} else {60};
                            if !ids.is_empty() {tracing::info!(deleted=ids.len(), "pruned expired unresolved discovery records");}
                            for id in ids {if let Some(job)=job_abort.remove(&id){job.abort();} peers.remove(&id);}
                        }
                        Err(error)=>{next_prune=now()+5;*control.error.write().await=Some(error);}
                    }
                }
                while options.metadata_fetch && !storage_failed && jobs.len()<4 {
                    let id=match store.claim(now()).await {Ok(Some(id))=>id,Ok(None)=>break,Err(error)=>{*control.error.write().await=Some(error);break;}};
                    if control.private_hashes.read().await.contains(&id) {if let Err(error)=store.exclude(id).await{*control.error.write().await=Some(error);}continue;}
                    let Ok(key)=hex::decode(&id).ok().and_then(|b|b.try_into().ok()).ok_or(()) else {let _=store.exclude(id).await;continue;};
                    let candidates=peers.get(&id).map(|(_,peers)|peers.clone()).unwrap_or_default();
                    let runtime=runtime.clone();let connector=connector.clone();let options=options.clone();
                    let control=control.clone();
                    let job_id=id.clone();
                    let abort=jobs.spawn(async move {let result=tokio::time::timeout(Duration::from_secs(30),async {
                        let tracker_eligible=options.public_tracker && public_tracker_total(&control,key).await.is_some();
                        let source_budget=if tracker_eligible {18} else {30};
                        let result=tokio::time::timeout(Duration::from_secs(source_budget),collect_with_options(&runtime,&connector,key,candidates,&options)).await.unwrap_or_else(|_|Err("discovery budget exhausted".into()));
                        if result.is_ok() || !options.public_tracker { return result; }
                        let total=public_tracker_total(&control,key).await;
                        if let Some(total)=total {
                            if control.private_hashes.read().await.contains(&hex::encode(key)) { return Err("private torrent excluded".into()); }
                            let trackers=control.public_trackers.read().await.clone();
                            let peers=super::tracker::discover(key,total,trackers).await;
                            return try_peer_candidates(&connector,key,peers,options.pex,options.max_metadata_bytes).await;
                        }
                        result
                    }).await.unwrap_or_else(|_|Err("metadata job timed out".into()));(id,result)});
                    job_abort.insert(job_id,abort);
                }
                control.active.store(jobs.len() as u64,Ordering::Relaxed);
            },
            event=async {
                tokio::select! {
                    event=events.recv(), if options.dht_sniff => event.map(|event| (event, false)),
                    event=local_events.recv(), if options.lsd => event.map(|event| (event, true)).ok_or(broadcast::error::RecvError::Closed),
                    else => std::future::pending().await,
                }
            }=>match event {
                Ok((event, local)) if enabled=>{
                    let id=hex::encode(event.key);
                    if control.private_hashes.read().await.contains(&id) {continue;}
                    match store.observe_source(event.clone(), local).await {
                        Ok(true)=>{
                            if control.private_hashes.read().await.contains(&id) {let _=store.exclude(id).await;continue;}
                            if let Some(peer)=event.peer && (peers.contains_key(&id) || peers.len()<MAX_CACHED_PEER_HASHES) {
                                let entry=peers.entry(id).or_insert_with(||(event.seen_at,Vec::new()));entry.0=event.seen_at;
                                if entry.1.len()<8&&!entry.1.contains(&peer){entry.1.push(peer);}
                            }
                        }
                        Ok(false)=>{control.dropped.fetch_add(1,Ordering::Relaxed);}
                        Err(error)=>{*control.error.write().await=Some(error);}
                    }
                }
                Err(broadcast::error::RecvError::Lagged(count))=>{control.dropped.fetch_add(count,Ordering::Relaxed);}
                Err(broadcast::error::RecvError::Closed)=>{control.error.write().await.get_or_insert_with(||"Discovery source closed".into());break;}
                _=>{}
            }
        }
    }
    jobs.abort_all();
    while jobs.join_next().await.is_some() {}
    listeners.abort_all();
    while listeners.join_next().await.is_some() {}
    control.active.store(0, Ordering::Relaxed);
    if let Err(error) = store.reset_fetching().await {
        *control.error.write().await = Some(error);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer::session::download_metadata_from_peer_with_limit;
    use crate::peer::{extension::ExtendedHandshake, handshake::Handshake, message::PeerMessage};
    #[tokio::test]
    async fn worker_prunes_expired_records_without_enabling_metadata_fetch() {
        let root = tempfile::tempdir().unwrap();
        let store = DiscoveryStore::open(root.path()).await.unwrap();
        store
            .observe(crate::dht::observation::DhtObservation {
                key: [1; 20],
                peer: None,
                seen_at: now() - 172800,
            })
            .await
            .unwrap();
        store.set_enabled(true).await.unwrap();
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (runtime, task) =
            crate::dht::runtime::spawn_dht_runtime(socket, [2; 20], vec![], Duration::from_secs(1));
        let (stop, cancel) = watch::channel(false);
        let control = DiscoveryControl::default();
        let worker = tokio::spawn(run_with_shared_lsd(
            store.clone(),
            runtime.clone(),
            OutboundPeerConnector::tcp_only(),
            control.clone(),
            cancel,
            Default::default(),
            None,
        ));
        tokio::time::timeout(Duration::from_secs(3), async {
            while store
                .detail(hex::encode([1; 20]), 0)
                .await
                .unwrap()
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(control.active.load(Ordering::Relaxed), 0);
        assert!(control.error.read().await.is_none());
        stop.send_replace(true);
        worker.await.unwrap();
        runtime.shutdown().await;
        task.await.unwrap();
    }

    #[tokio::test]
    async fn tracker_fallback_requires_positive_public_metadata_evidence() {
        let control = DiscoveryControl::default();
        let key = [4; 20];
        assert_eq!(public_tracker_total(&control, key).await, None);
        control
            .public_hashes
            .write()
            .await
            .insert(hex::encode(key), 1);
        assert_eq!(public_tracker_total(&control, key).await, Some(1));
        control
            .private_hashes
            .write()
            .await
            .insert(hex::encode(key));
        assert_eq!(public_tracker_total(&control, key).await, None);
    }
    #[tokio::test]
    async fn local_announcements_forward_each_hash_with_announced_peer_port() {
        use crate::lsd::{LsdAnnounce, LsdMulticastGroup, LsdSocket4};
        let socket = LsdSocket4::bind_for_test(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:9".parse().unwrap(),
        )
        .await
        .unwrap();
        let address = socket.local_addr().unwrap();
        let (sender, mut receiver) = tokio::sync::mpsc::channel(2);
        let service = crate::lsd::SharedLsdService::from_test_socket(socket);
        let listener = tokio::spawn(forward_lsd(service, sender, Arc::default()));
        tokio::task::yield_now().await;
        let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let packet = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 51413,
            info_hashes: vec![[1; 20], [2; 20]],
            cookie: None,
        }
        .encode()
        .unwrap();
        udp.send_to(&packet, address).await.unwrap();
        for key in [[1; 20], [2; 20]] {
            let event = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(event.key, key);
            assert_eq!(event.peer, Some("127.0.0.1:51413".parse().unwrap()));
        }
        listener.abort();
        let _ = listener.await;
    }
    #[tokio::test]
    async fn pex_from_peer_without_metadata_supplies_same_hash_candidate() {
        use crate::peer::{
            metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID},
            pex::{PexContact, PexMessage, UT_PEX_EXTENSION_ID},
        };
        use sha1::{Digest, Sha1};
        let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = first.local_addr().unwrap();
        let SocketAddr::V4(candidate) = second.local_addr().unwrap() else {
            unreachable!()
        };
        let raw = super::super::tests::fixture(false);
        let key: [u8; 20] = Sha1::digest(&raw).into();
        let expected = raw.clone();
        let first_peer = tokio::spawn(async move {
            let (mut socket, _) = first.accept().await.unwrap();
            let mut handshake = Handshake::read_from(&mut socket).await.unwrap();
            assert_eq!(handshake.info_hash, key);
            handshake.peer_id = [5; 20];
            handshake.write_to(&mut socket).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut socket, 1024).await.unwrap(),
                PeerMessage::HaveNone
            );
            assert!(matches!(
                PeerMessage::read_from(&mut socket, 1024).await.unwrap(),
                PeerMessage::Extended {
                    extension_id: 0,
                    ..
                }
            ));
            ExtendedHandshake {
                extensions: std::collections::BTreeMap::from([(b"ut_pex".to_vec(), 7)]),
                metadata_size: None,
            }
            .encode_message()
            .unwrap()
            .write_to(&mut socket)
            .await
            .unwrap();
            PexMessage {
                added: vec![PexContact {
                    address: candidate,
                    flags: 0,
                }],
                dropped: vec![],
                added6: vec![],
                dropped6: vec![],
            }
            .encode(UT_PEX_EXTENSION_ID, true)
            .unwrap()
            .write_to(&mut socket)
            .await
            .unwrap();
        });
        let second_peer = tokio::spawn(async move {
            let (mut socket, _) = second.accept().await.unwrap();
            let mut handshake = Handshake::read_from(&mut socket).await.unwrap();
            assert_eq!(handshake.info_hash, key);
            handshake.peer_id = [6; 20];
            handshake.write_to(&mut socket).await.unwrap();
            assert_eq!(
                PeerMessage::read_from(&mut socket, 1024).await.unwrap(),
                PeerMessage::HaveNone
            );
            assert!(matches!(
                PeerMessage::read_from(&mut socket, 1024).await.unwrap(),
                PeerMessage::Extended {
                    extension_id: 0,
                    ..
                }
            ));
            ExtendedHandshake {
                extensions: std::collections::BTreeMap::from([(b"ut_metadata".to_vec(), 5)]),
                metadata_size: Some(raw.len() as u64),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut socket)
            .await
            .unwrap();
            assert!(matches!(
                PeerMessage::read_from(&mut socket, 1024).await.unwrap(),
                PeerMessage::Extended {
                    extension_id: 5,
                    ..
                }
            ));
            MetadataMessage::Data {
                piece: 0,
                total_size: raw.len() as u64,
                block: raw,
            }
            .encode(UT_METADATA_EXTENSION_ID)
            .write_to(&mut socket)
            .await
            .unwrap();
        });
        let received = tokio::time::timeout(
            Duration::from_secs(5),
            try_peers(
                &OutboundPeerConnector::tcp_only(),
                key,
                vec![address],
                true,
                MAX_METADATA,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(received, expected);
        first_peer.await.unwrap();
        second_peer.await.unwrap();
    }
    #[tokio::test]
    async fn v2_and_hybrid_metadata_are_collected_over_real_peer_wire() {
        use crate::peer::metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID};
        use sha2::{Digest, Sha256};
        for hybrid in [false, true] {
            let raw = super::super::tests::v2_fixture(hybrid, false);
            let key: [u8; 20] = Sha256::digest(&raw)[..20].try_into().unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let expected = raw.clone();
            let peer = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut handshake = Handshake::read_from(&mut socket).await.unwrap();
                assert_eq!(handshake.info_hash, key);
                handshake.peer_id = [8; 20];
                handshake.write_to(&mut socket).await.unwrap();
                PeerMessage::read_from(&mut socket, 1024).await.unwrap();
                ExtendedHandshake {
                    extensions: std::collections::BTreeMap::from([(b"ut_metadata".to_vec(), 5)]),
                    metadata_size: Some(raw.len() as u64),
                }
                .encode_message()
                .unwrap()
                .write_to(&mut socket)
                .await
                .unwrap();
                PeerMessage::read_from(&mut socket, 1024).await.unwrap();
                MetadataMessage::Data {
                    piece: 0,
                    total_size: raw.len() as u64,
                    block: raw,
                }
                .encode(UT_METADATA_EXTENSION_ID)
                .write_to(&mut socket)
                .await
                .unwrap();
            });
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                try_peers(
                    &OutboundPeerConnector::tcp_only(),
                    key,
                    vec![address],
                    false,
                    MAX_METADATA,
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(result, expected);
            peer.await.unwrap();
        }
    }

    #[tokio::test]
    async fn oversized_metadata_is_rejected_before_any_metadata_request() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut handshake = Handshake::read_from(&mut socket).await.unwrap();
            handshake.peer_id = [7; 20];
            handshake.enable_extension_protocol();
            handshake.write_to(&mut socket).await.unwrap();
            PeerMessage::read_from(&mut socket, 1024).await.unwrap();
            ExtendedHandshake {
                extensions: std::collections::BTreeMap::from([(b"ut_metadata".to_vec(), 5)]),
                metadata_size: Some(MAX_METADATA as u64 + 1),
            }
            .encode_message()
            .unwrap()
            .write_to(&mut socket)
            .await
            .unwrap();
            while let Ok(message) = PeerMessage::read_from(&mut socket, 1024).await {
                assert!(
                    !matches!(
                        message,
                        PeerMessage::Extended {
                            extension_id: 5,
                            ..
                        }
                    ),
                    "oversized metadata must not be requested"
                );
            }
        });
        let endpoint = PeerInfo {
            peer_id: None,
            ip: address.ip().to_string(),
            port: address.port(),
        };
        let result = download_metadata_from_peer_with_limit(
            &OutboundPeerConnector::tcp_only(),
            &endpoint,
            [1; 20],
            [2; 20],
            64 * 1024,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            MAX_METADATA,
        )
        .await;
        assert!(result.unwrap_err().to_string().contains("size limit"));
        peer.await.unwrap();
    }
}
