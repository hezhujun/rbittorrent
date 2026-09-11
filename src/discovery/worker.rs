use super::store::{DiscoveryStore, MAX_METADATA, MAX_RECORDS};
use crate::{
    dht::runtime::DhtRuntimeHandle,
    peer::{session::download_metadata_from_peer_with_limit, transport::OutboundPeerConnector},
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
}
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Four hash jobs with at most two simultaneous metadata connections each.
pub async fn collect(
    runtime: &DhtRuntimeHandle,
    connector: &OutboundPeerConnector,
    key: [u8; 20],
    mut peers: Vec<SocketAddr>,
) -> Result<Vec<u8>, String> {
    if !peers.is_empty()
        && let Ok(Ok(raw)) = tokio::time::timeout(
            Duration::from_secs(8),
            try_peers(connector, key, peers.clone()),
        )
        .await
    {
        return Ok(raw);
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
    try_peers(connector, key, peers).await
}

async fn try_peers(
    connector: &OutboundPeerConnector,
    key: [u8; 20],
    mut peers: Vec<SocketAddr>,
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
    let mut attempts = stream::iter(candidates)
        .map(|peer| async move {
            download_metadata_from_peer_with_limit(
                connector,
                &peer,
                key,
                rand::random(),
                64 * 1024,
                Duration::from_secs(3),
                Duration::from_secs(3),
                Duration::from_secs(3),
                MAX_METADATA,
            )
            .await
            .map_err(|e| e.to_string())
        })
        .buffer_unordered(2);
    while let Some(result) = attempts.next().await {
        if result.is_ok() {
            return result;
        }
    }
    Err("metadata unavailable".into())
}

pub async fn run(
    store: DiscoveryStore,
    runtime: DhtRuntimeHandle,
    connector: OutboundPeerConnector,
    control: DiscoveryControl,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut events = runtime.subscribe_observations();
    let mut jobs: tokio::task::JoinSet<(String, Result<Vec<u8>, String>)> =
        tokio::task::JoinSet::new();
    let mut peers: HashMap<String, (u64, Vec<SocketAddr>)> = HashMap::new();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut enabled = store.enabled().await.unwrap_or(false);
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
                        if control.private_hashes.read().await.contains(&id) {if let Err(error)=store.exclude(id).await{*control.error.write().await=Some(error);}continue;}
                        let saved=match result {Ok(raw)=>store.save_metadata(id.clone(),raw).await,Err(_)=>store.failed(id.clone(),now()).await};
                        if let Err(error)=saved { *control.error.write().await=Some(error);let _=store.failed(id,now()).await; }
                    }
                    Err(error)=>{*control.error.write().await=Some(error.to_string());}
                }
            },
            _=tick.tick()=>{
                if runtime.is_closed() {*control.error.write().await=Some("DHT runtime closed unexpectedly".into());break;}
                match store.enabled().await {Ok(value)=>enabled=value,Err(error)=>{enabled=false;*control.error.write().await=Some(error);}}
                if !enabled {
                    jobs.abort_all();while jobs.join_next().await.is_some(){} control.active.store(0,Ordering::Relaxed);
                    if let Err(error)=store.reset_fetching().await{*control.error.write().await=Some(error);} peers.clear(); continue;
                }
                peers.retain(|_,(seen,_)|now().saturating_sub(*seen)<600);
                while jobs.len()<4 {
                    let id=match store.claim(now()).await {Ok(Some(id))=>id,Ok(None)=>break,Err(error)=>{*control.error.write().await=Some(error);break;}};
                    if control.private_hashes.read().await.contains(&id) {if let Err(error)=store.exclude(id).await{*control.error.write().await=Some(error);}continue;}
                    let Ok(key)=hex::decode(&id).ok().and_then(|b|b.try_into().ok()).ok_or(()) else {let _=store.exclude(id).await;continue;};
                    let candidates=peers.get(&id).map(|(_,peers)|peers.clone()).unwrap_or_default();
                    let runtime=runtime.clone();let connector=connector.clone();
                    jobs.spawn(async move {let result=tokio::time::timeout(Duration::from_secs(30),collect(&runtime,&connector,key,candidates)).await.unwrap_or_else(|_|Err("metadata job timed out".into()));(id,result)});
                }
                control.active.store(jobs.len() as u64,Ordering::Relaxed);
            },
            event=events.recv()=>match event {
                Ok(event) if enabled=>{
                    let id=hex::encode(event.key);
                    match store.observe(event.clone()).await {
                        Ok(true)=>{
                            if control.private_hashes.read().await.contains(&id) {let _=store.exclude(id).await;continue;}
                            if let Some(peer)=event.peer && peers.len()<(MAX_RECORDS as usize) {
                                let entry=peers.entry(id).or_insert_with(||(event.seen_at,Vec::new()));entry.0=event.seen_at;
                                if entry.1.len()<8&&!entry.1.contains(&peer){entry.1.push(peer);}
                            }
                        }
                        Ok(false)=>{control.dropped.fetch_add(1,Ordering::Relaxed);}
                        Err(error)=>{*control.error.write().await=Some(error);}
                    }
                }
                Err(broadcast::error::RecvError::Lagged(count))=>{control.dropped.fetch_add(count,Ordering::Relaxed);}
                Err(broadcast::error::RecvError::Closed)=>{*control.error.write().await=Some("DHT runtime closed".into());break;}
                _=>{}
            }
        }
    }
    jobs.abort_all();
    while jobs.join_next().await.is_some() {}
    control.active.store(0, Ordering::Relaxed);
    if let Err(error) = store.reset_fetching().await {
        *control.error.write().await = Some(error);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer::{extension::ExtendedHandshake, handshake::Handshake, message::PeerMessage};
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
