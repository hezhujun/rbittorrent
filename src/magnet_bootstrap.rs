use std::error::Error;
use std::time::Duration;

use crate::dht::lookup::GetPeersResult;
use crate::dht::runtime::DhtRuntimeHandle;
use crate::file_manager::{CachedPeer, PeerSource, RuntimeDataManager};
use crate::magnet::{MagnetLink, MagnetTrackerAnnounce};
use crate::metainfo::Metainfo;
use crate::peer::session::{
    download_hybrid_metadata_from_candidates, download_metadata_from_candidates,
};
use crate::tracker::response::{PeerInfo, TrackerResponse};
use crate::tracker::tracker_manager::{TrackerHttpClient, TrackerManager};

#[derive(Debug)]
pub struct MagnetBootstrapResult {
    pub metainfo: Metainfo,
    /// 已通过 magnet info hash 校验的原始 bencode `info` 字典。
    ///
    /// 不能用解析后的 `MetainfoContent` 重新编码来替代这些字节，否则历史
    /// torrent 的非规范 key 顺序可能导致不同的 SHA-1。
    pub raw_info: Vec<u8>,
    pub peer_candidates: Vec<PeerInfo>,
    pub tracker_announce: Option<MagnetTrackerAnnounce>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MagnetDhtDiscovery {
    pub peer_candidates: Vec<PeerInfo>,
    pub lookup: GetPeersResult,
}

fn is_usable_metadata_peer(peer: &PeerInfo) -> bool {
    if peer.port == 0 {
        return false;
    }
    match peer.ip.parse::<std::net::IpAddr>() {
        Ok(std::net::IpAddr::V4(ip)) => {
            !ip.is_unspecified() && !ip.is_broadcast() && !ip.is_multicast()
        }
        Ok(std::net::IpAddr::V6(ip)) => !ip.is_unspecified() && !ip.is_multicast(),
        Err(_) => true,
    }
}

impl MagnetDhtDiscovery {
    pub fn from_lookup(lookup: GetPeersResult) -> Self {
        let peer_candidates = lookup
            .peers
            .iter()
            .map(|peer| PeerInfo {
                peer_id: None,
                ip: peer.ip().to_string(),
                port: peer.port(),
            })
            .chain(lookup.peers6.iter().map(|peer| PeerInfo {
                peer_id: None,
                ip: peer.ip().to_string(),
                port: peer.port(),
            }))
            .collect();
        Self {
            peer_candidates,
            lookup,
        }
    }
}

pub async fn discover_magnet_peers_from_dht(
    magnet: &MagnetLink,
    runtime: &DhtRuntimeHandle,
) -> Result<MagnetDhtDiscovery, String> {
    let (lookup4, lookup6) = tokio::join!(
        runtime.discover(magnet.info_hash),
        runtime.discover6(magnet.info_hash)
    );
    let lookup =
        crate::dht::lookup::merge_get_peers_results(magnet.info_hash, [lookup4?, lookup6?]);
    Ok(MagnetDhtDiscovery::from_lookup(lookup))
}

#[allow(clippy::too_many_arguments)]
pub async fn bootstrap_magnet<C: TrackerHttpClient>(
    magnet: &MagnetLink,
    tracker_manager: &TrackerManager<C>,
    file_manager: &RuntimeDataManager,
    local_peer_id: [u8; 20],
    listener_port: u16,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<MagnetBootstrapResult, Box<dyn Error>> {
    bootstrap_magnet_with_dht(
        magnet,
        tracker_manager,
        file_manager,
        None,
        None,
        local_peer_id,
        listener_port,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn bootstrap_magnet_with_dht<C: TrackerHttpClient>(
    magnet: &MagnetLink,
    tracker_manager: &TrackerManager<C>,
    file_manager: &RuntimeDataManager,
    dht_discovery: Option<&MagnetDhtDiscovery>,
    hybrid_v2_wire_info_hash: Option<[u8; 20]>,
    local_peer_id: [u8; 20],
    listener_port: u16,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<MagnetBootstrapResult, Box<dyn Error>> {
    let mut cached_peers = file_manager.load_peers(magnet.info_hash).await?;
    let explicit_endpoints: std::collections::HashSet<_> = magnet
        .peers
        .iter()
        .map(|peer| (peer.host.as_str(), peer.port))
        .collect();
    for cached in &mut cached_peers {
        if explicit_endpoints.contains(&(cached.peer.ip.as_str(), cached.peer.port)) {
            cached.peer.peer_id = None;
        }
    }
    let cached_candidates: Vec<PeerInfo> = cached_peers
        .iter()
        .map(|cached| cached.peer.clone())
        .collect();
    let mut tracker_announce = if magnet.trackers.is_empty() {
        None
    } else {
        match magnet
            .announce_trackers(tracker_manager, local_peer_id, listener_port)
            .await
        {
            Ok(announce) => Some(announce),
            Err(error) if !magnet.peers.is_empty() || !cached_candidates.is_empty() => {
                tracing::warn!(%error, "magnet tracker announce failed; trying cached or explicit peers");
                None
            }
            Err(error) => return Err(error),
        }
    };
    let tracker_peers = match tracker_announce.as_ref().map(|announce| &announce.response) {
        Some(TrackerResponse::Success(success)) => success.peers.clone(),
        _ => Vec::new(),
    };
    let mut peer_candidates = cached_candidates;
    peer_candidates.extend(magnet.peer_candidates(&tracker_peers));
    if let Some(discovery) = dht_discovery {
        peer_candidates.extend(discovery.peer_candidates.iter().cloned());
    }
    let candidate_count_before_filter = peer_candidates.len();
    peer_candidates.retain(is_usable_metadata_peer);
    let rejected_candidate_count = candidate_count_before_filter - peer_candidates.len();
    if rejected_candidate_count > 0 {
        tracing::debug!(
            rejected_candidate_count,
            "ignored non-connectable magnet metadata peer endpoints"
        );
    }
    let mut seen = std::collections::HashSet::new();
    peer_candidates.retain(|peer| seen.insert((peer.ip.clone(), peer.port)));
    if let Some(TrackerResponse::Success(success)) = tracker_announce
        .as_mut()
        .map(|announce| &mut announce.response)
    {
        success.peers = peer_candidates.clone();
    }
    cached_peers.extend(
        tracker_peers
            .iter()
            .filter(|peer| peer.ip.parse::<std::net::IpAddr>().is_ok())
            .cloned()
            .map(|peer| CachedPeer {
                peer,
                source: PeerSource::Tracker,
                last_successful_at: None,
            }),
    );
    if let Some(discovery) = dht_discovery {
        cached_peers.extend(
            discovery
                .peer_candidates
                .iter()
                .cloned()
                .map(|peer| CachedPeer {
                    peer,
                    source: PeerSource::Dht,
                    last_successful_at: None,
                }),
        );
    }
    cached_peers.extend(
        magnet
            .peers
            .iter()
            .filter(|peer| peer.host.parse::<std::net::IpAddr>().is_ok())
            .map(|peer| CachedPeer {
                peer: PeerInfo {
                    peer_id: None,
                    ip: peer.host.clone(),
                    port: peer.port,
                },
                source: PeerSource::Explicit,
                last_successful_at: None,
            }),
    );
    cached_peers.retain(|cached| is_usable_metadata_peer(&cached.peer));
    if !cached_peers.is_empty() {
        file_manager
            .save_peers(magnet.info_hash, &cached_peers)
            .await?;
    }
    let cached_metadata = file_manager
        .load_metadata(magnet.info_hash)
        .await
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    let raw_info = match cached_metadata {
        Some(raw_info) => {
            tracing::info!(
                info_hash = %hex::encode(magnet.info_hash),
                "using cached magnet metadata"
            );
            raw_info
        }
        None => {
            let raw_info = match hybrid_v2_wire_info_hash {
                Some(v2_wire_info_hash) => {
                    download_hybrid_metadata_from_candidates(
                        &peer_candidates,
                        magnet.info_hash,
                        v2_wire_info_hash,
                        local_peer_id,
                        max_message_length,
                        connection_timeout,
                        handshake_timeout,
                        message_timeout,
                    )
                    .await?
                }
                None => {
                    download_metadata_from_candidates(
                        &peer_candidates,
                        magnet.info_hash,
                        local_peer_id,
                        max_message_length,
                        connection_timeout,
                        handshake_timeout,
                        message_timeout,
                    )
                    .await?
                }
            };
            file_manager
                .save_metadata(magnet.info_hash, &raw_info)
                .await?;
            raw_info
        }
    };
    let metainfo = magnet.metainfo_from_metadata(&raw_info)?;

    Ok(MagnetBootstrapResult {
        metainfo,
        raw_info,
        peer_candidates,
        tracker_announce,
    })
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

    use sha1::{Digest, Sha1};
    use tokio::net::{TcpListener, UdpSocket};
    use url::Url;

    use super::*;
    use crate::peer::extension::ExtendedHandshake;
    use crate::peer::handshake::Handshake;
    use crate::peer::message::PeerMessage;
    use crate::peer::metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID};

    struct UnusedTrackerClient;

    impl TrackerHttpClient for UnusedTrackerClient {
        async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            Err("tracker should not be called".into())
        }
    }

    #[test]
    fn metadata_peer_filter_rejects_non_connectable_ip_endpoints() {
        for ip in ["0.0.0.0", "255.255.255.255", "224.0.0.1", "::", "ff02::1"] {
            assert!(
                !is_usable_metadata_peer(&PeerInfo {
                    peer_id: None,
                    ip: ip.to_owned(),
                    port: 6881,
                }),
                "{ip} must not be used as a metadata peer"
            );
        }
        assert!(!is_usable_metadata_peer(&PeerInfo {
            peer_id: None,
            ip: "198.51.100.7".to_owned(),
            port: 0,
        }));
    }

    #[test]
    fn metadata_peer_filter_keeps_unicast_and_hostname_endpoints() {
        for ip in [
            "127.0.0.1",
            "192.0.2.7",
            "198.51.100.7",
            "::1",
            "2001:db8::7",
        ] {
            assert!(
                is_usable_metadata_peer(&PeerInfo {
                    peer_id: None,
                    ip: ip.to_owned(),
                    port: 6881,
                }),
                "{ip} must remain usable"
            );
        }
        assert!(is_usable_metadata_peer(&PeerInfo {
            peer_id: None,
            ip: "peer.example".to_owned(),
            port: 6881,
        }));
    }

    #[test]
    fn dht_lookup_converts_ipv4_and_ipv6_peers_into_candidates() {
        let peer4 = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 7), 6881);
        let peer6 = SocketAddrV6::new("2001:db8::7".parse::<Ipv6Addr>().unwrap(), 6882, 0, 0);

        let discovery = MagnetDhtDiscovery::from_lookup(GetPeersResult {
            peers: vec![peer4],
            peers6: vec![peer6],
            tokens: Vec::new(),
            tokens6: Vec::new(),
            closest_nodes: Vec::new(),
            closest_nodes6: Vec::new(),
            queried_nodes: 1,
        });

        assert_eq!(
            discovery.peer_candidates,
            [
                PeerInfo {
                    peer_id: None,
                    ip: "198.51.100.7".to_owned(),
                    port: 6881,
                },
                PeerInfo {
                    peer_id: None,
                    ip: "2001:db8::7".to_owned(),
                    port: 6882,
                },
            ]
        );
    }

    #[tokio::test]
    async fn dht_discovery_converts_compact_values_into_metadata_peer_candidates() {
        use crate::dht::compact::CompactNode;
        use crate::dht::runtime::spawn_dht_runtime;

        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server_address = match server.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let discovered_peer = std::net::SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 7), 6881);
        let server_id = [9; 20];
        let mock = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = server.recv_from(&mut buffer).await.unwrap();
            let query = crate::dht::krpc::KrpcMessage::decode(&buffer[..size]).unwrap();
            server
                .send_to(
                    &crate::dht::krpc::KrpcMessage::GetPeersResponseValues {
                        transaction_id: query.transaction_id().to_vec(),
                        node_id: server_id,
                        token: b"token".to_vec(),
                        values: vec![discovered_peer],
                        values6: Vec::new(),
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });
        let magnet = MagnetLink {
            info_hash: [7; 20],
            display_name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            select_only: None,
        };
        let (handle, runtime) = spawn_dht_runtime(
            client,
            [1; 20],
            vec![CompactNode {
                id: server_id,
                address: server_address,
            }],
            Duration::from_secs(1),
        );
        let discovery = discover_magnet_peers_from_dht(&magnet, &handle)
            .await
            .unwrap();

        mock.await.unwrap();
        assert_eq!(
            discovery.peer_candidates,
            [PeerInfo {
                peer_id: None,
                ip: "198.51.100.7".to_owned(),
                port: 6881,
            }]
        );
        assert_eq!(discovery.lookup.tokens.len(), 1);
        drop(handle);
        assert_eq!(runtime.await.unwrap().transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn magnet_dht_discovery_merges_ipv4_and_ipv6_runtime_lookups() {
        use crate::dht::compact::{CompactNode, CompactNode6};
        use crate::dht::krpc::{KrpcMessage, NodeWant};
        use crate::dht::runtime::spawn_dht_runtime_with_ipv6_seeds;

        let socket4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let socket6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let server4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server6 = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V4(address4) = server4.local_addr().unwrap() else {
            unreachable!();
        };
        let SocketAddr::V6(address6) = server6.local_addr().unwrap() else {
            unreachable!();
        };
        let peer4 = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 7), 6881);
        let peer6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6882, 0, 0);
        let mock4 = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = server4.recv_from(&mut buffer).await.unwrap();
            let query = KrpcMessage::decode(&buffer[..size]).unwrap();
            server4
                .send_to(
                    &KrpcMessage::GetPeersResponseValues {
                        transaction_id: query.transaction_id().to_vec(),
                        node_id: [4; 20],
                        token: b"v4".to_vec(),
                        values: vec![peer4],
                        values6: Vec::new(),
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });
        let mock6 = tokio::spawn(async move {
            let mut buffer = [0; 2048];
            let (size, source) = server6.recv_from(&mut buffer).await.unwrap();
            let query = KrpcMessage::decode(&buffer[..size]).unwrap();
            assert!(matches!(
                query,
                KrpcMessage::GetPeersQuery {
                    want: Some(NodeWant::IPV6),
                    ..
                }
            ));
            server6
                .send_to(
                    &KrpcMessage::GetPeersResponseValues {
                        transaction_id: query.transaction_id().to_vec(),
                        node_id: [6; 20],
                        token: b"v6".to_vec(),
                        values: Vec::new(),
                        values6: vec![peer6],
                    }
                    .encode()
                    .unwrap(),
                    source,
                )
                .await
                .unwrap();
        });
        let (handle, runtime) = spawn_dht_runtime_with_ipv6_seeds(
            socket4,
            socket6,
            [1; 20],
            vec![CompactNode {
                id: [4; 20],
                address: address4,
            }],
            vec![CompactNode6 {
                id: [6; 20],
                address: address6,
            }],
            Duration::from_secs(1),
        );
        let magnet = MagnetLink {
            info_hash: [7; 20],
            display_name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            select_only: None,
        };

        let discovery = discover_magnet_peers_from_dht(&magnet, &handle)
            .await
            .unwrap();

        mock4.await.unwrap();
        mock6.await.unwrap();
        assert_eq!(discovery.lookup.peers, [peer4]);
        assert_eq!(discovery.lookup.peers6, [peer6]);
        assert_eq!(discovery.lookup.queried_nodes, 2);
        assert_eq!(discovery.peer_candidates.len(), 2);
        drop(handle);
        assert_eq!(runtime.await.unwrap().transactions.pending_len(), 0);
    }

    #[tokio::test]
    async fn magnet_bootstrap_uses_dht_peer_and_builds_metainfo() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let raw_info = crate::bencode::BencodeValue::Dict(std::collections::BTreeMap::from([
            (b"length".to_vec(), crate::bencode::BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                crate::bencode::BencodeValue::String(b"hello.txt".to_vec()),
            ),
            (
                b"piece length".to_vec(),
                crate::bencode::BencodeValue::Integer(3),
            ),
            (
                b"pieces".to_vec(),
                crate::bencode::BencodeValue::String(vec![7; 20]),
            ),
        ]))
        .encode();
        let info_hash = Sha1::digest(&raw_info).into();
        let peer_task = tokio::spawn({
            let raw_info = raw_info.clone();
            async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                Handshake::read_from(&mut stream).await.unwrap();
                let mut handshake = Handshake {
                    reserved: [0; 8],
                    info_hash,
                    peer_id: [4; 20],
                };
                handshake.enable_extension_protocol();
                handshake.write_to(&mut stream).await.unwrap();
                PeerMessage::read_from(&mut stream, 512).await.unwrap();
                ExtendedHandshake {
                    extensions: std::collections::BTreeMap::from([(b"ut_metadata".to_vec(), 5)]),
                    metadata_size: Some(raw_info.len() as u64),
                }
                .encode_message()
                .unwrap()
                .write_to(&mut stream)
                .await
                .unwrap();
                PeerMessage::read_from(&mut stream, 512).await.unwrap();
                MetadataMessage::Data {
                    piece: 0,
                    total_size: raw_info.len() as u64,
                    block: raw_info,
                }
                .encode(UT_METADATA_EXTENSION_ID)
                .write_to(&mut stream)
                .await
                .unwrap();
            }
        });
        let magnet = MagnetLink {
            info_hash,
            display_name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            select_only: None,
        };
        let dht_discovery = MagnetDhtDiscovery {
            peer_candidates: vec![
                PeerInfo {
                    peer_id: None,
                    ip: "255.255.255.255".to_owned(),
                    port: 25555,
                },
                PeerInfo {
                    peer_id: None,
                    ip: address.ip().to_string(),
                    port: address.port(),
                },
            ],
            lookup: GetPeersResult {
                peers: vec![match address {
                    std::net::SocketAddr::V4(address) => address,
                    std::net::SocketAddr::V6(_) => unreachable!(),
                }],
                peers6: Vec::new(),
                tokens: Vec::new(),
                tokens6: Vec::new(),
                closest_nodes: Vec::new(),
                closest_nodes6: Vec::new(),
                queried_nodes: 1,
            },
        };
        let cache_directory = tempfile::tempdir().unwrap();
        let file_manager = RuntimeDataManager::new(
            cache_directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );

        let result = bootstrap_magnet_with_dht(
            &magnet,
            &TrackerManager::with_client(UnusedTrackerClient),
            &file_manager,
            Some(&dht_discovery),
            None,
            [3; 20],
            6881,
            512,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert_eq!(result.metainfo.info.name, "hello.txt");
        assert_eq!(result.raw_info, raw_info);
        assert_eq!(
            file_manager.load_metadata(info_hash).await.unwrap(),
            Some(raw_info)
        );
        assert_eq!(result.peer_candidates.len(), 1);
        assert!(result.tracker_announce.is_none());
        assert_eq!(
            file_manager.load_peers(info_hash).await.unwrap(),
            vec![CachedPeer {
                peer: PeerInfo {
                    peer_id: None,
                    ip: address.ip().to_string(),
                    port: address.port(),
                },
                source: PeerSource::Dht,
                last_successful_at: None,
            }]
        );
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn magnet_bootstrap_explicit_peer_overrides_cached_peer_id() {
        let raw_info = crate::bencode::BencodeValue::Dict(std::collections::BTreeMap::from([
            (b"length".to_vec(), crate::bencode::BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                crate::bencode::BencodeValue::String(b"cached.txt".to_vec()),
            ),
            (
                b"piece length".to_vec(),
                crate::bencode::BencodeValue::Integer(3),
            ),
            (
                b"pieces".to_vec(),
                crate::bencode::BencodeValue::String(vec![7; 20]),
            ),
        ]))
        .encode();
        let info_hash = Sha1::digest(&raw_info).into();
        let cache_directory = tempfile::tempdir().unwrap();
        let file_manager = RuntimeDataManager::new(
            cache_directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        file_manager
            .save_metadata(info_hash, &raw_info)
            .await
            .unwrap();
        file_manager
            .save_peers(
                info_hash,
                &[CachedPeer {
                    peer: PeerInfo {
                        peer_id: Some([8; 20]),
                        ip: "127.0.0.1".to_string(),
                        port: 7000,
                    },
                    source: PeerSource::SuccessfulConnection,
                    last_successful_at: Some(10),
                }],
            )
            .await
            .unwrap();
        let magnet = MagnetLink {
            info_hash,
            display_name: None,
            trackers: vec!["http://offline.example/announce".to_string()],
            peers: vec![crate::magnet::MagnetPeer {
                host: "127.0.0.1".to_string(),
                port: 7000,
            }],
            select_only: None,
        };

        let result = bootstrap_magnet(
            &magnet,
            &TrackerManager::with_client(UnusedTrackerClient),
            &file_manager,
            [3; 20],
            6881,
            512,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert_eq!(result.metainfo.info.name, "cached.txt");
        assert_eq!(result.raw_info, raw_info);
        assert_eq!(
            result.peer_candidates,
            vec![PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".to_string(),
                port: 7000,
            }]
        );
        assert!(result.tracker_announce.is_none());
    }

    #[tokio::test]
    async fn magnet_bootstrap_keeps_hostname_peer_out_of_resume_cache() {
        let raw_info = crate::bencode::BencodeValue::Dict(std::collections::BTreeMap::from([
            (b"length".to_vec(), crate::bencode::BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                crate::bencode::BencodeValue::String(b"cached.txt".to_vec()),
            ),
            (
                b"piece length".to_vec(),
                crate::bencode::BencodeValue::Integer(3),
            ),
            (
                b"pieces".to_vec(),
                crate::bencode::BencodeValue::String(vec![7; 20]),
            ),
        ]))
        .encode();
        let info_hash = Sha1::digest(&raw_info).into();
        let cache_directory = tempfile::tempdir().unwrap();
        let file_manager = RuntimeDataManager::new(
            cache_directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        file_manager
            .save_metadata(info_hash, &raw_info)
            .await
            .unwrap();
        let magnet = MagnetLink {
            info_hash,
            display_name: None,
            trackers: Vec::new(),
            peers: vec![crate::magnet::MagnetPeer {
                host: "peer.example".to_string(),
                port: 6881,
            }],
            select_only: None,
        };

        let result = bootstrap_magnet(
            &magnet,
            &TrackerManager::with_client(UnusedTrackerClient),
            &file_manager,
            [3; 20],
            6881,
            512,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert_eq!(result.peer_candidates.len(), 1);
        assert!(file_manager.load_peers(info_hash).await.unwrap().is_empty());
    }
}
