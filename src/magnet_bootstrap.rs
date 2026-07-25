use std::error::Error;
use std::time::Duration;

use crate::file_manager::{CachedPeer, PeerSource, RuntimeDataManager};
use crate::magnet::{MagnetLink, MagnetTrackerAnnounce};
use crate::metainfo::Metainfo;
use crate::peer::session::download_metadata_from_candidates;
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
    let mut cached_peers = file_manager.load_peers(magnet.info_hash).await?;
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
    if !cached_peers.is_empty() {
        file_manager
            .save_peers(magnet.info_hash, &cached_peers)
            .await?;
    }
    let raw_info = match file_manager.load_metadata(magnet.info_hash).await? {
        Some(raw_info) => {
            tracing::info!(
                info_hash = %hex::encode(magnet.info_hash),
                "using cached magnet metadata"
            );
            raw_info
        }
        None => {
            let raw_info = download_metadata_from_candidates(
                &peer_candidates,
                magnet.info_hash,
                local_peer_id,
                max_message_length,
                connection_timeout,
                handshake_timeout,
                message_timeout,
            )
            .await?;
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
    use std::future::Future;

    use sha1::{Digest, Sha1};
    use tokio::net::TcpListener;
    use url::Url;

    use super::*;
    use crate::peer::extension::ExtendedHandshake;
    use crate::peer::handshake::Handshake;
    use crate::peer::message::PeerMessage;
    use crate::peer::metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID};

    struct UnusedTrackerClient;

    impl TrackerHttpClient for UnusedTrackerClient {
        fn get(&self, _url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            async { Err("tracker should not be called".into()) }
        }
    }

    #[tokio::test]
    async fn magnet_bootstrap_uses_explicit_peer_and_builds_metainfo() {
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
            peers: vec![crate::magnet::MagnetPeer {
                host: address.ip().to_string(),
                port: address.port(),
            }],
            select_only: None,
        };
        let cache_directory = tempfile::tempdir().unwrap();
        let file_manager = RuntimeDataManager::new(
            cache_directory
                .path()
                .join(".rbittorrent/files.json")
                .to_string_lossy()
                .into_owned(),
        );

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
                source: PeerSource::Explicit,
                last_successful_at: None,
            }]
        );
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn magnet_bootstrap_uses_cached_metadata_without_a_peer() {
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
                port: 7001,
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
            vec![
                PeerInfo {
                    peer_id: Some([8; 20]),
                    ip: "127.0.0.1".to_string(),
                    port: 7000,
                },
                PeerInfo {
                    peer_id: None,
                    ip: "127.0.0.1".to_string(),
                    port: 7001,
                },
            ]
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
