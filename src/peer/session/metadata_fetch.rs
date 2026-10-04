//! Metadata acquisition and bounded candidate competition over core session protocols.
//! Winning cancels losing tasks through JoinSet abort/drop, as before extraction;
//! this entry point does not promise to await every loser's destructor.
use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::time::Duration;

use crate::metainfo::{Metainfo, MetainfoV2, MetainfoV2Skeleton};
use crate::peer::metadata::MetadataInfoHash;
use crate::peer::transport::OutboundPeerConnector;
use crate::tracker::response::PeerInfo;

use super::{PeerHandshakeConfig, PeerSession, exchange_handshake_and_initial_messages};

pub async fn download_metadata_from_peer(
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_from_peer_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peer,
        info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_metadata_from_peer_with_connector(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_from_peer_with_limit(
        connector,
        peer,
        info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        usize::MAX,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_metadata_from_peer_with_limit(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    metadata_limit: usize,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_with_pex(
        connector,
        peer,
        info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        metadata_limit,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_metadata_with_pex(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    metadata_limit: usize,
    pex: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_with_pex_hash(
        connector,
        peer,
        MetadataInfoHash::V1(info_hash),
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        metadata_limit,
        pex,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_discovery_metadata_with_pex(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    metadata_limit: usize,
    pex: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_with_pex_hash(
        connector,
        peer,
        MetadataInfoHash::DiscoveryWire(info_hash),
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
        metadata_limit,
        pex,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn download_metadata_with_pex_hash(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    expected_hash: MetadataInfoHash,
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
    metadata_limit: usize,
    pex: Option<tokio::sync::mpsc::Sender<Vec<PeerInfo>>>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let info_hash = match expected_hash {
        MetadataInfoHash::V1(hash) | MetadataInfoHash::DiscoveryWire(hash) => hash,
        MetadataInfoHash::V2(hash) => crate::metainfo::Metainfo::truncate_v2_info_hash(hash),
    };
    let (_remote, mut stream) = connector
        .connect_host_for_torrent(&peer.ip, peer.port, connection_timeout, info_hash)
        .await?;
    let (remote_handshake, state) = exchange_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash,
            upgraded_info_hash: None,
            local_peer_id,
            local_metadata_size: None,
            local_listen_port: None,
            local_dht_port: None,
            allow_pex: pex.is_some(),
            enable_v2: matches!(
                expected_hash,
                MetadataInfoHash::DiscoveryWire(_) | MetadataInfoHash::V2(_)
            ),
            local_verified_pieces: None,
        },
        peer.peer_id,
        false,
        handshake_timeout,
    )
    .await?;
    if !remote_handshake.supports_extension_protocol() {
        return Err("peer does not support the extension protocol".into());
    }

    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(info_hash);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.defer_piece_availability = true;
    let result = async {
        while session.remote_extension_id(b"ut_metadata").is_none()
            || session.remote_metadata_size().is_none()
        {
            session.receive_next().await?;
        }
        if session
            .remote_metadata_size()
            .is_some_and(|size| size > metadata_limit as u64)
        {
            return Err("metadata exceeds configured size limit".into());
        }
        session.download_metadata_with_hash(expected_hash).await
    }
    .await;
    if let Some(pex) = pex {
        let peers = session
            .take_received_pex_peers()
            .into_iter()
            .filter(crate::magnet::is_usable_magnet_peer)
            .take(32)
            .collect::<Vec<_>>();
        if !peers.is_empty() {
            let _ = pex.try_send(peers);
        }
    }
    result
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_metadata_from_peer(
    peer: &PeerInfo,
    v1_info_hash: [u8; 20],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_hybrid_metadata_from_peer_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peer,
        v1_info_hash,
        v2_wire_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_metadata_from_peer_with_connector(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    v1_info_hash: [u8; 20],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let (_remote, mut stream) = connector
        .connect_host_for_torrent(&peer.ip, peer.port, connection_timeout, v1_info_hash)
        .await?;
    let (remote_handshake, state) = exchange_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash: v1_info_hash,
            upgraded_info_hash: Some(v2_wire_info_hash),
            local_peer_id,
            local_metadata_size: None,
            local_listen_port: None,
            local_dht_port: None,
            allow_pex: true,
            enable_v2: true,
            local_verified_pieces: None,
        },
        peer.peer_id,
        false,
        handshake_timeout,
    )
    .await?;
    if !remote_handshake.supports_extension_protocol() {
        return Err("peer does not support the extension protocol".into());
    }
    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(v1_info_hash);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.defer_piece_availability = true;
    while session.remote_extension_id(b"ut_metadata").is_none()
        || session.remote_metadata_size().is_none()
    {
        session.receive_next().await?;
    }
    session.download_metadata(v1_info_hash).await
}

pub async fn download_v2_metadata_from_peer(
    peer: &PeerInfo,
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_v2_metadata_from_peer_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peer,
        full_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_from_peer_with_connector(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    Ok(
        download_v2_metadata_and_piece_layers_from_peer_with_connector(
            connector,
            peer,
            full_info_hash,
            local_peer_id,
            max_message_length,
            connection_timeout,
            handshake_timeout,
            message_timeout,
        )
        .await?
        .raw_info,
    )
}

#[derive(Debug)]
pub struct V2MetadataDownload {
    pub raw_info: Vec<u8>,
    pub skeleton: MetainfoV2Skeleton,
    pub piece_layers: BTreeMap<[u8; 32], Vec<[u8; 32]>>,
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_and_piece_layers_from_peer(
    peer: &PeerInfo,
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<V2MetadataDownload, Box<dyn Error>> {
    download_v2_metadata_and_piece_layers_from_peer_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peer,
        full_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_and_piece_layers_from_peer_with_connector(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<V2MetadataDownload, Box<dyn Error>> {
    let wire_info_hash = Metainfo::truncate_v2_info_hash(full_info_hash);
    let (_remote, mut stream) = connector
        .connect_host_for_torrent(&peer.ip, peer.port, connection_timeout, wire_info_hash)
        .await?;
    let (remote_handshake, state) = exchange_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash: wire_info_hash,
            upgraded_info_hash: None,
            local_peer_id,
            local_metadata_size: None,
            local_listen_port: None,
            local_dht_port: None,
            allow_pex: true,
            enable_v2: true,
            local_verified_pieces: None,
        },
        peer.peer_id,
        false,
        handshake_timeout,
    )
    .await?;
    if !remote_handshake.supports_v2() {
        return Err("peer does not advertise BitTorrent v2 support".into());
    }
    if !remote_handshake.supports_extension_protocol() {
        return Err("peer does not support the extension protocol".into());
    }
    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(wire_info_hash);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.defer_piece_availability = true;
    while session.remote_extension_id(b"ut_metadata").is_none()
        || session.remote_metadata_size().is_none()
    {
        session.receive_next().await?;
    }
    let raw_info = session.download_v2_metadata(full_info_hash).await?;
    let skeleton = MetainfoV2::skeleton_from_raw_info(&raw_info)?;
    session.configure_piece_availability(skeleton.piece_count())?;
    let piece_layers = session.download_v2_piece_layers(&skeleton).await?;
    Ok(V2MetadataDownload {
        raw_info,
        skeleton,
        piece_layers,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_piece_layers_from_peer(
    peer: &PeerInfo,
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    skeleton: &MetainfoV2Skeleton,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<BTreeMap<[u8; 32], Vec<[u8; 32]>>, Box<dyn Error>> {
    download_hybrid_piece_layers_from_peer_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peer,
        v2_wire_info_hash,
        local_peer_id,
        skeleton,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_piece_layers_from_peer_with_connector(
    connector: &OutboundPeerConnector,
    peer: &PeerInfo,
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    skeleton: &MetainfoV2Skeleton,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<BTreeMap<[u8; 32], Vec<[u8; 32]>>, Box<dyn Error>> {
    let (_remote, mut stream) = connector
        .connect_host_for_torrent(&peer.ip, peer.port, connection_timeout, v2_wire_info_hash)
        .await?;
    let (remote_handshake, state) = exchange_handshake_and_initial_messages(
        &mut stream,
        PeerHandshakeConfig {
            info_hash: v2_wire_info_hash,
            upgraded_info_hash: None,
            local_peer_id,
            local_metadata_size: None,
            local_listen_port: None,
            local_dht_port: None,
            allow_pex: true,
            enable_v2: true,
            local_verified_pieces: None,
        },
        peer.peer_id,
        false,
        handshake_timeout,
    )
    .await?;
    let mut session = PeerSession::new(stream, state, max_message_length, message_timeout);
    session.pipeline_hash = Some(v2_wire_info_hash);
    if remote_handshake.supports_fast_extension() {
        session.enable_fast_extension();
    }
    session.configure_piece_availability(skeleton.piece_count())?;
    session.download_v2_piece_layers(skeleton).await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_piece_layers_from_candidates(
    peers: &[PeerInfo],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    skeleton: &MetainfoV2Skeleton,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<BTreeMap<[u8; 32], Vec<[u8; 32]>>, Box<dyn Error>> {
    download_hybrid_piece_layers_from_candidates_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peers,
        v2_wire_info_hash,
        local_peer_id,
        skeleton,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

const MAX_CONCURRENT_CANDIDATE_DOWNLOADS: usize = 8;
const MAX_CANDIDATE_FAILURE_SUMMARY_ENTRIES: usize = 8;
const MAX_CANDIDATE_ENDPOINT_SUMMARY_CHARS: usize = 96;
const MAX_CANDIDATE_ERROR_SUMMARY_CHARS: usize = 256;

type CandidateDownloadFuture<T> =
    std::pin::Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'static>>;

#[derive(Default)]
struct CandidateFailureSummary {
    entries: Vec<String>,
    omitted: usize,
}

impl CandidateFailureSummary {
    fn push(&mut self, peer: &PeerInfo, error: &str) {
        let endpoint = format!("{}:{}", peer.ip, peer.port);
        self.push_entry(format!(
            "{}: {}",
            truncate_candidate_summary(&endpoint, MAX_CANDIDATE_ENDPOINT_SUMMARY_CHARS),
            truncate_candidate_summary(error, MAX_CANDIDATE_ERROR_SUMMARY_CHARS)
        ));
    }

    fn push_task_error(&mut self, error: &tokio::task::JoinError) {
        self.push_entry(format!(
            "candidate task failed: {}",
            truncate_candidate_summary(&error.to_string(), MAX_CANDIDATE_ERROR_SUMMARY_CHARS)
        ));
    }

    fn push_entry(&mut self, entry: String) {
        if self.entries.len() < MAX_CANDIDATE_FAILURE_SUMMARY_ENTRIES {
            self.entries.push(entry);
        } else {
            self.omitted = self.omitted.saturating_add(1);
        }
    }

    fn render(&self, prefix: &str) -> String {
        let entries = self.entries.join("; ");
        match (entries.is_empty(), self.omitted) {
            (true, 0) => prefix.to_owned(),
            (true, omitted) => format!("{prefix}: {omitted} omitted"),
            (false, 0) => format!("{prefix}: {entries}"),
            (false, omitted) => format!("{prefix}: {entries}; {omitted} omitted"),
        }
    }
}

fn truncate_candidate_summary(value: &str, max_chars: usize) -> String {
    let mut chars = value.chars();
    let mut summary: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        summary.push('…');
    }
    summary
}

async fn download_first_valid_candidate<T, F>(
    peers: &[PeerInfo],
    empty_error: &'static str,
    all_failed_prefix: &'static str,
    mut download: F,
) -> Result<T, Box<dyn Error>>
where
    T: Send + 'static,
    F: FnMut(PeerInfo) -> CandidateDownloadFuture<T>,
{
    if peers.is_empty() {
        return Err(empty_error.into());
    }
    let mut tasks = tokio::task::JoinSet::new();
    let mut next_peer = 0;
    while next_peer < peers.len() && tasks.len() < MAX_CONCURRENT_CANDIDATE_DOWNLOADS {
        let peer = peers[next_peer].clone();
        let future = download(peer.clone());
        tasks.spawn(async move { (peer, future.await) });
        next_peer += 1;
    }

    let mut failures = CandidateFailureSummary::default();
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok((_peer, Ok(downloaded))) => {
                tasks.abort_all();
                return Ok(downloaded);
            }
            Ok((peer, Err(error))) => failures.push(&peer, &error),
            Err(error) => failures.push_task_error(&error),
        }
        if next_peer < peers.len() {
            let peer = peers[next_peer].clone();
            let future = download(peer.clone());
            tasks.spawn(async move { (peer, future.await) });
            next_peer += 1;
        }
    }
    Err(failures.render(all_failed_prefix).into())
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_piece_layers_from_candidates_with_connector(
    connector: &OutboundPeerConnector,
    peers: &[PeerInfo],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    skeleton: &MetainfoV2Skeleton,
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<BTreeMap<[u8; 32], Vec<[u8; 32]>>, Box<dyn Error>> {
    let connector = connector.clone();
    let skeleton = std::sync::Arc::new(skeleton.clone());
    download_first_valid_candidate(
        peers,
        "all hybrid piece-layer peers failed: ",
        "all hybrid piece-layer peers failed",
        move |peer| {
            let connector = connector.clone();
            let skeleton = std::sync::Arc::clone(&skeleton);
            Box::pin(async move {
                download_hybrid_piece_layers_from_peer_with_connector(
                    &connector,
                    &peer,
                    v2_wire_info_hash,
                    local_peer_id,
                    &skeleton,
                    max_message_length,
                    connection_timeout,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())
            })
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_metadata_from_candidates(
    peers: &[PeerInfo],
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_metadata_from_candidates_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peers,
        info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_metadata_from_candidates_with_connector(
    connector: &OutboundPeerConnector,
    peers: &[PeerInfo],
    info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let connector = connector.clone();
    download_first_valid_candidate(
        peers,
        "no metadata peer candidates",
        "all metadata peers failed",
        move |peer| {
            let connector = connector.clone();
            Box::pin(async move {
                download_metadata_from_peer_with_connector(
                    &connector,
                    &peer,
                    info_hash,
                    local_peer_id,
                    max_message_length,
                    connection_timeout,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())
            })
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_metadata_from_candidates(
    peers: &[PeerInfo],
    v1_info_hash: [u8; 20],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_hybrid_metadata_from_candidates_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peers,
        v1_info_hash,
        v2_wire_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_hybrid_metadata_from_candidates_with_connector(
    connector: &OutboundPeerConnector,
    peers: &[PeerInfo],
    v1_info_hash: [u8; 20],
    v2_wire_info_hash: [u8; 20],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let connector = connector.clone();
    download_first_valid_candidate(
        peers,
        "no metadata peer candidates",
        "all metadata peers failed",
        move |peer| {
            let connector = connector.clone();
            Box::pin(async move {
                download_hybrid_metadata_from_peer_with_connector(
                    &connector,
                    &peer,
                    v1_info_hash,
                    v2_wire_info_hash,
                    local_peer_id,
                    max_message_length,
                    connection_timeout,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())
            })
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_and_piece_layers_from_candidates(
    peers: &[PeerInfo],
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<V2MetadataDownload, Box<dyn Error>> {
    download_v2_metadata_and_piece_layers_from_candidates_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peers,
        full_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_and_piece_layers_from_candidates_with_connector(
    connector: &OutboundPeerConnector,
    peers: &[PeerInfo],
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<V2MetadataDownload, Box<dyn Error>> {
    let connector = connector.clone();
    download_first_valid_candidate(
        peers,
        "no v2 metadata peer candidates",
        "all v2 metadata peers failed",
        move |peer| {
            let connector = connector.clone();
            Box::pin(async move {
                download_v2_metadata_and_piece_layers_from_peer_with_connector(
                    &connector,
                    &peer,
                    full_info_hash,
                    local_peer_id,
                    max_message_length,
                    connection_timeout,
                    handshake_timeout,
                    message_timeout,
                )
                .await
                .map_err(|error| error.to_string())
            })
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_from_candidates(
    peers: &[PeerInfo],
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    download_v2_metadata_from_candidates_with_connector(
        &OutboundPeerConnector::tcp_only(),
        peers,
        full_info_hash,
        local_peer_id,
        max_message_length,
        connection_timeout,
        handshake_timeout,
        message_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn download_v2_metadata_from_candidates_with_connector(
    connector: &OutboundPeerConnector,
    peers: &[PeerInfo],
    full_info_hash: [u8; 32],
    local_peer_id: [u8; 20],
    max_message_length: usize,
    connection_timeout: Duration,
    handshake_timeout: Duration,
    message_timeout: Duration,
) -> Result<Vec<u8>, Box<dyn Error>> {
    Ok(
        download_v2_metadata_and_piece_layers_from_candidates_with_connector(
            connector,
            peers,
            full_info_hash,
            local_peer_id,
            max_message_length,
            connection_timeout,
            handshake_timeout,
            message_timeout,
        )
        .await?
        .raw_info,
    )
}

#[cfg(test)]
mod tests;
