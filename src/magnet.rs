use std::collections::{HashMap, HashSet};
use std::error::Error;

use sha1::{Digest, Sha1};
use url::{Host, Url};

use crate::bencode::BencodeValue;
use crate::bittorrent_value::BittorrentValue;
use crate::metainfo::{Metainfo, MetainfoContent, MetainfoFile};
use crate::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use crate::tracker::response::PeerInfo;
use crate::tracker::response::{TrackerResponse, TrackerResponseSuccessInfo};
use crate::tracker::tracker_manager::{
    TrackerHttpClient, TrackerManager, redact_tracker_url, tracker_protocol,
};

const BITTORRENT_V1_TOPIC_PREFIX: &str = "urn:btih:";
const BITTORRENT_V2_TOPIC_PREFIX: &str = "urn:btmh:";
const SHA256_MULTIHASH_HEX_PREFIX: &str = "1220";
const BASE32_ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
pub const MAGNET_TRACKER_BOOTSTRAP_BUDGET: std::time::Duration = std::time::Duration::from_secs(20);

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MagnetLink {
    pub info_hash: [u8; 20],
    pub display_name: Option<String>,
    pub trackers: Vec<String>,
    pub peers: Vec<MagnetPeer>,
    pub select_only: Option<Vec<MagnetFileRange>>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct V2MagnetLink {
    pub info_hash: [u8; 32],
    pub display_name: Option<String>,
    pub trackers: Vec<String>,
    pub peers: Vec<MagnetPeer>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum MagnetDocument {
    V1(MagnetLink),
    V2(V2MagnetLink),
    Hybrid { v1: MagnetLink, v2: V2MagnetLink },
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MagnetFileRange {
    pub start: usize,
    pub end: usize,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MagnetPeer {
    pub host: String,
    pub port: u16,
}

#[derive(Debug)]
pub struct MagnetTrackerAnnounce {
    pub tracker_tiers: Vec<Vec<String>>,
    pub started_trackers: HashSet<String>,
    pub selected_tracker: String,
    pub response: TrackerResponse,
}

pub(crate) fn is_usable_magnet_peer(peer: &PeerInfo) -> bool {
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

fn recover_started_announce_after_budget(
    tracker_tiers: Vec<Vec<String>>,
    started_trackers: HashSet<String>,
) -> Option<MagnetTrackerAnnounce> {
    let selected_tracker = tracker_tiers
        .iter()
        .flatten()
        .find(|tracker| started_trackers.contains(*tracker))?
        .clone();
    Some(MagnetTrackerAnnounce {
        tracker_tiers,
        started_trackers,
        selected_tracker,
        response: TrackerResponse::Success(TrackerResponseSuccessInfo {
            interval: 1,
            peers: Vec::new(),
            complete: None,
            incomplete: None,
            downloaded: None,
            external_ip: None,
        }),
    })
}

impl MagnetLink {
    pub fn tracker_tiers(&self) -> Vec<Vec<String>> {
        supported_tracker_tiers(&self.trackers)
    }

    pub fn parse(value: &str) -> Result<Self, Box<dyn Error>> {
        let url = Url::parse(value)?;
        if url.scheme() != "magnet" {
            return Err("magnet URI scheme must be magnet".into());
        }

        let query_pairs = url.query_pairs().collect::<Vec<_>>();
        let topic = query_pairs
            .iter()
            .filter(|(key, _)| key == "xt")
            .map(|(_, value)| value.as_ref())
            .find(|value| value.starts_with(BITTORRENT_V1_TOPIC_PREFIX))
            .ok_or("magnet URI must contain a v1 urn:btih exact topic")?;
        let encoded_hash = &topic[BITTORRENT_V1_TOPIC_PREFIX.len()..];
        let info_hash = match encoded_hash.len() {
            40 => {
                let mut info_hash = [0_u8; 20];
                hex::decode_to_slice(encoded_hash, &mut info_hash)
                    .map_err(|_| "hex btih info hash contains invalid characters")?;
                info_hash
            }
            32 => decode_base32_info_hash(encoded_hash)?,
            _ => {
                return Err(
                    "btih info hash must contain exactly 40 hex or 32 base32 characters".into(),
                );
            }
        };
        let display_name = query_pairs
            .iter()
            .find(|(key, _)| key == "dn")
            .map(|(_, value)| value.to_string());
        let trackers = query_pairs
            .iter()
            .filter(|(key, _)| key == "tr")
            .map(|(_, value)| value.to_string())
            .collect();
        let peers = query_pairs
            .iter()
            .filter(|(key, _)| key == "x.pe")
            .map(|(_, value)| MagnetPeer::parse(value))
            .collect::<Result<_, _>>()?;
        let select_only_values = query_pairs
            .iter()
            .filter(|(key, _)| key == "so")
            .map(|(_, value)| value.as_ref())
            .collect::<Vec<_>>();
        let select_only = match select_only_values.as_slice() {
            [] => None,
            [value] => Some(parse_select_only(value)?),
            _ => return Err("magnet so must not be repeated".into()),
        };

        Ok(Self {
            info_hash,
            display_name,
            trackers,
            peers,
            select_only,
        })
    }

    pub fn metainfo_from_metadata(&self, raw_info: &[u8]) -> Result<Metainfo, Box<dyn Error>> {
        let actual_info_hash: [u8; 20] = Sha1::digest(raw_info).into();
        if actual_info_hash != self.info_hash {
            return Err("metadata does not match the magnet info hash".into());
        }
        let (private, info) = crate::metainfo::take_private_flag(BittorrentValue::from(
            BencodeValue::decode(raw_info)?,
        ))?;
        let info = MetainfoContent::try_from(info)?;
        let tracker_tiers = self.tracker_tiers();
        let announce = tracker_tiers
            .first()
            .and_then(|tier| tier.first())
            .cloned()
            .unwrap_or_default();
        let announce_list = (tracker_tiers.len() > 1).then_some(tracker_tiers);
        Ok(Metainfo {
            announce,
            announce_list,
            nodes: None,
            private,
            info,
        })
    }

    pub fn selected_piece_mask(&self, info: &MetainfoContent) -> Result<Vec<bool>, Box<dyn Error>> {
        let Some(selected_ranges) = &self.select_only else {
            return Ok(vec![true; info.pieces.len()]);
        };
        let file_lengths = match &info.file_info {
            MetainfoFile::File(file) => vec![file.length],
            MetainfoFile::Directory(directory) => {
                directory.files.iter().map(|file| file.length).collect()
            }
        };
        if selected_ranges
            .iter()
            .any(|range| range.end >= file_lengths.len())
        {
            return Err("magnet so file index is outside metadata file list".into());
        }
        let piece_length =
            u64::try_from(info.piece_length).map_err(|_| "piece length must be positive")?;
        if piece_length == 0 {
            return Err("piece length must be positive".into());
        }

        let mut selected_pieces = vec![false; info.pieces.len()];
        let mut file_start = 0_u64;
        for (file_index, file_length) in file_lengths.into_iter().enumerate() {
            let file_end = file_start
                .checked_add(file_length)
                .ok_or("metadata total file length overflow")?;
            let selected = selected_ranges
                .iter()
                .any(|range| range.start <= file_index && file_index <= range.end);
            if selected && file_length > 0 {
                let first_piece = file_start / piece_length;
                let last_piece = (file_end - 1) / piece_length;
                if last_piece >= info.pieces.len() as u64 {
                    return Err("metadata piece count does not cover selected file".into());
                }
                let first_piece = usize::try_from(first_piece)?;
                let last_piece = usize::try_from(last_piece)?;
                selected_pieces[first_piece..=last_piece].fill(true);
            }
            file_start = file_end;
        }
        Ok(selected_pieces)
    }

    pub fn peer_candidates(&self, tracker_peers: &[PeerInfo]) -> Vec<PeerInfo> {
        let mut candidates = Vec::<PeerInfo>::new();
        let mut positions = HashMap::<(String, u16), usize>::new();
        let explicit_peers = self.peers.iter().map(|peer| PeerInfo {
            peer_id: None,
            ip: peer.host.clone(),
            port: peer.port,
        });

        for candidate in explicit_peers
            .chain(tracker_peers.iter().cloned())
            .filter(is_usable_magnet_peer)
        {
            let key = (candidate.ip.clone(), candidate.port);
            if let Some(index) = positions.get(&key).copied() {
                if candidates[index].peer_id.is_none() {
                    candidates[index].peer_id = candidate.peer_id;
                }
                continue;
            }
            positions.insert(key, candidates.len());
            candidates.push(candidate);
        }
        candidates
    }

    pub async fn announce_trackers<C: TrackerHttpClient>(
        &self,
        tracker_manager: &TrackerManager<C>,
        peer_id: [u8; 20],
        port: u16,
    ) -> Result<MagnetTrackerAnnounce, Box<dyn Error>> {
        let mut tracker_tiers = self.tracker_tiers();
        let mut started_trackers = HashSet::new();
        let request = TrackerRequestParam {
            info_hash: self.info_hash,
            peer_id,
            ip: None,
            port,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let result = {
            let bootstrap = tracker_manager.request_magnet_bootstrap_tiers(
                &mut tracker_tiers,
                &request,
                &mut started_trackers,
            );
            tokio::pin!(bootstrap);
            let deadline = tokio::time::sleep(MAGNET_TRACKER_BOOTSTRAP_BUDGET);
            tokio::pin!(deadline);
            tokio::select! {
                biased;
                result = &mut bootstrap => Some(result),
                _ = &mut deadline => None,
            }
        };
        match result {
            Some(Ok((selected_tracker, response))) => Ok(MagnetTrackerAnnounce {
                tracker_tiers,
                started_trackers,
                selected_tracker,
                response,
            }),
            Some(Err(error)) => Err(error),
            None => recover_started_announce_after_budget(tracker_tiers, started_trackers)
                .ok_or_else(|| {
                    format!(
                        "magnet tracker bootstrap exceeded its {} second budget",
                        MAGNET_TRACKER_BOOTSTRAP_BUDGET.as_secs()
                    )
                    .into()
                }),
        }
    }
}

impl V2MagnetLink {
    pub fn tracker_tiers(&self) -> Vec<Vec<String>> {
        supported_tracker_tiers(&self.trackers)
    }

    pub fn parse(value: &str) -> Result<Self, Box<dyn Error>> {
        let url = Url::parse(value)?;
        if url.scheme() != "magnet" {
            return Err("magnet URI scheme must be magnet".into());
        }
        let query_pairs = url.query_pairs().collect::<Vec<_>>();
        let topic = query_pairs
            .iter()
            .filter(|(key, _)| key == "xt")
            .map(|(_, value)| value.as_ref())
            .find(|value| value.starts_with(BITTORRENT_V2_TOPIC_PREFIX))
            .ok_or("magnet URI must contain a v2 urn:btmh exact topic")?;
        let multihash = &topic[BITTORRENT_V2_TOPIC_PREFIX.len()..];
        if multihash.len() != SHA256_MULTIHASH_HEX_PREFIX.len() + 64 {
            return Err("btmh SHA-256 multihash must contain exactly 68 hexadecimal digits".into());
        }
        if !multihash[..SHA256_MULTIHASH_HEX_PREFIX.len()]
            .eq_ignore_ascii_case(SHA256_MULTIHASH_HEX_PREFIX)
        {
            return Err("btmh multihash must use the SHA-256 code and 32-byte length".into());
        }
        let mut info_hash = [0_u8; 32];
        hex::decode_to_slice(
            &multihash[SHA256_MULTIHASH_HEX_PREFIX.len()..],
            &mut info_hash,
        )
        .map_err(|_| "btmh SHA-256 digest contains invalid hexadecimal characters")?;
        let display_name = query_pairs
            .iter()
            .find(|(key, _)| key == "dn")
            .map(|(_, value)| value.to_string());
        let trackers = query_pairs
            .iter()
            .filter(|(key, _)| key == "tr")
            .map(|(_, value)| value.to_string())
            .collect();
        let peers = query_pairs
            .iter()
            .filter(|(key, _)| key == "x.pe")
            .map(|(_, value)| MagnetPeer::parse(value))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            info_hash,
            display_name,
            trackers,
            peers,
        })
    }

    pub fn wire_info_hash(&self) -> [u8; 20] {
        crate::metainfo::Metainfo::truncate_v2_info_hash(self.info_hash)
    }

    pub fn peer_candidates(&self, discovered: &[PeerInfo]) -> Vec<PeerInfo> {
        let mut candidates = Vec::new();
        let mut seen = HashSet::new();
        for peer in self
            .peers
            .iter()
            .map(|peer| PeerInfo {
                peer_id: None,
                ip: peer.host.clone(),
                port: peer.port,
            })
            .chain(discovered.iter().cloned())
            .filter(is_usable_magnet_peer)
        {
            if seen.insert((peer.ip.clone(), peer.port)) {
                candidates.push(peer);
            }
        }
        candidates
    }

    pub async fn announce_trackers<C: TrackerHttpClient>(
        &self,
        tracker_manager: &TrackerManager<C>,
        peer_id: [u8; 20],
        port: u16,
    ) -> Result<MagnetTrackerAnnounce, Box<dyn Error>> {
        let mut tracker_tiers = self.tracker_tiers();
        let mut started_trackers = HashSet::new();
        let request = TrackerRequestParam {
            info_hash: self.wire_info_hash(),
            peer_id,
            ip: None,
            port,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(TrackerAnnouncementEvent::Started),
        };
        let result = {
            let bootstrap = tracker_manager.request_magnet_bootstrap_tiers(
                &mut tracker_tiers,
                &request,
                &mut started_trackers,
            );
            tokio::pin!(bootstrap);
            let deadline = tokio::time::sleep(MAGNET_TRACKER_BOOTSTRAP_BUDGET);
            tokio::pin!(deadline);
            tokio::select! {
                biased;
                result = &mut bootstrap => Some(result),
                _ = &mut deadline => None,
            }
        };
        match result {
            Some(Ok((selected_tracker, response))) => Ok(MagnetTrackerAnnounce {
                tracker_tiers,
                started_trackers,
                selected_tracker,
                response,
            }),
            Some(Err(error)) => Err(error),
            None => recover_started_announce_after_budget(tracker_tiers, started_trackers)
                .ok_or_else(|| {
                    format!(
                        "magnet tracker bootstrap exceeded its {} second budget",
                        MAGNET_TRACKER_BOOTSTRAP_BUDGET.as_secs()
                    )
                    .into()
                }),
        }
    }
}

fn supported_tracker_tiers(trackers: &[String]) -> Vec<Vec<String>> {
    trackers
        .iter()
        .filter_map(|tracker| match tracker_protocol(tracker) {
            Ok(_) => Some(vec![tracker.clone()]),
            Err(error) => {
                tracing::debug!(
                    tracker = %redact_tracker_url(tracker),
                    %error,
                    "ignored unsupported magnet tracker"
                );
                None
            }
        })
        .collect()
}

impl MagnetDocument {
    pub fn parse(value: &str) -> Result<Self, Box<dyn Error>> {
        let url = Url::parse(value)?;
        if url.scheme() != "magnet" {
            return Err("magnet URI scheme must be magnet".into());
        }
        let topics = url
            .query_pairs()
            .filter(|(key, _)| key == "xt")
            .map(|(_, value)| value.into_owned())
            .collect::<Vec<_>>();
        let has_v1 = topics
            .iter()
            .any(|topic| topic.starts_with(BITTORRENT_V1_TOPIC_PREFIX));
        let has_v2 = topics
            .iter()
            .any(|topic| topic.starts_with(BITTORRENT_V2_TOPIC_PREFIX));
        match (has_v1, has_v2) {
            (true, true) => Ok(Self::Hybrid {
                v1: MagnetLink::parse(value)?,
                v2: V2MagnetLink::parse(value)?,
            }),
            (true, false) => Ok(Self::V1(MagnetLink::parse(value)?)),
            (false, true) => Ok(Self::V2(V2MagnetLink::parse(value)?)),
            (false, false) => Err("magnet URI must contain a supported exact topic".into()),
        }
    }
}

fn parse_select_only(value: &str) -> Result<Vec<MagnetFileRange>, Box<dyn Error>> {
    if value.is_empty() {
        return Err("magnet so must not be empty".into());
    }
    value
        .split(',')
        .map(|item| {
            if item.is_empty() {
                return Err("magnet so item must not be empty".into());
            }
            let Some((start, end)) = item.split_once('-') else {
                let index = item
                    .parse()
                    .map_err(|_| "magnet so index must be a non-negative integer")?;
                return Ok(MagnetFileRange {
                    start: index,
                    end: index,
                });
            };
            if end.contains('-') {
                return Err("magnet so range must contain exactly one dash".into());
            }
            let start = start
                .parse()
                .map_err(|_| "magnet so index must be a non-negative integer")?;
            let end = end
                .parse()
                .map_err(|_| "magnet so index must be a non-negative integer")?;
            if start > end {
                return Err("magnet so range start must not exceed its end".into());
            }
            Ok(MagnetFileRange { start, end })
        })
        .collect()
}

impl MagnetPeer {
    fn parse(value: &str) -> Result<Self, Box<dyn Error>> {
        let url = Url::parse(&format!("peer://{value}"))
            .map_err(|_| "magnet x.pe must be hostname:port, IPv4:port, or [IPv6]:port")?;
        if !url.username().is_empty()
            || url.password().is_some()
            || (!url.path().is_empty() && url.path() != "/")
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("magnet x.pe must contain only a host and port".into());
        }
        let host = match url.host().ok_or("magnet x.pe must contain a host")? {
            Host::Domain(domain) => domain.to_string(),
            Host::Ipv4(address) => address.to_string(),
            Host::Ipv6(address) => address.to_string(),
        };
        let port = url
            .port()
            .filter(|port| *port != 0)
            .ok_or("magnet x.pe must contain a non-zero port")?;
        Ok(Self { host, port })
    }
}

fn decode_base32_info_hash(encoded: &str) -> Result<[u8; 20], Box<dyn Error>> {
    let mut decoded = [0_u8; 20];
    let mut output_index = 0;
    let mut bit_buffer = 0_u16;
    let mut buffered_bits = 0_u8;

    for character in encoded.bytes() {
        let uppercase = character.to_ascii_uppercase();
        let value = BASE32_ALPHABET
            .iter()
            .position(|candidate| *candidate == uppercase)
            .ok_or("base32 btih info hash contains invalid characters")? as u16;
        bit_buffer = (bit_buffer << 5) | value;
        buffered_bits += 5;
        if buffered_bits >= 8 {
            buffered_bits -= 8;
            decoded[output_index] = (bit_buffer >> buffered_bits) as u8;
            output_index += 1;
            bit_buffer &= (1_u16 << buffered_bits) - 1;
        }
    }

    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use super::*;
    use url::Url;

    #[test]
    fn magnet_parses_hex_btih_from_repeated_exact_topics() {
        let magnet = MagnetLink::parse(
            "magnet:?xt=urn:example:ignored&xt=urn:btih:000102030405060708090A0B0C0D0E0F10111213",
        )
        .unwrap();

        assert_eq!(magnet.info_hash, core::array::from_fn(|index| index as u8));
    }

    #[test]
    fn magnet_parses_bep53_select_only_file_ranges() {
        let magnet = MagnetLink::parse(concat!(
            "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
            "&so=0,2,4,6-8"
        ))
        .unwrap();

        assert_eq!(
            magnet.select_only,
            Some(vec![
                MagnetFileRange { start: 0, end: 0 },
                MagnetFileRange { start: 2, end: 2 },
                MagnetFileRange { start: 4, end: 4 },
                MagnetFileRange { start: 6, end: 8 },
            ])
        );
    }

    #[test]
    fn magnet_rejects_invalid_bep53_select_only_ranges() {
        for (select_only, expected_error) in [
            ("", "magnet so must not be empty"),
            ("0,,2", "magnet so item must not be empty"),
            ("8-6", "magnet so range start must not exceed its end"),
            ("x", "magnet so index must be a non-negative integer"),
            ("1-2-3", "magnet so range must contain exactly one dash"),
        ] {
            let value = format!(
                "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213&so={select_only}"
            );
            assert_eq!(
                MagnetLink::parse(&value).unwrap_err().to_string(),
                expected_error
            );
        }

        assert_eq!(
            MagnetLink::parse(concat!(
                "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
                "&so=0&so=2"
            ))
            .unwrap_err()
            .to_string(),
            "magnet so must not be repeated"
        );
    }

    #[test]
    fn magnet_maps_selected_files_to_every_overlapping_piece() {
        let magnet = MagnetLink::parse(concat!(
            "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
            "&so=1"
        ))
        .unwrap();
        let info = MetainfoContent {
            name: "fixture".to_string(),
            piece_length: 4,
            pieces: vec![[0; 20]; 3],
            file_info: crate::metainfo::MetainfoFile::Directory(
                crate::metainfo::MetainfoDirectoryInfo {
                    files: vec![
                        crate::metainfo::MetainfoDirectoryFileInfo {
                            length: 3,
                            path: vec!["first".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
                        },
                        crate::metainfo::MetainfoDirectoryFileInfo {
                            length: 4,
                            path: vec!["selected".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
                        },
                        crate::metainfo::MetainfoDirectoryFileInfo {
                            length: 3,
                            path: vec!["last".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
                        },
                    ],
                },
            ),
        };

        assert_eq!(
            magnet.selected_piece_mask(&info).unwrap(),
            vec![true, true, false]
        );
    }

    #[test]
    fn magnet_file_selection_respects_piece_boundaries_and_rejects_unknown_files() {
        let info = MetainfoContent {
            name: "fixture".to_string(),
            piece_length: 4,
            pieces: vec![[0; 20]; 3],
            file_info: crate::metainfo::MetainfoFile::Directory(
                crate::metainfo::MetainfoDirectoryInfo {
                    files: vec![
                        crate::metainfo::MetainfoDirectoryFileInfo {
                            length: 4,
                            path: vec!["first".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
                        },
                        crate::metainfo::MetainfoDirectoryFileInfo {
                            length: 4,
                            path: vec!["selected".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
                        },
                        crate::metainfo::MetainfoDirectoryFileInfo {
                            length: 2,
                            path: vec!["last".to_string()],
                            attributes: Default::default(),
                            sha1: None,
                            symlink_path: None,
                        },
                    ],
                },
            ),
        };
        let selected = MagnetLink::parse(concat!(
            "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
            "&so=1"
        ))
        .unwrap();
        let out_of_range = MagnetLink::parse(concat!(
            "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
            "&so=3"
        ))
        .unwrap();
        let all_files =
            MagnetLink::parse("magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213")
                .unwrap();

        assert_eq!(
            selected.selected_piece_mask(&info).unwrap(),
            vec![false, true, false]
        );
        assert_eq!(
            all_files.selected_piece_mask(&info).unwrap(),
            vec![true, true, true]
        );
        assert_eq!(
            out_of_range
                .selected_piece_mask(&info)
                .unwrap_err()
                .to_string(),
            "magnet so file index is outside metadata file list"
        );
    }

    #[test]
    fn magnet_rejects_wrong_scheme_missing_topic_or_invalid_hex_hash() {
        let cases = [
            (
                "https://example.test/?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
                "magnet URI scheme must be magnet",
            ),
            (
                "magnet:?dn=fixture",
                "magnet URI must contain a v1 urn:btih exact topic",
            ),
            (
                "magnet:?xt=urn:btih:0011",
                "btih info hash must contain exactly 40 hex or 32 base32 characters",
            ),
            (
                "magnet:?xt=urn:btih:zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
                "hex btih info hash contains invalid characters",
            ),
        ];

        for (value, expected_error) in cases {
            assert_eq!(
                MagnetLink::parse(value).unwrap_err().to_string(),
                expected_error
            );
        }
    }

    #[test]
    fn magnet_parses_case_insensitive_base32_btih() {
        let magnet =
            MagnetLink::parse("magnet:?xt=urn:btih:aaaqeayeaudaocajbifqydiob4ibceqt").unwrap();

        assert_eq!(magnet.info_hash, core::array::from_fn(|index| index as u8));
    }

    #[test]
    fn magnet_rejects_invalid_base32_alphabet() {
        assert_eq!(
            MagnetLink::parse("magnet:?xt=urn:btih:AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQ0")
                .unwrap_err()
                .to_string(),
            "base32 btih info hash contains invalid characters"
        );
    }

    #[test]
    fn magnet_parses_display_name_repeated_trackers_and_explicit_peers() {
        let magnet = MagnetLink::parse(concat!(
            "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
            "&dn=Fixture%20File",
            "&tr=http%3A%2F%2Ftracker.example%2Fannounce",
            "&tr=udp%3A%2F%2Ftracker.example%3A6969%2Fannounce",
            "&x.pe=seed.example%3A6881",
            "&x.pe=%5B2001%3Adb8%3A%3A1%5D%3A6882",
        ))
        .unwrap();

        assert_eq!(magnet.display_name.as_deref(), Some("Fixture File"));
        assert_eq!(
            magnet.trackers,
            [
                "http://tracker.example/announce",
                "udp://tracker.example:6969/announce",
            ]
        );
        assert_eq!(
            magnet.peers,
            [
                MagnetPeer {
                    host: "seed.example".to_string(),
                    port: 6881,
                },
                MagnetPeer {
                    host: "2001:db8::1".to_string(),
                    port: 6882,
                },
            ]
        );
    }

    #[test]
    fn magnet_rejects_explicit_peer_without_valid_port() {
        for peer in ["seed.example", "seed.example:0"] {
            let value =
                format!("magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213&x.pe={peer}");
            assert_eq!(
                MagnetLink::parse(&value).unwrap_err().to_string(),
                "magnet x.pe must contain a non-zero port"
            );
        }
    }

    #[test]
    fn magnet_builds_metainfo_from_verified_raw_info() {
        let raw_info = BencodeValue::Dict(BTreeMap::from([
            (b"length".to_vec(), BencodeValue::Integer(3)),
            (
                b"name".to_vec(),
                BencodeValue::String(b"hello.txt".to_vec()),
            ),
            (b"piece length".to_vec(), BencodeValue::Integer(3)),
            (b"pieces".to_vec(), BencodeValue::String(vec![7; 20])),
        ]))
        .encode();
        let magnet = MagnetLink {
            info_hash: Sha1::digest(&raw_info).into(),
            display_name: Some("display hint".to_string()),
            trackers: vec![
                "http://first/announce".to_string(),
                "udp://second:6969/announce".to_string(),
            ],
            peers: Vec::new(),
            select_only: None,
        };

        let metainfo = magnet.metainfo_from_metadata(&raw_info).unwrap();

        assert_eq!(metainfo.info.name, "hello.txt");
        assert_eq!(metainfo.announce, "http://first/announce");
        assert_eq!(
            metainfo.announce_list,
            Some(vec![
                vec!["http://first/announce".to_string()],
                vec!["udp://second:6969/announce".to_string()],
            ])
        );
    }

    #[test]
    fn magnet_rejects_metadata_with_a_different_info_hash() {
        let magnet = MagnetLink {
            info_hash: [0; 20],
            display_name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            select_only: None,
        };

        assert_eq!(
            magnet
                .metainfo_from_metadata(b"de")
                .unwrap_err()
                .to_string(),
            "metadata does not match the magnet info hash"
        );
    }

    #[test]
    fn magnet_merges_explicit_and_tracker_peers_without_duplicates() {
        let magnet = MagnetLink {
            info_hash: [0; 20],
            display_name: None,
            trackers: Vec::new(),
            peers: vec![
                MagnetPeer {
                    host: "seed.example".to_string(),
                    port: 6881,
                },
                MagnetPeer {
                    host: "explicit.example".to_string(),
                    port: 6882,
                },
            ],
            select_only: None,
        };
        let tracker_peers = vec![
            PeerInfo {
                peer_id: Some([7; 20]),
                ip: "seed.example".to_string(),
                port: 6881,
            },
            PeerInfo {
                peer_id: None,
                ip: "192.0.2.1".to_string(),
                port: 6883,
            },
        ];

        assert_eq!(
            magnet.peer_candidates(&tracker_peers),
            vec![
                PeerInfo {
                    peer_id: Some([7; 20]),
                    ip: "seed.example".to_string(),
                    port: 6881,
                },
                PeerInfo {
                    peer_id: None,
                    ip: "explicit.example".to_string(),
                    port: 6882,
                },
                PeerInfo {
                    peer_id: None,
                    ip: "192.0.2.1".to_string(),
                    port: 6883,
                },
            ]
        );
    }

    #[test]
    fn magnet_peer_candidates_work_without_tracker_results() {
        let magnet = MagnetLink {
            info_hash: [0; 20],
            display_name: None,
            trackers: Vec::new(),
            peers: vec![MagnetPeer {
                host: "seed.example".to_string(),
                port: 6881,
            }],
            select_only: None,
        };

        assert_eq!(
            magnet.peer_candidates(&[]),
            vec![PeerInfo {
                peer_id: None,
                ip: "seed.example".to_string(),
                port: 6881,
            }]
        );
    }

    #[test]
    fn magnet_tracker_tiers_skip_unsupported_schemes_without_reordering_supported_entries() {
        let magnet = MagnetLink {
            info_hash: [1; 20],
            display_name: None,
            trackers: vec![
                "https://tracker.example/private/announce?token=secret".to_owned(),
                "wss://tracker.example/socket?passkey=secret".to_owned(),
                "udp://tracker.example:6969/announce".to_owned(),
            ],
            peers: Vec::new(),
            select_only: None,
        };

        assert_eq!(
            magnet.tracker_tiers(),
            [
                vec!["https://tracker.example/private/announce?token=secret".to_owned()],
                vec!["wss://tracker.example/socket?passkey=secret".to_owned()],
                vec!["udp://tracker.example:6969/announce".to_owned()],
            ]
        );
    }

    struct RecordingTrackerClient {
        urls: Arc<Mutex<Vec<Url>>>,
        response: Vec<u8>,
    }

    struct EmptyThenPendingTrackerClient {
        calls: std::sync::atomic::AtomicUsize,
    }

    struct PendingTrackerClient {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct DeadlineWinnerTrackerClient;

    impl TrackerHttpClient for EmptyThenPendingTrackerClient {
        async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            if self
                .calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                == 0
            {
                Ok(b"d8:intervali60e5:peers0:e".to_vec())
            } else {
                std::future::pending().await
            }
        }
    }

    impl TrackerHttpClient for PendingTrackerClient {
        async fn get(&self, _url: Url) -> Result<Vec<u8>, Box<dyn Error>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            std::future::pending().await
        }
    }

    impl TrackerHttpClient for DeadlineWinnerTrackerClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            let tracker_index = url
                .host_str()
                .and_then(|host| host.strip_prefix("tracker-"))
                .and_then(|host| host.strip_suffix(".example"))
                .and_then(|index| index.parse::<usize>().ok())
                .expect("test tracker host must contain its index");
            async move {
                if tracker_index == 97 {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    return Ok([
                        b"d8:intervali60e5:peers6:".as_slice(),
                        &[192, 0, 2, 97, 0x1a, 0xe1],
                        b"e",
                    ]
                    .concat());
                }
                std::future::pending().await
            }
        }
    }

    impl TrackerHttpClient for RecordingTrackerClient {
        fn get(&self, url: Url) -> impl Future<Output = Result<Vec<u8>, Box<dyn Error>>> + Send {
            self.urls.lock().unwrap().push(url);
            let response = self.response.clone();
            async move { Ok(response) }
        }
    }

    #[tokio::test]
    async fn magnet_announces_started_with_unknown_bytes_left() {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let manager = TrackerManager::with_client(RecordingTrackerClient {
            urls: Arc::clone(&urls),
            response: [
                b"d8:intervali60e5:peers6:".as_slice(),
                &[192, 0, 2, 1, 0x1a, 0xe1],
                b"e",
            ]
            .concat(),
        });
        let magnet = MagnetLink {
            info_hash: [1; 20],
            display_name: None,
            trackers: vec!["http://tracker.example/announce".to_string()],
            peers: Vec::new(),
            select_only: None,
        };

        let announce = magnet
            .announce_trackers(&manager, [2; 20], 6881)
            .await
            .unwrap();

        assert_eq!(announce.selected_tracker, "http://tracker.example/announce");
        assert!(
            announce
                .started_trackers
                .contains("http://tracker.example/announce")
        );
        let TrackerResponse::Success(success) = announce.response else {
            panic!("expected successful tracker response");
        };
        assert_eq!(
            success.peers,
            vec![PeerInfo {
                peer_id: None,
                ip: "192.0.2.1".to_string(),
                port: 6881,
            }]
        );
        let request_url = urls.lock().unwrap()[0].to_string();
        assert!(request_url.contains("event=started"));
        assert!(request_url.contains("left=1"));
        assert!(request_url.contains("port=6881"));
    }

    #[tokio::test]
    async fn magnet_tracker_announce_requires_at_least_one_tracker() {
        let manager = TrackerManager::with_client(RecordingTrackerClient {
            urls: Arc::new(Mutex::new(Vec::new())),
            response: Vec::new(),
        });
        let magnet = MagnetLink {
            info_hash: [0; 20],
            display_name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            select_only: None,
        };

        assert_eq!(
            magnet
                .announce_trackers(&manager, [0; 20], 6881)
                .await
                .unwrap_err()
                .to_string(),
            "torrent has no tracker URL"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn magnet_tracker_endpoint_budget_preserves_original_empty_success() {
        let manager = TrackerManager::with_client(EmptyThenPendingTrackerClient {
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let first = "http://empty.example/announce".to_owned();
        let magnet = MagnetLink {
            info_hash: [0; 20],
            display_name: None,
            trackers: vec![first.clone(), "http://pending.example/announce".to_owned()],
            peers: Vec::new(),
            select_only: None,
        };

        let announce = magnet
            .announce_trackers(&manager, [0; 20], 6881)
            .await
            .unwrap();

        assert_eq!(announce.selected_tracker, first);
        assert!(announce.started_trackers.contains(&first));
        let TrackerResponse::Success(response) = announce.response else {
            panic!("empty tracker success should survive endpoint timeouts")
        };
        assert!(response.peers.is_empty());
        assert_eq!(response.interval, 60);
    }

    #[tokio::test(start_paused = true)]
    async fn magnet_tracker_bootstrap_keeps_twenty_second_total_budget() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let manager = TrackerManager::with_client(PendingTrackerClient {
            calls: Arc::clone(&calls),
        });
        let magnet = MagnetLink {
            info_hash: [0; 20],
            display_name: None,
            trackers: (1..=128)
                .map(|index| format!("http://tracker-{index}.example/announce"))
                .collect(),
            peers: Vec::new(),
            select_only: None,
        };
        let began = tokio::time::Instant::now();

        let error = magnet
            .announce_trackers(&manager, [0; 20], 6881)
            .await
            .unwrap_err()
            .to_string();

        assert_eq!(began.elapsed(), MAGNET_TRACKER_BOOTSTRAP_BUDGET);
        assert_eq!(
            error,
            "magnet tracker bootstrap exceeded its 20 second budget"
        );
        assert!(
            calls.load(std::sync::atomic::Ordering::SeqCst) >= 96,
            "the bounded window should keep advancing through late candidates"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn magnet_tracker_result_ready_at_total_deadline_wins_biased_select() {
        let manager = TrackerManager::with_client(DeadlineWinnerTrackerClient);
        let magnet = MagnetLink {
            info_hash: [0; 20],
            display_name: None,
            trackers: (1..=112)
                .map(|index| format!("http://tracker-{index}.example/announce"))
                .collect(),
            peers: Vec::new(),
            select_only: None,
        };
        let began = tokio::time::Instant::now();

        let announce = magnet
            .announce_trackers(&manager, [0; 20], 6881)
            .await
            .unwrap();

        assert_eq!(began.elapsed(), MAGNET_TRACKER_BOOTSTRAP_BUDGET);
        assert_eq!(
            announce.selected_tracker,
            "http://tracker-97.example/announce"
        );
        let TrackerResponse::Success(success) = announce.response else {
            panic!("deadline winner must return a successful response")
        };
        assert_eq!(success.peers.len(), 1);
    }

    #[test]
    fn v2_magnet_parses_sha256_multihash_and_exposes_truncated_wire_hash() {
        let digest = core::array::from_fn::<_, 32, _>(|index| index as u8);
        let uri = format!(
            "magnet:?xt=urn:btmh:1220{}&dn=v2&tr=http%3A%2F%2Ftracker.example%2Fannounce&x.pe=192.0.2.1%3A6881",
            hex::encode(digest)
        );

        let MagnetDocument::V2(magnet) = MagnetDocument::parse(&uri).unwrap() else {
            panic!("expected a pure v2 magnet")
        };
        assert_eq!(magnet.info_hash, digest);
        assert_eq!(magnet.wire_info_hash(), digest[..20]);
        assert_eq!(magnet.display_name.as_deref(), Some("v2"));
        assert_eq!(magnet.trackers, vec!["http://tracker.example/announce"]);
        assert_eq!(magnet.peers[0].host, "192.0.2.1");
        assert_eq!(magnet.peers[0].port, 6881);
    }

    #[test]
    fn v2_magnet_peer_candidates_drop_non_connectable_endpoints() {
        let magnet = V2MagnetLink {
            info_hash: [1; 32],
            display_name: None,
            trackers: Vec::new(),
            peers: vec![
                MagnetPeer {
                    host: "0.0.0.0".to_owned(),
                    port: 6881,
                },
                MagnetPeer {
                    host: "peer.example".to_owned(),
                    port: 6881,
                },
            ],
        };

        assert_eq!(
            magnet.peer_candidates(&[
                PeerInfo {
                    peer_id: None,
                    ip: "ff02::1".to_owned(),
                    port: 6881,
                },
                PeerInfo {
                    peer_id: Some([7; 20]),
                    ip: "127.0.0.1".to_owned(),
                    port: 6882,
                },
            ]),
            [
                PeerInfo {
                    peer_id: None,
                    ip: "peer.example".to_owned(),
                    port: 6881,
                },
                PeerInfo {
                    peer_id: Some([7; 20]),
                    ip: "127.0.0.1".to_owned(),
                    port: 6882,
                },
            ]
        );
    }

    #[test]
    fn v2_magnet_rejects_wrong_multihash_code_length_and_digest() {
        for topic in [
            format!("1320{}", "00".repeat(32)),
            format!("121f{}", "00".repeat(31)),
            format!("1220{}zz", "00".repeat(31)),
        ] {
            assert!(
                V2MagnetLink::parse(&format!("magnet:?xt=urn:btmh:{topic}")).is_err(),
                "accepted invalid multihash {topic}"
            );
        }
    }

    #[test]
    fn magnet_document_keeps_both_identities_for_hybrid_topic_set() {
        let v1 = "11".repeat(20);
        let v2 = "22".repeat(32);
        let uri = format!("magnet:?xt=urn:btih:{v1}&xt=urn:btmh:1220{v2}");

        let MagnetDocument::Hybrid { v1, v2 } = MagnetDocument::parse(&uri).unwrap() else {
            panic!("expected hybrid magnet identities")
        };
        assert_eq!(v1.info_hash, [0x11; 20]);
        assert_eq!(v2.info_hash, [0x22; 32]);
        assert_eq!(v2.wire_info_hash(), [0x22; 20]);
    }
}
