use std::collections::{HashMap, HashSet};
use std::error::Error;

use sha1::{Digest, Sha1};
use url::{Host, Url};

use crate::bencode::BencodeValue;
use crate::bittorrent_value::BittorrentValue;
use crate::metainfo::{Metainfo, MetainfoContent};
use crate::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
use crate::tracker::response::PeerInfo;
use crate::tracker::response::TrackerResponse;
use crate::tracker::tracker_manager::{TrackerHttpClient, TrackerManager};

const BITTORRENT_V1_TOPIC_PREFIX: &str = "urn:btih:";
const BASE32_ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MagnetLink {
    pub info_hash: [u8; 20],
    pub display_name: Option<String>,
    pub trackers: Vec<String>,
    pub peers: Vec<MagnetPeer>,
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

impl MagnetLink {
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

        Ok(Self {
            info_hash,
            display_name,
            trackers,
            peers,
        })
    }

    pub fn metainfo_from_metadata(&self, raw_info: &[u8]) -> Result<Metainfo, Box<dyn Error>> {
        let actual_info_hash: [u8; 20] = Sha1::digest(raw_info).into();
        if actual_info_hash != self.info_hash {
            return Err("metadata does not match the magnet info hash".into());
        }
        let info =
            MetainfoContent::try_from(BittorrentValue::from(BencodeValue::decode(raw_info)?))?;
        let announce = self.trackers.first().cloned().unwrap_or_default();
        let announce_list = (self.trackers.len() > 1).then(|| {
            self.trackers
                .iter()
                .cloned()
                .map(|tracker| vec![tracker])
                .collect()
        });
        Ok(Metainfo {
            announce,
            announce_list,
            info,
        })
    }

    pub fn peer_candidates(&self, tracker_peers: &[PeerInfo]) -> Vec<PeerInfo> {
        let mut candidates = Vec::<PeerInfo>::new();
        let mut positions = HashMap::<(String, u16), usize>::new();
        let explicit_peers = self.peers.iter().map(|peer| PeerInfo {
            peer_id: None,
            ip: peer.host.clone(),
            port: peer.port,
        });

        for candidate in explicit_peers.chain(tracker_peers.iter().cloned()) {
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
        let mut tracker_tiers = self
            .trackers
            .iter()
            .cloned()
            .map(|tracker| vec![tracker])
            .collect::<Vec<_>>();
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
        let (selected_tracker, response) = tracker_manager
            .request_tiers(&mut tracker_tiers, &request, &mut started_trackers)
            .await?;
        Ok(MagnetTrackerAnnounce {
            tracker_tiers,
            started_trackers,
            selected_tracker,
            response,
        })
    }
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

    struct RecordingTrackerClient {
        urls: Arc<Mutex<Vec<Url>>>,
        response: Vec<u8>,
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
}
