use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::time::Duration;
use tokio::time::Instant;

use sha1::{Digest, Sha1};
use url::Url;

use crate::bencode::BencodeValue;
use crate::peer::message::PeerMessage;
use crate::tracker::tracker_manager::TrackerAttemptFailure;

pub const LT_TEX_EXTENSION_ID: u8 = 3;
pub const MAX_TEX_TRACKERS: usize = 256;
pub const MAX_TEX_TRACKER_URL_BYTES: usize = 2 * 1024;
pub const MAX_TEX_CANDIDATES: usize = 4 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TexMessage {
    pub added: Vec<String>,
}

#[derive(Debug, Default)]
pub struct TexTrackerState {
    verified: BTreeSet<String>,
    candidates: BTreeMap<String, Candidate>,
    next_generation: u64,
}

#[derive(Debug)]
struct Candidate {
    sources: BTreeSet<u64>,
    generation: u64,
    failures: u32,
    due: Instant,
}

/// A failed request must not delay a newly introduced copy of the same URL.
pub(crate) struct TexProbe {
    pub(crate) url: String,
    generation: u64,
}

impl TexTrackerState {
    pub fn new<'a>(verified: impl IntoIterator<Item = &'a str>) -> Self {
        let verified = verified
            .into_iter()
            .filter_map(|tracker| normalize_tracker_url(tracker).ok())
            .collect();
        Self {
            verified,
            ..Self::default()
        }
    }

    pub fn verified_trackers(&self) -> Vec<String> {
        self.verified.iter().cloned().collect()
    }

    pub fn candidate_trackers(&self) -> Vec<String> {
        self.candidates.keys().cloned().collect()
    }

    // Each torrent has a single serial TEX probe owner. Select the oldest due
    // candidate so an early URL cannot starve later ones on repeated failures.
    pub(super) fn next_probe(&self) -> Option<TexProbe> {
        let now = Instant::now();
        self.candidates
            .iter()
            .filter(|(_, candidate)| candidate.due <= now)
            .min_by_key(|(_, candidate)| candidate.due)
            .map(|(url, candidate)| TexProbe {
                url: url.clone(),
                generation: candidate.generation,
            })
    }

    pub(super) fn defer(&mut self, probe: &TexProbe, failure: TrackerAttemptFailure) {
        let Some(candidate) = self.candidates.get_mut(&probe.url) else {
            return;
        };
        if candidate.generation != probe.generation {
            return;
        }
        let delay = match failure {
            TrackerAttemptFailure::Failed => {
                candidate.failures = candidate.failures.saturating_add(1);
                crate::tracker::registry::retry_delay(candidate.failures)
            }
            // Health cooldown and local admission waits are not remote failures.
            TrackerAttemptFailure::Deferred => 1,
        };
        candidate.due = Instant::now() + Duration::from_secs(delay);
    }

    pub fn receive(&mut self, session_id: u64, message: TexMessage) {
        for tracker in message.added {
            if self.verified.contains(&tracker) {
                continue;
            }
            if let Some(candidate) = self.candidates.get_mut(&tracker) {
                candidate.sources.insert(session_id);
            } else if self.candidates.len() < MAX_TEX_CANDIDATES {
                self.next_generation += 1;
                self.candidates.insert(
                    tracker,
                    Candidate {
                        sources: BTreeSet::from([session_id]),
                        generation: self.next_generation,
                        failures: 0,
                        due: Instant::now(),
                    },
                );
            }
        }
    }

    pub fn record_announce_success(&mut self, tracker: &str) -> Result<bool, Box<dyn Error>> {
        let tracker = normalize_tracker_url(tracker)?;
        self.candidates.remove(&tracker);
        Ok(self.verified.insert(tracker))
    }

    pub fn remove_session(&mut self, session_id: u64) {
        self.candidates.retain(|_, candidate| {
            candidate.sources.remove(&session_id);
            !candidate.sources.is_empty()
        });
    }

    pub fn tracker_hash(&self) -> [u8; 20] {
        tracker_list_hash(self.verified.iter().map(String::as_str))
    }
}

pub fn tracker_list_hash<'a>(trackers: impl IntoIterator<Item = &'a str>) -> [u8; 20] {
    let trackers = trackers
        .into_iter()
        .filter_map(|tracker| normalize_tracker_url(tracker).ok())
        .collect::<BTreeSet<_>>();
    let mut hasher = Sha1::new();
    for tracker in trackers {
        hasher.update(tracker.as_bytes());
    }
    hasher.finalize().into()
}

pub fn normalize_tracker_url(candidate: &str) -> Result<String, Box<dyn Error>> {
    if candidate.len() > MAX_TEX_TRACKER_URL_BYTES {
        return Err("TEX tracker URL exceeds the size limit".into());
    }
    let mut parsed = Url::parse(candidate)?;
    if parsed.host().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
        || !matches!(parsed.scheme(), "http" | "https" | "udp")
        || (parsed.scheme() == "udp" && parsed.port().is_none())
    {
        return Err("TEX tracker URL is invalid".into());
    }
    let normalized_host = parsed
        .host_str()
        .expect("validated tracker URL has a host")
        .to_ascii_lowercase();
    parsed.set_host(Some(&normalized_host))?;
    Ok(normalize_percent_encoding(parsed.as_ref()))
}

impl TexMessage {
    pub fn encode(&self, extension_id: u8) -> Result<PeerMessage, Box<dyn Error>> {
        let added = validate_added(&self.added)?;
        let payload = BencodeValue::Dict(BTreeMap::from([(
            b"added".to_vec(),
            BencodeValue::List(
                added
                    .into_iter()
                    .map(|tracker| BencodeValue::String(tracker.into_bytes()))
                    .collect(),
            ),
        )]))
        .encode();
        Ok(PeerMessage::Extended {
            extension_id,
            payload,
        })
    }

    pub fn decode(message: &PeerMessage, local_extension_id: u8) -> Result<Self, Box<dyn Error>> {
        let PeerMessage::Extended {
            extension_id,
            payload,
        } = message
        else {
            return Err("expected extended peer message".into());
        };
        if *extension_id != local_extension_id {
            return Err("TEX message uses a different extension id".into());
        }
        let BencodeValue::Dict(mut fields) = BencodeValue::decode(payload)? else {
            return Err("TEX message payload must be a dictionary".into());
        };
        let Some(BencodeValue::List(added)) = fields.remove(b"added".as_slice()) else {
            return Err("TEX added must be a list".into());
        };
        let added = added
            .into_iter()
            .map(|tracker| {
                let BencodeValue::String(tracker) = tracker else {
                    return Err("TEX added entries must be byte strings".into());
                };
                let tracker =
                    String::from_utf8(tracker).map_err(|_| "TEX tracker URL must be UTF-8")?;
                Ok(tracker)
            })
            .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
        Ok(Self {
            added: validate_added(&added)?,
        })
    }
}

fn validate_added(added: &[String]) -> Result<Vec<String>, Box<dyn Error>> {
    if added.is_empty() {
        return Err("TEX message must add at least one tracker".into());
    }
    if added.len() > MAX_TEX_TRACKERS {
        return Err("TEX message adds too many trackers".into());
    }
    let normalized = added
        .iter()
        .map(|tracker| normalize_tracker_url(tracker))
        .collect::<Result<Vec<_>, _>>()?;
    if normalized.iter().collect::<BTreeSet<_>>().len() != normalized.len() {
        return Err("TEX added trackers must not contain duplicates".into());
    }
    Ok(normalized)
}

fn normalize_percent_encoding(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut normalized = String::with_capacity(value.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let (Some(high), Some(low)) =
                (hex_value(bytes[index + 1]), hex_value(bytes[index + 2]))
        {
            let decoded = high * 16 + low;
            if is_rfc2396_unreserved(decoded) {
                normalized.push(char::from(decoded));
            } else {
                normalized.push('%');
                normalized.push(char::from(bytes[index + 1].to_ascii_lowercase()));
                normalized.push(char::from(bytes[index + 2].to_ascii_lowercase()));
            }
            index += 3;
            continue;
        }
        normalized.push(char::from(bytes[index]));
        index += 1;
    }
    normalized
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn is_rfc2396_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')'
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn add_candidate(state: &mut TexTrackerState, id: u64, tracker: &str) {
        state.receive(
            id,
            TexMessage {
                added: vec![tracker.to_owned()],
            },
        );
    }

    #[tokio::test(start_paused = true)]
    async fn tex_backoff_is_capped_and_skips_cooling_candidates() {
        let mut state = TexTrackerState::default();
        let url = "https://a.example/announce";
        add_candidate(&mut state, 1, url);
        for seconds in [60, 300, 900, 3600, 3600] {
            let probe = state.next_probe().unwrap();
            assert_eq!(probe.url, url);
            state.defer(&probe, TrackerAttemptFailure::Failed);
            add_candidate(&mut state, 2, url);
            tokio::time::advance(Duration::from_secs(seconds - 1)).await;
            assert!(state.next_probe().is_none());
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        let probe = state.next_probe().unwrap();
        state.defer(&probe, TrackerAttemptFailure::Failed);
        add_candidate(&mut state, 3, "https://b.example/announce");
        assert_eq!(
            state.next_probe().unwrap().url,
            "https://b.example/announce"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn tex_retry_follows_source_lifetime_and_ignores_stale_failures() {
        let mut state = TexTrackerState::default();
        let url = "https://tex.example/announce";
        add_candidate(&mut state, 1, url);
        add_candidate(&mut state, 2, url);
        let old = state.next_probe().unwrap();
        state.defer(&old, TrackerAttemptFailure::Failed);
        state.remove_session(1);
        assert!(state.next_probe().is_none());
        state.remove_session(2);
        assert!(state.candidate_trackers().is_empty());
        add_candidate(&mut state, 3, url);
        state.defer(&old, TrackerAttemptFailure::Failed);
        let probe = state.next_probe().unwrap();
        state.defer(&probe, TrackerAttemptFailure::Deferred);
        assert!(state.next_probe().is_none());
        tokio::time::advance(Duration::from_secs(1)).await;
        let probe = state.next_probe().unwrap();
        state.defer(&probe, TrackerAttemptFailure::Failed);
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(state.next_probe().is_some());
        assert!(state.record_announce_success(url).unwrap());
        state.defer(&probe, TrackerAttemptFailure::Failed);
        assert!(state.next_probe().is_none());
        assert!(state.candidate_trackers().is_empty());
    }

    #[test]
    fn tracker_hash_normalizes_sorts_and_concatenates_urls() {
        let trackers = [
            "HTTP://TRACKER.EXAMPLE/%7Eannounce?token=%FF",
            "udp://B.example:80/announce",
        ];
        assert_eq!(
            normalize_tracker_url(trackers[0]).unwrap(),
            "http://tracker.example/~announce?token=%ff"
        );
        assert_eq!(
            normalize_tracker_url(trackers[1]).unwrap(),
            "udp://b.example:80/announce"
        );

        let expected: [u8; 20] =
            Sha1::digest(b"http://tracker.example/~announce?token=%ffudp://b.example:80/announce")
                .into();
        assert_eq!(tracker_list_hash(trackers), expected);
    }

    #[test]
    fn tex_message_round_trips_normalized_trackers() {
        let message = TexMessage {
            added: vec!["HTTP://TRACKER.EXAMPLE/%61nnounce".to_owned()],
        };

        let encoded = message.encode(9).unwrap();

        assert_eq!(
            TexMessage::decode(&encoded, 9).unwrap(),
            TexMessage {
                added: vec!["http://tracker.example/announce".to_owned()],
            }
        );
    }

    #[test]
    fn tex_message_rejects_wrong_id_invalid_urls_duplicates_and_empty_lists() {
        let valid = PeerMessage::Extended {
            extension_id: 9,
            payload: b"d5:addedl31:http://tracker.example/announceee".to_vec(),
        };
        assert_eq!(
            TexMessage::decode(&valid, 8).unwrap_err().to_string(),
            "TEX message uses a different extension id"
        );

        for (payload, expected) in [
            (
                b"d5:addedlee".as_slice(),
                "TEX message must add at least one tracker",
            ),
            (
                b"d5:addedli1eee".as_slice(),
                "TEX added entries must be byte strings",
            ),
            (
                b"d5:addedl13:not-a-trackeree".as_slice(),
                "relative URL without a base",
            ),
        ] {
            let message = PeerMessage::Extended {
                extension_id: 9,
                payload: payload.to_vec(),
            };
            assert_eq!(
                TexMessage::decode(&message, 9).unwrap_err().to_string(),
                expected
            );
        }

        assert_eq!(
            TexMessage {
                added: vec![
                    "HTTP://tracker.example/announce".to_owned(),
                    "http://TRACKER.EXAMPLE/announce".to_owned(),
                ],
            }
            .encode(9)
            .unwrap_err()
            .to_string(),
            "TEX added trackers must not contain duplicates"
        );
    }

    #[test]
    fn received_trackers_remain_candidates_until_a_successful_announce() {
        let static_tracker = "https://static.example/announce";
        let received_tracker = "HTTP://TEX.EXAMPLE/%61nnounce";
        let mut state = TexTrackerState::new([static_tracker]);

        state.receive(
            7,
            TexMessage {
                added: vec![normalize_tracker_url(received_tracker).unwrap()],
            },
        );

        assert_eq!(state.verified_trackers(), vec![static_tracker]);
        assert_eq!(
            state.candidate_trackers(),
            vec!["http://tex.example/announce"]
        );
        assert!(state.record_announce_success(received_tracker).unwrap());
        assert!(state.candidate_trackers().is_empty());
        assert_eq!(
            state.verified_trackers(),
            vec![
                "http://tex.example/announce".to_owned(),
                static_tracker.to_owned(),
            ]
        );
    }

    #[test]
    fn candidate_lifetime_tracks_all_contributing_sessions() {
        let tracker = "https://tex.example/announce".to_owned();
        let mut state = TexTrackerState::default();
        for session_id in [10, 20] {
            state.receive(
                session_id,
                TexMessage {
                    added: vec![tracker.clone()],
                },
            );
        }

        state.remove_session(10);
        assert_eq!(state.candidate_trackers(), vec![tracker.clone()]);
        state.remove_session(20);
        assert!(state.candidate_trackers().is_empty());
    }

    #[test]
    fn tracker_hash_only_contains_verified_trackers() {
        let verified = "https://verified.example/announce";
        let mut state = TexTrackerState::new([verified]);
        state.receive(
            1,
            TexMessage {
                added: vec!["https://candidate.example/announce".to_owned()],
            },
        );

        assert_eq!(state.tracker_hash(), tracker_list_hash([verified]));
    }

    #[test]
    fn candidate_pool_is_bounded_but_existing_candidate_accepts_another_source() {
        let mut state = TexTrackerState::default();
        for index in 0..MAX_TEX_CANDIDATES {
            state.receive(
                1,
                TexMessage {
                    added: vec![format!("https://tracker-{index}.example/announce")],
                },
            );
        }
        let existing = "https://tracker-0.example/announce".to_owned();
        state.receive(
            2,
            TexMessage {
                added: vec![
                    existing.clone(),
                    "https://overflow.example/announce".to_owned(),
                ],
            },
        );

        assert_eq!(state.candidate_trackers().len(), MAX_TEX_CANDIDATES);
        assert!(
            !state
                .candidate_trackers()
                .contains(&"https://overflow.example/announce".to_owned())
        );
        state.remove_session(1);
        assert_eq!(state.candidate_trackers(), vec![existing]);
    }
}
