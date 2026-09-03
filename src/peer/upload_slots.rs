use std::collections::BTreeSet;
use std::error::Error;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct UploadSlotCandidate {
    pub session_id: u64,
    pub interested: bool,
    pub downloaded_bytes: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct UploadSlotSelection {
    pub regular: Vec<u64>,
    pub optimistic: Option<u64>,
}

#[derive(Debug)]
pub struct UploadSlotSelector {
    regular_slot_count: usize,
    last_optimistic: Option<u64>,
}

impl UploadSlotSelector {
    pub fn new(regular_slot_count: usize) -> Result<Self, Box<dyn Error>> {
        if regular_slot_count == 0 {
            return Err("regular upload slot count must be positive".into());
        }
        Ok(Self {
            regular_slot_count,
            last_optimistic: None,
        })
    }

    pub fn select(&mut self, candidates: &[UploadSlotCandidate]) -> UploadSlotSelection {
        let mut interested = candidates
            .iter()
            .filter(|candidate| candidate.interested)
            .copied()
            .collect::<Vec<_>>();
        interested.sort_by_key(|candidate| {
            (
                std::cmp::Reverse(candidate.downloaded_bytes),
                candidate.session_id,
            )
        });
        let regular = interested
            .iter()
            .take(self.regular_slot_count)
            .map(|candidate| candidate.session_id)
            .collect::<Vec<_>>();
        let regular_ids = regular.iter().copied().collect::<BTreeSet<_>>();
        let mut optimistic_candidates = interested
            .into_iter()
            .map(|candidate| candidate.session_id)
            .filter(|session_id| !regular_ids.contains(session_id))
            .collect::<Vec<_>>();
        optimistic_candidates.sort_unstable();
        let optimistic = self
            .last_optimistic
            .and_then(|previous| {
                optimistic_candidates
                    .iter()
                    .copied()
                    .find(|session_id| *session_id > previous)
            })
            .or_else(|| optimistic_candidates.first().copied());
        self.last_optimistic = optimistic;

        UploadSlotSelection {
            regular,
            optimistic,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{UploadSlotCandidate, UploadSlotSelection, UploadSlotSelector};

    fn candidate(session_id: u64, interested: bool, downloaded_bytes: u64) -> UploadSlotCandidate {
        UploadSlotCandidate {
            session_id,
            interested,
            downloaded_bytes,
        }
    }

    #[test]
    fn regular_slots_prefer_recent_contributors_and_ignore_uninterested_peers() {
        let mut selector = UploadSlotSelector::new(2).unwrap();

        assert_eq!(
            selector.select(&[
                candidate(3, true, 20),
                candidate(1, true, 30),
                candidate(2, false, 100),
                candidate(4, true, 10),
            ]),
            UploadSlotSelection {
                regular: vec![1, 3],
                optimistic: Some(4),
            }
        );
    }

    #[test]
    fn regular_slot_ties_are_broken_by_session_id() {
        let mut selector = UploadSlotSelector::new(2).unwrap();

        assert_eq!(
            selector
                .select(&[
                    candidate(7, true, 10),
                    candidate(3, true, 10),
                    candidate(5, true, 10),
                ])
                .regular,
            vec![3, 5]
        );
    }

    #[test]
    fn optimistic_slot_rotates_through_peers_outside_regular_slots() {
        let mut selector = UploadSlotSelector::new(1).unwrap();
        let candidates = [
            candidate(1, true, 30),
            candidate(2, true, 20),
            candidate(3, true, 10),
        ];

        assert_eq!(selector.select(&candidates).optimistic, Some(2));
        assert_eq!(selector.select(&candidates).optimistic, Some(3));
        assert_eq!(selector.select(&candidates).optimistic, Some(2));
    }

    #[test]
    fn selector_handles_fewer_candidates_than_slots() {
        let mut selector = UploadSlotSelector::new(4).unwrap();

        assert_eq!(
            selector.select(&[candidate(8, true, 0)]),
            UploadSlotSelection {
                regular: vec![8],
                optimistic: None,
            }
        );
        assert_eq!(
            selector.select(&[candidate(8, false, 100)]),
            UploadSlotSelection {
                regular: Vec::new(),
                optimistic: None,
            }
        );
    }

    #[test]
    fn selector_rejects_zero_regular_slots() {
        assert!(UploadSlotSelector::new(0).is_err());
    }
}
