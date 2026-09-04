use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;

#[derive(Debug)]
struct UploadSlotEntry {
    interested: bool,
    snubbed: bool,
    downloaded_bytes: u64,
    target: tokio::sync::watch::Sender<bool>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct UploadSlotCandidate {
    pub session_id: u64,
    pub interested: bool,
    pub snubbed: bool,
    pub downloaded_bytes: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct UploadSlotSelection {
    pub regular: Vec<u64>,
    pub optimistic: Option<u64>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum UploadSlotMode {
    Downloading,
    Seeding,
}

#[derive(Debug)]
pub struct UploadSlotSelector {
    regular_slot_count: usize,
    last_optimistic: Option<u64>,
    seeding_offset: usize,
    last_seeding_regular: Vec<u64>,
}

impl UploadSlotSelector {
    pub fn new(regular_slot_count: usize) -> Result<Self, Box<dyn Error>> {
        if regular_slot_count == 0 {
            return Err("regular upload slot count must be positive".into());
        }
        Ok(Self {
            regular_slot_count,
            last_optimistic: None,
            seeding_offset: 0,
            last_seeding_regular: Vec::new(),
        })
    }

    pub fn select(&mut self, candidates: &[UploadSlotCandidate]) -> UploadSlotSelection {
        self.select_for_mode(candidates, UploadSlotMode::Downloading)
    }

    pub fn select_for_mode(
        &mut self,
        candidates: &[UploadSlotCandidate],
        mode: UploadSlotMode,
    ) -> UploadSlotSelection {
        match mode {
            UploadSlotMode::Downloading => self.select_with_optimistic_rotation(candidates, true),
            UploadSlotMode::Seeding => self.select_seeding(candidates, true, true),
        }
    }

    fn reset_mode_state(&mut self) {
        self.last_optimistic = None;
        self.seeding_offset = 0;
        self.last_seeding_regular.clear();
    }

    fn select_seeding(
        &mut self,
        candidates: &[UploadSlotCandidate],
        rotate_regular: bool,
        rotate_optimistic: bool,
    ) -> UploadSlotSelection {
        let mut interested = candidates
            .iter()
            .filter(|candidate| candidate.interested)
            .map(|candidate| candidate.session_id)
            .collect::<Vec<_>>();
        interested.sort_unstable();
        if interested.is_empty() {
            self.seeding_offset = 0;
            self.last_seeding_regular.clear();
            self.last_optimistic = None;
            return UploadSlotSelection {
                regular: Vec::new(),
                optimistic: None,
            };
        }

        self.seeding_offset %= interested.len();
        let regular_count = self.regular_slot_count.min(interested.len());
        let mut regular = if rotate_regular {
            Vec::new()
        } else {
            self.last_seeding_regular
                .iter()
                .copied()
                .filter(|session_id| interested.contains(session_id))
                .take(regular_count)
                .collect::<Vec<_>>()
        };
        let mut visited = 0;
        while regular.len() < regular_count && visited < interested.len() {
            let session_id = interested[(self.seeding_offset + visited) % interested.len()];
            if !regular.contains(&session_id) {
                regular.push(session_id);
            }
            visited += 1;
        }
        if rotate_regular {
            self.seeding_offset = (self.seeding_offset + regular_count) % interested.len();
        }
        self.last_seeding_regular.clone_from(&regular);
        let regular_ids = regular.iter().copied().collect::<BTreeSet<_>>();
        let optimistic_candidates = interested
            .into_iter()
            .filter(|session_id| !regular_ids.contains(session_id))
            .collect::<Vec<_>>();
        let optimistic = if rotate_optimistic {
            self.last_optimistic
                .and_then(|previous| {
                    optimistic_candidates
                        .iter()
                        .copied()
                        .find(|session_id| *session_id > previous)
                })
                .or_else(|| optimistic_candidates.first().copied())
        } else {
            self.last_optimistic
                .filter(|previous| optimistic_candidates.contains(previous))
                .or_else(|| optimistic_candidates.first().copied())
        };
        self.last_optimistic = optimistic;

        UploadSlotSelection {
            regular,
            optimistic,
        }
    }

    fn select_with_optimistic_rotation(
        &mut self,
        candidates: &[UploadSlotCandidate],
        rotate_optimistic: bool,
    ) -> UploadSlotSelection {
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
            .filter(|candidate| !candidate.snubbed)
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
        let optimistic = if rotate_optimistic {
            self.last_optimistic
                .and_then(|previous| {
                    optimistic_candidates
                        .iter()
                        .copied()
                        .find(|session_id| *session_id > previous)
                })
                .or_else(|| optimistic_candidates.first().copied())
        } else {
            self.last_optimistic
                .filter(|previous| optimistic_candidates.contains(previous))
                .or_else(|| optimistic_candidates.first().copied())
        };
        self.last_optimistic = optimistic;

        UploadSlotSelection {
            regular,
            optimistic,
        }
    }
}

#[derive(Debug)]
pub struct UploadSlotRegistry {
    selector: UploadSlotSelector,
    entries: BTreeMap<u64, UploadSlotEntry>,
    regular_ticks: u64,
    mode: UploadSlotMode,
}

impl UploadSlotRegistry {
    pub fn new(regular_slot_count: usize) -> Result<Self, Box<dyn Error>> {
        Ok(Self {
            selector: UploadSlotSelector::new(regular_slot_count)?,
            entries: BTreeMap::new(),
            regular_ticks: 0,
            mode: UploadSlotMode::Downloading,
        })
    }

    pub fn register(
        &mut self,
        session_id: u64,
    ) -> Result<tokio::sync::watch::Receiver<bool>, Box<dyn Error>> {
        if self.entries.contains_key(&session_id) {
            return Err("upload slot session is already registered".into());
        }
        let (target, receiver) = tokio::sync::watch::channel(false);
        self.entries.insert(
            session_id,
            UploadSlotEntry {
                interested: false,
                snubbed: false,
                downloaded_bytes: 0,
                target,
            },
        );
        Ok(receiver)
    }

    pub fn unregister(&mut self, session_id: u64) {
        self.entries.remove(&session_id);
        self.apply_selection(false, false);
    }

    pub fn update_interest(
        &mut self,
        session_id: u64,
        interested: bool,
    ) -> Result<(), Box<dyn Error>> {
        self.entries
            .get_mut(&session_id)
            .ok_or("upload slot session is not registered")?
            .interested = interested;
        self.apply_selection(false, false);
        Ok(())
    }

    pub fn update_snubbed(&mut self, session_id: u64, snubbed: bool) -> Result<(), Box<dyn Error>> {
        let entry = self
            .entries
            .get_mut(&session_id)
            .ok_or("upload slot session is not registered")?;
        if entry.snubbed == snubbed {
            return Ok(());
        }
        entry.snubbed = snubbed;
        self.apply_selection(false, false);
        Ok(())
    }

    pub fn record_downloaded_bytes(
        &mut self,
        session_id: u64,
        bytes: u64,
    ) -> Result<(), Box<dyn Error>> {
        let entry = self
            .entries
            .get_mut(&session_id)
            .ok_or("upload slot session is not registered")?;
        entry.downloaded_bytes = entry
            .downloaded_bytes
            .checked_add(bytes)
            .ok_or("upload slot downloaded byte count overflow")?;
        Ok(())
    }

    pub fn set_mode(&mut self, mode: UploadSlotMode) {
        if self.mode == mode {
            return;
        }
        self.mode = mode;
        self.regular_ticks = 0;
        self.selector.reset_mode_state();
        for entry in self.entries.values_mut() {
            entry.downloaded_bytes = 0;
        }
        self.apply_selection(matches!(mode, UploadSlotMode::Seeding), true);
    }

    #[cfg(test)]
    pub fn interested_count(&self) -> usize {
        self.entries
            .values()
            .filter(|entry| entry.interested)
            .count()
    }

    #[cfg(test)]
    pub fn selected_session_ids(&self) -> Vec<u64> {
        self.entries
            .iter()
            .filter(|(_, entry)| *entry.target.borrow())
            .map(|(session_id, _)| *session_id)
            .collect()
    }

    pub fn tick(&mut self) {
        self.regular_ticks = self.regular_ticks.saturating_add(1);
        let rotate_optimistic = self.regular_ticks.is_multiple_of(3);
        self.apply_selection(
            matches!(self.mode, UploadSlotMode::Seeding),
            rotate_optimistic,
        );
        for entry in self.entries.values_mut() {
            entry.downloaded_bytes = 0;
        }
    }

    fn apply_selection(&mut self, rotate_regular: bool, rotate_optimistic: bool) {
        let candidates = self
            .entries
            .iter()
            .map(|(session_id, entry)| UploadSlotCandidate {
                session_id: *session_id,
                interested: entry.interested,
                snubbed: entry.snubbed,
                downloaded_bytes: entry.downloaded_bytes,
            })
            .collect::<Vec<_>>();
        let selection = match self.mode {
            UploadSlotMode::Downloading => self
                .selector
                .select_with_optimistic_rotation(&candidates, rotate_optimistic),
            UploadSlotMode::Seeding => {
                self.selector
                    .select_seeding(&candidates, rotate_regular, rotate_optimistic)
            }
        };
        let selected = selection
            .regular
            .into_iter()
            .chain(selection.optimistic)
            .collect::<BTreeSet<_>>();
        for (session_id, entry) in &self.entries {
            let selected = selected.contains(session_id);
            if *entry.target.borrow() != selected {
                entry.target.send_replace(selected);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{UploadSlotCandidate, UploadSlotMode, UploadSlotSelection, UploadSlotSelector};

    fn candidate(session_id: u64, interested: bool, downloaded_bytes: u64) -> UploadSlotCandidate {
        UploadSlotCandidate {
            session_id,
            interested,
            snubbed: false,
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
    fn snubbed_peer_loses_regular_slot_but_remains_an_optimistic_candidate() {
        let mut selector = UploadSlotSelector::new(1).unwrap();
        let mut snubbed = candidate(1, true, 100);
        snubbed.snubbed = true;

        assert_eq!(
            selector.select(&[snubbed, candidate(2, true, 10)]),
            UploadSlotSelection {
                regular: vec![2],
                optimistic: Some(1),
            }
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

    #[test]
    fn registry_updates_targets_rotates_every_third_tick_and_cleans_up() {
        let mut registry = super::UploadSlotRegistry::new(1).unwrap();
        let first = registry.register(1).unwrap();
        let second = registry.register(2).unwrap();
        let third = registry.register(3).unwrap();
        for session_id in 1..=3 {
            registry.update_interest(session_id, true).unwrap();
        }
        registry.record_downloaded_bytes(1, 30).unwrap();
        registry.record_downloaded_bytes(2, 20).unwrap();

        registry.tick();
        assert!(*first.borrow());
        assert!(*second.borrow());
        assert!(!*third.borrow());
        registry.record_downloaded_bytes(1, 30).unwrap();
        registry.record_downloaded_bytes(2, 20).unwrap();
        registry.tick();
        assert!(*second.borrow());
        registry.record_downloaded_bytes(1, 30).unwrap();
        registry.record_downloaded_bytes(2, 20).unwrap();
        registry.tick();
        assert!(*first.borrow());
        assert!(!*second.borrow());
        assert!(*third.borrow());

        registry.unregister(1);
        assert!(*second.borrow());
        registry.unregister(2);
        registry.unregister(3);
        assert!(first.has_changed().is_err());
    }

    #[test]
    fn registry_rejects_unknown_and_duplicate_sessions_transactionally() {
        let mut registry = super::UploadSlotRegistry::new(1).unwrap();
        let receiver = registry.register(7).unwrap();

        assert!(registry.register(7).is_err());
        assert!(registry.update_interest(8, true).is_err());
        assert!(registry.update_snubbed(8, true).is_err());
        assert!(registry.record_downloaded_bytes(8, 1).is_err());
        assert!(!*receiver.borrow());
    }

    #[test]
    fn registry_reselects_immediately_when_peer_becomes_snubbed_or_recovers() {
        let mut registry = super::UploadSlotRegistry::new(1).unwrap();
        let first = registry.register(1).unwrap();
        let second = registry.register(2).unwrap();
        registry.update_interest(1, true).unwrap();
        registry.update_interest(2, true).unwrap();
        registry.record_downloaded_bytes(1, 100).unwrap();
        registry.record_downloaded_bytes(2, 10).unwrap();
        registry.tick();
        assert!(*first.borrow());

        registry.update_snubbed(1, true).unwrap();
        assert!(*first.borrow(), "snubbed peer keeps the optimistic slot");
        assert!(*second.borrow(), "healthy peer takes the regular slot");

        registry.update_snubbed(1, false).unwrap();
        assert!(*first.borrow());
        assert!(
            *second.borrow(),
            "existing optimistic choice remains stable"
        );
    }

    #[test]
    fn unchanged_snub_state_does_not_wake_session_watchers() {
        let mut registry = super::UploadSlotRegistry::new(1).unwrap();
        let receiver = registry.register(1).unwrap();

        registry.update_snubbed(1, false).unwrap();
        assert!(!receiver.has_changed().unwrap());
    }

    #[test]
    fn seeding_mode_rotates_regular_slots_instead_of_ranking_download_contribution() {
        let mut selector = UploadSlotSelector::new(2).unwrap();
        let candidates = [
            candidate(1, true, 1_000),
            candidate(2, true, 900),
            candidate(3, true, 0),
            candidate(4, true, 0),
            candidate(5, false, 0),
        ];

        assert_eq!(
            selector.select_for_mode(&candidates, UploadSlotMode::Seeding),
            UploadSlotSelection {
                regular: vec![1, 2],
                optimistic: Some(3),
            }
        );
        assert_eq!(
            selector.select_for_mode(&candidates, UploadSlotMode::Seeding),
            UploadSlotSelection {
                regular: vec![3, 4],
                optimistic: Some(1),
            }
        );
        assert_eq!(
            selector.select_for_mode(&candidates, UploadSlotMode::Seeding),
            UploadSlotSelection {
                regular: vec![1, 2],
                optimistic: Some(3),
            }
        );
    }

    #[test]
    fn downloading_mode_keeps_tit_for_tat_contribution_order() {
        let mut selector = UploadSlotSelector::new(2).unwrap();

        assert_eq!(
            selector
                .select_for_mode(
                    &[
                        candidate(1, true, 10),
                        candidate(2, true, 30),
                        candidate(3, true, 20),
                    ],
                    UploadSlotMode::Downloading,
                )
                .regular,
            vec![2, 3]
        );
    }

    #[test]
    fn registry_switches_to_seeding_and_rotates_only_on_ticks() {
        let mut registry = super::UploadSlotRegistry::new(1).unwrap();
        let first = registry.register(1).unwrap();
        let second = registry.register(2).unwrap();
        let third = registry.register(3).unwrap();
        for session_id in 1..=3 {
            registry.update_interest(session_id, true).unwrap();
        }
        registry.record_downloaded_bytes(3, 100).unwrap();
        registry.tick();
        assert!(!*first.borrow());
        assert!(*second.borrow());
        assert!(*third.borrow());

        registry.set_mode(UploadSlotMode::Seeding);
        assert!(*first.borrow());
        assert!(*second.borrow());
        assert!(!*third.borrow());
        registry.update_interest(3, true).unwrap();
        assert!(*first.borrow());
        assert!(*second.borrow());
        assert!(!*third.borrow());

        registry.tick();
        assert!(*first.borrow());
        assert!(*second.borrow());
        assert!(!*third.borrow());
        registry.tick();
        assert!(*first.borrow());
        assert!(!*second.borrow());
        assert!(*third.borrow());
    }

    #[test]
    fn changing_modes_clears_stale_download_contribution() {
        let mut registry = super::UploadSlotRegistry::new(1).unwrap();
        let first = registry.register(1).unwrap();
        let second = registry.register(2).unwrap();
        let third = registry.register(3).unwrap();
        for session_id in 1..=3 {
            registry.update_interest(session_id, true).unwrap();
        }
        registry.record_downloaded_bytes(3, 100).unwrap();

        registry.set_mode(UploadSlotMode::Seeding);
        registry.set_mode(UploadSlotMode::Downloading);
        registry.tick();

        assert!(*first.borrow());
        assert!(*second.borrow());
        assert!(!*third.borrow());
    }
}
