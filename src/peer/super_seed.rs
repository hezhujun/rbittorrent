use std::collections::BTreeMap;
use std::error::Error;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SuperSeedScheduler {
    piece_count: usize,
    peers: BTreeMap<u64, Vec<bool>>,
    assignments: BTreeMap<u64, usize>,
    reveal_counts: Vec<usize>,
}

#[derive(Debug)]
pub struct SuperSeedRegistry {
    scheduler: SuperSeedScheduler,
    assignments: BTreeMap<u64, tokio::sync::watch::Sender<Option<u32>>>,
}

impl SuperSeedScheduler {
    pub fn new(piece_count: usize) -> Self {
        Self {
            piece_count,
            peers: BTreeMap::new(),
            assignments: BTreeMap::new(),
            reveal_counts: vec![0; piece_count],
        }
    }

    pub fn update_peer(
        &mut self,
        peer_id: u64,
        availability: &[bool],
    ) -> Result<(), Box<dyn Error>> {
        if availability.len() != self.piece_count {
            return Err("super-seed availability length does not match piece count".into());
        }
        self.peers.insert(peer_id, availability.to_vec());
        Ok(())
    }

    pub fn remove_peer(&mut self, peer_id: u64) {
        self.peers.remove(&peer_id);
        self.assignments.remove(&peer_id);
    }

    pub fn mark_revealed(&mut self, piece_index: usize) -> Result<(), Box<dyn Error>> {
        let count = self
            .reveal_counts
            .get_mut(piece_index)
            .ok_or("super-seed piece index is out of range")?;
        *count = count
            .checked_add(1)
            .ok_or("super-seed reveal count overflow")?;
        Ok(())
    }

    pub fn assign_next(&mut self, peer_id: u64) -> Result<Option<usize>, Box<dyn Error>> {
        let peer = self
            .peers
            .get(&peer_id)
            .ok_or("super-seed peer is not registered")?;
        if let Some(&piece_index) = self.assignments.get(&peer_id) {
            let recipient_has_piece = peer[piece_index];
            let propagated = self
                .peers
                .iter()
                .any(|(other_id, pieces)| *other_id != peer_id && pieces[piece_index]);
            if !recipient_has_piece || !propagated {
                return Ok(None);
            }
            self.assignments.remove(&peer_id);
        }

        let peer = &self.peers[&peer_id];
        let piece_index = (0..self.piece_count)
            .filter(|&index| !peer[index] && self.reveal_counts[index] == 0)
            .min()
            .or_else(|| {
                (0..self.piece_count)
                    .filter(|&index| !peer[index])
                    .min_by_key(|&index| {
                        let copies = self.peers.values().filter(|pieces| pieces[index]).count();
                        (copies, self.reveal_counts[index], index)
                    })
            });
        let Some(piece_index) = piece_index else {
            return Ok(None);
        };
        self.mark_revealed(piece_index)?;
        self.assignments.insert(peer_id, piece_index);
        Ok(Some(piece_index))
    }

    fn assignment(&self, peer_id: u64) -> Option<usize> {
        self.assignments.get(&peer_id).copied()
    }
}

impl SuperSeedRegistry {
    pub fn new(piece_count: usize) -> Self {
        Self {
            scheduler: SuperSeedScheduler::new(piece_count),
            assignments: BTreeMap::new(),
        }
    }

    pub fn register(
        &mut self,
        peer_id: u64,
        availability: &[bool],
    ) -> Result<tokio::sync::watch::Receiver<Option<u32>>, Box<dyn Error>> {
        if self.assignments.contains_key(&peer_id) {
            return Err("super-seed peer is already registered".into());
        }
        self.scheduler.update_peer(peer_id, availability)?;
        let assignment = self
            .scheduler
            .assign_next(peer_id)?
            .map(u32::try_from)
            .transpose()?;
        let (sender, receiver) = tokio::sync::watch::channel(assignment);
        self.assignments.insert(peer_id, sender);
        Ok(receiver)
    }

    pub fn update_peer(
        &mut self,
        peer_id: u64,
        availability: &[bool],
    ) -> Result<(), Box<dyn Error>> {
        if !self.assignments.contains_key(&peer_id) {
            return Err("super-seed peer is not registered".into());
        }
        self.scheduler.update_peer(peer_id, availability)?;
        let peer_ids = self.assignments.keys().copied().collect::<Vec<_>>();
        for peer_id in peer_ids {
            self.scheduler.assign_next(peer_id)?;
            let assignment = self
                .scheduler
                .assignment(peer_id)
                .map(u32::try_from)
                .transpose()?;
            let sender = &self.assignments[&peer_id];
            if *sender.borrow() != assignment {
                sender.send_replace(assignment);
            }
        }
        Ok(())
    }

    pub fn unregister(&mut self, peer_id: u64) {
        self.assignments.remove(&peer_id);
        self.scheduler.remove_peer(peer_id);
    }
}

#[cfg(test)]
mod tests {
    use super::{SuperSeedRegistry, SuperSeedScheduler};

    #[test]
    fn assigns_unrevealed_pieces_before_reusing_rare_pieces() {
        let mut scheduler = SuperSeedScheduler::new(2);
        scheduler.update_peer(10, &[false, false]).unwrap();
        scheduler.update_peer(20, &[false, false]).unwrap();

        assert_eq!(scheduler.assign_next(10).unwrap(), Some(0));
        assert_eq!(scheduler.assign_next(20).unwrap(), Some(1));
        assert_eq!(scheduler.assign_next(10).unwrap(), None);
    }

    #[test]
    fn recipient_have_waits_for_propagation_to_another_peer() {
        let mut scheduler = SuperSeedScheduler::new(2);
        scheduler.update_peer(10, &[false, false]).unwrap();
        scheduler.update_peer(20, &[false, false]).unwrap();
        assert_eq!(scheduler.assign_next(10).unwrap(), Some(0));

        scheduler.update_peer(10, &[true, false]).unwrap();
        assert_eq!(scheduler.assign_next(10).unwrap(), None);

        scheduler.update_peer(20, &[true, false]).unwrap();
        assert_eq!(scheduler.assign_next(10).unwrap(), Some(1));
    }

    #[test]
    fn reused_piece_is_rarest_and_skips_what_peer_already_has() {
        let mut scheduler = SuperSeedScheduler::new(2);
        scheduler.update_peer(10, &[true, false]).unwrap();
        scheduler.update_peer(20, &[true, false]).unwrap();
        scheduler.mark_revealed(0).unwrap();
        scheduler.mark_revealed(1).unwrap();

        assert_eq!(scheduler.assign_next(10).unwrap(), Some(1));
    }

    #[test]
    fn invalid_snapshot_or_piece_does_not_change_state() {
        let mut scheduler = SuperSeedScheduler::new(2);
        assert_eq!(
            scheduler.update_peer(10, &[false]).unwrap_err().to_string(),
            "super-seed availability length does not match piece count"
        );
        assert_eq!(
            scheduler.mark_revealed(2).unwrap_err().to_string(),
            "super-seed piece index is out of range"
        );

        scheduler.update_peer(10, &[false, false]).unwrap();
        assert_eq!(scheduler.assign_next(10).unwrap(), Some(0));
    }

    #[test]
    fn removing_peer_withdraws_propagation_and_stale_assignment() {
        let mut scheduler = SuperSeedScheduler::new(2);
        scheduler.update_peer(10, &[false, false]).unwrap();
        scheduler.update_peer(20, &[false, false]).unwrap();
        assert_eq!(scheduler.assign_next(10).unwrap(), Some(0));
        scheduler.update_peer(10, &[true, false]).unwrap();
        scheduler.update_peer(20, &[true, false]).unwrap();

        scheduler.remove_peer(20);
        assert_eq!(scheduler.assign_next(10).unwrap(), None);
        scheduler.remove_peer(10);
        scheduler.remove_peer(10);
        scheduler.update_peer(10, &[false, false]).unwrap();
        assert_eq!(scheduler.assign_next(10).unwrap(), Some(1));
    }

    #[test]
    fn registry_notifies_original_peer_only_after_observed_propagation() {
        let mut registry = SuperSeedRegistry::new(2);
        let mut first = registry.register(10, &[false, false]).unwrap();
        let second = registry.register(20, &[false, false]).unwrap();
        assert_eq!(*first.borrow_and_update(), Some(0));
        assert_eq!(*second.borrow(), Some(1));

        registry.update_peer(10, &[true, false]).unwrap();
        assert!(!first.has_changed().unwrap());
        registry.update_peer(20, &[true, false]).unwrap();
        assert!(first.has_changed().unwrap());
        assert_eq!(*first.borrow_and_update(), Some(1));

        registry.unregister(10);
        registry.unregister(10);
        assert!(first.has_changed().is_err());
    }
}
