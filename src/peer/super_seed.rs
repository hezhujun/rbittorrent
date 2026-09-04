use std::collections::BTreeMap;
use std::error::Error;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SuperSeedScheduler {
    piece_count: usize,
    peers: BTreeMap<u64, Vec<bool>>,
    assignments: BTreeMap<u64, usize>,
    reveal_counts: Vec<usize>,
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
}

#[cfg(test)]
mod tests {
    use super::SuperSeedScheduler;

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
}
