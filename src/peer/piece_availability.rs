use std::collections::{BTreeMap, HashSet};
use std::error::Error;

pub fn encode_bitfield(pieces: &[bool]) -> Vec<u8> {
    let mut bytes = vec![0; pieces.len().div_ceil(8)];
    for (piece_index, has_piece) in pieces.iter().enumerate() {
        if *has_piece {
            bytes[piece_index / 8] |= 0x80_u8 >> (piece_index % 8);
        }
    }
    bytes
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PeerPieceAvailability {
    pieces: Vec<bool>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct PieceAvailabilityCounts {
    counts: Vec<usize>,
    peers: BTreeMap<u64, PeerPieceAvailability>,
}

impl PieceAvailabilityCounts {
    pub(crate) fn new(piece_count: usize) -> Self {
        Self {
            counts: vec![0; piece_count],
            peers: BTreeMap::new(),
        }
    }

    pub(crate) fn peer_count(&self) -> usize {
        self.peers.len()
    }

    pub(crate) fn update_peer(
        &mut self,
        peer_id: u64,
        availability: &PeerPieceAvailability,
    ) -> Result<(), Box<dyn Error>> {
        if availability.pieces.len() != self.counts.len() {
            return Err("peer availability and count lengths must match".into());
        }
        let previous = self.peers.get(&peer_id);
        let mut updated_counts = self.counts.clone();
        for (index, has_piece) in availability.pieces.iter().copied().enumerate() {
            let previously_had_piece = previous.is_some_and(|peer| peer.pieces[index]);
            match (previously_had_piece, has_piece) {
                (false, true) => {
                    updated_counts[index] = updated_counts[index]
                        .checked_add(1)
                        .ok_or("piece availability count overflow")?;
                }
                (true, false) => updated_counts[index] -= 1,
                _ => {}
            }
        }
        self.counts = updated_counts;
        self.peers.insert(peer_id, availability.clone());
        Ok(())
    }

    pub(crate) fn remove_peer(&mut self, peer_id: u64) {
        if let Some(peer) = self.peers.remove(&peer_id) {
            for (count, has_piece) in self.counts.iter_mut().zip(peer.pieces) {
                if has_piece {
                    *count -= 1;
                }
            }
        }
    }

    pub(crate) fn counts(&self) -> &[usize] {
        &self.counts
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PieceClaims {
    completed: Vec<bool>,
    claimed: Vec<bool>,
    endgame_claimed: Vec<bool>,
}

impl PieceClaims {
    pub fn new(completed: &[bool]) -> Self {
        Self {
            completed: completed.to_vec(),
            claimed: vec![false; completed.len()],
            endgame_claimed: vec![false; completed.len()],
        }
    }

    pub fn claim_next(
        &mut self,
        peer: &PeerPieceAvailability,
    ) -> Result<Option<usize>, Box<dyn Error>> {
        self.claim_next_selected(peer, &vec![true; self.completed.len()])
    }

    pub fn claim_next_selected(
        &mut self,
        peer: &PeerPieceAvailability,
        selected: &[bool],
    ) -> Result<Option<usize>, Box<dyn Error>> {
        if peer.pieces.len() != self.completed.len() {
            return Err("piece claim and peer piece counts must match".into());
        }
        if selected.len() != self.completed.len() {
            return Err("selected and completed piece counts must match".into());
        }
        let next = (0..self.completed.len()).find(|piece_index| {
            selected[*piece_index]
                && peer.pieces[*piece_index]
                && !self.completed[*piece_index]
                && !self.claimed[*piece_index]
        });
        if let Some(piece_index) = next {
            self.claimed[piece_index] = true;
        }
        Ok(next)
    }

    pub(crate) fn claim_selected(
        &mut self,
        peer: &PeerPieceAvailability,
        selected: &[bool],
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<usize>, Box<dyn Error>> {
        match peer_copies {
            Some(peer_copies) => self.claim_rarest_selected(peer, selected, peer_copies),
            None => self.claim_next_selected(peer, selected),
        }
    }

    pub(crate) fn claim_piece_selected(
        &mut self,
        piece_index: usize,
        peer: &PeerPieceAvailability,
        selected: &[bool],
    ) -> Result<bool, Box<dyn Error>> {
        if peer.pieces.len() != self.completed.len() {
            return Err("piece claim and peer piece counts must match".into());
        }
        if selected.len() != self.completed.len() {
            return Err("selected and completed piece counts must match".into());
        }
        let eligible = piece_index < self.completed.len()
            && selected[piece_index]
            && peer.pieces[piece_index]
            && !self.completed[piece_index]
            && !self.claimed[piece_index];
        if eligible {
            self.claimed[piece_index] = true;
        }
        Ok(eligible)
    }

    /// Claims the least replicated eligible piece, using its index to break ties.
    /// `peer_copies` counts known peers with each piece, including `peer` itself.
    /// The caller must provide a snapshot consistent with this peer's availability.
    pub fn claim_rarest_selected(
        &mut self,
        peer: &PeerPieceAvailability,
        selected: &[bool],
        peer_copies: &[usize],
    ) -> Result<Option<usize>, Box<dyn Error>> {
        if peer.pieces.len() != self.completed.len() {
            return Err("piece claim and peer piece counts must match".into());
        }
        if selected.len() != self.completed.len() {
            return Err("selected and completed piece counts must match".into());
        }
        if peer_copies.len() != self.completed.len() {
            return Err("availability and completed piece counts must match".into());
        }
        if peer
            .pieces
            .iter()
            .zip(peer_copies)
            .any(|(has_piece, copies)| *has_piece && *copies == 0)
        {
            return Err("available peer piece must have a nonzero copy count".into());
        }

        let next = (0..self.completed.len())
            .filter(|&index| {
                selected[index]
                    && peer.pieces[index]
                    && !self.completed[index]
                    && !self.claimed[index]
            })
            .min_by_key(|&index| (peer_copies[index], index));
        if let Some(index) = next {
            self.claimed[index] = true;
        }
        Ok(next)
    }

    pub fn claim_endgame_selected(
        &mut self,
        peer: &PeerPieceAvailability,
        selected: &[bool],
        peer_copies: &[usize],
    ) -> Result<Option<usize>, Box<dyn Error>> {
        if peer.pieces.len() != self.completed.len() {
            return Err("piece claim and peer piece counts must match".into());
        }
        if selected.len() != self.completed.len() {
            return Err("selected and completed piece counts must match".into());
        }
        if peer_copies.len() != self.completed.len() {
            return Err("availability and completed piece counts must match".into());
        }
        if peer
            .pieces
            .iter()
            .zip(peer_copies)
            .any(|(has_piece, copies)| *has_piece && *copies == 0)
        {
            return Err("available peer piece must have a nonzero copy count".into());
        }
        let all_selected_in_flight = (0..self.completed.len())
            .all(|index| !selected[index] || self.completed[index] || self.claimed[index]);
        if !all_selected_in_flight {
            return Ok(None);
        }

        let next = (0..self.completed.len())
            .filter(|&index| {
                selected[index]
                    && peer.pieces[index]
                    && !self.completed[index]
                    && self.claimed[index]
                    && !self.endgame_claimed[index]
            })
            .min_by_key(|&index| (peer_copies[index], index));
        if let Some(index) = next {
            self.endgame_claimed[index] = true;
        }
        Ok(next)
    }

    pub fn claim_count(&self, piece_index: usize) -> Option<usize> {
        self.claimed
            .get(piece_index)
            .map(|claimed| usize::from(*claimed) + usize::from(self.endgame_claimed[piece_index]))
    }

    pub fn release(&mut self, piece_index: usize) -> Result<(), Box<dyn Error>> {
        let claimed = self
            .claimed
            .get_mut(piece_index)
            .ok_or("piece claim index is out of range")?;
        if !*claimed {
            return Err("piece is not claimed".into());
        }
        if self.endgame_claimed[piece_index] {
            self.endgame_claimed[piece_index] = false;
        } else {
            *claimed = false;
        }
        Ok(())
    }

    pub fn complete(&mut self, piece_index: usize) -> Result<(), Box<dyn Error>> {
        let claimed = self
            .claimed
            .get_mut(piece_index)
            .ok_or("piece claim index is out of range")?;
        if !*claimed {
            return Err("piece is not claimed".into());
        }
        *claimed = false;
        self.endgame_claimed[piece_index] = false;
        self.completed[piece_index] = true;
        Ok(())
    }
}

impl PeerPieceAvailability {
    pub fn new(piece_count: usize) -> Self {
        Self {
            pieces: vec![false; piece_count],
        }
    }

    pub fn apply_bitfield(&mut self, bytes: &[u8]) -> Result<(), Box<dyn Error>> {
        let expected_length = self.pieces.len().div_ceil(8);
        if bytes.len() != expected_length {
            return Err("bitfield length does not match piece count".into());
        }

        let used_bits_in_last_byte = self.pieces.len() % 8;
        if used_bits_in_last_byte != 0 {
            let unused_bits = 8 - used_bits_in_last_byte;
            let unused_bits_mask = (1_u8 << unused_bits) - 1;
            if bytes.last().copied().unwrap_or_default() & unused_bits_mask != 0 {
                return Err("bitfield unused bits must be zero".into());
            }
        }

        let pieces = (0..self.pieces.len())
            .map(|piece_index| {
                let byte = bytes[piece_index / 8];
                let mask = 0x80_u8 >> (piece_index % 8);
                byte & mask != 0
            })
            .collect();
        self.pieces = pieces;

        Ok(())
    }

    pub fn apply_have_all(&mut self) {
        self.pieces.fill(true);
    }

    pub fn apply_have_none(&mut self) {
        self.pieces.fill(false);
    }

    pub fn has_piece(&self, piece_index: usize) -> bool {
        self.pieces.get(piece_index).copied().unwrap_or(false)
    }

    pub fn piece_count(&self) -> usize {
        self.pieces.len()
    }

    pub(crate) fn pieces(&self) -> &[bool] {
        &self.pieces
    }

    pub fn retain_piece_indexes(&mut self, allowed: &HashSet<u32>) {
        for (index, piece) in self.pieces.iter_mut().enumerate() {
            if !u32::try_from(index)
                .ok()
                .is_some_and(|index| allowed.contains(&index))
            {
                *piece = false;
            }
        }
    }

    pub fn apply_have(&mut self, piece_index: u32) -> Result<(), Box<dyn Error>> {
        let piece_index = usize::try_from(piece_index)?;
        let piece = self
            .pieces
            .get_mut(piece_index)
            .ok_or("have piece index is out of range")?;
        *piece = true;
        Ok(())
    }

    pub fn mark_piece_unusable(&mut self, piece_index: u32) -> Result<(), Box<dyn Error>> {
        let piece_index = usize::try_from(piece_index)?;
        let piece = self
            .pieces
            .get_mut(piece_index)
            .ok_or("rejected piece index is out of range")?;
        *piece = false;
        Ok(())
    }

    pub fn select_next_piece(
        &self,
        local_pieces: &[bool],
    ) -> Result<Option<usize>, Box<dyn Error>> {
        self.select_next_selected_piece(local_pieces, &vec![true; local_pieces.len()])
    }

    pub fn select_next_selected_piece(
        &self,
        local_pieces: &[bool],
        selected_pieces: &[bool],
    ) -> Result<Option<usize>, Box<dyn Error>> {
        if local_pieces.len() != self.pieces.len() {
            return Err("local and peer piece counts must match".into());
        }
        if selected_pieces.len() != self.pieces.len() {
            return Err("selected and peer piece counts must match".into());
        }

        Ok(self
            .pieces
            .iter()
            .zip(local_pieces)
            .zip(selected_pieces)
            .position(|((peer_has_piece, local_has_piece), selected)| {
                *selected && *peer_has_piece && !*local_has_piece
            }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_local_pieces_from_high_bits_and_zeroes_unused_bits() {
        assert_eq!(
            encode_bitfield(&[
                true, false, true, false, false, false, false, true, false, true
            ]),
            vec![0b1010_0001, 0b0100_0000]
        );
    }

    #[test]
    fn bitfield_maps_high_bits_to_piece_indexes() {
        let mut availability = PeerPieceAvailability::new(10);

        availability
            .apply_bitfield(&[0b1010_0001, 0b0100_0000])
            .unwrap();

        assert!(availability.has_piece(0));
        assert!(!availability.has_piece(1));
        assert!(availability.has_piece(2));
        assert!(availability.has_piece(7));
        assert!(!availability.has_piece(8));
        assert!(availability.has_piece(9));
        assert!(!availability.has_piece(10));
    }

    #[test]
    fn bitfield_rejects_wrong_length_and_nonzero_unused_bits_without_updating() {
        let mut availability = PeerPieceAvailability::new(10);

        assert_eq!(
            availability
                .apply_bitfield(&[0xff])
                .unwrap_err()
                .to_string(),
            "bitfield length does not match piece count"
        );
        assert_eq!(
            availability
                .apply_bitfield(&[0xff, 0b0100_0001])
                .unwrap_err()
                .to_string(),
            "bitfield unused bits must be zero"
        );
        assert!(!availability.has_piece(0));
        assert!(!availability.has_piece(9));
    }

    #[test]
    fn have_marks_one_peer_piece_as_available() {
        let mut availability = PeerPieceAvailability::new(3);

        availability.apply_have(1).unwrap();

        assert!(!availability.has_piece(0));
        assert!(availability.has_piece(1));
        assert!(!availability.has_piece(2));
    }

    #[test]
    fn have_all_and_have_none_replace_the_complete_availability_snapshot() {
        let mut availability = PeerPieceAvailability::new(3);

        availability.apply_have_all();
        assert!((0..3).all(|index| availability.has_piece(index)));

        availability.apply_have_none();
        assert!((0..3).all(|index| !availability.has_piece(index)));
    }

    #[test]
    fn have_rejects_out_of_range_piece_without_updating() {
        let mut availability = PeerPieceAvailability::new(3);

        let result = availability.apply_have(3);

        assert_eq!(
            result.unwrap_err().to_string(),
            "have piece index is out of range"
        );
        assert!(!availability.has_piece(0));
        assert!(!availability.has_piece(1));
        assert!(!availability.has_piece(2));
    }

    #[test]
    fn availability_counts_replace_peer_snapshots_without_double_counting() {
        let mut counts = PieceAvailabilityCounts::new(3);
        let mut first = PeerPieceAvailability::new(3);
        first.apply_bitfield(&[0b1100_0000]).unwrap();
        counts.update_peer(7, &first).unwrap();
        counts.update_peer(7, &first).unwrap();
        assert_eq!(counts.counts(), &[1, 1, 0]);

        first.apply_have(2).unwrap();
        counts.update_peer(7, &first).unwrap();
        let mut second = PeerPieceAvailability::new(3);
        second.apply_bitfield(&[0b1010_0000]).unwrap();
        counts.update_peer(8, &second).unwrap();
        assert_eq!(counts.counts(), &[2, 1, 2]);
    }

    #[test]
    fn availability_counts_remove_each_peer_once() {
        let mut counts = PieceAvailabilityCounts::new(2);
        let mut peer = PeerPieceAvailability::new(2);
        peer.apply_bitfield(&[0b1100_0000]).unwrap();
        counts.update_peer(4, &peer).unwrap();

        counts.remove_peer(4);
        counts.remove_peer(4);
        assert_eq!(counts.counts(), &[0, 0]);
    }

    #[test]
    fn availability_counts_reject_wrong_piece_count_without_mutation() {
        let mut counts = PieceAvailabilityCounts::new(2);
        let peer = PeerPieceAvailability::new(1);

        assert_eq!(
            counts.update_peer(1, &peer).unwrap_err().to_string(),
            "peer availability and count lengths must match"
        );
        assert_eq!(counts.counts(), &[0, 0]);
    }

    #[test]
    fn selects_lowest_piece_that_peer_has_and_local_lacks() {
        let mut availability = PeerPieceAvailability::new(5);
        availability.apply_bitfield(&[0b0111_0000]).unwrap();

        assert_eq!(
            availability
                .select_next_piece(&[false, true, false, false, false])
                .unwrap(),
            Some(2)
        );
        assert_eq!(
            availability
                .select_next_piece(&[false, true, true, true, false])
                .unwrap(),
            None
        );
    }

    #[test]
    fn piece_selection_rejects_mismatched_piece_counts() {
        let availability = PeerPieceAvailability::new(3);

        let result = availability.select_next_piece(&[false; 2]);

        assert_eq!(
            result.unwrap_err().to_string(),
            "local and peer piece counts must match"
        );
    }

    #[test]
    fn rarest_claim_prefers_fewer_copies_and_breaks_ties_by_index() {
        let mut peer = PeerPieceAvailability::new(3);
        peer.apply_bitfield(&[0b1110_0000]).unwrap();
        let mut claims = PieceClaims::new(&[false; 3]);
        let copies = [5, 1, 1];

        assert_eq!(
            claims
                .claim_rarest_selected(&peer, &[true; 3], &copies)
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            claims
                .claim_rarest_selected(&peer, &[true; 3], &copies)
                .unwrap(),
            Some(2)
        );
        claims.release(1).unwrap();
        assert_eq!(
            claims
                .claim_rarest_selected(&peer, &[true; 3], &copies)
                .unwrap(),
            Some(1)
        );
        claims.complete(1).unwrap();
        assert_eq!(
            claims
                .claim_rarest_selected(&peer, &[true; 3], &copies)
                .unwrap(),
            Some(0)
        );
        assert_eq!(
            claims
                .claim_rarest_selected(&peer, &[true; 3], &copies)
                .unwrap(),
            None
        );
    }

    #[test]
    fn rarest_claim_filters_unavailable_unselected_completed_and_claimed_pieces() {
        let mut peer = PeerPieceAvailability::new(5);
        peer.apply_bitfield(&[0b0111_1000]).unwrap();
        let mut claims = PieceClaims::new(&[false, false, true, false, false]);
        assert_eq!(
            claims
                .claim_next_selected(&peer, &[false, false, false, true, false])
                .unwrap(),
            Some(3)
        );

        assert_eq!(
            claims
                .claim_rarest_selected(&peer, &[true, false, true, true, true], &[0, 1, 1, 1, 9])
                .unwrap(),
            Some(4)
        );
        assert_eq!(
            claims
                .claim_rarest_selected(&peer, &[true, false, true, true, true], &[0, 1, 1, 1, 9])
                .unwrap(),
            None
        );
    }

    #[test]
    fn rarest_claim_rejects_invalid_snapshots_without_mutating_claims() {
        let mut peer = PeerPieceAvailability::new(2);
        peer.apply_bitfield(&[0b1100_0000]).unwrap();
        let mut claims = PieceClaims::new(&[false; 2]);
        let before = claims.clone();

        for (selected, copies) in [
            (&[true][..], &[1, 1][..]),
            (&[true, true][..], &[1][..]),
            (&[true, true][..], &[1, 0][..]),
        ] {
            assert!(
                claims
                    .claim_rarest_selected(&peer, selected, copies)
                    .is_err()
            );
            assert_eq!(claims, before);
        }
        assert!(
            claims
                .claim_rarest_selected(&PeerPieceAvailability::new(1), &[true; 2], &[1; 2])
                .is_err()
        );
        assert_eq!(claims, before);
    }

    #[test]
    fn rarest_claim_handles_empty_torrents_and_peers_without_pieces() {
        let mut claims = PieceClaims::new(&[]);
        assert_eq!(
            claims
                .claim_rarest_selected(&PeerPieceAvailability::new(0), &[], &[])
                .unwrap(),
            None
        );
        let mut claims = PieceClaims::new(&[false; 2]);
        assert_eq!(
            claims
                .claim_rarest_selected(&PeerPieceAvailability::new(2), &[true; 2], &[0; 2])
                .unwrap(),
            None
        );
    }

    #[test]
    fn endgame_claim_starts_only_after_all_selected_pieces_are_claimed() {
        let mut peer = PeerPieceAvailability::new(3);
        peer.apply_bitfield(&[0b1110_0000]).unwrap();
        let mut claims = PieceClaims::new(&[false; 3]);

        assert_eq!(
            claims
                .claim_endgame_selected(&peer, &[true; 3], &[1, 1, 1])
                .unwrap(),
            None
        );
        assert_eq!(claims.claim_next(&peer).unwrap(), Some(0));
        assert_eq!(claims.claim_next(&peer).unwrap(), Some(1));
        assert_eq!(claims.claim_next(&peer).unwrap(), Some(2));
        assert_eq!(
            claims
                .claim_endgame_selected(&peer, &[true; 3], &[3, 1, 2])
                .unwrap(),
            Some(1)
        );
    }

    #[test]
    fn endgame_claim_allows_only_one_duplicate_and_uses_rarity_order() {
        let mut peer = PeerPieceAvailability::new(2);
        peer.apply_bitfield(&[0b1100_0000]).unwrap();
        let mut claims = PieceClaims::new(&[false; 2]);
        assert_eq!(claims.claim_next(&peer).unwrap(), Some(0));
        assert_eq!(claims.claim_next(&peer).unwrap(), Some(1));

        assert_eq!(
            claims
                .claim_endgame_selected(&peer, &[true; 2], &[2, 1])
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            claims
                .claim_endgame_selected(&peer, &[true; 2], &[2, 1])
                .unwrap(),
            Some(0)
        );
        assert_eq!(
            claims
                .claim_endgame_selected(&peer, &[true; 2], &[2, 1])
                .unwrap(),
            None
        );
    }

    #[test]
    fn endgame_release_and_completion_clear_duplicate_claims() {
        let mut peer = PeerPieceAvailability::new(1);
        peer.apply_bitfield(&[0b1000_0000]).unwrap();
        let mut claims = PieceClaims::new(&[false]);
        assert_eq!(claims.claim_next(&peer).unwrap(), Some(0));
        assert_eq!(
            claims.claim_endgame_selected(&peer, &[true], &[1]).unwrap(),
            Some(0)
        );
        assert_eq!(claims.claim_count(0), Some(2));

        claims.release(0).unwrap();
        assert_eq!(claims.claim_count(0), Some(1));
        assert_eq!(
            claims.claim_endgame_selected(&peer, &[true], &[1]).unwrap(),
            Some(0)
        );
        claims.complete(0).unwrap();
        assert_eq!(claims.claim_count(0), Some(0));
        assert_eq!(claims.claim_next(&peer).unwrap(), None);
    }

    #[test]
    fn endgame_claim_rejects_mismatched_inputs_without_mutation() {
        let mut peer = PeerPieceAvailability::new(1);
        peer.apply_bitfield(&[0b1000_0000]).unwrap();
        let mut claims = PieceClaims::new(&[false]);
        claims.claim_next(&peer).unwrap();
        let before = claims.clone();

        assert!(claims.claim_endgame_selected(&peer, &[], &[1]).is_err());
        assert!(claims.claim_endgame_selected(&peer, &[true], &[]).is_err());
        assert_eq!(claims, before);
    }

    #[test]
    fn piece_claims_prevent_duplicate_download_and_release_for_retry() {
        let mut peer = PeerPieceAvailability::new(3);
        peer.apply_bitfield(&[0b1110_0000]).unwrap();
        let mut claims = PieceClaims::new(&[true, false, false]);

        assert_eq!(claims.claim_next(&peer).unwrap(), Some(1));
        assert_eq!(claims.claim_next(&peer).unwrap(), Some(2));
        assert_eq!(claims.claim_next(&peer).unwrap(), None);

        claims.release(1).unwrap();
        assert_eq!(claims.claim_next(&peer).unwrap(), Some(1));
    }

    #[test]
    fn completed_piece_claim_cannot_be_selected_again() {
        let mut peer = PeerPieceAvailability::new(1);
        peer.apply_bitfield(&[0b1000_0000]).unwrap();
        let mut claims = PieceClaims::new(&[false]);

        assert_eq!(claims.claim_next(&peer).unwrap(), Some(0));
        claims.complete(0).unwrap();

        assert_eq!(claims.claim_next(&peer).unwrap(), None);
        assert_eq!(
            claims.release(0).unwrap_err().to_string(),
            "piece is not claimed"
        );
    }

    #[test]
    fn piece_claims_skip_pieces_not_selected_for_download() {
        let mut peer = PeerPieceAvailability::new(3);
        peer.apply_bitfield(&[0b1110_0000]).unwrap();
        let mut claims = PieceClaims::new(&[false, false, false]);

        assert_eq!(
            claims
                .claim_next_selected(&peer, &[false, true, false])
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            claims
                .claim_next_selected(&peer, &[false, true, false])
                .unwrap(),
            None
        );
        assert_eq!(
            claims
                .claim_next_selected(&peer, &[true, false])
                .unwrap_err()
                .to_string(),
            "selected and completed piece counts must match"
        );
    }

    #[test]
    fn piece_claims_reject_mismatched_counts_and_invalid_transitions() {
        let peer = PeerPieceAvailability::new(2);
        let mut claims = PieceClaims::new(&[false]);

        assert_eq!(
            claims.claim_next(&peer).unwrap_err().to_string(),
            "piece claim and peer piece counts must match"
        );
        assert_eq!(
            claims.release(0).unwrap_err().to_string(),
            "piece is not claimed"
        );
        assert_eq!(
            claims.complete(1).unwrap_err().to_string(),
            "piece claim index is out of range"
        );
    }
}
