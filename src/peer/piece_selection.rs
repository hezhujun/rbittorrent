//! Synchronous piece selection over borrowed inventories and claim ledgers.
//! Session keeps plan execution, partial restoration, locks, and persistence.
use std::collections::{HashSet, VecDeque};
use std::error::Error;

use super::download::PieceDownloadPlan;
use super::piece_availability::{PeerPieceAvailability, PieceClaims};
use crate::metainfo::{MetainfoContent, MetainfoV2};

#[derive(Clone, Copy)]
pub(super) struct PieceInventory<'a> {
    pub(super) finished: &'a [bool],
    pub(super) selected: &'a [bool],
}

pub(super) struct PieceSelection<'a> {
    pub(super) peer_piece_availability: Option<&'a PeerPieceAvailability>,
    pub(super) choking: bool,
    pub(super) remote_allowed_fast: &'a HashSet<u32>,
    pub(super) suggested_pieces: &'a mut VecDeque<u32>,
    pub(super) held_claims: &'a mut HashSet<u32>,
}

pub(super) fn can_request_piece(choking: bool, allowed_fast: &HashSet<u32>) -> bool {
    !choking || !allowed_fast.is_empty()
}

pub(super) fn can_prefetch(
    active: Option<&PieceDownloadPlan>,
    has_prefetched: bool,
    next_piece_length: u64,
    accepted_block: bool,
    available_peer_count: usize,
) -> bool {
    !has_prefetched
        && active.is_some_and(|plan| {
            u64::from(plan.piece_length).saturating_add(next_piece_length) <= 4 * 1024 * 1024
        })
        && (accepted_block || available_peer_count <= 1)
}

impl PieceSelection<'_> {
    fn can_request_piece(&self) -> bool {
        can_request_piece(self.choking, self.remote_allowed_fast)
    }
    fn downloadable_availability(&self) -> Result<PeerPieceAvailability, Box<dyn Error>> {
        let mut availability = self
            .peer_piece_availability
            .cloned()
            .ok_or("peer piece availability is not configured")?;
        if self.choking {
            availability.retain_piece_indexes(self.remote_allowed_fast);
        }
        Ok(availability)
    }

    fn take_suggested_piece(
        &mut self,
        peer: &PeerPieceAvailability,
        finished: &[bool],
        selected: &[bool],
    ) -> Result<Option<usize>, Box<dyn Error>> {
        while let Some(piece_index) = self.suggested_pieces.pop_front() {
            let piece_index = usize::try_from(piece_index)?;
            if selected.get(piece_index) == Some(&true)
                && finished.get(piece_index) == Some(&false)
                && peer.has_piece(piece_index)
            {
                return Ok(Some(piece_index));
            }
        }
        Ok(None)
    }

    fn claim_suggested_piece(
        &mut self,
        claims: &mut PieceClaims,
        peer: &PeerPieceAvailability,
        selected: &[bool],
    ) -> Result<Option<usize>, Box<dyn Error>> {
        while let Some(piece_index) = self.suggested_pieces.pop_front() {
            let piece_index = usize::try_from(piece_index)?;
            if claims.claim_piece_selected(piece_index, peer, selected)? {
                return Ok(Some(piece_index));
            }
        }
        Ok(None)
    }

    fn claim_next(
        &mut self,
        claims: &mut PieceClaims,
        selected: &[bool],
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<usize>, Box<dyn Error>> {
        let mut peer = self.downloadable_availability()?;
        for index in self.held_claims.iter() {
            peer.mark_piece_unusable(*index)?;
        }
        let suggested = self.claim_suggested_piece(claims, &peer, selected)?;
        let piece_index = match match suggested {
            Some(piece_index) => Some(piece_index),
            None => claims.claim_selected(&peer, selected, peer_copies)?,
        } {
            Some(piece_index) => Some(piece_index),
            None => peer_copies
                .map(|copies| claims.claim_endgame_selected(&peer, selected, copies))
                .transpose()?
                .flatten(),
        };
        Ok(piece_index)
    }

    pub(super) fn plan_v1(
        &mut self,
        info: &MetainfoContent,
        inventory: PieceInventory<'_>,
        claims: &mut PieceClaims,
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<PieceDownloadPlan>, Box<dyn Error>> {
        if !self.can_request_piece() {
            return Err("cannot request piece while peer is choking".into());
        }
        if inventory.finished.len() != info.pieces.len() {
            return Err("finished piece count does not match metainfo".into());
        }
        if inventory.selected.len() != info.pieces.len() {
            return Err("selected piece count does not match metainfo".into());
        }
        let piece_index = self.claim_next(claims, inventory.selected, peer_copies)?;
        let Some(piece_index) = piece_index else {
            return Ok(None);
        };
        let protocol_piece_index = match u32::try_from(piece_index) {
            Ok(piece_index) => piece_index,
            Err(error) => {
                claims.release(piece_index)?;
                return Err(error.into());
            }
        };
        let plan = match PieceDownloadPlan::from_metainfo(info, protocol_piece_index) {
            Ok(plan) => plan,
            Err(error) => {
                claims.release(piece_index)?;
                if error.is::<crate::memory_budget::Busy>() {
                    return Ok(None);
                }
                return Err(error);
            }
        };
        self.held_claims.insert(protocol_piece_index);
        Ok(Some(plan))
    }

    pub(super) fn plan_hybrid(
        &mut self,
        info: &MetainfoContent,
        v2: &MetainfoV2,
        inventory: PieceInventory<'_>,
        claims: &mut PieceClaims,
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<PieceDownloadPlan>, Box<dyn Error>> {
        if !self.can_request_piece() {
            return Err("cannot request piece while peer is choking".into());
        }
        if inventory.finished.len() != info.pieces.len()
            || inventory.finished.len() != v2.piece_count()
        {
            return Err("finished piece count does not match hybrid metainfo".into());
        }
        let piece_index = self.claim_next(claims, inventory.selected, peer_copies)?;
        let Some(piece_index) = piece_index else {
            return Ok(None);
        };
        let protocol_piece_index = u32::try_from(piece_index)?;
        let plan = match PieceDownloadPlan::from_hybrid_metainfo(info, v2, protocol_piece_index) {
            Ok(plan) => plan,
            Err(error) => {
                claims.release(piece_index)?;
                if error.is::<crate::memory_budget::Busy>() {
                    return Ok(None);
                }
                return Err(error);
            }
        };
        self.held_claims.insert(protocol_piece_index);
        Ok(Some(plan))
    }

    pub(super) fn plan_v2(
        &mut self,
        info: &MetainfoV2,
        inventory: PieceInventory<'_>,
        claims: &mut PieceClaims,
        peer_copies: Option<&[usize]>,
    ) -> Result<Option<PieceDownloadPlan>, Box<dyn Error>> {
        if !self.can_request_piece() {
            return Err("cannot request piece while peer is choking".into());
        }
        let piece_count = info.piece_count();
        if inventory.finished.len() != piece_count {
            return Err("finished piece count does not match v2 metainfo".into());
        }
        if inventory.selected.len() != piece_count {
            return Err("selected piece count does not match v2 metainfo".into());
        }
        let piece_index = self.claim_next(claims, inventory.selected, peer_copies)?;
        let Some(piece_index) = piece_index else {
            return Ok(None);
        };
        let protocol_piece_index = match u32::try_from(piece_index) {
            Ok(piece_index) => piece_index,
            Err(error) => {
                claims.release(piece_index)?;
                return Err(error.into());
            }
        };
        let plan = match PieceDownloadPlan::from_v2_metainfo(info, protocol_piece_index) {
            Ok(plan) => plan,
            Err(error) => {
                claims.release(piece_index)?;
                if error.is::<crate::memory_budget::Busy>() {
                    return Ok(None);
                }
                return Err(error);
            }
        };
        self.held_claims.insert(protocol_piece_index);
        Ok(Some(plan))
    }

    pub(super) fn plan_unfinished_v1(
        &mut self,
        info: &MetainfoContent,
        inventory: PieceInventory<'_>,
    ) -> Result<Option<PieceDownloadPlan>, Box<dyn Error>> {
        if !self.can_request_piece() {
            return Err("cannot request piece while peer is choking".into());
        }
        if inventory.finished.len() != info.pieces.len() {
            return Err("finished piece count does not match metainfo".into());
        }
        if inventory.selected.len() != info.pieces.len() {
            return Err("selected piece count does not match metainfo".into());
        }
        let peer = self.downloadable_availability()?;
        let piece_index =
            match self.take_suggested_piece(&peer, inventory.finished, inventory.selected)? {
                Some(piece_index) => Some(piece_index),
                None => peer.select_next_selected_piece(inventory.finished, inventory.selected)?,
            };
        let Some(piece_index) = piece_index else {
            return Ok(None);
        };
        let piece_index = u32::try_from(piece_index)?;
        let plan = PieceDownloadPlan::from_metainfo(info, piece_index)?;
        Ok(Some(plan))
    }
}

#[cfg(test)]
mod tests;
