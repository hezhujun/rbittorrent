use super::*;
use crate::metainfo::{MetainfoFile, MetainfoFileInfo, MetainfoV2Content, MetainfoV2File};

fn v1_info(piece_length: i64, piece_count: usize) -> MetainfoContent {
    MetainfoContent {
        name: "selection.bin".into(),
        piece_length,
        pieces: vec![[1; 20]; piece_count],
        file_info: MetainfoFile::File(MetainfoFileInfo::new(5 * piece_count as u64)),
    }
}

fn v2_info(length: u64) -> MetainfoV2 {
    MetainfoV2 {
        announce: String::new(),
        announce_list: None,
        nodes: None,
        private: false,
        info: MetainfoV2Content {
            name: "selection".into(),
            piece_length: length,
            files: vec![MetainfoV2File {
                path: vec!["piece.bin".into()],
                length,
                pieces_root: Some([2; 32]),
            }],
        },
        piece_layers: Default::default(),
    }
}

#[test]
fn selection_keeps_suggestion_rarest_endgame_and_own_claim_priority() {
    let mut peer = PeerPieceAvailability::new(3);
    peer.apply_have_all();
    let info = v1_info(5, 3);
    let inventory = PieceInventory {
        finished: &[false; 3],
        selected: &[false, true, true],
    };
    let mut claims = PieceClaims::new(inventory.finished);
    let mut suggestions = VecDeque::from([0, 2]);
    let mut held = HashSet::new();
    let allowed_fast = HashSet::new();
    let mut selection = PieceSelection {
        peer_piece_availability: Some(&peer),
        choking: false,
        remote_allowed_fast: &allowed_fast,
        suggested_pieces: &mut suggestions,
        held_claims: &mut held,
    };
    let copy_counts = [1, 1, 9];
    let copies = Some(copy_counts.as_slice());
    // Ignore the unselected suggestion; a valid suggestion beats rarity.
    assert_eq!(
        selection
            .plan_v1(&info, inventory, &mut claims, copies)
            .unwrap()
            .unwrap()
            .piece_index,
        2
    );
    assert_eq!(
        selection
            .plan_v1(&info, inventory, &mut claims, copies)
            .unwrap()
            .unwrap()
            .piece_index,
        1
    );
    assert!(
        selection
            .plan_v1(&info, inventory, &mut claims, copies)
            .unwrap()
            .is_none()
    );
    assert_eq!(claims.claim_count(1), Some(1));
    assert_eq!(claims.claim_count(2), Some(1));

    let mut other_held = HashSet::new();
    let mut other_suggestions = VecDeque::new();
    let mut other = PieceSelection {
        peer_piece_availability: Some(&peer),
        choking: false,
        remote_allowed_fast: &allowed_fast,
        suggested_pieces: &mut other_suggestions,
        held_claims: &mut other_held,
    };
    assert_eq!(
        other
            .plan_v1(&info, inventory, &mut claims, copies)
            .unwrap()
            .unwrap()
            .piece_index,
        1
    );
    assert_eq!(claims.claim_count(1), Some(2));
}

#[test]
fn all_layout_build_failures_return_the_selected_claim() {
    for version in [1, 2, 3] {
        let mut peer = PeerPieceAvailability::new(1);
        peer.apply_have_all();
        let mut suggestions = VecDeque::from([0]);
        let mut held = HashSet::new();
        let allowed_fast = HashSet::new();
        let mut selection = PieceSelection {
            peer_piece_availability: Some(&peer),
            choking: false,
            remote_allowed_fast: &allowed_fast,
            suggested_pieces: &mut suggestions,
            held_claims: &mut held,
        };
        let inventory = PieceInventory {
            finished: &[false],
            selected: &[true],
        };
        let mut claims = PieceClaims::new(inventory.finished);
        let invalid_v1 = v1_info(0, 1);
        let result = match version {
            1 => selection.plan_v1(&invalid_v1, inventory, &mut claims, None),
            2 => selection.plan_hybrid(&invalid_v1, &v2_info(5), inventory, &mut claims, None),
            // Overflow is rejected before allocating an assembler or request buffer.
            _ => selection.plan_v2(
                &v2_info(u64::from(u32::MAX) + 1),
                inventory,
                &mut claims,
                None,
            ),
        };
        assert!(result.is_err(), "version {version}");
        assert!(
            selection.suggested_pieces.is_empty(),
            "selection must precede the layout failure"
        );
        assert!(selection.held_claims.is_empty());
        assert_eq!(claims.claim_count(0), Some(0));
    }
}

#[test]
fn fast_filter_and_prefetch_bounds_remain_independent() {
    let mut peer = PeerPieceAvailability::new(2);
    peer.apply_have_all();
    let mut suggestions = VecDeque::from([0]);
    let mut held = HashSet::new();
    let allowed_fast = HashSet::from([1]);
    let mut selection = PieceSelection {
        peer_piece_availability: Some(&peer),
        choking: true,
        remote_allowed_fast: &allowed_fast,
        suggested_pieces: &mut suggestions,
        held_claims: &mut held,
    };
    let inventory = PieceInventory {
        finished: &[false; 2],
        selected: &[true; 2],
    };
    let mut claims = PieceClaims::new(inventory.finished);
    let plan = selection
        .plan_v1(&v1_info(5, 2), inventory, &mut claims, Some(&[1, 9]))
        .unwrap()
        .unwrap();
    assert_eq!(plan.piece_index, 1);
    assert_eq!(claims.claim_count(0), Some(0));
    let exact = 4 * 1024 * 1024 - u64::from(plan.piece_length);
    assert!(can_prefetch(Some(&plan), false, exact, true, 2));
    assert!(!can_prefetch(Some(&plan), false, exact + 1, true, 2));
    assert!(!can_prefetch(Some(&plan), false, u64::MAX, true, 2));
    assert!(!can_prefetch(Some(&plan), true, exact, true, 2));
    assert!(!can_prefetch(None, false, 1, true, 2));
    assert!(!can_prefetch(Some(&plan), false, exact, false, 2));
    assert!(can_prefetch(Some(&plan), false, exact, false, 1));
}
