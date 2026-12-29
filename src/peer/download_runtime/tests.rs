use super::*;
use crate::file_manager::{FileDownloadStatus, V2FileItem};
use crate::metainfo::{
    Metainfo, MetainfoContent, MetainfoFile, MetainfoFileInfo, MetainfoV2Content, MetainfoV2File,
};
use crate::peer::message::PeerMessage;

fn metadata(hash: u8) -> MetainfoContent {
    MetainfoContent {
        name: "runtime.bin".into(),
        piece_length: 32768,
        pieces: vec![[hash; 20]],
        file_info: MetainfoFile::File(MetainfoFileInfo::new(32768)),
    }
}

fn v1_file() -> FileItem {
    FileItem {
        id: "runtime".into(),
        metainfo: Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: metadata(1),
        },
        metainfo_file_path: None,
        dir_path: None,
        status: FileDownloadStatus::Init,
        total_size: 32768,
        downloaded: 0,
        uploaded: 0,
        left: 32768,
        selected_pieces: vec![true],
        finished_pieces: vec![false],
        verified_pieces: vec![false],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: Default::default(),
    }
}

#[tokio::test]
async fn runtime_observers_remain_torrent_local_and_notifications_do_not_publish_progress() {
    let mut v1 = SharedDownloadState::new(v1_file());
    let v2_meta = MetainfoV2 {
        announce: String::new(),
        announce_list: None,
        nodes: None,
        private: false,
        info: MetainfoV2Content {
            name: "runtime-v2".into(),
            piece_length: 32768,
            files: vec![MetainfoV2File {
                path: vec!["payload.bin".into()],
                length: 32768,
                pieces_root: Some([2; 32]),
            }],
        },
        piece_layers: Default::default(),
    };
    let mut v2 = SharedV2DownloadState::new(V2FileManager::new(
        V2FileItem::new(v2_meta, [2; 32], "/unused".into()).unwrap(),
    ));
    let (v1_count, v1_receiver) = tokio::sync::watch::channel(0);
    let (v2_count, v2_receiver) = tokio::sync::watch::channel(0);
    v1.configure_active_sessions(v1_receiver);
    v2.configure_active_sessions(v2_receiver);
    let mut v1_events = v1.completed_pieces.subscribe();
    let mut v2_events = v2.subscribe_completed_pieces();
    v1_count.send_replace(2);
    v2_count.send_replace(3);
    assert_eq!((v1.active_peer_count(), v2.active_peer_count()), (2, 3));
    v2.publish_completed_piece(0);
    assert_eq!(v2_events.try_recv().unwrap(), 0);
    assert!(matches!(
        v1_events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    // A notification is not a payload publication or a checkpoint acknowledgement.
    assert!(!v1.file_manager.verified_pieces[0]);
    assert!(!v2.file_manager.verified_pieces[0]);
    assert_eq!((v1.file_manager.left, v2.file_manager.left), (32768, 32768));
    drop(v1_count);
    assert_eq!(v1.active_peer_count(), 2);
    v2_count.send_replace(1);
    assert_eq!(v2.active_peer_count(), 1);
}

#[test]
fn partial_resume_requires_matching_geometry_and_hash_without_cross_runtime_reuse() {
    let mut cached = PieceDownloadPlan::from_metainfo(&metadata(1), 0).unwrap();
    cached
        .apply_piece_message(&PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: vec![7; 16384],
        })
        .unwrap();
    let mut cache = PartialPieceCache::default();
    cache.insert(cached);
    let restored = cache.resume(PieceDownloadPlan::from_metainfo(&metadata(1), 0).unwrap());
    assert_eq!(restored.received_bytes(), 16384);
    cache.insert(restored);
    let replaced = cache.resume(PieceDownloadPlan::from_metainfo(&metadata(2), 0).unwrap());
    assert_eq!(replaced.received_bytes(), 0);
    assert!(cache.pieces.is_empty());
    let mut another = PartialPieceCache::default();
    assert_eq!(
        another
            .resume(PieceDownloadPlan::from_metainfo(&metadata(1), 0).unwrap())
            .received_bytes(),
        0
    );
}

#[test]
fn selection_partial_handoff_releases_only_held_claims_and_reuses_matching_bytes() {
    use crate::peer::piece_selection::PieceSelection;
    use std::collections::{HashSet, VecDeque};

    let mut file = v1_file();
    file.metainfo.info.pieces.push([2; 20]);
    file.metainfo.info.file_info = MetainfoFile::File(MetainfoFileInfo::new(65536));
    file.total_size = 65536;
    file.left = 65536;
    file.selected_pieces = vec![true; 2];
    file.finished_pieces = vec![false; 2];
    file.verified_pieces = vec![false; 2];
    let mut state = SharedDownloadState::new(file);
    let mut peer = PeerPieceAvailability::new(2);
    peer.apply_have_all();
    let mut common_only = PeerPieceAvailability::new(2);
    common_only.apply_have(0).unwrap();
    state
        .peer_participation()
        .update_availability(1, &peer)
        .unwrap();
    state
        .peer_participation()
        .update_availability(2, &common_only)
        .unwrap();
    let allowed_fast = HashSet::new();
    let mut suggested = VecDeque::new();
    let mut held = HashSet::new();
    let mut selection = PieceSelection {
        peer_piece_availability: Some(&peer),
        choking: false,
        remote_allowed_fast: &allowed_fast,
        suggested_pieces: &mut suggested,
        held_claims: &mut held,
    };
    let mut plan = state.plan_next_piece(&mut selection).unwrap().unwrap();
    assert_eq!(
        plan.piece_index, 1,
        "runtime must bind the current rarity counts"
    );
    plan.apply_piece_message(&PeerMessage::Piece {
        piece_index: 1,
        begin: 0,
        block: vec![7; 16384],
    })
    .unwrap();
    // A second owner still holds the common piece when the first session exits.
    assert_eq!(
        state
            .claims
            .claim_next_selected(&common_only, &[true; 2])
            .unwrap(),
        Some(0)
    );
    state
        .cache_and_release_claims(std::iter::once(plan), &mut held)
        .unwrap();
    assert!(held.is_empty());
    assert_eq!(state.claims.claim_count(0), Some(1));
    assert_eq!(state.claims.claim_count(1), Some(0));
    let mut selection = PieceSelection {
        peer_piece_availability: Some(&peer),
        choking: false,
        remote_allowed_fast: &allowed_fast,
        suggested_pieces: &mut suggested,
        held_claims: &mut held,
    };
    let fresh = state.plan_next_piece(&mut selection).unwrap().unwrap();
    let (resumed, _) = state.resume_partial(fresh);
    assert_eq!((resumed.piece_index, resumed.received_bytes()), (1, 16384));
    assert!(
        !state.piece_finished(1),
        "partial recovery must not publish completion"
    );
    assert_eq!(state.file_manager.downloaded, 0);
    // A competing endgame session completes the piece while this session still
    // holds its partial plan. Its cleanup must not recache or release the winner.
    let mut competing_held = HashSet::new();
    let mut competing_suggested = VecDeque::new();
    let competing_plan = state
        .plan_next_piece(&mut PieceSelection {
            peer_piece_availability: Some(&peer),
            choking: false,
            remote_allowed_fast: &allowed_fast,
            suggested_pieces: &mut competing_suggested,
            held_claims: &mut competing_held,
        })
        .unwrap()
        .unwrap();
    assert_eq!(competing_plan.piece_index, 1);
    assert_eq!(state.claims.claim_count(1), Some(2));
    state.file_manager.finished_pieces[1] = true;
    state.complete_piece_claim(1).unwrap();
    state
        .cache_and_release_claims(std::iter::once(resumed), &mut held)
        .unwrap();
    assert!(held.is_empty());
    assert!(!state.partial_downloads.pieces.contains_key(&1));
    assert_eq!(state.claims.claim_count(1), Some(0));
    assert_eq!(state.claims.claim_count(0), Some(1));
}

#[test]
fn rejected_runtime_plan_does_not_leave_a_claim_or_change_partial_state() {
    use crate::peer::piece_selection::PieceSelection;
    use std::collections::{HashSet, VecDeque};
    let mut state = SharedDownloadState::new(v1_file());
    // Existing plan construction rejects invalid geometry after claiming; runtime
    // selection must retain the rollback in that shared policy.
    state.file_manager.metainfo.info.piece_length = 0;
    let mut peer = PeerPieceAvailability::new(1);
    peer.apply_have_all();
    let allowed_fast = HashSet::new();
    let mut suggested = VecDeque::new();
    let mut held = HashSet::new();
    assert!(
        state
            .plan_next_piece(&mut PieceSelection {
                peer_piece_availability: Some(&peer),
                choking: false,
                remote_allowed_fast: &allowed_fast,
                suggested_pieces: &mut suggested,
                held_claims: &mut held,
            })
            .is_err()
    );
    assert!(held.is_empty());
    assert_eq!(state.claims.claim_count(0), Some(0));
    assert!(state.partial_downloads.pieces.is_empty());
    assert_eq!(state.file_manager.left, 32768);
}

#[test]
fn peer_participation_tracks_torrent_mode_and_keeps_cleanup_phases_separate() {
    let mut state = SharedDownloadState::new(v1_file());
    state.membership.upload_slots = UploadSlotRegistry::new(1).unwrap();
    let mut peer = PeerPieceAvailability::new(1);
    peer.apply_have_all();
    let mut targets = Vec::new();
    for id in 0..6 {
        targets.push(state.peer_participation().register_upload_peer(id).unwrap());
        state
            .peer_participation()
            .update_availability(id, &peer)
            .unwrap();
        state
            .peer_participation()
            .update_interest(id, true)
            .unwrap();
    }
    state.configure_tex_trackers(false, ["http://tracker.example/announce"]);
    state.receive_tex(
        5,
        TexMessage {
            added: vec!["http://candidate.example/announce".into()],
        },
    );
    state
        .peer_participation()
        .record_downloaded_bytes(5, 10000)
        .unwrap();
    state.peer_participation().tick_upload_slots();
    assert!(
        *targets[5].borrow(),
        "downloading mode rewards the supplying peer"
    );
    state.file_manager.left = 0;
    state.peer_participation().tick_upload_slots();
    assert!(
        !*targets[5].borrow(),
        "seeding rotation must replace download ranking"
    );
    state.peer_participation().unregister_download_peer(5);
    assert_eq!(state.membership.piece_availability_counts(), &[5]);
    assert!(targets[5].has_changed().is_err());
    assert_eq!(
        state.take_tex_candidates(),
        vec!["http://candidate.example/announce"]
    );
    state.remove_tex_session(5);
    assert!(state.take_tex_candidates().is_empty());
    assert!(state.peer_participation().register_upload_peer(5).is_ok());
}

#[tokio::test]
async fn failed_runtime_publication_keeps_claims_partials_and_observers_unchanged() {
    use sha1::{Digest, Sha1};
    let directory = tempfile::tempdir().unwrap();
    let bytes = vec![7; 32768];
    let mut file = v1_file();
    file.dir_path = Some(directory.path().to_string_lossy().into_owned());
    file.metainfo.info.pieces[0] = Sha1::digest(&bytes).into();
    let mut state = SharedDownloadState::new(file.clone());
    let mut peer = PeerPieceAvailability::new(1);
    peer.apply_have_all();
    state.claims.claim_next_selected(&peer, &[true]).unwrap();
    let mut partial = PieceDownloadPlan::from_metainfo(&file.metainfo.info, 0).unwrap();
    partial
        .apply_piece_message(&PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: bytes[..16384].to_vec(),
        })
        .unwrap();
    state.partial_downloads.insert(partial);
    let mut events = state.subscribe_completed_pieces();
    let mut completed = Some((0, bytes, 32768));
    let receipt = crate::peer::piece_commit::persist_v1(&mut completed, &mut file)
        .await
        .unwrap()
        .unwrap();
    // Fail the counter precondition only after a real payload receipt exists.
    state.file_manager.left = 0;
    assert!(state.publish_payload(&receipt).is_err());
    assert_eq!(state.file_manager.downloaded, 0);
    assert!(!state.file_manager.verified_pieces[0]);
    assert_eq!(state.claims.claim_count(0), Some(1));
    assert_eq!(state.partial_downloads.pieces[&0].received_bytes(), 16384);
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    state.file_manager.left = 32768;
    state.publish_payload(&receipt).unwrap();
    // Publication is deliberately not claim cleanup, notification or an ACK.
    assert_eq!(state.claims.claim_count(0), Some(1));
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    state.complete_piece_claim(0).unwrap();
    state.notify_completed_piece(0);
    assert_eq!(events.try_recv().unwrap(), 0);
    assert_eq!(state.claims.claim_count(0), Some(0));
    assert!(state.partial_downloads.pieces.is_empty());
    assert_eq!(state.file_manager.downloaded, 32768);
}

#[test]
fn partial_limit_is_shared_and_released_on_resume_and_drop() {
    let pool = crate::memory_budget::Pool::new(32768);
    let plan = || {
        let mut p = PieceDownloadPlan::from_metainfo(&metadata(1), 0).unwrap();
        p.apply_piece_message(&PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: vec![7; 16384],
        })
        .unwrap();
        p
    };
    let mut a = PartialPieceCache::default();
    let mut b = PartialPieceCache::default();
    a.insert_with_pool(plan(), Some(&pool));
    b.insert_with_pool(plan(), Some(&pool));
    assert_eq!((a.pieces.len(), b.pieces.len()), (1, 0));
    let resumed = a.resume(PieceDownloadPlan::from_metainfo(&metadata(1), 0).unwrap());
    assert_eq!(resumed.received_bytes(), 16384);
    b.insert_with_pool(plan(), Some(&pool));
    assert_eq!(b.pieces.len(), 1);
    drop(b);
    assert!(pool.take(32768).is_some());
}
