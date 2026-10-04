use super::*;
use crate::peer::state::PeerState;
use crate::peer::telemetry::PeerTelemetry;
use std::sync::{Arc, Mutex};

fn active_peer(port: u16) -> ActivePeer {
    ActivePeer {
        address: SocketAddr::from(([127, 0, 0, 1], port)),
        peer_id: [port as u8; 20],
        telemetry: Arc::new(Mutex::new(PeerTelemetry::new(PeerState::default()))),
    }
}

#[test]
fn phased_cleanup_is_idempotent_and_isolates_other_peers() {
    let mut membership = PeerMembership::new(2, UploadSlotRegistry::new(1).unwrap());
    membership.enable_super_seed(2);
    membership.configure_tex_trackers(false, ["https://verified.example/announce"]);
    let mut availability = PeerPieceAvailability::new(2);
    availability.apply_bitfield(&[0x80]).unwrap();
    let mut subscriptions = Vec::new();
    for id in [10, 20] {
        membership
            .update_peer_availability(id, &availability)
            .unwrap();
        let super_seed = membership
            .register_super_seed_peer(id, &availability)
            .unwrap()
            .unwrap();
        let upload = membership.register_upload_peer(id).unwrap();
        membership.register_active_peer(id, active_peer(id as u16));
        membership.receive_tex(
            id,
            TexMessage {
                added: vec![
                    "https://shared.example/announce".into(),
                    format!("https://peer-{id}.example/announce"),
                ],
            },
        );
        subscriptions.push((super_seed, upload));
    }
    membership.unregister_download_peer(10);
    membership.unregister_download_peer(10);
    assert_eq!(membership.piece_availability_counts(), &[1, 0]);
    assert!(subscriptions[0].0.has_changed().is_err());
    assert!(subscriptions[0].1.has_changed().is_err());
    assert!(subscriptions[1].0.has_changed().is_ok());
    assert!(subscriptions[1].1.has_changed().is_ok());
    // Download cleanup must not silently advance the later discovery/telemetry phase.
    assert_eq!(membership.active_peers().len(), 2);
    assert_eq!(membership.tex_candidates().len(), 3);
    membership.remove_tex_session(10);
    membership.remove_active_peer(10);
    membership.remove_tex_session(10);
    membership.remove_active_peer(10);
    assert_eq!(
        membership.active_peers(),
        vec![(active_peer(20).address, [20; 20])]
    );
    assert_eq!(
        membership.tex_candidates(),
        vec![
            "https://peer-20.example/announce",
            "https://shared.example/announce",
        ]
    );
    membership.unregister_download_peer(20);
    membership.remove_tex_session(20);
    membership.remove_active_peer(20);
    assert_eq!(membership.piece_availability_counts(), &[0, 0]);
    assert!(membership.tex_candidates().is_empty());
    assert!(membership.active_peers().is_empty());
    assert_eq!(
        membership.tex_verified_trackers(),
        vec!["https://verified.example/announce"]
    );
}

#[test]
fn reconfiguration_keeps_ensure_distinct_from_replace() {
    let mut membership = PeerMembership::new(1, UploadSlotRegistry::new(1).unwrap());
    membership.configure_tex_trackers(false, ["https://first.example/announce"]);
    membership.receive_tex(
        7,
        TexMessage {
            added: vec!["https://candidate.example/announce".into()],
        },
    );
    membership.ensure_tex_trackers(false, ["https://ignored.example/announce"]);
    assert_eq!(membership.tex_candidates().len(), 1);
    assert_eq!(
        membership.tex_verified_trackers(),
        vec!["https://first.example/announce"]
    );
    membership.configure_tex_trackers(false, ["https://replacement.example/announce"]);
    assert!(membership.tex_candidates().is_empty());
    membership.ensure_tex_trackers(true, ["https://private.example/announce"]);
    assert_eq!(membership.tex_snapshot(), None);
    membership.receive_tex(
        7,
        TexMessage {
            added: vec!["https://ignored.example/announce".into()],
        },
    );
    assert!(membership.tex_candidates().is_empty());

    membership.enable_super_seed(1);
    let availability = PeerPieceAvailability::new(1);
    membership
        .update_peer_availability(7, &availability)
        .unwrap();
    let old_assignment = membership
        .register_super_seed_peer(7, &availability)
        .unwrap()
        .unwrap();
    let upload = membership.register_upload_peer(7).unwrap();
    membership.enable_super_seed(1);
    assert!(old_assignment.has_changed().is_err());
    assert!(
        membership
            .register_super_seed_peer(7, &availability)
            .unwrap()
            .is_some()
    );
    assert!(upload.has_changed().is_ok());
    assert_eq!(membership.peer_count(), 1);
}

#[test]
fn exhausted_ids_preserve_version_error_and_never_advance() {
    let mut membership = PeerMembership::new(0, UploadSlotRegistry::new(1).unwrap());
    assert_eq!(membership.allocate_availability_id("unused").unwrap(), 0);
    membership.next_availability_id = u64::MAX;
    for message in [
        "peer availability id overflow",
        "v2 peer availability id overflow",
    ] {
        assert_eq!(
            membership
                .allocate_availability_id(message)
                .unwrap_err()
                .to_string(),
            message
        );
        assert_eq!(membership.next_availability_id, u64::MAX);
    }
}
