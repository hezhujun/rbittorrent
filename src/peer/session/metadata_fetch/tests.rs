use super::*;
use std::sync::Arc;

#[test]
fn candidate_failure_summary_is_bounded() {
    let mut summary = CandidateFailureSummary::default();
    for index in 0..12 {
        summary.push(
            &PeerInfo {
                peer_id: None,
                ip: "x".repeat(300),
                port: 6_880 + index,
            },
            &"failure".repeat(100),
        );
    }

    assert_eq!(summary.entries.len(), MAX_CANDIDATE_FAILURE_SUMMARY_ENTRIES);
    assert_eq!(summary.omitted, 4);
    assert!(
        summary
            .entries
            .iter()
            .all(|entry| entry.chars().count() <= 390)
    );
    assert!(
        summary
            .render("all candidates failed")
            .contains("4 omitted")
    );
}

#[tokio::test]
async fn candidate_scheduler_starts_at_most_eight_downloads() {
    let peers: Vec<_> = (0..10)
        .map(|index| PeerInfo {
            peer_id: None,
            ip: "127.0.0.1".to_owned(),
            port: 6_880 + index,
        })
        .collect();
    let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let mut download = Box::pin(download_first_valid_candidate::<(), _>(
        &peers,
        "no candidates",
        "all candidates failed",
        {
            let release = Arc::clone(&release);
            move |peer| {
                let started = started.clone();
                let release = Arc::clone(&release);
                Box::pin(async move {
                    started.send(peer.port).unwrap();
                    release.acquire().await.unwrap().forget();
                    Err("expected failure".to_owned())
                })
            }
        },
    ));

    for _ in 0..MAX_CONCURRENT_CANDIDATE_DOWNLOADS {
        tokio::select! {
            start = starts.recv() => assert!(start.is_some()),
            result = &mut download => panic!("candidate scheduler ended early: {result:?}"),
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(20), starts.recv())
            .await
            .is_err()
    );

    release.add_permits(MAX_CONCURRENT_CANDIDATE_DOWNLOADS);
    for _ in MAX_CONCURRENT_CANDIDATE_DOWNLOADS..peers.len() {
        tokio::select! {
            start = starts.recv() => assert!(start.is_some()),
            result = &mut download => panic!("candidate scheduler ended early: {result:?}"),
        }
    }
    release.add_permits(peers.len() - MAX_CONCURRENT_CANDIDATE_DOWNLOADS);
    assert!(
        download
            .await
            .unwrap_err()
            .to_string()
            .starts_with("all candidates failed:")
    );
}

#[tokio::test]
async fn panicked_candidate_opens_a_slot_for_a_later_winner() {
    let peers = (0..9)
        .map(|index| PeerInfo {
            ip: "127.0.0.1".into(),
            port: 6880 + index,
            peer_id: None,
        })
        .collect::<Vec<_>>();
    let mut admitted = Vec::new();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        download_first_valid_candidate(&peers, "empty", "failed", |peer| {
            admitted.push(peer.port);
            Box::pin(async move {
                if peer.port == 6880 {
                    panic!("candidate fixture panic");
                }
                if peer.port == 6888 {
                    return Ok(peer.port);
                }
                std::future::pending::<Result<u16, String>>().await
            })
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result, 6888);
    assert_eq!(admitted, (6880..6889).collect::<Vec<_>>());
}

#[tokio::test]
async fn cancelled_candidate_race_releases_running_resources_without_admitting_queued_peers() {
    struct InFlight {
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
        dropped: tokio::sync::mpsc::UnboundedSender<()>,
    }
    impl Drop for InFlight {
        fn drop(&mut self) {
            drop(self.permit.take());
            let _ = self.dropped.send(());
        }
    }
    let peers = (0..10)
        .map(|index| PeerInfo {
            ip: "127.0.0.1".into(),
            port: 6880 + index,
            peer_id: None,
        })
        .collect::<Vec<_>>();
    let slots = Arc::new(tokio::sync::Semaphore::new(8));
    let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let (dropped, mut drops) = tokio::sync::mpsc::unbounded_channel();
    let mut admitted = Vec::new();
    let mut race = Box::pin(download_first_valid_candidate::<(), _>(
        &peers,
        "empty",
        "failed",
        |peer| {
            admitted.push(peer.port);
            let slots = Arc::clone(&slots);
            let started = started.clone();
            let dropped = dropped.clone();
            Box::pin(async move {
                let _resource = InFlight {
                    permit: Some(slots.acquire_owned().await.unwrap()),
                    dropped,
                };
                started.send(peer.port).unwrap();
                std::future::pending().await
            })
        },
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        for _ in 0..8 {
            tokio::select! {
                result = &mut race => panic!("pending candidate unexpectedly completed: {result:?}"),
                start = starts.recv() => { assert!(start.is_some()); }
            }
        }
    }).await.unwrap();
    assert_eq!(slots.available_permits(), 0);
    drop(race);
    // JoinSet abort/drop initiates cancellation. Observe eventual destructor
    // completion separately; the acquisition API itself has no drain guarantee.
    tokio::time::timeout(Duration::from_secs(5), async {
        for _ in 0..8 {
            drops.recv().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(slots.available_permits(), 8);
    assert_eq!(admitted, (6880..6888).collect::<Vec<_>>());
    assert!(starts.try_recv().is_err());
}
