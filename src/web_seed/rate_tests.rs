use super::*;
use crate::http_seed::SEED_NETWORK_TIMEOUT;
use crate::http_seed::rate_tests::{file, serve, waiting};
use crate::transfer_limits::TransferLimiter;
use std::time::Duration;

#[tokio::test]
async fn unlimited_web_seed_retains_one_large_range_per_file_chunk() {
    let payload = vec![0x19; MAX_BURST_BYTES as usize * 2 + 7];
    let server = serve(payload.clone(), true).await;
    let root = tempfile::tempdir().unwrap();
    let file = file(root.path(), &[&payload]);
    let limits = TransferLimiter::default();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let (actual, downloaded) =
        fetch_web_seed_piece(&client, &server.url, &file, 0, limits.download())
            .await
            .unwrap();
    assert_eq!(actual, payload);
    assert_eq!(downloaded, payload.len() as u64);
    assert_eq!(*server.ranges.lock().unwrap(), [(0, payload.len() - 1)]);
}

#[tokio::test]
async fn limited_web_seed_ranges_stay_bounded_and_quota_wait_does_not_timeout() {
    let payload = vec![0x19; MAX_BURST_BYTES as usize * 2 + 7];
    let server = serve(payload.clone(), true).await;
    let root = tempfile::tempdir().unwrap();
    let mut file = file(root.path(), &[&payload]);
    let state_path = root.path().join("state/files.json");
    let manager = RuntimeDataManager::new(state_path.to_string_lossy().into_owned());
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    limits
        .download()
        .acquire(MAX_BURST_BYTES)
        .await
        .unwrap()
        .commit();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let urls = [server.url.clone()];
    let mut download = Box::pin(download_from_web_seeds_inner(
        &client,
        &urls,
        &mut file,
        None,
        SeedDownloadOptions {
            checkpoint: Some(&manager),
            shutdown: None,
            limiter: limits.download(),
        },
    ));
    tokio::select! {
        result = &mut download => panic!("exhausted quota completed early: {result:?}"),
        () = waiting(limits.download()) => {},
    }
    tokio::time::pause();
    tokio::time::advance(SEED_NETWORK_TIMEOUT + Duration::from_secs(1)).await;
    assert!(futures_util::poll!(&mut download).is_pending());
    limits.set_limits(0, 1_000_000).unwrap();
    tokio::time::resume();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), &mut download)
            .await
            .unwrap()
            .unwrap(),
        1
    );
    drop(download);
    assert_eq!(
        tokio::fs::read(root.path().join("payload.bin"))
            .await
            .unwrap(),
        payload
    );
    assert_eq!(
        *server.ranges.lock().unwrap(),
        [(0, 16383), (16384, 32767), (32768, 32774)]
    );
    let checkpoint: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(state_path).await.unwrap()).unwrap();
    assert_eq!(
        checkpoint["limited-seed"]["verified_pieces"],
        serde_json::json!([true])
    );
    assert_eq!(limits.download().waiting_count(), 0);
}

#[tokio::test]
async fn web_seed_stop_during_quota_wait_retains_first_piece_checkpoint() {
    let first = vec![0x19; MAX_BURST_BYTES as usize];
    let second = vec![0x20; MAX_BURST_BYTES as usize];
    let payload = [first.as_slice(), second.as_slice()].concat();
    let server = serve(payload, true).await;
    let root = tempfile::tempdir().unwrap();
    let mut file = file(root.path(), &[&first, &second]);
    let state_path = root.path().join("state/files.json");
    let manager = RuntimeDataManager::new(state_path.to_string_lossy().into_owned());
    let limits = TransferLimiter::default();
    limits.set_limits(0, 1).unwrap();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let urls = [server.url.clone()];
    let mut download = Box::pin(download_from_web_seeds_inner(
        &client,
        &urls,
        &mut file,
        None,
        SeedDownloadOptions {
            checkpoint: Some(&manager),
            shutdown: Some(&shutdown),
            limiter: limits.download(),
        },
    ));
    tokio::select! {
        result = &mut download => panic!("second piece completed early: {result:?}"),
        () = waiting(limits.download()) => {},
    }
    stop.send_replace(true);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), &mut download)
            .await
            .unwrap()
            .unwrap(),
        1
    );
    drop(download);
    assert_eq!(file.verified_pieces, [true, false]);
    assert_eq!(file.downloaded, first.len() as u64);
    assert_eq!(limits.download().waiting_count(), 0);
    assert_eq!(
        tokio::fs::read(root.path().join("payload.bin"))
            .await
            .unwrap(),
        first
    );
    let checkpoint: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(state_path).await.unwrap()).unwrap();
    assert_eq!(
        checkpoint["limited-seed"]["verified_pieces"],
        serde_json::json!([true, false])
    );
}
