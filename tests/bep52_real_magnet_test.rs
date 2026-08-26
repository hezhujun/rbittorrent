use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use rbittorrent::magnet::MagnetDocument;
use sha2::{Digest, Sha256};
use tokio::process::Command;

#[tokio::test]
#[ignore = "requires BEP52_REAL_MAGNET, BEP52_REAL_FILE and BEP52_REAL_SHA256; BEP52_REAL_NO_DHT is optional"]
async fn downloads_and_verifies_a_public_v2_or_hybrid_magnet() {
    let magnet = std::env::var("BEP52_REAL_MAGNET").expect("BEP52_REAL_MAGNET must be set");
    assert!(matches!(
        MagnetDocument::parse(&magnet).expect("parse BEP52_REAL_MAGNET"),
        MagnetDocument::V2(_) | MagnetDocument::Hybrid { .. }
    ));
    let relative_file =
        PathBuf::from(std::env::var("BEP52_REAL_FILE").expect("BEP52_REAL_FILE must be set"));
    assert!(relative_file.is_relative());
    let expected_sha256 =
        hex::decode(std::env::var("BEP52_REAL_SHA256").expect("BEP52_REAL_SHA256 must be set"))
            .expect("BEP52_REAL_SHA256 must be hex");
    assert_eq!(expected_sha256.len(), 32);
    let output = tempfile::tempdir().unwrap();
    let expected_file = output.path().join(relative_file);
    let mut command = Command::new(env!("CARGO_BIN_EXE_rbittorrent"));
    command.arg(&magnet).arg(output.path());
    if std::env::var_os("BEP52_REAL_NO_DHT").is_some() {
        command.arg("--no-dht-bootstrap");
    }
    let mut child = command
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("start rbittorrent CLI");

    tokio::time::timeout(Duration::from_secs(600), async {
        loop {
            if let Ok(contents) = tokio::fs::read(&expected_file).await
                && Sha256::digest(contents).as_slice() == expected_sha256
            {
                child.kill().await.expect("stop completed CLI");
                return;
            }
            if let Some(status) = child.try_wait().expect("poll rbittorrent CLI") {
                panic!("rbittorrent exited before verified output was available: {status}");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
    .await
    .expect("public BEP 52 download timed out");
}
