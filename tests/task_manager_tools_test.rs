use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use rbittorrent::task_manager::{TorrentTaskManager, TorrentTaskStatus};
use tokio::io::{AsyncBufReadExt, BufReader};

struct ToolProcess(tokio::process::Child);

impl Drop for ToolProcess {
    fn drop(&mut self) {
        let _ = self.0.start_kill();
    }
}

#[tokio::test]
async fn manager_starts_torrent_source_with_udp_tracker_tool() {
    let project = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut tracker = tokio::process::Command::new("node")
        .arg(project.join("tools/bep03-lab/tracker.mjs"))
        .env("TRACKER_PORT", "8101")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("start tools/bep03-lab/tracker.mjs");
    let stdout = tracker.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines
                .next_line()
                .await
                .expect("read tracker output")
                .expect("tracker exited before becoming ready");
            if line.contains("UDP tracker: udp://127.0.0.1:8101/announce") {
                break;
            }
        }
    })
    .await
    .expect("tracker tool did not become ready");
    let mut tracker = ToolProcess(tracker);

    let manager = TorrentTaskManager::new();
    let download_dir = tempfile::tempdir().unwrap();
    let source = project
        .join("tools/bep03-lab/bep15-fixture.torrent")
        .to_string_lossy()
        .into_owned();
    let id = manager
        .start_torrent(source, download_dir.path().to_path_buf())
        .await
        .unwrap();
    assert_eq!(
        manager
            .shared_state(&id)
            .await
            .unwrap()
            .lock()
            .await
            .file_manager
            .file()
            .id,
        id
    );

    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let line = lines
                .next_line()
                .await
                .expect("read tracker output")
                .expect("tracker exited before receiving announce");
            if line.contains("peer started:") {
                break;
            }
        }
    })
    .await
    .expect("torrent task did not announce to tracker tool");
    manager.stop(&id).await.unwrap();
    assert_eq!(
        manager.get(&id).await.map(|task| task.status),
        Some(TorrentTaskStatus::Stopping)
    );

    tracker.0.kill().await.expect("stop tracker tool");
}
