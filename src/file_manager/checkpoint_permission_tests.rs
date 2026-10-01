//! Real filesystem regressions and task-local operation counts for hardening.
use super::*;
use crate::metainfo::{MetainfoContent, MetainfoFileInfo};
use sha1::{Digest, Sha1};
use std::{cell::Cell, future::Future, os::unix::fs::PermissionsExt};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counts {
    files: usize,
    directories: usize,
    atomic_temporary: usize,
}
tokio::task_local! {
    static COUNTS: Cell<Counts>;
}

pub(super) enum Chmod {
    File,
    Directory,
    AtomicTemporary,
}

// Count actual chmod submissions, not metadata tests, only in the scoped task.
// AtomicTemporary is deliberately separate: the optimization must not skip it.
pub(super) fn record(kind: Chmod) {
    let _ = COUNTS.try_with(|cell| {
        let mut counts = cell.get();
        match kind {
            Chmod::File => counts.files += 1,
            Chmod::Directory => counts.directories += 1,
            Chmod::AtomicTemporary => counts.atomic_temporary += 1,
        }
        cell.set(counts);
    });
}

async fn counted<T>(future: impl Future<Output = T>) -> (T, Counts) {
    COUNTS
        .scope(Cell::new(Counts::default()), async {
            let result = future.await;
            (result, COUNTS.with(Cell::get))
        })
        .await
}

fn file(root: &Path) -> FileItem {
    FileItem {
        id: "permission-test".into(),
        metainfo: Metainfo {
            announce: "http://tracker.invalid/announce".into(),
            announce_list: None,
            nodes: None,
            private: true,
            info: MetainfoContent {
                name: "payload.bin".into(),
                piece_length: 5,
                pieces: vec![Sha1::digest(b"hello").into(), Sha1::digest(b"world").into()],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(10)),
            },
        },
        metainfo_file_path: None,
        dir_path: Some(root.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size: 10,
        downloaded: 0,
        uploaded: 0,
        left: 10,
        selected_pieces: vec![true; 2],
        finished_pieces: vec![false; 2],
        verified_pieces: vec![false; 2],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    }
}

struct Fixture {
    _root: tempfile::TempDir,
    manifest: PathBuf,
    sidecar: PathBuf,
    directories: [PathBuf; 2],
    blobs: [PathBuf; 2],
    manager: RuntimeDataManager,
    file: FileItem,
}
impl Fixture {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let manifest = root.path().join("state/files.json");
        let sidecar = root.path().join("payload.bin.rbittorrent");
        let manager = RuntimeDataManager::new(manifest.to_string_lossy().into_owned())
            .with_split_checkpoints();
        let file = file(root.path());
        manager.save_file_state(&file).await.unwrap();
        let value: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&manifest).await.unwrap()).unwrap();
        let hash = value[&file.id]["metainfo_blob"].as_str().unwrap();
        let directories = [
            manifest.parent().unwrap().join(".checkpoint-meta"),
            root.path().join(".checkpoint-meta"),
        ];
        let blobs = directories
            .each_ref()
            .map(|directory| directory.join(format!("{hash}.json")));
        Self {
            _root: root,
            manifest,
            sidecar,
            directories,
            blobs,
            manager,
            file,
        }
    }
    async fn verify_permissions(&self) {
        for path in [
            &self.manifest,
            &self.sidecar,
            &self.blobs[0],
            &self.blobs[1],
        ] {
            assert_eq!(mode(path).await, 0o600, "{}", path.display());
        }
        for directory in &self.directories {
            assert_eq!(mode(directory).await, 0o700, "{}", directory.display());
        }
    }
    async fn restore(&self) {
        let mut restored = RuntimeDataManager::new(self.manifest.to_string_lossy().into_owned());
        restored.load_data().await.unwrap();
        assert_eq!(restored.files[&self.file.id], self.file);
        assert_eq!(
            restored.read_file_state(&self.sidecar).await.unwrap(),
            self.file
        );
    }
}
async fn mode(path: &Path) -> u32 {
    tokio::fs::symlink_metadata(path)
        .await
        .unwrap()
        .permissions()
        .mode()
        & 0o7777
}
async fn chmod(path: &Path, mode: u32) {
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .await
        .unwrap();
}

#[tokio::test]
async fn checkpoint_permissions_warm_completed_avoids_hardening_but_keeps_atomic_fchmod() {
    let mut fixture = Fixture::new().await;
    fixture.verify_permissions().await;
    fixture.file.finished_pieces[0] = true;
    fixture.file.verified_pieces[0] = true;
    fixture.file.downloaded = 5;
    fixture.file.refresh_selection_progress();
    let (result, counts) = counted(fixture.manager.save_file_state(&fixture.file)).await;
    result.unwrap();
    assert_eq!(
        counts,
        Counts {
            files: 0,
            directories: 0,
            atomic_temporary: 2
        }
    );
    fixture.verify_permissions().await;
    fixture.restore().await;
}

#[tokio::test]
async fn checkpoint_permissions_recheck_external_changes_and_clear_special_bits() {
    let mut fixture = Fixture::new().await;
    for (file_mode, directory_mode) in [(0o644, 0o755), (0o7600, 0o7700), (0o400, 0o500)] {
        for path in [
            &fixture.manifest,
            &fixture.sidecar,
            &fixture.blobs[0],
            &fixture.blobs[1],
        ] {
            chmod(path, file_mode).await;
            assert_eq!(mode(path).await, file_mode);
        }
        for directory in &fixture.directories {
            chmod(directory, directory_mode).await;
            assert_eq!(mode(directory).await, directory_mode);
        }
        fixture.file.uploaded += 1;
        let (result, counts) = counted(fixture.manager.save_file_state(&fixture.file)).await;
        result.unwrap();
        assert_eq!(
            counts,
            Counts {
                files: 3,
                directories: 2,
                atomic_temporary: 2
            }
        );
        fixture.verify_permissions().await;
        fixture.restore().await;
        // A second write in the same manager must use freshly checked modes,
        // not remember that a previous repair was required.
        let (result, counts) = counted(fixture.manager.save_file_state(&fixture.file)).await;
        result.unwrap();
        assert_eq!(
            counts,
            Counts {
                files: 0,
                directories: 0,
                atomic_temporary: 2
            }
        );
    }
}

#[tokio::test]
async fn checkpoint_permissions_matched_mode_still_removes_legacy_temporary_symlink() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("state.json");
    let temporary = path.with_extension("tmp");
    let outside = root.path().join("outside");
    tokio::fs::write(&path, b"{}").await.unwrap();
    chmod(&path, 0o600).await;
    tokio::fs::write(&outside, b"untouched").await.unwrap();
    chmod(&outside, 0o644).await;
    std::os::unix::fs::symlink(&outside, &temporary).unwrap();
    let (result, counts) = counted(prepare_sensitive_file_for_read(&path, &temporary)).await;
    result.unwrap();
    assert_eq!(counts, Counts::default());
    assert!(tokio::fs::symlink_metadata(&temporary).await.is_err());
    assert_eq!(tokio::fs::read(&outside).await.unwrap(), b"untouched");
    assert_eq!(mode(&outside).await, 0o644);
    assert_eq!(mode(&path).await, 0o600);
}

#[tokio::test]
async fn checkpoint_permissions_final_symlink_and_nonregular_files_remain_rejected() {
    let root = tempfile::tempdir().unwrap();
    let outside = root.path().join("outside");
    tokio::fs::write(&outside, b"{}").await.unwrap();
    chmod(&outside, 0o600).await;
    let path = root.path().join("state.json");
    std::os::unix::fs::symlink(&outside, &path).unwrap();
    let (result, counts) = counted(prepare_sensitive_file_for_read(
        &path,
        &path.with_extension("tmp"),
    ))
    .await;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("not a regular file")
    );
    assert_eq!(counts, Counts::default());
    assert_eq!(tokio::fs::read(&outside).await.unwrap(), b"{}");
    assert_eq!(mode(&outside).await, 0o600);
    tokio::fs::remove_file(&path).await.unwrap();
    tokio::fs::create_dir(&path).await.unwrap();
    let (result, counts) = counted(prepare_sensitive_file_for_read(
        &path,
        &path.with_extension("tmp"),
    ))
    .await;
    assert!(result.is_err());
    assert_eq!(counts, Counts::default());
}

#[tokio::test]
async fn checkpoint_permissions_correct_modes_do_not_accept_corrupt_metadata() {
    let fixture = Fixture::new().await;
    for blob in &fixture.blobs {
        tokio::fs::write(blob, b"{}").await.unwrap();
        chmod(blob, 0o600).await;
    }
    let mut restored = RuntimeDataManager::new(fixture.manifest.to_string_lossy().into_owned());
    assert!(
        restored
            .load_data()
            .await
            .unwrap_err()
            .to_string()
            .contains("digest mismatch")
    );
    assert!(
        restored
            .read_file_state(&fixture.sidecar)
            .await
            .unwrap_err()
            .to_string()
            .contains("digest mismatch")
    );
}

#[tokio::test]
async fn checkpoint_permissions_correct_modes_do_not_accept_metadata_directory_symlink() {
    let fixture = Fixture::new().await;
    let directory = &fixture.directories[0];
    let relocated = directory.with_file_name("relocated-metadata");
    tokio::fs::rename(directory, &relocated).await.unwrap();
    std::os::unix::fs::symlink(&relocated, directory).unwrap();
    let error = fixture
        .manager
        .save_file_state(&fixture.file)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("not a real directory"), "{error}");
    assert_eq!(mode(&relocated).await, 0o700);
}
