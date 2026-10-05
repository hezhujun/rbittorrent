use super::*;
use crate::file_manager::FileDownloadStatus;
use crate::metainfo::{
    Metainfo, MetainfoContent, MetainfoDirectoryFileInfo, MetainfoDirectoryInfo, MetainfoFileInfo,
    MetainfoV2Content, MetainfoV2File, calculate_v2_file_root, calculate_v2_piece_hash,
};
use sha1::{Digest, Sha1};

fn v1(root: &Path, bytes: &[u8]) -> FileItem {
    FileItem {
        id: "plan".into(),
        metainfo: Metainfo {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoContent {
                name: "payload.bin".into(),
                piece_length: bytes.len() as i64,
                pieces: vec![Sha1::digest(bytes).into()],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(bytes.len() as u64)),
            },
        },
        metainfo_file_path: None,
        dir_path: Some(root.to_string_lossy().into_owned()),
        status: FileDownloadStatus::Downloading,
        total_size: bytes.len() as u64,
        downloaded: 0,
        uploaded: 0,
        left: bytes.len() as u64,
        selected_pieces: vec![true],
        finished_pieces: vec![false],
        verified_pieces: vec![false],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: Default::default(),
    }
}
fn v2(root: &Path) -> V2FileItem {
    V2FileItem::new(
        MetainfoV2 {
            announce: String::new(),
            announce_list: None,
            nodes: None,
            private: false,
            info: MetainfoV2Content {
                name: "v2".into(),
                piece_length: 16384,
                files: vec![
                    MetainfoV2File {
                        path: vec!["payload.bin".into()],
                        length: 5,
                        pieces_root: calculate_v2_file_root(b"hello"),
                    },
                    MetainfoV2File {
                        path: vec!["empty.bin".into()],
                        length: 0,
                        pieces_root: None,
                    },
                ],
            },
            piece_layers: Default::default(),
        },
        [7; 32],
        root.to_owned(),
    )
    .unwrap()
}

#[tokio::test]
async fn captured_plan_writes_cross_file_ranges_skips_padding_and_finishes_empty_layout() {
    let root = tempfile::tempdir().unwrap();
    let mut file = v1(root.path(), b"ab\0cd");
    file.metainfo.info.name = "bundle".into();
    file.metainfo.info.file_info = MetainfoFile::Directory(MetainfoDirectoryInfo {
        files: [
            ("a", 2, false),
            ("padding", 1, true),
            ("b", 2, false),
            ("empty", 0, false),
        ]
        .into_iter()
        .map(|(name, length, padding)| {
            let attributes = crate::metainfo::MetainfoFileAttributes {
                padding,
                ..Default::default()
            };
            MetainfoDirectoryFileInfo {
                length,
                path: vec![name.into()],
                attributes,
                sha1: None,
                symlink_path: None,
            }
        })
        .collect(),
    });
    let plan = PayloadWritePlan::v1(&file, 0, 4, 5).unwrap();
    file.metainfo.info.name = "changed-after-capture".into();
    file.finished_pieces[0] = true;
    let receipt = plan.write(b"ab\0cd").await.unwrap();
    assert_eq!(
        (receipt.downloaded_delta(), receipt.completed_bytes()),
        (4, 5)
    );
    assert_eq!(
        tokio::fs::read(root.path().join("bundle/a")).await.unwrap(),
        b"ab"
    );
    assert_eq!(
        tokio::fs::read(root.path().join("bundle/b")).await.unwrap(),
        b"cd"
    );
    assert!(!root.path().join("bundle/padding").exists());
    assert!(
        !root.path().join("bundle/empty").exists(),
        "v1 initial write does not add the later full layout step"
    );
    plan.layout().finish().await.unwrap();
    assert_eq!(
        tokio::fs::metadata(root.path().join("bundle/empty"))
            .await
            .unwrap()
            .len(),
        0
    );
    assert!(!root.path().join("changed-after-capture").exists());
    assert_eq!(
        (file.downloaded, file.left, file.verified_pieces[0]),
        (0, 5, false),
        "an I/O receipt never publishes runtime progress"
    );
}

#[tokio::test]
async fn counter_failures_preserve_v1_before_write_and_v2_after_write_order() {
    let first = tempfile::tempdir().unwrap();
    let mut file = v1(first.path(), b"hello");
    file.downloaded = u64::MAX;
    assert_eq!(
        PayloadWritePlan::v1(&file, 0, 5, 5)
            .err()
            .unwrap()
            .to_string(),
        "downloaded byte count overflow"
    );
    assert!(!first.path().join("payload.bin").exists());
    let second = tempfile::tempdir().unwrap();
    let mut file = v2(second.path());
    file.downloaded = u64::MAX;
    let plan = PayloadWritePlan::v2(&file, 0, 5, 5).unwrap();
    assert_eq!(
        plan.write(b"hello").await.err().unwrap().to_string(),
        "downloaded byte count overflow"
    );
    assert_eq!(
        tokio::fs::read(second.path().join("payload.bin"))
            .await
            .unwrap(),
        b"hello"
    );
    assert!(second.path().join("empty.bin").exists());
    assert!(!file.verified_pieces[0]);
}

#[tokio::test]
async fn invalid_or_corrupt_piece_is_rejected_before_payload_write() {
    let root = tempfile::tempdir().unwrap();
    let mut file = v1(root.path(), b"hello");
    assert_eq!(
        PayloadWritePlan::v1(&file, 1, 5, 5)
            .err()
            .unwrap()
            .to_string(),
        "piece index out of range"
    );
    file.selected_pieces[0] = false;
    assert_eq!(
        PayloadWritePlan::v1(&file, 0, 5, 5)
            .err()
            .unwrap()
            .to_string(),
        "piece is not selected for download"
    );
    file.selected_pieces[0] = true;
    file.dir_path = None;
    let plan = PayloadWritePlan::v1(&file, 0, 5, 5).unwrap();
    assert_eq!(
        plan.write(b"wrong").await.err().unwrap().to_string(),
        "piece hash does not match metainfo"
    );
    assert_eq!(
        plan.write(b"hello").await.err().unwrap().to_string(),
        "dir path is none"
    );
    assert!(!root.path().join("payload.bin").exists());
}

#[tokio::test]
async fn failed_v2_layout_can_retry_same_plan_and_never_creates_a_checkpoint() {
    let root = tempfile::tempdir().unwrap();
    let file = v2(root.path());
    let plan = PayloadWritePlan::v2(&file, 0, 5, 5).unwrap();
    tokio::fs::create_dir(root.path().join("empty.bin"))
        .await
        .unwrap();
    assert!(plan.write(b"hello").await.is_err());
    assert_eq!(
        tokio::fs::read(root.path().join("payload.bin"))
            .await
            .unwrap(),
        b"hello"
    );
    tokio::fs::remove_dir(root.path().join("empty.bin"))
        .await
        .unwrap();
    assert_eq!(plan.write(b"hello").await.unwrap().completed_bytes(), 5);
    assert!(!file.verified_pieces[0]);
    assert!(!root.path().join(format!("{}.v2.json", file.id)).exists());
}

#[tokio::test]
async fn v2_plan_owns_one_layer_hash_and_writes_the_selected_file_offset() {
    let root = tempfile::tempdir().unwrap();
    let first = vec![b'a'; 16384];
    let second = b"tail!";
    let mut bytes = first.clone();
    bytes.extend_from_slice(second);
    let pieces_root = calculate_v2_file_root(&bytes).unwrap();
    let mut file = v2(root.path());
    file.metainfo.info.files[0].length = bytes.len() as u64;
    file.metainfo.info.files[0].pieces_root = Some(pieces_root);
    file.metainfo.piece_layers.insert(
        pieces_root,
        vec![
            calculate_v2_piece_hash(&first, 16384).unwrap(),
            calculate_v2_piece_hash(second, 16384).unwrap(),
        ],
    );
    file.selected_pieces = vec![true, true];
    file.finished_pieces = vec![false, false];
    file.verified_pieces = vec![false, false];
    file.left = bytes.len() as u64;
    assert!(file.metainfo.verify_piece(1, second).unwrap());
    let plan = PayloadWritePlan::v2(&file, 1, 5, 5).unwrap();
    file.metainfo.piece_layers.get_mut(&pieces_root).unwrap()[1] = [0; 32];
    assert!(!file.metainfo.verify_piece(1, second).unwrap());
    assert_eq!(plan.write(second).await.unwrap().completed_bytes(), 5);
    let saved = tokio::fs::read(root.path().join("payload.bin"))
        .await
        .unwrap();
    assert_eq!(saved.len(), 16389);
    assert!(saved[..16384].iter().all(|byte| *byte == 0));
    assert_eq!(&saved[16384..], second);
    assert_eq!(file.downloaded, 0);
    assert_eq!(file.verified_pieces, [false, false]);
}

#[test]
fn one_piece_geometry_matches_legacy_map_without_initializing_shared_cache() {
    let root = tempfile::tempdir().unwrap();
    for piece_length in [1_u64, 2, 4, 8, 16] {
        let mut file = v1(root.path(), &[0; 13]);
        file.metainfo.info.piece_length = piece_length as i64;
        file.metainfo.info.file_info = MetainfoFile::Directory(MetainfoDirectoryInfo {
            files: [0, 1, 2, 0, 7, 3, 0]
                .into_iter()
                .enumerate()
                .map(|(i, length)| MetainfoDirectoryFileInfo {
                    length,
                    path: vec![format!("file-{i}")],
                    attributes: crate::metainfo::MetainfoFileAttributes {
                        padding: i == 2,
                        ..Default::default()
                    },
                    sha1: None,
                    symlink_path: None,
                })
                .collect(),
        });
        let count = 13_u64.div_ceil(piece_length) as usize;
        file.metainfo.info.pieces = vec![[0; 20]; count];
        file.selected_pieces = vec![true; count];
        file.finished_pieces = vec![false; count];
        file.verified_pieces = vec![false; count];
        let expected = file.build_piece_to_files_map();
        let MetainfoFile::Directory(directory) = &file.metainfo.info.file_info else {
            unreachable!()
        };
        for index in 0..count {
            assert_eq!(
                piece_file_chunks(&directory.files, index as u64, piece_length),
                expected[&(index as u64)],
            );
            let length = piece_length.min(13 - index as u64 * piece_length) as usize;
            let plan = PayloadWritePlan::v1(&file, index as u32, 0, length).unwrap();
            assert!(plan.targets.is_ok());
            assert!(file.piece_to_files_map.get().is_none());
        }
        assert!(piece_file_chunks(&directory.files, count as u64, piece_length).is_empty());
        // Compatibility callers still initialize the same original map.
        assert!(WriteTargets::v1(&file, 0, piece_length.min(13) as usize).is_ok());
        assert_eq!(file.piece_to_files_map.get().unwrap(), &expected);
    }
}

#[test]
fn payload_and_layout_futures_are_send_without_generic_borrowed_iterators() {
    fn require_send<T: Send>(_: T) {}
    let root = tempfile::tempdir().unwrap();
    let first = v1(root.path(), b"hello");
    let first_plan = PayloadWritePlan::v1(&first, 0, 5, 5).unwrap();
    require_send(first_plan.write(b"hello"));
    require_send(first_plan.layout().finish());
    let second = v2(root.path());
    let second_plan = PayloadWritePlan::v2(&second, 0, 5, 5).unwrap();
    require_send(second_plan.write(b"hello"));
    require_send(second_plan.layout().finish());
    require_send(FileManager::materialize_v2_empty_files(
        &second.metainfo,
        &second.download_directory,
    ));
}
