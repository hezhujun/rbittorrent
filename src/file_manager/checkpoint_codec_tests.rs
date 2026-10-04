//! Compatibility oracle for the former owned Progress -> Value -> JSON encoder.
use super::*;
use crate::metainfo::{MetainfoContent, MetainfoFileInfo};
use std::cell::RefCell;

tokio::task_local! {
    static PREPARATIONS: RefCell<Vec<String>>;
}
pub(super) fn record_preparation(id: &str) {
    let _ = PREPARATIONS.try_with(|order| order.borrow_mut().push(id.to_owned()));
}

fn file(id: &str) -> FileItem {
    FileItem {
        id: id.into(),
        metainfo: Metainfo {
            announce: "http://tracker.invalid/announce".into(),
            announce_list: None,
            nodes: None,
            private: true,
            info: MetainfoContent {
                name: "payload.bin".into(),
                piece_length: 5,
                pieces: vec![[7; 20], [9; 20]],
                file_info: MetainfoFile::File(MetainfoFileInfo::new(10)),
            },
        },
        metainfo_file_path: None,
        dir_path: None,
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
fn hash(file: &FileItem) -> String {
    hex::encode(Sha256::digest(serde_json::to_vec(&file.metainfo).unwrap()))
}
fn old_value(file: &FileItem) -> serde_json::Value {
    // Keep the old owned encoder as an independent byte oracle. The production
    // encoder must no longer call this after the borrowed-view migration.
    serde_json::to_value(SplitState {
        checkpoint_version: 2,
        metainfo_blob: hash(file),
        progress: Progress::from_file(file),
    })
    .unwrap()
}
fn old_manifest(files: &HashMap<String, FileItem>) -> Vec<u8> {
    let mut values = serde_json::Map::new();
    for (id, file) in files {
        values.insert(id.clone(), old_value(file));
    }
    serde_json::to_vec(&values).unwrap()
}
fn split_codec() -> CheckpointCodec {
    let codec = CheckpointCodec::default();
    codec.enable();
    codec
}

#[tokio::test]
async fn checkpoint_codec_bytes_split_matches_handwritten_golden_and_cold_restore() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("file.rbittorrent");
    let file = file("fixture");
    let bytes = split_codec().encode_file(&path, &file).await.unwrap();
    let golden = concat!(
        "{\"checkpoint_version\":2,\"dir_path\":null,\"download_speed\":0,\"downloaded\":0,",
        "\"finished_pieces\":[false,false],\"id\":\"fixture\",\"left\":10,\"metainfo_blob\":\"HASH\",",
        "\"metainfo_file_path\":null,\"selected_pieces\":[true,true],\"status\":\"Init\",",
        "\"total_size\":10,\"upload_speed\":0,\"uploaded\":0,\"verified_pieces\":[false,false]}"
    ).replace("HASH", &hash(&file));
    assert_eq!(bytes, golden.as_bytes());
    assert_eq!(bytes, serde_json::to_vec(&old_value(&file)).unwrap());
    write_owner_only_atomic(&path, &bytes).await.unwrap();
    let cold = CheckpointCodec::default();
    assert_eq!(
        cold.decode_file(&path, &tokio::fs::read(&path).await.unwrap())
            .await
            .unwrap(),
        file
    );
}

#[tokio::test]
async fn checkpoint_codec_bytes_preserve_status_paths_numbers_and_bitmaps() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("file.rbittorrent");
    let codec = split_codec();
    let statuses = [
        FileDownloadStatus::Init,
        FileDownloadStatus::Downloading,
        FileDownloadStatus::Completed,
        FileDownloadStatus::Failed,
    ];
    for (index, status) in statuses.into_iter().enumerate() {
        for piece_count in [0, 2, 4097] {
            let mut file = file("片\"\\\n\t\u{0001}😺");
            file.status = status.clone();
            file.metainfo.info.pieces = vec![[index as u8; 20]; piece_count];
            file.metainfo_file_path = (index % 2 == 0).then(|| "源/\"x\"\\name\n.torrent".into());
            file.dir_path = (index % 2 != 0).then(|| "/目录/\t😀".into());
            file.selected_pieces = (0..piece_count).map(|i| i % 2 == 0).collect();
            file.finished_pieces = (0..piece_count).map(|i| i % 3 == 0).collect();
            file.verified_pieces = file.finished_pieces.clone();
            file.downloaded = u64::MAX;
            file.uploaded = u64::MAX - 1;
            file.download_speed = u64::MAX - 2;
            file.upload_speed = 9007199254740993;
            let bytes = codec.encode_file(&path, &file).await.unwrap();
            assert_eq!(
                codec
                    .encode_file(&path, &V1Checkpoint::from(&file))
                    .await
                    .unwrap(),
                bytes
            );
            assert_eq!(bytes, serde_json::to_vec(&old_value(&file)).unwrap());
            let cold = CheckpointCodec::default();
            assert_eq!(cold.decode_file(&path, &bytes).await.unwrap(), file);
        }
    }
}

#[tokio::test]
async fn checkpoint_codec_bytes_manifest_sorts_output_without_reordering_preparation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("files.json");
    let mut files = HashMap::new();
    for index in 0..16 {
        // Map key and embedded persistent ID are deliberately different.
        let key = format!("{:02}-片\\\"", 15 - index);
        let mut file = file(&format!("task-{index}"));
        file.metainfo.info.name = format!("payload-{index}");
        files.insert(key, file);
    }
    let expected_order: Vec<_> = files.values().map(|file| file.id.clone()).collect();
    let codec = split_codec();
    let (bytes, order) = PREPARATIONS
        .scope(RefCell::new(Vec::new()), async {
            let bytes = codec.encode_manifest(&path, &files).await.unwrap();
            (bytes, PREPARATIONS.with(|order| order.borrow().clone()))
        })
        .await;
    assert_eq!(
        order, expected_order,
        "sorting output must not reorder metadata I/O"
    );
    assert_eq!(bytes, old_manifest(&files));
    write_owner_only_atomic(&path, &bytes).await.unwrap();
    let cold = CheckpointCodec::default();
    assert_eq!(
        cold.decode_manifest(&path, &tokio::fs::read(&path).await.unwrap())
            .await
            .unwrap(),
        files
    );
}

#[tokio::test]
async fn checkpoint_codec_bytes_inline_legacy_encoding_and_defaults_remain_unchanged() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("files.json");
    let file = file("legacy");
    let codec = CheckpointCodec::default();
    assert_eq!(
        codec.encode_file(&path, &file).await.unwrap(),
        serde_json::to_vec(&file).unwrap()
    );
    let files = HashMap::from([("map-key".into(), file.clone())]);
    let bytes = codec.encode_manifest(&path, &files).await.unwrap();
    assert_eq!(bytes, serde_json::to_vec(&files).unwrap());
    assert_eq!(
        CheckpointCodec::default()
            .decode_manifest(&path, &bytes)
            .await
            .unwrap(),
        files
    );
    assert!(!root.path().join(".checkpoint-meta").exists());
    let mut legacy = serde_json::to_value(&file).unwrap();
    legacy.as_object_mut().unwrap().remove("selected_pieces");
    let restored = CheckpointCodec::default()
        .decode_file(&path, &serde_json::to_vec(&legacy).unwrap())
        .await
        .unwrap();
    assert!(restored.selected_pieces.is_empty());
    assert_eq!(restored.metainfo, file.metainfo);
}

#[tokio::test]
async fn checkpoint_codec_bytes_mixed_manifest_upgrades_without_changing_file_contents() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("files.json");
    let legacy = file("legacy");
    let mut split = file("split");
    split.metainfo.info.name = "other.bin".into();
    split.finished_pieces[0] = true;
    split.verified_pieces[0] = true;
    split.downloaded = 5;
    split.left = 5;
    let split_bytes = split_codec().encode_file(&path, &split).await.unwrap();
    let mixed = serde_json::to_vec(&serde_json::Map::from_iter([
        (
            "first-legacy".into(),
            serde_json::to_value(&legacy).unwrap(),
        ),
        (
            "second-split".into(),
            serde_json::from_slice(&split_bytes).unwrap(),
        ),
    ]))
    .unwrap();
    let codec = CheckpointCodec::default();
    let files = codec.decode_manifest(&path, &mixed).await.unwrap();
    assert_eq!(files["first-legacy"], legacy);
    assert_eq!(files["second-split"], split);
    let encoded = codec.encode_manifest(&path, &files).await.unwrap();
    assert_eq!(encoded, old_manifest(&files));
    write_owner_only_atomic(&path, &encoded).await.unwrap();
    assert_eq!(
        CheckpointCodec::default()
            .decode_manifest(&path, &tokio::fs::read(&path).await.unwrap())
            .await
            .unwrap(),
        files
    );
}
