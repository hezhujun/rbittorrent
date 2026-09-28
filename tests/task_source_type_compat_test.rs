use rbittorrent::pending_task_store::PendingTaskStore;
// Keep using the public path available before the type moved out of the manager.
use rbittorrent::task_manager::TorrentTaskSourceType;

#[test]
fn source_type_keeps_public_path_and_json_names() {
    for (source_type, json) in [
        (TorrentTaskSourceType::Magnet, "\"magnet\""),
        (TorrentTaskSourceType::Http, "\"http\""),
        (TorrentTaskSourceType::TorrentFile, "\"torrent_file\""),
        (TorrentTaskSourceType::Unknown, "\"unknown\""),
    ] {
        assert_eq!(serde_json::to_string(&source_type).unwrap(), json);
        assert_eq!(
            serde_json::from_str::<TorrentTaskSourceType>(json).unwrap(),
            source_type
        );
    }
}

#[test]
fn source_type_rejects_unrecognized_names_and_non_string_values() {
    for json in ["\"ftp\"", "\"TorrentFile\"", "null", "1", "{}"] {
        assert!(
            serde_json::from_str::<TorrentTaskSourceType>(json).is_err(),
            "unexpectedly accepted {json}"
        );
    }
}

#[tokio::test]
async fn pending_store_preserves_source_types_and_legacy_record_fields() {
    let directory = tempfile::tempdir().unwrap();
    let state_directory = directory.path().join(".rbittorrent");
    tokio::fs::create_dir_all(&state_directory).await.unwrap();
    let path = state_directory.join("pending-tasks.json");
    let fixture = include_str!("resources/pending-task-source-types.json");
    tokio::fs::write(&path, fixture).await.unwrap();
    let store = PendingTaskStore::new(directory.path());
    let tasks = store.load().await.unwrap();

    assert_eq!(tasks.len(), 4);
    for (id, source_type) in [
        ("magnet-task", TorrentTaskSourceType::Magnet),
        ("http-task", TorrentTaskSourceType::Http),
        ("torrent-task", TorrentTaskSourceType::TorrentFile),
        ("unknown-task", TorrentTaskSourceType::Unknown),
    ] {
        assert_eq!(tasks[id].source_type, source_type);
        store.upsert(tasks[id].clone()).await.unwrap();
    }

    let saved: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(path).await.unwrap()).unwrap();
    let expected: serde_json::Value = serde_json::from_str(fixture).unwrap();
    assert_eq!(saved, expected);
}
