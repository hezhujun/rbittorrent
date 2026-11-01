//! Rust owns the wire fixture. No hand-written JSON copies of response fields.
use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use rbittorrent::{
    discovery::{
        options::CollectorOptions,
        store::{DiscoveredFile, DiscoveredTorrent, DiscoveryDetail, DiscoveryPage},
    },
    task_manager::{
        TorrentFileSnapshot, TorrentPeerDiagnosticSnapshot, TorrentPeerDiagnosticSource,
        TorrentPeerDiagnosticStatus, TorrentPeerSnapshot, TorrentTaskManager, TorrentTaskSnapshot,
        TorrentTaskSourceType, TorrentTaskStatus, TorrentTrackerSnapshot,
    },
    task_stop_store::TorrentTaskStopReason,
};
use serde::Serialize;
use serde_json::{Value, json};
use tower::ServiceExt;

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/resources/api-contracts-v1.json"
);
fn case<T: Serialize>(cases: &mut Vec<Value>, family: &str, name: impl AsRef<str>, response: T) {
    cases.push(json!({"family": family, "name": name.as_ref(), "response": serde_json::to_value(response).unwrap()}));
}
fn peers() -> Vec<TorrentPeerSnapshot> {
    [
        None,
        Some("tcp"),
        Some("mse-tcp"),
        Some("utp"),
        Some("webtorrent"),
    ]
    .into_iter()
    .flat_map(|transport| {
        [false, true].map(move |full| TorrentPeerSnapshot {
            address: "127.0.0.1:6881".into(),
            peer_id: "01".repeat(20),
            session_id: 7,
            client: full.then(|| "fixture 客户端".into()),
            transport: transport.map(str::to_owned),
            direction: if full { "outbound" } else { "inbound" }.into(),
            connected_seconds: 9,
            available_pieces: full.then_some(1),
            total_pieces: full.then_some(2),
            downloaded_bytes: 123,
            uploaded_bytes: 45,
            download_bytes_per_second: 67,
            upload_bytes_per_second: 8,
            am_choking: full,
            am_interested: !full,
            peer_choking: !full,
            peer_interested: full,
            pending_requests: 2,
        })
    })
    .collect()
}
fn trackers() -> Vec<TorrentTrackerSnapshot> {
    [
        "not_contacted",
        "updating",
        "working",
        "empty",
        "cooling_down",
        "rejected",
        "failed",
        "enabled",
        "disabled",
    ]
    .into_iter()
    .enumerate()
    .flat_map(|(i, status)| {
        [false, true].map(move |full| TorrentTrackerSnapshot {
            url: "https://tracker.example/announce".into(),
            status,
            source: ["torrent", "public", "tex", "local", "dht", "pex", "lsd"][i % 7],
            tier: full.then_some(1),
            seeders: full.then_some(2),
            leechers: full.then_some(3),
            downloaded: full.then_some(4),
            returned_peers: full.then_some(5),
            next_announce_at: full.then_some(1700000060),
            message: full.then(|| "diagnostic".into()),
        })
    })
    .collect()
}
fn diagnostics() -> Vec<TorrentPeerDiagnosticSnapshot> {
    [
        TorrentPeerDiagnosticSource::Manual,
        TorrentPeerDiagnosticSource::Network,
    ]
    .into_iter()
    .flat_map(|source| {
        [
            TorrentPeerDiagnosticStatus::Queued,
            TorrentPeerDiagnosticStatus::Connecting,
            TorrentPeerDiagnosticStatus::Connected,
            TorrentPeerDiagnosticStatus::Failed,
            TorrentPeerDiagnosticStatus::Rejected,
        ]
        .into_iter()
        .map(move |status| TorrentPeerDiagnosticSnapshot {
            observed_at: 1700000000,
            source,
            endpoint: "127.0.0.1:6881".into(),
            status,
            message: "fixture".into(),
        })
    })
    .collect()
}
fn add_torrents(cases: &mut Vec<Value>) {
    let statuses = [
        TorrentTaskStatus::ResolvingMetadata,
        TorrentTaskStatus::WaitingForRetry {
            attempt: 2,
            next_retry_at: 1700000060,
            last_error: "retry error".into(),
        },
        TorrentTaskStatus::Running,
        TorrentTaskStatus::Stopping,
        TorrentTaskStatus::Stopped,
        TorrentTaskStatus::Completed,
        TorrentTaskStatus::Failed {
            error: "failed error".into(),
        },
    ];
    for (i, status) in statuses.into_iter().enumerate() {
        // Intentionally exhaustive: new backend variants demand an explicit fixture decision.
        let name = match &status {
            TorrentTaskStatus::ResolvingMetadata => "resolving_metadata",
            TorrentTaskStatus::WaitingForRetry { .. } => "waiting_for_retry",
            TorrentTaskStatus::Running => "running",
            TorrentTaskStatus::Stopping => "stopping",
            TorrentTaskStatus::Stopped => "stopped",
            TorrentTaskStatus::Completed => "completed",
            TorrentTaskStatus::Failed { .. } => "failed",
        };
        for full in [false, true] {
            let snapshot = TorrentTaskSnapshot {
                id: "ab".repeat(20),
                name: "测试 torrent".into(),
                status: status.clone(),
                total_bytes: 1024,
                downloaded_bytes: 512,
                uploaded_bytes: 128,
                left_bytes: 512,
                download_bytes_per_second: 64,
                upload_bytes_per_second: 16,
                started_at: 1700000000,
                download_path: full.then(|| "/downloads/fixture".into()),
                source_type: [
                    TorrentTaskSourceType::Magnet,
                    TorrentTaskSourceType::Http,
                    TorrentTaskSourceType::TorrentFile,
                    TorrentTaskSourceType::Unknown,
                ][i % 4],
                verified_pieces: 1,
                selected_pieces: 2,
                connected_peers: if full { peers().len() } else { 0 },
                stop_reason: if i == 4 {
                    Some(if full {
                        TorrentTaskStopReason::ServiceShutdown
                    } else {
                        TorrentTaskStopReason::UserStopped
                    })
                } else {
                    None
                },
                piece_size: 512,
                file_count: if full { 1 } else { 0 },
                private: full,
                protocol: ["v1", "v2", "hybrid", "unknown"][i % 4],
                trackers: if full { trackers() } else { vec![] },
                peers: if full { peers() } else { vec![] },
                peer_diagnostics: if full { diagnostics() } else { vec![] },
                files: if full {
                    vec![TorrentFileSnapshot {
                        path: "dir/测试.bin".into(),
                        size: 1024,
                        completed_bytes: 512,
                    }]
                } else {
                    vec![]
                },
            };
            case(
                cases,
                "torrentSummary",
                format!("{name}-{full}"),
                crate::torrents::TorrentSummary::from(snapshot.clone()),
            );
            case(
                cases,
                "torrentDetail",
                format!("{name}-{full}"),
                crate::torrents::TorrentDetail::from(snapshot),
            );
        }
    }
    for (i, peer) in peers().into_iter().enumerate() {
        case(cases, "peer", format!("peer-{i}"), peer);
    }
}
fn discovery_items() -> Vec<DiscoveredTorrent> {
    let mut items = vec![];
    for version in ["unknown", "v1", "v2", "hybrid"] {
        for status in ["pending", "fetching", "ready", "retry_wait"] {
            for (i, source) in ["get_peers", "announce_peer", "lsd"]
                .into_iter()
                .enumerate()
            {
                let present = status == "ready" || i == 1;
                items.push(DiscoveredTorrent {
                    id: if version == "v2" {
                        "cd".repeat(32)
                    } else {
                        "ab".repeat(20)
                    },
                    version: version.into(),
                    v1_hash: matches!(version, "v1" | "hybrid").then(|| "ab".repeat(20)),
                    v2_hash: matches!(version, "v2" | "hybrid").then(|| "cd".repeat(32)),
                    name: present.then(|| "catalogue 测试".into()),
                    total_bytes: present.then_some(1024),
                    file_count: if present { 1 } else { 0 },
                    first_seen: 1700000000,
                    last_seen: 1700000060,
                    observations: 2,
                    source: source.into(),
                    status: status.into(),
                    attempts: if status == "retry_wait" { 2 } else { 0 },
                    next_retry_at: 1700000120,
                    error: (status == "retry_wait").then(|| "metadata error".into()),
                });
            }
        }
    }
    items
}
async fn responses() -> Value {
    let mut cases = vec![];
    add_torrents(&mut cases);
    for (i, (family, value)) in crate::app::contract_fixture_responses()
        .into_iter()
        .enumerate()
    {
        case(&mut cases, family, format!("{family}-{i}"), value);
    }
    for (family, name, value) in crate::auth::contract_fixture_responses() {
        case(&mut cases, family, name, value);
    }
    for (i, status) in crate::discovery::contract_fixture_statuses()
        .into_iter()
        .enumerate()
    {
        let page = DiscoveryPage {
            items: if i == 0 { vec![] } else { discovery_items() },
            total: if i == 0 { 0 } else { 48 },
            offset: 0,
        };
        case(
            &mut cases,
            "discoverySnapshot",
            format!("bootstrap-{i}"),
            json!({"page":page,"status":status}),
        );
    }
    for (i, item) in discovery_items().into_iter().enumerate() {
        let files = if item.status == "ready" {
            vec![DiscoveredFile {
                path: "catalogue/测试.bin".into(),
                length: 1024,
            }]
        } else {
            vec![]
        };
        case(
            &mut cases,
            "discoveryDetail",
            format!("item-{i}"),
            DiscoveryDetail {
                torrent: item,
                files,
                file_offset: 0,
            },
        );
    }
    for full in [false, true] {
        let options = CollectorOptions {
            dht_sniff: full,
            metadata_fetch: full,
            lsd: full,
            pex: full,
            public_tracker: full,
            max_metadata_bytes: if full { 268435456 } else { 1 },
            metadata_storage_bytes: full.then_some(9007199254740991),
            failed_retention_days: full.then_some(u32::MAX),
        };
        options.validate().unwrap();
        case(
            &mut cases,
            "collectorOptions",
            format!("limits-{full}"),
            options,
        );
    }
    // This endpoint uses json! rather than a DTO. Exercise the actual router;
    // normalize only process-global counter values, never names or value types.
    let router = crate::app::router(crate::state::AppState::new(
        TorrentTaskManager::new(),
        std::path::PathBuf::from("/contract-fixture"),
    ));
    let response = router
        .oneshot(
            Request::builder()
                .uri("/api/v1/traffic")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    let mut traffic: Value = serde_json::from_slice(&bytes).unwrap();
    for key in ["downloadedBytes", "uploadedBytes"] {
        assert!(traffic[key].is_u64());
        traffic[key] = json!(0);
    }
    case(&mut cases, "traffic", "process-counters", traffic);
    json!({"schemaVersion":1,"producer":"rbittorrent-service actual response serialization","cases":cases})
}
fn fixture_matches(expected: &Value, actual: &Value) -> Result<(), String> {
    if expected == actual {
        Ok(())
    } else {
        Err("API fixture drift: run tools/check-api-contracts.py --update, review the diff, and check both languages".into())
    }
}
#[tokio::test]
async fn api_contract_fixture_matches_rust_serialization() {
    let expected: Value = serde_json::from_slice(&std::fs::read(FIXTURE).unwrap()).unwrap();
    fixture_matches(&expected, &responses().await).unwrap();
}
#[tokio::test]
async fn api_contract_fixture_rejects_wire_drift() {
    let actual = responses().await;
    for (key, value) in [
        ("status", json!("future_state")),
        ("totalBytes", Value::Null),
        ("id", json!(10)),
    ] {
        let mut stale = actual.clone();
        stale["cases"][0]["response"][key] = value;
        assert!(fixture_matches(&stale, &actual).is_err());
    }
    let mut stale = actual.clone();
    stale["cases"][0]["response"]
        .as_object_mut()
        .unwrap()
        .remove("name");
    assert!(fixture_matches(&stale, &actual).is_err());
}
#[tokio::test]
#[ignore = "explicit fixture export tool; normal checks never rewrite expected responses"]
async fn api_contract_export_candidate() {
    let target = std::env::var_os("RBITTORRENT_API_CONTRACT_OUTPUT")
        .expect("explicit candidate output path required");
    let mut output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)
        .unwrap();
    let mut bytes = serde_json::to_vec_pretty(&responses().await).unwrap();
    bytes.push(b'\n');
    std::io::Write::write_all(&mut output, &bytes).unwrap();
}
