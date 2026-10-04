//! Query-only assembly over an owned runtime read model. Each request binds its
//! task header and runtime instance before awaiting that runtime, retaining the
//! telemetry handle read at query entry. The separate registry reads are not an
//! atomic transaction. Replacement during the runtime wait cannot replace these
//! bound values. Lists are per-task snapshots, not a cross-task transaction.
//! Nothing here publishes back into task state.
use super::runtime::RuntimeQuerySnapshot;
use super::*;
use crate::tracker::tracker_manager::{TrackerTelemetrySource, TrackerTelemetryStatus};

pub(super) struct TaskQueryHeader {
    pub(super) id: String,
    pub(super) status: TorrentTaskStatus,
    pub(super) started_at: u64,
    pub(super) source_type: TorrentTaskSourceType,
    pub(super) stop_reason: Option<TorrentTaskStopReason>,
    pub(super) peer_diagnostics: Vec<TorrentPeerDiagnosticSnapshot>,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn task_snapshot(
    id: String,
    status: TorrentTaskStatus,
    state: TorrentTaskState,
    started_at: u64,
    source_type: TorrentTaskSourceType,
    stop_reason: Option<TorrentTaskStopReason>,
    peer_diagnostics: Vec<TorrentPeerDiagnosticSnapshot>,
    tracker_telemetry: Option<TrackerTelemetry>,
) -> TorrentTaskSnapshot {
    let header = TaskQueryHeader {
        id,
        status,
        started_at,
        source_type,
        stop_reason,
        peer_diagnostics,
    };
    let runtime = state.query_snapshot().await;
    assemble_snapshot(header, runtime, tracker_telemetry.as_ref())
}

fn assemble_snapshot(
    header: TaskQueryHeader,
    runtime: RuntimeQuerySnapshot,
    tracker_telemetry: Option<&TrackerTelemetry>,
) -> TorrentTaskSnapshot {
    let rates = if matches!(
        header.status,
        TorrentTaskStatus::Running | TorrentTaskStatus::Stopping
    ) {
        runtime.rates
    } else {
        (0, 0)
    };
    let mut trackers = runtime
        .trackers
        .into_iter()
        .map(|url| TorrentTrackerSnapshot {
            status: if runtime.verified_trackers.contains(&url) {
                "working"
            } else {
                "not_contacted"
            },
            url: crate::tracker::tracker_manager::redact_tracker_url(&url),
            ..empty_tracker_snapshot_fields()
        })
        .collect::<Vec<_>>();
    append_runtime_trackers(&mut trackers, &runtime.verified_trackers);
    apply_tracker_telemetry(&mut trackers, tracker_telemetry);
    append_discovery_sources(&mut trackers, tracker_telemetry, runtime.private);
    TorrentTaskSnapshot {
        id: header.id,
        name: runtime.name,
        status: header.status,
        total_bytes: runtime.total_bytes,
        downloaded_bytes: runtime.downloaded_bytes,
        uploaded_bytes: runtime.uploaded_bytes,
        left_bytes: runtime.left_bytes,
        download_bytes_per_second: rates.0,
        upload_bytes_per_second: rates.1,
        started_at: header.started_at,
        download_path: runtime.download_path,
        source_type: header.source_type,
        verified_pieces: runtime.verified_pieces,
        selected_pieces: runtime.selected_pieces,
        connected_peers: runtime.connected_peers,
        stop_reason: header.stop_reason,
        piece_size: runtime.piece_size,
        file_count: runtime.files.len(),
        private: runtime.private,
        protocol: runtime.protocol,
        trackers,
        peers: runtime.peers,
        peer_diagnostics: header.peer_diagnostics,
        files: runtime.files,
    }
}

fn append_runtime_trackers(trackers: &mut Vec<TorrentTrackerSnapshot>, verified: &[String]) {
    for tracker in verified {
        let url = crate::tracker::tracker_manager::redact_tracker_url(tracker);
        if !trackers.iter().any(|existing| existing.url == url) {
            trackers.push(TorrentTrackerSnapshot {
                url,
                status: "working",
                ..empty_tracker_snapshot_fields()
            });
        }
    }
}

fn empty_tracker_snapshot_fields() -> TorrentTrackerSnapshot {
    TorrentTrackerSnapshot {
        url: String::new(),
        status: "not_contacted",
        source: "torrent",
        tier: None,
        seeders: None,
        leechers: None,
        downloaded: None,
        returned_peers: None,
        next_announce_at: None,
        message: None,
    }
}

pub(super) fn apply_tracker_telemetry(
    trackers: &mut Vec<TorrentTrackerSnapshot>,
    telemetry: Option<&TrackerTelemetry>,
) {
    let Some(telemetry) = telemetry else {
        return;
    };
    for observed in telemetry.snapshot() {
        let url = crate::tracker::tracker_manager::redact_tracker_url(&observed.url);
        let snapshot = TorrentTrackerSnapshot {
            url: url.clone(),
            status: match observed.status {
                TrackerTelemetryStatus::NotContacted => "not_contacted",
                TrackerTelemetryStatus::Updating => "updating",
                TrackerTelemetryStatus::Working => "working",
                TrackerTelemetryStatus::Empty => "empty",
                TrackerTelemetryStatus::CoolingDown => "cooling_down",
                TrackerTelemetryStatus::Rejected => "rejected",
                TrackerTelemetryStatus::Failed => "failed",
            },
            source: match observed.source {
                TrackerTelemetrySource::Torrent => "torrent",
                TrackerTelemetrySource::Public => "public",
                TrackerTelemetrySource::Tex => "tex",
                TrackerTelemetrySource::Local => "local",
            },
            tier: observed.tier,
            seeders: observed.seeders,
            leechers: observed.leechers,
            downloaded: observed.downloaded,
            returned_peers: observed.returned_peers,
            next_announce_at: observed.next_announce_at,
            message: observed.message,
        };
        if let Some(existing) = trackers.iter_mut().find(|tracker| tracker.url == url) {
            *existing = snapshot;
        } else {
            trackers.push(snapshot);
        }
    }
}

pub(super) fn append_discovery_sources(
    trackers: &mut Vec<TorrentTrackerSnapshot>,
    telemetry: Option<&TrackerTelemetry>,
    private: bool,
) {
    let fallback = TrackerTelemetry::default();
    let telemetry = telemetry.unwrap_or(&fallback);
    let configured_sources = telemetry.discovery_snapshot();
    let mut sources = Vec::new();
    for source in ["dht", "pex", "lsd", "tex"] {
        let configured = configured_sources
            .iter()
            .any(|(name, enabled)| *name == source && *enabled);
        let url = match source {
            "dht" => "DHT",
            "pex" => "PeX",
            "lsd" => "LSD",
            "tex" => "TEX",
            _ => continue,
        };
        let enabled = configured && !private;
        let result = telemetry.discovery_result(source);
        let message = if private {
            "Disabled for private torrents".to_owned()
        } else if !configured {
            "Unavailable in this task's runtime configuration".to_owned()
        } else if result.status == Some("failed") {
            "Last discovery attempt failed; existing peer connections continue".to_owned()
        } else if source == "tex" && result.returned.is_some() {
            format!(
                "Received {} tracker candidates; verified {} during this task",
                result.observations, result.verified
            )
        } else if let Some(count) = result.returned {
            format!(
                "Last result: {count} peer candidates; {} observations during this task (may repeat)",
                result.observations
            )
        } else {
            "Enabled; waiting for the first discovery result".to_owned()
        };
        sources.push(TorrentTrackerSnapshot {
            url: url.to_owned(),
            status: if enabled {
                result.status.unwrap_or("enabled")
            } else {
                "disabled"
            },
            source,
            returned_peers: (enabled && source != "tex")
                .then_some(result.returned)
                .flatten(),
            message: Some(message),
            ..empty_tracker_snapshot_fields()
        });
    }
    sources.sort_by_key(|item| match item.source {
        "dht" => 0,
        "pex" => 1,
        "lsd" => 2,
        _ => 3,
    });
    trackers.splice(0..0, sources);
}

#[cfg(test)]
mod tests;
