//! Real loopback download baseline. See tools/download-baseline/README.md.
//! Fixture generation, seed CPU/RSS, and validation are in this process; only
//! runner startup through awaited runner completion contributes to download_seconds.
#[cfg(feature = "checkpoint-blocking-diagnostics")]
#[path = "download_baseline/checkpoint_trace.rs"]
mod checkpoint_trace;
#[path = "download_baseline/fixture.rs"]
mod fixture;
#[path = "download_baseline/seed.rs"]
mod seed;

use std::{
    collections::{HashMap, HashSet},
    error::Error,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use rbittorrent::{
    file_manager::RuntimeDataManager,
    lsd::SharedLsdService,
    metainfo::MetainfoDocument,
    peer::transport::{OutboundPeerConnector, bind_peer_services_on_same_port},
    torrent_runner::{
        PreparationContext, PreparedTorrent, PreparedV2Torrent, prepare_v2_torrent_file,
        run_prepared_torrent, run_prepared_v2_torrent_with_super_seed_and_shutdown,
    },
    tracker::tracker_manager::TrackerManager,
};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::watch,
    task::{JoinSet, LocalSet},
};

const POLL_MS: u64 = 5;
const PEER_ID: [u8; 20] = *b"-RB0001-BASELINE0001";

type AnyResult<T> = Result<T, Box<dyn Error>>;

struct Options {
    kind: String,
    tasks: usize,
    mib: usize,
    piece_kib: usize,
    storage_layout: String,
    checkpoint_timing: String,
    checkpoint_trace: Option<PathBuf>,
}
impl Options {
    fn parse() -> AnyResult<Self> {
        let mut opts = Self {
            kind: "v1".into(),
            tasks: 1,
            mib: 32,
            piece_kib: 256,
            storage_layout: "isolated".into(),
            checkpoint_timing: "on".into(),
            checkpoint_trace: None,
        };
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            if arg == "--help" || arg == "-h" {
                eprintln!(
                    "download_baseline --kind v1|hybrid|v2 --tasks 1|4 --mib N --piece-kib N --storage-layout isolated|shared --checkpoint-timing on|off [--checkpoint-trace PATH]\nPrivate loopback fixtures; stdout is one JSON result, tracing goes to stderr."
                );
                std::process::exit(0);
            }
            let value = args
                .next()
                .ok_or_else(|| format!("missing value for {arg}"))?;
            match arg.as_str() {
                "--kind" => opts.kind = value,
                "--tasks" => opts.tasks = value.parse()?,
                "--mib" => opts.mib = value.parse()?,
                "--piece-kib" => opts.piece_kib = value.parse()?,
                "--storage-layout" => opts.storage_layout = value,
                "--checkpoint-timing" => opts.checkpoint_timing = value,
                "--checkpoint-trace" => opts.checkpoint_trace = Some(value.into()),
                _ => return Err(format!("unknown option {arg}").into()),
            }
        }
        if !matches!(opts.kind.as_str(), "v1" | "hybrid" | "v2") || !matches!(opts.tasks, 1 | 4) {
            return Err("kind must be v1/hybrid/v2; tasks must be 1 or 4".into());
        }
        if !matches!(opts.storage_layout.as_str(), "isolated" | "shared") {
            return Err("storage-layout must be isolated or shared".into());
        }
        if !matches!(opts.checkpoint_timing.as_str(), "on" | "off") {
            return Err("checkpoint-timing must be on or off".into());
        }
        if opts.mib == 0
            || opts.mib > 4096
            || opts.piece_kib < 16
            || opts.piece_kib > 16384
            || !opts.piece_kib.is_power_of_two()
        {
            return Err(
                "mib must be 1..4096; piece-kib must be a power of two in 16..16384".into(),
            );
        }
        #[cfg(not(feature = "checkpoint-blocking-diagnostics"))]
        if opts.checkpoint_trace.is_some() {
            return Err("checkpoint-trace requires the checkpoint-blocking-diagnostics Cargo feature and --cfg tokio_unstable".into());
        }
        if opts
            .checkpoint_trace
            .as_ref()
            .is_some_and(|path| path.exists())
        {
            return Err("checkpoint-trace output must not already exist".into());
        }
        Ok(opts)
    }
}

enum Prepared {
    V1(Box<PreparedTorrent>),
    V2(Box<PreparedV2Torrent>),
}
struct Task {
    index: usize,
    torrent: PathBuf,
    download: PathBuf,
    checkpoint: PathBuf,
    id: String,
    prepared: Prepared,
    tracker: Arc<TrackerManager>,
}
#[derive(Deserialize)]
struct Checkpoint {
    verified_pieces: Vec<bool>,
    finished_pieces: Vec<bool>,
}
impl Checkpoint {
    fn complete(&self, count: usize) -> bool {
        self.verified_pieces.len() == count
            && self.finished_pieces.len() == count
            && self.verified_pieces.iter().all(|v| *v)
            && self.finished_pieces.iter().all(|v| *v)
    }
}
#[derive(Serialize)]
struct TaskResult {
    task: usize,
    task_id: String,
    verified_bytes: u64,
    verified: bool,
    checkpoint_complete: bool,
    elapsed_seconds: f64,
    persisted_complete_observed_seconds: f64,
}
#[derive(Serialize)]
struct Summary {
    schema_version: u32,
    kind: String,
    storage_layout: String,
    checkpoint_timing: String,
    tasks: usize,
    mib_per_task: usize,
    piece_kib: usize,
    total_verified_bytes: u64,
    download_seconds: f64,
    shutdown_ms: f64,
    persisted_complete_observed_seconds: f64,
    aggregate_wall_seconds: f64,
    setup_seconds: f64,
    validation_seconds: f64,
    completion_observer: &'static str,
    poll_interval_ms: u64,
    task_results: Vec<TaskResult>,
}

#[tokio::main]
async fn main() -> AnyResult<()> {
    let opts = Options::parse()?;
    if cfg!(debug_assertions) {
        return Err("performance baseline requires a release build".into());
    }
    let filter = if opts.checkpoint_timing == "on" {
        "info,rbittorrent::checkpoint_timing=debug"
    } else {
        "info"
    };
    use tracing_subscriber::{Layer, layer::SubscriberExt, util::SubscriberInitExt};
    let formatter = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .with_filter(tracing_subscriber::EnvFilter::new(filter));
    #[cfg(feature = "checkpoint-blocking-diagnostics")]
    let capture = opts
        .checkpoint_trace
        .as_ref()
        .map(|_| checkpoint_trace::Capture::new(checkpoint_trace::CAPACITY));
    let subscriber = tracing_subscriber::registry().with(formatter);
    #[cfg(feature = "checkpoint-blocking-diagnostics")]
    let subscriber = subscriber.with(capture.clone().map(|layer| {
        layer.with_filter(tracing_subscriber::filter::filter_fn(
            checkpoint_trace::selected,
        ))
    }));
    subscriber.init();
    #[cfg(feature = "checkpoint-blocking-diagnostics")]
    let trace_path = opts.checkpoint_trace.clone();
    let result = LocalSet::new().run_until(run(opts)).await;
    #[cfg(feature = "checkpoint-blocking-diagnostics")]
    if let (Some(capture), Some(path)) = (capture, trace_path) {
        let report = capture.report(result.is_ok());
        checkpoint_trace::write_report(&path, &report)?;
        if !report.complete {
            if let Err(error) = result {
                return Err(error);
            }
            return Err("checkpoint blocking diagnostic capture incomplete; inspect trace JSON (requires --cfg tokio_unstable and supported Tokio spans)".into());
        }
    }
    let summary = result?;
    println!("{}", serde_json::to_string(&summary)?);
    Ok(())
}

async fn read_checkpoint(path: &Path) -> AnyResult<Option<Checkpoint>> {
    match tokio::fs::read(path).await {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn run(opts: Options) -> AnyResult<Summary> {
    let overall_start = Instant::now();
    let directory = tempfile::tempdir()?;
    let piece_length = opts.piece_kib * 1024;
    let data = Arc::new(fixture::payload(opts.mib * 1024 * 1024));
    let piece_count = data.len().div_ceil(piece_length);
    let mut servers = seed::Servers::new();
    let (listener, utp) = bind_peer_services_on_same_port(
        std::net::Ipv4Addr::LOCALHOST.into(),
        &[0],
        Duration::from_secs(5),
        1024 * 1024,
    )
    .await?;
    let address = listener.local_addr()?;
    // The existing v1 preparer requires an LSD service. Private metadata leaves
    // lsd_peers=None and registers no route; this loopback socket never announces.
    let lsd = if opts.kind == "v2" {
        None
    } else {
        Some(SharedLsdService::bind(address).await?)
    };
    let mut tasks = Vec::new();
    for index in 0..opts.tasks {
        // Match production: tracker selection/generation and telemetry belong to
        // one torrent, even when its network listener is shared.
        let tracker = Arc::new(TrackerManager::new());
        let name = format!("baseline-{index}");
        let download = if opts.storage_layout == "shared" {
            directory.path().join("download-shared")
        } else {
            directory.path().join(format!("download-{index}"))
        };
        // Pure v2 paths are relative to the download root, without the v1
        // torrent-name directory. Keep isolated fixtures byte-for-byte stable.
        let payload_name = if opts.kind == "v2" && opts.storage_layout == "shared" {
            format!("baseline-{index}.bin")
        } else {
            "payload.bin".to_string()
        };
        let torrent = directory.path().join(format!("{name}.torrent"));
        let (seed_listener, tracker_url) = servers.bind().await?;
        let encoded = fixture::metainfo(
            &opts.kind,
            &name,
            &payload_name,
            &tracker_url,
            &data,
            piece_length,
        )?;
        let document = MetainfoDocument::parse(&encoded)?;
        let identity = document.identity();
        let id = identity.persistent_id();
        servers.seed(
            seed_listener,
            identity.wire_info_hash(),
            opts.kind != "v1",
            Arc::clone(&data),
            piece_length,
        );
        tokio::fs::write(&torrent, encoded).await?;
        let (prepared, checkpoint) = if opts.kind == "v2" {
            let prepared = prepare_v2_torrent_file(&torrent, &download).await?;
            if !prepared.file_manager.file().metainfo.private {
                return Err("v2 fixture must be private".into());
            }
            let checkpoint = download.join(".rbittorrent").join(format!("{id}.v2.json"));
            (Prepared::V2(Box::new(prepared)), checkpoint)
        } else {
            let mut prepared = PreparationContext::new(Arc::clone(&tracker), PEER_ID)
                .with_shared_services(listener.clone(), lsd.clone(), Some(utp.clone()))
                .with_tracker_source_ips(vec![address.ip()])
                .prepare(torrent.to_string_lossy().into_owned(), download.clone())
                .await?
                .into_result()?;
            if prepared.input.lsd_peers.is_some()
                || prepared.input.dht_runtime.is_some()
                || !prepared
                    .input
                    .shared_state
                    .lock()
                    .await
                    .file_manager
                    .file()
                    .metainfo
                    .private
            {
                return Err("private fixture unexpectedly enabled decentralized discovery".into());
            }
            prepared.input.outbound_connector = OutboundPeerConnector::tcp_only();
            (
                Prepared::V1(Box::new(prepared)),
                download.join(format!("{name}.rbittorrent")),
            )
        };
        tasks.push(Task {
            index,
            torrent,
            download,
            checkpoint,
            id,
            prepared,
            tracker,
        });
    }
    let setup_seconds = overall_start.elapsed().as_secs_f64();
    let (shutdown, _) = watch::channel(false);
    let mut runners = JoinSet::new();
    let mut validation = Vec::new();
    let start = Instant::now();
    for task in tasks {
        validation.push((
            task.index,
            task.torrent,
            task.download,
            task.checkpoint,
            task.id,
        ));
        let tracker = task.tracker;
        let stop = shutdown.clone();
        runners.spawn_local(async move {
            let result: Result<(), String> = match task.prepared {
                Prepared::V1(prepared) => {
                    let result = run_prepared_torrent(*prepared, stop)
                        .await
                        .map_err(|e| e.to_string())?;
                    if !result.outbound_failures.is_empty()
                        || result
                            .peer_service
                            .sessions
                            .iter()
                            .any(|s| s.result.is_err())
                    {
                        return Err(format!(
                            "task {} had failed peer sessions: {:?}",
                            task.index, result.outbound_failures
                        ));
                    }
                    let shared = result.peer_service.shared.lock().await;
                    if shared.file_manager.left != 0 {
                        return Err(format!("task {} stopped incomplete", task.index));
                    }
                    Ok(())
                }
                Prepared::V2(prepared) => {
                    let result = run_prepared_v2_torrent_with_super_seed_and_shutdown(
                        *prepared,
                        false,
                        &tracker,
                        None,
                        None,
                        &OutboundPeerConnector::tcp_only(),
                        PEER_ID,
                        address.port(),
                        &[address.ip()],
                        Duration::from_secs(5),
                        Duration::from_secs(5),
                        Duration::from_secs(60),
                        1024 * 1024,
                        stop.subscribe(),
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                    if !result.outbound_failures.is_empty() || result.file_manager.left != 0 {
                        return Err(format!(
                            "task {} failed or stopped incomplete: {:?}",
                            task.index, result.outbound_failures
                        ));
                    }
                    Ok(())
                }
            };
            result?;
            Ok::<_, String>((task.index, start.elapsed().as_secs_f64()))
        });
    }
    let mut observed = vec![None; opts.tasks];
    let mut completed = vec![None; opts.tasks];
    let monitor_result: AnyResult<()> = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
        loop {
            while let Some(joined) = runners.try_join_next() {
                let (index, elapsed) = joined??;
                completed[index] = Some(elapsed);
            }
            for (index, _, _, checkpoint, _) in &validation {
                if observed[*index].is_none()
                    && read_checkpoint(checkpoint)
                        .await?
                        .is_some_and(|s| s.complete(piece_count))
                {
                    observed[*index] = Some(start.elapsed().as_secs_f64());
                }
            }
            if observed.iter().all(Option::is_some) {
                break;
            }
            if runners.is_empty() {
                return Err("all runners exited without complete durable checkpoints".into());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err("download exceeded 300 seconds".into());
            }
            tokio::time::sleep(Duration::from_millis(POLL_MS)).await;
        }
        Ok(())
    }
    .await;
    // Notify every runner before awaiting any; keep fixtures alive through cleanup.
    let shutdown_started = Instant::now();
    shutdown.send_replace(true);
    let mut runner_error = None;
    while let Some(joined) = runners.join_next().await {
        match joined {
            Ok(Ok((index, elapsed))) => completed[index] = Some(elapsed),
            Ok(Err(error)) => {
                runner_error.get_or_insert(error);
            }
            Err(error) => {
                runner_error.get_or_insert(error.to_string());
            }
        }
    }
    let shutdown_ms = shutdown_started.elapsed().as_secs_f64() * 1000.0;
    let download_seconds = start.elapsed().as_secs_f64();
    let server_result = servers.finish().await;
    monitor_result?;
    if let Some(error) = runner_error {
        return Err(error.into());
    }
    server_result?;
    let validation_started = Instant::now();
    let mut task_results = Vec::new();
    let mut expected_manifests: HashMap<PathBuf, HashSet<String>> = HashMap::new();
    for (_, _, download, _, id) in &validation {
        if !expected_manifests
            .entry(download.clone())
            .or_default()
            .insert(id.clone())
        {
            return Err("fixture task identities overlap".into());
        }
    }
    let mut restored_manifests = HashMap::new();
    if opts.kind != "v2" {
        for (download, expected_ids) in &expected_manifests {
            let mut restored = RuntimeDataManager::new(
                download
                    .join(".rbittorrent/files.json")
                    .to_string_lossy()
                    .into_owned(),
            )
            .with_split_checkpoints();
            restored.load_data().await?;
            if restored.files.keys().cloned().collect::<HashSet<_>>() != *expected_ids {
                return Err("restored manifest does not contain exactly its fixture tasks".into());
            }
            restored_manifests.insert(download.clone(), restored);
        }
    }
    let mut verified_payload_paths = HashSet::new();
    for (index, torrent, download, checkpoint, id) in validation {
        if !read_checkpoint(&checkpoint)
            .await?
            .is_some_and(|s| s.complete(piece_count))
        {
            return Err(format!("task {index}: complete checkpoint missing after shutdown").into());
        }
        let payload_path = if opts.kind == "v2" {
            let restored = prepare_v2_torrent_file(torrent, &download).await?;
            let file = restored.file_manager.file();
            if file.left != 0
                || file.verified_pieces.len() != piece_count
                || !file.verified_pieces.iter().all(|v| *v)
            {
                return Err(format!("task {index}: v2 resume verification failed").into());
            }
            file.metainfo.info.files[0]
                .path
                .iter()
                .fold(download, |path, part| path.join(part))
        } else {
            let restored = restored_manifests
                .get(&download)
                .ok_or("restored manifest absent")?;
            let file = restored.files.get(&id).ok_or("restored task absent")?;
            if file.left != 0
                || file.verified_pieces.len() != piece_count
                || !file.verified_pieces.iter().all(|v| *v)
            {
                return Err(format!("task {index}: resume completion bits missing").into());
            }
            file.get_file_absolute_path(0)
                .ok_or("restored payload path missing")?
        };
        if !verified_payload_paths.insert(tokio::fs::canonicalize(&payload_path).await?) {
            return Err("fixture tasks restored to overlapping payload paths".into());
        }
        if tokio::fs::read(&payload_path).await? != *data {
            return Err(format!("task {index}: payload bytes differ").into());
        }
        task_results.push(TaskResult {
            task: index,
            task_id: id,
            verified_bytes: data.len() as u64,
            verified: true,
            checkpoint_complete: true,
            elapsed_seconds: completed[index].ok_or("runner completion unobserved")?,
            persisted_complete_observed_seconds: observed[index]
                .ok_or("checkpoint completion unobserved")?,
        });
    }
    let validation_seconds = validation_started.elapsed().as_secs_f64();
    let persisted_complete_observed_seconds =
        observed.into_iter().flatten().fold(0.0_f64, f64::max);
    Ok(Summary {
        schema_version: 2,
        kind: opts.kind,
        storage_layout: opts.storage_layout,
        checkpoint_timing: opts.checkpoint_timing,
        tasks: opts.tasks,
        mib_per_task: opts.mib,
        piece_kib: opts.piece_kib,
        total_verified_bytes: data.len() as u64 * opts.tasks as u64,
        download_seconds,
        shutdown_ms,
        persisted_complete_observed_seconds,
        aggregate_wall_seconds: overall_start.elapsed().as_secs_f64(),
        setup_seconds,
        validation_seconds,
        completion_observer: "persisted_checkpoint_poll",
        poll_interval_ms: POLL_MS,
        task_results,
    })
}
