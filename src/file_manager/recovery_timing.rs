//! Aggregate recovery diagnostics. Serial/async-piece awaits include runtime scheduling;
//! blocking-piece work phases run inside one worker. Read preparation and the
//! submit/worker/observe intervals are separate, not syscall/CPU-only timings. Checkpoints count
//! logical exact-save acknowledgements. bytes_read counts successful read_exact
//! buffers only (partial bytes on failed reads are unknown).
use std::time::Instant;

#[derive(Clone, Copy)]
#[repr(usize)]
pub(super) enum Phase {
    Path,
    Open,
    Seek,
    Allocate,
    Read,
    Hash,
    Checkpoint,
    LockWait,
    State,
    Other,
    Pipeline,
}
#[derive(Default)]
struct HashDiagnostics {
    jobs: u64,
    queue_ns: u64,
    queue_max_ns: u64,
    observe_ns: u64,
    observe_max_ns: u64,
    run_max_ns: u64,
    lifecycle_ns: u64,
}
#[derive(Default)]
struct ReadDiagnostics {
    jobs: u64,
    prepare_ns: u64,
    queue_ns: u64,
    run_ns: u64,
    observe_ns: u64,
    lifecycle_ns: u64,
}
struct Active {
    start: Instant,
    last: Instant,
    phase: Phase,
    ns: [u64; 11],
    backend: &'static str,
    operation: &'static str,
    task_id: String,
    outcome: &'static str,
    emit: bool,
    sealed: bool,
    hash: HashDiagnostics,
    read: ReadDiagnostics,
}
#[derive(Default)]
pub(super) struct RecoveryTiming {
    active: Option<Box<Active>>,
    pub pipeline: bool,
    pub blocking_read: bool,
    work: [u64; 11],
    pub work_hash_ns: u64,
    pub pieces_considered: u64,
    pub pieces_read: u64,
    pub pieces_verified: u64,
    pub pieces_invalid: u64,
    pub bytes_read: u64,
    pub open_attempts: u64,
    pub opens: u64,
    pub read_attempts: u64,
    pub read_errors: u64,
    pub checkpoint_attempts: u64,
    pub checkpoint_writes: u64,
}
impl RecoveryTiming {
    pub fn new(backend: &'static str, operation: &'static str, task_id: &str) -> Self {
        if !tracing::enabled!(target: "rbittorrent::recovery_timing", tracing::Level::DEBUG) {
            return Self::default();
        }
        let now = Instant::now();
        Self {
            active: Some(Box::new(Active {
                start: now,
                last: now,
                phase: Phase::Other,
                ns: [0; 11],
                backend,
                operation,
                task_id: task_id.to_owned(),
                outcome: "dropped",
                emit: true,
                sealed: false,
                hash: HashDiagnostics::default(),
                read: ReadDiagnostics::default(),
            })),
            ..Self::default()
        }
    }
    pub fn enabled(&self) -> bool {
        self.active.is_some()
    }
    pub fn read_work(enabled: bool) -> Self {
        if !enabled {
            return Self::default();
        }
        let now = Instant::now();
        Self {
            active: Some(Box::new(Active {
                start: now,
                last: now,
                phase: Phase::Other,
                ns: [0; 11],
                backend: "",
                operation: "",
                task_id: String::new(),
                outcome: "dropped",
                emit: false,
                sealed: false,
                hash: HashDiagnostics::default(),
                read: ReadDiagnostics::default(),
            })),
            ..Self::default()
        }
    }
    /// Only joined workers with all four clock boundaries contribute. A worker
    /// verification error still has a complete lifecycle; a JoinError does not.
    /// Queue time includes spawn submission overhead; observation time includes
    /// worker epilogue/payload drop and dispatch/polling after verify returned.
    /// Neither interval isolates the runtime scheduler from those other costs.
    pub fn record_hash(
        &mut self,
        submitted: Instant,
        started: Instant,
        finished: Instant,
        observed: Instant,
    ) {
        let Some(active) = &mut self.active else {
            return;
        };
        let queue = nanos(started.duration_since(submitted));
        let run = nanos(finished.duration_since(started));
        let observe = nanos(observed.duration_since(finished));
        let lifecycle = nanos(observed.duration_since(submitted));
        active.hash.jobs += 1;
        active.hash.queue_ns += queue;
        active.hash.queue_max_ns = active.hash.queue_max_ns.max(queue);
        active.hash.observe_ns += observe;
        active.hash.observe_max_ns = active.hash.observe_max_ns.max(observe);
        active.hash.run_max_ns = active.hash.run_max_ns.max(run);
        active.hash.lifecycle_ns += lifecycle;
        self.work_hash_ns += run;
    }

    /// A completed read join, including missing/short/error results. Preparation
    /// precedes submission; work phases are sealed inside the worker. JoinError
    /// has no complete worker clock and contributes no fabricated read job.
    pub fn record_read(
        &mut self,
        prepare_started: Instant,
        submitted: Instant,
        started: Instant,
        finished: Instant,
        observed: Instant,
    ) {
        let Some(active) = &mut self.active else {
            return;
        };
        active.read.jobs += 1;
        active.read.prepare_ns += nanos(submitted.duration_since(prepare_started));
        active.read.queue_ns += nanos(started.duration_since(submitted));
        active.read.run_ns += nanos(finished.duration_since(started));
        active.read.observe_ns += nanos(observed.duration_since(finished));
        active.read.lifecycle_ns += nanos(observed.duration_since(submitted));
    }

    pub fn merge_read_work(&mut self, work: &mut Self) {
        // Taking/resetting prevents a prefetched result being counted twice when
        // it becomes the current piece in the next iteration.
        if let Some(active) = work.active.take() {
            for (total, ns) in self.work.iter_mut().zip(active.ns) {
                *total += ns;
            }
            if let Some(parent) = &mut self.active {
                parent.read.jobs += active.read.jobs;
                parent.read.prepare_ns += active.read.prepare_ns;
                parent.read.queue_ns += active.read.queue_ns;
                parent.read.run_ns += active.read.run_ns;
                parent.read.observe_ns += active.read.observe_ns;
                parent.read.lifecycle_ns += active.read.lifecycle_ns;
            }
        }
        self.pieces_considered += std::mem::take(&mut work.pieces_considered);
        self.pieces_read += std::mem::take(&mut work.pieces_read);
        self.bytes_read += std::mem::take(&mut work.bytes_read);
        self.open_attempts += std::mem::take(&mut work.open_attempts);
        self.opens += std::mem::take(&mut work.opens);
        self.read_attempts += std::mem::take(&mut work.read_attempts);
        self.read_errors += std::mem::take(&mut work.read_errors);
    }
    pub fn seal(&mut self) {
        self.phase(Phase::Other);
        if let Some(active) = &mut self.active {
            active.sealed = true;
        }
    }
    pub fn phase(&mut self, phase: Phase) {
        if let Some(active) = &mut self.active {
            if active.sealed {
                return;
            }
            let now = Instant::now();
            active.ns[active.phase as usize] += nanos(now.duration_since(active.last));
            active.last = now;
            active.phase = phase;
        }
    }
    pub fn finish(&mut self, result: &Result<(), Box<dyn std::error::Error>>) {
        if let Some(active) = &mut self.active {
            active.outcome = match result {
                Ok(()) => "ok",
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::Interrupted) =>
                {
                    "cancelled"
                }
                Err(_) => "error",
            };
        }
    }
}
fn nanos(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
impl Drop for RecoveryTiming {
    fn drop(&mut self) {
        self.phase(Phase::Other);
        let Some(active) = &self.active else {
            return;
        };
        if !active.emit {
            return;
        }
        // Use the same final timestamp as the phase accumulator: exact conservation.
        let elapsed_ns = nanos(active.last.duration_since(active.start));
        tracing::debug!(target: "rbittorrent::recovery_timing",
            schema = 4, pipeline = u64::from(self.pipeline),
            read_mode = if !self.pipeline {
                "serial"
            } else if self.blocking_read {
                "blocking_piece"
            } else {
                "async_piece"
            },
            backend = active.backend, task_id = active.task_id,
            operation = active.operation, outcome = active.outcome, elapsed_ns,
            path_ns = active.ns[0], open_ns = active.ns[1], seek_ns = active.ns[2],
            allocate_ns = active.ns[3], read_ns = active.ns[4], hash_ns = active.ns[5],
            checkpoint_ns = active.ns[6], lock_wait_ns = active.ns[7], state_ns = active.ns[8], other_ns = active.ns[9],
            pipeline_ns = active.ns[10],
            work_path_ns = self.work[0], work_open_ns = self.work[1], work_seek_ns = self.work[2],
            work_allocate_ns = self.work[3], work_read_ns = self.work[4], work_state_ns = self.work[8],
            work_other_ns = self.work[9], work_hash_ns = self.work_hash_ns,
            hash_jobs = active.hash.jobs,
            hash_queue_ns = active.hash.queue_ns, hash_queue_max_ns = active.hash.queue_max_ns,
            hash_observe_ns = active.hash.observe_ns, hash_observe_max_ns = active.hash.observe_max_ns,
            hash_run_max_ns = active.hash.run_max_ns, hash_lifecycle_ns = active.hash.lifecycle_ns,
            read_jobs = active.read.jobs, read_prepare_ns = active.read.prepare_ns,
            read_queue_ns = active.read.queue_ns, read_run_ns = active.read.run_ns,
            read_observe_ns = active.read.observe_ns, read_lifecycle_ns = active.read.lifecycle_ns,
            pieces_considered = self.pieces_considered, pieces_read = self.pieces_read,
            pieces_verified = self.pieces_verified, pieces_invalid = self.pieces_invalid,
            bytes_read = self.bytes_read, open_attempts = self.open_attempts, opens = self.opens,
            read_attempts = self.read_attempts, read_errors = self.read_errors,
            checkpoint_attempts = self.checkpoint_attempts, checkpoint_writes = self.checkpoint_writes,
            "recovery timing");
    }
}

#[cfg(test)]
mod tests {
    use crate::file_manager::{
        self as storage, FileManager, RuntimeDataManager, V2FileItem, V2FileManager,
    };
    use sha1::{Digest, Sha1};
    use std::{
        collections::HashMap,
        sync::{Arc, LazyLock, Mutex},
    };
    use tracing::{
        Event, Subscriber,
        field::{Field, Visit},
        instrument::WithSubscriber,
    };
    use tracing_subscriber::{layer::Context, prelude::*};
    type Rows = Arc<Mutex<Vec<HashMap<String, String>>>>;
    struct Collector(Rows);
    struct Fields(HashMap<String, String>);
    impl Visit for Fields {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().to_owned(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.insert(field.name().to_owned(), value.to_owned());
        }
        fn record_u64(&mut self, field: &Field, value: u64) {
            self.0.insert(field.name().to_owned(), value.to_string());
        }
    }
    impl<S: Subscriber> tracing_subscriber::Layer<S> for Collector {
        fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
            if event.metadata().target() == "rbittorrent::recovery_timing" {
                let mut fields = Fields(HashMap::new());
                event.record(&mut fields);
                self.0.lock().unwrap().push(fields.0);
            }
        }
    }
    static SILENT: LazyLock<tracing::Dispatch> =
        LazyLock::new(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
    fn capture(enabled: bool) -> (tracing::Dispatch, Rows) {
        LazyLock::force(&SILENT);
        let rows = Rows::default();
        let level = if enabled {
            tracing_subscriber::filter::LevelFilter::DEBUG
        } else {
            tracing_subscriber::filter::LevelFilter::INFO
        };
        (
            tracing::Dispatch::new(
                tracing_subscriber::registry()
                    .with(level)
                    .with(Collector(rows.clone())),
            ),
            rows,
        )
    }
    fn number(row: &HashMap<String, String>, name: &str) -> u64 {
        row[name].parse().unwrap()
    }
    fn conserved(row: &HashMap<String, String>) {
        let sum: u64 = [
            "path_ns",
            "open_ns",
            "seek_ns",
            "allocate_ns",
            "read_ns",
            "hash_ns",
            "checkpoint_ns",
            "lock_wait_ns",
            "state_ns",
            "other_ns",
            "pipeline_ns",
        ]
        .into_iter()
        .map(|key| number(row, key))
        .sum();
        assert_eq!(sum, number(row, "elapsed_ns"));
        assert_eq!(row["schema"], "4");
        assert_eq!(
            number(row, "hash_queue_ns")
                + number(row, "work_hash_ns")
                + number(row, "hash_observe_ns"),
            number(row, "hash_lifecycle_ns")
        );
        assert!(number(row, "hash_lifecycle_ns") <= number(row, "pipeline_ns"));
        for (maximum, total) in [
            ("hash_queue_max_ns", "hash_queue_ns"),
            ("hash_run_max_ns", "work_hash_ns"),
            ("hash_observe_max_ns", "hash_observe_ns"),
        ] {
            assert!(number(row, maximum) <= number(row, total));
        }
        assert_eq!(
            number(row, "read_queue_ns")
                + number(row, "read_run_ns")
                + number(row, "read_observe_ns"),
            number(row, "read_lifecycle_ns"),
        );
        assert!(
            number(row, "read_prepare_ns") + number(row, "read_lifecycle_ns")
                <= number(row, "pipeline_ns")
        );
        let read_work: u64 = [
            "work_path_ns",
            "work_open_ns",
            "work_seek_ns",
            "work_allocate_ns",
            "work_read_ns",
            "work_state_ns",
            "work_other_ns",
        ]
        .into_iter()
        .map(|key| number(row, key))
        .sum();
        if row["read_mode"] == "blocking_piece" {
            assert!(read_work <= number(row, "read_run_ns"));
            assert_eq!(number(row, "read_jobs"), number(row, "pieces_considered"));
        } else {
            for field in [
                "read_jobs",
                "read_prepare_ns",
                "read_queue_ns",
                "read_run_ns",
                "read_observe_ns",
                "read_lifecycle_ns",
            ] {
                assert_eq!(number(row, field), 0);
            }
            assert!(read_work <= number(row, "pipeline_ns"));
            assert_eq!(
                row["read_mode"],
                if number(row, "pipeline") == 1 {
                    "async_piece"
                } else {
                    "serial"
                },
            );
        }
        assert!(number(row, "opens") <= number(row, "open_attempts"));
        assert!(number(row, "read_errors") <= number(row, "read_attempts"));
        assert!(number(row, "checkpoint_writes") <= number(row, "checkpoint_attempts"));
    }

    #[tokio::test]
    async fn recovery_timing_v1_counts_corrupt_truncated_missing_payload_without_changing_repair() {
        for (payload, read, valid, bytes, opens, errors) in [
            (Some(b"goodbad!".as_slice()), 2, 1, 8, 2, 0),
            (Some(b"goodb".as_slice()), 1, 1, 4, 2, 1),
            (None, 0, 0, 0, 0, 0),
        ] {
            let root = tempfile::tempdir().unwrap();
            let mut file = storage::tests::single_file_item(
                root.path(),
                "payload.bin",
                4,
                vec![Sha1::digest(b"good").into(); 2],
                8,
            );
            file.finished_pieces = vec![true; 2];
            file.verified_pieces = vec![true; 2];
            file.refresh_selection_progress();
            if let Some(payload) = payload {
                tokio::fs::write(root.path().join("payload.bin"), payload)
                    .await
                    .unwrap();
            }
            let mut manager = RuntimeDataManager::new(
                root.path()
                    .join("state/files.json")
                    .to_string_lossy()
                    .into_owned(),
            );
            manager.files.insert(file.id.clone(), file.clone());
            let (dispatch, rows) = capture(true);
            async {
                manager.add_file(file.clone()).await.unwrap();
            }
            .with_subscriber(dispatch)
            .await;
            assert_eq!(
                manager.files[&file.id].verified_pieces,
                vec![valid == 1, false]
            );
            let rows = rows.lock().unwrap();
            assert_eq!(rows.len(), 1);
            let row = &rows[0];
            conserved(row);
            for (key, value) in [
                ("pieces_considered", 2),
                ("pieces_read", read),
                ("pieces_verified", valid),
                ("pieces_invalid", 2 - valid),
                ("bytes_read", bytes),
                ("open_attempts", 2),
                ("opens", opens),
                ("read_errors", errors),
                ("checkpoint_attempts", 1),
                ("checkpoint_writes", 1),
            ] {
                assert_eq!(number(row, key), value, "{key}");
            }
            assert_eq!(row["outcome"], "ok");
            assert_eq!(row["backend"], "v1");
        }
    }

    #[tokio::test]
    async fn recovery_timing_v2_real_scan_and_logical_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let metainfo = storage::tests::single_v2_metainfo(&["payload.bin"], b"good");
        let mut manager =
            V2FileManager::new(V2FileItem::new(metainfo, [0x86; 32], root.path().into()).unwrap());
        manager
            .enable_persistence(root.path().join("state"))
            .await
            .unwrap();
        tokio::fs::write(root.path().join("payload.bin"), b"good")
            .await
            .unwrap();
        let (dispatch, rows) = capture(true);
        async {
            manager.resume_from_disk().await.unwrap();
        }
        .with_subscriber(dispatch)
        .await;
        assert_eq!(manager.verified_pieces, vec![true]);
        let rows = rows.lock().unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        conserved(row);
        assert_eq!(row["backend"], "v2");
        assert_eq!(row["operation"], "resume_v2");
        for key in [
            "pieces_considered",
            "pieces_read",
            "pieces_verified",
            "open_attempts",
            "opens",
            "read_attempts",
            "checkpoint_attempts",
            "checkpoint_writes",
        ] {
            assert_eq!(number(row, key), 1, "{key}");
        }
        assert_eq!(number(row, "bytes_read"), 4);
        assert_eq!(number(row, "pieces_invalid"), 0);
    }

    #[tokio::test]
    async fn recovery_timing_error_cancel_and_dropped_wait_do_not_write_state() {
        let root = tempfile::tempdir().unwrap();
        let file = storage::tests::single_file_item(
            root.path(),
            "payload.bin",
            4,
            vec![Sha1::digest(b"good").into()],
            4,
        );
        let path = root.path().join("state/files.json");
        let mut manager = RuntimeDataManager::new(path.to_string_lossy().into_owned());
        let (dispatch, rows) = capture(true);
        async {
            let mut invalid = file.clone();
            invalid.dir_path = None;
            assert!(manager.add_file(invalid).await.is_err());
            let (_sender, stop) = tokio::sync::watch::channel(true);
            assert!(
                manager
                    .add_file_with_shutdown(file.clone(), Some(&stop))
                    .await
                    .is_err()
            );
            let reservations = storage::PAYLOAD_PATH_RESERVATIONS.lock().await;
            let mut pending = Box::pin(manager.add_file(file.clone()));
            assert!(futures_util::poll!(&mut pending).is_pending());
            drop(pending);
            drop(reservations);
        }
        .with_subscriber(dispatch)
        .await;
        assert!(!path.exists());
        assert!(!root.path().join("payload.bin").exists());
        assert!(manager.files.is_empty());
        let rows = rows.lock().unwrap();
        assert_eq!(rows.len(), 3);
        for (row, outcome) in rows.iter().zip(["error", "cancelled", "dropped"]) {
            conserved(row);
            assert_eq!(row["outcome"], outcome);
            assert_eq!(number(row, "checkpoint_attempts"), 0);
        }
    }

    #[tokio::test]
    async fn recovery_timing_disabled_and_ordinary_reads_emit_nothing() {
        let root = tempfile::tempdir().unwrap();
        let file = storage::tests::single_file_item(
            root.path(),
            "payload.bin",
            4,
            vec![Sha1::digest(b"good").into()],
            4,
        );
        let mut manager = RuntimeDataManager::new(
            root.path()
                .join("state/files.json")
                .to_string_lossy()
                .into_owned(),
        );
        let (dispatch, rows) = capture(false);
        async {
            manager.add_file(file.clone()).await.unwrap();
        }
        .with_subscriber(dispatch)
        .await;
        assert!(rows.lock().unwrap().is_empty());
        tokio::fs::write(root.path().join("payload.bin"), b"good")
            .await
            .unwrap();
        let (dispatch, rows) = capture(true);
        async {
            assert_eq!(
                FileManager::read_piece_from_file(&file, 0).await.unwrap(),
                b"good"
            );
        }
        .with_subscriber(dispatch)
        .await;
        assert!(rows.lock().unwrap().is_empty());
    }
}
