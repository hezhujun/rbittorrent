//! Real-file tests for the recovery-only, one-blocking-job reader.
use crate::file_manager::recovery_pipeline::{
    self as pipeline, HashJob, Hooks as PipelineHooks, PieceBuffer, ReadError, ReadWork,
};
use crate::file_manager::recovery_timing::{Phase, RecoveryTiming};
use crate::file_manager::{self as storage, FileItem, FileManager};
use crate::metainfo::{
    MetainfoDirectoryFileInfo, MetainfoDirectoryInfo, MetainfoFile, MetainfoV2, MetainfoV2File,
    calculate_v2_file_root, calculate_v2_piece_hash,
};
use sha1::{Digest, Sha1};
use std::{
    collections::HashMap,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, Condvar, LazyLock, Mutex, Weak},
    thread::ThreadId,
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use tracing::{
    Event as TraceEvent, Subscriber,
    field::{Field, Visit},
    instrument::WithSubscriber,
};
use tracing_subscriber::{layer::Context, prelude::*};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Boundary {
    Started,
    Finished,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Observation {
    boundary: Boundary,
    task: tokio::task::Id,
    thread: ThreadId,
}
#[derive(Default)]
struct Gate {
    released: Mutex<bool>,
    changed: Condvar,
}
impl Gate {
    fn wait(&self) {
        drop(
            self.changed
                .wait_while(self.released.lock().unwrap(), |released| !*released)
                .unwrap(),
        );
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}
pub(super) struct Hooks {
    history: Mutex<Vec<Observation>>,
    events: mpsc::UnboundedSender<Boundary>,
    gate: Option<Arc<Gate>>,
}
impl Hooks {
    fn record(&self, boundary: Boundary) {
        self.history.lock().unwrap().push(Observation {
            boundary,
            task: tokio::task::id(),
            thread: std::thread::current().id(),
        });
        let _ = self.events.send(boundary);
    }
    pub(super) fn started(&self) {
        self.record(Boundary::Started);
        if let Some(gate) = &self.gate {
            gate.wait();
        }
    }
    pub(super) fn finished(&self) {
        self.record(Boundary::Finished);
    }
}
type HookMap = HashMap<(PathBuf, usize), Weak<Hooks>>;
static HOOKS: LazyLock<Mutex<HookMap>> = LazyLock::new(Default::default);
pub(super) fn hooks_for(directory: &Path, index: usize) -> Option<Arc<Hooks>> {
    HOOKS
        .lock()
        .unwrap()
        .get(&(directory.to_owned(), index))
        .and_then(Weak::upgrade)
}
struct Installed {
    key: (PathBuf, usize),
    hooks: Arc<Hooks>,
    events: mpsc::UnboundedReceiver<Boundary>,
}
impl Installed {
    fn new(root: &Path, index: usize, gated: bool) -> Self {
        let (events, receiver) = mpsc::unbounded_channel();
        let hooks = Arc::new(Hooks {
            history: Mutex::new(Vec::new()),
            events,
            gate: gated.then(|| Arc::new(Gate::default())),
        });
        let key = (root.to_owned(), index);
        assert!(
            HOOKS
                .lock()
                .unwrap()
                .insert(key.clone(), Arc::downgrade(&hooks))
                .is_none()
        );
        Self {
            key,
            hooks,
            events: receiver,
        }
    }
    fn release(&self) {
        if let Some(gate) = &self.hooks.gate {
            gate.release();
        }
    }
    fn assert_one_completed_worker(&self, caller: ThreadId) {
        let history = self.hooks.history.lock().unwrap();
        assert_eq!(
            history.len(),
            2,
            "one read must enter and leave exactly one worker"
        );
        assert_eq!(history[0].boundary, Boundary::Started);
        assert_eq!(history[1].boundary, Boundary::Finished);
        assert_eq!(history[0].task, history[1].task);
        assert_eq!(history[0].thread, history[1].thread);
        assert_ne!(
            history[0].thread, caller,
            "file operations run outside the async caller thread"
        );
    }
}
impl Drop for Installed {
    fn drop(&mut self) {
        self.release();
        HOOKS.lock().unwrap().remove(&self.key);
    }
}
async fn wait_started<F: Future>(work: &mut Pin<Box<F>>, installed: &mut Installed) {
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            event=installed.events.recv()=>assert_eq!(event,Some(Boundary::Started)),
            _=work.as_mut()=>panic!("worker returned before its gate"),
        }
    })
    .await
    .expect("worker progress deadline, not a throughput threshold");
}
fn counters(work: &ReadWork) -> [u64; 7] {
    let t = &work.timing;
    [
        t.pieces_considered,
        t.pieces_read,
        t.open_attempts,
        t.opens,
        t.read_attempts,
        t.read_errors,
        t.bytes_read,
    ]
}
fn take_piece(work: ReadWork) -> PieceBuffer {
    match work.result {
        Ok(piece) => piece,
        Err(error) => panic!("unexpected read failure: {}", error.into_box()),
    }
}
fn assert_error(work: ReadWork, kind: std::io::ErrorKind) {
    match work.result {
        Err(ReadError::Io(error)) => assert_eq!(error.kind(), kind),
        _ => panic!("expected the original I/O error kind"),
    }
}
fn single(root: &Path, data: &[u8], piece: usize) -> FileItem {
    storage::tests::single_file_item(
        root,
        "payload.bin",
        piece as i64,
        data.chunks(piece)
            .map(|bytes| Sha1::digest(bytes).into())
            .collect(),
        data.len() as u64,
    )
}
async fn directory(root: &Path, padding: bool) -> FileItem {
    tokio::fs::create_dir(root.join("bundle")).await.unwrap();
    tokio::fs::write(root.join("bundle/a.bin"), b"abc")
        .await
        .unwrap();
    tokio::fs::write(
        root.join("bundle/b.bin"),
        if padding {
            b"def".as_slice()
        } else {
            b"defgh".as_slice()
        },
    )
    .await
    .unwrap();
    let expected = if padding {
        b"abc\0\0def".as_slice()
    } else {
        b"abcdefgh".as_slice()
    };
    let mut item =
        storage::tests::single_file_item(root, "bundle", 8, vec![Sha1::digest(expected).into()], 8);
    let entry = |name: &str, length: u64, pad: bool| MetainfoDirectoryFileInfo {
        length,
        path: vec![name.to_owned()],
        attributes: crate::metainfo::MetainfoFileAttributes {
            padding: pad,
            ..Default::default()
        },
        sha1: None,
        symlink_path: None,
    };
    let mut files = vec![entry("a.bin", 3, false)];
    if padding {
        files.push(entry("virtual-pad", 2, true));
    }
    files.push(entry("b.bin", if padding { 3 } else { 5 }, false));
    item.metainfo.info.file_info = MetainfoFile::Directory(MetainfoDirectoryInfo { files });
    item
}

#[tokio::test]
async fn recovery_read_single_and_cross_file_padding_use_one_worker_and_one_result() {
    let caller = std::thread::current().id();
    let root = tempfile::tempdir().unwrap();
    let data = b"abcdefghijk";
    tokio::fs::write(root.path().join("payload.bin"), data)
        .await
        .unwrap();
    let file = single(root.path(), data, 4);
    for (index, expected) in [(1, b"efgh".as_slice()), (2, b"ijk".as_slice())] {
        let installed = Installed::new(root.path(), index, false);
        let work =
            FileManager::read_recovery_piece(&file, index, false, &PipelineHooks::default()).await;
        assert_eq!(counters(&work), [1, 1, 1, 1, 1, 0, expected.len() as u64]);
        assert_eq!(take_piece(work).as_slice(), expected);
        installed.assert_one_completed_worker(caller);
    }
    for padding in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let file = directory(root.path(), padding).await;
        let installed = Installed::new(root.path(), 0, false);
        let work =
            FileManager::read_recovery_piece(&file, 0, false, &PipelineHooks::default()).await;
        assert_eq!(
            counters(&work),
            [1, 1, 2, 2, 2, 0, if padding { 6 } else { 8 }]
        );
        assert_eq!(
            take_piece(work).as_slice(),
            if padding { b"abc\0\0def" } else { b"abcdefgh" }
        );
        installed.assert_one_completed_worker(caller);
        assert!(!root.path().join("bundle/virtual-pad").exists());
    }
}

#[tokio::test]
async fn recovery_read_later_missing_or_short_chunk_preserves_completed_prefix_counts() {
    let caller = std::thread::current().id();
    for missing in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let file = directory(root.path(), false).await;
        let path = root.path().join("bundle/b.bin");
        if missing {
            tokio::fs::remove_file(&path).await.unwrap();
        } else {
            tokio::fs::write(&path, b"d").await.unwrap();
        }
        let installed = Installed::new(root.path(), 0, false);
        let work =
            FileManager::read_recovery_piece(&file, 0, false, &PipelineHooks::default()).await;
        assert_eq!(
            counters(&work),
            if missing {
                [1, 0, 2, 1, 1, 0, 3]
            } else {
                [1, 0, 2, 2, 2, 1, 3]
            }
        );
        assert_error(
            work,
            if missing {
                std::io::ErrorKind::NotFound
            } else {
                std::io::ErrorKind::UnexpectedEof
            },
        );
        installed.assert_one_completed_worker(caller);
        if missing {
            assert!(!path.exists());
        } else {
            assert_eq!(tokio::fs::read(path).await.unwrap(), b"d");
        }
    }
}

async fn v2_files(root: &Path) -> (MetainfoV2, Vec<u8>, Vec<u8>) {
    let size = 16 * 1024;
    let first = vec![0x31; size + 3];
    let second = vec![0x7a; size - 3];
    tokio::fs::write(root.join("a.bin"), &first).await.unwrap();
    tokio::fs::write(root.join("b.bin"), &second).await.unwrap();
    let mut meta = storage::tests::single_v2_metainfo(&["a.bin"], &first);
    meta.info.files.push(MetainfoV2File {
        path: vec!["b.bin".into()],
        length: second.len() as u64,
        pieces_root: calculate_v2_file_root(&second),
    });
    for bytes in [&first, &second] {
        if bytes.len() > size {
            meta.piece_layers.insert(
                calculate_v2_file_root(bytes).unwrap(),
                bytes
                    .chunks(size)
                    .map(|chunk| calculate_v2_piece_hash(chunk, size as u64).unwrap())
                    .collect(),
            );
        }
    }
    (meta, first, second)
}
#[tokio::test]
async fn recovery_read_v2_keeps_file_piece_boundaries_and_original_io_errors() {
    let caller = std::thread::current().id();
    let root = tempfile::tempdir().unwrap();
    let (meta, first, second) = v2_files(root.path()).await;
    assert_eq!(meta.piece_count(), 3);
    for (index, expected) in [(1, &first[16 * 1024..]), (2, second.as_slice())] {
        let installed = Installed::new(root.path(), index, false);
        let work = FileManager::read_v2_recovery_piece(
            &meta,
            root.path(),
            index,
            false,
            &PipelineHooks::default(),
        )
        .await;
        assert_eq!(counters(&work), [1, 1, 1, 1, 1, 0, expected.len() as u64]);
        let bytes = take_piece(work);
        assert_eq!(bytes.as_slice(), expected);
        assert!(meta.verify_piece(index, &bytes).unwrap());
        installed.assert_one_completed_worker(caller);
    }
    for missing in [false, true] {
        let path = root.path().join("b.bin");
        if missing {
            tokio::fs::remove_file(&path).await.unwrap();
        } else {
            tokio::fs::write(&path, b"x").await.unwrap();
        }
        let installed = Installed::new(root.path(), 2, false);
        let work = FileManager::read_v2_recovery_piece(
            &meta,
            root.path(),
            2,
            false,
            &PipelineHooks::default(),
        )
        .await;
        assert_eq!(
            counters(&work),
            if missing {
                [1, 0, 1, 0, 0, 0, 0]
            } else {
                [1, 0, 1, 1, 1, 1, 0]
            }
        );
        assert_error(
            work,
            if missing {
                std::io::ErrorKind::NotFound
            } else {
                std::io::ErrorKind::UnexpectedEof
            },
        );
        installed.assert_one_completed_worker(caller);
    }
}

#[tokio::test]
async fn recovery_read_cancel_waits_for_the_issued_blocking_read_to_return() {
    let root = tempfile::tempdir().unwrap();
    let data = b"goodgoodgood";
    tokio::fs::write(root.path().join("payload.bin"), data)
        .await
        .unwrap();
    let file = single(root.path(), data, 4);
    let mut installed = Installed::new(root.path(), 1, true);
    let caller = std::thread::current().id();
    let (stop, shutdown) = watch::channel(false);
    let mut timing = RecoveryTiming::default();
    let hooks = PipelineHooks::default();
    let mut scan = Box::pin(pipeline::scan(
        0..3,
        |index| FileManager::read_recovery_piece(&file, index, false, &hooks),
        |index| HashJob::V1(file.metainfo.info.pieces[index]),
        root.path(),
        Some(&shutdown),
        &mut timing,
        &hooks,
    ));
    wait_started(&mut scan, &mut installed).await;
    stop.send(true).unwrap();
    assert!(futures_util::poll!(scan.as_mut()).is_pending());
    assert_eq!(installed.hooks.history.lock().unwrap().len(), 1);
    installed.release();
    let error = scan.await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::Interrupted
    );
    installed.assert_one_completed_worker(caller);
    assert_eq!(timing.pieces_considered, 2);
    assert_eq!(timing.pieces_read, 2);
    assert_eq!(
        tokio::fs::read(root.path().join("payload.bin"))
            .await
            .unwrap(),
        data
    );
}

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
    fn on_event(&self, event: &TraceEvent<'_>, _: Context<'_, S>) {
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
    // Keep callsite interest dynamic while parallel tests replace their dispatchers.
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
#[tokio::test]
async fn recovery_read_timing_is_opt_in_and_reports_complete_joined_work_once() {
    let root = tempfile::tempdir().unwrap();
    let data = b"good";
    tokio::fs::write(root.path().join("payload.bin"), data)
        .await
        .unwrap();
    let file = single(root.path(), data, 4);
    for enabled in [false, true] {
        let (dispatch, rows) = capture(enabled);
        async {
            let mut timing = RecoveryTiming::new("v1", "test_read", "test");
            assert_eq!(timing.enabled(), enabled);
            timing.pipeline = true;
            timing.blocking_read = true;
            timing.phase(Phase::Pipeline);
            let mut work =
                FileManager::read_recovery_piece(&file, 0, enabled, &PipelineHooks::default())
                    .await;
            assert_eq!(work.timing.enabled(), enabled);
            assert!(matches!(&work.result,Ok(piece) if piece.as_slice()==data));
            timing.merge_read_work(&mut work.timing);
            timing.merge_read_work(&mut work.timing);
            timing.finish(&Ok(()));
        }
        .with_subscriber(dispatch)
        .await;
        let rows = rows.lock().unwrap();
        if !enabled {
            assert!(rows.is_empty());
            continue;
        }
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(number(row, "schema"), 4);
        assert_eq!(row["read_mode"], "blocking_piece");
        assert_eq!(number(row, "read_jobs"), 1);
        assert_eq!(number(row, "pieces_considered"), 1);
        assert_eq!(number(row, "pieces_read"), 1);
        assert_eq!(
            number(row, "read_queue_ns")
                + number(row, "read_run_ns")
                + number(row, "read_observe_ns"),
            number(row, "read_lifecycle_ns")
        );
        assert!(
            number(row, "read_prepare_ns") + number(row, "read_lifecycle_ns")
                <= number(row, "pipeline_ns")
        );
        let worker_sum: u64 = [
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
        assert!(worker_sum <= number(row, "read_run_ns"));
        assert_eq!(
            [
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
                "pipeline_ns"
            ]
            .into_iter()
            .map(|key| number(row, key))
            .sum::<u64>(),
            number(row, "elapsed_ns")
        );
    }
}

#[test]
fn recovery_read_exact_five_points_merge_each_complete_job_once() {
    let (dispatch, rows) = capture(true);
    tracing::dispatcher::with_default(&dispatch, || {
        let mut timing = RecoveryTiming::new("v1", "test_read_points", "exact");
        timing.pipeline = true;
        timing.blocking_read = true;
        timing.phase(Phase::Pipeline);
        let base = std::time::Instant::now();
        for offsets in [[0, 5, 12, 23, 36], [100, 103, 120, 139, 162]] {
            // Only the aggregate receives synthetic clock boundaries; this is not a real I/O phase benchmark.
            let mut child = RecoveryTiming::read_work(true);
            let [prepare, submitted, started, finished, observed] =
                offsets.map(|ns| base + Duration::from_nanos(ns));
            child.record_read(prepare, submitted, started, finished, observed);
            timing.merge_read_work(&mut child);
            timing.merge_read_work(&mut child);
        }
    });
    let rows = rows.lock().unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    for (key, expected) in [
        ("read_jobs", 2),
        ("read_prepare_ns", 8),
        ("read_queue_ns", 24),
        ("read_run_ns", 30),
        ("read_observe_ns", 36),
        ("read_lifecycle_ns", 90),
    ] {
        assert_eq!(number(row, key), expected, "{key}");
    }
}

#[tokio::test]
async fn recovery_read_routing_uses_declared_piece_length_including_tiny_final_pieces() {
    for (piece_kib, mode) in [
        (16, "blocking_piece"),
        (32, "async_piece"),
        (256, "async_piece"),
        (2048, "async_piece"),
        (4096, "serial"),
    ] {
        for v2 in [false, true] {
            let piece = piece_kib * 1024;
            let root = tempfile::tempdir().unwrap();
            // The final piece is below the blocking cutoff in every case. Routing
            // must nevertheless follow the declaration, not these final 3 bytes.
            let payload = vec![0x5a; piece + 3];
            tokio::fs::write(root.path().join("payload.bin"), &payload)
                .await
                .unwrap();
            let first = Installed::new(root.path(), 0, false);
            let last = Installed::new(root.path(), 1, false);
            let caller = std::thread::current().id();
            let (dispatch, rows) = capture(true);
            async {
                let mut timing =
                    RecoveryTiming::new(if v2 { "v2" } else { "v1" }, "test_read_routing", "test");
                if v2 {
                    let mut metainfo =
                        storage::tests::single_v2_metainfo(&["payload.bin"], &payload);
                    metainfo.info.piece_length = piece as u64;
                    metainfo.piece_layers.insert(
                        calculate_v2_file_root(&payload).unwrap(),
                        payload
                            .chunks(piece)
                            .map(|bytes| calculate_v2_piece_hash(bytes, piece as u64).unwrap())
                            .collect(),
                    );
                    let bits = FileManager::verify_existing_v2_pieces_with_shutdown(
                        &metainfo,
                        root.path(),
                        None,
                        &mut timing,
                    )
                    .await
                    .unwrap();
                    assert_eq!(bits, vec![true, true]);
                } else {
                    let mut file = single(root.path(), &payload, piece);
                    file.finished_pieces.fill(true);
                    file.verified_pieces.fill(true);
                    storage::RuntimeDataManager::revalidate_restored_pieces(
                        &mut file,
                        None,
                        &mut timing,
                    )
                    .await
                    .unwrap();
                    assert_eq!(file.verified_pieces, vec![true, true]);
                }
                timing.finish(&Ok(()));
            }
            .with_subscriber(dispatch)
            .await;
            for installed in [&first, &last] {
                if mode == "blocking_piece" {
                    installed.assert_one_completed_worker(caller);
                } else {
                    assert!(installed.hooks.history.lock().unwrap().is_empty());
                }
            }
            let rows = rows.lock().unwrap();
            assert_eq!(rows.len(), 1);
            let row = &rows[0];
            assert_eq!(row["read_mode"], mode, "{piece_kib} KiB, v2={v2}");
            assert_eq!(number(row, "pipeline"), u64::from(mode != "serial"));
            assert_eq!(number(row, "pieces_read"), 2);
            assert_eq!(number(row, "pieces_verified"), 2);
            assert_eq!(
                number(row, "hash_jobs"),
                if mode == "serial" { 0 } else { 2 }
            );
            assert_eq!(
                number(row, "read_jobs"),
                if mode == "blocking_piece" { 2 } else { 0 }
            );
            if mode != "blocking_piece" {
                for field in [
                    "read_prepare_ns",
                    "read_queue_ns",
                    "read_run_ns",
                    "read_observe_ns",
                    "read_lifecycle_ns",
                ] {
                    assert_eq!(number(row, field), 0, "{field}");
                }
            }
        }
    }
}
