//! Deterministic validation of hash lifecycle boundaries and aggregate diagnostics.
use super::*;
use crate::file_manager::recovery_timing::Phase;
use sha1::{Digest, Sha1};
use std::{
    collections::HashMap,
    sync::{Condvar, Mutex},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};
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
fn capture(enabled: bool) -> (tracing::Dispatch, Rows) {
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
fn closed(row: &HashMap<String, String>) {
    assert_eq!(number(row, "schema"), 4);
    assert_eq!(
        number(row, "hash_queue_ns") + number(row, "work_hash_ns") + number(row, "hash_observe_ns"),
        number(row, "hash_lifecycle_ns"),
    );
    assert_eq!(
        number(row, "read_queue_ns") + number(row, "read_run_ns") + number(row, "read_observe_ns"),
        number(row, "read_lifecycle_ns"),
    );
    if row["read_mode"] != "blocking_piece" {
        for field in [
            "read_jobs",
            "read_prepare_ns",
            "read_queue_ns",
            "read_run_ns",
            "read_observe_ns",
            "read_lifecycle_ns",
        ] {
            assert_eq!(number(row, field), 0, "{field}");
        }
    }
    for (maximum, total) in [
        ("hash_queue_max_ns", "hash_queue_ns"),
        ("hash_run_max_ns", "work_hash_ns"),
        ("hash_observe_max_ns", "hash_observe_ns"),
    ] {
        assert!(number(row, maximum) <= number(row, total));
    }
    let wall: u64 = [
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
    .map(|phase| number(row, phase))
    .sum();
    assert_eq!(wall, number(row, "elapsed_ns"));
}

#[test]
fn recovery_hash_timing_exact_timestamps_accumulate_sums_and_maxima() {
    let (dispatch, rows) = capture(true);
    tracing::dispatcher::with_default(&dispatch, || {
        let mut timing = RecoveryTiming::new("v1", "test_hash_lifecycle", "exact");
        assert!(timing.enabled());
        timing.pipeline = true;
        timing.phase(Phase::Pipeline);
        let base = Instant::now();
        for points in [[0, 11, 24, 41], [100, 107, 126, 131]] {
            let [submitted, started, finished, observed] =
                points.map(|offset| base + Duration::from_nanos(offset));
            timing.record_hash(submitted, started, finished, observed);
        }
    });
    let rows = rows.lock().unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    closed(row);
    for (field, expected) in [
        ("hash_jobs", 2),
        ("hash_queue_ns", 18),
        ("hash_queue_max_ns", 11),
        ("work_hash_ns", 32),
        ("hash_run_max_ns", 19),
        ("hash_observe_ns", 22),
        ("hash_observe_max_ns", 17),
        ("hash_lifecycle_ns", 72),
    ] {
        assert_eq!(number(row, field), expected, "{field}");
    }
}

#[tokio::test]
async fn recovery_hash_timing_disabled_has_no_lifecycle_or_event() {
    let (dispatch, rows) = capture(false);
    async {
        let mut timing = RecoveryTiming::new("v1", "test_hash_lifecycle", "disabled");
        assert!(!timing.enabled());
        let base = Instant::now();
        timing.record_hash(base, base, base, base);
        assert_eq!(timing.work_hash_ns, 0);
        let handle = tokio::task::spawn_blocking(|| (Ok(true), None));
        let (verified, stamps) = observe_hash(handle, false).await.unwrap();
        assert!(verified.unwrap());
        assert!(stamps.is_none());
    }
    .with_subscriber(dispatch)
    .await;
    assert!(rows.lock().unwrap().is_empty());
}

#[test]
fn recovery_hash_timing_without_pipeline_work_reports_zero_lifecycle() {
    let (dispatch, rows) = capture(true);
    tracing::dispatcher::with_default(&dispatch, || {
        let timing = RecoveryTiming::new("v1", "test_serial", "serial");
        assert!(timing.enabled());
        drop(timing);
    });
    let rows = rows.lock().unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    closed(row);
    assert_eq!(number(row, "pipeline"), 0);
    for field in [
        "hash_jobs",
        "hash_queue_ns",
        "hash_queue_max_ns",
        "work_hash_ns",
        "hash_run_max_ns",
        "hash_observe_ns",
        "hash_observe_max_ns",
        "hash_lifecycle_ns",
        "read_jobs",
        "read_prepare_ns",
        "read_queue_ns",
        "read_run_ns",
        "read_observe_ns",
        "read_lifecycle_ns",
    ] {
        assert_eq!(number(row, field), 0, "{field}");
    }
}

#[derive(Default)]
struct BlockingGate {
    released: Mutex<bool>,
    changed: Condvar,
}
impl BlockingGate {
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
struct Release(Arc<BlockingGate>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[test]
fn recovery_hash_timing_queue_and_observation_are_frozen_before_prefetch_finishes() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let gate = Arc::new(BlockingGate::default());
    // Release before runtime shutdown on an assertion panic, so no blocking worker leaks.
    let _release = Release(gate.clone());
    runtime.block_on(async {
        let (entered, entered_receiver) = oneshot::channel();
        let blocking_gate = gate.clone();
        let blocker = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            blocking_gate.wait();
        });
        entered_receiver.await.unwrap();
        let bytes = b"hash lifecycle".to_vec();
        let expected = Sha1::digest(&bytes).into();
        let submitted = Instant::now();
        let handle = tokio::task::spawn_blocking(move || {
            let started = Instant::now();
            let result = HashJob::V1(expected).verify(&bytes);
            let finished = Instant::now();
            (result, Some([submitted, started, finished]))
        });
        let (release_read, mut read_release) = watch::channel(false);
        let (observed_sender, mut observed_receiver) = oneshot::channel();
        let mut joined = Box::pin(async {
            tokio::join!(
                async {
                    let result = observe_hash(handle, true).await.unwrap();
                    observed_sender.send(result.1.unwrap()).unwrap();
                    result
                },
                async {
                    read_release.wait_for(|released| *released).await.unwrap();
                },
            )
        });
        assert!(futures_util::poll!(joined.as_mut()).is_pending());
        let before_worker_release = Instant::now();
        gate.release();
        blocker.await.unwrap();
        let observed = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                points = &mut observed_receiver => points.unwrap(),
                _ = joined.as_mut() => panic!("prefetch gate must keep the join pending"),
            }
        })
        .await
        .expect("hash result should be observed while prefetch is blocked");
        assert_eq!(observed[0], submitted);
        assert!(observed[0] <= before_worker_release);
        assert!(before_worker_release <= observed[1]);
        assert!(observed[1] <= observed[2]);
        assert!(observed[2] <= observed[3]);
        assert!(futures_util::poll!(joined.as_mut()).is_pending());
        let before_prefetch_release = Instant::now();
        assert!(observed[3] <= before_prefetch_release);
        release_read.send(true).unwrap();
        let (result, ()) = joined.await;
        assert!(result.0.unwrap());
        assert_eq!(
            result.1.unwrap(),
            observed,
            "later prefetch completion must not extend observation"
        );
    });
}

#[tokio::test]
async fn recovery_hash_timing_cancelled_scan_drains_issued_job_and_preserves_summary() {
    let (dispatch, rows) = capture(true);
    async {
        let mut timing = RecoveryTiming::new("v1", "test_cancel", "cancelled");
        assert!(timing.enabled());
        timing.pipeline = true;
        timing.blocking_read = true;
        timing.phase(Phase::Pipeline);
        let enabled = timing.enabled();
        let (read_started, mut read_events) = mpsc::unbounded_channel();
        let (release_read, read_release) = watch::channel(false);
        let (stop, stopped) = watch::channel(false);
        let hooks = Hooks::default();
        let expected = Sha1::digest(b"good").into();
        let read = |index| {
            let read_started = read_started.clone();
            let mut read_release = read_release.clone();
            async move {
                let started = Instant::now();
                let mut work = RecoveryTiming::read_work(enabled);
                work.pieces_considered = 1;
                let piece = PieceBuffer::from_vec(b"good".to_vec(), &Hooks::default());
                work.pieces_read = 1;
                work.bytes_read = 4;
                read_started.send(index).unwrap();
                if index == 1 {
                    read_release.wait_for(|released| *released).await.unwrap();
                }
                work.seal();
                let finished = Instant::now();
                work.record_read(started, started, started, finished, finished);
                ReadWork { result: Ok(piece), timing: work }
            }
        };
        let mut scanner = Box::pin(scan(
            0..3,
            read,
            |_| HashJob::V1(expected),
            Path::new("timing-cancel-gate"),
            Some(&stopped),
            &mut timing,
            &hooks,
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    index = read_events.recv() => if index.unwrap() == 1 { break; },
                    result = scanner.as_mut() => panic!("scan returned before read gate: {result:?}"),
                }
            }
        })
        .await
        .expect("prefetch must enter its deterministic gate");
        stop.send(true).unwrap();
        assert!(futures_util::poll!(scanner.as_mut()).is_pending());
        release_read.send(true).unwrap();
        let result = scanner.await.map(|_| ());
        assert_eq!(result.as_ref().unwrap_err().downcast_ref::<std::io::Error>().unwrap().kind(), std::io::ErrorKind::Interrupted);
        timing.finish(&result);
        assert!(read_events.try_recv().is_err(), "cancelled scan must not issue read 2");
    }
    .with_subscriber(dispatch)
    .await;
    let rows = rows.lock().unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    closed(row);
    assert_eq!(row["outcome"], "cancelled");
    assert_eq!(number(row, "hash_jobs"), 1);
    assert_eq!(number(row, "pieces_considered"), 2);
    assert_eq!(number(row, "pieces_read"), 2);
    assert_eq!(number(row, "pieces_verified"), 1);
    assert_eq!(number(row, "checkpoint_attempts"), 0);
    assert_eq!(number(row, "checkpoint_writes"), 0);
}
