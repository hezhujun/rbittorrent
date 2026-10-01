//! Bounded, in-memory observation of Tokio's actual blocking-task spans.
//! The first poll interval includes runtime/instrumentation overhead, not just a syscall.
use serde::Serialize;
use std::{
    collections::HashMap,
    fmt,
    fs::OpenOptions,
    io::Write,
    path::Path,
    sync::{Arc, Mutex},
    time::Instant,
};
use tracing::{
    Id, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Record},
};
use tracing_subscriber::{Layer, layer::Context};

pub const CAPACITY: usize = 100_000;
const TARGET: &str = "rbittorrent::checkpoint_diagnostic";
const BLOCKING: &str = "tokio::task::blocking";

pub fn selected(metadata: &Metadata<'_>) -> bool {
    metadata.target() == TARGET
        || (metadata.target() == BLOCKING && metadata.name() == "runtime.spawn")
}

#[derive(Clone)]
pub struct Capture(Arc<Mutex<State>>);
struct State {
    origin: Instant,
    capacity: usize,
    records: usize,
    overflow_events: u64,
    phases: Vec<Phase>,
    live: HashMap<u64, Location>,
}
#[derive(Clone, Copy)]
enum Location {
    Phase(usize),
    Blocking(usize, usize),
}

#[derive(Clone, Serialize)]
pub struct Report {
    schema_version: u32,
    capture: &'static str,
    clock: &'static str,
    feature: &'static str,
    pub complete: bool,
    run_success: bool,
    capacity: usize,
    overflow_events: u64,
    issues: Vec<String>,
    phases: Vec<Phase>,
}
#[derive(Clone, Serialize)]
struct Phase {
    phase_id: u64,
    write_id: u64,
    backend: String,
    task_id: String,
    role: String,
    phase: String,
    start_ns: u64,
    await_completed_ns: Option<u64>,
    completed: bool,
    success: bool,
    closed: bool,
    blocking_children: Vec<Blocking>,
}
#[derive(Clone, Serialize)]
struct Blocking {
    span_id: u64,
    tokio_task_id: Option<u64>,
    function: String,
    created_ns: u64,
    first_enter_ns: Option<u64>,
    first_exit_ns: Option<u64>,
    last_enter_ns: Option<u64>,
    last_exit_ns: Option<u64>,
    enter_count: u64,
    exit_count: u64,
    closed: bool,
    classification: &'static str,
    derived: Option<Derived>,
}
#[derive(Clone, Serialize)]
struct Derived {
    pre_spawn_ns: u64,
    spawn_to_poll_ns: u64,
    closure_poll_ns: u64,
    closure_end_to_await_ns: u64,
}

#[derive(Default)]
struct Fields {
    write_id: Option<u64>,
    task_id: Option<String>,
    backend: Option<String>,
    role: Option<String>,
    phase: Option<String>,
    function: Option<String>,
    tokio_task_id: Option<u64>,
    completed: Option<bool>,
    success: Option<bool>,
}
impl Visit for Fields {
    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "write_id" => self.write_id = Some(value),
            "task.id" => self.tokio_task_id = Some(value),
            _ => {}
        }
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        match field.name() {
            "completed" => self.completed = Some(value),
            "success" => self.success = Some(value),
            _ => {}
        }
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        let destination = match field.name() {
            "task_id" => &mut self.task_id,
            "backend" => &mut self.backend,
            "role" => &mut self.role,
            "phase" => &mut self.phase,
            "fn" => &mut self.function,
            _ => return,
        };
        *destination = Some(value.to_owned());
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        // Tokio records its closure type using Display, which Visit forwards here.
        if field.name() == "fn" {
            self.function = Some(format!("{value:?}"));
        }
    }
}

impl Capture {
    pub fn new(capacity: usize) -> Self {
        Self(Arc::new(Mutex::new(State {
            origin: Instant::now(),
            capacity,
            records: 0,
            overflow_events: 0,
            phases: Vec::new(),
            live: HashMap::new(),
        })))
    }
    fn with_state<T>(&self, operation: impl FnOnce(&mut State, u64) -> T) -> T {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = u64::try_from(state.origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
        operation(&mut state, now)
    }
    pub fn report(&self, run_success: bool) -> Report {
        self.with_state(|state, _| {
            let mut phases = state.phases.clone();
            let mut issues = Vec::new();
            if !run_success { issues.push("fixture did not complete successfully".into()); }
            if state.overflow_events != 0 { issues.push("capture capacity exceeded".into()); }
            if phases.is_empty() { issues.push("empty capture: diagnostic spans were not observed".into()); }
            let mut invalid = 0;
            let mut sync = 0;
            let mut rename = 0;
            let mut writes: HashMap<u64, Vec<(&str, &str, &str, &str)>> = HashMap::new();
            for phase in &mut phases {
                if phase.phase == "sync_data" { sync += 1; }
                if phase.phase == "rename" { rename += 1; }
                let derived = classify(phase);
                if let Some(derived) = derived {
                    let child = &mut phase.blocking_children[0];
                    child.classification = "completed_closure";
                    child.derived = Some(derived);
                } else { invalid += 1; }
            }
            for phase in &phases {
                writes.entry(phase.write_id).or_default().push((&phase.backend, &phase.task_id, &phase.role, &phase.phase));
            }
            if writes.values().any(|phases| phases.len() != 2
                || phases[0].0 != phases[1].0 || phases[0].1 != phases[1].1 || phases[0].2 != phases[1].2
                || phases[0].3 != "sync_data" || phases[1].3 != "rename") {
                issues.push("writes do not have exactly one matching sync_data/rename pair".into());
            }
            if sync == 0 || rename == 0 {
                issues.push("successful sync_data and rename runtime probes are required".into());
            }
            if invalid != 0 {
                issues.push(format!("{invalid} phases have incomplete or unverified blocking observations; check tokio_unstable and Tokio version"));
            }
            Report {
                schema_version: 1, capture: "tokio-blocking-checkpoint",
                clock: "Instant relative nanoseconds", feature: "checkpoint-blocking-diagnostics",
                complete: issues.is_empty(), run_success, capacity: state.capacity,
                overflow_events: state.overflow_events, issues, phases,
            }
        })
    }
}

fn function_matches(phase: &str, function: &str) -> bool {
    let function = function
        .strip_prefix("alloc::boxed::Box<")
        .and_then(|s| s.strip_suffix('>'))
        .unwrap_or(function);
    let prefix = match phase {
        "sync_data" => "tokio::fs::file::File::sync_data",
        "rename" => "tokio::fs::rename::rename",
        _ => return false,
    };
    let Some(mut suffix) = function.strip_prefix(prefix) else {
        return false;
    };
    if phase == "rename" && suffix.starts_with('<') {
        let mut depth = 0;
        let mut end = None;
        for (index, byte) in suffix.bytes().enumerate() {
            match byte {
                b'<' => depth += 1,
                b'>' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(index + 1);
                        break;
                    }
                }
                _ => {}
            }
        }
        let Some(end) = end else { return false };
        suffix = &suffix[end..];
    }
    let mut closures = 0;
    while let Some(rest) = suffix.strip_prefix("::{{closure}}") {
        closures += 1;
        suffix = rest;
    }
    closures != 0 && suffix.is_empty()
}

fn classify(phase: &Phase) -> Option<Derived> {
    if !phase.completed || !phase.success || !phase.closed || phase.blocking_children.len() != 1 {
        return None;
    }
    if phase.write_id == 0
        || phase.task_id.is_empty()
        || !matches!(
            (phase.backend.as_str(), phase.role.as_str()),
            ("v1", "manifest" | "sidecar") | ("v2", "resume")
        )
    {
        return None;
    }
    let child = &phase.blocking_children[0];
    if child.enter_count != 2
        || child.exit_count != 2
        || !child.closed
        || child.tokio_task_id.is_none()
        || !function_matches(&phase.phase, &child.function)
    {
        return None;
    }
    let enter = child.first_enter_ns?;
    let exit = child.first_exit_ns?;
    let last_enter = child.last_enter_ns?;
    let last_exit = child.last_exit_ns?;
    let completed = phase.await_completed_ns?;
    if !(phase.start_ns <= child.created_ns
        && child.created_ns <= enter
        && enter <= exit
        && exit <= last_enter
        && last_enter <= last_exit
        && last_exit <= completed)
    {
        return None;
    }
    Some(Derived {
        pre_spawn_ns: child.created_ns - phase.start_ns,
        spawn_to_poll_ns: enter - child.created_ns,
        closure_poll_ns: exit - enter,
        closure_end_to_await_ns: completed - exit,
    })
}

impl<S: Subscriber> Layer<S> for Capture {
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if !selected(attrs.metadata()) {
            return;
        }
        let mut fields = Fields::default();
        attrs.record(&mut fields);
        let parent = attrs.parent().cloned().or_else(|| {
            attrs
                .is_contextual()
                .then(|| ctx.current_span().id().cloned())
                .flatten()
        });
        self.with_state(|state, now| {
            let is_phase = attrs.metadata().target() == TARGET;
            let parent_phase = parent
                .as_ref()
                .and_then(|id| state.live.get(&id.into_u64()))
                .copied();
            if !is_phase && !matches!(parent_phase, Some(Location::Phase(_))) {
                return;
            }
            if state.records >= state.capacity {
                state.overflow_events = state.overflow_events.saturating_add(1);
                return;
            }
            state.records += 1;
            let record_id = state.records as u64;
            if is_phase {
                let index = state.phases.len();
                state.phases.push(Phase {
                    phase_id: record_id,
                    write_id: fields.write_id.unwrap_or(0),
                    backend: fields.backend.unwrap_or_default(),
                    task_id: fields.task_id.unwrap_or_default(),
                    role: fields.role.unwrap_or_default(),
                    phase: fields.phase.unwrap_or_default(),
                    start_ns: now,
                    await_completed_ns: None,
                    completed: false,
                    success: false,
                    closed: false,
                    blocking_children: Vec::new(),
                });
                state.live.insert(id.into_u64(), Location::Phase(index));
            } else if let Some(Location::Phase(index)) = parent_phase {
                let children = &mut state.phases[index].blocking_children;
                let child_index = children.len();
                children.push(Blocking {
                    span_id: record_id,
                    tokio_task_id: fields.tokio_task_id,
                    function: fields.function.unwrap_or_default(),
                    created_ns: now,
                    first_enter_ns: None,
                    first_exit_ns: None,
                    last_enter_ns: None,
                    last_exit_ns: None,
                    enter_count: 0,
                    exit_count: 0,
                    closed: false,
                    classification: "incomplete_or_unverified",
                    derived: None,
                });
                state
                    .live
                    .insert(id.into_u64(), Location::Blocking(index, child_index));
            }
        });
    }
    fn on_record(&self, id: &Id, values: &Record<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        values.record(&mut fields);
        self.with_state(|state, now| {
            if let Some(Location::Phase(index)) = state.live.get(&id.into_u64()).copied() {
                let phase = &mut state.phases[index];
                if let Some(success) = fields.success {
                    phase.success = success;
                }
                if fields.completed == Some(true) && !phase.completed {
                    phase.completed = true;
                    phase.await_completed_ns = Some(now);
                }
            }
        });
    }
    fn on_enter(&self, id: &Id, _ctx: Context<'_, S>) {
        self.with_state(|state, now| {
            if let Some(Location::Blocking(index, child)) = state.live.get(&id.into_u64()).copied()
            {
                let child = &mut state.phases[index].blocking_children[child];
                child.first_enter_ns.get_or_insert(now);
                child.last_enter_ns = Some(now);
                child.enter_count += 1;
            }
        });
    }
    fn on_exit(&self, id: &Id, _ctx: Context<'_, S>) {
        self.with_state(|state, now| {
            if let Some(Location::Blocking(index, child)) = state.live.get(&id.into_u64()).copied()
            {
                let child = &mut state.phases[index].blocking_children[child];
                child.first_exit_ns.get_or_insert(now);
                child.last_exit_ns = Some(now);
                child.exit_count += 1;
            }
        });
    }
    fn on_close(&self, id: Id, _ctx: Context<'_, S>) {
        self.with_state(|state, _| match state.live.remove(&id.into_u64()) {
            Some(Location::Phase(index)) => state.phases[index].closed = true,
            Some(Location::Blocking(index, child)) => {
                state.phases[index].blocking_children[child].closed = true
            }
            None => {}
        });
    }
}

pub fn write_report(path: &Path, report: &Report) -> std::io::Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    serde_json::to_writer(&mut file, report)?;
    file.write_all(b"\n")?;
    file.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use tracing::Instrument;
    use tracing_subscriber::{filter::filter_fn, layer::SubscriberExt};

    fn subscriber(capture: Capture) -> impl Subscriber + Send + Sync {
        tracing_subscriber::registry().with(capture.with_filter(filter_fn(selected)))
    }
    thread_local! {
        static WORKER_DISPATCH: std::cell::RefCell<Option<tracing::dispatcher::DefaultGuard>> = const { std::cell::RefCell::new(None) };
    }

    fn in_runtime<T>(
        capture: &Capture,
        operation: impl FnOnce(&tokio::runtime::Runtime) -> T,
    ) -> T {
        let dispatch = tracing::Dispatch::new(subscriber(capture.clone()));
        tracing::dispatcher::with_default(&dispatch, || {
            let worker_dispatch = dispatch.clone();
            // Registry recursively closes parents through the thread's default
            // dispatcher. Match the fixture's global subscriber on worker threads
            // without changing the process-global subscriber of parallel tests.
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(1)
                .on_thread_start(move || {
                    WORKER_DISPATCH.with(|slot| {
                        *slot.borrow_mut() =
                            Some(tracing::dispatcher::set_default(&worker_dispatch));
                    });
                })
                .on_thread_stop(|| {
                    WORKER_DISPATCH.with(|slot| {
                        slot.borrow_mut().take();
                    });
                })
                .build()
                .unwrap();
            let result = operation(&runtime);
            // Includes detached blocking closures. Keep the default dispatcher
            // installed until all runtime-owned span references are released.
            drop(runtime);
            result
        })
    }

    async fn observed<T, E>(
        write_id: u64,
        phase: &'static str,
        future: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let span = tracing::trace_span!(target: "rbittorrent::checkpoint_diagnostic", "checkpoint.atomic.phase",
            write_id, backend = "v1", task_id = "fixture", role = "manifest", phase, completed = false, success = false);
        let completion = span.clone();
        async move {
            let result = future.await;
            completion.record("success", result.is_ok());
            completion.record("completed", true);
            result
        }
        .instrument(span)
        .await
    }
    fn completed_phase() -> Phase {
        Phase {
            phase_id: 1,
            write_id: 1,
            backend: "v1".into(),
            task_id: "fixture".into(),
            role: "manifest".into(),
            phase: "sync_data".into(),
            start_ns: 10,
            await_completed_ns: Some(100),
            completed: true,
            success: true,
            closed: true,
            blocking_children: vec![Blocking {
                span_id: 2,
                tokio_task_id: Some(1),
                function: "tokio::fs::file::File::sync_data::{{closure}}::{{closure}}".into(),
                created_ns: 20,
                first_enter_ns: Some(30),
                first_exit_ns: Some(50),
                last_enter_ns: Some(60),
                last_exit_ns: Some(90),
                enter_count: 2,
                exit_count: 2,
                closed: true,
                classification: "incomplete_or_unverified",
                derived: None,
            }],
        }
    }
    #[test]
    fn checkpoint_trace_uses_first_poll_not_drop_interval() {
        let phase = completed_phase();
        let d = classify(&phase).unwrap();
        assert_eq!(
            (
                d.pre_spawn_ns,
                d.spawn_to_poll_ns,
                d.closure_poll_ns,
                d.closure_end_to_await_ns
            ),
            (10, 10, 20, 50)
        );
        assert_eq!(
            d.pre_spawn_ns + d.spawn_to_poll_ns + d.closure_poll_ns + d.closure_end_to_await_ns,
            90
        );
    }
    #[test]
    fn checkpoint_trace_drop_only_error_cancel_and_spoof_are_unverified() {
        let base = completed_phase();
        let mut phase = base.clone();
        phase.blocking_children[0].enter_count = 1;
        phase.blocking_children[0].exit_count = 1;
        assert!(classify(&phase).is_none());
        phase = base.clone();
        phase.success = false;
        assert!(classify(&phase).is_none());
        phase = base.clone();
        phase.completed = false;
        phase.await_completed_ns = None;
        assert!(classify(&phase).is_none());
        phase = base.clone();
        phase.blocking_children[0].function =
            "tokio::fs::file::File::sync_data_evil::{{closure}}".into();
        assert!(classify(&phase).is_none());
        phase = base.clone();
        phase
            .blocking_children
            .push(phase.blocking_children[0].clone());
        assert!(classify(&phase).is_none());
        phase = base;
        phase.await_completed_ns = Some(80);
        assert!(classify(&phase).is_none());
        assert!(function_matches(
            "rename",
            "tokio::fs::rename::rename<&std::path::PathBuf, &std::path::Path>::{{closure}}::{{closure}}"
        ));
        assert!(!function_matches(
            "rename",
            "tokio::fs::rename::rename_evil::{{closure}}"
        ));
    }
    #[test]
    fn checkpoint_trace_real_fs_pairs_have_two_poll_drop_entries_and_matching_parent() {
        let capture = Capture::new(100);
        let dir = tempfile::tempdir().unwrap();
        in_runtime(&capture, |runtime| {
            runtime.block_on(async {
                let first = dir.path().join("state.tmp");
                let final_path = dir.path().join("state");
                let file = tokio::fs::File::create(&first).await.unwrap();
                observed(7, "sync_data", file.sync_data()).await.unwrap();
                drop(file);
                observed(7, "rename", tokio::fs::rename(&first, &final_path))
                    .await
                    .unwrap();
                assert!(final_path.exists());
            });
        });
        let report = capture.report(true);
        assert!(
            report.complete,
            "{}",
            serde_json::to_string_pretty(&report).unwrap()
        );
        assert_eq!(report.phases.len(), 2);
        for phase in &report.phases {
            assert_eq!(phase.write_id, 7);
            assert_eq!(phase.blocking_children.len(), 1);
            let child = &phase.blocking_children[0];
            assert_eq!((child.enter_count, child.exit_count), (2, 2));
            assert_eq!(child.classification, "completed_closure");
        }
    }
    #[test]
    fn checkpoint_trace_real_runtime_separates_queued_and_running_intervals() {
        let capture = Capture::new(100);
        in_runtime(&capture, |runtime| {
            runtime.block_on(async {
                let (occupied_tx, occupied_rx) = tokio::sync::oneshot::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel();
                let blocker = tokio::task::spawn_blocking(move || {
                    occupied_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                });
                occupied_rx.await.unwrap();
                let (running_tx, running_rx) = tokio::sync::oneshot::channel();
                let (finish_tx, finish_rx) = std::sync::mpsc::channel();
                let work = tokio::spawn(observed(8, "sync_data", async move {
                    tokio::task::spawn_blocking(move || {
                        running_tx.send(()).unwrap();
                        finish_rx.recv().unwrap();
                    })
                    .await
                }));
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    loop {
                        let queued = capture.with_state(|s, _| {
                            s.phases
                                .first()
                                .is_some_and(|p| !p.blocking_children.is_empty())
                        });
                        if queued {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                capture.with_state(|s, _| {
                    assert!(s.phases[0].blocking_children[0].first_enter_ns.is_none())
                });
                release_tx.send(()).unwrap();
                running_rx.await.unwrap();
                capture.with_state(|s, _| {
                    let child = &s.phases[0].blocking_children[0];
                    assert!(child.first_enter_ns.is_some());
                    assert!(child.first_exit_ns.is_none());
                });
                finish_tx.send(()).unwrap();
                blocker.await.unwrap();
                work.await.unwrap().unwrap();
            })
        });
        let report = capture.report(true);
        let child = &report.phases[0].blocking_children[0];
        assert!(child.created_ns <= child.first_enter_ns.unwrap());
        assert!(child.first_enter_ns.unwrap() <= child.first_exit_ns.unwrap());
        assert_eq!((child.enter_count, child.exit_count), (2, 2));
        assert_eq!(
            child.classification, "incomplete_or_unverified",
            "non-filesystem closure must not be classified"
        );
    }
    #[test]
    fn checkpoint_trace_actual_cancel_before_poll_is_drop_only() {
        let capture = Capture::new(100);
        in_runtime(&capture, |runtime| {
            runtime.block_on(async {
            let (occupied_tx, occupied_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || { occupied_tx.send(()).unwrap(); release_rx.recv().unwrap(); });
            occupied_rx.await.unwrap();
            let phase = tracing::trace_span!(target: "rbittorrent::checkpoint_diagnostic", "checkpoint.atomic.phase",
                write_id = 9u64, backend = "v1", task_id = "cancelled", role = "sidecar", phase = "sync_data", completed = false, success = false);
            let child = phase.in_scope(|| tokio::task::spawn_blocking(|| panic!("cancelled closure must never run")));
            child.abort();
            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            assert!(child.await.unwrap_err().is_cancelled());
            drop(phase);
        })
        });
        let report = capture.report(false);
        assert!(!report.complete);
        assert!(!report.phases[0].completed);
        let child = &report.phases[0].blocking_children[0];
        assert_eq!((child.enter_count, child.exit_count), (1, 1));
        assert_eq!(child.classification, "incomplete_or_unverified");
        assert!(child.derived.is_none());
    }
    #[test]
    fn checkpoint_trace_started_closure_survives_cancelled_phase_without_becoming_successful() {
        let capture = Capture::new(100);
        in_runtime(&capture, |runtime| {
            runtime.block_on(async {
                let (started_tx, started_rx) = tokio::sync::oneshot::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel();
                let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
                let work = tokio::spawn(observed(11, "sync_data", async move {
                    tokio::task::spawn_blocking(move || {
                        started_tx.send(()).unwrap();
                        // Dropping the sender on panic/cancellation also releases this thread.
                        let _ = release_rx.recv();
                        let _ = finished_tx.send(());
                    })
                    .await
                }));
                started_rx.await.unwrap();
                work.abort();
                assert!(work.await.unwrap_err().is_cancelled());
                capture.with_state(|state, _| {
                    let phase = &state.phases[0];
                    assert!(!phase.completed);
                    assert!(phase.await_completed_ns.is_none());
                    let child = &phase.blocking_children[0];
                    assert!(child.first_enter_ns.is_some());
                    assert!(child.first_exit_ns.is_none());
                });
                release_tx.send(()).unwrap();
                finished_rx.await.unwrap();
            });
        });
        // A closure's final channel send precedes Instrumented::poll exit. Runtime
        // shutdown joins blocking workers, so inspect only after their spans close.
        let report = capture.report(false);
        assert!(!report.complete);
        assert_eq!(report.phases.len(), 1);
        let phase = &report.phases[0];
        assert!(!phase.completed);
        assert!(!phase.success);
        assert!(phase.await_completed_ns.is_none());
        assert!(
            phase.closed,
            "{}",
            serde_json::to_string_pretty(&report).unwrap()
        );
        let child = &phase.blocking_children[0];
        assert_eq!((child.enter_count, child.exit_count), (2, 2));
        assert!(child.closed);
        assert_eq!(child.classification, "incomplete_or_unverified");
        assert!(child.derived.is_none());
    }

    #[test]
    fn checkpoint_trace_cap_empty_and_uninstrumented_parent_fail_closed() {
        assert!(!Capture::new(10).report(true).complete);
        let capture = Capture::new(1);
        tracing::subscriber::with_default(subscriber(capture.clone()), || {
            let outer = tracing::trace_span!(target: "rbittorrent::checkpoint_diagnostic", "checkpoint.atomic.phase", write_id = 1u64);
            outer.in_scope(|| {
                let _child = tracing::trace_span!(target: "tokio::task::blocking", "runtime.spawn", task.id = 1u64);
            });
            drop(outer);
        });
        let report = capture.report(true);
        assert!(!report.complete);
        assert_eq!(report.overflow_events, 1);
        assert_eq!(report.phases.len(), 1);
        assert!(report.phases[0].blocking_children.is_empty());
        let capture = Capture::new(10);
        tracing::subscriber::with_default(subscriber(capture.clone()), || {
            let _unrelated = tracing::trace_span!(target: "tokio::task::blocking", "runtime.spawn", task.id = 2u64);
        });
        assert!(capture.report(true).phases.is_empty());
    }
    #[test]
    fn checkpoint_trace_failed_io_retains_uninterpreted_phase_and_create_new_preserves_evidence() {
        let capture = Capture::new(100);
        let dir = tempfile::tempdir().unwrap();
        in_runtime(&capture, |runtime| {
            runtime.block_on(async {
                assert!(
                    observed(
                        10,
                        "rename",
                        tokio::fs::rename(dir.path().join("absent"), dir.path().join("target"))
                    )
                    .await
                    .is_err()
                );
            })
        });
        let report = capture.report(false);
        assert!(!report.complete);
        assert!(report.phases[0].completed);
        assert!(!report.phases[0].success);
        assert!(report.phases[0].blocking_children[0].derived.is_none());
        let path = dir.path().join("trace.json");
        write_report(&path, &report).unwrap();
        let original = std::fs::read(&path).unwrap();
        assert_eq!(
            write_report(&path, &report).unwrap_err().kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(std::fs::read(path).unwrap(), original);
    }
}
