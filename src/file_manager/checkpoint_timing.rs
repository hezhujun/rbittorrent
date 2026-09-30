//! Completed-checkpoint diagnostics. Caller waits and physical groups are separate
//! populations; atomic subphases are contained in, not added to, atomic_write_us.
use std::{future::Future, time::Instant};

pub(super) struct Clock(Option<Instant>);
impl Clock {
    pub(super) fn start() -> Self {
        Self(
            tracing::enabled!(target: "rbittorrent::checkpoint_timing", tracing::Level::DEBUG)
                .then(Instant::now),
        )
    }
    pub(super) fn elapsed_us(&self) -> u64 {
        self.0.map_or(0, |start| {
            u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX)
        })
    }
}

pub(super) async fn measure<T>(elapsed: &mut u64, future: impl Future<Output = T>) -> T {
    let clock = Clock::start();
    let result = future.await;
    *elapsed = elapsed.saturating_add(clock.elapsed_us());
    result
}

#[derive(Default)]
pub(super) struct AtomicTiming {
    pub(super) elapsed_us: u64,
    pub(super) prepare_us: u64,
    pub(super) write_flush_us: u64,
    pub(super) sync_us: u64,
    pub(super) rename_us: u64,
    pub(super) attempts: u64,
    pub(super) writes: u64,
}

pub(super) enum Kind {
    Caller,
    Batch,
    Storage,
}

pub(super) struct Timing<'a> {
    clock: Clock,
    kind: Kind,
    backend: &'static str,
    task_id: &'a str,
    completed: bool,
    success: bool,
    pub(super) slot_wait_us: u64,
    pub(super) writer_wait_us: u64,
    pub(super) write_lock_wait_us: u64,
    pub(super) lock_resolve_us: u64,
    pub(super) lock_scope: &'static str,
    pub(super) grouping_us: u64,
    pub(super) requests: usize,
    pub(super) groups: usize,
    pub(super) read_decode_us: u64,
    pub(super) merge_us: u64,
    pub(super) encode_prepare_us: u64,
    pub(super) prepare_us: u64,
    pub(super) atomic: AtomicTiming,
}
impl<'a> Timing<'a> {
    pub(super) fn new(kind: Kind, backend: &'static str, task_id: &'a str) -> Self {
        Self {
            clock: Clock::start(),
            kind,
            backend,
            task_id,
            completed: false,
            success: false,
            slot_wait_us: 0,
            writer_wait_us: 0,
            write_lock_wait_us: 0,
            lock_resolve_us: 0,
            lock_scope: "global",
            grouping_us: 0,
            requests: 0,
            groups: 0,
            read_decode_us: 0,
            merge_us: 0,
            encode_prepare_us: 0,
            prepare_us: 0,
            atomic: AtomicTiming::default(),
        }
    }
    pub(super) fn finish(&mut self, success: bool) {
        self.completed = true;
        self.success = success;
    }
}
impl Drop for Timing<'_> {
    fn drop(&mut self) {
        if self.clock.0.is_none() {
            return;
        }
        let elapsed_us = self.clock.elapsed_us();
        match self.kind {
            Kind::Caller => tracing::debug!(target: "rbittorrent::checkpoint_timing",
                schema = 2, backend = self.backend, task_id = self.task_id,
                completed = self.completed, success = self.success, elapsed_us,
                slot_wait_us = self.slot_wait_us, writer_wait_us = self.writer_wait_us,
                "checkpoint caller timing"),
            Kind::Batch => tracing::debug!(target: "rbittorrent::checkpoint_timing",
                schema = 2, backend = self.backend, task_id = self.task_id,
                completed = self.completed, success = self.success, elapsed_us,
                write_lock_wait_us = self.write_lock_wait_us, lock_resolve_us = self.lock_resolve_us,
                lock_scope = self.lock_scope, grouping_us = self.grouping_us,
                requests = self.requests, groups = self.groups,
                "checkpoint batch timing"),
            Kind::Storage => tracing::debug!(target: "rbittorrent::checkpoint_timing",
                schema = 2, backend = self.backend, task_id = self.task_id,
                completed = self.completed, success = self.success, elapsed_us,
                requests = self.requests, read_decode_us = self.read_decode_us,
                merge_us = self.merge_us, encode_prepare_us = self.encode_prepare_us,
                prepare_us = self.prepare_us, atomic_write_us = self.atomic.elapsed_us,
                atomic_prepare_us = self.atomic.prepare_us,
                atomic_write_flush_us = self.atomic.write_flush_us,
                atomic_sync_us = self.atomic.sync_us, atomic_rename_us = self.atomic.rename_us,
                state_write_attempts = self.atomic.attempts, state_writes = self.atomic.writes,
                "checkpoint storage timing"),
        }
    }
}

#[cfg(test)]
pub(super) mod capture {
    use std::{
        collections::HashMap,
        sync::{Arc, LazyLock, Mutex},
    };
    use tracing::{
        Event, Subscriber,
        field::{Field, Visit},
    };
    use tracing_subscriber::{layer::Context, prelude::*};

    pub(crate) type Events = Arc<Mutex<Vec<HashMap<String, String>>>>;
    struct Collector(Events);
    struct Fields(HashMap<String, String>);
    impl Visit for Fields {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().to_owned(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.insert(field.name().to_owned(), value.to_owned());
        }
        fn record_bool(&mut self, field: &Field, value: bool) {
            self.0.insert(field.name().to_owned(), value.to_string());
        }
        fn record_u64(&mut self, field: &Field, value: u64) {
            self.0.insert(field.name().to_owned(), value.to_string());
        }
    }
    impl<S: Subscriber> tracing_subscriber::Layer<S> for Collector {
        fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
            if event.metadata().target() != "rbittorrent::checkpoint_timing" {
                return;
            }
            let mut fields = Fields(HashMap::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }
    // tracing-core's single-dispatch fast path initializes callsite interest
    // using the registering thread's default dispatcher. Parallel tests without
    // a scoped subscriber can otherwise cache `never` for our shared callsites.
    // Keep a silent second dispatch alive so registration consults the registry.
    static SILENT_DISPATCH: LazyLock<tracing::Dispatch> =
        LazyLock::new(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));

    pub(crate) fn subscriber() -> (tracing::Dispatch, Events) {
        LazyLock::force(&SILENT_DISPATCH);
        let events = Events::default();
        (
            tracing::Dispatch::new(
                tracing_subscriber::registry().with(Collector(Arc::clone(&events))),
            ),
            events,
        )
    }

    #[test]
    fn checkpoint_timing_capture_registers_callsites_without_a_thread_subscriber() {
        fn emit() {
            tracing::debug!(target: "rbittorrent::checkpoint_timing",
                "capture callsite initialized outside subscriber");
        }
        let (subscriber, events) = subscriber();
        // This unique callsite first runs on a thread without our dispatcher.
        std::thread::spawn(emit).join().unwrap();
        tracing::dispatcher::with_default(&subscriber, emit);
        let rows = events.lock().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0]["message"],
            "capture callsite initialized outside subscriber"
        );
    }
}
