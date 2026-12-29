//! Process-wide admission for outbound work, fair across wire info hashes.
//! Permits cover in-flight work, never the lifetime of an established session.
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::oneshot;

type Key = [u8; 20];
#[derive(Clone)]
pub(crate) struct FairBudget(Arc<Inner>);
struct Inner {
    limit: usize,
    per_key: usize,
    state: Mutex<State>,
}
#[derive(Default)]
struct State {
    next: u64,
    active: usize,
    active_by_key: HashMap<Key, usize>,
    requests: HashMap<u64, Request>,
    queues: HashMap<Key, VecDeque<u64>>,
    ready: VecDeque<Key>,
}
struct Request {
    key: Key,
    granted: bool,
    sender: Option<oneshot::Sender<()>>,
}
pub(crate) struct Permit {
    budget: FairBudget,
    id: u64,
}

impl FairBudget {
    fn new(limit: usize, per_key: usize) -> Self {
        assert!(limit > 0 && per_key > 0);
        Self(Arc::new(Inner {
            limit,
            per_key,
            state: Mutex::new(State::default()),
        }))
    }
    pub(crate) async fn acquire(&self, key: Key) -> Permit {
        let (sender, receiver) = oneshot::channel();
        let permit = {
            let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
            let id = state.next;
            state.next = state
                .next
                .checked_add(1)
                .expect("admission ticket exhausted");
            state.requests.insert(
                id,
                Request {
                    key,
                    granted: false,
                    sender: Some(sender),
                },
            );
            let queue = state.queues.entry(key).or_default();
            let was_empty = queue.is_empty();
            queue.push_back(id);
            if was_empty {
                state.ready.push_back(key);
            }
            self.drain(&mut state);
            Permit {
                budget: self.clone(),
                id,
            }
        };
        // The ticket owns the reservation even if cancellation races a grant.
        receiver
            .await
            .expect("admission sender lives with its ticket");
        permit
    }
    fn drain(&self, state: &mut State) {
        while state.active < self.0.limit {
            let mut admitted = false;
            for _ in 0..state.ready.len() {
                let key = state.ready.pop_front().expect("ready key");
                if state.active_by_key.get(&key).copied().unwrap_or(0) >= self.0.per_key {
                    state.ready.push_back(key);
                    continue;
                }
                let queue = state.queues.get_mut(&key).expect("ready queue");
                let id = queue.pop_front().expect("nonempty queue");
                if queue.is_empty() {
                    state.queues.remove(&key);
                } else {
                    state.ready.push_back(key);
                }
                let request = state.requests.get_mut(&id).expect("queued ticket");
                request.granted = true;
                state.active += 1;
                *state.active_by_key.entry(key).or_default() += 1;
                // Send only a unit: dropping an undeliverable permit here would
                // recursively lock this mutex. The ticket releases the slot.
                let _ = request.sender.take().expect("ungranted sender").send(());
                admitted = true;
                break;
            }
            if !admitted {
                break;
            }
        }
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = self
            .budget
            .0
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let request = state
            .requests
            .remove(&self.id)
            .expect("live admission ticket");
        if request.granted {
            state.active -= 1;
            let active = state
                .active_by_key
                .get_mut(&request.key)
                .expect("active key");
            *active -= 1;
            if *active == 0 {
                state.active_by_key.remove(&request.key);
            }
        } else if let Some(queue) = state.queues.get_mut(&request.key) {
            queue.retain(|id| *id != self.id);
            if queue.is_empty() {
                state.queues.remove(&request.key);
                state.ready.retain(|key| *key != request.key);
            }
        }
        self.budget.drain(&mut state);
    }
}

pub(crate) struct NetworkBudgets {
    pub(crate) connect: FairBudget,
    pub(crate) handshake: FairBudget,
    pub(crate) tracker: FairBudget,
    pub(crate) tracker_control: FairBudget,
}
pub(crate) fn process() -> &'static NetworkBudgets {
    static BUDGETS: OnceLock<NetworkBudgets> = OnceLock::new();
    BUDGETS.get_or_init(|| network_limits(crate::memory_budget::enabled()))
}

fn network_limits(low: bool) -> NetworkBudgets {
    let (global, per_hash, trackers, per_tracker_hash) = if low {
        (32, 8, 16, 4)
    } else {
        (128, 40, 64, 16)
    };
    NetworkBudgets {
        connect: FairBudget::new(global, per_hash),
        handshake: FairBudget::new(global, per_hash),
        tracker: FairBudget::new(trackers, per_tracker_hash),
        tracker_control: FairBudget::new(16, 16),
    }
}

// Explicit fixture scope only: ordinary constructors and unscoped tests still
// use the process-wide budgets. The scope is not inherited by spawned tasks.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct TestTrackerBudgets {
    tracker: FairBudget,
    tracker_control: FairBudget,
}

#[cfg(test)]
impl Default for TestTrackerBudgets {
    fn default() -> Self {
        let configured = process();
        Self {
            tracker: FairBudget::new(configured.tracker.0.limit, configured.tracker.0.per_key),
            tracker_control: FairBudget::new(
                configured.tracker_control.0.limit,
                configured.tracker_control.0.per_key,
            ),
        }
    }
}

#[cfg(test)]
tokio::task_local! {
    static TEST_TRACKER_BUDGETS: TestTrackerBudgets;
}

#[cfg(test)]
impl TestTrackerBudgets {
    pub(crate) async fn scope<F: std::future::Future>(&self, future: F) -> F::Output {
        TEST_TRACKER_BUDGETS.scope(self.clone(), future).await
    }
}

#[cfg(test)]
pub(crate) async fn with_isolated_tracker_budget<F: std::future::Future>(future: F) -> F::Output {
    TestTrackerBudgets::default().scope(future).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::poll;
    use std::{future::Future, task::Poll};
    fn empty(budget: &FairBudget) {
        let s = budget.0.state.lock().unwrap();
        assert_eq!(s.active, 0);
        assert!(
            s.requests.is_empty()
                && s.queues.is_empty()
                && s.ready.is_empty()
                && s.active_by_key.is_empty()
        );
    }
    #[tokio::test]
    async fn cold_task_is_not_behind_all_hot_task_waiters() {
        let budget = FairBudget::new(1, 1);
        let first = budget.acquire([1; 20]).await;
        let mut hot = (0..40)
            .map(|_| Box::pin(budget.acquire([1; 20])))
            .collect::<Vec<_>>();
        for future in &mut hot {
            assert!(poll!(future.as_mut()).is_pending());
        }
        let mut cold = Box::pin(budget.acquire([2; 20]));
        assert!(poll!(cold.as_mut()).is_pending());
        drop(first);
        let second = hot.remove(0).await;
        assert!(poll!(cold.as_mut()).is_pending());
        drop(second);
        let cold_permit = cold.await;
        assert!(hot.iter_mut().all(|f| matches!(
            f.as_mut().poll(&mut std::task::Context::from_waker(
                futures_util::task::noop_waker_ref()
            )),
            Poll::Pending
        )));
        drop(hot);
        drop(cold_permit);
        empty(&budget);
    }
    #[tokio::test]
    async fn enforces_global_and_per_key_limits_without_head_of_line_blocking() {
        let budget = FairBudget::new(3, 2);
        let a = budget.acquire([1; 20]).await;
        let b = budget.acquire([1; 20]).await;
        let mut blocked = Box::pin(budget.acquire([1; 20]));
        assert!(poll!(blocked.as_mut()).is_pending());
        let c = budget.acquire([2; 20]).await;
        let mut global = Box::pin(budget.acquire([3; 20]));
        assert!(poll!(global.as_mut()).is_pending());
        drop(c);
        let d = global.await;
        assert!(poll!(blocked.as_mut()).is_pending());
        drop(a);
        let e = blocked.await;
        drop((b, d, e));
        empty(&budget);
    }
    #[tokio::test]
    async fn cancelled_waiters_and_unpolled_grants_release_every_reservation() {
        let budget = FairBudget::new(1, 1);
        for _ in 0..100 {
            let first = budget.acquire([1; 20]).await;
            let mut queued = Box::pin(budget.acquire([2; 20]));
            assert!(poll!(queued.as_mut()).is_pending());
            drop(queued);
            let mut granted = Box::pin(budget.acquire([3; 20]));
            assert!(poll!(granted.as_mut()).is_pending());
            drop(first);
            drop(granted);
            empty(&budget);
        }
    }
    #[tokio::test]
    async fn explicit_tracker_scope_routes_shared_limits_and_releases_cancelled_tickets() {
        use crate::tracker::request_param::{TrackerAnnouncementEvent, TrackerRequestParam};
        let request = |hash, event| TrackerRequestParam {
            info_hash: [hash; 20],
            peer_id: [8; 20],
            ip: None,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Some(event),
        };
        let fixture = TestTrackerBudgets::default();
        fixture
            .scope(async {
                assert_eq!(fixture.tracker.0.limit, 64);
                assert_eq!(fixture.tracker.0.per_key, 16);
                assert_eq!(fixture.tracker_control.0.limit, 16);
                assert_eq!(fixture.tracker_control.0.per_key, 16);
                let ordinary = request(1, TrackerAnnouncementEvent::Started);
                let mut held = Vec::new();
                for _ in 0..16 {
                    held.push(tracker_permit(&ordinary).await.unwrap());
                }
                let mut same_key = Box::pin(tracker_permit(&ordinary));
                assert!(poll!(same_key.as_mut()).is_pending());
                for hash in 2..=4 {
                    let request = request(hash, TrackerAnnouncementEvent::Started);
                    for _ in 0..16 {
                        held.push(tracker_permit(&request).await.unwrap());
                    }
                }
                let another_key = request(5, TrackerAnnouncementEvent::Started);
                let mut global = Box::pin(tracker_permit(&another_key));
                assert!(poll!(global.as_mut()).is_pending());
                let stopped = request(1, TrackerAnnouncementEvent::Stopped);
                let mut controls = Vec::new();
                for _ in 0..16 {
                    controls.push(tracker_permit(&stopped).await.unwrap());
                }
                let completed = request(2, TrackerAnnouncementEvent::Completed);
                let mut control_wait = Box::pin(tracker_permit(&completed));
                assert!(poll!(control_wait.as_mut()).is_pending());
                assert_eq!(fixture.tracker.0.state.lock().unwrap().active, 64);
                assert_eq!(fixture.tracker_control.0.state.lock().unwrap().active, 16);
                drop((same_key, global, control_wait));
                drop((held, controls));
                empty(&fixture.tracker);
                empty(&fixture.tracker_control);
            })
            .await;
        assert!(TEST_TRACKER_BUDGETS.try_with(|_| ()).is_err());
    }

    #[tokio::test]
    async fn control_capacity_is_independent_of_saturated_discovery() {
        let regular = FairBudget::new(1, 1);
        let control = FairBudget::new(1, 1);
        let occupied = regular.acquire([1; 20]).await;
        let mut waiting = Box::pin(regular.acquire([2; 20]));
        assert!(poll!(waiting.as_mut()).is_pending());
        let stop = control.acquire([2; 20]).await;
        drop((waiting, occupied, stop));
        empty(&regular);
        empty(&control);
    }
}

// Outer endpoint deadlines can discard admission errors. Preserve evidence of
// any interrupted local wait, including attempts with another admitted source.
#[derive(Default)]
pub(crate) struct TrackerAdmission(Arc<std::sync::atomic::AtomicBool>);

tokio::task_local! {
    static TRACKER_ADMISSION: Arc<std::sync::atomic::AtomicBool>;
}

impl TrackerAdmission {
    pub(crate) async fn observe<F: std::future::Future>(&self, future: F) -> F::Output {
        TRACKER_ADMISSION.scope(Arc::clone(&self.0), future).await
    }

    pub(crate) fn local_wait_interrupted(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }
}

pub(crate) struct TrackerLocalWait(Option<Arc<std::sync::atomic::AtomicBool>>);
impl TrackerLocalWait {
    pub(crate) fn start() -> Self {
        Self(TRACKER_ADMISSION.try_with(Arc::clone).ok())
    }

    pub(crate) fn completed(&mut self) {
        self.0 = None;
    }
}
impl Drop for TrackerLocalWait {
    fn drop(&mut self) {
        if let Some(state) = &self.0 {
            state.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// Outer discovery/cleanup deadlines still include this wait. Direct callers also
/// have a bounded admission wait; the permit covers one physical request.
pub(crate) async fn tracker_permit(
    request: &crate::tracker::request_param::TrackerRequestParam,
) -> std::io::Result<Permit> {
    use crate::tracker::request_param::TrackerAnnouncementEvent;
    let control = matches!(
        request.event,
        Some(TrackerAnnouncementEvent::Stopped | TrackerAnnouncementEvent::Completed)
    );
    let budget = if control {
        &process().tracker_control
    } else {
        &process().tracker
    };
    #[cfg(test)]
    let fixture_budget = TEST_TRACKER_BUDGETS
        .try_with(|budgets| {
            if control {
                budgets.tracker_control.clone()
            } else {
                budgets.tracker.clone()
            }
        })
        .ok();
    #[cfg(test)]
    let budget = fixture_budget.as_ref().unwrap_or(budget);
    let timer = crate::pipeline_timing::StageTimer::start(
        request.info_hash,
        if control {
            "tracker_control_wait"
        } else {
            "tracker_wait"
        },
    );
    let mut wait = TrackerLocalWait::start();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        budget.acquire(request.info_hash),
    )
    .await;
    if result.is_ok() {
        wait.completed();
    }
    timer.finish(result.is_ok());
    result.map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::TimedOut, "tracker admission timed out")
    })
}

#[cfg(test)]
#[path = "network_budget_tests.rs"]
mod loopback_tests;

#[cfg(test)]
#[path = "network_budget_routing_tests.rs"]
mod routing_tests;
