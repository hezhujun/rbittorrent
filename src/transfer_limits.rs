//! Process-wide payload admission. Control frames never wait for these buckets.
//! Each direction permits a shared 16 KiB burst, then replenishes at bytes/second.
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::time::{Instant, Sleep};

pub const MAX_RATE_BYTES_PER_SECOND: u64 = 1_073_741_824;
pub const MAX_BURST_BYTES: u64 = 16 * 1024;
const NANOS: u128 = 1_000_000_000;
const CAPACITY: u128 = MAX_BURST_BYTES as u128 * NANOS;

#[derive(Clone, Default)]
pub struct TransferLimiter {
    configuration: Arc<Mutex<()>>,
    upload: RateLimiter,
    download: RateLimiter,
}

pub fn global_limiter() -> &'static TransferLimiter {
    static LIMITER: OnceLock<TransferLimiter> = OnceLock::new();
    LIMITER.get_or_init(TransferLimiter::default)
}

impl TransferLimiter {
    pub fn set_limits(&self, upload_bps: u64, download_bps: u64) -> Result<(), String> {
        if upload_bps > MAX_RATE_BYTES_PER_SECOND || download_bps > MAX_RATE_BYTES_PER_SECOND {
            return Err(format!(
                "transfer rate must be between 0 and {MAX_RATE_BYTES_PER_SECOND} bytes per second"
            ));
        }
        let _configuration = self
            .configuration
            .lock()
            .expect("transfer configuration poisoned");
        self.upload.set_rate(upload_bps);
        self.download.set_rate(download_bps);
        Ok(())
    }
    pub fn limits(&self) -> (u64, u64) {
        let _configuration = self
            .configuration
            .lock()
            .expect("transfer configuration poisoned");
        (
            self.upload.bytes_per_second(),
            self.download.bytes_per_second(),
        )
    }
    pub fn upload(&self) -> &RateLimiter {
        &self.upload
    }
    pub fn download(&self) -> &RateLimiter {
        &self.download
    }
}

#[derive(Clone)]
pub struct RateLimiter {
    inner: Arc<Mutex<Bucket>>,
}
struct Waiter {
    id: u64,
    waker: Waker,
}
struct Bucket {
    rate: u64,
    credit: u128,
    updated: Instant,
    next_id: u64,
    waiting: VecDeque<Waiter>,
}
impl Default for RateLimiter {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Bucket {
                rate: 0,
                credit: CAPACITY,
                updated: Instant::now(),
                next_id: 0,
                waiting: VecDeque::new(),
            })),
        }
    }
}
impl Bucket {
    fn refill(&mut self) {
        let now = Instant::now();
        self.credit = self
            .credit
            .saturating_add(
                now.saturating_duration_since(self.updated)
                    .as_nanos()
                    .saturating_mul(self.rate as u128),
            )
            .min(CAPACITY);
        self.updated = now;
    }
    fn wake_front(&self) {
        if let Some(waiter) = self.waiting.front() {
            waiter.waker.wake_by_ref();
        }
    }
}
impl RateLimiter {
    #[cfg(test)]
    pub(crate) fn waiting_count(&self) -> usize {
        self.inner
            .lock()
            .expect("transfer bucket poisoned")
            .waiting
            .len()
    }

    pub fn bytes_per_second(&self) -> u64 {
        self.inner.lock().expect("transfer bucket poisoned").rate
    }
    fn set_rate(&self, rate: u64) {
        let mut state = self.inner.lock().expect("transfer bucket poisoned");
        state.refill();
        // Switching away from unlimited begins with one bounded shared burst.
        if state.rate == 0 {
            state.credit = CAPACITY;
        }
        state.rate = rate;
        for waiter in &state.waiting {
            waiter.waker.wake_by_ref();
        }
    }
    fn validate(bytes: u64) -> Result<(), String> {
        if bytes > MAX_BURST_BYTES {
            return Err(format!(
                "transfer reservation exceeds {MAX_BURST_BYTES} bytes"
            ));
        }
        Ok(())
    }
    pub fn try_acquire(&self, bytes: u64) -> Result<Option<RatePermit>, String> {
        Self::validate(bytes)?;
        let mut state = self.inner.lock().expect("transfer bucket poisoned");
        state.refill();
        let charged = state.rate != 0;
        let cost = bytes as u128 * NANOS;
        if charged && (!state.waiting.is_empty() || state.credit < cost) {
            return Ok(None);
        }
        if charged {
            state.credit -= cost;
        }
        Ok(Some(RatePermit {
            limiter: self.clone(),
            credit: if charged { cost } else { 0 },
        }))
    }
    pub fn reserve(&self, bytes: u64) -> Result<Reservation, String> {
        Self::validate(bytes)?;
        Ok(Reservation {
            limiter: self.clone(),
            bytes,
            id: None,
            sleep: None,
            finished: false,
        })
    }
    pub async fn acquire(&self, bytes: u64) -> Result<RatePermit, String> {
        Ok(self.reserve(bytes)?.await)
    }
}

/// Commit before starting irreversible payload I/O; a partial write cannot be refunded.
/// Dropping a not-yet-committed grant returns at most the bucket's burst capacity.
pub struct RatePermit {
    limiter: RateLimiter,
    credit: u128,
}
impl RatePermit {
    pub fn commit(mut self) {
        self.credit = 0;
    }
}
impl Drop for RatePermit {
    fn drop(&mut self) {
        if self.credit == 0 {
            return;
        }
        let mut state = self.limiter.inner.lock().expect("transfer bucket poisoned");
        state.refill();
        state.credit = state.credit.saturating_add(self.credit).min(CAPACITY);
        state.wake_front();
    }
}

/// FIFO waiting state stays with the caller; cancellation removes it immediately.
/// There is no background replenisher and no lock held across an await.
pub struct Reservation {
    limiter: RateLimiter,
    bytes: u64,
    id: Option<u64>,
    sleep: Option<Pin<Box<Sleep>>>,
    finished: bool,
}
impl Future for Reservation {
    type Output = RatePermit;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        assert!(
            !this.finished,
            "completed transfer reservation polled again"
        );
        let mut state = this.limiter.inner.lock().expect("transfer bucket poisoned");
        state.refill();
        let id = match this.id {
            Some(id) => id,
            None => {
                let id = state.next_id;
                state.next_id = state
                    .next_id
                    .checked_add(1)
                    .expect("transfer waiter identity exhausted");
                state.waiting.push_back(Waiter {
                    id,
                    waker: cx.waker().clone(),
                });
                this.id = Some(id);
                id
            }
        };
        let waiter = state
            .waiting
            .iter_mut()
            .find(|waiter| waiter.id == id)
            .expect("owned transfer waiter");
        if !waiter.waker.will_wake(cx.waker()) {
            waiter.waker = cx.waker().clone();
        }
        let cost = this.bytes as u128 * NANOS;
        let front = state.waiting.front().is_some_and(|waiter| waiter.id == id);
        if state.rate == 0 || (front && state.credit >= cost) {
            let charged = state.rate != 0;
            if charged {
                state.credit -= cost;
            }
            state.waiting.retain(|waiter| waiter.id != id);
            state.wake_front();
            this.id = None;
            this.finished = true;
            return Poll::Ready(RatePermit {
                limiter: this.limiter.clone(),
                credit: if charged { cost } else { 0 },
            });
        }
        if !front {
            this.sleep = None;
            return Poll::Pending;
        }
        let delay = (cost - state.credit).div_ceil(state.rate as u128);
        let deadline = state.updated
            + Duration::from_nanos(u64::try_from(delay).expect("bounded transfer delay"));
        drop(state);
        match &mut this.sleep {
            Some(sleep) => sleep.as_mut().reset(deadline),
            None => this.sleep = Some(Box::pin(tokio::time::sleep_until(deadline))),
        }
        poll_deadline(this.sleep.as_mut().unwrap().as_mut(), cx);
        Poll::Pending
    }
}
fn poll_deadline(sleep: Pin<&mut Sleep>, cx: &mut Context<'_>) {
    if sleep.poll(cx).is_ready() {
        // A sub-millisecond deadline can pass between refill and polling.
        // Ready does not register a wake, so explicitly schedule a recheck.
        cx.waker().wake_by_ref();
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            let mut state = self.limiter.inner.lock().expect("transfer bucket poisoned");
            state.waiting.retain(|waiter| waiter.id != id);
            state.wake_front();
        }
    }
}

#[cfg(test)]
mod tests;
