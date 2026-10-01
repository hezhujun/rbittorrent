use crate::request_window::DownloadRequestWindow;
use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;
use tokio::time::Instant;

pub const BLOCK: usize = 16 * 1024;
pub const TIMEOUT_US: u64 = 60_000_000;

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Policy {
    Baseline,
    RttFloorV1,
}
impl Policy {
    pub fn parse(value: &str) -> Result<Self, &'static str> {
        match value {
            "baseline" => Ok(Self::Baseline),
            "rtt-floor-v1" => Ok(Self::RttFloorV1),
            _ => Err("unknown policy"),
        }
    }
}
#[derive(Clone, Debug, Serialize)]
pub struct Scenario {
    pub name: String,
    pub delay_us: u64,
    pub blocks_per_second: u64,
    pub reqq: usize,
    pub jitter: bool,
    pub rate_step: bool,
    pub read_pause: bool,
    pub drop_all: bool,
    pub drop_one: bool,
}
impl Scenario {
    pub fn named(name: &str) -> Result<Self, &'static str> {
        let mut s = Self {
            name: name.into(),
            delay_us: 20_000,
            blocks_per_second: 200,
            reqq: 128,
            jitter: false,
            rate_step: false,
            read_pause: false,
            drop_all: false,
            drop_one: false,
        };
        match name {
            "low" => (),
            "medium" => s.delay_us = 200_000,
            "high" => s.delay_us = 1_500_000,
            "reqq8" => {
                s.delay_us = 200_000;
                s.reqq = 8;
            }
            "slow" => {
                s.delay_us = 100_000;
                s.blocks_per_second = 4;
            }
            "step" => s.rate_step = true,
            "jitter" => s.jitter = true,
            "read-pause" => s.read_pause = true,
            "no-response" => s.drop_all = true,
            "one-missing" => s.drop_one = true,
            _ => return Err("unknown scenario"),
        }
        Ok(s)
    }
    pub fn due(&self, id: usize, received_us: u64, previous_due: u64) -> u64 {
        let delay = if self.jitter {
            20_000 + ((id * 37) % 10) as u64 * 20_000
        } else {
            self.delay_us
        };
        let eligible = received_us + delay;
        let start = previous_due.max(eligible);
        let rate = if self.rate_step && start >= 5_000_000 {
            8
        } else {
            self.blocks_per_second
        };
        start + 1_000_000_u64.div_ceil(rate)
    }
    pub fn drops(&self, id: usize) -> bool {
        self.drop_all || (self.drop_one && id == 0)
    }
}

pub struct Controller {
    baseline: DownloadRequestWindow,
    origin: Instant,
    first: Option<u64>,
    policy: Policy,
    samples: VecDeque<u64>,
    min_response_us: Option<u64>,
}
impl Controller {
    pub fn new(policy: Policy) -> Self {
        Self {
            baseline: Default::default(),
            origin: Instant::now(),
            first: None,
            policy,
            samples: VecDeque::new(),
            min_response_us: None,
        }
    }
    pub fn sent(&mut self, now: u64) {
        self.first.get_or_insert(now);
        self.baseline
            .request_sent(self.origin + Duration::from_micros(now));
    }
    pub fn accepted(&mut self, now: u64, sent: u64) {
        self.baseline
            .accepted_block(BLOCK as u64, self.origin + Duration::from_micros(now));
        self.samples.push_back(now);
        self.min_response_us = Some(
            self.min_response_us
                .map_or(now - sent, |old| old.min(now - sent)),
        );
    }
    pub fn target(&mut self, now: u64, reqq: usize) -> usize {
        let original = self
            .baseline
            .target(self.origin + Duration::from_micros(now));
        if matches!(self.policy, Policy::Baseline)
            || self.first.is_none_or(|first| now - first < 3_000_000)
        {
            return original.min(reqq);
        }
        while self.samples.front().is_some_and(|t| now - t >= 3_000_000) {
            self.samples.pop_front();
        }
        let budget = (2 * self.min_response_us.unwrap_or(0)).clamp(250_000, 3_000_000);
        ((self.samples.len() as u64 * budget)
            .div_ceil(3_000_000)
            .clamp(2, 128) as usize)
            .min(reqq)
    }
}

#[derive(Serialize)]
pub struct Event {
    pub at_us: u64,
    pub kind: &'static str,
    pub block: usize,
    pub outstanding: usize,
    pub target: usize,
    pub response_us: Option<u64>,
}
#[derive(Serialize)]
pub struct ResultRow {
    pub schema_version: u32,
    pub evidence: &'static str,
    pub policy: Policy,
    pub scenario: Scenario,
    pub blocks: usize,
    pub accepted_blocks: usize,
    pub accepted_bytes: usize,
    pub completed: bool,
    pub payload_verified: bool,
    pub timed_out: bool,
    pub elapsed_us: u64,
    pub requests: usize,
    pub duplicate_requests: usize,
    pub max_outstanding: usize,
    pub outstanding_block_us: u128,
    pub events: Vec<Event>,
}
pub struct Recorder {
    pub row: ResultRow,
    last_us: u64,
    outstanding: usize,
}
impl Recorder {
    pub fn new(evidence: &'static str, scenario: Scenario, policy: Policy, blocks: usize) -> Self {
        Self {
            row: ResultRow {
                schema_version: 1,
                evidence,
                policy,
                scenario,
                blocks,
                accepted_blocks: 0,
                accepted_bytes: 0,
                completed: false,
                payload_verified: false,
                timed_out: false,
                elapsed_us: 0,
                requests: 0,
                duplicate_requests: 0,
                max_outstanding: 0,
                outstanding_block_us: 0,
                events: Vec::new(),
            },
            last_us: 0,
            outstanding: 0,
        }
    }
    pub fn event(
        &mut self,
        now: u64,
        kind: &'static str,
        block: usize,
        outstanding: usize,
        target: usize,
        response_us: Option<u64>,
    ) {
        self.row.outstanding_block_us += u128::from(now - self.last_us) * self.outstanding as u128;
        self.last_us = now;
        self.outstanding = outstanding;
        self.row.max_outstanding = self.row.max_outstanding.max(outstanding);
        if kind == "request" {
            self.row.requests += 1;
        }
        if kind == "piece" {
            self.row.accepted_blocks += 1;
            self.row.accepted_bytes += BLOCK;
        }
        self.row.events.push(Event {
            at_us: now,
            kind,
            block,
            outstanding,
            target,
            response_us,
        });
    }
    pub fn finish(mut self, now: u64, timeout: bool) -> ResultRow {
        self.row.outstanding_block_us += u128::from(now - self.last_us) * self.outstanding as u128;
        self.row.elapsed_us = now;
        self.row.timed_out = timeout;
        self.row.completed = self.row.accepted_blocks == self.row.blocks && !timeout;
        self.row.payload_verified =
            self.row.completed && self.row.evidence == "tcp-controller-not-production-session";
        self.row
    }
}

pub fn run(scenario: Scenario, policy: Policy, blocks: usize) -> ResultRow {
    let mut c = Controller::new(policy);
    let mut r = Recorder::new("virtual-controller", scenario.clone(), policy, blocks);
    let mut pending = BTreeMap::<usize, u64>::new();
    let mut arrivals = VecDeque::new();
    let (mut now, mut last_due, mut next) = (0, 0, 0);
    loop {
        let target = c.target(now, scenario.reqq);
        while next < blocks && pending.len() < target {
            pending.insert(next, now);
            c.sent(now);
            r.event(now, "request", next, pending.len(), target, None);
            if !scenario.drops(next) {
                last_due = scenario.due(next, now, last_due);
                arrivals.push_back((last_due, next));
            }
            next += 1;
        }
        if pending.is_empty() {
            return r.finish(now, false);
        }
        let deadline = pending.values().copied().min().unwrap() + TIMEOUT_US;
        let Some((due, id)) = arrivals.pop_front() else {
            return r.finish(now.max(deadline), true);
        };
        now = now.max(due);
        // This protects the existing oldest-request age boundary; no retries are introduced.
        if now >= deadline {
            return r.finish(deadline, true);
        }
        let sent = pending.remove(&id).unwrap();
        c.accepted(now, sent);
        let target = c.target(now, scenario.reqq);
        r.event(now, "piece", id, pending.len(), target, Some(now - sent));
        if scenario.read_pause
            && r.row.accepted_blocks.is_multiple_of(64)
            && r.row.accepted_blocks < blocks
        {
            now += 500_000;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_model_case_obeys_limits_and_expected_completion() {
        for case in [
            "low",
            "medium",
            "high",
            "reqq8",
            "slow",
            "step",
            "jitter",
            "read-pause",
            "no-response",
            "one-missing",
        ] {
            for policy in [Policy::Baseline, Policy::RttFloorV1] {
                let s = Scenario::named(case).unwrap();
                let result = run(s.clone(), policy, 2048);
                assert!(result.max_outstanding <= s.reqq.min(128));
                assert_eq!(
                    result.completed,
                    !(s.drop_all || s.drop_one),
                    "{case}/{policy:?}"
                );
                assert_eq!(result.duplicate_requests, 0);
                assert_eq!(result.accepted_bytes, result.accepted_blocks * BLOCK);
            }
        }
    }
    #[test]
    fn delay_is_a_pipeline_not_per_request_stop_and_wait() {
        let s = Scenario::named("medium").unwrap();
        assert_eq!(s.due(0, 0, 0), 205_000);
        assert_eq!(s.due(1, 0, 205_000), 210_000);
    }
    #[test]
    fn no_response_stops_at_original_sixty_second_boundary() {
        let row = run(
            Scenario::named("no-response").unwrap(),
            Policy::Baseline,
            64,
        );
        assert!(row.timed_out);
        assert_eq!(row.elapsed_us, TIMEOUT_US);
        assert_eq!(row.requests, 16);
    }
}
