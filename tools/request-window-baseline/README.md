# Request-window controlled screening

This experiment evaluates the existing rate-adaptive `2..128` block window, capped
by `reqq`; those capabilities already exist. The baseline imports the exact source
`src/peer/request_window.rs`. No production policy is modified by this tool.

Evidence has three distinct levels:

1. **Virtual controller:** deterministic event clock and serialized supplier queue.
2. **TCP controller:** actual loopback TCP and production Request/Piece framing,
   separate request reader and bandwidth-limited response writer, exact block-data
   validation. It does not run PeerSession, negotiate reqq, hash/commit pieces, or
   run Fast/Reject/choke/retry logic.
3. **Production PeerSession:** required separately before retaining any candidate.
   Neither controller result establishes downloader throughput or disk behavior.

A 500 ms read pause every 64 blocks represents a slow consumer. It is not a disk
benchmark. Response delay includes supplier queueing, local socket read delays and
consumer pauses; it is **application-observed latency, not pure network RTT**.
Outstanding block-time is the integral of issued, unconsumed requests, not RSS or
kernel queue size. Source timestamps are supplied explicitly in the virtual model.
The model enforces the existing 60-second oldest-outstanding age boundary, without
introducing retries. Production snub progress, the 180-second idle boundary and
non-Fast Unchoke reissue behavior require separate session tests.

## Frozen candidate and matrix

`rtt-floor-v1` is an experimental adapter only. Keep original startup for the first
three seconds; afterwards use effective blocks accepted in the rolling last three
seconds / 3, multiplied by `clamp(2 * historical minimum response delay, 250ms, 3s)`.
Round up and cap to `2..128`, then reqq. The historic minimum is not aged out; this
is a known candidate limitation under path changes. No timeout or retransmission
policy is changed. The candidate uses a sliding rate window whereas the baseline
uses three completed seconds; consequently differences cannot be attributed solely
to RTT. Parameters and acceptance gates are fixed before results.

Every case represents 2048 blocks of 16 KiB (32 MiB). The virtual model does not
materialize payload: `accepted_bytes` is a nominal count and `payload_verified` is
false. TCP validates every actual block and sets `payload_verified` only after full
completion. Model cases:

| Case | Response delay | Supplier rate | reqq | Perturbation |
| --- | --- | --- | --- | --- |
| low | 20 ms | 200 blocks/s | 128 | none |
| medium | 200 ms | 200 blocks/s | 128 | none |
| high | 1500 ms | 200 blocks/s | 128 | none |
| reqq8 | 200 ms | 200 blocks/s | 8 | none |
| slow | 100 ms | 4 blocks/s | 128 | none |
| step | 20 ms | 200 then 8 blocks/s | 128 | service begins after 5 s at reduced rate |
| jitter | 20..200 ms fixed sequence | 200 blocks/s | 128 | per-block deterministic variation |
| read-pause | 20 ms | 200 blocks/s | 128 | pause reading 500 ms every 64 blocks |
| no-response | 20 ms | 200 blocks/s | 128 | all replies absent, expected timeout |
| one-missing | 20 ms | 200 blocks/s | 128 | block 0 absent, expected timeout |

The seed computes each response deadline as `max(previous_deadline,
request_received + delay) + serialization_time`. This is a pipelined FIFO supplier;
jitter can cause FIFO head-of-line delay and is not a packet-loss simulator. TCP
OS scheduling/timer precision can differ from the virtual schedule.

Model runs both policies once for all 10 cases (20 runs). Only a passing model
admits the TCP matrix: low/medium/high/reqq8/jitter/read-pause; one warmup pair and
four formal pairs per case (60 runs, 12 warmup and 48 formal, 1.875 GiB total).
Policy order alternates each iteration and case order rotates. All raw runs remain.

Fixed gates:

- All normal cases complete and verify, outstanding never exceeds reqq/128, no
  duplicate requests. Expected missing-response cases still time out.
- Model: every normal case candidate/baseline elapsed ratio <= 1.02.
- TCP: each case median paired elapsed ratio <= 1.03 and worst pair <= 1.10.
- At least one registered normal case reduces outstanding block-time by >=25%.
- A failed model candidate is rejected without changing thresholds or parameters.
  Baseline-only TCP smoke may validate the harness but cannot reverse this rejection.
- Passing screening only authorizes a later real production Session A/B. Fast,
  cancellation, timeout, reissue and actual storage regressions must also pass.

## Run (root agent owns execution)

```sh
cargo build --offline --release --example request_window_baseline
cargo test --offline --example request_window_baseline
python3 -m unittest discover -s tools/request-window-baseline -p 'test_*.py'
python3 tools/request-window-baseline/run.py --mode model \
  --binary target/release/examples/request_window_baseline --source "$PWD" \
  --output /tmp/rb-request-window-model
# Only after the frozen model gate passes:
python3 tools/request-window-baseline/run.py --mode tcp \
  --binary target/release/examples/request_window_baseline --source "$PWD" \
  --model-summary /tmp/rb-request-window-model/summary.json \
  --output /tmp/rb-request-window-tcp
```

The runner refuses an existing output directory, freezes source/diff/binary hashes,
checks them before and after every process, preserves stdout/stderr and any failure,
recomputes counts and outstanding integrals from raw events, and reports every pair.
`elapsed_us` is controller time through final payload validation (virtual time for
model), excluding setup and process startup. `process_wall_seconds` is separate and
is not payload throughput. A raw per-event latency sample is available; no mean is
labelled a percentile. Logs/events are collected equally for both controller policies;
this does not quantify production instrumentation overhead.
