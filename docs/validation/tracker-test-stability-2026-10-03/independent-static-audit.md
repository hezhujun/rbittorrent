# Independent read-only audit of the earlier Tracker failure and hang

Audited at HEAD 842e2ed on 2026-10-03. No repository edits, Cargo commands, test runs or benchmarks were performed. Sources: the checked-in tracker-retest-review.md, retained /tmp/rb-recovery-pipeline-20261002 full-rust records, and current Tracker/task manager/network budget code.

## What the old evidence establishes

- The failing test was `tracker::tracker_manager::tests::magnet_bootstrap_attempts_tracker_58_with_at_most_16_in_flight` (full-rust.log line 1844). Its FAILED line falls between timestamped messages at 12:13:20.293194Z and 12:13:20.309128Z; this brackets adjacent log arrival order, not an exact test completion timestamp.
- The hanging test was `task_manager::tests::stopping_pending_magnet_cleans_up_started_tracker_before_dropping_worker` (line 2312), with only the libtest “over 60 seconds” indication. Its exact start/poll location is absent.
- Cargo began at 2026-10-02 12:09:34.994906Z. Compilation reported 3m24s. The retained SIGTERM timestamp is 12:51:34.375512Z; wrapper elapsed is 2519.418823 seconds, about 41m59s. The last timestamped log was 12:14:38.044288Z, approximately 36m56s before interruption. The previous report's “over seven minutes” is only a weak lower bound and does not characterize the actual recorded elapsed time.
- The initial run reached `running 1708 tests` in the library binary and never printed a normal suite result/failure section. It exited by SIGTERM (Cargo status 101), so later binaries were not validated in that run.
- The first failure's assertion, values and backtrace were not preserved. Default output capture plus interruption while another test remained pending explains this evidence gap. The log's two metadata-worker panic messages concern explicitly named panic fixtures and cannot substitute for the missing Tracker panic.
- The same source passed both isolated reruns and a complete four-thread run. That is narrower evidence than default-parallel reliability and does not establish an existing flake or a contention root cause.
- The loopback HTTP 502 warnings at 12:13:19.998059Z (127.0.0.1:53376), 12:13:20.617259Z (127.0.0.1:53435), and 12:14:38.044288Z (53376) cannot be bound to this hanging fixture. Its server emits only HTTP 200. The repeated 53376 errors could be retry-related but are not proof of proxy routing or test identity.

## Concrete static coupling

`src/network_budget.rs:151` creates a process-global OnceLock with ordinary Tracker capacity 64 and per-info-hash capacity 16. `src/tracker/tracker_manager.rs:1166` acquires that budget before calling even an injected fake HTTP client. Therefore `TrackerManager::with_client` does not isolate a test from other tests' admission.

The target paused-time test at tracker_manager.rs:3750 uses `magnet_started_request()` (3737), whose info_hash is always `[91;20]`. Numerous neighbouring tests reuse that helper; paused-time examples include endpoint-window refill (3786), empty-success ordering (3813), periodic empty success (3834), sequential tier order (3863), and replenishment fallback (3883). They are separate Tokio runtimes, but share the same 16-per-hash quota and 64 process quota. The per-endpoint three-second timeout encloses admission (2066 onward), whose own deadline is also three seconds (network_budget.rs:308). A timer in one paused runtime can expire while a permit remains held by a different runtime. Unique fixture hashes would remove this per-key collision but would not eliminate global-64 coupling.

The target's fake winner only increments `active` after admission; thus `max_active == 16`, the virtual elapsed `[9,12)` bound, and even reaching winner 58 can all be affected. The old log does not reveal which assertion failed. Permit ownership is RAII with cancellation removal (network_budget.rs:43-145); static reading does not establish a leaked permit.

Important exclusion: `network_budget_routing_tests.rs:14` and `:174` explicitly spawn exact single-test child processes before saturating the process budget. The saturation test in `network_budget_tests.rs:102` copies configured limits into independent FairBudgets. Those deliberate saturation helpers do not, as written, saturate the parent libtest singleton. Do not blame them from their test names alone.

Reqwest's OnceLock is per client (tracker_manager.rs:604), not a second process-global Tracker cache. The normal builder at :608 has connect/read/total timeouts but no explicit no_proxy. The reviewed files contain no process environment mutation or global panic hook mutation. Current shell observations: os.cpu_count()=8, RUST_TEST_THREADS unset, TOKIO_WORKER_THREADS unset, common upper/lowercase proxy variables unset. These were not archived for the original run, so they cannot establish its effective default thread count or rule out OS proxy settings.

## Why the cleanup test can wait forever

The fixture (task_manager.rs:7757 onward) waits on `started_receiver.await` without a deadline at :7810. The sender is kept in an Arc<Mutex<Option<Sender>>> captured by the reusable worker factory. On Started request failure, `?` returns before sending/taking it, but the reusable factory retains the sender. The receiver therefore neither succeeds nor closes.

A Magnet error enters the production retained retry loop (:1609 onward): 15s, 60s, 300s, 900s, then 1800s delays (:3222). Meanwhile the recording server's accept deadline is only two seconds (:3830), below the admission timeout of three seconds and HTTP total timeout of fifteen seconds. A server task panic is not observed until `tracker_task.await` after Started and Stop; both are unreachable while the receiver is waiting. Header reads (:3837) and the final join also have no local deadline. This is a concrete fixture liveness weakness independent of whether the first failure is proxy, scheduling or admission related.

The actual supplied worker calls Tracker preparation only; no recovery generation is provided, so the cooperative recovery branch is not selected. Stop cleanup itself is bounded by the five-second Tracker grace (torrent_runner.rs:197-220). A seven/forty-minute blocked Stopped request is not the strongest static explanation; hanging before `manager.stop` is.

## Fixed reproduction and acceptance matrix proposal

Build once and record exact libtest binary SHA, source SHA/commit, rustc version, OS, available logical CPUs, RUST_TEST_THREADS/TOKIO_WORKER_THREADS presence, and sanitized proxy presence. Separate build time from test wall time. Use fresh process/log directories for every invocation; do not run unrelated Cargo/measurements concurrently.

1. Baseline exact tests: each of the two named tests, ten fresh invocations, `--test-threads=1 --nocapture`; 60s external wall limit each. This tests isolated stability and ensures the cleanup wait cannot consume an unbounded run.
2. Shared suite: the library filter `tracker` includes both target names and other Tracker consumers. Run fixed `--test-threads=1`, `4`, `8`, and omitted/default, three fresh invocations per setting, with `--nocapture`; 180s external wall limit each. Record the actual selected test list/count before runs. Keep default separate even if current CPU count is eight.
3. After a narrow fix: repeat the exact same matrix; then full suite at explicit four threads once and omitted/default twice, each externally bounded to 600s. All must finish with a normal result and zero failures. A four-thread pass alone cannot close this issue.
4. Deterministic regression should expose the actual failure mechanism: either a scoped budget/isolated process for timing-sensitive fakes, or a controlled conflicting holder demonstrating that their prior assumptions relied on shared admission. Do not weaken `max_active` or extend discovery production budgets just to make tests pass. Retain the independent production routing/fairness regressions.
5. Cleanup fixture should surface failure promptly: bounded Started wait, observe server JoinError concurrently, include recorded requests and task retry status in the error, and ensure the fixture always reaps/releases its owned tasks. A loopback-only no-proxy client may isolate that fixture's transport if evidence supports proxy involvement; do not change the production proxy policy based only on the old 502s.

## Preserving the missing panic and diagnosing hangs

Use `RUST_BACKTRACE=1` and explicit `--nocapture` on every reproduction. `--show-output` alone is insufficient because it still waits until tests finish. Preserve raw stdout/stderr plus separate monotonic/UTC receive timestamps, command/selected test list, source and binary hashes, child PID/process group, exit status/signal, wall time and timeout reason. Do not install a new process-global panic hook in parallel tests.

On timeout, first collect a bounded macOS `sample` of the owned libtest PID if available (e.g. a three-second sample), then terminate that owned process group, allow a short grace and kill/reap only if needed. Stack samples may identify blocked runtime threads but do not necessarily locate an async future. Keep all partial output. A Tokio timeout inside a paused runtime is not an external wall-clock watchdog. Label failed, timed-out and killed runs distinctly; do not drop them after a passing rerun.

This audit proposes mechanisms and a fixed test plan; it does not claim a reproduced root cause or a repair.
