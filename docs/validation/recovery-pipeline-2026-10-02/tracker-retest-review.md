# Tracker regression review during recovery pipeline validation

Read-only review by pipeline_tests subagent, 2026-10-02. Repository: /home/user/rbittorrent. No production/test edits, Cargo invocations, or measurements were performed for this review.

## Observed results and limits

The original default-parallel run did not complete. Its preserved full-rust.log reports magnet_bootstrap_attempts_tracker_58_with_at_most_16_in_flight as FAILED and stopping_pending_magnet_cleans_up_started_tracker_before_dropping_worker running for over 60 seconds. Root terminated the exact libtest process after over seven minutes; full-rust-interruption.json records PID, signal and reason. Because libtest was interrupted before its final failure report, the first failure's exact failed assertion and the hanging future's exact poll location are unavailable. This is a failed/incomplete validation attempt, not a passing suite or established pre-existing flake.

Independent reading of retained rerun records confirms:
- tracker-cleanup-isolated: same test/code, one passing test, 0.42 seconds libtest time; process returned zero under its 90-second limit (1.3299 seconds including Cargo startup).
- tracker-budget-isolated: same test/code, one passing test, 0.02 seconds libtest time; process returned zero under its 90-second limit (0.2927 seconds including Cargo startup).
- full-rust-bounded: complete `cargo test --locked --offline -- --test-threads=4`, returned zero within 93.0920 seconds against a 600-second limit. Aggregate parsed results: 1922 passed, 0 failed, 10 ignored.

These reruns establish successful isolated and four-thread suite validation. They do not establish that the initial failure was caused by contention, eliminate the initial failure, or prove default-parallel reliability.

## Pending magnet cleanup test: concrete call path

- src/task_manager.rs:7757 defines the test. Its supplied worker at :7778-7804 invokes only TrackerPreparationCleanup::tracker -> TrackerManager::request_tiers, sends the Started oneshot after success, then intentionally remains pending. This worker does not call FileManager, RuntimeDataManager recovery, or recovery_pipeline::scan.
- add_pending_with wraps the supplied worker into PrepareOutcome::Ready at src/task_manager.rs:1280-1300. add_pending_with_outcome passes no recovery generation at :1322-1334, so cooperative_recovery is false at :1479. The altered recovery worker branch therefore is not selected by this fixture.
- src/task_manager.rs:7810 awaits started_receiver without a deadline. The oneshot sender lives in an Arc<Mutex<Option<Sender>>> captured by the reusable worker factory (:7767-7768, :7778-7781); a failed request leaves it present rather than closing it.
- A request error returns from the worker before sending Started (:7801-7803). The magnet error branch at src/task_manager.rs:1609-1669 preserves the task and retries, with 15 seconds, 60 seconds, 300 seconds, etc. from metadata_retry_delay at :3222. Thus an initial failed Started request can leave the test awaiting the oneshot through indefinitely repeated retries.
- The local recording tracker has a two-second accept timeout at src/task_manager.rs:3830-3834, but header reads at :3837-3842 have no separate deadline. A failed accept panics its spawned task; the test only awaits that task after manager.stop at :7813, which cannot occur while Started is pending.
- request_tiers -> request -> request_http obtains a process-wide Tracker permit (src/tracker/tracker_manager.rs:1166-1185; src/network_budget.rs:289-322). Admission is bounded at THREE seconds; it is not unbounded. Its bound exceeds the fixture's two-second accept deadline. The HTTP client separately uses 5-second connect, 10-second read and 15-second total timeouts (src/tracker/tracker_manager.rs:31-33 and :608-612).
- Stop cleanup itself is bounded at five seconds: TrackerPreparationCleanup::cleanup -> announce_registered_stopped_bounded, src/torrent_runner.rs:197-220. An indefinitely stuck Stopped network request is therefore not the strongest static explanation for this seven-minute hang.

Candidate explanation, not established root cause: initial Started admission/network delay can outlast the short local listener deadline; that failure starts the retained factory's retry loop, while the test waits forever for Started. The same log has repeated HTTP 502 warnings for loopback endpoint 127.0.0.1:53376; the recording fixture only generates HTTP 200 (src/task_manager.rs:3857-3866). The log does not bind that endpoint to this test, so those warnings cannot prove the path or a proxy cause. A read-only check found all common upper/lowercase HTTP_PROXY, HTTPS_PROXY, ALL_PROXY and NO_PROXY variables unset; that does not exclude system proxy or transparent routing behavior.

## Tracker 58 test: concrete call path and candidate interaction

- src/tracker/tracker_manager.rs:3750-3783 is a paused-time Tokio test using a fake LateWinnerTrackerHttpClient and 64 indexed candidates. It requires winner 58, virtual elapsed time in [9,12) seconds, exactly 16 maximum active requests and zero remaining requests.
- Its call is request_magnet_bootstrap_tiers -> request_magnet_bootstrap_tiers_inner (:1898) -> request_magnet_tracker_candidate (:2035) -> request -> request_http -> process-wide tracker_permit. It does not call storage or recovery_pipeline.
- Despite the fake HTTP implementation and paused runtime, admission uses the shared process-wide budget (src/network_budget.rs:151-163 and :289-322). Other tests can share the global 64/16 tracker limits; many fixtures also reuse request.info_hash [91;20] from magnet_started_request (:3735-3747). The candidate endpoint timeout encloses admission (src/tracker/tracker_manager.rs:2066-2107). Cross-test permits can therefore affect which fake requests start and virtual timing, providing a concrete contention candidate.
- We cannot identify whether the initial failed assertion was winner selection, elapsed bound, max_active, or another requirement because the interrupted run never printed its assertion details.

## Relation to the candidate and acceptance boundary

The reviewed tests have no direct call path into the changed recovery scanner; git diff --name-only during review also showed task_manager.rs, torrent_runner.rs, network_budget.rs and tracker_manager.rs unchanged. The new recovery tests still add work to a default-parallel process, so absence of a direct call does not exclude indirect scheduling effects. The same-code isolated tests and full four-thread rerun are reasonable acceptance evidence, with the initial failed/interrupted run preserved and the root cause explicitly unresolved. No unrelated production or test change was made as part of this recovery optimization.
