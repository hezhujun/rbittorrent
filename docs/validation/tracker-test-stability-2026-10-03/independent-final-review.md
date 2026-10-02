# Independent final-review draft

Static verdict: no blocking finding in the frozen green diff. Dynamic acceptance remains pending the root-owned runs below. No Cargo or test execution was performed by this reviewer.

The executed acceptance contract is plan.json plus acceptance-supplement.json: deterministic preserved red/green regressions; tracker-filter once each at threads 1 and 4; three complete default-parallel library runs; one complete default-parallel Cargo suite; default/diagnostic strict Clippy and formatting checks. The larger matrix in independent-static-audit.md was a proposal only and is not presented as executed.

## Evidence already reviewed

The new unchanged-source default-parallel baseline passed 1704 tests, with 4 ignored, in 16.95 seconds. It did not naturally reproduce the historical failure. The deterministic window red test held all 16 process slots for the same wire hash; its child failed with started=[], max_active=0, active=0 and virtual elapsed=12.004s. The deterministic cleanup red test recorded the two-second server accept failure, the three-second admission/retry error, completed Stop/drain, then failed because the first-attempt notification never arrived. These establish concrete test weaknesses under controlled inputs; they do not identify the missing historical Tracker58 assertion or bind the historical 502 endpoint to the cleanup fixture.

## Budget scope review

All added budget override machinery is cfg(test). Ordinary `process()` remains the original OnceLock with tracker 64 total / 16 per hash and control 16 / 16. Default constructors and injected fake-client constructors do not opt into isolation. `tracker_permit` chooses fixture storage only while an explicit task-local scope is active; unscoped unit tests and non-test builds use the original singleton and physical request admission path.

TestTrackerBudgets copies the production limits into fresh FairBudget instances. Each scope clones the same pair, preserving shared ordinary/control accounting inside that fixture. Scope completion and cancellation release the future's owning permits via the existing RAII implementation. The new explicit-scope regression exercises all 64 regular permits, the 16-per-key limit, all 16 control permits, queue cancellation and empty state after release.

The Tracker changes explicitly wrap fourteen paused-time fixtures and one fixture asserting exact 16-way concurrency. Their request futures are polled directly by await/select/FuturesUnordered, with no request moved into tokio::spawn inside those scoped fixtures. WebTorrent background spawns exist elsewhere but are not used by these scoped HTTP/UDP fixture paths. Thus task-local noninheritance does not silently defeat these wrappers. The task-manager helpers deliberately retain global admission, including the actual spawned worker and Stop cleanup. They do not rely on task-local inheritance. Thus the ordinary real loopback test still covers process-wide routing.

Whitespace-insensitive diff preserves the original assertions and input geometry: winner 58, 64 candidates, max_active exactly 16, active zero, elapsed [9,12) seconds, 20-second outer guard, three-second endpoint and nineteen-second round budgets, and thirty-second UDP total budget. The old unwrap is replaced with a contextual panic; it is not relaxed. Existing real HTTP/UDP and global-budget routing tests remain outside these explicit scopes.

## Task-manager fixture and transport review

The new helper records a Result<(), String> for the first Started attempt, before propagating its error. It takes the sender at most once and tolerates an already-closed receiver. A retained retry factory can therefore no longer leave the owner waiting without learning that its first attempt failed. The actual request still uses the global budget.

Only this test helper switches to the existing source-bound tier API with 127.0.0.1. Its existing source-bound HTTP implementation bypasses proxies and binds localhost; registration retains those source IPs for Stopped cleanup. No production proxy policy or ordinary constructor is changed.

The normal recording tracker now has one twenty-second deadline covering accept, headers, writes and any Stop gate, replacing two seconds per accept plus previously unbounded other operations. The normal owner has a twenty-second Started/Stopped workflow, observes server JoinError concurrently while waiting for Started, always attempts the eight-second service shutdown/drain before assertions, and aborts/joins an unjoined server on error. Existing assertions still require exactly two real requests in Started then Stopped order. Unexpected drain or abort failures remain explicit test failures; they are not accepted as successful cleanup.

The deterministic failure regression preserves the original fault: sixteen global same-key permits are held, the server deadline is explicitly two seconds, the first production admission failure is observed through retry state, no requests reached the server, and the first-attempt notification is checked with the original twenty-millisecond bound. Stop and service drain occur before checking the notification and the task must be Stopped. Therefore changing the normal server deadline does not turn the red test green by relaxing its adverse timing input; publishing the missing error outcome does.

## Child teardown review item resolved

Both newly added child-process wrappers now explicitly spawn the child, concurrently collect stdout/stderr, impose their twenty-second real-time wait, kill and await the child on timeout, and drain the pipes before reporting a contextual failure. Both wrappers cap their post-kill reap wait at five seconds and each pipe capture at two seconds; shared byte buffers retain partial output even when a reader is aborted and joined. Both use start_kill() followed by the bounded wait(). Both retain kill_on_drop as a last ownership backstop. Original global routing wrappers remain unchanged. No new process-global panic hook was added.

The earlier output-future-drop finding is resolved. Outer root process watchdogs remain part of the declared acceptance contract; a test's orderly cleanup path is not a proof against arbitrary operating-system failure. No claim is made that a failed drain succeeded.

## Exact reviewed source fingerprints

- `src/network_budget.rs`: `befc32cdc971adaeac2d4b94766a0e3c557a427112b06a2c433dbf2112d1aacf`
- `src/tracker/tracker_manager.rs`: `d7d3c077c97ed63bce4e171202d5e993600e278369e757a5614faa045fc00e3b`
- `src/task_manager.rs`: `4317a2269d591251968298bc279560d868c03016fe2029141d28a56a87935f26`

## Acceptance boundary

The preserved controlled red tests establish two test assumptions that could fail under interference; they do not prove the historical unseen Tracker58 assertion or explain the unbound historical HTTP 502 messages. The new unchanged-source default run passed. A final pass claim requires the declared root runs and source/binary binding; this review alone does not supply runtime results. The earlier large thread-count matrix was a proposal and must not be presented as executed.

Binding update: this review now matches all three files in `green-source-sha256.json`. The last change only aligned the window child wrapper with the bounded five-second reap and two-second capture pattern; it was reread in full, and no blocking static finding was added. The other two reviewed file hashes are unchanged. Dynamic root acceptance remains pending.
