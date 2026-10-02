# Independent Tracker validation audit

PASS: the declared root acceptance plan and supplement are satisfied. No tests or Cargo commands were run by this auditor; this is an independent reparse of raw logs, commands, source patches, binary hashes and timelines.

Baseline source is `842e2edc81d8c89d76c530c0273f0524eea5b861`. The unchanged baseline passed 1704 tests / 4 ignored and did not naturally reproduce the historic failure. The freeze guard refused the transient dirty tree before any baseline sample; its recorded patch timestamp is 68.951s after build completion. Baseline list has1708 unique tests and none of the three new regressions. Green list has1711, adding exactly the three intended tests and removing none.

Source hashes match live files and final static review. Both red and green sources were independently reconstructed by applying archived patches to the verified baseline in a temporary directory; all manifest hashes match. All three retained executables match their SHA records and are distinct. Green copied libtest and the full Cargo target executable have the same SHA.

| Check | Result | Observed wall seconds |
|---|---|---:|
| baseline-default | 1704 passed / 0 failed / 4 ignored | 17.024 |
| red-window | 0 passed / 1 failed / 0 ignored (expected controlled red) | 3.999 |
| red-cleanup | 0 passed / 1 failed / 0 ignored (expected controlled red) | 3.587 |
| green-window | 1 passed / 0 failed / 0 ignored | 0.050 |
| green-first-failure | 1 passed / 0 failed / 0 ignored | 3.103 |
| green-scope | 1 passed / 0 failed / 0 ignored | 0.018 |
| green-cleanup | 1 passed / 0 failed / 0 ignored | 0.017 |
| green-production-routing | 2 passed / 0 failed / 0 ignored | 6.186 |
| green-tracker-threads-1 | 319 passed / 0 failed / 0 ignored | 43.684 |
| green-tracker-threads-4 | 319 passed / 0 failed / 0 ignored | 12.365 |
| green-default-1 | 1707 passed / 0 failed / 4 ignored | 16.011 |
| green-default-2 | 1707 passed / 0 failed / 4 ignored | 15.338 |
| green-default-3 | 1707 passed / 0 failed / 4 ignored | 15.411 |
| full-default | 1925 passed / 0 failed / 10 ignored | 151.327 |
| clippy-default | exit 0 | 30.204 |
| clippy-diagnostic | exit 0 | 30.346 |
| changed-rustfmt | exit 0 | 0.193 |
| diff-check | exit 0 | 0.049 |
| global-rustfmt | exit 1 (two unchanged existing differences) | 1.257 |

All invocations finished within their recorded external deadlines, with no timeout. The red cases intentionally returned101; global rustfmt returned1 for only discovery/store.rs:342 and:485, whose bytes match baseline. All other commands returned0. Default runs recorded8 logical CPUs, no RUST_TEST_THREADS or TOKIO_WORKER_THREADS override, and --nocapture with RUST_BACKTRACE=1. Build/test validation jobs were serialized; raw timeline line content exactly reconstructs the associated logs.

## Controlled failure evidence

The window red child failed with started=[], max_active=0, active=0, elapsed=12.004s and tracker admission timeout while all sixteen same-key global slots were held. Green uses the same held-permit input and retains winner58, max16, active0 and [9,12)s assertions.

The cleanup red child recorded the two-second server accept panic. Its test waited for the first admission/retry error, then performed Stop and owner drain before asserting that the first-attempt outcome notification was missing. The green regression passes with the same saturated global budget and two-second fault deadline after changing the helper to publish failures. The normal real loopback cleanup and original process-wide routing tests also pass.

Each red log embeds a child result in its parent panic and then prints the parent result. The audit counts the final parent result once per invocation; no duplicate failure totals are added. In the full Cargo run each of34 top-level test/doc targets has exactly one result, totaling1925 passed and10 ignored.

## Limits

- The unchanged baseline passed and the historical failed assertion remains absent; controlled red/green tests establish the two repaired fixture weaknesses, not the historical incident cause.
- Red logs contain one child and one parent failure result; each red invocation counts as one intentionally failing regression, not two separate failures.
- No production-network throughput claim, deployment, or guarantee across all scheduler loads follows from finite repeated default-parallel tests.
- The larger initial proposed matrix was not executed; this audit checks root plan.json and acceptance-supplement.json only.
