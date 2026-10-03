# Final source and validation audit

Result: **PASS** (36 checks). Audit UTC: 2026-10-03T04:57:28.539744+00:00. No Cargo, tests, measurements, or repository writes were performed.

- `validation-source-sha256.json`, `current-source-sha256.json`, the release source archive and all 151 current source files match exactly; the recorded build-source scope has no omissions/additions. The three schema3 implementation/test SHA values also match the earlier independent review.
- Against the frozen 22262b2 source, only recovery_pipeline.rs and recovery_timing.rs change, plus the new timing_tests.rs module. No production code changed after validation/build freezing.
- All seven final tool files match their manifest. run.py is unchanged since the baseline audit. The completed baseline audit is reused without rereading its 344 source files.

Release example SHA-256: `4a6aa425f2d616a7c5ed5a6f04b6ea85b5106823cbb510f18d55c3f6e2419d3e`.
Release service SHA-256: `c0387364391cceff47bd68ab19bd1b3419f20d183cd7e4a067e56c6faf81b0fb`.

Both archived binaries match their target outputs, recorded successful release command, build-time timestamps and binding. Existing baseline SHA also remains unchanged. Source snapshots and the validation script’s before/after guards bind the test/build sequence; this is not a hermetic or reproducible-build proof.

Independently summed recorded results:

- Full default Rust: **1930 passed, 0 failed, 10 ignored**, across 34 result sections.
- Storage: **151 passed**. Recovery example: **5 passed**.
- Strict Clippy: default and `checkpoint-blocking-diagnostics`, both `--all-targets -- -D warnings`, exit 0.
- Python: original validation **57 passed**; final post-measurement tools suite **58 passed**, exit 0.
- `cargo fmt --check`: exit 1, exactly the two existing `src/discovery/store.rs` hunks at 342 and 485. That file matches HEAD. No new-file formatting failure is recorded.

The Rust linker reports a compact-unwind `__eh_frame` size warning in the storage/full logs; the suites completed successfully. This audit does not describe those logs as warning-free.

Read-only code review confirms frozen t3 remains inside the hash await branch, disabled clock sampling stays lazy, and all added storage is fixed size. Queue/run/observe keep their stated wall-clock meaning; observe includes worker cleanup/payload release and dispatch/poll. Algorithm, full rehash, issued-work drain and checkpoint ACK boundaries stay unchanged.

The retention fix closes the reported present-checkpoint omission: every current non-payload fixture file is enumerated and hashed, and its inventory must exactly equal the retention fixture SHA keys. A final regression deletes a retained state file’s SHA entry and requires rejection. Simultaneous removal of both file and declaration is outside that inventory check alone; raw verify records and external evidence binding remain necessary. Internal schedule validation also does not replace external frozen-plan verification.

The root cancellation summary reports all six v1/hybrid/v2 × Stop/SIGTERM cases with unchanged checkpoint and independent verification; its example/service hashes match this release. This audit records that summary only. Detailed raw cancellation auditing belongs to the separate tests-agent report.

Full checks, command metadata, per-file hashes and evidence digests are in `final-source-validation-audit.json`.
