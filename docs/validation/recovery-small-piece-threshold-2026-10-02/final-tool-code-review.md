# Final tool code review

Read-only independent review at 2026-10-02T15:58:44.526108+00:00.

Result: no blocking correctness finding in the five remaining `tools/recovery-baseline` changes.

## Scope and production restoration

At review time, `git diff HEAD --name-only` contained exactly the five tool/documentation files below. `git diff HEAD -- src Cargo.toml Cargo.lock examples benches tests` was empty; there were no untracked production/harness files. Thus the rejected threshold mechanism and its Rust test changes are absent from the final checkout. The production baseline remains `0790e0743a4e6ad8104a966461e449f251dcc9fe`.

- `tools/recovery-baseline/README.md` — SHA-256 `efbde7f5ced011bc6ee0010700b176437907deeb47af78746039682bc15a6301`
- `tools/recovery-baseline/run.py` — SHA-256 `14ffc8e5da1b3a54ba7e13d28d5d2a827e2e01341f304871b0d43d85fceee7ce`
- `tools/recovery-baseline/cancel.py` — SHA-256 `946ace1b849ac93939b2406fb2ec4c1cbc66c44d55d56424e5fa145f0461d858`
- `tools/recovery-baseline/test_run.py` — SHA-256 `d8d3b38233e3fbc9fd38fbd4fcc93bbbeaaa58f622746a65e75296fd1abb3fab`
- `tools/recovery-baseline/test_cancel.py` — SHA-256 `b3808bf02490c9f4bb1408db9f52d9eaa0c4a47e4d3b3b0e23e9e309be6ba9fb`

## Code review

- Both CLI parsers validate `--pipeline-min-kib` as a power of two in 1..2048, defaulting to 1. Existing valid fixtures have pieces of at least 16 KiB, so the default retains the old schema-2 acceptance behavior. Historical schema-1 checks remain unchanged.
- The new flag is forwarded only to diagnostic validation and recorded provenance. It is not passed to the application and cannot change the scan algorithm. Timing-off runs still require no event and return null diagnostics; they cannot prove an algorithm declaration. Timing-on and cancellation reject a schema-2 flag inconsistent with the declared interval. The README describes this scope accurately.
- Cancellation records the original monitored checkpoint paths and SHA-256 map before starting the service. On the normal verified-event path, it rehashes those same paths after process exit, writes the actual before/after maps and comparison result, then rejects unequal bytes. These evidence writes are outside the measured cancellation interval. Failed earlier steps retain the initial map with null comparison rather than claiming unchanged checkpoints.
- Existing process cleanup, partial-scan/zero-checkpoint-attempt checks, durable stop-reason checks, and independent payload verification remain in place. `main(argv=None)` preserves normal script invocation and enables parser testing.
- New unit coverage checks default/range parsing, wrong algorithm rejection, serial and pipeline boundaries, historical-schema compatibility, nondefault argument forwarding/provenance, and evidence maps for both unchanged and changed bytes. It does not replace the real cancellation fixture runs.

## Evidence independently inspected

The final Python log reports 43 tests passing. The recorded real cancellation command completed with return code 0 and six results, covering v1/hybrid/v2 × Stop/SIGTERM with the retained production binary and default expected minimum. The summary has no failure. Each successful result reports an active partial cancelled event with zero checkpoint attempts/writes, unchanged checkpoints, and independent payload verification.

I independently loaded all six new `checkpoint-sha256.json` artifacts, required nonempty equal before/after maps with `unchanged=true`, and rehashed every current monitored checkpoint against its recorded after value:

- v1/stop: 2 monitored checkpoints
- v1/sigterm: 2 monitored checkpoints
- hybrid/stop: 2 monitored checkpoints
- hybrid/sigterm: 2 monitored checkpoints
- v2/stop: 1 monitored checkpoints
- v2/sigterm: 1 monitored checkpoints

## Evidence limits

- Checkpoint evidence covers the original monitored progress checkpoint path set. It does not claim an inventory comparison of newly created files, immutable metadata blobs, unrelated service files, or an entire directory.
- If event validation fails or a checkpoint cannot be rehashed, the artifact may retain only its before map; that is incomplete evidence, not a successful unchanged result. These six successful samples all have complete maps.
- New archival support strengthens these new probes; it does not retroactively supply before hashes for historical probes that did not archive them.
- The six final probes validate tool behavior against the retained production pipeline. They are not a confirmation of the rejected small-piece threshold candidate. The fixed selection result rejects that candidate, including the 16 KiB hybrid/single wall ratio 1.0416005746768704 exceeding the predeclared 1.03 limit.

No repository files were changed and no Cargo, Python test suite, benchmark, or new service probe was run by this reviewer. Only the source diff, existing validation artifacts, and checkpoint bytes were read; this report is the sole new artifact.
