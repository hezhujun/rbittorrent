# Independent narrow-reader test and boundary review

Scope: the new candidate following the rejected wide merged-reader experiment. The first candidate's 400 samples, six cancellations and +5.514968% 256 KiB v1/single/corrupt failure remain archived. They are not pooled with or replaced by the new 592-sample plan. This reviewer has not run Cargo or the new measurements.

## Tests frozen for root validation

The six existing independent merged-read tests retain their real-file, original I/O error/counter, worker cancellation and timing checks. The two explicit synthetic/actual small-read timers now set `blocking_read=true`. The existing hash-timing tests accept schema 4 and require zero new read fields for serial/async modes; the generic cancellation fixture that supplies synthetic read clock intervals explicitly marks blocking mode.

One new regression runs the actual v1 revalidation and v2 verification entrypoints for declared 16, 32, 256, 2048 and 4096 KiB pieces. Every file is exactly one full piece plus three bytes. Both the full piece and that tiny final piece must follow the declared size: 16 KiB records one merged blocking worker per piece; 32/256/2048 KiB record no merged worker and emit async_piece with all six read lifecycle fields zero; 4096 KiB is serial with zero hash/read worker jobs. All cases verify both real payload pieces. This proves the routing decision cannot silently use the final piece's actual three-byte length.

Worker callbacks only mark entry/exit under one Tokio task and blocking thread. Combined with the reviewed single spawn and synchronous read body, they support one merged task per selected piece; they are not per-syscall instrumentation. The existing pipeline suite still supplies real wire hybrid/padding, 2 MiB two-buffer/4 MiB peaks, manager/checkpoint/reservation cancellation, symlink/oversize and fatal-error boundaries. The new boundary case uses real production scan entrypoints but does not itself exercise durable manager commit.

## Static production review

The new `uses_blocking_read` predicate uses declared length in 1..=16 KiB. Both v1/v2 scan mode labels and both private read-routing entrypoints use that same predicate. The original pipeline admission cap and abnormal-v1 serial fallback are unchanged. Therefore large-declaration short final pieces still follow their original async path.

Above 16 KiB, the private read entrypoints retain the baseline async bodies after an early small-piece return. Normal public reads and serial fallback remain outside the new merged reader. Small reads retain the earlier reviewed per-piece owned paths/chunks plan, one read-only blocking task, original multi-prefix/error counts and allocation/drop order, no descriptor/path-identity cache, and cooperative drain through the scan join.

Schema 4 derives serial from `pipeline=false`, blocking_piece only from pipeline plus blocking_read, otherwise async_piece. Async/serial new read diagnostics are zero; worker-only read interval semantics apply only to blocking_piece. Existing hash lifecycle diagnostics remain independent. Off-mode absence of new clock sampling is a static lazy-branch proof; tests observe disabled timing/event output and do not instrument clock-call counts.

## Independent raw-audit preparation

`final-independent-audit.py` was copied/adapted to this evidence directory and syntax checked without executing. It independently checks the single frozen 592-sample/1776-stage plan, exactly 56 warmup samples, AB/BA ordering, explicit metadata/cancellation blocking_read_max_kib=16, original-info identities, source/binary/raw SHA, schema 4 mode-specific invariants, paired gates and six retained-payload cancellation verifications. Gates remain 16 KiB elapsed or CPU at least 10% better with neither over +5%, and 256 KiB both at most +5%. It imports none of run.py/cancel.py/tail.py. The script will execute only after root declares all measurement processes stopped.

Pending: root test logs, the separate fixed measurement plan, six cancellation probes and final raw evidence audit. No performance acceptance is claimed by this test/static review.

## First storage run and collector repair

Root's first narrow-candidate storage run passed 157 tests and failed one opt-in timer assertion: the INFO-only test collector produced `RecoveryTiming::enabled() == true`. The new real-file routing test passed. Original evidence remains `recovery-tests-initial-failure.log` with its command and timeline sidecars. The linker `__eh_frame >16MB` warning is separate from that Rust assertion.

Only the new test collector was repaired: it now installs `LevelFilter` as a global subscriber layer and retains a static `NoSubscriber` dispatch before constructing collectors. Local tracing-core 0.1.36 source shows callsite interest aggregated across registered dispatchers (callsite.rs:484-506), while tracing-subscriber's global LevelFilter both registers and dynamically rejects disabled levels (filter/level.rs:12-22). This avoids relying on the per-layer filter's registration/TLS aggregation for the timer's `enabled!` query and preserves the existing stable silent-dispatch pattern. The exact failing registration interleaving was not captured, so this review does not claim a uniquely proven historical race. All enabled(false/true), no-event off-mode, and enabled-event semantic assertions are unchanged; no production code was changed to accommodate the failure. This reviewer ran rustfmt only; root owns the rerun.

## Full-library failure and consistent subscriber filtering

Root subsequently observed 1718 library passes, one failure and four ignored tests: `recovery_hash_timing_disabled_has_no_lifecycle_or_event` failed the same strong disabled-state assertion in the older hash collector. The revised read collector passed. A persistent silent dispatch was already live, so the evidence specifically rules out treating that sentinel alone as a sufficient remedy. Exact callsite-registration interleaving remains unrecorded.

The owned hash collector now also uses `registry().with(LevelFilter).with(Collector)`, preserving every existing assertion. Root assigned the analogous inline timing collector to the implementation agent, yielding consistent whole-subscriber filtering across all three test helpers. The silent guard retained in the read helper is merely an existing test convention, not a claimed explanation or cure. This follow-up changes only test collection; root retains the failing full-library log and owns reruns.
