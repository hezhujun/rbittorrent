# Narrow recovery reader implementation review

Static result: **no_blocker_in_static_review**. Reviewer `/root/pipeline_impl`; base `cef6867`. Six structural checks pass; exact production SHA values are in `implementation-review.json`.

The candidate limits merged reads to declared piece length in 1..=16KiB using one shared helper. Both v1 signed conversion and v2 u64 routing use it for actual reader selection and the reported mode. The 2MiB pipeline admission and malformed-v1 serial fallback are untouched.

Both restored async function bodies compare byte-for-byte with `cef6867` after removing the new small-piece early-return guard. Removing those guards, two mode assignments and module registration makes the whole file_manager.rs byte-identical to baseline; public readers, serial paths, path validation, persistence and checkpoint logic are therefore unchanged. The blocking worker compares byte-for-byte with the wide candidate after removing only the new threshold helper. Pipeline executable code also remains byte-identical to baseline.

Mode contract:

- `blocking_piece` — 0 < L <= 16KiB, admitted pipeline geometry: Single read-only blocking job for all piece chunks; six read fields measure complete joined jobs and preparation/lifecycle.
- `async_piece` — 16KiB < L <= 2MiB, admitted pipeline geometry: cef6867 async read function bodies, one hash plus one prefetched read unchanged; six new read fields zero, work phases retain async wait/scheduling.
- `serial` — L > 2MiB or rejected v1 admission geometry: Original serial recovery path; new read fields and pipeline/work fields zero.

A short last piece never changes a torrent’s mode: for example a 256KiB declaration with a 3-byte tail remains async_piece. The restored async path performs no merged-plan construction or new read-clock aggregation. Six read fields stay zero there while existing work phases continue to include async waits.

Small-piece behavior preserves previously reviewed chunk/padding geometry, success-prefix counters, fatal-error order and one payload allocation per read. File handles close before worker seal; observation is frozen immediately after the worker await. Cooperative cancellation drains started jobs; only the scan owner may publish state.

Limits:

- Static review only. Root must compile, run behavior regressions and enforce the new frozen performance plan; no claim that the narrow candidate passes those gates yet.
- The wide candidate failed its predeclared 256KiB v1 single corrupt <=5% gate at +5.51% and remains rejected; its evidence is not replaced.
- The 4MiB ceiling bounds two admitted scanner payload Vecs, not per-piece path/chunk metadata, Tokio allocations or total RSS.
- Arbitrary external future drop cannot synchronously join blocking read/hash work. Remaining jobs are owned and read-only and cannot publish state or checkpoints. Cooperative cancellation still drains issued work.
- Threshold is a compile-time implementation choice, not an environment/runtime tuning switch. No cross-piece descriptor or identity caching is introduced.
- Schema4 async_piece work phases include prior async scheduling; blocking_piece work phases execute in the worker. Cross-mode stage time cannot be interpreted directly as syscall/CPU improvement.
- Direct private readers rely on production scan admission. Public/serial semantics remain unchanged for malformed geometry.

Owned-file rustfmt and diff checks passed. No Cargo, tests or measurements were run by this reviewer. Independent new size/mode regression tests belong to the tests agent; root owns final acceptance.

## Diagnostic test isolation follow-up

Root changed only the inline test capture helper in recovery_timing.rs from per-layer filtering to a global LevelFilter, matching the read/hash diagnostic fixtures. Reversing that helper alone recovers the original frozen whole-file SHA; all other three production files remain byte-identical. The production implementation is unchanged. Updated four-file SHA values are in the JSON. SILENT was already present and is not claimed as the fix or established root cause; strong off/on assertions remain.
