# Final implementation review

Reviewed at 2026-10-02T13:06:00.499930+00:00 by the implementation sub-agent. This is a read-only source review; no Cargo, benchmark, repository edit, or commit was performed during this review.

Result: no blocking finding in the reviewed recovery pipeline, timing, and ordinary-reader compatibility paths.

## Source binding

Recomputed SHA-256 for all 150 entries in `candidate-source-sha256.json`: all match the final checkout. The complete current `src/` file set also equals the manifest's `src/` set; there are no unrecorded or stale source entries.

- `src/file_manager.rs`: `3ab2e561d6dfcaa0582b6c4e99319a391889f3d2a4f89ddccb6fff93c50e0e7e`
- `src/file_manager/recovery_pipeline.rs`: `38b6a7a13c5807ef9c2f2d1f28e6836ebb63ade8d02824b7355d45dc8a0a941d`
- `src/file_manager/recovery_timing.rs`: `5a010565443568c1c75aebe98f5bbe1346478bd5d202196407e76d223d2c8baa`

## Ownership, cancellation, and error order

- The scan owns one blocking hash handle and at most one following async read. `tokio::join!` awaits both issued jobs before a current hash result/error, cooperative cancellation, or prefetched read error can return. A third piece is not issued before this pair finishes.
- Current fatal read errors return before another worker is started. The current hash/join error has priority over the next read error. Cooperative cancellation is checked before consuming the prefetched result, matching the existing boundary after classifying the current piece; a prefetched error may therefore be superseded by cancellation.
- Missing/short reads classify a piece as invalid. V1 scans all originally verified claims, including deselected claims; v2 scans every piece with the original BEP 52 verifier. Results retain input index order in a `Vec<bool>`.
- Recovery state publication/checkpoint remains outside successful scan completion. V1 works on its existing detached restoration clone, and v2 applies the returned vector only after scan success. The hash closure owns bytes and immutable hash metadata, with no payload/checkpoint write capability or file handle.
- An arbitrary external drop of the public future cannot synchronously join Tokio blocking work. The outstanding hash is read-only and cannot publish recovery state. The cooperative Stop/SIGTERM drain guarantee must not be described as a guarantee for arbitrary dropped futures or a fixed latency bound.

## Memory admission and ordinary reads

- V1 admission requires a positive declared piece length at most 2 MiB and checked total/last-piece geometry. Existing multi-file cached chunk lengths are checked with non-overflowing sums bounded by the declared piece length. An absent cache is not eagerly constructed; the existing builder splits chunks at piece boundaries. Unusual geometry returns to the existing serial path instead of introducing a new rejection.
- V2 piece locations bound each returned length by the declared piece length. Larger pieces use serial recovery. Within an admitted scan there are at most two scanner-owned payload vectors totaling at most 4 MiB; recovery multi-file reads transfer their allocation instead of creating a temporary third payload vector.
- The 4 MiB statement is specifically a bound on scanner application payload vectors. It excludes Tokio's internal file buffers, metadata/chunk maps, result bitmap, Merkle hashing temporaries, allocator overhead, runtime memory, and total RSS. Serial fallback is outside the two-vector 4 MiB admission guarantee.
- The ordinary public read entry keeps its return type, index/path checks, file/chunk/padding read behavior, and multi-file final copy. Test hooks compile out of production and ordinary reads use disabled recovery timing. No ordinary write/upload path is migrated into the recovery worker.

## Diagnostics

Timing on/off selects the same scan algorithm. Child read clocks seal before their future returns; merge takes the frozen durations and counters exactly once. Main schema-2 phases include exclusive `pipeline_ns`; independent `work_*` clocks overlap and must not be added to main wall-clock phases. The numeric `pipeline` value remains 0/1. A cancelled scan can report a completed prefetched read that was never classified, as intended.

## Validation provenance

The root agent reported default/feature strict Clippy, storage 146, full Rust 1922 passed/10 ignored, example 5, Python 38, the fixed 396-run acceptance matrix, 84 smoke runs, and 6 real cancellation runs passing. Those counts are not independently rerun by this implementation review; source binding and the code paths described above were independently checked here.
