# Frozen baseline and plan audit

Result: **PASS**. Audit UTC: 2026-10-02T17:07:10.030129+00:00. No Cargo, measurements, repository writes, or old-evidence rewrites were performed.

- Current baseline: `22262b2bde12d705e286c9cd0fbd755672b4362e`; all 150 frozen files match both Git blobs and the source manifest. The tar contains exactly those files and hashes. The manifest exactly covers tracked `src/`, Cargo files, and the recovery example/fixture.
- Historical serial baseline: `b404bb941e1f8070f63b07abe9b5e75afe2fc3c3`; all 194 frozen files match Git blobs and the copied manifest. All four copied provenance files match the original October 2 evidence byte for byte.
- Current baseline executable: `1f0daf877dc5db8765590c6769c9589c5258d7ff7fa504d9f8da7abc0be5bffb`. It matches the binding and recorded build interval; the log records compiling rbittorrent and successful release completion. It also equals the previously archived pipeline candidate binary.
- Historical executable: `c87dad8af2799a8dc76bacd6f6924604df2df85e278f1292163af5ca7a8fb22f`. It matches the original executable, binding and final-example build metadata. The metadata's earlier measurement binary `9a9a4155727577d7301c5c0e5583730d7f3d4d822ef3e4c6a7851f4fab7f76a3` is a different artifact and is not selected.
- `Cargo.toml`, `Cargo.lock`, `examples/recovery_baseline.rs`, and its fixture module are byte-identical in the historical source, current baseline source, and active checkout.

The plan hash `bdd07cece10b44b9bf92491a77a991e716adb6e9e2f1ba2b78ec33a93f08670d` matches `plan.sha256`. Every experiment and aggregate count independently recomputes: 248 formal comparison runs + 36 warmups = 284 comparisons; 72 smoke runs; 356 total measurement processes. Six real cancellation probes are separate. Fixed order contains each experiment exactly once.

Comparison routing in `matrix.py` and `run.py` matches the plan:

- `historical-retest`: serial b404bb9 off → pre-instrumentation pipeline 22262b2 off.
- `baseline-256` and `baseline-16`: 22262b2 off → schema3 candidate off.
- `timing-256`, `timing-16`, and smoke: one candidate executable, off → on.

The runner alternates AB/BA, rotates cases, makes a fresh prepare/run/independent-verify sequence per sample, records per-sample source/binary fingerprints, and checks paired fixture identity. The plan keeps slow tails and predeclares per-case median elapsed/whole-process CPU ratio ≤1.05 for default-off, while reporting on-overhead separately. These are acceptance rules, not results; no outcome is claimed here.

Limits: the final schema3 candidate binary has not yet been bound in this audit. Hashes and build records establish consistent recorded provenance, not a reproducible/hermetic toolchain build. Historical retesting cannot attribute the former +79.22% observation; scope remains local macOS warm-after-prepare. Per-file hashes and all machine checks are in `baseline-audit.json`.

Historical source archive: `historical-source.tar.xz`, SHA-256 `c15383473e783ed9e30c83d9c23a87d08bece1e28de5cad89a8ebcd09eaa7ed0`. All 194 members match the historical manifest; no `.git` or additional files are included. The older source/evidence was only read.
