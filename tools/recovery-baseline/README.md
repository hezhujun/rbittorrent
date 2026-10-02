# Recovery baseline

Measure production recovery APIs using `examples/recovery_baseline.rs`. This is a **warm-cache recovery-only** experiment: every sample has a new fixture and its own prepare, run and verify processes. The runner does not drop machine caches, contact peers, start service HTTP, or measure complete service startup latency.

Use a release example binary built from the declared checkout. The runner records hashes itself; it does not accept invented SHA arguments. Source/binary hash association still requires an externally retained build command/log: hashing cannot prove how a binary was compiled. Baseline and current checkouts must contain identical example/fixture source bytes. Use separate target directories, or explicitly clean this package's release artifacts before switching source roots: Cargo can consider a target fresh even when another source tree overwrote the shared exported executable. Distinct source fingerprints with identical baseline/current binary hashes are rejected; an on smoke must also produce a valid recovery event before performance measurement.

## Smoke and fixed comparisons

One small case, one pair, no warmup (a smoke run, not a balanced performance result):

```sh
python3 tools/recovery-baseline/run.py \
  --binary /absolute/current-recovery-baseline \
  --source-root /absolute/current-checkout \
  --output /tmp/recovery-smoke-new \
  --comparison timing --kinds v1 --layouts single --conditions complete \
  --mib 1 --piece-kib 256 --warmup-pairs 0 --pairs 1
```

Current binary, timing off versus on:

```sh
python3 tools/recovery-baseline/run.py \
  --binary /absolute/current-recovery-baseline --source-root /absolute/current-checkout \
  --output /tmp/recovery-timing-new --comparison timing \
  --kinds v1 hybrid v2 --layouts single multi --conditions complete corrupt \
  --mib 64 --piece-kib 256 --warmup-pairs 1 --pairs 4
```

Previous binary off versus current binary off:

```sh
python3 tools/recovery-baseline/run.py \
  --binary /absolute/current-recovery-baseline --source-root /absolute/current-checkout \
  --baseline-binary /absolute/baseline-recovery-baseline --baseline-source-root /absolute/baseline-checkout \
  --output /tmp/recovery-before-after-new --comparison baseline \
  --kinds v1 hybrid v2 --layouts single multi --conditions complete corrupt \
  --mib 64 --piece-kib 256 --warmup-pairs 1 --pairs 4
```

Defaults are that 12-case matrix, 1 warmup pair and 4 formal pairs per case: **120 recovery runs per comparison**, 24 warmup and 96 formal. Both comparisons total 240 runs. `--conditions missing` can test recovery from absent payload files. Each pair alternates AB/BA by iteration, independently of rotating case order. Four formal pairs have two orders each. Odd `--pairs` is allowed for smoke but metadata explicitly marks it unbalanced. No automatic reruns, outlier removal, early performance stopping, or data-dependent order are performed.

`layout=single|multi` means one or two physical payload files. `v1_file_view` separately records the production read branch: v1/single=`file`, v1/multi=`directory`; hybrid is always `directory`, even with a single physical payload file; v2=`null`. Hybrid logical `bytes` may include BEP47 padding; `payload_bytes` always equals requested MiB. These cases do not represent all real torrent layouts.

## Measurement boundary and strict acceptance

1. `prepare` writes a fresh torrent/payload/checkpoint, then applies the declared complete/corrupt/missing condition. All original checkpoint claims are true. Preparation is outside measured recovery costs.
2. `run` performs production state load, payload revalidation and required persistence. `elapsed_ns` covers that interval; whole-process wall/CPU/RSS additionally include runtime startup, fixture/source parsing and small in-memory assertions. They are different metrics, not interchangeable timers.
3. `verify` independently hashes the payload and reloads checkpoint bits. Its process cost is excluded. A successful `run` without successful `verify` is a failed sample. Damaged fixtures are never reused for another run, because the recovery updates historical claims.

Every successful stage must emit exactly one valid schema-1 JSON object with the scheduled root/kind/layout/condition/size/view and consistent identity/source SHA/bitmaps. Duplicate JSON keys, NaN/infinite numbers, malformed bitmaps, unknown schema/scope, incorrect expected versus actual/checkpoint bits, timeout, nonzero exit, and cross-stage/cross-variant fixture drift are rejected. Failed samples and raw logs remain in the result directory and make `data_valid=false`; descriptive successful-subset statistics remain labeled with failure counts, not a clean experiment.

Timing on requires exactly one DEBUG JSON `rbittorrent::recovery_timing` event with the matching task identity/backend/operation and `outcome=ok`. Error/cancelled/dropped/missing/duplicate events are rejected. The exclusive ns phase fields must sum exactly to event elapsed; piece and I/O attempt/success counts must conserve inventory. Off requires no such event, and its diagnostics are **null**, not fabricated zeroes. A historical binary without timing support may be used off; it cannot supply an on diagnostic sample.

The event's `path/open/seek/allocate/read/hash/checkpoint/lock_wait/state/other` intervals partition one operation. Await intervals include scheduling/queueing/resumption; they are not syscall-only costs. Do not add event elapsed to its phases, outer recovery elapsed, or whole-process wall. Checkpoint counts are logical transactions, not physical atomic-write counts. `bytes_read` counts successful read_exact bytes; partial failed reads are not included. Invalid payload bits can be an expected successful recovery outcome for corrupt/missing fixtures.

Per-variant summaries report median/min/max of per-run times, CPU, peak RSS and available phase/counter observations. They are not per-piece percentile distributions. Paired ratios are **after/before**: values above 1 mean more time/CPU/RSS. In timing mode that measures enabled instrumentation against disabled on the same binary; in baseline mode both are off. No automatic significance or throughput-improvement claim is made.

## Resource accounting, isolation and artifacts

Darwin/Linux only. `os.wait4` collects run-child CPU and RSS: `ru_maxrss` is bytes on macOS and KiB on Linux, converted to bytes. A blocking wait helper avoids a fixed polling interval quantizing short runs. `--timeout` bounds each prepare/run/verify process separately. Timeout or runner SIGINT/SIGTERM kills only the process group created for that child and joins/reaps it; partial raw logs and interrupted-resource metadata remain. This is process interruption, not simulated power loss.

Inherited RUST_LOG/RUST_BACKTRACE and RBITTORRENT_* variables are removed from child environment. Each invocation uses an absolute fresh fixture root. No production service, state directory or ports are used. Fixture payloads are retained by default: the two default 64MiB comparisons need roughly 15GiB plus metadata and binaries. For archival, keep metadata/logs/commands/hashes; payload files may be omitted only with that limitation stated. The runner does not delete fixtures or create a payload-free archive for you.

Artifacts include `metadata.json` (complete schedule, platform, executable/runner/source fingerprints and declared timing mode), tracked source diffs, per-sample prepare/run/verify stdout/stderr/commands/resources, `result.json`, append-only `results.jsonl`/`pairs.jsonl`, and `summary.json`. Source fingerprints include untracked production/example files and are checked before and after every sample; runner and binaries must remain frozen. On global interruption/drift, `failure.json` and an incomplete summary record the failure. Test/output snapshots must not overwrite an existing result directory.

Run the lightweight tool tests without Cargo:

```sh
python3 -m unittest discover -s tools/recovery-baseline -p test_run.py
```

## Cancellation probe

`cancel.py` validates a real service process during an active partial scan. It is separate from the recovery-throughput pairs:

```sh
python3 tools/recovery-baseline/cancel.py \
  --binary /absolute/rbittorrent-service --fixture-binary /absolute/recovery-baseline \
  --output /tmp/recovery-cancel-new --mib 256 --delay-ms 50 --samples 1
```

The defaults cover v1/hybrid/v2 with Stop and SIGTERM (six fresh fixtures, 16KiB pieces). Only owned loopback services and temporary state are used. The probe first observes the task in startup recovery, waits the declared delay, and requires the final cancellation event to prove `0 < pieces_read < total`. An early completed scan or cancellation before any read is rejected, not silently retried. Each event must conserve all exclusive phase durations and partial piece/I/O counts, and report no checkpoint attempt. Original checkpoint hashes, durable pause/shutdown reason and a separate full-payload verification must all pass.

Stop latency is request-to-observed-terminal, including HTTP work, 5ms polling and scheduling (each request has a 1s timeout). SIGTERM latency ends when a blocking wait thread observes child exit and includes that thread's scheduling; it is not a kernel exit timestamp or a pure scan cancellation duration. The probe hashes both executables, keeps all raw service/fixture logs, and records failures. Each sample owns and reaps its process group. A failed or oversized sample is evidence to inspect; do not discard it and silently tune parameters. This is graceful cancellation, not a power-loss experiment.
