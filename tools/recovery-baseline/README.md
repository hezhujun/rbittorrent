# Recovery baseline

Measure production recovery APIs using `examples/recovery_baseline.rs`. This is a **recovery-only** experiment, defaulting to warm after fresh prepare: every sample has a new fixture and its own prepare, run and verify processes. An explicit Linux cold mode validates client OS payload page-cache eviction before run. The runner does not write global `drop_caches`, contact peers, start service HTTP, or measure complete service startup latency.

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

Every successful stage must emit exactly one valid fixture schema-1 JSON object with the scheduled root/kind/layout/condition/size/view and consistent identity/source SHA/bitmaps. Duplicate JSON keys, NaN/infinite numbers, malformed bitmaps, unknown schema/scope, incorrect expected versus actual/checkpoint bits, timeout, nonzero exit, and cross-stage/cross-variant fixture drift are rejected. Failed samples and raw logs remain in the result directory and make `data_valid=false`; descriptive successful-subset statistics remain labeled with failure counts, not a clean experiment.

Timing on requires exactly one DEBUG JSON `rbittorrent::recovery_timing` event with the matching task identity/backend/operation and `outcome=ok`. Error/cancelled/dropped/missing/duplicate events are rejected. The exclusive ns phase fields must sum exactly to event elapsed; piece and I/O attempt/success counts must conserve inventory. Off requires no such event, and its diagnostics are **null**, not fabricated zeroes. A historical binary without timing support may be used off; it cannot supply an on diagnostic sample.

Historical event schema 1 has `path/open/seek/allocate/read/hash/checkpoint/lock_wait/state/other` as exclusive wall intervals. Event schema 2 adds required integer `pipeline=0|1` and the exclusive `pipeline_ns` interval. Those eleven main intervals partition the operation. For the valid fixture geometries generated here, at piece sizes from the declared `--pipeline-min-kib` through 2048KiB successful/active scans require `pipeline=1`; pieces outside that interval use the serial fallback with `pipeline=0`, zero `pipeline_ns` and zero worker fields. The new on/off modes use the same algorithm.

`--pipeline-min-kib N` declares the lower bound expected in the application binary. Both tools default to 1KiB for compatibility with earlier schema-2 commands; accepted values are powers of two in 1..2048. For a binary whose bound is 512KiB, pass `--pipeline-min-kib 512` to both runners. This flag only validates observed diagnostics: it does not configure or change the application algorithm. `metadata.json` (and cancellation summary/results) records the declaration. An incorrect bound is rejected when an on/cancellation event disagrees; baseline off measurements still have null diagnostics and do not prove the declaration. Timing on/off always execute the same binary algorithm. Historical schema-1 events retain their original rules.

Schema 2 also requires `work_path_ns/work_open_ns/work_seek_ns/work_allocate_ns/work_read_ns/work_state_ns/work_other_ns/work_hash_ns`. Read work and hash work can overlap each other and are nested inside the main pipeline interval. **Never add worker time to main phases or elapsed time**, and do not use summed worker intervals as a wall-time percentage. Schema 1 lacks these fields; summary reports null, never invented zeroes. Mixed schema/algorithm samples are not pooled within a variant. Await intervals include scheduling/queueing/resumption; they are not syscall-only costs. Do not add event elapsed to its phases, outer recovery elapsed, or whole-process wall. Checkpoint counts are logical transactions, not physical atomic-write counts. `bytes_read` counts successful read_exact bytes; partial failed reads are not included. Invalid payload bits can be an expected successful recovery outcome for corrupt/missing fixtures.

Per-variant summaries report median/min/max of per-run times, CPU, peak RSS and available phase/counter observations. They are not per-piece percentile distributions. Paired ratios are **after/before**: values above 1 mean more time/CPU/RSS. In timing mode that measures enabled instrumentation against disabled on the same binary; in baseline mode both are off. No automatic significance or throughput-improvement claim is made.

## Linux client page-cache preparation

`run.py --cache-mode warm|cold` defaults to `warm`, preserving earlier commands: prepare writes a fresh payload, and run follows without an eviction or residency check. Warm means **after fresh prepare**, not a guarantee that every page remains resident. Use separate output directories and fixed plans for warm and cold matrices; never pool their paired statistics. `cancel.py` has no cold mode.

Cold mode requires 64-bit Linux, `posix_fadvise(DONTNEED)`, and libc `mincore`; Python 3.8 or later and the standard library suffice. Add `--cache-mode cold` to a normal run command, using an output directory on the storage being evaluated. Do not substitute `/tmp` without checking its filesystem: tmpfs is memory-backed, and successful local-disk observations do not establish NFS behavior.

Only after that sample's fresh prepare process succeeds, the runner validates the fixture manifest and exact generated payload paths, lengths and declared SHA list. It opens only owned regular files with one link, traverses directory descriptors without following symlinks, and retains their device/inode/size/timestamps. It never accepts arbitrary eviction paths. Expected missing payload stays missing and receives no I/O. All existing descriptors are validated before any flush. For each, a `PROT_NONE` mapping and `mincore` capture residency without reading payload; then `fsync(fd)` is followed by `posix_fadvise(fd, 0, page_aligned_length, DONTNEED)`. The range rounds up to cover the final partial page of the same file. After all evictions, every existing payload is observed again. **Every final resident-page count must equal zero**; a successful advice call alone is insufficient. Unsupported syscalls, NFS refusal, remaining pages, changed identity or any preparation error fail the sample before run, without retrying it under a weaker definition. No global sync or `drop_caches` operation is used.

The `mincore` result is a snapshot of the **client OS file page cache**. It does not flush NFS server, filesystem metadata, storage-controller or device caches, or guarantee that another actor cannot refault a page before run. NFS results must identify the client and mount separately. The Linux documentation describes [advice and partial-page behavior](https://man7.org/linux/man-pages/man2/posix_fadvise.2.html) and [snapshot residency semantics](https://man7.org/linux/man-pages/man2/mincore.2.html).

Preparation and its evidence write happen between prepare and run, outside the measured run-child CPU/RSS/process and recovery intervals; independent verify also remains outside those intervals. `--timeout` bounds each child process, not the parent's synchronous cold-preparation syscalls. No payload hash is read between eviction and run. The declaration is bound to the manifest; successful independent verify confirms payload afterward.

`metadata.json` declares `cache_mode` and `cache_condition` (`warm_after_fresh_prepare` or `cold_client_page_cache_after_fadvise`). Each cold sample keeps `cache-preparation.json`: schema/status/method, canonical fixture root, source and manifest SHA256, page size, start/completion monotonic timestamps, and the complete payload inventory. Each present payload records device/inode/length/link count/UID/timestamps, before/after total and resident page counts with observation times, fsync/advice completion times and the aligned advice length. Missing entries have null observations and no operations. Failure retains a `status=failed` receipt with the partial observations and error. The result records its SHA256 and `cache_run_requested_monotonic_ns`, sampled after writing the completed receipt immediately before calling the run-child helper; this is a request boundary, **not** an exec/kernel-start timestamp. Warm samples use null SHA/request fields and do not create a receipt. Discard manifests retain the receipt SHA alongside existing evidence.

`tail.py` rechecks mode, complete receipt, exact manifest/source/payload binding, page coverage, strict zero final residency, operation ordering, run-request boundary and retained identity (when payload still exists). It validates the receipt SHA in both result and discard records. It does not rerun `mincore` and pretend to reconstruct historical residency; retained payload hashing occurs only after all measurement. Historical metadata without `cache_mode` remains readable as warm after fresh prepare. Incomplete, mixed-mode or inconsistent cold records are rejected. Payload copies that change recorded inode/timestamps cannot establish the original retained-file identity; discarded samples instead rely on the original receipt and independent verification/retention evidence.


## Resource accounting, isolation and artifacts

Darwin/Linux only. `os.wait4` collects run-child CPU and RSS: `ru_maxrss` is bytes on macOS and KiB on Linux, converted to bytes. A blocking wait helper avoids a fixed polling interval quantizing short runs. `--timeout` bounds each prepare/run/verify process separately. Timeout or runner SIGINT/SIGTERM kills only the process group created for that child and joins/reaps it; partial raw logs and interrupted-resource metadata remain. This is process interruption, not simulated power loss.

Inherited RUST_LOG/RUST_BACKTRACE and RBITTORRENT_* variables are removed from child environment. Each invocation uses an absolute fresh fixture root. No production service, state directory or ports are used. Fixture payloads are retained by default: the two default 64MiB comparisons need roughly 15GiB plus metadata and binaries. For constrained disk space, explicitly pass `--discard-verified-payload`. Only after both members of a pair pass run, independent verify, source checks and paired geometry checks does the tool remove their generated payload files. A measurement, verification, provenance or pair-geometry failure retains both fixtures. A failure while planning either member's cleanup also retains both. Unlinking is not an atomic transaction: if cleanup fails after an unlink, already deleted files cannot be restored; the deletion manifest records progress and failure, and the run's summary has `completed=false` and `data_valid=false`. Cleanup is outside run resource measurements and applies to warmup pairs too. For archival, keep metadata/logs/commands/hashes; payload files may be omitted only with that limitation stated. With the discard flag, the runner unlinks only canonical regular files on its fixed generated-payload path whitelist. It does not remove directories or metadata, and never touches prior output directories. Each sample retains `payload-retention.json`: exact paths, lengths, declared SHA256 confirmed by the successful independent verifier, actual deletion list/status, and SHA256 of retained metadata/checkpoint/command/stdout/stderr evidence. Payload is not hashed again merely for deletion. Missing payload stays missing. Without the explicit flag no files are deleted. Disk errors fail the run rather than pretending verification/cleanup completed.

Artifacts include `metadata.json` (complete schedule, platform, executable/runner/source fingerprints and declared timing mode), tracked source diffs, per-sample prepare/run/verify stdout/stderr/commands/resources, `result.json`, append-only `results.jsonl`/`pairs.jsonl`, and `summary.json`. Source fingerprints include untracked production/example files and are checked before and after every sample; runner and binaries must remain frozen. On global interruption/drift, `failure.json` and an incomplete summary record the failure. Test/output snapshots must not overwrite an existing result directory.

Run the lightweight tool tests without Cargo:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools/recovery-baseline -p 'test_*.py'
```

## Cancellation probe

`cancel.py` validates a real service process during an active partial scan. It is separate from the recovery-throughput pairs:

```sh
python3 tools/recovery-baseline/cancel.py \
  --binary /absolute/rbittorrent-service --fixture-binary /absolute/recovery-baseline \
  --output /tmp/recovery-cancel-new --mib 256 --delay-ms 50 --samples 1
```

The defaults cover v1/hybrid/v2 with Stop and SIGTERM (six fresh fixtures, 16KiB pieces). Only owned loopback services and temporary state are used. The probe first observes the task in startup recovery, waits the declared delay, and requires the final cancellation event to prove `0 < pieces_read < total`. An early completed scan or cancellation before any read is rejected, not silently retried. Each event must conserve all exclusive phase durations and partial piece/I/O counts, and report no checkpoint attempt. Original checkpoint hashes, durable pause/shutdown reason and a separate full-payload verification must all pass.

Stop latency is request-to-observed-terminal, including HTTP work, 5ms polling and scheduling (each request has a 1s timeout). SIGTERM latency ends when a blocking wait thread observes child exit and includes that thread's scheduling; it is not a kernel exit timestamp or a pure scan cancellation duration. The probe hashes both executables, keeps all raw service/fixture logs, and records failures. Each sample owns and reaps its process group. A failed or oversized sample is evidence to inspect; do not discard it and silently tune parameters. Each sample writes `checkpoint-sha256.json` before starting the service, with the original monitored checkpoint paths relative to `fixture/download` and their actual SHA256 values. After service exit it records SHA256 for those same paths and the equality result, before validating equality. If the probe fails earlier, the before map remains with null after/comparison. Existing `checkpoint_unchanged` remains in successful result JSON. This evidence write happens outside the cancellation latency interval. This is graceful cancellation, not a power-loss experiment.

### Pipeline cancellation contract

`cancel.py --piece-kib N` selects the real fixture piece size; default 16KiB preserves previous commands, and 256KiB exercises the normal pipeline matrix. Only powers of two in 16..16384 are accepted. Each result records `piece_kib`.

The service trace parser accepts historical schemas 1/2/3 and schema 4. For a complete-payload schema-2/3/4 pipeline cancellation, let C=considered, R=read, K=verified+invalid: require `0 < R < total`, `K <= R <= C <= total`, `R-K <= 1`, and `C-R <= 1`. The one unclassified read is bounded prefetch, not a verified/persisted piece. Serial schema-1 and schema-2 fallback keep the stronger `K=R` rule. No checkpoint attempt or successful ACK is allowed in these deliberately mid-scan cancellation samples; disk checkpoint SHA and independent payload verification remain mandatory.

Trace counters are not a memory proof. At-most-two full-piece buffer ownership and zero retained buffers/workers after Stop/error must be verified with deterministic Rust buffer-lifetime tests. RSS includes runtime, metadata and hash implementation allocations; it cannot prove the two-buffer invariant. on/off diagnostics do not switch to different algorithms.


## Hash lifecycle diagnostics (schema 3)

Schema 3 preserves the schema-2 exclusive main phases and overlapping read/hash work, adding seven required u64 aggregates: `hash_jobs`, `hash_queue_ns`, `hash_queue_max_ns`, `hash_observe_ns`, `hash_observe_max_ns`, `hash_run_max_ns`, and `hash_lifecycle_ns`. Historical schemas 1/2 remain accepted with their original rules and must not carry these new fields; unavailable summary fields are null.

For each fully observed hash worker: t0 is before submission, t1 is worker verification start, t2 is verification completion, and t3 is captured immediately when that worker's `handle.await` returns, before the combined read/hash join finishes. Queue is t1−t0, run is t2−t1 (the existing `work_hash_ns`), observe is t3−t2, and lifecycle is t3−t0. Queue includes submission overhead; observe includes worker cleanup/payload drop and waiting for the async task to poll. Run is a worker wall-clock interval, not CPU time. None of these fields alone proves an OS scheduling or storage root cause.

The parser requires `hash_lifecycle_ns = hash_queue_ns + work_hash_ns + hash_observe_ns <= pipeline_ns`. Maxima must agree with their aggregates/job counts; zero jobs imply zero hash durations. Non-hash read-work intervals sum to at most `pipeline_ns`. Read work and hash lifecycle overlap each other: their sum can exceed the pipeline interval and is never added to main wall time. Maxima may belong to different pieces and cannot be added as a single job's lifecycle.

`hash_jobs` counts successful joins with all four observations, including a verifier returning an error; a JoinError has no complete observation and is excluded while the overall operation reports error. Performance samples still require outcome `ok`, not an error subset. Successful pipeline scans require jobs = pieces read; missing/incomplete pieces do not spawn jobs. A pipeline cancellation allows jobs ≤ pieces read ≤ jobs + 1, accounting for the one possible unsubmitted prefetch. Serial fallback requires all seven new fields and all pipeline/work fields to be zero. Full partial-scan/checkpoint/payload checks remain required.

## Same-run tail analysis

After a matrix finishes and its binaries and declared source roots remain available and frozen:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 tools/recovery-baseline/tail.py \
  --input /absolute/recovery-timing-matrix \
  --output /tmp/recovery-tail-report-new
```

The new output directory contains `report.json` and `report.md`; an existing output is rejected. This analysis does not start a process, mutate fixtures, delete payload, or rerun a sample. It reparses each scheduled prepare/run/verify result, command, resource record and raw timing event; checks identities, paired geometry, AB/BA order, missing/duplicate samples, cached results and append-only records; and verifies source, binary, metainfo and retained-evidence SHA256. Retained payload is rehashed; explicitly discarded payload must remain missing with a complete matching retention manifest. Analysis belongs after all performance measurement so retained-payload hashing does not contend with a measured run. Original absolute fixture/source/binary paths must remain available. SHA association does not replace the archived build log.

Slow labels are fixed: a formal on sample's outer recovery time must be **at least 1.5 times its same-condition formal on median and at least 10ms above that median**. Regardless of labels, Markdown includes the three slowest on samples per condition and the worst paired elapsed ratio. JSON keeps every formal/warmup sample, every pair, raw event, source provenance and SHA256 of consumed evidence plus analyzer/parser. Paired elapsed/CPU/RSS statistics are recomputed, not copied from a summary.

Each selected on sample displays its own exclusive main phases, overlapping read work and overlapping hash lifecycle in separate groups. Schema-1/2 histories have no schema-3 breakdown; baseline/off rows remain null. Off results and historical baseline comparisons can identify a slow pair but cannot attribute that pair using diagnostics from another run. Twenty paired samples are a bounded observation, not a tail-latency distribution guarantee. Preserve all slow tails and report the controlled scope even when no sample meets the label.


The analyzer checks the matrix's internal recorded schedule. An independent audit must also compare case dimensions and sample counts with the separately frozen experiment plan; internally consistent removal of a whole case or final iteration cannot be detected from the remaining matrix alone. Retention validation requires the currently retained non-payload fixture file inventory to match the manifest's fixture SHA entries exactly, including checkpoint files. If both a file and its original SHA entry were removed, the raw independent verify logs and separately frozen evidence manifest remain necessary to establish historical completeness.


## Blocking piece reads (schema 4)

Schema 4 explicitly distinguishes the pipeline's per-piece blocking reader from historical async reads. It requires `read_mode="blocking_piece"` for admitted pipeline pieces at or below the declared blocking-read upper bound, `read_mode="async_piece"` for larger pipeline pieces, and `read_mode="serial"` for fallback, plus six u64 aggregates: `read_jobs`, `read_prepare_ns`, `read_queue_ns`, `read_run_ns`, `read_observe_ns`, and `read_lifecycle_ns`. Schemas 1/2/3 remain readable with their original contracts, must not carry these new fields, and report null for unavailable read lifecycle fields. Within a variant, different schema, pipeline flag or read mode cannot be pooled. No CLI flag selects the application read algorithm; the event and frozen binary/source establish the observed mode.

The owner builds only the current piece's owned paths/chunks before submission. `read_prepare_ns` covers that planning interval up to t0, immediately before `spawn_blocking`; t1 is worker entry, t2 is completion of the worker's read result, and t3 is sampled immediately when the read handle await returns, before the outer combined read/hash join completes. Queue=t1−t0, run=t2−t1, observe=t3−t2, and lifecycle=t3−t0. These are observed wall intervals: queue includes submission overhead, run includes blocking worker preparation/I/O, and observe can include worker return/cleanup and async polling. They do not isolate syscall time, CPU usage or a specific scheduler cause.

`work_path/open/seek/allocate/read/state/other_ns` in this mode partition the measured **worker-internal** work. Their sum may be smaller than `read_run_ns` because their timing starts after t1 and seals before t2. Schema-4 `async_piece` and historical schema-2/3 fields with the same names contain **async await** intervals, including scheduling between I/O operations. Do not interpret their numerical difference as a direct syscall improvement. Tail reports label `read_work_scope` as `blocking_worker_wall` or `async_await_wall` and display the new read lifecycle separately; serial fallback has no worker scope.

Strict acceptance requires:

- `read_jobs = pieces_considered` for successful or cooperatively cancelled **blocking-piece** pipeline scans, and `pieces_read <= read_jobs`. Jobs count fully observed joined read attempts, including missing/short payload reads and plans returning errors. A JoinError has no complete clock record and the overall error remains ineligible for a performance sample.
- `read_lifecycle_ns = read_queue_ns + read_run_ns + read_observe_ns`.
- `read_prepare_ns + read_lifecycle_ns <= pipeline_ns`, because only one read is active and preparation precedes its submission.
- The sum of non-hash worker phases is at most `read_run_ns`. Hash lifecycle can overlap both read preparation and read lifecycle and is never added to main wall time.
- `async_piece` reports all six blocking-read fields as zero; its existing await work and hash lifecycle can remain nonzero. Serial fallback also reports the six fields as zero, alongside existing zero pipeline/work/hash lifecycle fields. Zero blocking-read jobs cannot claim blocking-read durations.

Existing piece validity, hash job, at-most-one unclassified prefetch, cancelled-checkpoint, payload retention and independent verification checks still apply. These aggregates have fixed storage; they are not per-piece traces and cannot prove the two-buffer ownership invariant or diagnose an individual OS wait by themselves. Ordinary read APIs and serial fallback keep their existing timing/algorithm contract.


### Declared blocking-read bound

`run.py` and `cancel.py` accept `--blocking-read-max-kib N`, default **16**, with powers of two in 1..2048. It is an acceptance declaration and does not configure the application. Within the existing admitted pipeline interval (`--pipeline-min-kib` through 2048KiB), schema 4 must report `blocking_piece` at or below N and `async_piece` above N. Outside the pipeline interval it must report `serial`. With the default declarations, 16KiB is blocking, 32..2048KiB is async, and larger pieces are serial. Mode follows the metainfo's declared piece length; a short final piece of a 256KiB torrent remains async.

The declaration is stored in runner `metadata.json` and cancellation summary/results. On/off measurements retain the same binary algorithm; off diagnostics remain null and do not establish which mode executed. Wrong on/cancellation declarations are rejected. To validate a historical broad schema-4 binary explicitly, declare `--blocking-read-max-kib 2048`.

For archived matrices, `tail.py` takes the bound from metadata. A missing `blocking_read_max_kib` means **2048**, preserving the original broad schema-4 runner contract; it must not silently use the new CLI default of 16. Historical schemas 1/2/3 still follow their original rules without fabricated new fields. The report chooses read-work scope from `read_mode`, not solely from schema version, and continues rejecting mixed schema/pipeline/read-mode samples in one group. This compatibility rule does not rewrite old metadata or replace archived evidence.

## Isolated Linux service restart probe

`service.py` checks recovery through the real loopback HTTP service in a newly created network namespace. It requires a parent-opened namespace descriptor; do not invent a descriptor number or skip isolation when `/proc/1/ns/net` is unreadable. Run the archived experiment wrapper `netns_exec.py` beside its matching `run_host.py`:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 /absolute/experiment/netns_exec.py \
  --record-dir /absolute/new-service-command \
  --tool /absolute/tools/service.py -- \
  --binary /absolute/rbittorrent-service \
  --fixture-binary /absolute/recovery-baseline \
  --output /absolute/new-service-results \
  --mib 64 --piece-kib 16 \
  --kinds v1 hybrid v2 --layouts single \
  --conditions complete corrupt missing
```

The wrapper needs Linux `unshare`, `ip`, and permission to create a user/network namespace. It opens `/proc/self/ns/net` before `unshare --user --map-root-user --net`, passes that exact FD through the command, and brings up only `lo`. The tool requires a typed network-namespace FD with a matching inode, a current namespace different from its parent, only the loopback interface, and no external IPv4 route. PID 1's namespace is checked when readable; denial does not waive the inherited-FD checks. The inherited FD is closed before any fixture or service child. If any required capability or proof is unavailable, the probe fails. Do not run it in the host namespace as a fallback.

Every case creates its own private torrent fixture and download/state directory; the only declared tracker is the closed `127.0.0.1:9` endpoint, HTTP seeds/additional trackers/nodes are rejected, and DHT/API addresses remain loopback inside the namespace. This tests recovery without downloading network payload. It does not operate on the deployed service or its inventory.

For each fixture, generation 1 launches a fresh service process, requires startup recovery to finish, checks anonymous HTTP denial and a fresh authenticated session, and compares list/detail progress with expected verified bytes and pieces. It also requires zero connected peers and zero network payload traffic. The process receives SIGTERM and must exit cleanly; forced kill is a failure. A separate fixture verifier then checks payload and the exact checkpoint bitmap. Generation 2 starts another new process on the same resulting fixture/state, repeats the HTTP and shutdown checks, and independently verifies that the bitmap remains correct. For v1/hybrid the second scan rechecks surviving claims; pure v2 scans its full piece inventory again. “Cold service process” here means a fresh process, **not cold OS or device caches**.

A 20 ms sampler records process FD counts during startup, recovery and HTTP checks. Sampling is stopped and joined **before** SIGTERM; the recorded peak excludes shutdown and may miss transients between observations. After the service is reaped, a separate check requires its `/proc/<pid>/fd` directory to have disappeared. Permission errors are failures, not proof of release. Keep `fd.jsonl`, all three ordered `fd-sampler.jsonl` events (`sampler_ended`, `stop_and_join`, `post_reap_check`), and the corresponding result fields; independently audit their counts, errors and timestamps. An unhandled sampler-thread exception or missing event invalidates the evidence even if a cached result claims success.

Each launch records decoded HTTP request/response status, headers and body with password, token, Authorization and cookie credentials redacted. These are redacted application records, not packet captures. Service command/environment evidence omits the random password. Raw service logs are retained and redacted during cleanup. Files remain in new output directories; failed launches retain partial logs, sampler records and cleanup results, while the outer wrapper records exit/timeout/interruption and owns bounded descendant cleanup. `--timeout` bounds each readiness wait, and each HTTP operation has a one-second socket timeout; this is not an end-to-end production startup SLA.

Archive the exact tools, wrapper scripts, binaries, source/build fingerprints, namespace proof and all generation/verification logs. `summary.json` must have `complete=true`, the externally planned case count, two verified generations per case, and unchanged expected checkpoint bitmaps. Do not treat partial successful cases or a missing/interrupted summary as a completed experiment.

See the [Linux recovery validation report](../../docs/recovery-linux-2026-10-03.md) for the actual fixed-plan results, retained failures and qualification limits. A failed sampler-ended receipt write is propagated to the owner as a probe failure; successful probe output remains unchanged.
