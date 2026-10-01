# Pipeline timing log analysis

Analyze one process's `rbittorrent::pipeline_timing` DEBUG text log. Service INFO
logging omits these events; CLI file logging defaults to DEBUG and includes them.
For explicit filtering, use `RUST_LOG=info,rbittorrent::pipeline_timing=debug`:

```sh
python3 tools/pipeline-timing/analyze.py /tmp/pipeline.log --output /tmp/pipeline.json
python3 -m unittest discover -s tools/pipeline-timing -p 'test_*.py'
```

The parser strips ANSI formatting, ignores unrelated logs, and rejects malformed
pipeline events or unsupported schemas. Schema 1 requires `info_hash`, `stage`,
`phase` and `at_us`. Start/end stages additionally require a positive `stage_id`;
ends require `outcome` (`success`, `error`, `abandoned`) and `elapsed_us`. Milestone
events require `units`; `session_id` is optional. Stage identities must match,
start/end ids must be unique, and end timestamps cannot precede start timestamps.
An orphan end is rejected, so a log truncated at its beginning is not silently
interpreted as a complete sample. Input SHA-256 and analyzer SHA-256 are retained.
The output path must not already exist.

Per-stage distributions use each individual reported `elapsed_us`, separated by
outcome. P50/P95 use the nearest-rank definition; mean is separately labelled. The
parser never adds overlapping stage durations into wall time. `elapsed_us` and
`at_us` are sampled separately in Rust, so it does not assert exact equality between
elapsed duration and the difference of endpoint timestamps. It does require legal
endpoint ordering. Explicit `abandoned` end events represent timer drops; starts
without an end remain `incomplete`, which may mean an active operation or a truncated
log. They are not inferred failures or cancellation durations.

The analyzer retains all milestone events and reports the earliest `at_us` for each
hash/stage: `candidates_ready`, `candidates_delivered`, `first_payload_block`,
`first_verified_piece`, and `checkpoint_ack`. Cross-thread sink ordering is allowed
to differ from timestamp order. A segment duration is emitted only when both
endpoints exist and are ordered; otherwise its missing/invalid-order reason is
retained. `ready_to_checkpoint_us` requires the entire five-event chain to exist and
be ordered. These are **first process observations**, not independently correlated
Restart attempts, session traces, or evidence that one stage caused another. The
parser does not select a later checkpoint to repair an invalid first-event chain.
A file concatenating separate process runs must be analyzed as separate inputs,
because stage ids and timestamp origins can reset. An event-free log yields explicit
zero counts and no latency evidence.

The JSON includes raw parsed milestones, paired stage records, incomplete records,
outcome distributions and per-hash legal segments for further independent reports.
No production performance or instrumentation overhead claim follows from this
parser alone.
