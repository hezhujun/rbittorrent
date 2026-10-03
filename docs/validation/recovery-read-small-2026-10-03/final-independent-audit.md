# Independent merged recovery-read audit

Raw validity: all 592 planned samples / 1776 stages passed independent consistency checks. Six cancellation probes passed event, checkpoint, pause-reason and retained-payload checks.

Performance candidate accepted by fixed gates: **True**.

## Independent scope

Checks: {'build_source_files': 304, 'raw_stages': 1776, 'torrent_info_identities': 598, 'retained_evidence_hashes': 10104, 'samples': 592, 'diagnostic_events': 62, 'cancel_payload_bytes_rehashed': 1610612736}. Original external schedule and AB/BA order, source/build/executable binding, per-stage commands/status, raw-info torrent identities, validity/checkpoint bits, retention SHA, append-only rows/pairs and summary medians were recomputed without importing production runner/parser code.

## Predeclared performance gates

16 KiB: every case needs elapsed or CPU paired median ≤0.90; neither may exceed 1.05. 256 KiB: both paired medians ≤1.05.

| Matrix | Case | Elapsed ratio | CPU ratio | Gate |
|---|---|---:|---:|---|
| baseline-16 | v1/single/complete | 0.726885 | 0.807562 | True |
| baseline-16 | v1/single/corrupt | 0.746240 | 0.807908 | True |
| baseline-16 | v1/multi/complete | 0.715121 | 0.805553 | True |
| baseline-16 | v1/multi/corrupt | 0.738079 | 0.798794 | True |
| baseline-16 | hybrid/single/complete | 0.735248 | 0.815638 | True |
| baseline-16 | hybrid/single/corrupt | 0.720970 | 0.790687 | True |
| baseline-16 | hybrid/multi/complete | 0.703794 | 0.800514 | True |
| baseline-16 | hybrid/multi/corrupt | 0.735023 | 0.813145 | True |
| baseline-16 | v2/single/complete | 0.731457 | 0.816789 | True |
| baseline-16 | v2/single/corrupt | 0.732190 | 0.808726 | True |
| baseline-16 | v2/multi/complete | 0.727280 | 0.807819 | True |
| baseline-16 | v2/multi/corrupt | 0.723688 | 0.810052 | True |
| baseline-256 | v1/single/complete | 1.002652 | 1.009781 | True |
| baseline-256 | v1/single/corrupt | 0.977881 | 0.997066 | True |
| baseline-256 | v1/multi/complete | 0.996489 | 0.998645 | True |
| baseline-256 | v1/multi/corrupt | 1.001617 | 1.002501 | True |
| baseline-256 | hybrid/single/complete | 0.998215 | 0.997247 | True |
| baseline-256 | hybrid/single/corrupt | 1.018958 | 0.999070 | True |
| baseline-256 | hybrid/multi/complete | 0.990432 | 1.001600 | True |
| baseline-256 | hybrid/multi/corrupt | 1.016167 | 0.993575 | True |
| baseline-256 | v2/single/complete | 1.007399 | 1.009255 | True |
| baseline-256 | v2/single/corrupt | 0.992120 | 0.999743 | True |
| baseline-256 | v2/multi/complete | 1.007306 | 0.997937 | True |
| baseline-256 | v2/multi/corrupt | 1.009271 | 1.000104 | True |

## Environment

{
  "argv": [
    "/opt/homebrew/opt/python@3.14/bin/python3.14",
    "/tmp/rb-recovery-read-small-20261003/matrix.py"
  ],
  "started_unix": 1791006812.26219,
  "started_utc": "2026-10-03T05:53:32.262190+00:00",
  "returncode": 0,
  "ended_unix": 1791007196.6146162,
  "wall_seconds": 384.3524260520935,
  "monotonic_seconds": 384.3576900420012,
  "wall_minus_monotonic_seconds": -0.005263989907689393,
  "sleep_wake_events": 0,
  "environment_accepted": true
}

## Paired tails and same-sample diagnostics

### baseline-16 / v1/single/complete
Formal pairs 6; elapsed median 0.726885; CPU median 0.807562; worst elapsed pair 46: 0.734360; slow on samples 0.

### baseline-16 / v1/single/corrupt
Formal pairs 6; elapsed median 0.746240; CPU median 0.807908; worst elapsed pair 80: 0.752844; slow on samples 0.

### baseline-16 / v1/multi/complete
Formal pairs 6; elapsed median 0.715121; CPU median 0.805553; worst elapsed pair 25: 0.773737; slow on samples 0.

### baseline-16 / v1/multi/corrupt
Formal pairs 6; elapsed median 0.738079; CPU median 0.798794; worst elapsed pair 15: 0.764038; slow on samples 0.

### baseline-16 / hybrid/single/complete
Formal pairs 6; elapsed median 0.735248; CPU median 0.815638; worst elapsed pair 83: 0.800905; slow on samples 0.

### baseline-16 / hybrid/single/corrupt
Formal pairs 6; elapsed median 0.720970; CPU median 0.790687; worst elapsed pair 72: 0.824883; slow on samples 0.

### baseline-16 / hybrid/multi/complete
Formal pairs 6; elapsed median 0.703794; CPU median 0.800514; worst elapsed pair 18: 0.721157; slow on samples 0.

### baseline-16 / hybrid/multi/corrupt
Formal pairs 6; elapsed median 0.735023; CPU median 0.813145; worst elapsed pair 63: 0.761708; slow on samples 0.

### baseline-16 / v2/single/complete
Formal pairs 6; elapsed median 0.731457; CPU median 0.816789; worst elapsed pair 53: 0.800483; slow on samples 0.

### baseline-16 / v2/single/corrupt
Formal pairs 6; elapsed median 0.732190; CPU median 0.808726; worst elapsed pair 32: 0.753353; slow on samples 0.

### baseline-16 / v2/multi/complete
Formal pairs 6; elapsed median 0.727280; CPU median 0.807819; worst elapsed pair 55: 0.749130; slow on samples 0.

### baseline-16 / v2/multi/corrupt
Formal pairs 6; elapsed median 0.723688; CPU median 0.810052; worst elapsed pair 45: 0.746325; slow on samples 0.

### timing-16 / hybrid/multi/complete
Formal pairs 4; elapsed median 1.007262; CPU median 1.008283; worst elapsed pair 9: 1.030543; slow on samples 0.
- 0006-1-after: outer 119.312 ms, slow=False; checkpoint 0.000 ms, pipeline 116.403 ms; overlapping read prepare/queue/run/observe 2.490/30.541/66.091/12.498 ms. Full same-sample hash/read fields remain in JSON.
- 0002-1-after: outer 119.275 ms, slow=False; checkpoint 0.000 ms, pipeline 116.226 ms; overlapping read prepare/queue/run/observe 2.541/30.104/66.658/12.157 ms. Full same-sample hash/read fields remain in JSON.
- 0009-0-after: outer 118.803 ms, slow=False; checkpoint 0.000 ms, pipeline 115.972 ms; overlapping read prepare/queue/run/observe 2.444/29.995/66.738/12.166 ms. Full same-sample hash/read fields remain in JSON.

### timing-16 / hybrid/multi/corrupt
Formal pairs 4; elapsed median 0.985539; CPU median 1.014542; worst elapsed pair 3: 1.031441; slow on samples 0.
- 0008-0-after: outer 146.123 ms, slow=False; checkpoint 18.767 ms, pipeline 124.761 ms; overlapping read prepare/queue/run/observe 2.749/29.619/72.002/14.692 ms. Full same-sample hash/read fields remain in JSON.
- 0007-1-after: outer 142.643 ms, slow=False; checkpoint 22.126 ms, pipeline 117.862 ms; overlapping read prepare/queue/run/observe 2.416/30.401/67.429/12.727 ms. Full same-sample hash/read fields remain in JSON.
- 0003-1-after: outer 139.564 ms, slow=False; checkpoint 21.941 ms, pipeline 114.229 ms; overlapping read prepare/queue/run/observe 2.351/28.962/65.652/12.377 ms. Full same-sample hash/read fields remain in JSON.

### baseline-256 / v1/single/complete
Formal pairs 12; elapsed median 1.002652; CPU median 1.009781; worst elapsed pair 101: 1.056554; slow on samples 0.

### baseline-256 / v1/single/corrupt
Formal pairs 12; elapsed median 0.977881; CPU median 0.997066; worst elapsed pair 102: 1.028984; slow on samples 0.

### baseline-256 / v1/multi/complete
Formal pairs 12; elapsed median 0.996489; CPU median 0.998645; worst elapsed pair 81: 1.203918; slow on samples 0.

### baseline-256 / v1/multi/corrupt
Formal pairs 12; elapsed median 1.001617; CPU median 1.002501; worst elapsed pair 148: 1.140399; slow on samples 0.

### baseline-256 / hybrid/single/complete
Formal pairs 12; elapsed median 0.998215; CPU median 0.997247; worst elapsed pair 83: 1.017578; slow on samples 0.

### baseline-256 / hybrid/single/corrupt
Formal pairs 12; elapsed median 1.018958; CPU median 0.999070; worst elapsed pair 50: 1.153252; slow on samples 0.

### baseline-256 / hybrid/multi/complete
Formal pairs 12; elapsed median 0.990432; CPU median 1.001600; worst elapsed pair 107: 1.051337; slow on samples 0.

### baseline-256 / hybrid/multi/corrupt
Formal pairs 12; elapsed median 1.016167; CPU median 0.993575; worst elapsed pair 119: 1.131817; slow on samples 0.

### baseline-256 / v2/single/complete
Formal pairs 12; elapsed median 1.007399; CPU median 1.009255; worst elapsed pair 75: 1.078169; slow on samples 0.

### baseline-256 / v2/single/corrupt
Formal pairs 12; elapsed median 0.992120; CPU median 0.999743; worst elapsed pair 98: 1.365779; slow on samples 0.

### baseline-256 / v2/multi/complete
Formal pairs 12; elapsed median 1.007306; CPU median 0.997937; worst elapsed pair 66: 1.116984; slow on samples 0.

### baseline-256 / v2/multi/corrupt
Formal pairs 12; elapsed median 1.009271; CPU median 1.000104; worst elapsed pair 133: 1.377227; slow on samples 0.

### timing-256 / hybrid/multi/complete
Formal pairs 4; elapsed median 1.017234; CPU median 1.009627; worst elapsed pair 5: 1.029966; slow on samples 0.
- 0006-1-after: outer 36.498 ms, slow=False; checkpoint 0.000 ms, pipeline 35.267 ms; overlapping read prepare/queue/run/observe 0.000/0.000/0.000/0.000 ms. Full same-sample hash/read fields remain in JSON.
- 0009-0-after: outer 36.485 ms, slow=False; checkpoint 0.000 ms, pipeline 35.221 ms; overlapping read prepare/queue/run/observe 0.000/0.000/0.000/0.000 ms. Full same-sample hash/read fields remain in JSON.
- 0005-0-after: outer 36.395 ms, slow=False; checkpoint 0.000 ms, pipeline 35.074 ms; overlapping read prepare/queue/run/observe 0.000/0.000/0.000/0.000 ms. Full same-sample hash/read fields remain in JSON.

### timing-256 / hybrid/multi/corrupt
Formal pairs 4; elapsed median 1.012705; CPU median 1.011460; worst elapsed pair 7: 1.032872; slow on samples 0.
- 0004-0-after: outer 55.128 ms, slow=False; checkpoint 19.496 ms, pipeline 33.587 ms; overlapping read prepare/queue/run/observe 0.000/0.000/0.000/0.000 ms. Full same-sample hash/read fields remain in JSON.
- 0008-0-after: outer 53.631 ms, slow=False; checkpoint 18.186 ms, pipeline 33.845 ms; overlapping read prepare/queue/run/observe 0.000/0.000/0.000/0.000 ms. Full same-sample hash/read fields remain in JSON.
- 0007-1-after: outer 53.278 ms, slow=False; checkpoint 18.289 ms, pipeline 33.632 ms; overlapping read prepare/queue/run/observe 0.000/0.000/0.000/0.000 ms. Full same-sample hash/read fields remain in JSON.

## Cancellation

| Kind | Mode | considered / total | hash jobs | terminal ms |
|---|---|---:|---:|---:|
| v1 | stop | 1931 / 16384 | 1930 | 28.546 |
| v1 | sigterm | 1610 / 16384 | 1609 | 9.223 |
| hybrid | stop | 1838 / 16384 | 1837 | 31.098 |
| hybrid | sigterm | 1412 / 16384 | 1411 | 13.173 |
| v2 | stop | 2464 / 16384 | 2463 | 35.627 |
| v2 | sigterm | 1753 / 16384 | 1752 | 23.062 |

All six have zero checkpoint write attempts, unchanged recorded/live checkpoint SHA, correct persistent pause reason and rehashed intact payload. Terminal time includes HTTP/polling or exit-wait scheduling.

## Logged validation

{
  "recovery-tests": {
    "targets": 1,
    "passed": 158,
    "failed": 0,
    "ignored": 0
  },
  "example-tests": {
    "targets": 1,
    "passed": 5,
    "failed": 0,
    "ignored": 0
  },
  "full-rust": {
    "targets": 34,
    "passed": 1937,
    "failed": 0,
    "ignored": 10
  },
  "clippy-default": {
    "returncode": 0,
    "argv": [
      "cargo",
      "clippy",
      "--all-targets",
      "--",
      "-D",
      "warnings"
    ]
  },
  "clippy-diagnostics": {
    "returncode": 0,
    "argv": [
      "cargo",
      "clippy",
      "--all-targets",
      "--features",
      "checkpoint-blocking-diagnostics",
      "--",
      "-D",
      "warnings"
    ]
  },
  "python": [
    {
      "path": "/private/tmp/rb-recovery-read-small-20261003/tools-final-tests.log",
      "passed": 77
    },
    {
      "path": "/private/tmp/rb-recovery-read-small-20261003/python-tests.log",
      "passed": 77
    },
    {
      "path": "/private/tmp/rb-recovery-read-small-20261003/tools-green.log",
      "passed": 76
    }
  ]
}

## Limits

- Separate narrow candidate with its own frozen 592-sample plan. The rejected wide candidate and its +5.514968 percent failure remain archived; no old/new pooling or substitution. All samples, warmups and tails are retained; failed numeric gates are reported, not repaired by replacement sampling.
- Warm cache after prepare on one macOS machine; no cold-disk, network or remote-deployment conclusion.
- Every comparison sample has independent successful verify logs, but its payload was later discarded. Auditing retained logs/metadata and SHA receipts is not a new rehash of deleted bytes. Cancellation payloads remain and are independently rehashed.
- Declared piece length decides read mode: 1..16 KiB blocking, >16 KiB admitted pipeline async, >2 MiB serial. Only blocking_piece has worker-only read phases/new lifecycle fields. async_piece retains async operation intervals and six new read fields remain zero. Read/hash overlap; only main phases partition event wall time.
- Queue includes submission overhead; observation includes cleanup/drop/polling. Aggregate durations are not CPU measurements and do not prove a scheduler or disk root cause.
- Off samples have no diagnostics and cannot borrow another sample to explain tails.
- Cancellation raw logs and persistent state are independently checked. The successful bounded probe enforces HTTP transitions/service exit; separate raw HTTP transcripts are not archived.
