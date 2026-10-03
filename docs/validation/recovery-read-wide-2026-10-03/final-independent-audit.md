# Independent merged recovery-read audit

Raw validity: all 400 planned samples / 1200 stages passed independent consistency checks. Six cancellation probes passed event, checkpoint, pause-reason and retained-payload checks.

Performance candidate accepted by fixed gates: **False**.

## Independent scope

Checks: {'build_source_files': 304, 'raw_stages': 1200, 'torrent_info_identities': 406, 'retained_evidence_hashes': 6840, 'samples': 400, 'diagnostic_events': 62, 'cancel_payload_bytes_rehashed': 1610612736}. Original external schedule and AB/BA order, source/build/executable binding, per-stage commands/status, raw-info torrent identities, validity/checkpoint bits, retention SHA, append-only rows/pairs and summary medians were recomputed without importing production runner/parser code.

## Predeclared performance gates

16 KiB: every case needs elapsed or CPU paired median ≤0.90; neither may exceed 1.05. 256 KiB: both paired medians ≤1.05.

| Matrix | Case | Elapsed ratio | CPU ratio | Gate |
|---|---|---:|---:|---|
| baseline-16 | v1/single/complete | 0.729158 | 0.815512 | True |
| baseline-16 | v1/single/corrupt | 0.741721 | 0.799963 | True |
| baseline-16 | v1/multi/complete | 0.717698 | 0.796674 | True |
| baseline-16 | v1/multi/corrupt | 0.748780 | 0.812637 | True |
| baseline-16 | hybrid/single/complete | 0.718123 | 0.813951 | True |
| baseline-16 | hybrid/single/corrupt | 0.749371 | 0.793519 | True |
| baseline-16 | hybrid/multi/complete | 0.712561 | 0.794275 | True |
| baseline-16 | hybrid/multi/corrupt | 0.754060 | 0.802466 | True |
| baseline-16 | v2/single/complete | 0.732582 | 0.803006 | True |
| baseline-16 | v2/single/corrupt | 0.742586 | 0.805618 | True |
| baseline-16 | v2/multi/complete | 0.720380 | 0.801401 | True |
| baseline-16 | v2/multi/corrupt | 0.725530 | 0.800181 | True |
| baseline-256 | v1/single/complete | 1.009102 | 0.930032 | True |
| baseline-256 | v1/single/corrupt | 1.055150 | 0.923773 | False |
| baseline-256 | v1/multi/complete | 0.967718 | 0.912251 | True |
| baseline-256 | v1/multi/corrupt | 0.995844 | 0.916429 | True |
| baseline-256 | hybrid/single/complete | 0.964603 | 0.912826 | True |
| baseline-256 | hybrid/single/corrupt | 0.955786 | 0.912531 | True |
| baseline-256 | hybrid/multi/complete | 0.975798 | 0.923007 | True |
| baseline-256 | hybrid/multi/corrupt | 1.031105 | 0.922776 | True |
| baseline-256 | v2/single/complete | 1.006921 | 0.902843 | True |
| baseline-256 | v2/single/corrupt | 0.989877 | 0.920134 | True |
| baseline-256 | v2/multi/complete | 0.963858 | 0.925457 | True |
| baseline-256 | v2/multi/corrupt | 1.001491 | 0.908363 | True |

## Environment

{
  "argv": [
    "/opt/homebrew/opt/python@3.14/bin/python3.14",
    "/tmp/rb-recovery-read-20261003/matrix.py"
  ],
  "started_unix": 1791004908.8866408,
  "started_utc": "2026-10-03T05:21:48.886641+00:00",
  "returncode": 0,
  "ended_unix": 1791005171.650507,
  "wall_seconds": 262.76386618614197,
  "monotonic_seconds": 262.7712839170126,
  "wall_minus_monotonic_seconds": -0.007417730870656669,
  "sleep_wake_events": 0,
  "environment_accepted": true
}

## Paired tails and same-sample diagnostics

### baseline-16 / v1/single/complete
Formal pairs 6; elapsed median 0.729158; CPU median 0.815512; worst elapsed pair 79: 0.764772; slow on samples 0.

### baseline-16 / v1/single/corrupt
Formal pairs 6; elapsed median 0.741721; CPU median 0.799963; worst elapsed pair 47: 0.786724; slow on samples 0.

### baseline-16 / v1/multi/complete
Formal pairs 6; elapsed median 0.717698; CPU median 0.796674; worst elapsed pair 14: 0.771699; slow on samples 0.

### baseline-16 / v1/multi/corrupt
Formal pairs 6; elapsed median 0.748780; CPU median 0.812637; worst elapsed pair 37: 0.773068; slow on samples 0.

### baseline-16 / hybrid/single/complete
Formal pairs 6; elapsed median 0.718123; CPU median 0.813951; worst elapsed pair 16: 0.752950; slow on samples 0.

### baseline-16 / hybrid/single/corrupt
Formal pairs 6; elapsed median 0.749371; CPU median 0.793519; worst elapsed pair 17: 0.832644; slow on samples 0.

### baseline-16 / hybrid/multi/complete
Formal pairs 6; elapsed median 0.712561; CPU median 0.794275; worst elapsed pair 73: 0.744835; slow on samples 0.

### baseline-16 / hybrid/multi/corrupt
Formal pairs 6; elapsed median 0.754060; CPU median 0.802466; worst elapsed pair 19: 0.773654; slow on samples 0.

### baseline-16 / v2/single/complete
Formal pairs 6; elapsed median 0.732582; CPU median 0.803006; worst elapsed pair 75: 1.070359; slow on samples 0.

### baseline-16 / v2/single/corrupt
Formal pairs 6; elapsed median 0.742586; CPU median 0.805618; worst elapsed pair 32: 0.786991; slow on samples 0.

### baseline-16 / v2/multi/complete
Formal pairs 6; elapsed median 0.720380; CPU median 0.801401; worst elapsed pair 33: 0.738216; slow on samples 0.

### baseline-16 / v2/multi/corrupt
Formal pairs 6; elapsed median 0.725530; CPU median 0.800181; worst elapsed pair 67: 0.798004; slow on samples 0.

### timing-16 / hybrid/multi/complete
Formal pairs 4; elapsed median 1.022436; CPU median 1.007295; worst elapsed pair 2: 1.024814; slow on samples 0.
- 0005-0-after: outer 121.523 ms, slow=False; checkpoint 0.000 ms, pipeline 118.452 ms; overlapping read prepare/queue/run/observe 2.655/31.368/66.861/12.635 ms. Full same-sample hash/read fields remain in JSON.
- 0002-1-after: outer 121.028 ms, slow=False; checkpoint 0.000 ms, pipeline 118.216 ms; overlapping read prepare/queue/run/observe 2.614/30.752/66.782/13.143 ms. Full same-sample hash/read fields remain in JSON.
- 0009-0-after: outer 119.718 ms, slow=False; checkpoint 0.000 ms, pipeline 116.753 ms; overlapping read prepare/queue/run/observe 2.555/31.878/65.536/12.109 ms. Full same-sample hash/read fields remain in JSON.

### timing-16 / hybrid/multi/corrupt
Formal pairs 4; elapsed median 0.990764; CPU median 1.013034; worst elapsed pair 3: 1.029996; slow on samples 0.
- 0003-1-after: outer 140.307 ms, slow=False; checkpoint 21.913 ms, pipeline 115.248 ms; overlapping read prepare/queue/run/observe 2.440/30.861/64.930/12.237 ms. Full same-sample hash/read fields remain in JSON.
- 0008-0-after: outer 138.957 ms, slow=False; checkpoint 20.269 ms, pipeline 115.437 ms; overlapping read prepare/queue/run/observe 2.443/30.818/65.503/12.014 ms. Full same-sample hash/read fields remain in JSON.
- 0007-1-after: outer 138.041 ms, slow=False; checkpoint 18.732 ms, pipeline 116.443 ms; overlapping read prepare/queue/run/observe 2.505/30.742/66.264/12.277 ms. Full same-sample hash/read fields remain in JSON.

### baseline-256 / v1/single/complete
Formal pairs 4; elapsed median 1.009102; CPU median 0.930032; worst elapsed pair 57: 1.032809; slow on samples 0.

### baseline-256 / v1/single/corrupt
Formal pairs 4; elapsed median 1.055150; CPU median 0.923773; worst elapsed pair 13: 1.107799; slow on samples 0.

### baseline-256 / v1/multi/complete
Formal pairs 4; elapsed median 0.967718; CPU median 0.912251; worst elapsed pair 59: 0.993546; slow on samples 0.

### baseline-256 / v1/multi/corrupt
Formal pairs 4; elapsed median 0.995844; CPU median 0.916429; worst elapsed pair 48: 1.029128; slow on samples 0.

### baseline-256 / hybrid/single/complete
Formal pairs 4; elapsed median 0.964603; CPU median 0.912826; worst elapsed pair 27: 0.978605; slow on samples 0.

### baseline-256 / hybrid/single/corrupt
Formal pairs 4; elapsed median 0.955786; CPU median 0.912531; worst elapsed pair 28: 0.996379; slow on samples 0.

### baseline-256 / hybrid/multi/complete
Formal pairs 4; elapsed median 0.975798; CPU median 0.923007; worst elapsed pair 29: 0.999603; slow on samples 0.

### baseline-256 / hybrid/multi/corrupt
Formal pairs 4; elapsed median 1.031105; CPU median 0.922776; worst elapsed pair 19: 1.075247; slow on samples 0.

### baseline-256 / v2/single/complete
Formal pairs 4; elapsed median 1.006921; CPU median 0.902843; worst elapsed pair 42: 1.016875; slow on samples 0.

### baseline-256 / v2/single/corrupt
Formal pairs 4; elapsed median 0.989877; CPU median 0.920134; worst elapsed pair 21: 1.030336; slow on samples 0.

### baseline-256 / v2/multi/complete
Formal pairs 4; elapsed median 0.963858; CPU median 0.925457; worst elapsed pair 44: 0.986292; slow on samples 0.

### baseline-256 / v2/multi/corrupt
Formal pairs 4; elapsed median 1.001491; CPU median 0.908363; worst elapsed pair 56: 1.022949; slow on samples 0.

### timing-256 / hybrid/multi/complete
Formal pairs 4; elapsed median 1.014020; CPU median 1.007444; worst elapsed pair 2: 1.027441; slow on samples 0.
- 0005-0-after: outer 35.725 ms, slow=False; checkpoint 0.000 ms, pipeline 34.475 ms; overlapping read prepare/queue/run/observe 0.149/1.629/9.214/0.862 ms. Full same-sample hash/read fields remain in JSON.
- 0002-1-after: outer 35.698 ms, slow=False; checkpoint 0.000 ms, pipeline 34.422 ms; overlapping read prepare/queue/run/observe 0.165/1.856/9.716/0.940 ms. Full same-sample hash/read fields remain in JSON.
- 0006-1-after: outer 34.919 ms, slow=False; checkpoint 0.000 ms, pipeline 33.686 ms; overlapping read prepare/queue/run/observe 0.169/1.940/8.901/0.820 ms. Full same-sample hash/read fields remain in JSON.

### timing-256 / hybrid/multi/corrupt
Formal pairs 4; elapsed median 1.043836; CPU median 1.029691; worst elapsed pair 7: 1.136077; slow on samples 0.
- 0007-1-after: outer 58.036 ms, slow=False; checkpoint 22.717 ms, pipeline 33.006 ms; overlapping read prepare/queue/run/observe 0.147/5.450/9.000/0.910 ms. Full same-sample hash/read fields remain in JSON.
- 0003-1-after: outer 55.284 ms, slow=False; checkpoint 20.256 ms, pipeline 32.959 ms; overlapping read prepare/queue/run/observe 0.153/4.560/8.973/0.824 ms. Full same-sample hash/read fields remain in JSON.
- 0008-0-after: outer 54.078 ms, slow=False; checkpoint 18.939 ms, pipeline 33.283 ms; overlapping read prepare/queue/run/observe 0.234/4.085/9.880/0.877 ms. Full same-sample hash/read fields remain in JSON.

## Cancellation

| Kind | Mode | considered / total | hash jobs | terminal ms |
|---|---|---:|---:|---:|
| v1 | stop | 2043 / 16384 | 2042 | 31.670 |
| v1 | sigterm | 1505 / 16384 | 1504 | 9.628 |
| hybrid | stop | 1685 / 16384 | 1684 | 29.461 |
| hybrid | sigterm | 1515 / 16384 | 1514 | 13.082 |
| v2 | stop | 1646 / 16384 | 1645 | 30.829 |
| v2 | sigterm | 2247 / 16384 | 2246 | 11.561 |

All six have zero checkpoint write attempts, unchanged recorded/live checkpoint SHA, correct persistent pause reason and rehashed intact payload. Terminal time includes HTTP/polling or exit-wait scheduling.

## Logged validation

{
  "recovery-tests": {
    "targets": 1,
    "passed": 157,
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
    "passed": 1936,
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
      "path": "/private/tmp/rb-recovery-read-20261003/tools-final-tests.log",
      "passed": 69
    },
    {
      "path": "/private/tmp/rb-recovery-read-20261003/tools-schema4-green.log",
      "passed": 68
    },
    {
      "path": "/private/tmp/rb-recovery-read-20261003/python-tests.log",
      "passed": 69
    }
  ]
}

## Limits

- Single fixed experiment plan. All samples, warmups and tails are retained; failed numeric gates are reported, not repaired by replacement sampling.
- Warm cache after prepare on one macOS machine; no cold-disk, network or remote-deployment conclusion.
- Every comparison sample has independent successful verify logs, but its payload was later discarded. Auditing retained logs/metadata and SHA receipts is not a new rehash of deleted bytes. Cancellation payloads remain and are independently rehashed.
- Schema4 read work phases are worker-only elapsed intervals. They are not directly comparable with old async operation intervals. Read and hash work overlap; only main phases partition event wall time.
- Queue includes submission overhead; observation includes cleanup/drop/polling. Aggregate durations are not CPU measurements and do not prove a scheduler or disk root cause.
- Off samples have no diagnostics and cannot borrow another sample to explain tails.
- Cancellation raw logs and persistent state are independently checked. The successful bounded probe enforces HTTP transitions/service exit; separate raw HTTP transcripts are not archived.
