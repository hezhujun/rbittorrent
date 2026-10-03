# Final independent recovery timing audit

All 640 planned samples / 1920 raw stages passed raw consistency checks. Six cancellation probes passed independent event, checkpoint, pause-reason and retained-payload checks. The initial and awake measurements are not pooled.

## Evidence and scope

Checks: {'build_source_files': 301, 'raw_stages': 1920, 'torrent_info_identities': 646, 'retained_evidence_hashes': 11448, 'samples': 640, 'diagnostic_events': 162, 'cancel_payload_bytes_rehashed': 1610612736}. Source/binary binding, raw-info identities, external schedules and AB/BA order, each subprocess command/status, bitmaps, retained evidence SHA, append-only rows/pairs, and paired summary medians were independently recomputed. No production runner/analyzer module was imported.

## Default-off paired medians

| Round | Matrix / condition | elapsed ratio | CPU ratio | ≤1.05 both |
|---|---|---:|---:|---|
| initial | baseline-256 / complete | 1.004149 | 1.006073 | True |
| initial | baseline-256 / corrupt | 0.997104 | 1.000177 | True |
| initial | baseline-16 / complete | 0.997333 | 0.996630 | True |
| initial | baseline-16 / corrupt | 0.981848 | 0.997262 | True |
| awake | awake-baseline-256 / complete | 0.996911 | 0.992263 | True |
| awake | awake-baseline-256 / corrupt | 0.997268 | 1.003681 | True |
| awake | awake-baseline-16 / complete | 0.991480 | 1.017655 | True |
| awake | awake-baseline-16 / corrupt | 1.027086 | 1.022501 | True |

Initial medians numerically meet the gate, but the initial environment had repeated sleep. Performance acceptance rests on the separate awake confirmation, not on pooled data.

## Awake environmental boundary

{
  "argv": [
    "/opt/homebrew/opt/python@3.14/bin/python3.14",
    "/tmp/rb-recovery-tail-20261003/awake-matrix.py"
  ],
  "started_unix": 1791002985.591444,
  "started_utc": "2026-10-03T04:49:45.591444+00:00",
  "returncode": 0,
  "ended_unix": 1791003197.1860118,
  "wall_seconds": 211.59456777572632,
  "monotonic_seconds": 211.60088295897003,
  "wall_minus_monotonic_seconds": -0.006315183243714273,
  "sleep_wake_events": 0,
  "environment_accepted": true
}

## Preserved initial cross-sleep sample

{
  "sample": "/private/tmp/rb-recovery-tail-20261003/timing-256/0022-0-after",
  "command_mtime_unix": 1790995464.7096376,
  "resources_mtime_unix": 1790996440.930926,
  "command_mtime_iso": "2026-10-03T02:44:24.709638+00:00",
  "resources_mtime_iso": "2026-10-03T03:00:40.930926+00:00",
  "file_wall_seconds": 976.2212884426117,
  "process_seconds": 0.330878292,
  "outer_recovery_ns": 323325875,
  "power_event_window": [
    "2026-10-03 10:44:22 +0800 Sleep               \tEntering Sleep state due to 'Sleep Service Back to Sleep':TCPKeepAlive=active Using Batt (Charge:75%) 978 secs  ",
    "2026-10-03 11:00:40 +0800 DarkWake            \tDarkWake from Deep Idle [CDNP] : due to NUB.SPMI0Sw3IRQ nub-spmi.0x02 rtc/SleepService Using BATT (Charge:75%) 2 secs    ",
    "2026-10-03 11:00:42 +0800 Sleep               \tEntering Sleep state due to 'Sleep Service Back to Sleep':TCPKeepAlive=active Using Batt (Charge:75%) 439 secs  "
  ],
  "interpretation": "Overlaps recorded sleep/wake. Retain sample and same-run phase data, but not stable-environment or scheduler-only causal evidence."
}

Its same-run phase decomposition remains in JSON. It does not establish a stable scheduler/disk cause.

## Historical and timing comparisons

Original historical worst off pair ratio rechecked: 1.792217347; no same-run diagnostics.

### historical-retest / corrupt
Formal pairs 20; elapsed median 0.831144; CPU median 1.038017; worst elapsed pair 18: 1.260322; slow on samples 0.

### baseline-256 / complete
Formal pairs 20; elapsed median 1.004149; CPU median 1.006073; worst elapsed pair 11: 1.093825; slow on samples 0.

### baseline-256 / corrupt
Formal pairs 20; elapsed median 0.997104; CPU median 1.000177; worst elapsed pair 34: 1.383510; slow on samples 0.

### baseline-16 / complete
Formal pairs 6; elapsed median 0.997333; CPU median 0.996630; worst elapsed pair 8: 1.007662; slow on samples 0.

### baseline-16 / corrupt
Formal pairs 6; elapsed median 0.981848; CPU median 0.997262; worst elapsed pair 5: 1.016334; slow on samples 0.

### timing-256 / complete
Formal pairs 20; elapsed median 1.029576; CPU median 1.008172; worst elapsed pair 15: 1.065045; slow on samples 0.
- 0023-0-after: outer 38.001 ms, slow=False; checkpoint 0.000 ms, pipeline 36.798 ms; overlapping hash queue/run/observe 1.350/34.333/0.911 ms. Same-sample full fields remain in JSON.
- 0007-0-after: outer 37.590 ms, slow=False; checkpoint 0.000 ms, pipeline 36.211 ms; overlapping hash queue/run/observe 1.377/33.753/0.858 ms. Same-sample full fields remain in JSON.
- 0027-0-after: outer 37.526 ms, slow=False; checkpoint 0.000 ms, pipeline 36.316 ms; overlapping hash queue/run/observe 1.404/33.823/0.885 ms. Same-sample full fields remain in JSON.

### timing-256 / corrupt
Formal pairs 20; elapsed median 1.006288; CPU median 1.020265; worst elapsed pair 22: 4.110591; slow on samples 1.
- 0022-0-after: outer 323.326 ms, slow=True; checkpoint 178.449 ms, pipeline 142.140 ms; overlapping hash queue/run/observe 1.353/129.502/10.704 ms. Same-sample full fields remain in JSON.
- 0025-1-after: outer 61.458 ms, slow=False; checkpoint 22.012 ms, pipeline 38.359 ms; overlapping hash queue/run/observe 0.987/33.652/2.940 ms. Same-sample full fields remain in JSON.
- 0026-0-after: outer 61.122 ms, slow=False; checkpoint 25.389 ms, pipeline 33.971 ms; overlapping hash queue/run/observe 1.380/31.575/0.844 ms. Same-sample full fields remain in JSON.

### timing-16 / complete
Formal pairs 6; elapsed median 1.017391; CPU median 1.018005; worst elapsed pair 4: 1.033634; slow on samples 0.
- 0004-1-after: outer 164.614 ms, slow=False; checkpoint 0.000 ms, pipeline 161.459 ms; overlapping hash queue/run/observe 15.265/32.522/49.394 ms. Same-sample full fields remain in JSON.
- 0011-0-after: outer 163.214 ms, slow=False; checkpoint 0.000 ms, pipeline 160.417 ms; overlapping hash queue/run/observe 15.028/32.280/50.304 ms. Same-sample full fields remain in JSON.
- 0007-0-after: outer 161.822 ms, slow=False; checkpoint 0.000 ms, pipeline 158.760 ms; overlapping hash queue/run/observe 14.720/32.230/49.507 ms. Same-sample full fields remain in JSON.

### timing-16 / corrupt
Formal pairs 6; elapsed median 1.026704; CPU median 1.030068; worst elapsed pair 14: 1.056303; slow on samples 0.
- 0014-0-after: outer 189.766 ms, slow=False; checkpoint 28.697 ms, pipeline 158.514 ms; overlapping hash queue/run/observe 14.556/32.109/52.684 ms. Same-sample full fields remain in JSON.
- 0009-1-after: outer 188.802 ms, slow=False; checkpoint 25.228 ms, pipeline 160.989 ms; overlapping hash queue/run/observe 14.744/32.180/53.501 ms. Same-sample full fields remain in JSON.
- 0010-0-after: outer 185.455 ms, slow=False; checkpoint 21.523 ms, pipeline 160.633 ms; overlapping hash queue/run/observe 14.721/32.182/53.982 ms. Same-sample full fields remain in JSON.

### awake-historical-retest / corrupt
Formal pairs 20; elapsed median 0.815014; CPU median 1.054701; worst elapsed pair 3: 0.929277; slow on samples 0.

### awake-baseline-256 / complete
Formal pairs 20; elapsed median 0.996911; CPU median 0.992263; worst elapsed pair 27: 1.022154; slow on samples 0.

### awake-baseline-256 / corrupt
Formal pairs 20; elapsed median 0.997268; CPU median 1.003681; worst elapsed pair 38: 1.365361; slow on samples 0.

### awake-timing-256 / complete
Formal pairs 20; elapsed median 1.029266; CPU median 1.025475; worst elapsed pair 23: 1.096848; slow on samples 0.
- 0023-0-after: outer 39.057 ms, slow=False; checkpoint 0.000 ms, pipeline 37.788 ms; overlapping hash queue/run/observe 1.500/35.094/0.947 ms. Same-sample full fields remain in JSON.
- 0007-0-after: outer 37.465 ms, slow=False; checkpoint 0.000 ms, pipeline 36.288 ms; overlapping hash queue/run/observe 1.398/33.706/0.963 ms. Same-sample full fields remain in JSON.
- 0031-0-after: outer 37.411 ms, slow=False; checkpoint 0.000 ms, pipeline 35.560 ms; overlapping hash queue/run/observe 1.418/33.018/0.921 ms. Same-sample full fields remain in JSON.

### awake-timing-256 / corrupt
Formal pairs 20; elapsed median 1.010283; CPU median 1.002960; worst elapsed pair 9: 1.146185; slow on samples 0.
- 0009-1-after: outer 58.447 ms, slow=False; checkpoint 23.059 ms, pipeline 33.660 ms; overlapping hash queue/run/observe 1.322/31.456/0.704 ms. Same-sample full fields remain in JSON.
- 0042-0-after: outer 57.520 ms, slow=False; checkpoint 21.479 ms, pipeline 34.068 ms; overlapping hash queue/run/observe 1.451/31.631/0.792 ms. Same-sample full fields remain in JSON.
- 0029-1-after: outer 56.702 ms, slow=False; checkpoint 21.232 ms, pipeline 33.812 ms; overlapping hash queue/run/observe 1.335/31.583/0.718 ms. Same-sample full fields remain in JSON.

### awake-baseline-16 / complete
Formal pairs 6; elapsed median 0.991480; CPU median 1.017655; worst elapsed pair 11: 1.049670; slow on samples 0.

### awake-baseline-16 / corrupt
Formal pairs 6; elapsed median 1.027086; CPU median 1.022501; worst elapsed pair 14: 1.165918; slow on samples 0.

### awake-timing-16 / complete
Formal pairs 6; elapsed median 1.031686; CPU median 1.020227; worst elapsed pair 4: 1.057457; slow on samples 0.
- 0004-1-after: outer 171.840 ms, slow=False; checkpoint 0.000 ms, pipeline 169.054 ms; overlapping hash queue/run/observe 16.139/32.918/52.620 ms. Same-sample full fields remain in JSON.
- 0011-0-after: outer 171.174 ms, slow=False; checkpoint 0.000 ms, pipeline 168.311 ms; overlapping hash queue/run/observe 15.965/32.829/52.275 ms. Same-sample full fields remain in JSON.
- 0012-1-after: outer 170.674 ms, slow=False; checkpoint 0.000 ms, pipeline 167.940 ms; overlapping hash queue/run/observe 15.464/32.946/51.377 ms. Same-sample full fields remain in JSON.

### awake-timing-16 / corrupt
Formal pairs 6; elapsed median 1.017834; CPU median 1.003498; worst elapsed pair 5: 1.058752; slow on samples 0.
- 0005-1-after: outer 193.825 ms, slow=False; checkpoint 21.996 ms, pipeline 168.603 ms; overlapping hash queue/run/observe 15.609/33.086/55.278 ms. Same-sample full fields remain in JSON.
- 0009-1-after: outer 191.028 ms, slow=False; checkpoint 19.224 ms, pipeline 168.817 ms; overlapping hash queue/run/observe 15.891/32.962/54.923 ms. Same-sample full fields remain in JSON.
- 0006-0-after: outer 190.952 ms, slow=False; checkpoint 20.979 ms, pipeline 166.806 ms; overlapping hash queue/run/observe 15.400/32.820/55.267 ms. Same-sample full fields remain in JSON.

## Cancellation

| Kind | Mode | considered / total | hash jobs | terminal ms |
|---|---|---:|---:|---:|
| v1 | stop | 1253 / 16384 | 1252 | 29.732 |
| v1 | sigterm | 1016 / 16384 | 1015 | 11.592 |
| hybrid | stop | 1280 / 16384 | 1279 | 31.565 |
| hybrid | sigterm | 971 / 16384 | 970 | 11.135 |
| v2 | stop | 1582 / 16384 | 1581 | 28.641 |
| v2 | sigterm | 587 / 16384 | 586 | 12.579 |

All six have zero checkpoint write attempts, unchanged recorded-and-live checkpoint SHA, correct persistent pause reason, and newly rehashed intact payload. ACK/terminal figures include HTTP, polling or exit-wait scheduling as appropriate.

## Logged validation

{
  "recovery-tests": {
    "targets": 1,
    "passed": 151,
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
    "passed": 1930,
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
      "path": "/private/tmp/rb-recovery-tail-20261003/tools-final-tests.log",
      "passed": 58
    },
    {
      "path": "/private/tmp/rb-recovery-tail-20261003/tools-tests.log",
      "passed": 57
    },
    {
      "path": "/private/tmp/rb-recovery-tail-20261003/tools-postmeasurement-tests.log",
      "passed": 58
    },
    {
      "path": "/private/tmp/rb-recovery-tail-20261003/python-tests.log",
      "passed": 57
    },
    {
      "path": "/private/tmp/rb-recovery-tail-20261003/tail-green.log",
      "passed": 5
    }
  ]
}

## Limits

- Initial and awake runs remain separate. Initial performance observations were affected by repeated system sleep; no initial tail is asserted as a stable-environment root cause.
- Warm cache after prepare on one macOS machine; no cold-disk, network or remote-deployment conclusion.
- Each sample had separate successful verify logs. Comparison payloads were discarded after verification; retained logs/metadata and SHA receipts are audited, not a new rehash of deleted bytes. Cancellation payloads are retained and independently rehashed.
- Hash and read work overlap; only main phases partition event wall time. Queue includes submission overhead and observation includes cleanup/drop/polling; metrics do not prove a pure scheduler or CPU cause.
- Off samples have no diagnostics. Historical off tails cannot be explained retroactively with another run.
- Cancellation raw logs and persistent state are independently checked; HTTP response/status transitions and service exit success are also enforced by the successful bounded probe code, not separately archived as HTTP transcripts.
