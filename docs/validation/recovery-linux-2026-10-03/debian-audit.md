# Independent Linux recovery audit

Host: debian

Data valid: False. Matrices valid: true. Service valid: true. Cancellation valid: False. Fixed performance gates accepted: **True**. Overall accepted: **False**.

native x86_64 glibc 2.41

{
  "snapshot_source_files": 494,
  "raw_stages": 2592,
  "torrent_info_identities": 875,
  "retained_evidence_hashes": 15048,
  "samples": 864,
  "cold_receipts": 360,
  "diagnostic_events": 91,
  "service_fixture_stages": 27,
  "retained_payload_bytes_rehashed": 939524096,
  "fd_lifecycle_events": 54,
  "fd_samples": 974,
  "raw_http_requests": 345,
  "service_starts": 18,
  "cancellation_cases": 1,
  "failed_cancellation_attempts": 1,
  "unexecuted_cancellation_cases": 4
}

| Matrix | Case | elapsed ratio | CPU ratio | Gate |
|---|---|---:|---:|---|
| primary-warm-16 | v1/single/complete | 0.585894 | 0.764098 | True |
| primary-warm-16 | v1/single/corrupt | 0.699344 | 0.775466 | True |
| primary-warm-16 | v1/multi/complete | 0.606357 | 0.773444 | True |
| primary-warm-16 | v1/multi/corrupt | 0.716236 | 0.787504 | True |
| primary-warm-16 | hybrid/single/complete | 0.599006 | 0.781163 | True |
| primary-warm-16 | hybrid/single/corrupt | 0.705185 | 0.785075 | True |
| primary-warm-16 | hybrid/multi/complete | 0.589266 | 0.762958 | True |
| primary-warm-16 | hybrid/multi/corrupt | 0.697065 | 0.773284 | True |
| primary-warm-16 | v2/single/complete | 0.935467 | 0.833034 | True |
| primary-warm-16 | v2/single/corrupt | 0.938913 | 0.834492 | True |
| primary-warm-16 | v2/multi/complete | 0.911232 | 0.836834 | True |
| primary-warm-16 | v2/multi/corrupt | 0.912175 | 0.837647 | True |
| primary-warm-256 | v1/single/complete | 1.011929 | 1.020481 | True |
| primary-warm-256 | v1/single/corrupt | 0.998931 | 1.014310 | True |
| primary-warm-256 | v1/multi/complete | 1.022363 | 1.034509 | True |
| primary-warm-256 | v1/multi/corrupt | 0.955890 | 0.998284 | True |
| primary-warm-256 | hybrid/single/complete | 0.996758 | 0.997700 | True |
| primary-warm-256 | hybrid/single/corrupt | 1.038209 | 1.002319 | True |
| primary-warm-256 | hybrid/multi/complete | 0.990077 | 0.995240 | True |
| primary-warm-256 | hybrid/multi/corrupt | 1.018583 | 1.008013 | True |
| primary-warm-256 | v2/single/complete | 0.993150 | 0.992910 | True |
| primary-warm-256 | v2/single/corrupt | 1.007914 | 0.994950 | True |
| primary-warm-256 | v2/multi/complete | 0.991799 | 0.994167 | True |
| primary-warm-256 | v2/multi/corrupt | 1.002720 | 1.005249 | True |
| primary-cold-16 | v1/single/complete | 0.620358 | 0.769096 | True |
| primary-cold-16 | v1/single/corrupt | 0.749321 | 0.782527 | True |
| primary-cold-16 | v1/multi/complete | 0.626308 | 0.773424 | True |
| primary-cold-16 | v1/multi/corrupt | 0.733732 | 0.784218 | True |
| primary-cold-16 | hybrid/single/complete | 0.634551 | 0.779055 | True |
| primary-cold-16 | hybrid/single/corrupt | 0.721437 | 0.778096 | True |
| primary-cold-16 | hybrid/multi/complete | 0.629537 | 0.775514 | True |
| primary-cold-16 | hybrid/multi/corrupt | 0.741877 | 0.780775 | True |
| primary-cold-16 | v2/single/complete | 0.835399 | 0.830786 | True |
| primary-cold-16 | v2/single/corrupt | 0.838134 | 0.821121 | True |
| primary-cold-16 | v2/multi/complete | 0.851748 | 0.828189 | True |
| primary-cold-16 | v2/multi/corrupt | 0.856466 | 0.825759 | True |
| primary-cold-256 | v1/single/complete | 0.936393 | 1.005425 | True |
| primary-cold-256 | v1/single/corrupt | 0.937248 | 1.006318 | True |
| primary-cold-256 | v1/multi/complete | 1.031830 | 0.999464 | True |
| primary-cold-256 | v1/multi/corrupt | 0.998279 | 1.000262 | True |
| primary-cold-256 | hybrid/single/complete | 1.012312 | 1.000994 | True |
| primary-cold-256 | hybrid/single/corrupt | 1.017448 | 0.996302 | True |
| primary-cold-256 | hybrid/multi/complete | 1.031450 | 1.004818 | True |
| primary-cold-256 | hybrid/multi/corrupt | 1.007596 | 0.991407 | True |
| primary-cold-256 | v2/single/complete | 0.988698 | 0.999267 | True |
| primary-cold-256 | v2/single/corrupt | 0.999265 | 0.993534 | True |
| primary-cold-256 | v2/multi/complete | 1.000318 | 1.001359 | True |
| primary-cold-256 | v2/multi/corrupt | 1.010375 | 1.002628 | True |

## Cancellation coverage

{"failed": 1, "not_executed": 4, "successful": 1}

Failed attempts retain original receipts and separately labelled audit-time hashes; unexecuted cases remain unexecuted.

## Limits

- Host/cache/case gates are independent; no across-host or warm/cold pooling.
- Cold is only test-payload Linux client page cache after fadvise/mincore, not hardware/NFS server or metadata cache. Request timestamp is before subprocess launch, not exec.
- Six formal pairs per primary case do not establish a general tail-latency distribution; every tail is retained.
- Main payload bytes were discarded only after successful independent verify; receipt audit is not a new rehash of deleted bytes. Service/cancellation retained payloads are rehashed.
- Oracle is cross compiled under the declared toolchain and natively executed; Debian is natively built and executed.
- Service restart cold means new service process, not cold page cache/disk. API totals are checked separately from persisted bitmap verification.
- FD peak is sampled at 20ms only during startup/recovery/HTTP; raw sampler stop/join is required before SIGTERM and post-reap release is checked independently. Shutdown FD peaks are not sampled; HTTP summary includes login/poll/scheduler. Cancellation source/summary enforce bounded cleanup but do not retain per-request raw HTTP or PID exit transcripts.
- Generation-1 service checkpoint SHA is historical; raw parsed state and independent verify are retained. Generation-2 checkpoint bytes are rehashed live.
- Failed cancellation evidence, when explicitly enabled, is descriptive only: audit-time hashes do not replace absent original after/verify receipts or prove active-scan cancellation.
- Pre/post production identity and health do not measure every transient impact. No formal production deployment or remote push is performed.
