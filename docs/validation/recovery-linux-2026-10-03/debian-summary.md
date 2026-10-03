# Independent audit extraction

Host: debian. Data valid: False. Fixed performance accepted: **True**. Overall accepted: **False**. Gates: 48/48.

| Matrix | Passed | elapsed median change | CPU median change | RSS median change | Worst elapsed pair |
|---|---:|---:|---:|---:|---|
| primary-warm-16 | 12/12 | -41.411%..-6.109% | -23.704%..-16.235% | +0.000%..+0.000% | v2/single/complete pair 75 +9.199% |
| primary-warm-256 | 12/12 | -4.411%..+3.821% | -0.709%..+3.451% | +0.000%..+0.000% | v1/multi/corrupt pair 15 +44.387% |
| primary-cold-16 | 12/12 | -37.964%..-14.353% | -23.090%..-16.921% | -0.142%..+0.000% | hybrid/single/complete pair 49 +14.555% |
| primary-cold-256 | 12/12 | -6.361%..+3.183% | -0.859%..+0.632% | +0.000%..+0.007% | hybrid/multi/corrupt pair 63 +100.237% |

## Service and cancellation

18 service starts: ready 116.825..2134.048 ms; 345 recorded HTTP requests, slowest 1032.829 ms; sampled FD peaks 15..18.

- stop (1): terminal 85.999..85.999 ms; ACK 64.655..64.655 ms.

- sigterm: no successful cancellation observation; no accepted latency.

| Kind | Mode | Fixed delay (ms) | ACK (ms) | Terminal (ms) |
|---|---|---:|---:|---:|
| v1 | stop | 50 | 64.655 | 85.999 |

Cancellation coverage: {"failed": 1, "not_executed": 4, "successful": 1}.

- Failed v1/sigterm: cancelled before any piece scan; required active incomplete scan was not exercised. Missing original receipts: result.json, verify.stdout, verify.stderr. Current hashes are separate observations, not successful cancellation verification.
- Not executed: hybrid/stop sample 0.
- Not executed: hybrid/sigterm sample 0.
- Not executed: v2/stop sample 0.
- Not executed: v2/sigterm sample 0.

## Limits

- Each host/cache/piece/case is separate; no pooled performance acceptance.
- Changes are (candidate/baseline - 1)*100 for baseline matrices; warmup runs are excluded.
- Worst elapsed pair is an individual formal observation, not a tail percentile estimate.
- RSS summaries are ratios only: the source report does not retain absolute RSS maxima for primary runs.
- Service ready median is descriptive across 18 starts; HTTP p50/p95 ranges are per-start summaries, never a pooled percentile.
- FD peaks are sampled every 20ms during startup/recovery/HTTP only; shutdown peaks are outside scope.
- Qualification attempts are excluded from formal matrix/service/cancellation counts.
- Failed or unexecuted cancellations have no accepted latency; audit-time hashes do not fill absent original after/verify receipts.
- This summary reads one report only; it does not independently re-audit raw evidence.
