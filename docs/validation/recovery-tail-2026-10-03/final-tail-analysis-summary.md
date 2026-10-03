# Final recovery tail tool audit

All 640 recovery runs / 1920 raw prepare-run-verify stages accepted. Initial: 356 runs including 72 smoke; awake: independent 284 comparison runs. Statistics remain separate. The five awake matrices match the explicit amendment and retain the same sources, binaries, runner, dimensions, sample counts and thresholds.

Awake environment: wall 211.594568s; monotonic 211.600883s; recorded sleep/wake events 0. All seven tool SHA256 values remain frozen. No Python tests were rerun during this final analysis; the previous independently recorded 58-test pass remains bound.

| Matrix / condition | Initial elapsed median | Initial CPU median | Awake elapsed median | Awake CPU median | Initial worst pair | Awake worst pair |
|---|---:|---:|---:|---:|---:|---:|
| historical-retest / corrupt | -16.886% | +3.802% | -18.499% | +5.470% | 18: +26.032% | 3: -7.072% |
| baseline-256 / complete | +0.415% | +0.607% | -0.309% | -0.774% | 11: +9.382% | 27: +2.215% |
| baseline-256 / corrupt | -0.290% | +0.018% | -0.273% | +0.368% | 34: +38.351% | 38: +36.536% |
| timing-256 / complete | +2.958% | +0.817% | +2.927% | +2.548% | 15: +6.505% | 23: +9.685% |
| timing-256 / corrupt | +0.629% | +2.026% | +1.028% | +0.296% | 22: +311.059% | 9: +14.618% |
| baseline-16 / complete | -0.267% | -0.337% | -0.852% | +1.766% | 8: +0.766% | 11: +4.967% |
| baseline-16 / corrupt | -1.815% | -0.274% | +2.709% | +2.250% | 5: +1.633% | 14: +16.592% |
| timing-16 / complete | +1.739% | +1.800% | +3.169% | +2.023% | 4: +3.363% | 4: +5.746% |
| timing-16 / corrupt | +2.670% | +3.007% | +1.783% | +0.350% | 14: +5.630% | 5: +5.875% |

All four new-diagnostic default-off elapsed/CPU median gates pass in the awake round. Historical serial→pipeline awake median elapsed is −18.499%, while CPU is +5.470%; this CPU increase is preserved separately and is not the instrumentation gate.

## Retained tails and same-run observations

Initial timing-256 corrupt pair 22 remains +311.059%: on 323.325875ms versus off 78.656792ms. Its own event partitions into checkpoint 178.449084ms and pipeline 142.140000ms plus small remaining main intervals. Hash lifecycle 141.559287ms = queue 1.352922 + worker run 129.502203 + observe 10.704162ms; overlapping read work is separate. The sample is not explained by hash queueing alone.

No awake on sample meets the unchanged ≥1.5× same-condition median AND ≥10ms excess label. Every condition still reports its three slowest on samples. Awake baseline-256 corrupt pair 38 is +36.536%; baseline-16 corrupt pair 14 is +16.592%. Both are off and have no phase attribution.

Awake timing-256 corrupt pair 9 is +14.618% (on 58.447125ms): its same-run checkpoint is 23.059334ms and pipeline 33.660042ms; hash lifecycle is 33.481836ms = queue 1.322044 + worker run 31.455872 + observe 0.703920ms. The initial and awake observations are reported independently, with no unique storage/scheduler cause claimed.

## Cancellation and evidence

Six raw service cancellation events reparse as schema 3 with active partial scan, drained complete hash observations, at most one prefetched read and zero checkpoint attempts. 10 archived before/after checkpoint SHA values equal the current retained files. Rehashed all 1610612736 payload bytes; independent prepare/verify output, durable user_stopped/service_shutdown reason, and both executable hashes agree.

Observed Stop range: 28.641209–31.565042ms; SIGTERM range: 11.134834–12.578917ms. These include probe/waiter overhead and are not guarantees.

Per-matrix complete reports are retained under `tail-<name>/report.md/json`, including `tail-awake-*`. Final JSON binds both rounds, raw SHA inventories, source/binary fingerprints, each worst pair and same-run decompositions.

## Limits

- Initial measurements include confirmed system sleep and remain separate; awake confirmation does not replace them or pool their statistics.
- The unchanged +5% elapsed/CPU median gate applies to new diagnostic default-off baseline cases, not historical serial-to-pipeline CPU results.
- No awake on sample satisfies the fixed slow label; this is absence in a bounded sample, not proof of no tails.
- Off worst pairs have null diagnostics and cannot inherit the phase breakdown of another on run.
- Same-run main phases conserve wall elapsed; worker read and hash lifecycle overlap, and maxima may refer to different jobs.
- No unique disk/OS/Tokio root cause is identified; aggregate clocks cannot retrospectively explain the original +79.22% tail.
- Cancellation latency includes probe HTTP/polling or waiter scheduling; these six observations are not latency bounds.
