# Independent recovery pipeline evidence audit

PASS: 396 planned experiment runs including warmups, 84 smoke runs, six cancellation samples. Main complete improvement >=5%: 6/6; default-off violations: 0.

Reparsed every stage/result/resource and every recorded pair independently; rebuilt the fixed AB/BA schedule, checked source/binary/harness fingerprints, all retention evidence hashes, wall-phase conservation, worker-read sum <= pipeline and worker-hash <= pipeline. Rehashed 1.5 GiB of retained cancellation payload.

| Experiment | Case | Paired elapsed change | CPU change | RSS change |
|---|---|---:|---:|---:|
| main | v1/single/complete | -27.35% | +3.74% | +3.98% |
| main | v1/single/corrupt | -22.02% | +6.42% | +5.68% |
| main | v1/multi/complete | -28.16% | +2.89% | +6.33% |
| main | v1/multi/corrupt | -21.46% | +3.98% | +6.35% |
| main | hybrid/single/complete | -27.19% | +3.22% | +4.03% |
| main | hybrid/single/corrupt | -19.66% | +2.99% | +4.36% |
| main | hybrid/multi/complete | -29.45% | -0.58% | +3.99% |
| main | hybrid/multi/corrupt | -20.39% | +3.19% | +4.72% |
| main | v2/single/complete | -24.72% | +5.07% | +5.12% |
| main | v2/single/corrupt | -25.48% | +5.72% | +4.36% |
| main | v2/multi/complete | -21.58% | +8.92% | +5.76% |
| main | v2/multi/corrupt | -22.86% | +6.66% | +3.94% |
| small | v1/single/complete | +2.93% | +13.92% | +1.12% |
| small | v1/multi/complete | -0.02% | +9.47% | +0.86% |
| small | hybrid/single/complete | +2.03% | +11.64% | +0.34% |
| small | hybrid/multi/complete | -0.90% | +10.54% | +0.08% |
| small | v2/single/complete | +3.13% | +13.38% | +1.04% |
| small | v2/multi/complete | +3.91% | +13.96% | +1.02% |
| cap | v1/single/complete | -19.36% | +2.07% | +18.23% |
| cap | v1/multi/complete | -19.55% | +2.73% | +18.57% |
| cap | hybrid/single/complete | -19.86% | +0.60% | +17.97% |
| cap | hybrid/multi/complete | -20.64% | -0.26% | +17.18% |
| cap | v2/single/complete | -17.13% | +2.95% | +17.84% |
| cap | v2/multi/complete | -14.63% | +4.84% | +17.70% |
| fallback | v1/single/complete | -0.13% | -0.24% | +0.18% |
| fallback | v1/multi/complete | -5.60% | -1.30% | -22.56% |
| fallback | hybrid/single/complete | -7.44% | -6.82% | -22.87% |
| fallback | hybrid/multi/complete | +3.93% | +2.53% | -17.02% |
| fallback | v2/single/complete | +2.14% | +1.49% | -0.06% |
| fallback | v2/multi/complete | -2.81% | -0.40% | -0.52% |
| diagnostics | v1/single/complete | +1.51% | -1.60% | +0.19% |
| diagnostics | v1/single/corrupt | +2.85% | +1.73% | +0.36% |
| diagnostics | v1/multi/complete | +1.98% | +1.48% | +0.55% |
| diagnostics | v1/multi/corrupt | +0.10% | +0.80% | -0.36% |
| diagnostics | hybrid/single/complete | +3.99% | +0.80% | +0.45% |
| diagnostics | hybrid/single/corrupt | -30.40% | +2.38% | +0.98% |
| diagnostics | hybrid/multi/complete | +1.01% | +1.91% | +0.98% |
| diagnostics | hybrid/multi/corrupt | +3.74% | -1.84% | -0.84% |
| diagnostics | v2/single/complete | +0.41% | +0.52% | +0.37% |
| diagnostics | v2/single/corrupt | +2.08% | +4.45% | +1.59% |
| diagnostics | v2/multi/complete | +3.88% | +2.14% | +2.13% |
| diagnostics | v2/multi/corrupt | +6.48% | +3.45% | +0.93% |

Main worst paired tail: hybrid/multi/corrupt pair 41, elapsed +79.22%, CPU +20.82%; it remains in the six-pair group and is not removed. Diagnostics hybrid/single/corrupt median -30.40% includes pair 17 +4.10% and pair 28 -64.90% (AB/BA); v2/multi/corrupt median overhead is +6.48%. These tails and anomalies constrain interpretation.

Diagnostics have only two formal pairs per case. Preserve the unusually negative hybrid/single/corrupt on/off result and positive v2/multi overhead; neither demonstrates an instrumentation speedup or a universal overhead bound. All pairs, including worst tails, are retained in audit JSON.

## Evidence limits

- Deleted benchmark payload SHA cannot be recomputed now; independent verifier logs, manifest declarations and all retention metadata SHA were checked.
- Cancellation before-checkpoint SHA was compared in probe memory but not archived; current checkpoint hashes plus independent verification checked, historical equality relies on probe comparison boolean and audited code.
- Warm-cache local macOS experiment does not establish cold-cache, disk-limited or remote service behavior.
