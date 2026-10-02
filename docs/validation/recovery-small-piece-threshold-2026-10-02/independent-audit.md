# Independent threshold calibration audit

PASS evidence integrity: 300 calibration runs including warmups and 24 smoke runs; 972 raw stages, 5508 retained evidence SHA checks. Production threshold candidate is REJECTED under the predeclared rule; selected_min_kib=null.

At 16KiB, hybrid/single elapsed paired median is 1.0416005747 (+4.1601%), exceeding the 1.03 ceiling despite CPU ratio 0.9063949297 (-9.3605%). Therefore the consecutive prefix is empty. All later sizes were measured as planned and also fail the combined criterion; none are cherry-picked.

| KiB | Case | Paired elapsed change | CPU change | RSS change |
|---:|---|---:|---:|---:|
| 16 | v1/single/complete | -3.20% | -14.26% | -1.19% |
| 16 | v1/multi/complete | -4.20% | -12.59% | -0.34% |
| 16 | hybrid/single/complete | +4.16% | -9.36% | -0.75% |
| 16 | hybrid/multi/complete | -5.34% | -13.02% | -1.57% |
| 16 | v2/single/complete | -2.34% | -12.16% | -1.50% |
| 16 | v2/multi/complete | -5.70% | -13.31% | -0.83% |
| 32 | v1/single/complete | +6.57% | -14.72% | -2.21% |
| 32 | v1/multi/complete | +13.67% | -15.93% | -0.92% |
| 32 | hybrid/single/complete | +8.48% | -15.51% | -0.72% |
| 32 | hybrid/multi/complete | +6.74% | -15.37% | -1.54% |
| 32 | v2/single/complete | +15.34% | -10.16% | -0.98% |
| 32 | v2/multi/complete | +16.48% | -8.51% | -1.33% |
| 64 | v1/single/complete | +41.39% | -10.41% | -1.33% |
| 64 | v1/multi/complete | +44.13% | -12.13% | -1.09% |
| 64 | hybrid/single/complete | +49.84% | -9.51% | -1.26% |
| 64 | hybrid/multi/complete | +45.49% | -11.38% | -2.86% |
| 64 | v2/single/complete | +53.29% | -7.02% | -1.35% |
| 64 | v2/multi/complete | +50.78% | -11.34% | -2.20% |
| 128 | v1/single/complete | +49.29% | -7.64% | -5.23% |
| 128 | v1/multi/complete | +45.90% | -7.72% | -1.69% |
| 128 | hybrid/single/complete | +45.36% | -7.57% | -2.31% |
| 128 | hybrid/multi/complete | +41.14% | -10.23% | -0.55% |
| 128 | v2/single/complete | +37.35% | -7.70% | -1.82% |
| 128 | v2/multi/complete | +36.90% | -9.35% | -2.54% |
| 256 | v1/single/complete | +33.81% | -6.77% | -4.37% |
| 256 | v1/multi/complete | +31.03% | -7.56% | -3.93% |
| 256 | hybrid/single/complete | +39.52% | -1.32% | -2.53% |
| 256 | hybrid/multi/complete | +33.50% | -4.21% | -3.30% |
| 256 | v2/single/complete | +24.87% | -6.42% | -3.91% |
| 256 | v2/multi/complete | +31.99% | -5.44% | -6.26% |

## All slower pairs and anomalies

98 of 120 formal pairs exceed +3% elapsed; 4 have CPU increases; 1 have elapsed ratio below 0.8. Every pair remains in the JSON with its case, order and source directory. No tail was discarded.

Worst 12 paired elapsed ratios:

- calibration-64 hybrid/single/complete pair 8 order before/after: elapsed +192.10%, CPU +13.24%.
- calibration-128 v1/single/complete pair 22 order before/after: elapsed +126.93%, CPU +11.51%.
- calibration-128 hybrid/single/complete pair 18 order before/after: elapsed +76.19%, CPU -4.96%.
- calibration-64 hybrid/multi/complete pair 24 order after/before: elapsed +67.12%, CPU -11.23%.
- calibration-128 hybrid/multi/complete pair 14 order after/before: elapsed +66.54%, CPU -1.50%.
- calibration-128 v2/single/complete pair 25 order after/before: elapsed +63.22%, CPU +2.62%.
- calibration-64 v2/single/complete pair 25 order after/before: elapsed +58.01%, CPU -1.01%.
- calibration-64 v2/single/complete pair 15 order after/before: elapsed +57.57%, CPU -6.56%.
- calibration-128 v1/single/complete pair 27 order after/before: elapsed +54.44%, CPU -6.23%.
- calibration-64 v2/multi/complete pair 11 order before/after: elapsed +53.72%, CPU -16.48%.
- calibration-64 v2/multi/complete pair 26 order after/before: elapsed +52.69%, CPU -10.15%.
- calibration-64 hybrid/single/complete pair 13 order after/before: elapsed +52.68%, CPU -8.75%.

The premeasurement Python select.py naming collision is archived separately and did not create a sample. It was resolved by renaming the orchestration helper; no measurement sample is overwritten or excluded.

## Limits

- Calibration is complete-payload, 64MiB, warm-cache local macOS with four formal pairs per case; no cold-disk, remote host, missing/corrupt or network-throughput claim.
- Formal calibration compares timing off serial-after with timing off pipeline-before; only the 24-run same-candidate off/on smoke supplies serial schema-2 diagnostics.
- Deleted payload SHA cannot be recomputed now; independently executed verifier outputs, source hashes and all retained evidence SHA were checked.
- Selection fails at 16KiB, so no threshold is admitted, no confirmation is required by the decision rule, and no size or slow tail may be removed to rescue this candidate.
- Calibration source was checked against its immutable archive; live repository files may be restored after this rejected experiment.
