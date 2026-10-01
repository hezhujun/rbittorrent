{
  "label": "c",
  "samples": 80,
  "warmup_samples": 16,
  "verified_bytes": 13421772800,
  "single_configs_at_least_two_percent": 2,
  "acceptance_passed": false
}
| kind | layout | tasks | piece KiB | before MiB/s | after MiB/s | medians change | paired median | worst pair | CPU median change |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| hybrid | isolated | 1 | 256 | 14.976 | 15.121 | +0.969% | +1.777% | -3.353% | -1.025% |
| hybrid | isolated | 4 | 256 | 21.806 | 21.646 | -0.736% | -1.155% | -2.276% | +0.047% |
| hybrid | shared | 1 | 256 | 14.676 | 15.273 | +4.067% | +3.407% | +0.462% | -2.369% |
| hybrid | shared | 4 | 256 | 16.009 | 15.883 | -0.787% | -0.989% | -2.222% | +2.764% |
| v1 | isolated | 1 | 256 | 14.823 | 15.114 | +1.965% | +2.634% | -2.172% | -3.384% |
| v1 | isolated | 4 | 256 | 21.759 | 21.493 | -1.223% | -1.445% | -2.937% | +1.948% |
| v1 | shared | 1 | 256 | 14.870 | 15.177 | +2.063% | +1.645% | -0.309% | -4.097% |
| v1 | shared | 4 | 256 | 16.000 | 16.182 | +1.137% | +1.143% | -4.342% | -1.591% |
