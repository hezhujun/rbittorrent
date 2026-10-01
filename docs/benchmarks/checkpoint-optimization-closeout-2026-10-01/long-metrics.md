{
  "label": "final-long",
  "samples": 30,
  "warmup_samples": 6,
  "verified_bytes": 8053063680,
  "acceptance_passed": true
}
| kind | layout | tasks | piece KiB | before MiB/s | after MiB/s | medians change | paired median | worst pair | CPU median change |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| hybrid | shared | 1 | 256 | 13.712 | 14.238 | +3.838% | +3.838% | -1.907% | -8.112% |
| v1 | shared | 1 | 256 | 13.883 | 13.966 | +0.600% | +0.445% | -9.078% | -2.605% |
| v2 | shared | 1 | 256 | 21.158 | 21.510 | +1.663% | +1.680% | -1.534% | -2.809% |
