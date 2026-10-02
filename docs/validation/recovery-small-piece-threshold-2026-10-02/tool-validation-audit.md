# Independent tool cancellation validation

PASS: six real cancellation samples on restored 0790e07 production. Verified 150 production/harness source hashes against Git; the production/harness diff is empty. Independently rehashed 1610612736 payload bytes (1.5 GiB) and 10 checkpoints. Every archived before SHA equals the archived after SHA and the currently retained file SHA.

Every raw recovery event identifies a partial active pipeline scan, zero checkpoint attempts/writes, a conserved wall-time partition, bounded unclassified prefetch and valid worker-time containment. Durable Stop/SIGTERM reasons and independent prepare/verify outputs agree. Service and fixture binary SHA match retained build provenance.

| Kind | Action | Read / Total | Classified | Observed terminal latency (ms) |
|---|---|---:|---:|---:|
| v1 | stop | 1158 / 16384 | 1157 | 33.188 |
| v1 | sigterm | 854 / 16384 | 853 | 17.958 |
| hybrid | stop | 1335 / 16384 | 1334 | 32.372 |
| hybrid | sigterm | 865 / 16384 | 864 | 11.106 |
| v2 | stop | 1721 / 16384 | 1720 | 33.080 |
| v2 | sigterm | 1215 / 16384 | 1214 | 15.394 |

## Scope and limits

- This validates the enhanced tool on restored 0790e07 production, not the rejected 512KiB-threshold candidate.
- Archived before/after digests are independently compared to each other and to retained current files. The historical before bytes themselves are not retained, so their origin also relies on the reviewed pre-service snapshot code.
- All six samples are warm local complete 256MiB fixtures with 16KiB pieces, 50ms delay and pipeline_min_kib=1; latency observations are not worst-case bounds.
