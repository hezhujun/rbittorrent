# Recovery pipeline validation evidence

See [the report](../../recovery-pipeline-2026-10-02.md) for acceptance and limitations.

- `raw-evidence.tar.xz`: immutable plan, build/test commands and logs (including failures), candidate source snapshot, all 480 sample stage outputs/resources/fixture metadata and cleanup manifests, six cancellation samples, raw pair ratios and independent audit scripts.
- `archive-integrity.json`: SHA256, sizes and verified archive member count; `archive-manifest.json` inside the archive identifies every retained file by size/SHA256.
- `audit-independent.md` and `.json`: independent reconstruction of schedule, source/binary identity, statistics, timings, retained metadata and remaining cancellation payload.
- `gate-review.json`: descriptive root review; the independent audit does not rely on its gate decision.
- `implementation-review.md` and `tracker-retest-review.md`: ownership review and initial full-test failure/retest limitations.

Payload files and executable binaries are omitted. Successful measurement payloads were explicitly discarded only after independent pair verification; their exact paths, declared hashes confirmed by verify, metadata hashes and deletion records remain. Six cancellation payloads (1.5 GiB) were rehashed by the auditor and remain in the local temporary directory only. Cancellation before-checkpoint hashes were checked in memory but not archived: historical equality relies on the probe assertion, not an independently recomputable before/after manifest.
