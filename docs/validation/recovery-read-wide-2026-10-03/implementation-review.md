# Blocking recovery read implementation review

Static result: **no_blocker_in_static_review**. Base `cef68672a3d167bc7d94bc16c52391bf01981c6b`. Source digests and six structural checks are recorded in implementation-review.json.

Restored after a report filename collision; the tests agent report remains separately preserved as tests-independent-review.md/json. Only the reviewer report files were written; repository source remains frozen.

The file-manager change is limited to module registration and delegation from the two private recovery readers. Code outside those wrappers is byte-for-byte unchanged; public reads, serial fallback, pre-scan path/type/size/identity checks and checkpoints are preserved. Pipeline admission, hash scheduling and cancellation code are also unchanged.

Geometry and read behavior reviewed:

- **v1 single tail**: Admits only length - (piece_count-1)*piece_length in 1..=piece_length, checked without under/overflow. New single plan uses that identical final length and index*piece_length. Example 2*P+123 is P,P,123; each <=2MiB.
- **v1 cross-file**: Existing fixture files A=2*P+123, B=2*P-123 without padding. Piece 2 reads A offset2P length123 then B offset0 lengthP-123 into one buffer. Piece3 reads B offsetP-123 lengthP. Open/seek/read order and complete-chunk byte accounting remain unchanged.
- **hybrid padding and last piece**: Same A, then padding P-123, then B. Piece2 reads A length123 and leaves P-123 pre-zeroed bytes without opening padding. Piece3 reads B lengthP; last piece4 reads B offsetP lengthP-123. Total logical length5P-123; final tailP-123 satisfies admission. Every piece retains one allocation without a final to_vec copy.
- **pure v2 independent file tails**: Unchanged piece_location computes min(file.length-offset,P). A yields P,P,123; B yields P,P-123, with no physical read of hash padding. Existing v2 verifier applies its original Merkle rules. std reader uses the returned path/offset/length verbatim.
- **supplied map oversized/overflow**: Unchanged admission checked-sums every supplied cache value and requires <=piece_length<=2MiB; [P,P] and [u64::MAX,1] cannot enter new reader. Checked declared total/piece-count geometry also rejects zero/negative lengths, inconsistent tails, and total overflow. These inputs retain old serial path.
- **supplied map smaller/empty/zero chunk**: Admission remains a buffer cap, not map validity validation. Smaller/empty/all-padding values retain old outcomes; piece allocation is exactly cached sum, padding advances pre-zeroed bytes, no third payload buffer. Zero-length file chunks retain their original open/seek/read_exact(0) attempts. Metadata count is not bounded by payload bytes.
- **supplied map invalid late index**: Owned plan inserts an Error sentinel at the corresponding chunk and stops preparing later chunks. Worker allocates original total first, then processes earlier chunks; missing/short earlier I/O retains priority, and successful prefix opens/reads/bytes are retained before later fatal index error. A missing map entry preserves fatal piece-index error.

Single/v2 opens and seeks before allocation; multi allocates once before its first chunk. std handles close before the worker timing is sealed. Exact-read failures retain original error kind and successful prefix counters; only fully completed chunks add bytes. The owner still merges issued prefetch before processing current hash error/cancellation and is solely responsible for publishing verification state.

Schema4 emits blocking_piece/serial plus six read fields. Read preparation precedes submission; worker phases are nested inside read_run; observation freezes at read await return, before hooks or the enclosing hash/read join can delay it. Complete read joins count even on I/O error; JoinError does not manufacture clocks. Off clock expressions are lazy and aggregates stay in optional Active.

The run/cancel schema4 parser constraints were independently read and match these definitions. No parser execution was performed.

Limits:

- This is a static implementation review, not a compilation, test result, or performance result. Root owns those validations.
- The <=4MiB bound describes at most two scanner payload Vec allocations for admitted pieces. Per-piece owned path/chunk metadata, full metainfo, Tokio/runtime internals and total RSS are outside this bound.
- Per-piece plans copy metadata paths/chunks and preserve the existing lazy full map. No cross-piece file descriptor or filesystem identity cache is introduced.
- Cooperative Stop/SIGTERM waits for the issued read job and hash. Arbitrary external future drop cannot synchronously join blocking work; a remaining worker has only owned read paths/buffers/immutable data and cannot publish state or write payload/checkpoints.
- Blocking filesystem calls may wait on the filesystem; this change adds no syscall timeout. Existing pre-scan path/type/length checks remain, but no new TOCTOU or device-failure guarantee is claimed.
- Direct private read helpers assume production pipeline admission; malformed public geometry is routed by the unchanged scan admission before these helpers.
- Schema4 worker open/seek/read timings exclude prior Tokio per-operation scheduling. They are not directly comparable with schema3 phase values and are not pure CPU/syscall timings. New queue/observe include submission/cleanup/dispatch/poll overhead.
- The existing generic hash diagnostic tests and new reader tests are maintained by pipeline_tests; this reviewer did not execute them.

Owned-file rustfmt and git diff --check passed before freeze. Compilation, full behavior tests and the preregistered release matrix remain the root agent’s acceptance work.
