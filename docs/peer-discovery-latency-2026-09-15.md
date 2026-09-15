# Peer discovery latency improvements (2026-09-15)

## Scope

Four incremental fixes following the rb/qB comparison for
`8af620c21cfee06bec32f4b72ec68d92e2125098`. These address candidate discovery
and startup scheduling, not remote unchoke policy or guaranteed payload speed.
Production downloads and qB task state were not changed during implementation.

## Changes

1. DHT response peers stream into the ordinary candidate queue before the lookup
   and announce round completes. Both address families share a bounded 256-entry
   stream; the download forwarder filters endpoints and deduplicates up to 4096
   per round. Cache persistence stays after discovery and no longer delays the
   first peer. Existing non-streaming callers keep their aggregate result API.
2. IPv4 and IPv6 iterative `get_peers` each use a three-request sliding window.
   Responses refill the window without waiting for the nearest silent node.
   XOR-distance shortlist selection and token ownership remain unchanged.
   Dropping the lookup drops its pending futures; no per-request detached tasks
   are introduced by the sliding window.
3. The service's lazy shared DHT pool restores verified routing hints using
   `find_node`, in parallel with normal bootstrap. IPv4/IPv6 hints are interleaved;
   old cached node IDs are not trusted. Restore is limited to ten seconds, three requests at a time, 512
   routes per family and a 1 MiB input file check. Verified routes are persisted
   after restore, on bootstrap readiness and every 60 seconds; empty live tables
   do not overwrite previous hints. The cache worker is aborted with the last
   shared lease. IPv6 discovery now also uses the live routing table when there
   are no configured seeds. An initial empty download lookup may retry once on
   routing readiness, with a five-second minimum from round start; later rounds
   keep their normal interval. The interval is anchored before cache I/O.
4. Peer-cache normalization always stably sorts recent successful endpoints
   first, even below capacity. Equal timestamps and unknown peers retain order.
   Candidate leases, new-before-retry fairness, endpoint filtering, private
   isolation, cache identity clearing and retry cooldowns are unchanged.

## Verification

- Red/green regressions reproduced delayed delivery behind announce, serial
  lookup head-of-line blocking, and below-capacity cache ordering.
- Local UDP tests verify early peer delivery, the three-request ceiling and
  refill, live IPv6 routing, token/announce compatibility and shared ownership.
- Paused-time test verifies one readiness retry, its five-second floor, and the
  subsequent normal 60-second wait.
- Cache tests verify responder identity revalidation, persistence/reacquisition,
  malformed-cache fallback, immediate cancellation of in-flight validation,
  IPv6 progress despite silent IPv4 hints, and preservation of warm hints on an
  empty table.
- The service collector test still expected pending metadata in the public list
  after the earlier ready-only filter change. It now checks internal collection
  through `detail` and asserts the public list remains empty. No production
  filtering was relaxed.
- DHT targeted suite: 216 passed before final test strengthening.
- Peer-cache targeted suite: 9 passed.
- Final `CARGO_INCREMENTAL=0 cargo test --quiet`: 1583 passed, 8 ignored, zero
  failures, including 1421 library tests, 78 service tests and all default
  integration tests. Ignored external tests were not run.
- Final `CARGO_INCREMENTAL=0 cargo clippy --all-targets -- -D warnings`,
  `cargo fmt --check` and `git diff --check`: passed.
- An intermediate full build ran out of disk space. `cargo clean -p rbittorrent`
  removed generated project build artifacts; the final run disabled incremental
  cache and completed successfully. No source, dependency cache or download
  payload was deleted.

## Boundaries

No claim of measured public-swarm speedup or superiority over qB. Previously rb
already knew the main supplier before that peer began sending payload; that
delay cannot be explained solely by discovery. Cache success timestamps still
mean successful connections, not proven throughput. Productive-peer scoring,
connection-slot replacement and uTP FIN compatibility are separate work.

The existing protocol/private gates decide when DHT is permitted. This change
does not enable the collector or expose unknown/private magnet hashes to DHT.
No service deployment or commit was performed as part of this implementation.
