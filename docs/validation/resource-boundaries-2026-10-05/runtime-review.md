# Shared runtime narrow operations

Five installed files are bound by files.json. No Cargo commands were run by this agent.

- plan_next_piece binds selection to current v1/hybrid/v2 metadata, inventory, rarity counts and claims. Session request policy stays in PieceSelection, called synchronously under the original guard. Standalone public planning entry points remain unchanged.
- resume_partial keeps memory lookup and store clone under the existing second lock, followed by original lock-free disk restoration. cache_and_release_claims caches active then prefetched plans only while unfinished, then drains only the session-held claim set; existing partial limits/draining behavior remains in PartialPieceCache.
- PeerParticipation borrows only membership, left and last progress time. Upload mode is derived from left inside this interface. Progress timestamp still precedes clearing snub, including its existing failure ordering. v1 separate-lock membership cleanup remains unchanged; v2 explicit cleanup remains under its original guard. TEX and telemetry cleanup remain later.
- publish_payload / complete_piece_claim / notify_completed_piece stay separate because session counters and held-claim removal occur between them. None means a checkpoint acknowledgement. The piece completion owner consumes these methods in its separately owned files.
- file_manager and claims remain public for compatibility; remaining scheduler partial persistence and snapshot reads are intentionally not migrated. There is no new mutex, await, I/O or runtime-to-session dependency.

Four new tests cover rare-piece claim handoff with retained partial bytes and other-owner claims; plan failure rollback; upload mode/registration cleanup without premature TEX cleanup; and a real payload receipt rejected by shared counter preconditions without partial publication. Existing protocol/endgame/hybrid/v2 tests remain the broad entry-level validation owned by root.
