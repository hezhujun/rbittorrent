# Debian deployment and established peer cases

## Deployment

- Source: `2e44d73`, including extension advertisement fix `16c2213`.
- Build: Debian release, locked/offline, successful in 3m02s.
- Activated: 2026-09-15 16:51:05 UTC (2026-09-16 00:51:05 Asia/Shanghai).
- Installed binary SHA-256: `07d9c5f52158686125ef0c83b29d07281ce4d833326023e488a394cba1f6e009`.
- Binary: `/home/user/.local/opt/rbittorrent/rbittorrent-service`.
- Backup: `/home/user/.local/opt/rbittorrent/backup-2e44d73-x6teyd1w`.
- Backup includes old binary and stopped-state recovery files/metadata; deployment audit is `deployment.json` in that directory.
- API health OK, Web HTTP 200, both user services active. Debug retained (`rbittorrent=debug,rbittorrent_service=debug`).
- Stop-reason state compared equal before/after; user-stopped tasks were not resumed. Authentication, data paths and ports unchanged.

## Scope and evidence limits

Analyze old PID 1669225 first; new PID 2183103 is supplementary evidence. Connection timeouts and unreachable endpoints are excluded from the cases below. Transport establishment alone is distinguished from a complete BT handshake and from payload exchange. Generic session debug messages without endpoint/hash cannot safely be attributed from timestamp adjacency alone.

### 1. Immediate TCP reset after a valid BT handshake

Old log: 2026-09-15 16:38:55.617993 UTC, `203.0.113.50:20011`, TCP session lifetime 1 ms, accepted/committed bytes 0, read failed with ECONNRESET.

Two independent probes received a complete 68-byte handshake matching target `8af620c21cfee06bec32f4b72ec68d92e2125098`, then a reset. One advertised normal capabilities; the other used all-zero reserved bytes. Neither sent any extension message, Interested or Request after the handshake. Remote peer ID prefix was `e5-9ca1-`.

Conclusion: this endpoint's reset can happen before extension exchange and is not caused by our supplemental TEX/PEX advertisement. Remote policy or implementation remains unknown; this is not proof about every similar endpoint or client.

### 2. uTP stream ends inside a peer message

Old endpoint `203.0.113.39:59435` (observed ID prefix `-qB5230-`):

- 16:46:49.124787 UTC: lifetime 1797 ms, zero accepted bytes, frame ended before declared length.
- 16:47:56.888862 UTC: lifetime 3497 ms, same error and zero accepted bytes. Transport establishment was logged at 16:47:52.052533 UTC.

The error originates in `PeerSession::read_more_of_current_frame`: the stream returned zero with a nonempty receive buffer. It does not identify the message type or the missing byte count; it also does not itself prove whether the peer sent a truncated frame or the transport lost buffered data.

A bounded diagnostic connection reproduced a valid BT handshake followed by clean remote FIN, but not frame truncation. Observed DATA sequence 2469 was followed by FIN 2470 without a sequence gap in that short sample. This older diagnostic binary sends no download requests and is not a production test of the new extension fix.

New production version also recorded truncation at 16:51:50.514639 UTC from `203.0.113.27:28175` (`-qB5230-`): lifetime 27231 ms, accepted 5,603,328 bytes, committed 0. Thus receiving payload works in this case, but it ends before completing a piece. This remains unresolved and warrants production packet/frame evidence; neither remote fault nor an rb uTP defect is established.

### 3. FIN outside receive window

Old log at 16:45:54.178799 UTC: `203.0.113.28:28014` terminated with `uTP FIN packet is outside the 1024-packet receive window`. This is a transport failure, not a connection timeout; the available nearby log does not establish that a full BT session had begun.

Four bounded uTP probes alternating this endpoint and the endpoint above did not reproduce an invalid FIN. Observed valid sequences included DATA 30238..30240 followed by FIN 30241, and DATA 12509..12511 followed by FIN 12512. The production error lacks sequence/ack/connection-state fields, so stale traffic, remote sequencing and local state handling cannot yet be distinguished. Do not relax the receive-window validation solely from this error string.

## Follow-up priority

Capture the real partial-data supplier first: correlate endpoint, connection ID, DATA/FIN sequence continuity, delivered bytes and incomplete BT frame length. For invalid FIN, record incoming sequence, current ack, connection phase and existing EOF sequence. These distinguish a remote early close from local delivery/state errors without discarding protocol validation. No speculative protocol changes were made in this deployment turn.

Local diagnostic scripts: `/tmp/rb-established-cases.py`, `/tmp/rb-tcp-cases.py`, `/tmp/rb-run-current-fin-probes.py`. Remote uTP probe evidence: `/home/user/rb-established-probes-24t4dqxq`. Temporary diagnostic paths are not durable repository fixtures.

## Follow-up investigation

### TCP reset: unknown-hash control

Independent TCP probes to `203.0.113.50:20011` and `:20065` each generated a fresh random 20-byte hash. Both received a complete matching BT handshake, then ECONNRESET without sending further peer messages. Prefixes were `e5-9ca1-` and `78-86b3-`. Target-hash attempts during this particular matrix timed out before TCP establishment and are excluded; target-hash successful-handshake/reset evidence comes from the earlier probes.

This demonstrates that matching the requested hash in the handshake is not evidence that these endpoints possess the torrent. It does not establish the operator's purpose. `persist_peer_before_delivery` in `src/lifecycle.rs` currently records a successful peer after handshake/setup, before valid block receipt; separating connection success from useful supply is a future scheduling improvement, not part of this diagnostic patch.

### Piece truncation: captured on the production socket

At 2026-09-15 17:03:44.796 UTC the production client opened uTP to `203.0.113.27:28175`, receive connection ID 57371. A read-only host-network diagnostic container observed `ens18`, filtering the selected endpoints and local UDP 6882. It stored packet headers, lengths and reconstructed frame counts, not payload contents.

The incoming DATA sequence was continuous from 60685 through 60709. The last frame was Piece (ID 7), declaring a 16,393-byte body, with only 10,573 bytes including its four-byte length prefix received. The remaining 5,824 bytes never appeared before incoming empty FIN sequence 60710 at 17:03:46.778 UTC. No DATA sequence gap or pending out-of-order packet remained. rb acknowledged FIN 60710 and logged the matching truncated-frame error, zero accepted blocks and 1409 ms session lifetime.

For this captured connection, the byte stream is already truncated on the wire; this is not rb dropping an otherwise complete Piece frame. Why the remote side closes is still unknown, and the first capture does not decode our request details. The second capture decodes request/control headers, but did not reproduce this supplier's partial frame; it reported 797 capture-socket drops over 91,063 observed packets, so it must not be presented as a globally lossless trace. First-capture sequence continuity is established for the specific connection, not for all traffic.

Local evidence: `/tmp/rb-passive-utp-results.jsonl` and `/tmp/rb-passive-utp-frames.jsonl`. The parser keeps payload transiently in memory and discards it after extracting frame headers/counts. Temporary containers exit and remove themselves after 180/300 seconds.

### FIN window: wider history and current-library probes

The earlier single sample was not the whole history. Before 16:45:54 UTC, the same FIN-window error also affected `203.0.113.45:57570`, `203.0.113.46:15445`, `203.0.113.39:59435` and `203.0.113.27:28175`. These records lack sequence context and cannot establish a root cause.

Six probes built against `2e44d73` (two each for 203.0.113.28, 203.0.113.27 and 203.0.113.39) all established uTP but received legal remote FIN. Four ended before a BT handshake; two got a BT handshake and Have All before close. None reached Unchoke or sent a download Request, despite the probe being prepared to request at most the first 256 KiB. Therefore these are closure/FIN controls, not successful download trials. Evidence: `/home/user/rb-session-probes-gwqpvh4m`.

The old and new deployed baselines have identical `src/utp.rs`. New diagnostics add FIN connection ID, incoming sequence/ACK, current receive ACK, next send sequence, phase, EOF sequence, queued-packet count and FIN payload length on rejection. Existing validation is preserved. Half-frame errors add only buffer length, declared body length and message ID while retaining UnexpectedEof. This makes future observations actionable without guessing a protocol fix.

Protocol reference: [BEP 29](https://www.bittorrent.org/beps/bep_0029.html), sequence-number and FIN sections. FIN bounds the final packet sequence; missing preceding packets must be delivered before EOF.

### Diagnostic verification

- New EOF and FIN-context regressions failed before implementation as expected.
- Session-focused tests: 68 passed. uTP tests: 134 passed. Strict Clippy passed.
- One initial broad test filter also selected a DHT socket test denied by the sandbox; subsequent socket-dependent validation used permitted execution.
- Full default/integration regression: 1587 passed, 9 ignored, zero failures. `cargo fmt` and `git diff --check` passed.

### Diagnostic deployment and acceptance

- Base commit `2e44d73` plus the uncommitted FIN/frame-context patch in `src/utp.rs` and `src/peer/session.rs`; this is not a clean-commit deployment.
- Activated 2026-09-15 17:19:20 UTC; PID 2194416.
- Binary SHA-256: `8bcf95224d503a9c7c1e4a520305666c88804762f80c5a8bda359b8ae2678b3d`.
- Rollback backup: `/home/user/.local/opt/rbittorrent/backup-peer-context-dzd0jfud`.
- API health OK, Web HTTP 200, both services active, debug retained, manual-stop records equal before/after.
- Before this diagnostic restart, verified pieces had increased from 89 to 99 for target 8af and 1153 to 1167 for cc50 since the earlier deployment. This does not attribute progress to any particular peer or diagnostic change.
- At 17:19:45.762034 UTC the new error context appeared in a real session: `203.0.113.27:28175`, 2,408,448 accepted bytes, incomplete Piece with buffered 15,253 bytes and declared body 16,393 bytes (1,144 bytes short including prefix). Another peer `203.0.113.49:54432` reported buffered 3,788 bytes for the same declared Piece length. These logs verify diagnostic observability, not a repaired download path.
- Five additional random-hash uTP controls (the five historical FIN-window endpoints) all closed before a BT handshake with legal FIN. They did not echo unknown hashes like the TCP control endpoints. Evidence: `/home/user/rb-random-utp-22ep5o4g`. No Interested or Request was sent for these unknown hashes.
- FIN-window root cause remains unconfirmed. Future occurrence will include local receive state and packet sequence; do not claim this instrumentation fixes the underlying issue.

### Second production truncation with request and delivery correlation

The final 180-second capture (`/tmp/rb-peer-context-capture.jsonl`) caught another complete connection to `203.0.113.27:28175`, receive ID 44409, ending at 17:23:18.334 UTC:

- The peer advertised Allowed Fast pieces 266, 258 and 144. All 52 observed Requests targeted piece 266, used aligned 16,384-byte blocks, and stayed within its 16 MiB piece bounds. They started at offset 2,408,448, matching the preceding session's accepted bytes and demonstrating partial-piece continuation.
- The peer sent Unchoke at 17:23:14.532 and Choke at 17:23:16.114. Piece 266 remained Allowed Fast. No claim is made here about remote queue policy or the exact reason for closure.
- Incoming sequence continuity ended at DATA 44844 followed by empty FIN 44845. Independent reconstruction produced exactly 18 complete Piece frames, 294,912 payload bytes, and an incomplete Piece buffered at 8,449 bytes with declared body length 16,393.
- Production logged exactly 294,912 accepted bytes and the same 8,449/16,393 frame lengths. Thus all complete captured blocks reached the session, and the remaining 7,948 missing bytes are absent from the wire stream before FIN, not dropped between the uTP driver and peer parser.
- The capture socket reported 280 drops among 47,768 observed packets across the capture interval. The specific reconstructed connection had continuous sequences and matched production byte counts; do not generalize that to a globally lossless capture.
- No FIN-window failure occurred in this final window. Earlier `203.0.113.28` history now confirms uTP establishment at 16:45:45.095772, then a FIN-window failure at 16:45:54.178799 in outbound setup, before transfer to a running peer session.

Remaining work is the remote close trigger and the real FIN-window sequence mismatch. The current patch provides diagnostics, not a speculative protocol or scheduling fix. Temporary captures/probes have ended; the installed service keeps its normal debug logging with the added bounded failure context.
