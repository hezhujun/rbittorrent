# qB LAN discovery and disconnect diagnosis

## Scope

- Target: `8af620c21cfee06bec32f4b72ec68d92e2125098`.
- Debian rb listener: `192.0.2.214:6882`, user systemd service.
- Production qB: `198.51.100.102:6881`, Docker bridge, qB 5.2.1 / libtorrent 2.0.12.0.
- User confirmed public-address hairpin connections cannot work here. They are not a diagnostic path for this investigation.
- No production code, configuration, task state or deployment was changed in this investigation. Existing qB-to-rb retries were observed passively. Separate bounded control-message probes connected to the target hash without requesting payload.

## Confirmed TCP interoperability failure

Container-local AF_PACKET observation captured two complete plaintext handshakes for the target hash. Only bounded in-memory stream prefixes were retained for decoding; file payload was not written to disk or printed. Per-packet lengths, TCP flags and decoded control-message fields were printed. TCP sequence numbers were used to remove retransmission overlap.

Both sessions negotiated Fast and BEP 10. qB advertised `ut_pex=1`, `ut_metadata=2`, `p=6881`, `reqq=2000`, and `upload_only=1`.

rb sent these extension maps in order:

1. Initial handshake: `m={ut_metadata:1, ut_pex:2}`.
2. TEX advertisement: `m={lt_tex:3}`, with tracker digest.
3. PEX message: wire message ID 20, extension ID 1, length 31.
4. qB immediately sent TCP FIN; rb then closed its side.

Two observed sessions, timestamps in UTC (local time is UTC+8):

| qB source port | Start | qB FIN | rb accepted bytes | Observation |
| --- | --- | --- | --- | --- |
| 41767 | 2026-09-15 16:01:19.725 | 16:01:20.768839 | 114688 | Seven 16 KiB blocks before PEX and disconnect |
| 43899 | 2026-09-15 16:03:20.863 | 16:03:20.908864 | No Piece frame | TEX update and PEX precede Interested/Requests; immediate disconnect |

The first rb journal summary is `lifetime_ms=1042 failed=false accepted_bytes=114688 committed_bytes=0`, with 17 received messages. `failed=false` means this implementation treats clean peer EOF as normal session termination, not that useful download succeeded.

### Matched implementation behavior

- `src/peer/session.rs`, `advertise_tex`: constructs a supplemental handshake containing only `lt_tex`.
- libtorrent v2.0.12 `src/ut_pex.cpp`, `on_extension_handshake`: resets the PEX message index and returns false when `ut_pex` is absent from the supplied `m` dictionary.
- libtorrent v2.0.12 `src/bt_peer_connection.cpp`, `on_extended_handshake`: removes an extension plugin when its callback returns false.
- Subsequent PEX has no accepting plugin; `on_extended` disconnects with `errors::invalid_message`.

Production qB's ordinary Web log does not expose this low-level disconnect alert. The error classification above is derived from matching source behavior and the controlled reproduction, not from a qB alert actually captured.

### Controlled reproduction against production qB

Four separate connections used the same target hash, fresh peer IDs, Have None, Interested and, except for the no-PEX control, a valid empty PEX dictionary. No pieces were requested. The initial three-case run was repeated with the additional no-PEX control and reproduced the same results.

| Case | Result |
| --- | --- |
| Initial extension handshake, then PEX | Connection remained open for the 2-second observation |
| Initial handshake, TEX-only supplemental map, no subsequent PEX | Connection remained open for the 2-second observation |
| Initial handshake, TEX-only supplemental map, then PEX | Peer closed immediately after PEX |
| Initial handshake, supplemental map retaining ut_metadata/ut_pex and adding lt_tex, then PEX | Connection remained open for the 2-second observation |

This establishes the compatibility failure independently of torrent data, requests, claims, disk I/O, NAT and upload scheduling. The 2-second controls are not a sustained-download acceptance test.

BEP 10 explicitly defines supplemental `m` maps as additive. rb's delta is therefore not inherently invalid under the BEP; the observed libtorrent implementation has incompatible replacement/removal behavior. A conservative interoperability repair is for rb to resend the complete currently enabled local extension map with unchanged IDs. The receiver should retain BEP 10 additive semantics, and private torrents must not gain PEX/TEX.

## LSD discovery gap

At 2026-09-15 16:01:03.861903 UTC, qB emitted a target-matching `BT-SEARCH` on container `eth0`:

```text
source=198.51.100.102
destination=239.192.152.143:6771
Port=6881
Infohash=8af620c21cfee06bec32f4b72ec68d92e2125098
```

The 325-second container observation recorded 132 LSD packet observations (including duplicated loopback packets), all from qB's own loopback/container addresses; no rb announcement was observed inside the container during that window.

Host `/proc/net/igmp` showed group `8F98C0EF` (239.192.152.143) only on `ens18`, not on any Docker bridge. Code matches this configuration:

- `TaskManager::lsd_service` passes the peer listener address to `acquire_lsd`.
- The service caches one LSD service per address family.
- `SharedLsdService::bind_shared` passes the listener IP to `LsdSocket4::bind`.
- `LsdSocket4::bind` joins the group once and selects the same outgoing interface. An unspecified listener IP uses the OS-selected default interface; it does not enumerate all interfaces.

Thus qB is announcing the target, but rb does not subscribe/announce on the bridge interface needed for this same-host topology. This is a multi-interface coverage gap, not evidence of an endpoint blacklist. Bridge forwarding/firewall behavior was not separately changed or packet-captured on the host, so membership repair still needs end-to-end verification.

## Other findings and limits

- The earlier MSE rejection remains independent: the responder rejects RC4 absence or any nonempty initial payload with one combined error. It did not cause the captured plaintext sessions to close.
- rb sent Have None in these inbound handshakes despite the running task reporting 89 verified pieces. This deserves a separate route-inventory review; it does not explain the reproduced PEX-dependent disconnect.
- No claim is made that all public peer short sessions share this cause.
- Next repair order: full-map supplemental handshake interoperability with regression coverage and sustained qB payload verification; then multi-interface LSD with explicit interface/private/cancellation boundaries.

## Sources

- https://www.bittorrent.org/beps/bep_0010.html
- https://www.bittorrent.org/beps/bep_0014.html
- https://raw.githubusercontent.com/arvidn/libtorrent/v2.0.12/src/bt_peer_connection.cpp
- https://raw.githubusercontent.com/arvidn/libtorrent/v2.0.12/src/ut_pex.cpp

Local diagnostic scripts: `/tmp/rb-local-capture.py` and `/tmp/rb-qb-extension-probe.py`. These are temporary diagnostic artifacts, not production components.

## Implemented repair and verification

The local repair now advertises metadata/PEX/TEX together in the first confirmed-public download handshake. Metadata acquisition retains its original extension list; private download handshakes retain metadata only. Sessions retain their local extension IDs, metadata size, listen port, tracker digest and upload-only state. Supplemental TEX and upload-only handshakes serialize that complete state. Duplicate upload-only announcements are suppressed. Receive-side additive semantics are unchanged.

Validation:

- Added upload-only metadata preservation regression: failed on the original encoder, passed after the repair.
- Added complete supplemental advertisement regression covering public/private state, extension IDs, metadata size, listen port, tracker digest and duplicate upload-only suppression.
- Updated inbound/outbound TCP handshake expectations to require TEX in the first public download handshake.
- Peer tests: 365 passed, one live test ignored by default. Initial sandbox execution failed on local socket permissions; the network-enabled run passed.
- Full default and integration suite: 1585 passed, 9 ignored, zero failures.
- `CARGO_INCREMENTAL=0 cargo clippy --all-targets -- -D warnings`: passed.
- `cargo fmt --check` and `git diff --check`: passed.

The new opt-in `live_peer_full_advertisement_downloads_verified_piece` test ran against the existing production qB through a temporary loopback-only SSH forward to `198.51.100.102:6881`. It used the actual Rust connection/session implementation, advertised the complete initial map, sent the supplemental TEX handshake and a PEX message, then downloaded target piece 0 with the existing request window and piece assembler.

Result: **16,777,216 bytes in 167.252 seconds**, SHA-1 `1d28e437c6fb02f1d7b29102005e97dc2afa0238`, matching the independent qB pieceHashes API value. The test wrote the verified piece to a temporary file, synced it, read it back and checked SHA-1 again. qB independently reported the Rust peer at `198.51.100.101` with increasing uploaded bytes during the trial. The test connection and temporary SSH forwarding process were closed afterward.

This verifies sustained real qB transfer across the formerly failing TEX/PEX boundary. It does not test production manifest/checkpoint recovery, LSD discovery or the MSE branch. The Debian production rb service was not replaced or restarted, and qB task/configuration state was not changed. No commit or deployment was performed as part of this repair step.
