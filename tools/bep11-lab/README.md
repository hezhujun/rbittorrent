# BEP 11 PEX probe

Run `rbittorrent` for a known torrent, then connect two local mock peers:

```sh
node tools/bep11-lab/pex-probe.mjs <40-character-info-hash>
```

The probe completes the BitTorrent and BEP 10 handshakes on both TCP
connections. It passes only when the first connection receives a `ut_pex`
message on the probe's advertised extension ID `9`, with the second
connection's declared BEP 10 listen port `p=47002` in compact IPv4 `added`.
The operating system's temporary outbound source port must not be propagated.

Use `PEER_HOST` and `PEER_PORT` when rbittorrent is not listening on
`127.0.0.1:6881`. `PEX_TIMEOUT_MS` defaults to 65 seconds so an existing
initial PEX batch may be followed by the probe contact after the one-minute
rate limit. Use a shorter timeout in an isolated two-connection run.
