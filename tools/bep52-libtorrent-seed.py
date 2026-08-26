#!/usr/bin/env python3
"""Create and seed a deterministic hybrid torrent with libtorrent 2.x."""

import hashlib
import json
import pathlib
import signal
import socket
import sys
import time

import libtorrent as lt


root = pathlib.Path(sys.argv[1]).resolve()
name = "bep52-libtorrent-fixture"
relative_file = pathlib.Path(name) / "payload.bin"
source_file = root / relative_file
source_file.parent.mkdir(parents=True, exist_ok=True)

# Seven 16 KiB pieces exercise piece-layer padding and proof geometry.
payload = bytes((index * 37 + 11) % 256 for index in range(6 * 16 * 1024 + 73))
source_file.write_bytes(payload)

storage = lt.file_storage()
storage.add_file(str(relative_file), len(payload))
creator = lt.create_torrent(storage, 16 * 1024)
creator.set_creator("rbittorrent BEP 52 libtorrent interop")
lt.set_piece_hashes(creator, str(root))
torrent_bytes = lt.bencode(creator.generate())
torrent_path = root / "fixture-hybrid.torrent"
torrent_path.write_bytes(torrent_bytes)
torrent_info = lt.torrent_info(torrent_bytes)

probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
probe.bind(("127.0.0.1", 0))
listen_port = probe.getsockname()[1]
probe.close()

session = lt.session(
    {
        "listen_interfaces": f"127.0.0.1:{listen_port}",
        "enable_dht": False,
        "enable_lsd": False,
        "enable_upnp": False,
        "enable_natpmp": False,
        "alert_mask": int(lt.alert.category_t.all_categories),
    }
)
params = lt.add_torrent_params()
params.ti = torrent_info
params.save_path = str(root)
params.flags |= lt.torrent_flags.seed_mode
session.add_torrent(params)

deadline = time.monotonic() + 15
while not session.is_listening() and time.monotonic() < deadline:
    time.sleep(0.05)
if not session.is_listening():
    raise RuntimeError("libtorrent did not open its listener")

magnet = lt.make_magnet_uri(torrent_info)
separator = "&" if "?" in magnet else "?"
magnet = f"{magnet}{separator}x.pe=127.0.0.1:{session.listen_port()}"
print(
    json.dumps(
        {
            "event": "ready",
            "libtorrent": lt.__version__,
            "magnet": magnet,
            "relative_file": str(relative_file),
            "sha256": hashlib.sha256(payload).hexdigest(),
            "size": len(payload),
            "port": session.listen_port(),
            "torrent": str(torrent_path),
        }
    ),
    flush=True,
)

stopping = False


def stop(_signum, _frame):
    global stopping
    stopping = True


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)
while not stopping:
    for alert in session.pop_alerts():
        if isinstance(alert, (lt.peer_connect_alert, lt.peer_disconnected_alert)):
            print(
                json.dumps({"event": type(alert).__name__, "message": str(alert)}),
                flush=True,
            )
    time.sleep(0.1)
