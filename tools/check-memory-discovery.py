#!/usr/bin/env python3
"""Isolated Linux loopback discovery acceptance: one timer batch, two full batches, shutdown tail."""
import collections
import ctypes
import http.client
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time


def reserve(kind):
    with socket.socket(socket.AF_INET, kind) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def check(binary, low):
    with tempfile.TemporaryDirectory(prefix="rb-observe-") as directory:
        root = Path(directory)
        port, udp = reserve(socket.SOCK_STREAM), reserve(socket.SOCK_DGRAM)
        env = {"PATH": "/usr/bin:/bin", "RUST_LOG": "rbittorrent::memory_budget=info"}
        if low:
            env["RBITTORRENT_LOW_MEMORY"] = "1"
        args = [str(Path(binary).resolve()), "--listen", f"127.0.0.1:{port}",
                "--download-directory", directory, "--dht-listen", f"127.0.0.1:{udp}",
                "--dht-bootstrap", "127.0.0.1:9"]

        def call(method, path, body=None):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            try:
                conn.request(method, "/api/v1/" + path, None if body is None else json.dumps(body),
                             {"Content-Type": "application/json"})
                response = conn.getresponse()
                response.read()
                assert response.status in (200, 204), (path, response.status)
            finally:
                conn.close()

        db = root / ".rbittorrent/discovery.sqlite"

        def counts():
            with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=2) as conn:
                return dict(conn.execute("SELECT id,observations FROM torrents"))

        def wait_for(expected):
            end = time.monotonic() + 4
            while time.monotonic() < end:
                if counts() == expected:
                    return
                time.sleep(.02)
            raise RuntimeError("discovery count mismatch")

        with (root / "log").open("wb") as log, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            child = subprocess.Popen(args, env=env, cwd=root, stderr=log, stdout=log)
            fd = None
            try:
                for _ in range(250):
                    assert child.poll() is None
                    try:
                        call("GET", "health")
                        break
                    except OSError:
                        time.sleep(.05)
                call("PUT", "settings/collector", {"dhtSniff": True})
                call("POST", "collector/start", {})
                time.sleep(.25)
                libc = ctypes.CDLL(None, use_errno=True)
                fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
                assert fd >= 0 and libc.inotify_add_watch(fd, os.fsencode(db.parent), 0x300) >= 0
                sock.settimeout(3)
                expected = collections.Counter()

                def send(i):
                    key = bytes([1 + i % 7]) * 20
                    txn = i.to_bytes(2, "big")
                    msg = (b"d1:ad2:id20:" + b"z" * 20 + b"9:info_hash20:" + key
                           + b"e1:q9:get_peers1:t2:" + txn + b"1:y1:qe")
                    sock.sendto(msg, ("127.0.0.1", udp))
                    assert b"1:t2:" + txn in sock.recv(4096)
                    expected[key.hex()] += 1

                started = time.monotonic()
                send(0)
                wait_for(expected)
                first_ms = round(1000 * (time.monotonic() - started))
                if low:
                    assert 400 <= first_ms < 3000, first_ms
                for i in range(1, 201):
                    send(i)
                wait_for(expected)
                for i in range(201, 214):
                    send(i)
                time.sleep(.08)
                if low:
                    assert sum(counts().values()) == 201
                child.send_signal(signal.SIGINT)
                assert child.wait(timeout=20) == 0
                assert counts() == expected
                journals = 0
                while True:
                    try:
                        events = os.read(fd, 65536)
                    except BlockingIOError:
                        break
                    pos = 0
                    while pos < len(events):
                        _, mask, _, length = struct.unpack_from("iIII", events, pos)
                        pos += 16
                        assert not mask & 0x4000
                        name = events[pos:pos + length].rstrip(b"\0")
                        pos += length
                        journals += int(mask == 0x100 and name == b"discovery.sqlite-journal")
                if low:
                    assert 4 <= journals <= 6, journals
                    assert "low-memory service sample" in (root / "log").read_text()
                else:
                    assert journals >= 214, journals
                return dict(events=sum(expected.values()), hashes=len(expected), first_ms=first_ms,
                            journal_creates=journals, tail=13, low_memory=low)
            finally:
                if fd is not None:
                    os.close(fd)
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=20)


if __name__ == "__main__":
    print(json.dumps(check(sys.argv[1], sys.argv[2] == "low")))
