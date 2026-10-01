#!/bin/bash
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
cd /home/user/rbittorrent
common=(--before-binary /tmp/rb-v1-lock-before-binary --before-source-root /tmp/rb-v1-lock-reference-20260930 --after-binary /tmp/rb-v1-batch-after-binary --after-source-root /home/user/rbittorrent --kinds v1,hybrid --storage-layouts shared --tasks 1 --mib 64 --piece-kib 256 --warmups 1 --repetitions 6)
python3 -B tools/download-baseline/compare.py "${common[@]}" --output /tmp/rb-write-latency-off-20261001 --checkpoint-timing off > /tmp/rb-write-latency-off.log 2>&1
python3 -B tools/download-baseline/compare.py "${common[@]}" --output /tmp/rb-write-latency-on-20261001 --checkpoint-timing on > /tmp/rb-write-latency-on.log 2>&1
