#!/bin/bash
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
cd /home/user/rbittorrent
common=(--before-binary /tmp/rb-v1-lock-before-binary --before-source-root /tmp/rb-v1-lock-reference-20260930 --after-binary /tmp/rb-v1-lock-after-binary --after-source-root /home/user/rbittorrent)
python3 -B tools/download-baseline/compare.py "${common[@]}" --output /tmp/rb-v1-lock-main-20260930 --kinds v1,hybrid --storage-layouts isolated,shared --tasks 1,4 --mib 64 --piece-kib 256 --checkpoint-timing off --warmups 1 --repetitions 4 > /tmp/rb-v1-lock-main.log 2>&1
python3 -B tools/download-baseline/compare.py "${common[@]}" --output /tmp/rb-v1-lock-diagnostic-20260930 --kinds v1,hybrid --storage-layouts isolated,shared --tasks 4 --mib 32 --piece-kib 256 --checkpoint-timing on --warmups 1 --repetitions 2 > /tmp/rb-v1-lock-diagnostic.log 2>&1
