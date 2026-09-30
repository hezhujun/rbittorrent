#!/bin/bash
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
cd /home/user/rbittorrent
python3 -B tools/download-baseline/run.py --binary /tmp/rb-v1-lock-after-binary --output /tmp/rb-v1-lock-smoke-on-20260930 --kinds v1,hybrid,v2 --storage-layouts isolated,shared --tasks 1,4 --mib 1 --piece-kib 256 --checkpoint-timing on --warmups 0 --repetitions 1 > /tmp/rb-v1-lock-smoke-on.log 2>&1
python3 -B tools/download-baseline/compare.py --before-binary /tmp/rb-v1-lock-before-binary --before-source-root /tmp/rb-v1-lock-reference-20260930 --after-binary /tmp/rb-v1-lock-after-binary --after-source-root /home/user/rbittorrent --output /tmp/rb-v1-lock-smoke-off-20260930 --kinds v1,hybrid --storage-layouts isolated,shared --tasks 1,4 --mib 1 --piece-kib 256 --checkpoint-timing off --warmups 0 --repetitions 2 > /tmp/rb-v1-lock-smoke-off.log 2>&1
