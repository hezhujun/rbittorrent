#!/bin/bash
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
cd /home/user/rbittorrent
common=(--before-binary /tmp/rb-v1-lock-before-binary --before-source-root /tmp/rb-v1-lock-reference-20260930 --after-binary /tmp/rb-v1-lock-after-binary --after-source-root /home/user/rbittorrent --kinds v1,hybrid --storage-layouts shared --tasks 1 --piece-kib 256 --warmups 1)
python3 -B tools/download-baseline/compare.py "${common[@]}" --output /tmp/rb-v1-review-main-20261001 --mib 64 --checkpoint-timing off --repetitions 8 > /tmp/rb-v1-review-main.log 2>&1
python3 -B tools/download-baseline/compare.py "${common[@]}" --output /tmp/rb-v1-review-long-20261001 --mib 256 --checkpoint-timing off --repetitions 4 > /tmp/rb-v1-review-long.log 2>&1
python3 -B tools/download-baseline/compare.py "${common[@]}" --output /tmp/rb-v1-review-diagnostic-20261001 --mib 64 --checkpoint-timing on --repetitions 4 > /tmp/rb-v1-review-diagnostic.log 2>&1
