#!/bin/bash
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
cd /home/user/rbittorrent
common=(--before-binary /tmp/rb-v1-batch-before-binary --before-source-root /tmp/rb-v1-batch-reference-20261001 --after-binary /tmp/rb-v1-batch-after-binary --after-source-root /home/user/rbittorrent --kinds v1,hybrid --piece-kib 256 --warmups 1 --repetitions 4)
python3 -B tools/download-baseline/compare.py "${common[@]}" --output /tmp/rb-v1-batch-main-20261001 --storage-layouts isolated,shared --tasks 1,4 --mib 64 --checkpoint-timing off > /tmp/rb-v1-batch-main.log 2>&1
python3 -B tools/download-baseline/compare.py "${common[@]}" --output /tmp/rb-v1-batch-long-20261001 --storage-layouts shared --tasks 1 --mib 256 --checkpoint-timing off > /tmp/rb-v1-batch-long.log 2>&1
python3 -B tools/download-baseline/compare.py "${common[@]}" --output /tmp/rb-v1-batch-diagnostic-20261001 --storage-layouts shared --tasks 1 --mib 64 --checkpoint-timing on > /tmp/rb-v1-batch-diagnostic.log 2>&1
