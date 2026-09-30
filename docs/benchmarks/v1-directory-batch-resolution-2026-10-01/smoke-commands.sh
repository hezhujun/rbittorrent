#!/bin/bash
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
cd /home/user/rbittorrent
python3 -B tools/download-baseline/run.py --binary /tmp/rb-v1-batch-after-binary --output /tmp/rb-v1-batch-smoke-on-20261001 --kinds v1,hybrid --storage-layouts isolated,shared --tasks 1,4 --mib 1 --piece-kib 256 --checkpoint-timing on --warmups 0 --repetitions 1 > /tmp/rb-v1-batch-smoke-on.log 2>&1
python3 -B tools/download-baseline/compare.py --before-binary /tmp/rb-v1-batch-before-binary --before-source-root /tmp/rb-v1-batch-reference-20261001 --after-binary /tmp/rb-v1-batch-after-binary --after-source-root /home/user/rbittorrent --output /tmp/rb-v1-batch-smoke-off-20261001 --kinds v1,hybrid --storage-layouts shared --tasks 1,4 --mib 1 --piece-kib 256 --checkpoint-timing off --warmups 0 --repetitions 2 > /tmp/rb-v1-batch-smoke-off.log 2>&1
