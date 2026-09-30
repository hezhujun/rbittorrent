#!/usr/bin/env python3
"""Read existing baseline results and checkpoint logs; never execute a download.

Usage: python3 /tmp/rb-v2-phase-analysis.py RESULT_ROOT [ROOT ...] --output OUTPUT.json
Default selection: all non-warmup records with tasks=1 and checkpoint_timing=on.
"""
import argparse
import hashlib
import json
import math
from pathlib import Path
import re
import statistics

TARGET = "rbittorrent::checkpoint_timing: "
ANSI = re.compile(r"\x1b\[[0-9;]*m")
FIELDS = re.compile(r'(\w+)=("(?:[^"\\]|\\.)*"|\S+)')
STORAGE = (
    "elapsed_us", "read_decode_us", "merge_us", "encode_prepare_us", "prepare_us",
    "atomic_write_us", "atomic_prepare_us", "atomic_write_flush_us", "atomic_sync_us",
    "atomic_rename_us",
)
COUNTS = ("requests", "state_write_attempts", "state_writes")


def summarize(values):
    ordered = sorted(values)
    n = len(values)
    if not n:
        raise ValueError("cannot summarize empty event population")
    bounds = [(k * n // 8, (k + 1) * n // 8) for k in range(8)]
    return {
        "events": n, "sum_us": sum(values), "mean_us": statistics.mean(values),
        "p50_us": statistics.median(ordered),
        "p95_us": ordered[math.floor(0.95 * (n - 1))], "max_us": ordered[-1],
        "ordered_eighth_means_us": [
            statistics.mean(values[a:b]) if b > a else None for a, b in bounds
        ],
        "initial_16_event_block_means_us": [
            statistics.mean(values[a:min(a + 16, n)]) for a in range(0, min(n, 128), 16)
        ],
    }


def integer(fields, key, context):
    value = fields.get(key)
    if not isinstance(value, str) or not value.isascii() or not value.isdecimal():
        raise ValueError(f"{context}: missing/non-negative-integer field {key}: {value!r}")
    return int(value)


def find_log(root, row):
    artifact = row.get("artifact_directory")
    if not artifact:
        raise ValueError("selected result has no artifact_directory")
    directory = root / artifact
    direct = directory / "stderr.log"
    if direct.is_file():
        return direct
    logs = list(directory.rglob("stderr.log"))
    if len(logs) != 1:
        raise ValueError(f"{directory}: expected exactly one stderr.log, found {len(logs)}")
    return logs[0]


def analyze(root, row):
    log = find_log(root, row)
    raw = log.read_bytes()
    populations = {kind: [] for kind in ("storage", "batch", "caller")}
    schemas = set()
    for line_number, original in enumerate(raw.decode().splitlines(), 1):
        line = ANSI.sub("", original)
        if TARGET not in line:
            continue
        payload = line.split(TARGET, 1)[1]
        match = re.match(r"checkpoint (storage|batch|caller) timing\s", payload)
        if not match:
            raise ValueError(f"{log}:{line_number}: unknown target event")
        fields = dict(FIELDS.findall(payload))
        context = f"{log}:{line_number}"
        if fields.get("completed") != "true" or fields.get("success") != "true":
            raise ValueError(f"{context}: unsuccessful/incomplete event")
        schemas.add(integer(fields, "schema", context))
        populations[match[1]].append(fields)
    if len(schemas) != 1 or not schemas <= {1, 2}:
        raise ValueError(f"{log}: missing/mixed/unknown event schemas {schemas}")
    for kind, events in populations.items():
        if not events or len(events) != row[f"checkpoint_{kind}_events"]:
            raise ValueError(f"{log}: {kind} event count differs from results.jsonl")
    storage = populations["storage"]
    batch = populations["batch"]
    for key in (*STORAGE, *COUNTS):
        values = [integer(event, key, str(log)) for event in storage]
        result_key = "checkpoint_storage_" + key
        # run.py normalizes atomic_write_us to checkpoint_storage_atomic_write_us.
        if result_key in row and sum(values) != row[result_key]:
            raise ValueError(f"{log}: sum of {key} differs from results.jsonl")
    caller_count = len(populations["caller"])
    batch_requests = sum(integer(e, "requests", str(log)) for e in batch)
    batch_groups = sum(integer(e, "groups", str(log)) for e in batch)
    storage_requests = sum(integer(e, "requests", str(log)) for e in storage)
    if caller_count != batch_requests or batch_requests != storage_requests or batch_groups != len(storage):
        raise ValueError(f"{log}: checkpoint event count conservation failed")
    schema = next(iter(schemas))
    batch_columns = {"write_lock_wait_us": "write_lock_wait_us" if schema == 2 else "global_lock_wait_us"}
    if schema == 2:
        batch_columns["lock_resolve_us"] = "lock_resolve_us"
    batch_stats = {
        out: summarize([integer(e, original, str(log)) for e in batch])
        for out, original in batch_columns.items()
    }
    wall = row["download_seconds"]
    if not isinstance(wall, (int, float)) or wall <= 0:
        raise ValueError(f"{log}: invalid download_seconds")
    resolve = batch_stats.get("lock_resolve_us")
    return {
        "result_root": str(root), "artifact_directory": row["artifact_directory"],
        "stderr": str(log), "stderr_sha256": hashlib.sha256(raw).hexdigest(),
        "variant": row.get("variant", root.name), "iteration": row["iteration"],
        "warmup": row["warmup"], "pair_index": row.get("pair_index"),
        "execution_order": row.get("order"),
        "case": {key: row[key] for key in ("kind", "storage_layout", "tasks", "piece_kib", "mib_per_task")},
        "schema": schema, "download_seconds": wall,
        "verified_mib_per_second": row["verified_mib_per_second"],
        "session_count": row.get("sessions"),
        "session_payload_io_us": row.get("payload_io_us"),
        "session_checkpoint_wait_us": row.get("checkpoint_wait_us"),
        "storage_event_count": len(storage),
        "ordered_eighth_event_counts": [(k + 1) * len(storage) // 8 - k * len(storage) // 8 for k in range(8)],
        "storage_phases": {key: summarize([integer(e, key, str(log)) for e in storage]) for key in STORAGE},
        "batch_phases_separate_population": batch_stats,
        "resolve_sum_over_download_wall_percent_rough_bound": (
            100 * resolve["sum_us"] / (wall * 1_000_000) if resolve else None
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("roots", nargs="+", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--include-warmup", action="store_true")
    args = parser.parse_args()
    output = {
        "analysis_schema": 1,
        "methods": {
            "units": "microseconds except explicitly suffixed fields",
            "p50": "median; average of the two central ordered values for even N",
            "p95": "lower empirical order statistic: sorted[floor(0.95*(N-1))], zero-based; no interpolation",
            "ordered_eighths": "preserve emitted event order; eighth k is [floor(k*N/8), floor((k+1)*N/8)); not equal wall-time windows",
            "initial_16_event_blocks": "preserve emitted event order; first min(N,128) events, consecutive blocks of 16, at most 8 blocks; a final partial block averages only its available events, empty blocks are omitted; not wall-time windows",
            "selection": "tasks=1, checkpoint_timing=on; warmups excluded unless --include-warmup",
            "scope": "completed checkpoint event population covers whole fixture; exact/setup/shutdown may have untimed work",
            "sync_boundary": "atomic_sync_us is awaited Tokio sync_data duration, including blocking-worker scheduling, sync call and async resumption; not isolated device latency",
            "payload_boundary": "session_payload_io_us includes hash, path/open/seek/write/flush/sync; payload sync is not separately measured",
            "overlap": "caller/batch/storage are nested/overlapping populations; never add them. Atomic phases are subsets of atomic_write_us and storage elapsed_us",
            "resolve_bound": "sum(lock_resolve_us)/download wall is only a rough optimistic bound ignoring overlap and differing scope; eliminating all resolution is not necessarily achievable. It is not a predicted speedup",
            "validation": "raw counts, reported storage field totals, and caller=batch.requests=storage.requests and storage.events=batch.groups checked; this is phase analysis, not a replacement for run.py validation",
        },
        "samples": [],
    }
    for root_arg in args.roots:
        root = root_arg.resolve()
        rows = [json.loads(line) for line in (root / "results.jsonl").read_text().splitlines() if line.strip()]
        for row in rows:
            if row.get("status", "success") != "success":
                raise ValueError(f"{root}: failed result {row.get('artifact_directory')}: {row.get('error')}")
            if row.get("tasks") != 1 or row.get("checkpoint_timing") != "on":
                continue
            if row.get("warmup") and not args.include_warmup:
                continue
            output["samples"].append(analyze(root, row))
    if not output["samples"]:
        raise ValueError("no selected single-task on samples")
    args.output.write_text(json.dumps(output, ensure_ascii=False, indent=2) + "\n")
    print(f"wrote {len(output['samples'])} samples to {args.output}")


if __name__ == "__main__":
    main()
