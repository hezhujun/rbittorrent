#!/usr/bin/env python3
"""Fixed request-window screening; preserves every result, including failures."""
import argparse
import hashlib
import json
import statistics
import subprocess
import time
from pathlib import Path

CASES = {
    "model": ["low", "medium", "high", "reqq8", "slow", "step", "jitter", "read-pause", "no-response", "one-missing"],
    "tcp": ["low", "medium", "high", "reqq8", "jitter", "read-pause"],
}
POLICIES = ["baseline", "rtt-floor-v1"]
BLOCKS = 2048
THRESHOLDS = {"model_max_elapsed_ratio": 1.02, "tcp_median_max_elapsed_ratio": 1.03, "tcp_worst_max_elapsed_ratio": 1.10, "queue_ratio_for_benefit": 0.75}


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def source_state(source):
    def git(*args):
        return subprocess.check_output(["git", "-C", str(source), *args])
    files = ["src/peer/request_window.rs", "examples/request_window_baseline.rs", "examples/request_window_baseline/model.rs", "examples/request_window_baseline/seed.rs", "tools/request-window-baseline/run.py"]
    return {"head": git("rev-parse", "HEAD").decode().strip(), "production_diff_sha256": hashlib.sha256(git("diff", "HEAD", "--", "src", "Cargo.toml", "Cargo.lock")).hexdigest(), "files": {p: sha(source / p) for p in files}}


def schedule(mode):
    result = []
    iterations = range(1) if mode == "model" else range(5)
    for iteration in iterations:
        cases = CASES[mode]
        cases = cases[iteration % len(cases):] + cases[:iteration % len(cases)]
        for case in cases:
            policies = POLICIES if iteration % 2 == 0 else list(reversed(POLICIES))
            for policy in policies:
                result.append({"mode": mode, "case": case, "policy": policy, "blocks": BLOCKS, "iteration": iteration, "warmup": mode == "tcp" and iteration == 0})
    return result


def validate(row, spec):
    assert row["schema_version"] == 1
    assert row["evidence"] == ("virtual-controller" if spec["mode"] == "model" else "tcp-controller-not-production-session")
    assert row["scenario"]["name"] == spec["case"] and row["policy"] == spec["policy"]
    assert row["blocks"] == spec["blocks"] and row["elapsed_us"] > 0
    requests, pieces, pending = set(), set(), {}
    previous, area, max_pending = 0, 0, 0
    for event in row["events"]:
        now, block = event["at_us"], event["block"]
        assert previous <= now <= row["elapsed_us"] and 0 <= block < row["blocks"]
        area += (now - previous) * len(pending)
        if event["kind"] == "request":
            assert block not in requests
            requests.add(block)
            pending[block] = now
            assert event["response_us"] is None
            assert len(pending) <= event["target"] <= min(row["scenario"]["reqq"], 128)
        else:
            assert event["kind"] == "piece" and block in pending and block not in pieces
            assert event["response_us"] == now - pending.pop(block)
            pieces.add(block)
        assert event["outstanding"] == len(pending)
        max_pending = max(max_pending, len(pending))
        previous = now
    area += (row["elapsed_us"] - previous) * len(pending)
    assert area == row["outstanding_block_us"] and max_pending == row["max_outstanding"]
    assert len(requests) == row["requests"] and row["duplicate_requests"] == 0
    assert len(pieces) == row["accepted_blocks"] and row["accepted_bytes"] == len(pieces) * 16384
    assert row["payload_verified"] is (spec["mode"] == "tcp" and row["completed"])
    negative = spec["case"] in ["no-response", "one-missing"]
    assert row["completed"] is not negative and row["timed_out"] is negative
    if negative:
        assert len(pieces) < row["blocks"] and row["elapsed_us"] >= 60_000_000
        if spec["case"] == "no-response":
            assert row["elapsed_us"] == 60_000_000 and not pieces
    else:
        assert len(pieces) == row["blocks"] and not pending


def summarize(rows, mode):
    pairs, cases = [], {}
    for case in CASES[mode]:
        members = [r for r in rows if r["spec"]["case"] == case and not r["spec"]["warmup"]]
        for iteration in sorted({r["spec"]["iteration"] for r in members}):
            pair = {r["spec"]["policy"]: r for r in members if r["spec"]["iteration"] == iteration}
            assert set(pair) == set(POLICIES)
            before, after = pair["baseline"]["result"], pair["rtt-floor-v1"]["result"]
            pairs.append({"case": case, "iteration": iteration, "elapsed_ratio": after["elapsed_us"] / before["elapsed_us"], "outstanding_integral_ratio": after["outstanding_block_us"] / before["outstanding_block_us"], "baseline_elapsed_us": before["elapsed_us"], "candidate_elapsed_us": after["elapsed_us"]})
        group = [p for p in pairs if p["case"] == case]
        cases[case] = {"pairs": len(group), "median_elapsed_ratio": statistics.median(p["elapsed_ratio"] for p in group), "worst_elapsed_ratio": max(p["elapsed_ratio"] for p in group), "median_outstanding_integral_ratio": statistics.median(p["outstanding_integral_ratio"] for p in group)}
    normal = [v for k, v in cases.items() if k not in ["no-response", "one-missing"]]
    latency_limit = THRESHOLDS["model_max_elapsed_ratio" if mode == "model" else "tcp_median_max_elapsed_ratio"]
    worst_limit = latency_limit if mode == "model" else THRESHOLDS["tcp_worst_max_elapsed_ratio"]
    passed = all(c["median_elapsed_ratio"] <= latency_limit and c["worst_elapsed_ratio"] <= worst_limit for c in normal)
    benefit = any(c["median_outstanding_integral_ratio"] <= THRESHOLDS["queue_ratio_for_benefit"] for c in normal)
    return {"mode": mode, "data_valid": True, "candidate_gate_passed": passed and benefit, "latency_gate_passed": passed, "queue_benefit_observed": benefit, "thresholds": THRESHOLDS, "cases": cases, "pairs": pairs, "limitation": "Controller screening only; no production Session, actual disk, Fast, reqq negotiation, or retry behavior is exercised."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--mode", choices=CASES, required=True)
    parser.add_argument("--model-summary", type=Path, help="Required passing model summary for TCP admission")
    args = parser.parse_args()
    args.binary, args.source = args.binary.resolve(), args.source.resolve()
    if args.mode == "tcp":
        if args.model_summary is None:
            parser.error("TCP requires --model-summary")
        model = json.loads(args.model_summary.read_text())
        if model.get("mode") != "model" or not model.get("data_valid") or not model.get("candidate_gate_passed"):
            parser.error("model screening did not pass; TCP candidate acceptance is not admitted")
    args.output.mkdir(parents=True, exist_ok=False)
    initial = source_state(args.source)
    binary_hash = sha(args.binary)
    if args.mode == "tcp":
        if model.get("binary_sha256") != binary_hash or model.get("source_state") != initial or model.get("thresholds") != THRESHOLDS:
            parser.error("model summary belongs to different binary/source/thresholds")
    plan = schedule(args.mode)
    metadata = {"schema_version": 1, "mode": args.mode, "source": str(args.source), "binary": str(args.binary), "binary_sha256": binary_hash, "source_state": initial, "executed_runner_sha256": sha(__file__), "thresholds": THRESHOLDS, "schedule": plan, "model_summary_sha256": sha(args.model_summary) if args.model_summary else None}
    (args.output / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    (args.output / "production.diff").write_bytes(subprocess.check_output(["git", "-C", str(args.source), "diff", "HEAD", "--", "src", "Cargo.toml", "Cargo.lock"]))
    rows = []
    try:
        for index, spec in enumerate(plan):
            assert sha(args.binary) == binary_hash and source_state(args.source) == initial, "input changed before run"
            sample = args.output / f"{index:03d}-{spec['case']}-{spec['policy']}"
            sample.mkdir()
            command = [str(args.binary), "--mode", args.mode, "--case", spec["case"], "--policy", spec["policy"], "--blocks", str(BLOCKS)]
            started = time.monotonic()
            with (sample / "stdout.json").open("wb") as stdout, (sample / "stderr.log").open("wb") as stderr:
                process = subprocess.run(command, stdout=stdout, stderr=stderr, timeout=600, check=False)
            record = {"spec": spec, "command": command, "exit_code": process.returncode, "process_wall_seconds": time.monotonic() - started, "stdout_sha256": sha(sample / "stdout.json"), "stderr_sha256": sha(sample / "stderr.log")}
            (sample / "record.json").write_text(json.dumps(record, indent=2) + "\n")
            assert process.returncode == 0, "measurement process failed"
            assert sha(args.binary) == binary_hash and source_state(args.source) == initial, "input changed during run"
            row = json.loads((sample / "stdout.json").read_text())
            validate(row, spec)
            rows.append({"spec": spec, "result": row})
        summary = summarize(rows, args.mode)
        summary["binary_sha256"] = binary_hash
        summary["source_state"] = initial
        (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        print(json.dumps(summary, indent=2))
    except BaseException as error:
        (args.output / "failure.json").write_text(json.dumps({"type": type(error).__name__, "error": str(error), "validated_samples": len(rows)}, indent=2) + "\n")
        raise


if __name__ == "__main__":
    main()
