#!/usr/bin/env python3
"""Analyze opt-in schema-1 pipeline events from one process log."""
import argparse
import hashlib
import json
import math
import re
import shlex
from collections import defaultdict
from pathlib import Path

ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
TARGET = "rbittorrent::pipeline_timing"
FIELDS = {"pipeline_schema", "info_hash", "stage", "stage_id", "phase", "at_us", "outcome", "elapsed_us", "session_id", "units"}
MILESTONES = ["candidates_ready", "candidates_delivered", "first_payload_block", "first_verified_piece", "checkpoint_ack"]
EDGES = [("candidates_ready", "candidates_delivered"), ("candidates_ready", "first_payload_block"), ("candidates_delivered", "first_payload_block"), ("first_payload_block", "first_verified_piece"), ("first_verified_piece", "checkpoint_ack")]


class ParseError(ValueError):
    pass


def integer(value, field):
    if not re.fullmatch(r"[0-9]+", value or ""):
        raise ParseError(f"{field} must be an unsigned integer")
    number = int(value)
    if number > 2**64 - 1:
        raise ParseError(f"{field} exceeds u64")
    return number


def parse_line(line, line_number):
    line = ANSI.sub("", line).strip()
    if TARGET not in line and "pipeline_schema" not in line:
        return None
    start = re.search(r"\bpipeline_schema\s*=", line)
    if start is None:
        raise ParseError(f"line {line_number}: pipeline event lacks schema")
    try:
        tokens = shlex.split(line[start.start():], posix=True)
        fields = {}
        for token in tokens:
            if "=" not in token:
                raise ParseError(f"invalid field token {token!r}")
            name, value = token.split("=", 1)
            if name not in FIELDS or name in fields:
                raise ParseError(f"unknown or repeated field {name!r}")
            fields[name] = value
        if integer(fields.get("pipeline_schema"), "pipeline_schema") != 1:
            raise ParseError("unsupported pipeline schema")
        for required in ["info_hash", "stage", "phase", "at_us"]:
            if required not in fields:
                raise ParseError(f"missing {required}")
        if not re.fullmatch(r"[a-fA-F0-9]{40}", fields["info_hash"]):
            raise ParseError("info_hash must be a 20-byte hex identity")
        fields["info_hash"] = fields["info_hash"].lower()
        if not re.fullmatch(r"[a-z][a-z0-9_]*", fields["stage"]):
            raise ParseError("invalid stage name")
        fields["at_us"] = integer(fields["at_us"], "at_us")
        phase = fields["phase"]
        core = {"pipeline_schema", "info_hash", "stage", "phase", "at_us"}
        if phase == "event":
            if "units" not in fields or set(fields) - core - {"units", "session_id"}:
                raise ParseError("invalid milestone fields")
            fields["units"] = integer(fields["units"], "units")
            if "session_id" in fields:
                value = fields["session_id"]
                if value == "None":
                    fields["session_id"] = None
                else:
                    match = re.fullmatch(r"Some\(([0-9]+)\)", value)
                    fields["session_id"] = integer(match.group(1) if match else value, "session_id")
        elif phase in ["start", "end"]:
            allowed = core | {"stage_id"} | ({"outcome", "elapsed_us"} if phase == "end" else set())
            if set(fields) != allowed:
                raise ParseError("missing or invalid stage fields")
            fields["stage_id"] = integer(fields["stage_id"], "stage_id")
            if fields["stage_id"] == 0:
                raise ParseError("stage_id must be positive")
            if phase == "end":
                if fields["outcome"] not in ["success", "error", "abandoned"]:
                    raise ParseError("unknown stage outcome")
                fields["elapsed_us"] = integer(fields["elapsed_us"], "elapsed_us")
        else:
            raise ParseError("unknown phase")
        fields["line"] = line_number
        return fields
    except (ValueError, TypeError) as error:
        raise ParseError(f"line {line_number}: {error}") from error


def distribution(values):
    if not values:
        return {"count": 0, "min_us": None, "p50_us": None, "p95_us": None, "max_us": None, "mean_us": None}
    ordered = sorted(values)
    return {"count": len(values), "min_us": ordered[0], "p50_us": ordered[math.ceil(len(ordered) * .5) - 1], "p95_us": ordered[math.ceil(len(ordered) * .95) - 1], "max_us": ordered[-1], "mean_us": sum(values) / len(values)}


def analyze(text):
    starts, ends = {}, {}
    events, stages = [], set()
    for number, line in enumerate(text.splitlines(), 1):
        event = parse_line(line, number)
        if event is None:
            continue
        if event["phase"] == "event":
            events.append(event)
            continue
        stages.add(event["stage"])
        table = starts if event["phase"] == "start" else ends
        if event["stage_id"] in table:
            raise ParseError(f"line {number}: duplicate {event['phase']} for stage_id {event['stage_id']}")
        table[event["stage_id"]] = event
    groups = defaultdict(lambda: defaultdict(list))
    completed = []
    for stage_id, end in ends.items():
        if stage_id not in starts:
            raise ParseError(f"line {end['line']}: orphan end for stage_id {stage_id}")
        start = starts[stage_id]
        if (start["stage"], start["info_hash"]) != (end["stage"], end["info_hash"]):
            raise ParseError(f"stage_id {stage_id}: identity changed")
        if end["at_us"] < start["at_us"]:
            raise ParseError(f"stage_id {stage_id}: end precedes start")
        groups[start["stage"]][end["outcome"]].append(end["elapsed_us"])
        completed.append({"stage_id": stage_id, "info_hash": start["info_hash"], "stage": start["stage"], "outcome": end["outcome"], "start_at_us": start["at_us"], "end_at_us": end["at_us"], "elapsed_us": end["elapsed_us"]})
    incomplete = [{"stage_id": stage_id, "info_hash": start["info_hash"], "stage": start["stage"], "start_at_us": start["at_us"], "start_line": start["line"]} for stage_id, start in starts.items() if stage_id not in ends]
    hashes = sorted({event["info_hash"] for event in events} | {start["info_hash"] for start in starts.values()})
    milestone_rows = []
    for info_hash in hashes:
        first = {}
        for event in events:
            if event["info_hash"] == info_hash and event["stage"] in MILESTONES:
                if event["stage"] not in first or event["at_us"] < first[event["stage"]]["at_us"]:
                    first[event["stage"]] = event
        at = {name: event["at_us"] for name, event in first.items()}
        edges, omitted = {}, []
        for begin, end in EDGES:
            if begin not in at or end not in at:
                omitted.append({"from": begin, "to": end, "reason": "missing_event"})
            elif at[end] < at[begin]:
                omitted.append({"from": begin, "to": end, "reason": "invalid_order"})
            else:
                edges[f"{begin}_to_{end}_us"] = at[end] - at[begin]
        complete_chain = all(name in at for name in MILESTONES) and all(at[a] <= at[b] for a, b in zip(MILESTONES, MILESTONES[1:]))
        milestone_rows.append({"info_hash": info_hash, "scope": "first_process_observations_not_restart_attempts", "first_observed_events": first, "valid_deltas": edges, "omitted_deltas": omitted, "complete_ordered_chain": complete_chain, "ready_to_checkpoint_us": at["checkpoint_ack"] - at["candidates_ready"] if complete_chain else None})
    stage_summary = {stage: {"outcomes": {outcome: distribution(groups[stage][outcome]) for outcome in ["success", "error", "abandoned"]}, "incomplete_count": sum(item["stage"] == stage for item in incomplete)} for stage in sorted(stages)}
    return {"analysis_schema": 1, "pipeline_schema": 1, "stage_start_count": len(starts), "stage_end_count": len(ends), "milestone_event_count": len(events), "stages": stage_summary, "completed_stages": sorted(completed, key=lambda row: row["stage_id"]), "incomplete_stages": incomplete, "milestones_by_hash": milestone_rows, "events": events, "definitions": {"percentiles": "nearest-rank of individual reported elapsed_us observations, separately per stage and outcome", "durations": "StageTimer elapsed_us; parallel stage durations are not summed into wall time", "incomplete": "start observed without end; may be truncated or still running; not inferred abandoned", "abandoned": "explicit end outcome=abandoned emitted on timer drop", "milestones": "earliest at_us per hash/stage in one process log, not independent restart attempts or a causal trace", "stage_clock": "at_us and elapsed_us are separately sampled; exact equality of end-start and elapsed is not required"}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    data = args.log.read_bytes()
    result = analyze(data.decode("utf-8", errors="strict"))
    result["input"] = {"path": str(args.log.resolve()), "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
    result["analyzer_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    output = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if args.output:
        with args.output.open("x") as stream:
            stream.write(output)
    else:
        print(output, end="")


if __name__ == "__main__":
    main()
