import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("pipeline_analyze", Path(__file__).with_name("analyze.py"))
analyze = importlib.util.module_from_spec(spec)
spec.loader.exec_module(analyze)
HASH = "ab" * 20
OTHER = "cd" * 20


def line(phase, at, stage="connect", stage_id=1, info_hash=HASH, outcome="success", elapsed=10, session=None):
    fields = f'pipeline_schema=1 info_hash={info_hash} stage="{stage}" phase="{phase}" at_us={at}'
    if phase in ["start", "end"]:
        fields += f" stage_id={stage_id}"
    if phase == "end":
        fields += f' outcome="{outcome}" elapsed_us={elapsed}'
    if phase == "event":
        fields += " units=1"
        if session is not None:
            fields += f" session_id={session}"
    return "2026-10-01T00:00:00Z DEBUG rbittorrent::pipeline_timing: pipeline stage " + fields


class ParserTests(unittest.TestCase):
    def test_outcomes_and_truncated_start_stay_separate(self):
        lines = []
        for stage_id, outcome in enumerate(["success", "error", "abandoned"], 1):
            lines += [line("start", 0, stage_id=stage_id), line("end", 10, stage_id=stage_id, outcome=outcome)]
        lines.append(line("start", 12, stage_id=4))
        result = analyze.analyze("\n".join(lines))
        self.assertEqual(result["stage_start_count"], 4)
        self.assertEqual(result["stage_end_count"], 3)
        self.assertEqual(result["stages"]["connect"]["incomplete_count"], 1)
        for outcome in ["success", "error", "abandoned"]:
            self.assertEqual(result["stages"]["connect"]["outcomes"][outcome]["count"], 1)

    def test_ansi_and_unrelated_lines(self):
        text = "ordinary line\n\x1b[32m" + line("start", 0) + "\x1b[0m\n" + line("end", 12, elapsed=11)
        result = analyze.analyze(text)
        self.assertEqual(result["stage_end_count"], 1)
        self.assertEqual(result["completed_stages"][0]["elapsed_us"], 11)

    def test_malformed_pipeline_is_not_ignored(self):
        bad = [
            "DEBUG rbittorrent::pipeline_timing: pipeline milestone",
            line("start", 0).replace("pipeline_schema=1", "pipeline_schema=2"),
            line("start", 0) + " at_us=1",
            line("start", 0).replace('stage="connect"', 'stage="unterminated'),
            line("start", 0).replace("at_us=0", "at_us=-1"),
            line("start", 0).replace(HASH, "bad-hash"),
            line("start", 0).replace("stage_id=1", "stage_id=0"),
            line("event", 0, stage="first_payload_block").replace("units=1", "units=x"),
            line("end", 12, outcome="cancelled"),
            line("start", 0).replace("at_us=0", f"at_us={2**64}"),
        ]
        for text in bad:
            with self.subTest(text=text), self.assertRaises(analyze.ParseError):
                analyze.analyze(text)

    def test_duplicate_start_end_orphan_and_identity_change_rejected(self):
        bad = [
            [line("start", 0), line("start", 1)],
            [line("start", 0), line("end", 10), line("end", 11)],
            [line("end", 10)],
            [line("start", 0), line("end", 10, info_hash=OTHER)],
            [line("start", 0), line("end", 10, stage="handshake")],
            [line("start", 10), line("end", 9)],
        ]
        for lines in bad:
            with self.subTest(lines=lines), self.assertRaises(analyze.ParseError):
                analyze.analyze("\n".join(lines))

    def test_cross_thread_line_order_does_not_change_first_timestamp(self):
        lines = [line("event", at, stage=stage) for stage, at in zip(analyze.MILESTONES, [10, 20, 30, 40, 50])]
        lines = [lines[3], lines[0], lines[4], lines[2], lines[1]]
        lines.insert(0, line("event", 999, stage="candidates_ready"))
        row = analyze.analyze("\n".join(lines))["milestones_by_hash"][0]
        self.assertTrue(row["complete_ordered_chain"])
        self.assertEqual(row["ready_to_checkpoint_us"], 40)
        self.assertEqual(row["first_observed_events"]["candidates_ready"]["at_us"], 10)

    def test_illegal_or_missing_chain_never_manufactures_full_duration(self):
        lines = [line("event", 20, stage="candidates_delivered"), line("event", 10, stage="first_payload_block")]
        row = analyze.analyze("\n".join(lines))["milestones_by_hash"][0]
        self.assertFalse(row["complete_ordered_chain"])
        self.assertIsNone(row["ready_to_checkpoint_us"])
        self.assertEqual(row["valid_deltas"], {})
        self.assertIn("invalid_order", [item["reason"] for item in row["omitted_deltas"]])
        self.assertIn("missing_event", [item["reason"] for item in row["omitted_deltas"]])

    def test_hashes_and_optional_sessions_are_not_merged(self):
        result = analyze.analyze("\n".join([line("event", 5, stage="candidates_ready", session="Some(3)"), line("event", 10, stage="first_payload_block", info_hash=OTHER, session="4"), line("event", 20, stage="checkpoint_ack", session="None")]))
        self.assertEqual(len(result["milestones_by_hash"]), 2)
        self.assertEqual([event.get("session_id") for event in result["events"]], [3, 4, None])
        self.assertTrue(all(row["ready_to_checkpoint_us"] is None for row in result["milestones_by_hash"]))

    def test_percentiles_are_of_individual_samples(self):
        d = analyze.distribution([1, 2, 3, 4, 100])
        self.assertEqual(d["p50_us"], 3)
        self.assertEqual(d["p95_us"], 100)
        self.assertEqual(d["mean_us"], 22)
        self.assertIsNone(analyze.distribution([])["p50_us"])

    def test_parallel_stage_durations_not_added_to_wall_clock(self):
        text = "\n".join([line("start", 0), line("start", 0, stage_id=2), line("end", 100, elapsed=100), line("end", 100, elapsed=100, stage_id=2)])
        result = analyze.analyze(text)
        self.assertEqual(result["stages"]["connect"]["outcomes"]["success"]["mean_us"], 100)
        self.assertNotIn("total_wall_us", result)

    def test_restart_like_events_use_process_first_without_attempt_claim(self):
        text = "\n".join([line("event", 50, stage="checkpoint_ack"), line("event", 100, stage="candidates_ready"), line("event", 200, stage="checkpoint_ack")])
        row = analyze.analyze(text)["milestones_by_hash"][0]
        self.assertEqual(row["first_observed_events"]["checkpoint_ack"]["at_us"], 50)
        self.assertIsNone(row["ready_to_checkpoint_us"])
        self.assertEqual(row["scope"], "first_process_observations_not_restart_attempts")

    def test_cli_binds_raw_input_and_refuses_overwrite(self):
        with tempfile.TemporaryDirectory() as directory:
            source, output = Path(directory) / "input.log", Path(directory) / "result.json"
            data = (line("start", 0) + "\n" + line("end", 10) + "\n").encode()
            source.write_bytes(data)
            command = [sys.executable, str(Path(__file__).with_name("analyze.py")), str(source), "--output", str(output)]
            subprocess.run(command, check=True, capture_output=True)
            result = json.loads(output.read_text())
            self.assertEqual(result["input"]["sha256"], hashlib.sha256(data).hexdigest())
            self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)

    def test_no_pipeline_log_is_explicitly_empty(self):
        result = analyze.analyze("INFO ordinary operation complete")
        self.assertEqual(result["stage_start_count"], 0)
        self.assertEqual(result["milestone_event_count"], 0)
        self.assertFalse(result["milestones_by_hash"])


if __name__ == "__main__":
    unittest.main()
