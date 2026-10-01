import copy
import unittest
import run


class ExperimentTests(unittest.TestCase):
    def row(self):
        return {"schema_version": 1, "evidence": "virtual-controller", "policy": "baseline", "scenario": {"name": "low", "reqq": 128}, "blocks": 1, "elapsed_us": 25_000, "events": [
            {"at_us": 0, "kind": "request", "block": 0, "outstanding": 1, "target": 16, "response_us": None},
            {"at_us": 25_000, "kind": "piece", "block": 0, "outstanding": 0, "target": 17, "response_us": 25_000}],
            "outstanding_block_us": 25_000, "max_outstanding": 1, "requests": 1, "duplicate_requests": 0, "accepted_blocks": 1, "accepted_bytes": 16384, "completed": True, "payload_verified": False, "timed_out": False}

    def spec(self):
        return {"mode": "model", "case": "low", "policy": "baseline", "blocks": 1}

    def test_real_event_integration(self):
        run.validate(self.row(), self.spec())

    def test_wrong_totals_rejected(self):
        for key, value in [("outstanding_block_us", 3), ("accepted_blocks", 2), ("accepted_bytes", 32768), ("duplicate_requests", 1), ("completed", False)]:
            with self.subTest(key=key):
                row = self.row()
                row[key] = value
                with self.assertRaises(AssertionError):
                    run.validate(row, self.spec())

    def test_duplicate_request_and_wrong_latency_rejected(self):
        row = self.row()
        row["events"].insert(1, copy.deepcopy(row["events"][0]))
        with self.assertRaises(AssertionError):
            run.validate(row, self.spec())
        row = self.row()
        row["events"][1]["response_us"] = 10
        with self.assertRaises(AssertionError):
            run.validate(row, self.spec())

    def test_reqq_and_evidence_are_checked(self):
        row = self.row()
        row["events"][0]["target"] = 129
        with self.assertRaises(AssertionError):
            run.validate(row, self.spec())
        row = self.row()
        row["evidence"] = "production-session"
        with self.assertRaises(AssertionError):
            run.validate(row, self.spec())

    def test_schedule_has_balanced_pairs_and_preserves_warmup(self):
        plan = run.schedule("tcp")
        self.assertEqual(len(plan), 60)
        self.assertEqual(sum(row["warmup"] for row in plan), 12)
        for case in run.CASES["tcp"]:
            formal = [r for r in plan if r["case"] == case and not r["warmup"]]
            self.assertEqual(len(formal), 8)
            self.assertEqual([r["policy"] for r in formal[::2]], ["rtt-floor-v1", "baseline", "rtt-floor-v1", "baseline"])
        self.assertEqual(len(run.schedule("model")), 20)

    def test_no_average_can_hide_a_failing_case(self):
        rows = []
        for case in run.CASES["model"]:
            for policy in run.POLICIES:
                elapsed = 120 if case == "medium" and policy != "baseline" else 100
                rows.append({"spec": {"case": case, "policy": policy, "iteration": 0, "warmup": False}, "result": {"elapsed_us": elapsed, "outstanding_block_us": 100 if policy == "baseline" else 50}})
        result = run.summarize(rows, "model")
        self.assertTrue(result["queue_benefit_observed"])
        self.assertFalse(result["candidate_gate_passed"])
        self.assertEqual(result["cases"]["medium"]["worst_elapsed_ratio"], 1.2)


if __name__ == "__main__":
    unittest.main()
