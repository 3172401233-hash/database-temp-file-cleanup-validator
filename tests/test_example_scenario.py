import json
import unittest
from pathlib import Path

from tempcleanup.model import CleanupInput
from tempcleanup.planner import CleanupPlanner
from tempcleanup.registry import build_registry


ROOT = Path(__file__).resolve().parents[1]


class ExampleScenarioTest(unittest.TestCase):
    def test_shipped_example_reports_leaks_risks_and_recovery_order(self):
        path = ROOT / "examples" / "cleanup_scenario.json"
        scenario = CleanupInput.from_dict(json.loads(path.read_text(encoding="utf-8")))
        registry = build_registry(scenario)
        report = CleanupPlanner(scenario.policy).evaluate(registry, scenario.now)
        payload = report.to_dict()

        self.assertEqual(payload["summary"]["file_count"], 4)
        self.assertEqual(payload["summary"]["leak_count"], 2)
        self.assertEqual(payload["summary"]["misdelete_risk_count"], 1)
        self.assertEqual(
            [item["file_id"] for item in payload["leaked_files"]],
            ["f-sort-old-attempt1", "f-hash-canceled"],
        )
        self.assertEqual(
            payload["misdelete_risks"][0]["file_id"], "f-sort-active-reader"
        )
        phases = [step["phase"] for step in payload["recovery_order"]]
        self.assertLess(phases.index("reconcile_crash"), phases.index("resolve_retry"))
        self.assertIn("delete_file", phases)
        self.assertIn("manual_or_wait", phases)


if __name__ == "__main__":
    unittest.main()
