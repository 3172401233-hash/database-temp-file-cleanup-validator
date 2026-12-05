import json
import subprocess
import sys
import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path

from tempcleanup.cli import main
from tempcleanup.model import (
    CleanupInput,
    CreationAgePolicy,
    EventType,
)
from tempcleanup.planner import CleanupPlanner
from tempcleanup.registry import build_registry

from .factories import ZERO_POLICY, event, file_record, mapping_ref


ROOT = Path(__file__).resolve().parents[1]


def restart_scenario() -> CleanupInput:
    return CleanupInput(
        now=400.0,
        policy=ZERO_POLICY,
        creation_age=CreationAgePolicy(max_age_seconds=100.0),
        files=[
            file_record(
                file_id="f-old",
                path="/spill/q1/attempt-1/f-old.tmp",
                attempt=1,
                owner_pid=10,
                created_at=0.0,
                completed_at=100.0,
            ),
            file_record(
                file_id="f-new",
                path="/spill/q1/attempt-2/f-new.tmp",
                attempt=2,
                owner_pid=20,
                created_at=320.0,
                completed_at=330.0,
            ),
        ],
        mappings=[
            mapping_ref(
                mapping_id="m-old",
                file_id="f-old",
                session_id="s1",
                pid=10,
                opened_at=50.0,
                last_read_at=180.0,
                read_count=3,
            )
        ],
        events=[
            event("crash", EventType.PROCESS_CRASHED, 200.0, seq=1, pid=10,
                  reason="worker process segfault"),
            event("restart", EventType.PROCESS_RESTARTED, 300.0, seq=2, pid=20,
                  reason="supervisor restarted session"),
            event("retry", EventType.QUERY_RETRIED, 310.0, seq=3,
                  attempt=1, new_attempt=2,
                  reason="same query retried"),
        ],
    )


class ProcessRestartRecoveryTest(unittest.TestCase):
    def test_json_roundtrip_replays_restart_and_builds_order(self):
        scenario = restart_scenario()
        encoded = json.dumps(asdict(scenario), ensure_ascii=False)
        restored = CleanupInput.from_dict(json.loads(encoded))

        registry = build_registry(restored)
        planner = CleanupPlanner(ZERO_POLICY)
        report = planner.evaluate(registry, 400.0)
        decisions = {item.file_id: item for item in report.decisions}

        old = decisions["f-old"]
        self.assertEqual(old.state, "superseded")
        self.assertEqual(old.safe_delete_after, 310.0)
        self.assertTrue(old.eligible)
        self.assertEqual([item.file_id for item in report.leaked_files], ["f-old"])

        files, _ = registry.snapshot()
        old_runtime = next(item for item in files if item.file_id == "f-old")
        transition_states = [change.after for change in old_runtime.machine.history]
        self.assertIn("crashed", transition_states)
        self.assertIn("recovering", transition_states)
        self.assertIn("superseded", transition_states)

        phases = {step.phase: step.order for step in report.recovery_order}
        self.assertLess(phases["replay"], phases["reconcile_crash"])
        self.assertLess(phases["reconcile_crash"], phases["resolve_retry"])
        self.assertLess(phases["resolve_retry"], phases["audit_mappings"])
        delete_targets = [
            step.target
            for step in report.recovery_order
            if step.phase == "delete_file"
        ]
        self.assertEqual(delete_targets, ["f-old", "f-new"])

        crash_event = restored.events[0]
        self.assertFalse(registry.apply_event(crash_event))
        self.assertEqual(len(registry.events), len(restored.events))

    def test_crash_without_restart_remains_blocked_and_orders_manual_wait(self):
        scenario = CleanupInput(
            now=300.0,
            policy=ZERO_POLICY,
            creation_age=CreationAgePolicy(max_age_seconds=100.0),
            files=[file_record()],
            mappings=[mapping_ref(mapping_id="m-stuck", opened_at=50.0)],
            events=[
                event("crash-only", EventType.PROCESS_CRASHED, 200.0, pid=100),
            ],
        )
        registry = build_registry(scenario)
        report = CleanupPlanner(ZERO_POLICY).evaluate(registry, 300.0)
        decision = report.decisions[0]

        self.assertEqual(decision.state, "crashed")
        self.assertIsNone(decision.safe_delete_after)
        self.assertFalse(decision.eligible)
        self.assertEqual(report.summary["blocked_count"], 1)
        self.assertTrue(any(step.phase == "manual_or_wait" for step in report.recovery_order))
        self.assertFalse(any(step.phase == "delete_file" for step in report.recovery_order))
        self.assertTrue(report.misdelete_risks)

    def test_cli_writes_json_report(self):
        scenario = restart_scenario()
        with tempfile.TemporaryDirectory() as temporary_dir:
            input_path = Path(temporary_dir) / "scenario.json"
            output_path = Path(temporary_dir) / "report.json"
            input_path.write_text(
                json.dumps(asdict(scenario), ensure_ascii=False), encoding="utf-8"
            )
            return_code = main([
                "--input", str(input_path),
                "--output", str(output_path),
            ])
            self.assertEqual(return_code, 0)
            payload = json.loads(output_path.read_text(encoding="utf-8"))
            self.assertEqual(payload["summary"]["leak_count"], 1)
            self.assertEqual(payload["summary"]["misdelete_risk_count"], 0)
            self.assertTrue(
                any(item["file_id"] == "f-old" for item in payload["leaked_files"])
            )
            self.assertTrue(
                any(step["phase"] == "reconcile_crash" for step in payload["recovery_order"])
            )

    def test_module_cli_runs_from_repository_root(self):
        scenario = restart_scenario()
        with tempfile.TemporaryDirectory() as temporary_dir:
            input_path = Path(temporary_dir) / "scenario.json"
            input_path.write_text(
                json.dumps(asdict(scenario), ensure_ascii=False), encoding="utf-8"
            )
            completed = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "tempcleanup",
                    "--input",
                    str(input_path),
                ],
                cwd=str(ROOT),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=30,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            payload = json.loads(completed.stdout)
            self.assertEqual(payload["summary"]["file_count"], 2)


if __name__ == "__main__":
    unittest.main()
