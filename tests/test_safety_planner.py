import unittest

from tempcleanup.model import (
    CleanupInput,
    CleanupPolicy,
    CreationAgePolicy,
    EventType,
)
from tempcleanup.planner import CleanupPlanner, CreationAgeCleaner
from tempcleanup.registry import build_registry

from .factories import (
    NOW,
    ZERO_POLICY,
    event,
    file_record,
    mapping_ref,
)


class CancellationSafetyTest(unittest.TestCase):
    def test_active_mapping_makes_safe_time_unbounded_and_audit_flags_risk(self):
        scenario = CleanupInput(
            now=300.0,
            policy=ZERO_POLICY,
            creation_age=CreationAgePolicy(max_age_seconds=100.0),
            files=[file_record(created_at=0.0, completed_at=100.0)],
            mappings=[
                mapping_ref(
                    mapping_id="m-active",
                    opened_at=50.0,
                    last_read_at=180.0,
                    read_count=4,
                )
            ],
            events=[
                event(
                    "cancel-1",
                    EventType.QUERY_CANCELED,
                    200.0,
                    seq=1,
                    attempt=1,
                    reason="transaction canceled",
                )
            ],
        )
        registry = build_registry(scenario)
        report = CleanupPlanner(ZERO_POLICY).evaluate(registry, 300.0)
        decision = report.decisions[0]

        self.assertEqual(decision.state, "cancel_pending")
        self.assertTrue(decision.is_leak)
        self.assertIsNone(decision.safe_delete_after)
        self.assertFalse(decision.eligible)
        self.assertIn("m-active", decision.blocking_mapping_ids)
        self.assertEqual(decision.risk_level, "blocked")

        self.assertEqual(len(report.misdelete_risks), 1)
        risk = report.misdelete_risks[0]
        self.assertEqual(risk.file_id, "f1")
        self.assertEqual(risk.risk_type, "unbounded_protection")
        self.assertIn("m-active", risk.blocking_mapping_ids)
        self.assertIn("would select", risk.detail)

    def test_mapping_close_after_cancel_computes_max_release_and_becomes_eligible(self):
        scenario = CleanupInput(
            now=500.0,
            policy=ZERO_POLICY,
            creation_age=CreationAgePolicy(max_age_seconds=100.0),
            files=[file_record(created_at=0.0, completed_at=100.0)],
            mappings=[
                mapping_ref(
                    mapping_id="m-active",
                    opened_at=50.0,
                    last_read_at=180.0,
                    read_count=4,
                )
            ],
            events=[
                event("cancel-1", EventType.QUERY_CANCELED, 200.0, seq=1, attempt=1),
                event(
                    "close-1",
                    EventType.MAPPING_CLOSED,
                    260.0,
                    seq=2,
                    mapping_id="m-active",
                    file_id="f1",
                ),
            ],
        )
        registry = build_registry(scenario)
        report = CleanupPlanner(ZERO_POLICY).evaluate(registry, 500.0)
        decision = report.decisions[0]

        self.assertEqual(decision.state, "canceled")
        self.assertEqual(decision.safe_delete_after, 260.0)
        self.assertTrue(decision.eligible)
        self.assertEqual(report.misdelete_risks, [])
        self.assertEqual(len(report.leaked_files), 1)
        self.assertIn("transaction_canceled", decision.leak_reasons)


class RepeatedReadTest(unittest.TestCase):
    def test_last_repeated_read_extends_closed_mapping_boundary(self):
        scenario = CleanupInput(
            now=300.0,
            policy=ZERO_POLICY,
            files=[file_record(completed_at=100.0)],
            mappings=[
                mapping_ref(
                    mapping_id="m-read",
                    opened_at=100.0,
                    closed_at=120.0,
                    last_read_at=150.0,
                    read_count=6,
                )
            ],
        )
        registry = build_registry(scenario)
        decision = CleanupPlanner(ZERO_POLICY).evaluate(registry, 300.0).decisions[0]
        self.assertEqual(decision.safe_delete_after, 150.0)
        self.assertEqual(decision.read_count, 6)

    def test_repeated_read_events_update_last_read_before_close(self):
        scenario = CleanupInput(
            now=300.0,
            policy=CleanupPolicy(read_grace_seconds=10.0),
            files=[file_record(completed_at=100.0)],
            mappings=[mapping_ref(mapping_id="m-read", opened_at=100.0)],
            events=[
                event("read-1", EventType.READ_OCCURRED, 120.0, seq=1,
                      mapping_id="m-read", file_id="f1", read_count_delta=2),
                event("read-2", EventType.READ_OCCURRED, 140.0, seq=2,
                      mapping_id="m-read", file_id="f1", read_count_delta=3),
                event("close-1", EventType.MAPPING_CLOSED, 160.0, seq=3,
                      mapping_id="m-read", file_id="f1"),
            ],
        )
        registry = build_registry(scenario)
        decision = CleanupPlanner(CleanupPolicy(read_grace_seconds=10.0)).evaluate(
            registry, 300.0
        ).decisions[0]
        self.assertEqual(decision.read_count, 5)
        self.assertEqual(decision.last_read_at, 140.0)
        # Close at 160 dominates last read; plus 10 seconds read grace.
        self.assertEqual(decision.safe_delete_after, 170.0)

    def test_one_open_mapping_blocks_even_if_other_mapping_closed(self):
        scenario = CleanupInput(
            now=300.0,
            policy=ZERO_POLICY,
            files=[file_record()],
            mappings=[
                mapping_ref("m-closed", closed_at=100.0),
                mapping_ref("m-open", opened_at=100.0),
            ],
        )
        registry = build_registry(scenario)
        decision = CleanupPlanner(ZERO_POLICY).evaluate(registry, 300.0).decisions[0]
        self.assertIsNone(decision.safe_delete_after)
        self.assertEqual(decision.blocking_mapping_ids, ["m-open"])


class CreationAgeAuditTest(unittest.TestCase):
    def test_creation_age_choice_before_safe_time_is_risk(self):
        decision = type(
            "Decision",
            (),
            {
                "file_id": "f-old",
                "path": "/spill/f-old",
                "state": "completed",
                "created_at": 0.0,
                "safe_delete_after": 1000.0,
                "blocking_mapping_ids": [],
                "blocking_reasons": [],
            },
        )()
        risks = CreationAgeCleaner(CreationAgePolicy(max_age_seconds=100.0)).audit(
            [decision], now=200.0
        )
        self.assertEqual(len(risks), 1)
        self.assertEqual(risks[0].risk_type, "before_safe_delete_time")
        self.assertEqual(risks[0].creation_cutoff_at, 100.0)


class SameQueryRetryTest(unittest.TestCase):
    def test_old_attempt_is_superseded_and_new_attempt_is_not_leak(self):
        scenario = CleanupInput(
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
                    mapping_id="m-old", file_id="f-old", pid=10, opened_at=50.0
                )
            ],
            events=[
                event("crash", EventType.PROCESS_CRASHED, 200.0, seq=1, pid=10),
                event("restart", EventType.PROCESS_RESTARTED, 300.0, seq=2, pid=20),
                event(
                    "retry",
                    EventType.QUERY_RETRIED,
                    310.0,
                    seq=3,
                    attempt=1,
                    new_attempt=2,
                ),
            ],
        )
        registry = build_registry(scenario)
        planner = CleanupPlanner(ZERO_POLICY)
        report = planner.evaluate(registry, 400.0)
        decisions = {item.file_id: item for item in report.decisions}

        old = decisions["f-old"]
        new = decisions["f-new"]
        self.assertEqual(old.state, "superseded")
        self.assertEqual(old.safe_delete_after, 310.0)
        self.assertTrue(old.eligible)
        self.assertIn("process_crash", old.leak_reasons)
        self.assertIn("superseded_by_same_query_retry", old.leak_reasons)
        self.assertTrue(old.is_leak)

        self.assertEqual(new.state, "completed")
        self.assertEqual(new.safe_delete_after, 330.0)
        self.assertFalse(new.is_leak)

        early_report = planner.evaluate(registry, 250.0)
        early_risks = {risk.file_id: risk for risk in early_report.misdelete_risks}
        self.assertIn("f-old", early_risks)
        self.assertEqual(early_risks["f-old"].risk_type, "before_safe_delete_time")

    def test_reused_file_remains_retry_dependency_until_retry_completes(self):
        scenario = CleanupInput(
            now=500.0,
            policy=ZERO_POLICY,
            files=[
                file_record(
                    file_id="f-reuse",
                    path="/spill/q1/attempt-1/f-reuse.tmp",
                    attempt=1,
                    owner_pid=10,
                )
            ],
            mappings=[
                mapping_ref(
                    mapping_id="m-reuse", file_id="f-reuse", pid=10, opened_at=50.0
                )
            ],
            events=[
                event("crash", EventType.PROCESS_CRASHED, 200.0, seq=1, pid=10),
                event("restart", EventType.PROCESS_RESTARTED, 300.0, seq=2, pid=20),
                event(
                    "retry-reuse",
                    EventType.QUERY_RETRIED,
                    310.0,
                    seq=3,
                    attempt=1,
                    new_attempt=2,
                    reuse_file_ids=["f-reuse"],
                ),
            ],
        )
        registry = build_registry(scenario)
        planner = CleanupPlanner(ZERO_POLICY)
        before_complete = planner.evaluate(registry, 400.0).decisions[0]
        self.assertEqual(before_complete.state, "completed")
        self.assertIsNone(before_complete.safe_delete_after)
        self.assertTrue(
            any(
                constraint.kind == "retry_dependency"
                and constraint.safe_at is None
                for constraint in before_complete.constraints
            )
        )
        self.assertTrue(
            any("reused by query retry" in reason for reason in before_complete.blocking_reasons)
        )

        registry.apply_event(
            event(
                "query-done",
                EventType.QUERY_COMPLETED,
                400.0,
                seq=4,
                attempt=2,
            )
        )
        after_complete = planner.evaluate(registry, 500.0).decisions[0]
        self.assertEqual(after_complete.safe_delete_after, 400.0)
        self.assertTrue(after_complete.eligible)
        self.assertFalse(after_complete.is_leak)


if __name__ == "__main__":
    unittest.main()
