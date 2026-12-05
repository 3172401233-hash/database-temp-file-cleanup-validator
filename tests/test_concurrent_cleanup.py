import json
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path

from tempcleanup.cleaner import LocalFileBackend, TempCleaner
from tempcleanup.model import CleanupInput, CreationAgePolicy, EventType
from tempcleanup.planner import CleanupPlanner
from tempcleanup.registry import build_registry

from .factories import ZERO_POLICY, event, file_record, mapping_ref


ROOT = Path(__file__).resolve().parents[1]
CONCURRENT_NOW = 10_000.0
FILE_COUNT = 12


class ConcurrentCleanupTest(unittest.TestCase):
    def test_threads_claim_and_delete_each_file_once(self):
        with tempfile.TemporaryDirectory() as temporary_dir:
            root = Path(temporary_dir)
            leak_paths = []
            leak_records = []
            for index in range(FILE_COUNT):
                path = root / ("leak-%02d.tmp" % index)
                path.write_bytes(("spill-%d" % index).encode("utf-8"))
                leak_paths.append(path)
                leak_records.append(
                    file_record(
                        file_id="leak-%02d" % index,
                        path=str(path),
                        query_id="q-concurrent",
                        session_id="s-concurrent",
                        created_at=0.0,
                        completed_at=10.0,
                        attempt=1,
                        owner_pid=900,
                    )
                )

            protected_path = root / "protected-reading.tmp"
            protected_path.write_bytes(b"still mapped")
            protected_record = file_record(
                file_id="protected",
                path=str(protected_path),
                query_id="q-concurrent",
                session_id="s-concurrent",
                created_at=0.0,
                completed_at=10.0,
                attempt=1,
                owner_pid=900,
            )

            scenario = CleanupInput(
                now=CONCURRENT_NOW,
                policy=ZERO_POLICY,
                creation_age=CreationAgePolicy(max_age_seconds=1.0),
                files=leak_records + [protected_record],
                mappings=[
                    mapping_ref(
                        mapping_id="m-protected",
                        file_id="protected",
                        session_id="s-concurrent",
                        pid=900,
                        opened_at=50.0,
                        last_read_at=9000.0,
                        read_count=99,
                    )
                ],
                events=[
                    event(
                        "cancel-concurrent",
                        EventType.QUERY_CANCELED,
                        200.0,
                        query_id="q-concurrent",
                        session_id="s-concurrent",
                        attempt=1,
                    )
                ],
            )
            registry = build_registry(scenario)
            backend = LocalFileBackend(root=str(root))
            cleaners = [
                TempCleaner(registry, backend=backend, cleaner_id="cleaner-%02d" % index)
                for index in range(8)
            ]
            barrier = threading.Barrier(8)

            def run_cleanup(task_index):
                barrier.wait(timeout=5)
                cleaner = cleaners[task_index % len(cleaners)]
                return cleaner.cleanup_once(CONCURRENT_NOW)

            with ThreadPoolExecutor(max_workers=8) as executor:
                futures = [
                    executor.submit(run_cleanup, task_index)
                    for task_index in range(24)
                ]
                outcomes = [future.result(timeout=30) for future in futures]

            claimed = [file_id for outcome in outcomes for file_id in outcome.claimed]
            deleted = [file_id for outcome in outcomes for file_id in outcome.deleted]
            errors = [error for outcome in outcomes for error in outcome.errors]

            self.assertEqual(sorted(claimed), ["leak-%02d" % i for i in range(FILE_COUNT)])
            self.assertEqual(sorted(deleted), ["leak-%02d" % i for i in range(FILE_COUNT)])
            self.assertEqual(errors, [])
            self.assertTrue(all(not path.exists() for path in leak_paths))
            self.assertTrue(protected_path.exists())

            report = CleanupPlanner(ZERO_POLICY).evaluate(registry, CONCURRENT_NOW)
            protected_decision = next(
                item for item in report.decisions if item.file_id == "protected"
            )
            self.assertIsNone(protected_decision.safe_delete_after)
            self.assertFalse(protected_decision.eligible)

            final_outcome = TempCleaner(
                registry, backend=backend, cleaner_id="final-cleaner"
            ).cleanup_once(CONCURRENT_NOW)
            self.assertEqual(final_outcome.deleted, [])
            self.assertEqual(final_outcome.errors, [])
            self.assertTrue(protected_path.exists())

    def test_two_processes_concurrently_run_cli_cleanup(self):
        with tempfile.TemporaryDirectory() as temporary_dir:
            root = Path(temporary_dir)
            paths = []
            records = []
            for index in range(6):
                path = root / ("process-leak-%02d.tmp" % index)
                path.write_bytes(b"spill")
                paths.append(path)
                records.append(
                    file_record(
                        file_id="process-leak-%02d" % index,
                        path=str(path),
                        query_id="q-process",
                        session_id="s-process",
                        created_at=0.0,
                        completed_at=10.0,
                        owner_pid=700,
                    )
                )
            scenario = CleanupInput(
                now=CONCURRENT_NOW,
                policy=ZERO_POLICY,
                files=records,
                events=[
                    event(
                        "cancel-process",
                        EventType.QUERY_CANCELED,
                        20.0,
                        query_id="q-process",
                        session_id="s-process",
                        attempt=1,
                    )
                ],
            )
            input_path = root / "scenario.json"
            input_path.write_text(
                json.dumps(asdict(scenario)), encoding="utf-8"
            )
            output_paths = [root / "report-0.json", root / "report-1.json"]
            commands = [
                [
                    sys.executable,
                    "-m",
                    "tempcleanup",
                    "--input",
                    str(input_path),
                    "--root",
                    str(root),
                    "--execute",
                    "--output",
                    str(output_paths[index]),
                ]
                for index in range(2)
            ]
            processes = [
                subprocess.Popen(
                    command,
                    cwd=str(ROOT),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                for command in commands
            ]
            communicated = [process.communicate(timeout=60) for process in processes]
            results = [process.returncode for process in processes]
            stderr_outputs = [stderr for _, stderr in communicated]

            self.assertEqual(results, [0, 0], msg="\n".join(stderr_outputs))
            self.assertTrue(all(not path.exists() for path in paths))
            for output_path in output_paths:
                payload = json.loads(output_path.read_text(encoding="utf-8"))
                self.assertEqual(payload["cleanup_outcome"]["errors"], [])
                outcome = payload["cleanup_outcome"]
                self.assertEqual(
                    len(outcome["deleted"]) + len(outcome["already_missing"]), 6
                )


if __name__ == "__main__":
    unittest.main()
