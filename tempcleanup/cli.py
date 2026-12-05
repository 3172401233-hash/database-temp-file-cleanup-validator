"""Command-line interface for JSON cleanup scenarios.

Examples
--------
    python -m tempcleanup --input scenario.json --output report.json
    cat scenario.json | python -m tempcleanup

The default mode is a dry run.  ``--execute`` invokes the concurrent cleaner;
use ``--root`` to confine real filesystem deletion to one directory.
"""

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, Optional, Sequence

from .cleaner import LocalFileBackend, TempCleaner
from .model import CleanupInput
from .planner import CleanupPlanner
from .registry import build_registry


def load_input(path: Optional[str]) -> CleanupInput:
    if path:
        text = Path(path).read_text(encoding="utf-8")
    else:
        text = sys.stdin.read()
    data = json.loads(text)
    return CleanupInput.from_dict(data)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Compute safe deletion times and spill cleanup recovery plans."
    )
    parser.add_argument("--input", "-i", help="JSON input file; defaults to stdin")
    parser.add_argument("--output", "-o", help="Write JSON report to this path")
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Actually delete eligible files (default is dry-run planning)",
    )
    parser.add_argument(
        "--root",
        help="Confine --execute filesystem deletion to this resolved root directory",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        scenario = load_input(args.input)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print("failed to load cleanup input: %s" % exc, file=sys.stderr)
        return 2

    registry = build_registry(scenario)
    report = CleanupPlanner(scenario.policy).evaluate(registry, scenario.now)
    payload = report.to_dict()

    if args.execute:
        backend = LocalFileBackend(args.root)
        cleaner = TempCleaner(registry, backend=backend)
        outcome = cleaner.cleanup_once(scenario.now)
        payload["cleanup_outcome"] = outcome.to_dict()
        # Re-evaluate after deletion so the report reflects executed state.
        payload = CleanupPlanner(scenario.policy).evaluate(
            registry, scenario.now
        ).to_dict()
        payload["cleanup_outcome"] = outcome.to_dict()

    rendered = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False)
    if args.output:
        Path(args.output).write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
