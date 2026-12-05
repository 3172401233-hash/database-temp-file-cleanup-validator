"""Concurrent-safe cleanup executor with pluggable file backends."""

import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Protocol

from .planner import CleanupPlanner
from .registry import TempFileRegistry


class UnsafePathError(ValueError):
    """Raised when a registered path escapes the configured cleanup root."""


@dataclass
class DeleteResult(object):
    path: str
    deleted: bool
    missing: bool = False
    error: Optional[str] = None


class FileBackend(Protocol):
    def delete(self, path: str) -> DeleteResult:
        ...


class MemoryFileBackend(object):
    """In-memory backend for deterministic state-machine tests."""

    def __init__(self, existing_paths: Optional[List[str]] = None):
        self.paths = set(existing_paths or [])  # type: set
        self.lock = threading.Lock()

    def delete(self, path: str) -> DeleteResult:
        with self.lock:
            if path in self.paths:
                self.paths.remove(path)
                return DeleteResult(path=path, deleted=True)
            return DeleteResult(path=path, deleted=False, missing=True)


class LocalFileBackend(object):
    """Deletes real local files, optionally constrained to one root."""

    def __init__(self, root: Optional[str] = None):
        self.root = Path(root).resolve(strict=False) if root else None

    def resolve(self, path: str) -> Path:
        candidate = Path(path)
        if self.root is not None:
            if not candidate.is_absolute():
                candidate = self.root / candidate
            resolved = candidate.resolve(strict=False)
            if resolved != self.root and self.root not in resolved.parents:
                raise UnsafePathError(
                    "path %r resolves outside cleanup root %r" % (path, self.root)
                )
            return resolved
        return candidate.resolve(strict=False)

    def delete(self, path: str) -> DeleteResult:
        resolved = self.resolve(path)
        try:
            resolved.unlink()
        except FileNotFoundError:
            return DeleteResult(path=str(resolved), deleted=False, missing=True)
        except OSError as exc:
            return DeleteResult(
                path=str(resolved), deleted=False, error="%s: %s" % (type(exc).__name__, exc)
            )
        return DeleteResult(path=str(resolved), deleted=True)


@dataclass
class CleanupSkip(object):
    file_id: str
    path: str
    reason: str

    def to_dict(self) -> Dict[str, Any]:
        return {"file_id": self.file_id, "path": self.path, "reason": self.reason}


@dataclass
class CleanupError(object):
    file_id: str
    path: str
    error: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "file_id": self.file_id,
            "path": self.path,
            "error": self.error,
        }


@dataclass
class CleanupOutcome(object):
    cleaner_id: str
    at: float
    deleted: List[str] = field(default_factory=list)
    already_missing: List[str] = field(default_factory=list)
    claimed: List[str] = field(default_factory=list)
    skipped: List[CleanupSkip] = field(default_factory=list)
    errors: List[CleanupError] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "cleaner_id": self.cleaner_id,
            "at": self.at,
            "deleted": list(self.deleted),
            "already_missing": list(self.already_missing),
            "claimed": list(self.claimed),
            "skipped": [item.to_dict() for item in self.skipped],
            "errors": [item.to_dict() for item in self.errors],
        }


class TempCleaner(object):
    """Plan from safety times, then claim each file exactly once.

    Multiple cleaner instances may share one registry.  The registry's claim
    operation is atomic under its lock, so concurrent cleanup calls cannot
    delete the same registered file twice through the metadata path.
    """

    def __init__(
        self,
        registry: TempFileRegistry,
        backend: Optional[FileBackend] = None,
        clock: Any = time.time,
        cleaner_id: Optional[str] = None,
    ):
        self.registry = registry
        self.backend = backend or MemoryFileBackend()
        self.clock = clock
        self.cleaner_id = cleaner_id or ("cleaner-%s" % uuid.uuid4().hex[:8])

    def plan(self, now: Optional[float] = None):
        policy = getattr(self.registry, "policy", None)
        return CleanupPlanner(policy).evaluate(self.registry, now)

    def cleanup_once(self, now: Optional[float] = None) -> CleanupOutcome:
        current_time = float(self.clock() if now is None else now)
        report = self.plan(current_time)
        outcome = CleanupOutcome(cleaner_id=self.cleaner_id, at=current_time)

        candidates = [decision for decision in report.decisions if decision.eligible]
        candidates.sort(
            key=lambda decision: (
                decision.safe_delete_after is None,
                decision.safe_delete_after if decision.safe_delete_after is not None else 0.0,
                decision.file_id,
            )
        )

        for decision in candidates:
            owner = "%s@thread-%d" % (self.cleaner_id, threading.get_ident())
            claimed = self.registry.claim_for_deletion(
                decision.file_id, owner, current_time
            )
            if not claimed:
                outcome.skipped.append(
                    CleanupSkip(
                        file_id=decision.file_id,
                        path=decision.path,
                        reason="claim lost or file became protected/deleted",
                    )
                )
                continue

            outcome.claimed.append(decision.file_id)
            try:
                result = self.backend.delete(decision.path)
            except Exception as exc:  # defensive: backend should usually return error
                self.registry.mark_delete_failed(
                    decision.file_id, "%s: %s" % (type(exc).__name__, exc), current_time
                )
                outcome.errors.append(
                    CleanupError(decision.file_id, decision.path, str(exc))
                )
                continue

            if getattr(result, "error", None):
                self.registry.mark_delete_failed(
                    decision.file_id, result.error, current_time
                )
                outcome.errors.append(
                    CleanupError(decision.file_id, decision.path, result.error)
                )
                continue

            self.registry.mark_deleted(decision.file_id, owner, current_time)
            if getattr(result, "missing", False):
                outcome.already_missing.append(decision.file_id)
            else:
                outcome.deleted.append(decision.file_id)

        return outcome
