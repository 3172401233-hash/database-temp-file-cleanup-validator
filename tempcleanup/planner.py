"""Compute safe deletion times and cleanup risk/recovery reports."""

from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Sequence

from .model import (
    CleanupPolicy,
    CreationAgePolicy,
    FileState,
)
from .registry import MappingState, RuntimeFile, TempFileRegistry


@dataclass(frozen=True)
class TimeConstraint(object):
    kind: str
    release_at: Optional[float]
    grace_seconds: float
    safe_at: Optional[float]
    detail: str
    mapping_id: Optional[str] = None


@dataclass
class FileDecision(object):
    file_id: str
    path: str
    query_id: str
    session_id: str
    workload: str
    attempt: int
    state: str
    disposition: str
    created_at: float
    completed_at: Optional[float]
    canceled_at: Optional[float]
    crashed_at: Optional[float]
    restarted_at: Optional[float]
    recovered_at: Optional[float]
    retry_attempt: Optional[int]
    safe_delete_after: Optional[float]
    eligible: bool
    is_leak: bool
    leak_reasons: List[str] = field(default_factory=list)
    risk_level: str = "safe"
    mapping_ids: List[str] = field(default_factory=list)
    active_mapping_ids: List[str] = field(default_factory=list)
    blocking_mapping_ids: List[str] = field(default_factory=list)
    blocking_reasons: List[str] = field(default_factory=list)
    read_count: int = 0
    last_read_at: Optional[float] = None
    constraints: List[TimeConstraint] = field(default_factory=list)
    notes: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class MisdeleteRisk(object):
    file_id: str
    path: str
    selected_at: float
    creation_age_seconds: float
    creation_cutoff_at: float
    safe_delete_after: Optional[float]
    risk_type: str
    blocking_mapping_ids: List[str]
    detail: str

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RecoveryStep(object):
    step_id: str
    order: int
    phase: str
    action: str
    target: Optional[str]
    reason: str
    safe_delete_after: Optional[float] = None
    depends_on: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class CleanupReport(object):
    generated_at: float
    policy: CleanupPolicy
    decisions: List[FileDecision] = field(default_factory=list)
    leaked_files: List[FileDecision] = field(default_factory=list)
    misdelete_risks: List[MisdeleteRisk] = field(default_factory=list)
    recovery_order: List[RecoveryStep] = field(default_factory=list)
    summary: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "generated_at": self.generated_at,
            "policy": asdict(self.policy),
            "summary": self.summary,
            "decisions": [item.to_dict() for item in self.decisions],
            "leaked_files": [item.to_dict() for item in self.leaked_files],
            "misdelete_risks": [item.to_dict() for item in self.misdelete_risks],
            "recovery_order": [item.to_dict() for item in self.recovery_order],
        }


class CleanupPlanner(object):
    """Pure planning logic over a registry snapshot."""

    def __init__(self, policy: Optional[CleanupPolicy] = None):
        self.policy = policy or CleanupPolicy()

    def evaluate(
        self, registry: TempFileRegistry, now: Optional[float] = None
    ) -> CleanupReport:
        if now is None:
            now = _current_time()
        files, mappings = registry.snapshot()
        mappings_by_file = {}  # type: Dict[str, List[MappingState]]
        for mapping in mappings:
            mappings_by_file.setdefault(mapping.file_id, []).append(mapping)

        decisions = []  # type: List[FileDecision]
        for target in sorted(files, key=lambda item: (item.created_at, item.file_id)):
            decisions.append(
                self._decision(
                    target, mappings_by_file.get(target.file_id, []), float(now)
                )
            )

        report = CleanupReport(generated_at=float(now), policy=self.policy, decisions=decisions)
        report.leaked_files = [
            decision
            for decision in decisions
            if decision.is_leak and decision.state != FileState.DELETED.value
        ]
        creation_policy = getattr(registry, "creation_age_policy", None)
        report.misdelete_risks = CreationAgeCleaner(
            creation_policy or CreationAgePolicy()
        ).audit(decisions, float(now))
        report.recovery_order = self._recovery_order(decisions, float(now))
        report.summary = self._summary(decisions, report.misdelete_risks)
        return report

    def _decision(
        self,
        target: RuntimeFile,
        mappings: Sequence[MappingState],
        now: float,
    ) -> FileDecision:
        safe_time, constraints, blockers, blocker_reasons = self._safe_time(
            target, mappings
        )
        leak_reasons = self._leak_reasons(target)
        state_value = target.state.value
        eligible = (
            safe_time is not None
            and safe_time <= now
            and state_value
            not in (FileState.DELETED.value, FileState.CLAIMED.value)
        )
        if state_value == FileState.DELETED.value:
            risk_level = "deleted"
        elif safe_time is None:
            risk_level = "blocked"
        elif safe_time > now:
            risk_level = "waiting"
        elif state_value == FileState.CLAIMED.value:
            risk_level = "claimed"
        else:
            risk_level = "safe"

        return FileDecision(
            file_id=target.file_id,
            path=target.path,
            query_id=target.query_id,
            session_id=target.session_id,
            workload=target.workload,
            attempt=target.attempt,
            state=state_value,
            disposition=target.disposition,
            created_at=target.created_at,
            completed_at=target.completed_at,
            canceled_at=target.canceled_at,
            crashed_at=target.crashed_at,
            restarted_at=target.restarted_at,
            recovered_at=target.recovered_at,
            retry_attempt=target.retry_attempt,
            safe_delete_after=safe_time,
            eligible=eligible,
            is_leak=bool(leak_reasons),
            leak_reasons=leak_reasons,
            risk_level=risk_level,
            mapping_ids=list(target.mapping_ids),
            active_mapping_ids=sorted(target.active_mapping_ids),
            blocking_mapping_ids=blockers,
            blocking_reasons=blocker_reasons,
            read_count=target.read_count,
            last_read_at=target.last_read_at,
            constraints=constraints,
            notes=list(target.notes),
        )

    def _safe_time(
        self, target: RuntimeFile, mappings: Sequence[MappingState]
    ):
        policy = self.policy
        constraints = []  # type: List[TimeConstraint]
        finite_times = []  # type: List[float]
        blockers = []  # type: List[str]
        blocker_reasons = []  # type: List[str]

        def add_finite(
            kind: str,
            release_at: Optional[float],
            grace: float,
            detail: str,
            mapping_id: Optional[str] = None,
        ) -> None:
            safe_at = None if release_at is None else float(release_at) + float(grace)
            constraints.append(
                TimeConstraint(kind, release_at, grace, safe_at, detail, mapping_id)
            )
            if safe_at is not None:
                finite_times.append(safe_at)

        def add_blocker(
            kind: str, detail: str, mapping_id: Optional[str] = None
        ) -> None:
            constraints.append(
                TimeConstraint(kind, None, 0.0, None, detail, mapping_id)
            )
            if mapping_id is not None:
                blockers.append(mapping_id)
            blocker_reasons.append(detail)

        add_finite(
            "creation_min_age",
            target.created_at,
            policy.min_age_seconds,
            "creation-time floor (not a sufficient cleanup criterion)",
        )
        if target.completed_at is not None:
            add_finite(
                "completion_settle",
                target.completed_at,
                policy.completion_grace_seconds,
                "completion event plus settle grace",
            )
        if target.canceled_at is not None and target.disposition != "reused":
            add_finite(
                "cancel_settle",
                target.canceled_at,
                policy.cancel_grace_seconds,
                "cancellation propagation grace",
            )
        if target.crashed_at is not None and target.disposition != "reused":
            if target.recovered_at is not None:
                add_finite(
                    "crash_recovery_settle",
                    target.recovered_at,
                    policy.recovery_grace_seconds,
                    "crash recovery completed plus grace",
                )
            elif target.restarted_at is not None:
                add_finite(
                    "process_restart_settle",
                    target.restarted_at,
                    policy.restart_grace_seconds,
                    "process restart reconciliation grace",
                )
            else:
                add_blocker(
                    "crash_recovery_required",
                    "owner process crashed without restart/recovery event",
                )

        for mapping in mappings:
            if mapping.file_id != target.file_id:
                continue
            if mapping.stale and mapping.reconciled_at is not None:
                add_finite(
                    "stale_mapping_reconciled",
                    mapping.reconciled_at,
                    policy.read_grace_seconds,
                    "stale mapping %s from a dead process was reconciled"
                    % mapping.mapping_id,
                    mapping.mapping_id,
                )
                continue
            if mapping.stale:
                add_blocker(
                    "stale_mapping_unreconciled",
                    "stale mapping %s has no reconciliation time" % mapping.mapping_id,
                    mapping.mapping_id,
                )
                continue
            if mapping.closed_at is not None:
                release_at = max(
                    float(mapping.closed_at),
                    float(mapping.last_read_at or mapping.closed_at),
                )
                add_finite(
                    "mapping_release",
                    release_at,
                    policy.read_grace_seconds,
                    "mapping %s closed; last repeated read at %s"
                    % (mapping.mapping_id, mapping.last_read_at),
                    mapping.mapping_id,
                )
                continue
            if mapping.suspect or (
                target.crashed_at is not None and target.restarted_at is None
            ):
                add_blocker(
                    "active_mapping_owner_crashed",
                    "mapping %s is still referenced after owner crash"
                    % mapping.mapping_id,
                    mapping.mapping_id,
                )
            else:
                add_blocker(
                    "active_mapping",
                    "mapping %s is open for reader %s; repeated reads may occur"
                    % (mapping.mapping_id, mapping.reader_id),
                    mapping.mapping_id,
                )

        if target.disposition == "reused" or target.reuse_requested:
            if target.query_completed_at is not None:
                add_finite(
                    "retry_completion_settle",
                    target.query_completed_at,
                    policy.completion_grace_seconds,
                    "retry query completed after reusing this file",
                )
            else:
                add_blocker(
                    "retry_dependency",
                    "file is reused by query retry %s; wait for retry completion"
                    % target.retry_attempt,
                )

        blocked = any(constraint.safe_at is None for constraint in constraints)
        safe_delete_after = None if blocked or not finite_times else max(finite_times)
        return safe_delete_after, constraints, blockers, blocker_reasons

    def _leak_reasons(self, target: RuntimeFile) -> List[str]:
        reasons = []  # type: List[str]
        if target.state == FileState.DELETED:
            return reasons
        if target.canceled_at is not None and target.disposition != "reused":
            reasons.append("transaction_canceled")
        if target.crashed_at is not None and target.disposition != "reused":
            reasons.append("process_crash")
        if target.state == FileState.ORPHANED:
            reasons.append("orphaned_after_recovery")
        if target.state == FileState.SUPERSEDED or target.disposition == "superseded":
            reasons.append("superseded_by_same_query_retry")
        if target.disposition == "abandoned":
            reasons.append("abandoned_during_recovery")
        return list(dict.fromkeys(reasons))

    def _recovery_order(
        self, decisions: Sequence[FileDecision], now: float
    ) -> List[RecoveryStep]:
        steps = []  # type: List[RecoveryStep]
        order = 1

        def add(
            phase: str,
            action: str,
            target: Optional[str] = None,
            reason: str = "",
            safe_after: Optional[float] = None,
            depends_on: Optional[List[str]] = None,
        ) -> str:
            nonlocal order
            step_id = "step-%02d" % order
            steps.append(
                RecoveryStep(
                    step_id=step_id,
                    order=order,
                    phase=phase,
                    action=action,
                    target=target,
                    reason=reason,
                    safe_delete_after=safe_after,
                    depends_on=depends_on or [],
                )
            )
            order += 1
            return step_id

        replay_id = add(
            "replay",
            "Deduplicate and replay creation/completion/mapping/event log",
            reason="Event IDs make restart replay idempotent; sequence and timestamp preserve order.",
        )
        crashed = sorted(
            {
                decision.session_id
                for decision in decisions
                if decision.crashed_at is not None
                and decision.state != FileState.DELETED.value
            }
        )
        crash_id = None
        if crashed:
            crash_id = add(
                "reconcile_crash",
                "Invalidate mappings owned by crashed processes and wait for restart/recovery",
                target=",".join(crashed),
                reason="Creation age cannot distinguish a dead process from a reader still mapping the file.",
                depends_on=[replay_id],
            )

        retries = sorted(
            {
                (decision.query_id, decision.retry_attempt)
                for decision in decisions
                if decision.retry_attempt is not None
            }
        )
        retry_id = None
        if retries:
            retry_id = add(
                "resolve_retry",
                "Link same-query attempts; mark old files superseded unless explicitly reused",
                target=";".join("%s->attempt-%s" % item for item in retries),
                reason="Retry must not recompute or delete a file still referenced by the new attempt.",
                depends_on=[crash_id] if crash_id else [replay_id],
            )

        audit_id = add(
            "audit_mappings",
            "Count repeated reads and compute max mapping/read/cancel/recovery safe time",
            reason="Every active or recently read mapping extends the safe deletion boundary.",
            depends_on=[retry_id] if retry_id else ([crash_id] if crash_id else [replay_id]),
        )

        deletion_dependencies = [audit_id]
        eligible = [decision for decision in decisions if decision.eligible]
        eligible.sort(
            key=lambda item: (
                item.safe_delete_after is None,
                item.safe_delete_after if item.safe_delete_after is not None else 0.0,
                item.file_id,
            )
        )
        for decision in eligible:
            add(
                "delete_file",
                "Atomically claim and delete safe spill file",
                target=decision.file_id,
                reason="; ".join(decision.leak_reasons or ["safe lifecycle boundary"]),
                safe_after=decision.safe_delete_after,
                depends_on=deletion_dependencies,
            )

        blocked = [
            decision
            for decision in decisions
            if decision.safe_delete_after is None
            and decision.state != FileState.DELETED.value
        ]
        if blocked:
            add(
                "manual_or_wait",
                "Keep blocked files and resolve active mappings/unrecovered crash/retry dependency",
                target=",".join(item.file_id for item in blocked),
                reason="These files have no finite safe deletion time under observed events.",
                depends_on=[audit_id],
            )

        add(
            "verify",
            "Verify path removal, record deletion events, and re-run safety audit",
            reason="Concurrent cleaners use atomic claims; missing files are idempotent.",
            depends_on=[steps[-1].step_id] if steps else [audit_id],
        )
        return steps

    def _summary(
        self,
        decisions: Sequence[FileDecision],
        risks: Sequence[MisdeleteRisk],
    ) -> Dict[str, Any]:
        state_counts = {}  # type: Dict[str, int]
        for decision in decisions:
            state_counts[decision.state] = state_counts.get(decision.state, 0) + 1
        eligible = [item for item in decisions if item.eligible]
        future_times = [
            item.safe_delete_after
            for item in decisions
            if item.safe_delete_after is not None and item.safe_delete_after > 0
        ]
        return {
            "file_count": len(decisions),
            "deleted_count": sum(
                1 for item in decisions if item.state == FileState.DELETED.value
            ),
            "leak_count": sum(1 for item in decisions if item.is_leak),
            "eligible_now_count": len(eligible),
            "blocked_count": sum(1 for item in decisions if item.safe_delete_after is None),
            "misdelete_risk_count": len(risks),
            "state_counts": state_counts,
            "earliest_safe_delete_after": min(future_times) if future_times else None,
        }


class CreationAgeCleaner(object):
    """Simulate the unsafe legacy policy that selects by creation time."""

    def __init__(self, policy: Optional[CreationAgePolicy] = None):
        self.policy = policy or CreationAgePolicy()

    def selected(
        self, decisions: Sequence[FileDecision], now: float
    ) -> List[FileDecision]:
        cutoff = float(now) - self.policy.max_age_seconds
        return [
            decision
            for decision in decisions
            if decision.state != FileState.DELETED.value
            and decision.created_at <= cutoff
        ]

    def audit(
        self, decisions: Sequence[FileDecision], now: float
    ) -> List[MisdeleteRisk]:
        risks = []  # type: List[MisdeleteRisk]
        for decision in self.selected(decisions, now):
            cutoff = decision.created_at + self.policy.max_age_seconds
            age = float(now) - decision.created_at
            if decision.safe_delete_after is None:
                risk_type = "unbounded_protection"
                detail = (
                    "Creation-age cleaner would select this file at now=%s, but "
                    "safe deletion is blocked: %s"
                    % (now, "; ".join(decision.blocking_reasons) or "unknown active reference")
                )
            elif decision.safe_delete_after > now:
                risk_type = "before_safe_delete_time"
                detail = (
                    "Creation-age cleaner selects at now=%s (created_at + max_age=%s), "
                    "but safe_delete_after=%s"
                    % (now, cutoff, decision.safe_delete_after)
                )
            else:
                continue
            risks.append(
                MisdeleteRisk(
                    file_id=decision.file_id,
                    path=decision.path,
                    selected_at=float(now),
                    creation_age_seconds=age,
                    creation_cutoff_at=cutoff,
                    safe_delete_after=decision.safe_delete_after,
                    risk_type=risk_type,
                    blocking_mapping_ids=list(decision.blocking_mapping_ids),
                    detail=detail,
                )
            )
        return risks


def _current_time() -> float:
    import time

    return time.time()
