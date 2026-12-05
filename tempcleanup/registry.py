"""Event-sourced, thread-safe registry for temporary spill files."""

import copy
import threading
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .model import (
    CleanupInput,
    EventType,
    FileState,
    LifecycleEvent,
    MappingReference,
    TempFileRecord,
)
from .state_machine import TempFileStateMachine


@dataclass
class MappingState(MappingReference):
    """Mutable mapping reference with crash-reconciliation annotations."""

    suspect: bool = False
    stale: bool = False
    reconciled_at: Optional[float] = None


@dataclass
class RuntimeFile(object):
    file_id: str
    path: str
    query_id: str
    session_id: str
    created_at: float
    segments: List[Any] = field(default_factory=list)
    workload: str = "sort"
    attempt: int = 1
    owner_pid: Optional[int] = None
    size_bytes: int = 0
    completed_at: Optional[float] = None
    canceled_at: Optional[float] = None
    crashed_at: Optional[float] = None
    restarted_at: Optional[float] = None
    recovered_at: Optional[float] = None
    query_completed_at: Optional[float] = None
    retry_attempt: Optional[int] = None
    disposition: str = "active"
    reuse_requested: bool = False
    read_count: int = 0
    last_read_at: Optional[float] = None
    active_reads: int = 0
    mapping_ids: List[str] = field(default_factory=list)
    active_mapping_ids: set = field(default_factory=set)
    delete_claim: Optional[str] = None
    claimed_at: Optional[float] = None
    deleted_at: Optional[float] = None
    delete_error: Optional[str] = None
    notes: List[str] = field(default_factory=list)
    machine: TempFileStateMachine = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self.machine = TempFileStateMachine(self.file_id)

    @property
    def state(self) -> FileState:
        return self.machine.state


@dataclass
class SessionState(object):
    session_id: str
    current_pid: Optional[int] = None
    alive: bool = True
    started_at: float = 0.0
    crashed_at: Optional[float] = None
    restarted_at: Optional[float] = None
    restart_count: int = 0


@dataclass
class QueryAttemptState(object):
    query_id: str
    attempt: int
    session_id: str
    status: str = "active"
    started_at: float = 0.0
    canceled_at: Optional[float] = None
    crashed_at: Optional[float] = None
    retried_at: Optional[float] = None
    completed_at: Optional[float] = None


class TempFileRegistry(object):
    """In-memory aggregate store; all mutating operations are locked."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.files = {}  # type: Dict[str, RuntimeFile]
        self.mappings = {}  # type: Dict[str, MappingState]
        self.events = {}  # type: Dict[str, LifecycleEvent]
        self.sessions = {}  # type: Dict[str, SessionState]
        self.query_attempts = {}  # type: Dict[Tuple[str, int], QueryAttemptState]
        self.deleted_paths = set()  # type: set
        self.policy = None
        self.creation_age_policy = None

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    def snapshot(self) -> Tuple[List[RuntimeFile], List[MappingState]]:
        with self._lock:
            files = [copy.deepcopy(item) for item in self.files.values()]
            mappings = [copy.deepcopy(item) for item in self.mappings.values()]
            return files, mappings

    def register_file_record(self, record: TempFileRecord) -> RuntimeFile:
        with self._lock:
            existing = self.files.get(record.file_id)
            if existing is not None:
                existing.path = record.path
                existing.query_id = record.query_id
                existing.session_id = record.session_id
                existing.segments = list(record.segments)
                existing.workload = record.workload
                existing.attempt = record.attempt
                existing.owner_pid = record.owner_pid
                existing.size_bytes = record.size_bytes
                if record.completed_at is not None:
                    existing.completed_at = record.completed_at
                    if existing.state == FileState.CREATED:
                        existing.machine.transition(
                            FileState.COMPLETED,
                            record.completed_at,
                            "record includes completion time",
                        )
                self._ensure_session(record.session_id, record.owner_pid, record.created_at)
                self._ensure_query_attempt(
                    record.query_id, record.attempt, record.session_id, record.created_at
                )
                return existing

            runtime = RuntimeFile(
                file_id=record.file_id,
                path=record.path,
                query_id=record.query_id,
                session_id=record.session_id,
                created_at=record.created_at,
                segments=list(record.segments),
                workload=record.workload,
                attempt=record.attempt,
                owner_pid=record.owner_pid,
                size_bytes=record.size_bytes,
                completed_at=record.completed_at,
            )
            if record.completed_at is not None:
                runtime.machine.transition(
                    FileState.COMPLETED,
                    record.completed_at,
                    "record includes completion time",
                )
            self.files[record.file_id] = runtime
            self._ensure_session(record.session_id, record.owner_pid, record.created_at)
            self._ensure_query_attempt(
                record.query_id, record.attempt, record.session_id, record.created_at
            )
            return runtime

    def register_mapping(self, reference: MappingReference) -> MappingState:
        with self._lock:
            existing = self.mappings.get(reference.mapping_id)
            if existing is not None:
                existing.file_id = reference.file_id
                existing.reader_id = reference.reader_id
                existing.session_id = reference.session_id
                existing.opened_at = reference.opened_at
                existing.segment_id = reference.segment_id
                existing.range = reference.range
                existing.pid = reference.pid
                existing.closed_at = reference.closed_at
                existing.last_read_at = reference.last_read_at
                existing.read_count = reference.read_count
                existing.active = reference.active
                mapping = existing
            else:
                mapping = MappingState(
                    mapping_id=reference.mapping_id,
                    file_id=reference.file_id,
                    reader_id=reference.reader_id,
                    session_id=reference.session_id,
                    opened_at=reference.opened_at,
                    segment_id=reference.segment_id,
                    range=reference.range,
                    pid=reference.pid,
                    closed_at=reference.closed_at,
                    last_read_at=reference.last_read_at,
                    read_count=reference.read_count,
                    active=reference.active,
                )
                self.mappings[mapping.mapping_id] = mapping

            file_record = self.files.get(mapping.file_id)
            if file_record is not None:
                if mapping.mapping_id not in file_record.mapping_ids:
                    file_record.mapping_ids.append(mapping.mapping_id)
                if mapping.is_active:
                    file_record.active_mapping_ids.add(mapping.mapping_id)
                    self._move_to_mapped(file_record, mapping.opened_at, "mapping reference")
                if mapping.last_read_at is not None:
                    file_record.last_read_at = max(
                        file_record.last_read_at or mapping.last_read_at,
                        mapping.last_read_at,
                    )
                    file_record.read_count += max(0, mapping.read_count)
            self._ensure_session(mapping.session_id, mapping.pid, mapping.opened_at)
            return mapping

    def apply_event(self, event: LifecycleEvent) -> bool:
        with self._lock:
            if event.event_id and event.event_id in self.events:
                return False
            if event.event_id:
                self.events[event.event_id] = event

            handler = {
                EventType.FILE_CREATED: self._on_file_created,
                EventType.FILE_COMPLETED: self._on_file_completed,
                EventType.MAPPING_OPENED: self._on_mapping_opened,
                EventType.READ_STARTED: self._on_read_started,
                EventType.READ_COMPLETED: self._on_read_completed,
                EventType.READ_OCCURRED: self._on_read_occurred,
                EventType.MAPPING_CLOSED: self._on_mapping_closed,
                EventType.QUERY_CANCELED: self._on_query_canceled,
                EventType.TRANSACTION_CANCELED: self._on_query_canceled,
                EventType.PROCESS_CRASHED: self._on_process_crashed,
                EventType.PROCESS_RESTARTED: self._on_process_restarted,
                EventType.QUERY_RETRIED: self._on_query_retried,
                EventType.RECOVERY_COMPLETED: self._on_recovery_completed,
                EventType.QUERY_COMPLETED: self._on_query_completed,
                EventType.FILE_DELETED: self._on_file_deleted,
            }.get(event.event_type)
            if handler is None:
                raise ValueError("unknown event type: %s" % event.event_type)
            handler(event)
            return True

    def claim_for_deletion(
        self, file_id: str, cleaner_id: str, at: float
    ) -> bool:
        with self._lock:
            target = self.files.get(file_id)
            if target is None or target.state == FileState.DELETED:
                return False
            if target.state == FileState.CLAIMED:
                return False
            if target.active_mapping_ids:
                return False
            if not target.machine.can_transition(FileState.CLAIMED):
                return False
            target.machine.transition(
                FileState.CLAIMED, at, "claimed by %s" % cleaner_id
            )
            target.delete_claim = cleaner_id
            target.claimed_at = at
            target.delete_error = None
            return True

    def mark_deleted(self, file_id: str, cleaner_id: str, at: float) -> None:
        with self._lock:
            target = self.files[file_id]
            target.machine.transition(
                FileState.DELETED, at, "deleted by %s" % cleaner_id
            )
            target.deleted_at = at
            target.delete_claim = cleaner_id
            self.deleted_paths.add(target.path)

    def mark_delete_failed(self, file_id: str, error: str, at: float) -> None:
        with self._lock:
            target = self.files[file_id]
            target.delete_error = error
            if target.state == FileState.CLAIMED:
                target.machine.transition(
                    FileState.DELETE_FAILED, at, "backend deletion failed: %s" % error
                )

    def build_report_inputs(self) -> Tuple[List[RuntimeFile], List[MappingState]]:
        return self.snapshot()

    # ------------------------------------------------------------------
    # Event handlers (called with the registry lock held)
    # ------------------------------------------------------------------

    def _ensure_session(
        self, session_id: Optional[str], pid: Optional[int], at: float
    ) -> SessionState:
        session_key = session_id or "unknown-session"
        session = self.sessions.get(session_key)
        if session is None:
            session = SessionState(
                session_id=session_key, current_pid=pid, started_at=at
            )
            self.sessions[session_key] = session
        elif pid is not None:
            session.current_pid = pid
        return session

    def _ensure_query_attempt(
        self,
        query_id: Optional[str],
        attempt: int,
        session_id: Optional[str],
        at: float,
    ) -> QueryAttemptState:
        query_key = query_id or "unknown-query"
        session_key = session_id or "unknown-session"
        key = (query_key, attempt)
        attempt_state = self.query_attempts.get(key)
        if attempt_state is None:
            attempt_state = QueryAttemptState(
                query_id=query_key,
                attempt=attempt,
                session_id=session_key,
                started_at=at,
            )
            self.query_attempts[key] = attempt_state
        return attempt_state

    def _get_or_create_file(self, event: LifecycleEvent) -> RuntimeFile:
        file_id = event.file_id or ("event-file-%s" % event.event_id)
        target = self.files.get(file_id)
        if target is not None:
            return target
        target = RuntimeFile(
            file_id=file_id,
            path=event.path or file_id,
            query_id=event.query_id or "unknown-query",
            session_id=event.session_id or "unknown-session",
            created_at=event.at,
            segments=list(event.range and [event.range] or []),
            workload=event.workload,
            size_bytes=event.size_bytes,
            owner_pid=event.pid,
        )
        self.files[file_id] = target
        self._ensure_session(target.session_id, target.owner_pid, event.at)
        self._ensure_query_attempt(target.query_id, target.attempt, target.session_id, event.at)
        return target

    def _get_or_create_mapping(self, event: LifecycleEvent) -> MappingState:
        mapping_id = event.mapping_id or ("mapping-%s" % event.event_id)
        mapping = self.mappings.get(mapping_id)
        if mapping is None:
            mapping = MappingState(
                mapping_id=mapping_id,
                file_id=event.file_id or "",
                reader_id=event.reader_id or "unknown-reader",
                session_id=event.session_id or "unknown-session",
                opened_at=event.at,
                segment_id=event.segment_id,
                range=event.range,
                pid=event.pid,
            )
            self.mappings[mapping_id] = mapping
        return mapping

    def _move_to_mapped(self, target: RuntimeFile, at: float, reason: str) -> None:
        if target.state in (FileState.COMPLETED, FileState.CREATED):
            target.machine.transition(FileState.MAPPED, at, reason)
        elif target.state == FileState.RECOVERING and target.completed_at is not None:
            target.machine.transition(FileState.COMPLETED, at, "recovery reuse completed")
            target.machine.transition(FileState.MAPPED, at, reason)

    def _after_mapping_release(self, target: RuntimeFile, at: float, reason: str) -> None:
        if target.active_mapping_ids:
            return
        if target.state == FileState.READING:
            target.machine.transition(FileState.MAPPED, at, "read finished during close")
        if target.state == FileState.MAPPED:
            target.machine.transition(FileState.COMPLETED, at, reason)
        elif target.state == FileState.CANCEL_PENDING:
            target.machine.transition(FileState.CANCELED, at, reason)

    def _on_file_created(self, event: LifecycleEvent) -> None:
        target = self._get_or_create_file(event)
        if event.path:
            target.path = event.path
        if event.size_bytes:
            target.size_bytes = event.size_bytes
        if event.range is not None:
            if not any(seg.segment_id == event.range.segment_id for seg in target.segments):
                target.segments.append(event.range)
        if event.at < target.created_at:
            target.created_at = event.at

    def _on_file_completed(self, event: LifecycleEvent) -> None:
        target = self._get_or_create_file(event)
        target.completed_at = event.at
        if event.size_bytes:
            target.size_bytes = event.size_bytes
        if target.state == FileState.CREATED:
            target.machine.transition(FileState.COMPLETED, event.at, "write completion event")
        elif target.state == FileState.MAPPED:
            target.notes.append("completion arrived while mapping was open")

    def _on_mapping_opened(self, event: LifecycleEvent) -> None:
        mapping = self._get_or_create_mapping(event)
        mapping.file_id = event.file_id or mapping.file_id
        mapping.reader_id = event.reader_id or mapping.reader_id
        mapping.session_id = event.session_id or mapping.session_id
        mapping.opened_at = event.at
        mapping.segment_id = event.segment_id or mapping.segment_id
        if event.range is not None:
            mapping.range = event.range
        if event.pid is not None:
            mapping.pid = event.pid
        mapping.closed_at = None
        mapping.active = None
        mapping.suspect = False
        mapping.stale = False
        mapping.reconciled_at = None

        target = self.files.get(mapping.file_id)
        if target is None:
            target = self._get_or_create_file(event)
            mapping.file_id = target.file_id
        if mapping.mapping_id not in target.mapping_ids:
            target.mapping_ids.append(mapping.mapping_id)
        target.active_mapping_ids.add(mapping.mapping_id)
        self._move_to_mapped(target, event.at, "mapping opened")

    def _record_read(self, event: LifecycleEvent, completed: bool) -> None:
        mapping = self._get_or_create_mapping(event)
        mapping.file_id = event.file_id or mapping.file_id
        mapping.read_count += max(0, event.read_count_delta)
        mapping.last_read_at = event.at
        if mapping.closed_at is not None and completed:
            # A read event after an explicit close is treated as duplicate/
            # late observation and does not reopen the mapping.
            pass

        target = self.files.get(mapping.file_id)
        if target is None:
            target = self._get_or_create_file(event)
            mapping.file_id = target.file_id
        if mapping.mapping_id not in target.mapping_ids:
            target.mapping_ids.append(mapping.mapping_id)
        target.read_count += max(0, event.read_count_delta)
        target.last_read_at = event.at
        if mapping.is_active:
            target.active_mapping_ids.add(mapping.mapping_id)
            if target.state == FileState.COMPLETED:
                target.machine.transition(FileState.MAPPED, event.at, "read observed")
            if completed and target.state == FileState.MAPPED:
                target.machine.transition(FileState.READING, event.at, "read started")
                target.active_reads += 1
                target.machine.transition(FileState.MAPPED, event.at, "read completed")
                target.active_reads = max(0, target.active_reads - 1)

    def _on_read_started(self, event: LifecycleEvent) -> None:
        self._record_read(event, completed=False)
        target = self.files.get(event.file_id or "")
        if target is not None and target.state in (FileState.MAPPED, FileState.COMPLETED):
            if target.state == FileState.COMPLETED:
                target.machine.transition(FileState.MAPPED, event.at, "read started")
            target.machine.transition(FileState.READING, event.at, "read started")
            target.active_reads += 1

    def _on_read_completed(self, event: LifecycleEvent) -> None:
        self._record_read(event, completed=True)
        target = self.files.get(event.file_id or "")
        if target is not None and target.state == FileState.READING:
            target.active_reads = max(0, target.active_reads - 1)
            target.machine.transition(FileState.MAPPED, event.at, "read completed")

    def _on_read_occurred(self, event: LifecycleEvent) -> None:
        self._record_read(event, completed=True)

    def _on_mapping_closed(self, event: LifecycleEvent) -> None:
        mapping = self._get_or_create_mapping(event)
        mapping.file_id = event.file_id or mapping.file_id
        mapping.closed_at = event.at
        mapping.active = False
        target = self.files.get(mapping.file_id)
        if target is None:
            return
        target.active_mapping_ids.discard(mapping.mapping_id)
        if mapping.last_read_at is not None:
            target.last_read_at = max(target.last_read_at or event.at, mapping.last_read_at)
        self._after_mapping_release(target, event.at, "mapping closed")

    def _on_query_canceled(self, event: LifecycleEvent) -> None:
        query_id = event.query_id or "unknown-query"
        session_id = event.session_id
        attempt = event.attempt
        attempt_state = self._ensure_query_attempt(
            query_id, attempt if attempt is not None else 1, session_id, event.at
        )
        attempt_state.status = "canceled"
        attempt_state.canceled_at = event.at
        if session_id:
            session = self._ensure_session(session_id, event.pid, event.at)
            session.alive = False

        for target in self.files.values():
            if target.query_id != query_id:
                continue
            if session_id and target.session_id != session_id:
                continue
            if attempt is not None and target.attempt != attempt and target.retry_attempt != attempt:
                continue
            if not event.file_id and target.created_at > event.at:
                continue
            target.canceled_at = event.at
            if target.state in (
                FileState.CREATED,
                FileState.COMPLETED,
                FileState.MAPPED,
                FileState.READING,
            ):
                target.machine.transition(
                    FileState.CANCEL_PENDING, event.at, "query/transaction canceled"
                )
            if target.state == FileState.CANCEL_PENDING and not target.active_mapping_ids:
                target.machine.transition(
                    FileState.CANCELED, event.at, "cancel settled without active mappings"
                )

    def _on_process_crashed(self, event: LifecycleEvent) -> None:
        session_id = event.session_id or "unknown-session"
        session = self._ensure_session(session_id, event.pid, event.at)
        session.alive = False
        session.crashed_at = event.at

        for attempt_state in self.query_attempts.values():
            if attempt_state.session_id == session_id:
                attempt_state.status = "crashed"
                attempt_state.crashed_at = event.at

        for target in self.files.values():
            matches_session = target.session_id == session_id
            matches_pid = event.pid is not None and target.owner_pid == event.pid
            if not (matches_session or matches_pid):
                continue
            if not event.file_id and target.created_at > event.at:
                continue
            target.crashed_at = event.at
            for mapping in self.mappings.values():
                if mapping.file_id != target.file_id or not mapping.is_active:
                    continue
                if mapping.opened_at > event.at:
                    continue
                if mapping.session_id == session_id or (
                    event.pid is not None and mapping.pid == event.pid
                ) or mapping.pid is None:
                    mapping.suspect = True
            if target.state in (
                FileState.CREATED,
                FileState.COMPLETED,
                FileState.MAPPED,
                FileState.READING,
                FileState.CANCEL_PENDING,
            ):
                target.machine.transition(FileState.CRASHED, event.at, "owner process crashed")

    def _on_process_restarted(self, event: LifecycleEvent) -> None:
        session_id = event.session_id or "unknown-session"
        previous_session = self.sessions.get(session_id)
        old_pid = previous_session.current_pid if previous_session is not None else None
        session = self._ensure_session(session_id, event.pid, event.at)
        session.alive = True
        session.restarted_at = event.at
        session.restart_count += 1
        if event.pid is not None:
            session.current_pid = event.pid

        for target in self.files.values():
            if target.session_id != session_id:
                continue
            if target.created_at > event.at:
                continue
            target.restarted_at = event.at
            if target.state in (FileState.CRASHED, FileState.CANCEL_PENDING):
                target.machine.transition(FileState.RECOVERING, event.at, "process restarted")

        for mapping in self.mappings.values():
            if mapping.session_id != session_id or not mapping.is_active:
                continue
            if mapping.opened_at > event.at:
                continue
            if event.pid is not None and mapping.pid is not None and mapping.pid == event.pid:
                # A mapping opened by the new process is not an old stale ref.
                continue
            if old_pid is not None and mapping.pid is not None and mapping.pid != old_pid:
                continue
            mapping.stale = True
            mapping.suspect = False
            mapping.reconciled_at = event.at
            target = self.files.get(mapping.file_id)
            if target is not None:
                target.active_mapping_ids.discard(mapping.mapping_id)

    def _on_query_retried(self, event: LifecycleEvent) -> None:
        query_id = event.query_id or "unknown-query"
        old_attempt = event.attempt
        new_attempt = event.new_attempt if event.new_attempt is not None else (
            (old_attempt or 1) + 1
        )
        session_id = event.session_id or "unknown-session"
        old_state = self._ensure_query_attempt(
            query_id, old_attempt if old_attempt is not None else 1, session_id, event.at
        )
        old_state.status = "retried"
        old_state.retried_at = event.at
        self._ensure_query_attempt(query_id, new_attempt, session_id, event.at)
        reuse = set(event.reuse_file_ids)

        for target in self.files.values():
            if target.query_id != query_id:
                continue
            if old_attempt is not None and target.attempt != old_attempt:
                continue
            target.retry_attempt = new_attempt
            target.recovered_at = event.at
            if target.file_id in reuse:
                target.reuse_requested = True
                target.disposition = "reused"
                self._recover_to_state(target, FileState.COMPLETED, event.at,
                                       "retry reuses file")
                continue
            target.disposition = "superseded"
            self._recover_to_state(target, FileState.SUPERSEDED, event.at,
                                   "old attempt superseded by retry")

    def _on_recovery_completed(self, event: LifecycleEvent) -> None:
        disposition = event.disposition or "abandon"
        if event.file_id:
            targets = [self.files[event.file_id]] if event.file_id in self.files else []
        else:
            targets = [
                target
                for target in self.files.values()
                if (not event.query_id or target.query_id == event.query_id)
                and (not event.session_id or target.session_id == event.session_id)
                and target.state in (FileState.RECOVERING, FileState.CRASHED)
            ]

        reuse = set(event.reuse_file_ids)
        for target in targets:
            target.recovered_at = event.at
            if target.file_id in reuse or disposition in ("reuse", "resume"):
                target.disposition = "reused" if disposition in ("reuse", "resume") else target.disposition
                self._recover_to_state(
                    target, FileState.COMPLETED, event.at,
                    "recovery completed: reuse/resume",
                )
            elif disposition == "superseded":
                target.disposition = "superseded"
                self._recover_to_state(
                    target, FileState.SUPERSEDED, event.at,
                    "recovery completed: superseded",
                )
            else:
                target.disposition = "abandoned"
                self._recover_to_state(
                    target, FileState.ORPHANED, event.at,
                    "recovery completed: abandoned",
                )

    def _on_query_completed(self, event: LifecycleEvent) -> None:
        query_id = event.query_id or "unknown-query"
        attempt = event.attempt
        attempt_state = self._ensure_query_attempt(
            query_id, attempt if attempt is not None else 1, event.session_id or "unknown", event.at
        )
        attempt_state.status = "completed"
        attempt_state.completed_at = event.at
        for target in self.files.values():
            if target.query_id != query_id:
                continue
            if attempt is not None and target.attempt != attempt and target.retry_attempt != attempt:
                continue
            target.query_completed_at = event.at

    def _on_file_deleted(self, event: LifecycleEvent) -> None:
        if not event.file_id or event.file_id not in self.files:
            return
        target = self.files[event.file_id]
        if target.state != FileState.DELETED:
            if target.state != FileState.CLAIMED:
                target.machine.transition(
                    FileState.CLAIMED, event.at, "external deletion event"
                )
            self.mark_deleted(event.file_id, event.cleaner_id or "event", event.at)

    def _recover_to_state(
        self, target: RuntimeFile, desired: FileState, at: float, reason: str
    ) -> None:
        if target.state == desired:
            return
        if target.state == FileState.CRASHED:
            target.machine.transition(FileState.RECOVERING, at, "begin recovery")
        if target.state == FileState.CANCEL_PENDING:
            target.machine.transition(FileState.CANCELED, at, "cancel settled")
        if target.state == FileState.CANCELED and desired in (
            FileState.ORPHANED,
            FileState.SUPERSEDED,
            FileState.RECOVERING,
        ):
            target.machine.transition(desired, at, reason)
            return
        if target.state == FileState.RECOVERING:
            target.machine.transition(desired, at, reason)
        elif target.machine.can_transition(desired):
            target.machine.transition(desired, at, reason)


def build_registry(input_data: CleanupInput) -> TempFileRegistry:
    """Build a replay-consistent registry from a complete cleanup input."""
    registry = TempFileRegistry()
    registry.policy = input_data.policy
    registry.creation_age_policy = input_data.creation_age

    for record in input_data.files:
        registry.register_file_record(record)
    for reference in input_data.mappings:
        registry.register_mapping(reference)

    ordered_events = sorted(
        input_data.events,
        key=lambda event: (event.at, event.seq),
    )
    for event in ordered_events:
        registry.apply_event(event)
    return registry
