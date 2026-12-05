"""Core data models for the local spill-file cleanup validator.

The module is intentionally metadata-only.  Timestamps are seconds since the
Unix epoch and may be supplied as ints or floats so tests can use a fixed
clock.  The code targets Python 3.8.2 and does not use newer typing syntax.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class Workload(str, Enum):
    SORT = "sort"
    HASH_AGG = "hash_agg"
    OTHER = "other"


class FileState(str, Enum):
    """Lifecycle state of one temporary spill file."""

    CREATED = "created"
    COMPLETED = "completed"
    MAPPED = "mapped"
    READING = "reading"
    CANCEL_PENDING = "cancel_pending"
    CANCELED = "canceled"
    CRASHED = "crashed"
    RECOVERING = "recovering"
    ORPHANED = "orphaned"
    SUPERSEDED = "superseded"
    CLAIMED = "claimed"
    DELETED = "deleted"
    DELETE_FAILED = "delete_failed"


class EventType(object):
    """Event names accepted by the event-sourced registry."""

    FILE_CREATED = "file_created"
    FILE_COMPLETED = "file_completed"
    MAPPING_OPENED = "mapping_opened"
    READ_STARTED = "read_started"
    READ_COMPLETED = "read_completed"
    READ_OCCURRED = "read_occurred"
    MAPPING_CLOSED = "mapping_closed"
    QUERY_CANCELED = "query_canceled"
    TRANSACTION_CANCELED = "transaction_canceled"
    PROCESS_CRASHED = "process_crashed"
    PROCESS_RESTARTED = "process_restarted"
    QUERY_RETRIED = "query_retried"
    RECOVERY_COMPLETED = "recovery_completed"
    QUERY_COMPLETED = "query_completed"
    FILE_DELETED = "file_deleted"


def _parse_optional_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    return float(value)


@dataclass
class SegmentRange(object):
    """Inclusive segment range, usually byte or key positions."""

    segment_id: str
    start: Any
    end: Any

    def __post_init__(self) -> None:
        if self.start is not None and self.end is not None and self.start > self.end:
            raise ValueError(
                "segment %s has start %r after end %r"
                % (self.segment_id, self.start, self.end)
            )

    def overlaps(self, other: "SegmentRange") -> bool:
        return self.start <= other.end and other.start <= self.end

    def contains(self, value: Any) -> bool:
        return self.start <= value <= self.end

    def to_dict(self) -> Dict[str, Any]:
        return {
            "segment_id": self.segment_id,
            "start": self.start,
            "end": self.end,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "SegmentRange":
        return cls(
            segment_id=str(data["segment_id"]),
            start=data.get("start"),
            end=data.get("end"),
        )


@dataclass
class TempFileRecord(object):
    """Static metadata for one sort/hash-aggregation temporary file."""

    file_id: str
    path: str
    query_id: str
    session_id: str
    created_at: float
    segments: List[SegmentRange] = field(default_factory=list)
    workload: str = Workload.SORT.value
    attempt: int = 1
    owner_pid: Optional[int] = None
    size_bytes: int = 0
    completed_at: Optional[float] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TempFileRecord":
        segments = [
            SegmentRange.from_dict(item)
            for item in data.get("segments", [])
        ]
        return cls(
            file_id=str(data["file_id"]),
            path=str(data["path"]),
            query_id=str(data["query_id"]),
            session_id=str(data["session_id"]),
            created_at=float(data["created_at"]),
            segments=segments,
            workload=str(data.get("workload", Workload.SORT.value)),
            attempt=int(data.get("attempt", 1)),
            owner_pid=(
                int(data["owner_pid"])
                if data.get("owner_pid") is not None
                else None
            ),
            size_bytes=int(data.get("size_bytes", 0)),
            completed_at=_parse_optional_float(data.get("completed_at")),
        )


@dataclass
class MappingReference(object):
    """A logical or OS mapping reference that can keep a spill file alive."""

    mapping_id: str
    file_id: str
    reader_id: str
    session_id: str
    opened_at: float
    segment_id: Optional[str] = None
    range: Optional[SegmentRange] = None
    pid: Optional[int] = None
    closed_at: Optional[float] = None
    last_read_at: Optional[float] = None
    read_count: int = 0
    active: Optional[bool] = None

    @property
    def is_active(self) -> bool:
        if self.active is not None:
            return bool(self.active)
        return self.closed_at is None

    def covers_segment(self, segment: Optional[SegmentRange]) -> bool:
        if self.range is not None and segment is not None:
            return self.range.overlaps(segment)
        if self.segment_id is not None and segment is not None:
            return self.segment_id == segment.segment_id
        return True

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "MappingReference":
        range_data = data.get("range") or data.get("segment_range")
        segment_range = SegmentRange.from_dict(range_data) if range_data else None
        return cls(
            mapping_id=str(data["mapping_id"]),
            file_id=str(data["file_id"]),
            reader_id=str(data.get("reader_id", "unknown-reader")),
            session_id=str(data.get("session_id", data.get("session", ""))),
            opened_at=float(data["opened_at"]),
            segment_id=data.get("segment_id"),
            range=segment_range,
            pid=data.get("pid"),
            closed_at=_parse_optional_float(data.get("closed_at")),
            last_read_at=_parse_optional_float(data.get("last_read_at")),
            read_count=int(data.get("read_count", 0)),
            active=data.get("active"),
        )


@dataclass
class LifecycleEvent(object):
    """One ordered creation, mapping, read, cancellation, crash, or retry event."""

    event_id: str
    event_type: str
    at: float
    seq: int = 0
    query_id: Optional[str] = None
    session_id: Optional[str] = None
    file_id: Optional[str] = None
    mapping_id: Optional[str] = None
    attempt: Optional[int] = None
    new_attempt: Optional[int] = None
    pid: Optional[int] = None
    reader_id: Optional[str] = None
    segment_id: Optional[str] = None
    range: Optional[SegmentRange] = None
    path: Optional[str] = None
    workload: str = Workload.SORT.value
    size_bytes: int = 0
    read_count_delta: int = 1
    reason: Optional[str] = None
    disposition: Optional[str] = None
    reuse_file_ids: List[str] = field(default_factory=list)
    cleaner_id: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "LifecycleEvent":
        range_data = data.get("range") or data.get("segment_range")
        segment_range = SegmentRange.from_dict(range_data) if range_data else None
        return cls(
            event_id=str(data.get("event_id", "")),
            event_type=str(data["event_type"]),
            at=float(data["at"]),
            seq=int(data.get("seq", 0)),
            query_id=data.get("query_id"),
            session_id=data.get("session_id"),
            file_id=data.get("file_id"),
            mapping_id=data.get("mapping_id"),
            attempt=data.get("attempt"),
            new_attempt=data.get("new_attempt"),
            pid=data.get("pid"),
            reader_id=data.get("reader_id"),
            segment_id=data.get("segment_id"),
            range=segment_range,
            path=data.get("path"),
            workload=str(data.get("workload", Workload.SORT.value)),
            size_bytes=int(data.get("size_bytes", 0)),
            read_count_delta=int(data.get("read_count_delta", 1)),
            reason=data.get("reason"),
            disposition=data.get("disposition"),
            reuse_file_ids=list(data.get("reuse_file_ids", [])),
            cleaner_id=data.get("cleaner_id"),
        )


@dataclass(frozen=True)
class CleanupPolicy(object):
    """Conservative time margins used by the safety calculator."""

    min_age_seconds: float = 0.0
    completion_grace_seconds: float = 1.0
    read_grace_seconds: float = 5.0
    cancel_grace_seconds: float = 5.0
    restart_grace_seconds: float = 5.0
    recovery_grace_seconds: float = 5.0

    @classmethod
    def from_dict(cls, data: Optional[Dict[str, Any]]) -> "CleanupPolicy":
        if not data:
            return cls()
        return cls(
            min_age_seconds=float(data.get("min_age_seconds", 0.0)),
            completion_grace_seconds=float(
                data.get("completion_grace_seconds", 1.0)
            ),
            read_grace_seconds=float(data.get("read_grace_seconds", 5.0)),
            cancel_grace_seconds=float(data.get("cancel_grace_seconds", 5.0)),
            restart_grace_seconds=float(data.get("restart_grace_seconds", 5.0)),
            recovery_grace_seconds=float(
                data.get("recovery_grace_seconds", 5.0)
            ),
        )


@dataclass(frozen=True)
class CreationAgePolicy(object):
    """Legacy cleaner policy that selects solely by file creation age."""

    max_age_seconds: float = 3600.0

    @classmethod
    def from_dict(cls, data: Optional[Dict[str, Any]]) -> "CreationAgePolicy":
        if not data:
            return cls()
        return cls(max_age_seconds=float(data.get("max_age_seconds", 3600.0)))


@dataclass
class CleanupInput(object):
    """Complete local input for one cleanup planning run."""

    files: List[TempFileRecord] = field(default_factory=list)
    mappings: List[MappingReference] = field(default_factory=list)
    events: List[LifecycleEvent] = field(default_factory=list)
    query_id: Optional[str] = None
    session_id: Optional[str] = None
    now: Optional[float] = None
    policy: CleanupPolicy = field(default_factory=CleanupPolicy)
    creation_age: CreationAgePolicy = field(default_factory=CreationAgePolicy)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "CleanupInput":
        return cls(
            files=[TempFileRecord.from_dict(item) for item in data.get("files", [])],
            mappings=[
                MappingReference.from_dict(item) for item in data.get("mappings", [])
            ],
            events=[
                LifecycleEvent.from_dict(item) for item in data.get("events", [])
            ],
            query_id=data.get("query_id"),
            session_id=data.get("session_id"),
            now=_parse_optional_float(data.get("now")),
            policy=CleanupPolicy.from_dict(data.get("policy")),
            creation_age=CreationAgePolicy.from_dict(data.get("creation_age")),
        )
