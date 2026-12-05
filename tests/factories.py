"""Shared deterministic fixtures and event builders for tests."""

from typing import List, Optional

from tempcleanup.model import (
    CleanupInput,
    CleanupPolicy,
    CreationAgePolicy,
    EventType,
    LifecycleEvent,
    MappingReference,
    SegmentRange,
    TempFileRecord,
)


NOW = 5000.0
ZERO_POLICY = CleanupPolicy(
    min_age_seconds=0.0,
    completion_grace_seconds=0.0,
    read_grace_seconds=0.0,
    cancel_grace_seconds=0.0,
    restart_grace_seconds=0.0,
    recovery_grace_seconds=0.0,
)


def range_obj(segment_id="seg-0", start=0, end=1023):
    return SegmentRange(segment_id=segment_id, start=start, end=end)


def file_record(
    file_id="f1",
    path="/spill/q1/f1.tmp",
    query_id="q1",
    session_id="s1",
    created_at=0.0,
    completed_at=100.0,
    attempt=1,
    owner_pid=100,
    segments=None,
    workload="sort",
):
    return TempFileRecord(
        file_id=file_id,
        path=path,
        query_id=query_id,
        session_id=session_id,
        created_at=created_at,
        segments=segments or [range_obj()],
        workload=workload,
        attempt=attempt,
        owner_pid=owner_pid,
        size_bytes=4096,
        completed_at=completed_at,
    )


def mapping_ref(
    mapping_id="m1",
    file_id="f1",
    session_id="s1",
    opened_at=120.0,
    closed_at=None,
    last_read_at=None,
    read_count=0,
    pid=100,
    reader_id="merge-reader-1",
    segment_id=None,
    segment_range=None,
    active=None,
):
    return MappingReference(
        mapping_id=mapping_id,
        file_id=file_id,
        reader_id=reader_id,
        session_id=session_id,
        opened_at=opened_at,
        segment_id=segment_id,
        range=segment_range,
        pid=pid,
        closed_at=closed_at,
        last_read_at=last_read_at,
        read_count=read_count,
        active=active,
    )


def event(
    event_id,
    event_type,
    at,
    seq=0,
    query_id="q1",
    session_id="s1",
    file_id=None,
    mapping_id=None,
    attempt=None,
    new_attempt=None,
    pid=None,
    reader_id=None,
    segment_id=None,
    segment_range=None,
    path=None,
    disposition=None,
    reuse_file_ids=None,
    reason=None,
    read_count_delta=1,
):
    return LifecycleEvent(
        event_id=event_id,
        event_type=event_type,
        at=at,
        seq=seq,
        query_id=query_id,
        session_id=session_id,
        file_id=file_id,
        mapping_id=mapping_id,
        attempt=attempt,
        new_attempt=new_attempt,
        pid=pid,
        reader_id=reader_id,
        segment_id=segment_id,
        range=segment_range,
        path=path,
        disposition=disposition,
        reuse_file_ids=reuse_file_ids or [],
        reason=reason,
        read_count_delta=read_count_delta,
    )


def canceled_input(
    active_mapping: bool = True,
    now: float = NOW,
    policy: CleanupPolicy = ZERO_POLICY,
    creation_max_age: float = 1000.0,
) -> CleanupInput:
    mappings = []  # type: List[MappingReference]
    if active_mapping:
        mappings.append(mapping_ref(
            mapping_id="m-active", opened_at=50.0, last_read_at=180.0, read_count=4
        ))
    events = [
        event("e-cancel", EventType.QUERY_CANCELED, 200.0, seq=1, attempt=1,
              reason="user canceled transaction"),
    ]
    return CleanupInput(
        files=[file_record()],
        mappings=mappings,
        events=events,
        now=now,
        policy=policy,
        creation_age=CreationAgePolicy(max_age_seconds=creation_max_age),
    )
