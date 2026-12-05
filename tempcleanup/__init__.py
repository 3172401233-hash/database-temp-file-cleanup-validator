"""Local state machine and safer cleanup planner for spill temporary files."""

from .cleaner import (
    CleanupError,
    CleanupOutcome,
    CleanupSkip,
    LocalFileBackend,
    MemoryFileBackend,
    TempCleaner,
    UnsafePathError,
)
from .model import (
    CleanupInput,
    CleanupPolicy,
    CreationAgePolicy,
    EventType,
    FileState,
    LifecycleEvent,
    MappingReference,
    SegmentRange,
    TempFileRecord,
    Workload,
)
from .planner import (
    CleanupPlanner,
    CleanupReport,
    CreationAgeCleaner,
    FileDecision,
    MisdeleteRisk,
    RecoveryStep,
    TimeConstraint,
)
from .registry import (
    TempFileRegistry,
    build_registry,
)
from .state_machine import IllegalTransitionError, TempFileStateMachine

__version__ = "1.0.0"

__all__ = [
    "CleanupError",
    "CleanupInput",
    "CleanupOutcome",
    "CleanupPlanner",
    "CleanupPolicy",
    "CleanupReport",
    "CleanupSkip",
    "CreationAgeCleaner",
    "CreationAgePolicy",
    "EventType",
    "FileDecision",
    "FileState",
    "IllegalTransitionError",
    "LifecycleEvent",
    "LocalFileBackend",
    "MappingReference",
    "MemoryFileBackend",
    "MisdeleteRisk",
    "RecoveryStep",
    "SegmentRange",
    "TempCleaner",
    "TempFileRecord",
    "TempFileRegistry",
    "TempFileStateMachine",
    "TimeConstraint",
    "UnsafePathError",
    "Workload",
    "build_registry",
]
