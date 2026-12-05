"""Strict lifecycle state machine for temporary spill files."""

from dataclasses import dataclass
from typing import Dict, List, Optional, Set

from .model import FileState


class IllegalTransitionError(ValueError):
    """Raised when a file aggregate attempts an unsupported state transition."""


@dataclass(frozen=True)
class StateChange(object):
    at: float
    before: str
    after: str
    reason: str


# The graph is intentionally explicit.  Recovery code must move through
# RECOVERING before choosing ORPHANED/SUPERSEDED/COMPLETED, and a claimed
# file can only end as DELETED or return to DELETE_FAILED for retry.
ALLOWED_TRANSITIONS = {
    FileState.CREATED: {
        FileState.COMPLETED,
        FileState.MAPPED,
        FileState.CANCEL_PENDING,
        FileState.CRASHED,
        FileState.ORPHANED,
        FileState.SUPERSEDED,
        FileState.CLAIMED,
    },
    FileState.COMPLETED: {
        FileState.MAPPED,
        FileState.CANCEL_PENDING,
        FileState.CANCELED,
        FileState.CRASHED,
        FileState.ORPHANED,
        FileState.SUPERSEDED,
        FileState.CLAIMED,
    },
    FileState.MAPPED: {
        FileState.READING,
        FileState.COMPLETED,
        FileState.CANCEL_PENDING,
        FileState.CRASHED,
    },
    FileState.READING: {
        FileState.MAPPED,
        FileState.COMPLETED,
        FileState.CANCEL_PENDING,
        FileState.CRASHED,
    },
    FileState.CANCEL_PENDING: {
        FileState.CANCELED,
        FileState.COMPLETED,
        FileState.CRASHED,
    },
    FileState.CANCELED: {
        FileState.RECOVERING,
        FileState.ORPHANED,
        FileState.SUPERSEDED,
        FileState.CRASHED,
        FileState.CLAIMED,
    },
    FileState.CRASHED: {
        FileState.RECOVERING,
        FileState.ORPHANED,
        FileState.SUPERSEDED,
        FileState.CANCELED,
    },
    FileState.RECOVERING: {
        FileState.COMPLETED,
        FileState.CANCELED,
        FileState.ORPHANED,
        FileState.SUPERSEDED,
    },
    FileState.ORPHANED: {FileState.CLAIMED},
    FileState.SUPERSEDED: {FileState.CLAIMED},
    FileState.CLAIMED: {FileState.DELETED, FileState.DELETE_FAILED},
    FileState.DELETE_FAILED: {FileState.CLAIMED},
    FileState.DELETED: set(),
}  # type: Dict[FileState, Set[FileState]]


class TempFileStateMachine(object):
    """Tracks one file's state and an auditable transition history."""

    def __init__(self, file_id: str, initial: FileState = FileState.CREATED):
        self.file_id = file_id
        self.state = initial
        self.history = [
            StateChange(at=0.0, before="", after=initial.value, reason="registered")
        ]  # type: List[StateChange]

    def can_transition(self, target: FileState) -> bool:
        return target == self.state or target in ALLOWED_TRANSITIONS[self.state]

    def transition(
        self,
        target: FileState,
        at: float = 0.0,
        reason: str = "",
    ) -> FileState:
        if target == self.state:
            return self.state
        if target not in ALLOWED_TRANSITIONS.get(self.state, set()):
            raise IllegalTransitionError(
                "file %s: illegal transition %s -> %s (%s)"
                % (self.file_id, self.state.value, target.value, reason)
            )
        change = StateChange(
            at=float(at),
            before=self.state.value,
            after=target.value,
            reason=reason,
        )
        self.state = target
        self.history.append(change)
        return self.state

    def history_dicts(self) -> List[Dict[str, object]]:
        return [
            {
                "at": change.at,
                "from": change.before,
                "to": change.after,
                "reason": change.reason,
            }
            for change in self.history
        ]
