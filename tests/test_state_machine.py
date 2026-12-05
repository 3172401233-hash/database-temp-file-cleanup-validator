import unittest

from tempcleanup.model import FileState
from tempcleanup.state_machine import IllegalTransitionError, TempFileStateMachine


class TempFileStateMachineTest(unittest.TestCase):
    def test_normal_spill_to_deletion_path(self):
        machine = TempFileStateMachine("f1")
        machine.transition(FileState.COMPLETED, 10, "write done")
        machine.transition(FileState.MAPPED, 20, "mmap")
        machine.transition(FileState.READING, 21, "read")
        machine.transition(FileState.MAPPED, 22, "read done")
        machine.transition(FileState.COMPLETED, 30, "mapping closed")
        machine.transition(FileState.CLAIMED, 40, "cleaner")
        machine.transition(FileState.DELETED, 41, "unlinked")

        self.assertEqual(machine.state, FileState.DELETED)
        self.assertEqual(
            [change.after for change in machine.history[-2:]],
            [FileState.CLAIMED.value, FileState.DELETED.value],
        )
        self.assertEqual(len(machine.history), 8)

    def test_cancellation_waits_for_mapping_release(self):
        machine = TempFileStateMachine("f1")
        machine.transition(FileState.COMPLETED, 10)
        machine.transition(FileState.MAPPED, 20)
        machine.transition(FileState.CANCEL_PENDING, 30, "cancel")
        self.assertEqual(machine.state, FileState.CANCEL_PENDING)

        machine.transition(FileState.CANCELED, 40, "reader closed")
        machine.transition(FileState.CLAIMED, 50)
        machine.transition(FileState.DELETED, 51)
        self.assertEqual(machine.state, FileState.DELETED)

    def test_crash_restart_recovery_order(self):
        machine = TempFileStateMachine("f1")
        machine.transition(FileState.COMPLETED, 10)
        machine.transition(FileState.MAPPED, 20)
        machine.transition(FileState.CRASHED, 30, "pid died")
        machine.transition(FileState.RECOVERING, 40, "restart")
        machine.transition(FileState.ORPHANED, 50, "retry uses new files")
        machine.transition(FileState.CLAIMED, 60)
        machine.transition(FileState.DELETED, 61)
        self.assertEqual(machine.state, FileState.DELETED)

    def test_retry_supersede_path(self):
        machine = TempFileStateMachine("f-old")
        machine.transition(FileState.CRASHED, 30)
        machine.transition(FileState.RECOVERING, 40)
        machine.transition(FileState.SUPERSEDED, 41, "attempt 2")
        machine.transition(FileState.CLAIMED, 50)
        machine.transition(FileState.DELETED, 51)
        self.assertEqual(machine.state, FileState.DELETED)

    def test_illegal_jump_is_rejected(self):
        machine = TempFileStateMachine("f1")
        with self.assertRaises(IllegalTransitionError):
            machine.transition(FileState.DELETED)
        machine.transition(FileState.COMPLETED)
        with self.assertRaises(IllegalTransitionError):
            machine.transition(FileState.DELETED)
        self.assertEqual(machine.state, FileState.COMPLETED)

    def test_failed_claim_can_be_retried(self):
        machine = TempFileStateMachine("f1")
        machine.transition(FileState.ORPHANED, 1)
        machine.transition(FileState.CLAIMED, 2)
        machine.transition(FileState.DELETE_FAILED, 3, "permission denied")
        self.assertTrue(machine.can_transition(FileState.CLAIMED))
        machine.transition(FileState.CLAIMED, 4)
        machine.transition(FileState.DELETED, 5)
        self.assertEqual(machine.state, FileState.DELETED)

    def test_deleted_is_terminal(self):
        machine = TempFileStateMachine("f1")
        machine.transition(FileState.CLAIMED)
        machine.transition(FileState.DELETED)
        self.assertFalse(machine.can_transition(FileState.CLAIMED))
        with self.assertRaises(IllegalTransitionError):
            machine.transition(FileState.CLAIMED)


if __name__ == "__main__":
    unittest.main()
