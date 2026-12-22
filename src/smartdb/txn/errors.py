"""Error types raised by the transaction system."""
from __future__ import annotations

from ..interfaces import SmartDBError


class TransactionError(SmartDBError):
    """Base class for transaction errors."""


class TransactionStateError(TransactionError):
    """An operation was attempted in an invalid transaction state."""


class WriteConflictError(TransactionError):
    """Two transactions tried to change the same row (first updater wins)."""


class DeadlockError(TransactionError):
    """The transaction was chosen as a deadlock victim and must roll back."""


class LockTimeoutError(TransactionError):
    """A lock could not be acquired before the timeout expired."""


class SimulatedCrash(Exception):
    """Raised by crash-injection points to mimic a process crash in tests."""
