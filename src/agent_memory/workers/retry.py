"""Retry policy: error classification, exponential backoff + jitter, and poison detection (Design Spec §12.4).

Conventions (Design Spec §12.4):
- Errors fall into five categories (`domain.enums.ErrorCategory`): transient, conflict, permanent,
  resource, and security;
- Transient and resource errors enter `retry_wait` using exponential backoff plus bounded jitter;
  conflict, permanent, and security errors are never blindly retried as-is and go straight to
  `failed` (the application layer schedules re-planning or routes to diagnostics);
- Reaching `max_attempts` always transitions the job to `dead`; poison jobs (repeating the same
  error code) are terminated early so they do not block other jobs; after remediation, an explicit
  requeue creates a new attempt without erasing prior failure history;
- Backoff and poison-job parameters are versioned (`policy_version`); tests inject deterministic
  seeds (`seed`).
"""

from __future__ import annotations

import enum
import random
from collections.abc import Sequence
from dataclasses import dataclass

from agent_memory.domain.enums import ErrorCategory
from agent_memory.domain.errors import (
    AlgorithmIdentityMismatchError,
    BaselineConflictError,
    BudgetExceededError,
    CapabilityUnavailableError,
    ContentDeletedError,
    DomainError,
    IdempotencyConflictError,
    InvalidStateTransitionError,
    InvariantViolationError,
    ProjectionNotReadyError,
    ProtocolError,
    ResourceNotFoundError,
    ScopeForbiddenError,
    StaleLeaseError,
    ValidationError,
)
from agent_memory.workers.registry import JobError

#: Retryable error categories (Design Spec §12.4: transient and resource errors retry within budget)
RETRYABLE_CATEGORIES: frozenset[ErrorCategory] = frozenset(
    {ErrorCategory.TRANSIENT, ErrorCategory.RESOURCE}
)

#: Domain exception -> error category mapping (Design Spec §5.6 error semantics x §12.4 action table)
_DOMAIN_CATEGORY: tuple[tuple[type[BaseException], ErrorCategory], ...] = (
    # Conflict: head moved / baseline conflict / idempotency conflict -> app-layer re-planning (§12.4)
    (BaselineConflictError, ErrorCategory.CONFLICT),
    (IdempotencyConflictError, ErrorCategory.CONFLICT),
    (InvalidStateTransitionError, ErrorCategory.CONFLICT),
    # Security: cross-scope access / privilege violation -> cancel job and trigger security review (§12.4)
    (ScopeForbiddenError, ErrorCategory.SECURITY),
    # Resource: budget or space exhausted -> reduce concurrency and retry within budget (§12.4)
    (BudgetExceededError, ErrorCategory.RESOURCE),
    # Transient: gateway unavailable / projection not ready / stale lease -> retry after backoff (§12.4)
    (CapabilityUnavailableError, ErrorCategory.TRANSIENT),
    (ProjectionNotReadyError, ErrorCategory.TRANSIENT),
    (StaleLeaseError, ErrorCategory.TRANSIENT),
    # Permanent: unsupported schema / missing ref / permission denied / deploy error -> diagnostics (§12.4)
    (ContentDeletedError, ErrorCategory.PERMANENT),
    (ResourceNotFoundError, ErrorCategory.PERMANENT),
    (ValidationError, ErrorCategory.PERMANENT),
    (ProtocolError, ErrorCategory.PERMANENT),
    (InvariantViolationError, ErrorCategory.PERMANENT),
    (AlgorithmIdentityMismatchError, ErrorCategory.PERMANENT),
)

#: Transient transport-layer errors (DB disconnects, timeouts; Design Spec §12.4 transient examples)
_TRANSIENT_BUILTINS: tuple[type[BaseException], ...] = (
    ConnectionError,
    TimeoutError,
    OSError,
)


class RetryAction(enum.StrEnum):
    """Queue action taken after a job failure (Design Spec §12.4)."""

    RETRY_WAIT = "retry_wait"
    FAILED = "failed"
    DEAD = "dead"


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Exponential backoff with bounded jitter (Design Spec §12.4).

    Delay is `min(cap, base * 2^(attempt_no - 1))` with bounded `+/- jitter_ratio` jitter,
    still capped at `cap_seconds`. Parameters are versioned (`policy_version` is persisted
    with failure records for replay and audit). When `seed` is set, a deterministic RNG is
    derived from `(seed, job_key, attempt_no)` so identical inputs yield reproducible delays.
    """

    base_seconds: float = 2.0
    cap_seconds: float = 300.0
    jitter_ratio: float = 0.2
    policy_version: str = "retry-v1"
    seed: int | None = None

    def raw_delay(self, attempt_no: int) -> float:
        """Unjittered exponential backoff delay in seconds, capped at `cap_seconds`."""
        if attempt_no < 1:
            raise ValueError("attempt_no must be >= 1")
        exp = min(self.cap_seconds, self.base_seconds * (2 ** (attempt_no - 1)))
        return min(self.cap_seconds, exp)

    def backoff_seconds(self, attempt_no: int, *, job_key: str = "") -> float:
        """Backoff delay in seconds with bounded jitter in `[raw*(1-j), raw*(1+j)]`, capped at cap."""
        raw = self.raw_delay(attempt_no)
        # Non-cryptographic jitter; derive a deterministic RNG from (seed, job_key, attempt_no) when seeded
        rng = random.Random(None if self.seed is None else f"{self.seed}|{job_key}|{attempt_no}")
        u = rng.uniform(-1.0, 1.0)
        delay = raw * (1.0 + u * self.jitter_ratio)
        return max(0.0, min(self.cap_seconds, delay))


@dataclass(frozen=True, slots=True)
class PoisonPolicy:
    """Poison-job policy (Design Spec §12.4: never block other jobs; requeue explicitly after fix).

    A job is considered poisoned when `attempt_count` reaches `max_attempts` or when the same
    error code occurs consecutively `repeat_limit` times. `policy_version` is persisted with
    failure records.
    """

    repeat_limit: int = 3
    policy_version: str = "poison-v1"

    def is_poisoned(
        self,
        *,
        attempt_count: int,
        max_attempts: int,
        error_code: str | None,
        prior_error_codes: Sequence[str | None] = (),
    ) -> bool:
        """Return True if attempts are exhausted or the same error code repeated consecutively."""
        if attempt_count >= max_attempts:
            return True
        if not error_code:
            return False
        tail = [c for c in prior_error_codes if c]
        streak = 1
        for code in reversed(tail):
            if code != error_code:
                break
            streak += 1
        return streak >= self.repeat_limit


def classify_error(exc: BaseException) -> ErrorCategory:
    """Map an exception to an `ErrorCategory` (Design Spec §12.4).

    `JobError` declares its category explicitly; domain exceptions map per §5.6 error semantics;
    transport exceptions are treated as transient; any other unknown exception defaults to
    transient (bounded by `max_attempts` and poison detection so failures never loop forever).
    """
    if isinstance(exc, JobError):
        return exc.category
    for exc_type, category in _DOMAIN_CATEGORY:
        if isinstance(exc, exc_type):
            return category
    if isinstance(exc, _TRANSIENT_BUILTINS):
        return ErrorCategory.TRANSIENT
    if isinstance(exc, DomainError):
        # Unmapped domain errors default to transient (bounded retries) to avoid masking recoverable faults
        return ErrorCategory.TRANSIENT
    return ErrorCategory.TRANSIENT


def is_retryable(category: ErrorCategory) -> bool:
    """Return True if the category may be retried as-is (Design Spec §12.4: transient / resource only)."""
    return category in RETRYABLE_CATEGORIES


def decide_action(
    category: ErrorCategory,
    *,
    attempt_count: int,
    max_attempts: int,
    retryable: bool = True,
) -> RetryAction:
    """Determine the post-failure queue action from error category and attempt count (Design Spec §12.4).

    - `attempt_count >= max_attempts` -> `dead` (§12.4);
    - Transient / resource and retryable -> `retry_wait` (exponential backoff with bounded jitter);
    - Conflict / permanent / security or non-retryable -> `failed` (conflict goes to app-layer
      re-planning; security cancels and triggers review; permanent routes to diagnostics).
    """
    if attempt_count >= max_attempts:
        return RetryAction.DEAD
    if not retryable or not is_retryable(category):
        return RetryAction.FAILED
    return RetryAction.RETRY_WAIT


__all__ = [
    "RETRYABLE_CATEGORIES",
    "PoisonPolicy",
    "RetryAction",
    "RetryPolicy",
    "classify_error",
    "decide_action",
    "is_retryable",
]
