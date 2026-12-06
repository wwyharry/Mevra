"""Error semantics (Design Spec §5.6).

HTTP mapping uses `application/problem+json`; the domain layer defines error codes and semantics
only, while the API layer maps them to RFC 7807 Problem Details.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class ErrorCodeInfo:
    http_status: int
    title: str
    #: Recommended client action (Design Spec §5.6 table)
    client_action: str


ERROR_CODES: dict[str, ErrorCodeInfo] = {
    "VALIDATION_FAILED": ErrorCodeInfo(
        400, "Validation Failed", "Fix the request; do not retry verbatim"
    ),
    "SCOPE_FORBIDDEN": ErrorCodeInfo(403, "Scope Forbidden", "Stop or re-authorize"),
    "RESOURCE_NOT_FOUND": ErrorCodeInfo(
        404, "Resource Not Found", "Do not leak whether the resource exists in another scope"
    ),
    "IDEMPOTENCY_CONFLICT": ErrorCodeInfo(
        409, "Idempotency Conflict", "Use a new key or read the original result"
    ),
    "BASELINE_CONFLICT": ErrorCodeInfo(
        409, "Baseline Conflict", "Re-evaluate or explicitly rebase"
    ),
    "INVALID_STATE_TRANSITION": ErrorCodeInfo(
        409, "Invalid State Transition", "Read the latest state"
    ),
    "CONTENT_DELETED": ErrorCodeInfo(410, "Content Deleted", "Stop reading the deleted body"),
    "INVARIANT_VIOLATION": ErrorCodeInfo(
        422, "Invariant Violation", "Repair the data or proposal"
    ),
    "BUDGET_EXCEEDED": ErrorCodeInfo(
        429, "Budget Exceeded", "Narrow the scope or raise the authorized budget"
    ),
    "PROJECTION_NOT_READY": ErrorCodeInfo(
        503, "Projection Not Ready", "Retry or accept an explicit bounded-stale read"
    ),
    "CAPABILITY_UNAVAILABLE": ErrorCodeInfo(
        503, "Capability Unavailable", "Fall back to a verified capability or adjust deployment"
    ),
    "STALE_LEASE": ErrorCodeInfo(
        503, "Stale Lease", "Let a new attempt continue; clients should not retry"
    ),
    "ALGORITHM_IDENTITY_MISMATCH": ErrorCodeInfo(
        500, "Algorithm Identity Mismatch", "Block startup or cutover and fix deployment"
    ),
}


class DomainError(Exception):
    """Base domain exception carrying `error_code` and structured context."""

    error_code: str = "INVARIANT_VIOLATION"

    def __init__(
        self,
        detail: str,
        *,
        error_code: str | None = None,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(detail)
        self.detail = detail
        if error_code is not None:
            self.error_code = error_code
        self.context: dict[str, Any] = dict() if context is None else context

    @property
    def http_status(self) -> int:
        info = ERROR_CODES.get(self.error_code)
        return info.http_status if info else 500


class ValidationError(DomainError):
    error_code = "VALIDATION_FAILED"


class ScopeForbiddenError(DomainError):
    error_code = "SCOPE_FORBIDDEN"


class ResourceNotFoundError(DomainError):
    error_code = "RESOURCE_NOT_FOUND"


class IdempotencyConflictError(DomainError):
    error_code = "IDEMPOTENCY_CONFLICT"


class BaselineConflictError(DomainError):
    error_code = "BASELINE_CONFLICT"


class InvalidStateTransitionError(DomainError):
    error_code = "INVALID_STATE_TRANSITION"


class ContentDeletedError(DomainError):
    error_code = "CONTENT_DELETED"


class InvariantViolationError(DomainError):
    error_code = "INVARIANT_VIOLATION"


class BudgetExceededError(DomainError):
    error_code = "BUDGET_EXCEEDED"


class ProjectionNotReadyError(DomainError):
    error_code = "PROJECTION_NOT_READY"


class CapabilityUnavailableError(DomainError):
    error_code = "CAPABILITY_UNAVAILABLE"


class StaleLeaseError(DomainError):
    error_code = "STALE_LEASE"


class AlgorithmIdentityMismatchError(DomainError):
    error_code = "ALGORITHM_IDENTITY_MISMATCH"


class ProtocolError(DomainError):
    """Reader encountered an unknown enum value or incompatible protocol version (Design Spec §5.4).

    Enter safe degradation and log the protocol error; never silently fall back to a default.
    """

    error_code = "VALIDATION_FAILED"
