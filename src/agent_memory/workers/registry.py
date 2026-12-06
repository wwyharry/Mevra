"""Worker job handler registration contract (collaboration surface between `workers` and domain modules).

Conventions:
- The `workers` package provides `HandlerRegistry` and `JobContext`;
- Domain modules (`application`, `projection`, `retrieval`, `evolution`, etc.) each expose
  `register_handlers(registry: HandlerRegistry) -> None` to register their `JobType -> handler`
  mappings;
- `workers.bootstrap` calls each module's `register_handlers` at startup without crashing on
  missing modules (recorded honestly in the capability matrix).

Handler semantics (Design Spec §12): jobs are claimed inside a short transaction (handled by
the registry/runner), handlers execute outside any DB transaction, and results are committed
in a short fenced transaction (handled by the runner via `complete`/`fail`). Handlers must
never hold an open database transaction across model calls (INV-016).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Protocol, Sequence

from agent_memory.domain.enums import ErrorCategory, JobType
from agent_memory.domain.ports import JobQueue, LeaseHandle, ModelGateway


class JobError(Exception):
    """Business error raised by a handler; carries an `ErrorCategory` for retry policy (Design Spec §12.4)."""

    def __init__(
        self,
        message: str,
        *,
        category: ErrorCategory = ErrorCategory.PERMANENT,
        detail: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.category = category
        self.detail = detail or {}


@dataclass(slots=True)
class JobContext:
    """Execution context for a single job attempt (assembled by the runner)."""

    handle: LeaseHandle
    job_id: str
    job_type: JobType
    job_version: int
    payload: dict[str, Any]
    scope_id: str | None
    correlation_id: str | None
    attempt_no: int
    queue: JobQueue
    model_gateway: ModelGateway | None = None
    services: dict[str, Any] = field(default_factory=dict)

    def heartbeat(self, *, extend_seconds: int) -> bool:
        """Renew the lease for a long job; False means the lease/fence was lost and commits must stop."""
        return self.queue.heartbeat(self.handle, extend_seconds=extend_seconds)


class JobHandler(Protocol):
    def __call__(self, ctx: JobContext) -> dict[str, Any] | None:
        """Execute a job and return a JSON-serializable summary; raise `JobError` or Exception on error."""
        ...


@dataclass(slots=True)
class HandlerEntry:
    job_type: JobType
    handler: JobHandler
    job_version: int = 1
    lease_seconds: int = 60


class HandlerRegistry:
    def __init__(self) -> None:
        self._entries: dict[JobType, HandlerEntry] = {}

    def register(
        self,
        job_type: JobType,
        handler: JobHandler,
        *,
        job_version: int = 1,
        lease_seconds: int = 60,
    ) -> None:
        self._entries[job_type] = HandlerEntry(
            job_type=job_type,
            handler=handler,
            job_version=job_version,
            lease_seconds=lease_seconds,
        )

    def get(self, job_type: JobType) -> HandlerEntry | None:
        return self._entries.get(job_type)

    def registered_types(self) -> Sequence[JobType]:
        return tuple(self._entries.keys())


ModuleRegistrar = Callable[[HandlerRegistry], None]
