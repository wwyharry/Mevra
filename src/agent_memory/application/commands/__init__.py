"""Command execution foundation: 11-step canonical transaction skeleton (Design Spec §7.1, §5.6, §6.7).

This module contains only shared execution machinery (`AppEnv`, `CommandContext`,
`execute_canonical`) and never imports `commands.*` submodules (submodules
import from this package to avoid circular dependencies).

Standard canonical transaction structure (§7.1):
1. Complete schema validation, model calls, or large-file handling outside the
   transaction (done by each command before calling `execute_canonical`);
2. Open the transaction (`SQLAlchemyUnitOfWork`);
3. Insert and lock the idempotency record and verify request hash
   (`idempotency.IdempotencyGuard`);
4. Read and lock aggregate heads, policies, and Scope (lock ordering
   `scope -> aggregate -> proposal -> idempotency`, §7.1-4; idempotency rows
   are key-scoped and inserted upfront without forming lock cycles);
5. Validate domain invariants, pin state, risk permissions, and preconditions
   (command `body`);
6. Write canonical records (command `body`);
7. Insert one or more `core.domain_events` (`EventBuilder.flush`, sharing
   `correlation_id` and idempotency prefix, §6.7);
8. Enqueue follow-up `ops.jobs` in the same transaction (collected via
   `enqueue_job` and flushed together, §8.6);
9. Update `LedgerCheckpoint` to the transaction's highest event sequence (§7.3);
10. Persist the idempotency outcome and commit;
11. Issue post-commit NOTIFY (worker wakeup only).

Failure at any step rolls back the entire transaction. `fault_hook` is strictly
for test fault injection (`tests/recovery`).
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy.orm import Session, sessionmaker

from agent_memory.application.dto import CommandOutcome, CommandRequest
from agent_memory.application.events import EventBuilder
from agent_memory.application.idempotency import IdempotencyGuard, request_hash
from agent_memory.application.ledger import SqlLedgerWriter
from agent_memory.application.subject_key import SubjectKeyService
from agent_memory.application.uow import SQLAlchemyUnitOfWork, UnitOfWorkFactory
from agent_memory.domain.enums import CommitKind, JobStatus, JobType
from agent_memory.domain.errors import ResourceNotFoundError
from agent_memory.domain.ports import (
    ArtifactStore,
    Clock,
    IdGenerator,
    KeyProvider,
    ModelGateway,
)
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.db.models_core import Actor as _ActorModel
from agent_memory.infrastructure.db.models_ops import Job

#: Initial status for newly enqueued ops.jobs rows (§6.13 JobStatus)
_JOB_INITIAL_STATUS = JobStatus.QUEUED.value


def as_uuid(value: str) -> uuid.UUID:
    """Parse string as UUID; raises VALIDATION_FAILED on invalid input."""
    from agent_memory.domain.errors import ValidationError

    try:
        return uuid.UUID(str(value))
    except ValueError as exc:
        raise ValidationError("invalid uuid", context={"value": str(value)}) from exc


@dataclass(slots=True)
class AppEnv:
    """Application wiring environment: adapters and ports shared by commands, queries, and handlers."""

    session_factory: sessionmaker[Session]
    ledger: SqlLedgerWriter
    idgen: IdGenerator
    clock: Clock
    subject_keys: SubjectKeyService
    uows: UnitOfWorkFactory
    #: Transaction guardrail marker (INV-016), shared across all UnitsOfWork
    marker: ThreadTxnMarker
    artifact_store: ArtifactStore | None = None
    #: Envelope encryption (Design Spec §8.2, §15.6): when enabled, capture encrypts
    #: content with a per-scope DEK before storage and reads decrypt via KeyProvider;
    #: disabled by default to preserve legacy plaintext behavior.
    key_provider: KeyProvider | None = None
    encryption_enabled: bool = False
    model_gateway: ModelGateway | None = None
    #: Media-type allowlist for capture_artifact (`config.artifact.allowed_media_types`)
    allowed_media_types: Sequence[str] = ("*/*",)

    def new_uow(self) -> SQLAlchemyUnitOfWork:
        return self.uows()


@dataclass(slots=True)
class PendingJob:
    """Durable job enqueued atomically with the transaction (§7.1 Step 8).

    Stores object IDs and watermarks only — never copies content bodies (§8.6).
    """

    job_type: JobType
    payload: dict[str, Any]
    scope_id: str | None
    dedupe_key: str | None = None
    priority: int = 100
    available_at: datetime | None = None
    max_attempts: int = 5
    correlation_id: uuid.UUID | None = None
    created_event_seq: int = 0


@dataclass(slots=True)
class CommandContext:
    """Execution context for command bodies: sequence allocation, events, jobs, and fault hooks."""

    env: AppEnv
    session: Session
    uow: SQLAlchemyUnitOfWork
    events: EventBuilder
    scope_id: str
    actor_id: str
    correlation_id: uuid.UUID | None = None
    fault_hook: Callable[[str], None] | None = None
    _jobs: list[PendingJob] = field(default_factory=list)
    _job_ids: list[str] = field(default_factory=list)

    def next_event_seq(self) -> int:
        """Allocate an event sequence (single-writer serialized; gaps allowed, §7.3)."""
        return self.env.ledger.next_event_seq()

    def emit(
        self,
        *,
        event_type: str,
        aggregate_type: str,
        aggregate_id: str,
        event_seq: int | None = None,
        payload_json: dict[str, Any] | None = None,
        occurred_at: datetime | None = None,
        scope_id: str | None = None,
    ) -> int:
        """Register an event (flushed by the executor in §7.1 Step 7) and return its sequence."""
        seq = event_seq if event_seq is not None else self.next_event_seq()
        self.events.add(
            event_type=event_type,
            aggregate_type=aggregate_type,
            aggregate_id=str(aggregate_id),
            event_seq=seq,
            payload_json=payload_json,
            occurred_at=occurred_at,
            scope_id=scope_id,
        )
        return seq

    def enqueue_job(
        self,
        *,
        job_type: JobType,
        payload: dict[str, Any],
        scope_id: str | None = None,
        dedupe_key: str | None = None,
        priority: int = 100,
        available_at: datetime | None = None,
        max_attempts: int = 5,
        created_event_seq: int | None = None,
    ) -> str:
        """Stage a job for transactional enqueueing (§7.1 Step 8; §8.6: IDs/watermarks/versions/budgets only).

        Returns `job_id`; the actual INSERT executes in Step 8 within the same
        transaction as the canonical commit.
        """
        job_id = self.env.idgen.new_id()
        self._job_ids.append(job_id)
        self._jobs.append(
            PendingJob(
                job_type=job_type,
                payload=dict(payload),
                scope_id=scope_id if scope_id is not None else self.scope_id,
                dedupe_key=dedupe_key,
                priority=priority,
                available_at=available_at,
                max_attempts=max_attempts,
                correlation_id=self.correlation_id,
                created_event_seq=(
                    created_event_seq
                    if created_event_seq is not None
                    else self.events.max_event_seq
                ),
            )
        )
        return job_id

    def fire(self, phase: str) -> None:
        """Fault-injection hook (tests only; `fault_hook` is None in production)."""
        if self.fault_hook is not None:
            self.fault_hook(phase)

    @property
    def pending_jobs(self) -> Sequence[PendingJob]:
        return tuple(self._jobs)


def execute_canonical(
    env: AppEnv,
    *,
    operation: str,
    request: CommandRequest,
    request_payload: dict[str, Any],
    body: Callable[[CommandContext], dict[str, str] | None],
    fault_hook: Callable[[str], None] | None = None,
    commit_kind: CommitKind = CommitKind.NORMAL,
) -> CommandOutcome:
    """Unified executor for canonical commands (Design Spec §7.1 11 steps; §5.6 CommandOutcome).

    `body` performs Steps 4-6 (locking, validation, canonical record writes) and
    stages events/jobs; the executor handles idempotency (3), event flush (7),
    job flush (8), checkpoint update (9), idempotency completion (10), and
    commit + NOTIFY (11).
    """
    now = env.clock.now()
    correlation = (
        uuid.UUID(request.correlation_id)
        if request.correlation_id
        else uuid.UUID(env.idgen.new_id())
    )
    req_hash = request_hash(operation, request_payload)

    uow = env.new_uow()
    with uow:
        lookup = IdempotencyGuard.begin(
            uow.session,
            scope_id=request.scope_id,
            actor_id=request.actor_id,
            operation=operation,
            idempotency_key=request.idempotency_key,
            request_hash_hex=req_hash,
            now=now,
        )
        if lookup.kind in ("replay", "pending"):
            # Same key + same hash: return original/pending outcome without new events/jobs/revisions (§7.4)
            assert lookup.outcome is not None
            return lookup.outcome

        # Non-writers refuse canonical writes (§7.6); replays/reads are unrestricted
        env.ledger.ensure_lock_alive()

        events = EventBuilder(
            idempotency_prefix=request.idempotency_key,
            actor_id=request.actor_id,
            scope_id=request.scope_id,
            correlation_id=correlation,
            commit_kind=commit_kind,
            recorded_at=now,
        )
        ctx = CommandContext(
            env=env,
            session=uow.session,
            uow=uow,
            events=events,
            scope_id=request.scope_id,
            actor_id=request.actor_id,
            correlation_id=correlation,
            fault_hook=fault_hook,
        )
        ctx.fire("after_idempotency_begin")

        # Actor must exist so core.domain_events.actor_id FK (§6.7) holds before commit
        actor_row = uow.session.get(_ActorModel, as_uuid(request.actor_id))
        if actor_row is None:
            raise ResourceNotFoundError(
                "actor not found", context={"actor_id": request.actor_id}
            )

        resource_ids = body(ctx) or {}  # Steps 4-6: lock, validate, write canonical rows, stage events/jobs

        ctx.fire("after_body")
        events.flush(uow.session, next_event_id=env.idgen.new_id)  # Step 7: flush events
        ctx.fire("after_events")
        _write_jobs(env, uow.session, ctx)  # Step 8: transactional jobs
        ctx.fire("after_jobs")

        max_seq = events.max_event_seq
        if max_seq > 0:
            env.ledger.update_checkpoint(max_seq)  # Step 9: update LedgerCheckpoint
        ctx.fire("after_checkpoint")

        watermark = max_seq if max_seq > 0 else env.ledger.last_committed_event_seq
        outcome = CommandOutcome(
            command_id=env.idgen.new_id(),
            resource_ids=dict(resource_ids),
            event_seq=watermark,
            idempotency_key=request.idempotency_key,
            status="committed",
            # Opaque token for read-side consistency (§5.6, §7.5 read_your_writes)
            projection_wait_token=f"pwt:{watermark}",
        )
        job_id = _first_job_id(ctx)
        IdempotencyGuard.complete(  # Step 10: persist idempotency outcome in same txn
            uow.session, lookup, outcome=outcome, job_id=job_id, now=now
        )
        ctx.fire("before_commit")
        uow.commit()  # Pre-Step 11: commit transaction
        env.ledger.notify_wakeup()  # Step 11: post-commit NOTIFY (worker wakeup only)
        return outcome


def _first_job_id(ctx: CommandContext) -> str | None:
    """Return the first enqueued job_id (stored on the idempotency record; None if no jobs)."""
    return ctx._job_ids[0] if ctx._job_ids else None


def _write_jobs(env: AppEnv, session: Session, ctx: CommandContext) -> list[Job]:
    """Persist staged PendingJobs to `ops.jobs` (§7.1 Step 8, atomic with canonical commit)."""
    now = env.clock.now()
    rows: list[Job] = []
    for pending, job_id in zip(ctx._jobs, ctx._job_ids, strict=True):
        rows.append(
            Job(
                job_id=uuid.UUID(job_id),
                scope_id=uuid.UUID(pending.scope_id) if pending.scope_id else None,
                job_type=pending.job_type.value,
                job_version=1,
                payload_json=dict(pending.payload),
                status=_JOB_INITIAL_STATUS,
                priority=pending.priority,
                dedupe_key=pending.dedupe_key,
                available_at=pending.available_at if pending.available_at is not None else now,
                lease_owner=None,
                lease_expires_at=None,
                heartbeat_at=None,
                fence_token=0,
                max_attempts=pending.max_attempts,
                attempt_count=0,
                last_error_code=None,
                correlation_id=pending.correlation_id,
                created_event_seq=max(pending.created_event_seq, 1),
                created_at=now,
                updated_at=now,
            )
        )
    for row in rows:
        session.add(row)
    return rows


__all__ = [
    "AppEnv",
    "CommandContext",
    "PendingJob",
    "as_uuid",
    "execute_canonical",
]
