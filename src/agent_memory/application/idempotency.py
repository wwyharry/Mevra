"""Idempotency protocol (Design Spec §7.4, §5.6, §6.13 `ops.idempotency_records`).

Composite key: `(scope_id, actor_id, operation, idempotency_key)`. The request
hash is computed over the canonicalized business payload (excluding volatile
transport fields: `idempotency_key`, `correlation_id`, `command_id`).

| Scenario | Handling |
|---|---|
| First key, command succeeds | Save outcome and event_seq in the same txn (Step 10) |
| Same key + same hash, already completed | Return original outcome; no new events/jobs/revisions |
| Same key + same hash, still in flight | Return pending or wait for original txn; do not re-commit |
| Same key + different hash | 409 IDEMPOTENCY_CONFLICT |

The initial record shares the transaction with the canonical commit or job
enqueue: on rollback no record remains, allowing safe retries. Purging
idempotency records must never open a duplicate-commit loophole — domain unique
constraints act as the backstop (§7.4).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from agent_memory.application.dto import CommandOutcome
from agent_memory.application.events import canonical_json
from agent_memory.domain.errors import IdempotencyConflictError
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.db.models_ops import IdempotencyRecord

#: Idempotency record states (§6.13 state)
IDEMPOTENCY_STATE_PENDING = "pending"
IDEMPOTENCY_STATE_COMPLETED = "completed"

#: Volatile transport fields excluded from request_hash (Design Spec §7.4)
_TRANSPORT_VOLATILE_FIELDS = frozenset({"idempotency_key", "correlation_id", "command_id"})


def request_hash(operation: str, payload: dict[str, Any]) -> str:
    """Compute canonicalized business payload hash (operation + payload minus transport fields)."""
    business = {k: v for k, v in payload.items() if k not in _TRANSPORT_VOLATILE_FIELDS}
    return sha256_hex(canonical_json({"operation": operation, "payload": business}))


@dataclass(slots=True)
class IdempotencyLookup:
    """Idempotency classification result."""

    kind: Literal["new", "replay", "pending"]
    record: IdempotencyRecord | None = None
    outcome: CommandOutcome | None = None


class IdempotencyGuard:
    """Idempotency protocol executor (§7.1 Step 3: insert/lock idempotency record and verify hash)."""

    @staticmethod
    def begin(
        session: Session,
        *,
        scope_id: str,
        actor_id: str,
        operation: str,
        idempotency_key: str,
        request_hash_hex: str,
        now: datetime,
        expires_at: datetime | None = None,
    ) -> IdempotencyLookup:
        """Start a logical command: insert initial pending record or classify replay/pending/conflict.

        Semantics (§7.4):
        - No record -> insert initial record with state=pending (same txn as canonical commit);
        - Same key + same hash, completed -> `replay` (return original outcome);
        - Same key + same hash, pending -> `pending` (in flight, do not re-commit);
        - Same key + different hash -> `IdempotencyConflictError` (409).
        """
        sid, aid = uuid.UUID(str(scope_id)), uuid.UUID(str(actor_id))
        existing = IdempotencyGuard._select_for_update(
            session, sid, aid, operation, idempotency_key
        )
        if existing is not None:
            return IdempotencyGuard._classify(existing, request_hash_hex)

        record = IdempotencyRecord(
            scope_id=sid,
            actor_id=aid,
            operation=operation,
            idempotency_key=idempotency_key,
            request_hash=request_hash_hex,
            state=IDEMPOTENCY_STATE_PENDING,
            resource_ids_json={},
            result_json=None,
            event_seq=None,
            job_id=None,
            created_at=now,
            completed_at=None,
            expires_at=expires_at,
        )
        try:
            # Expose uniqueness conflicts early inside a savepoint (composite PK enforces §7.4)
            with session.begin_nested():
                session.add(record)
                session.flush()
        except IntegrityError:
            # Concurrent same key: another txn inserted the row; wait for it to commit and classify (§7.4)
            existing = IdempotencyGuard._select_for_update(
                session, sid, aid, operation, idempotency_key
            )
            if existing is None:  # pragma: no cover - unreachable under unique constraint
                raise
            return IdempotencyGuard._classify(existing, request_hash_hex)
        return IdempotencyLookup(kind="new", record=record)

    @staticmethod
    def complete(
        session: Session,
        lookup: IdempotencyLookup,
        *,
        outcome: CommandOutcome,
        job_id: str | None = None,
        now: datetime,
    ) -> None:
        """Persist idempotency outcome before commit (§7.1 Step 10; same txn as canonical commit)."""
        record = lookup.record
        if record is None:  # pragma: no cover - always present when begin() returns new
            return
        record.state = IDEMPOTENCY_STATE_COMPLETED
        record.resource_ids_json = dict(outcome.resource_ids)
        record.result_json = outcome.model_dump(mode="json")
        record.event_seq = outcome.event_seq
        record.job_id = uuid.UUID(job_id) if job_id else None
        record.completed_at = now

    # ------------------------------------------------------------------ #
    # Internal
    # ------------------------------------------------------------------ #
    @staticmethod
    def _select_for_update(
        session: Session,
        scope_id: uuid.UUID,
        actor_id: uuid.UUID,
        operation: str,
        idempotency_key: str,
    ) -> IdempotencyRecord | None:
        """Read and lock the idempotency record (§7.1 Step 3); key-scoped, never forms a lock cycle."""
        stmt = (
            select(IdempotencyRecord)
            .where(
                IdempotencyRecord.scope_id == scope_id,
                IdempotencyRecord.actor_id == actor_id,
                IdempotencyRecord.operation == operation,
                IdempotencyRecord.idempotency_key == idempotency_key,
            )
            .with_for_update()
        )
        return session.execute(stmt).scalar_one_or_none()

    @staticmethod
    def _classify(record: IdempotencyRecord, request_hash_hex: str) -> IdempotencyLookup:
        if record.request_hash != request_hash_hex:
            # Same key with different hash -> 409 IDEMPOTENCY_CONFLICT (§7.4)
            raise IdempotencyConflictError(
                "same idempotency key with different request hash (Design Spec §7.4)",
                context={
                    "operation": record.operation,
                    "idempotency_key": record.idempotency_key,
                },
            )
        if record.state == IDEMPOTENCY_STATE_COMPLETED:
            outcome = CommandOutcome(**(record.result_json or {}))
            return IdempotencyLookup(kind="replay", record=record, outcome=outcome)
        # Same key + same hash, command still in flight -> pending (§7.4)
        outcome = CommandOutcome(
            command_id=str(record.job_id or ""),
            resource_ids=dict(record.resource_ids_json or {}),
            event_seq=int(record.event_seq or 0),
            idempotency_key=record.idempotency_key,
            status="pending",
        )
        return IdempotencyLookup(kind="pending", record=record, outcome=outcome)


__all__ = [
    "IDEMPOTENCY_STATE_COMPLETED",
    "IDEMPOTENCY_STATE_PENDING",
    "IdempotencyGuard",
    "IdempotencyLookup",
    "request_hash",
]
