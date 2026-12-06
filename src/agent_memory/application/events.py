"""Canonical event construction (Design Spec §6.7, §5.2, §5.5; naming contract in `domain/event_types.py`).

- One atomic canonical commit = one database transaction = N rows in
  `core.domain_events`: one event per action producing a canonical record,
  sharing `correlation_id` and the same idempotency-key prefix (§6.7 cardinality);
- `event_type` must always use `domain.event_types` constants; `event_version`
  upgrades must preserve legacy event parsers (§17.7);
- `payload_json` prefers referencing canonical records (`resource_type` +
  `resource_id`) rather than embedding large content bodies; `payload_sha256` is
  the integrity hash of the canonicalized JSON payload;
- `occurred_at` (domain occurrence/observation time) is separated from
  `recorded_at` (canonical recording time) (§5.2);
- `commit_kind` distinguishes normal / evolution / reversal / deletion
  (`enums.CommitKind`).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy.orm import Session

from agent_memory.domain.enums import CommitKind
from agent_memory.domain.errors import ProtocolError
from agent_memory.domain.event_types import ALL_EVENT_TYPES, EVENT_SCHEMA_VERSION
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.db.models_core import DomainEvent

#: Suffix separator for event idempotency keys: events from the same logical command share a prefix (§6.7)
IDEMPOTENCY_KEY_SEPARATOR = "#"


def canonical_json(payload: Any) -> str:
    """Canonicalized JSON (sorted keys, compact separators, stable UTF-8 semantics) for hashing."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def payload_digest(payload: dict[str, Any]) -> str:
    """Integrity hash of the event payload (`payload_sha256`, Design Spec §6.7)."""
    return sha256_hex(canonical_json(payload))


@dataclass(slots=True)
class EventSpec:
    """A pending canonical event (sequence assigned on registration for canonical record references)."""

    event_type: str
    aggregate_type: str
    aggregate_id: str
    payload_json: dict[str, Any]
    occurred_at: datetime | None
    event_seq: int
    payload_sha256: str = ""
    #: Per-event scope/actor override in compound commits (defaults to the builder's values)
    scope_id: str | None = None
    actor_id: str | None = None

    def __post_init__(self) -> None:
        if self.event_type not in ALL_EVENT_TYPES:
            raise ProtocolError(
                "unknown event_type (event naming contract: domain/event_types.py)",
                context={"event_type": self.event_type},
            )
        if not self.payload_sha256:
            self.payload_sha256 = payload_digest(self.payload_json)


@dataclass(slots=True)
class EventBuilder:
    """Event collector for a single canonical commit sharing correlation_id and idempotency prefix (§6.7).

    `add()` fixes the event sequence immediately (so canonical records such as
    `claim_versions.event_seq` can reference it); event rows are inserted in bulk
    by `flush()` after canonical records are written (Design Spec §7.1 Steps 6 -> 7).
    """

    #: Idempotency key prefix shared by all events in the same logical command (§6.7)
    idempotency_prefix: str
    #: Acting principal (default for event.actor_id)
    actor_id: str
    #: Native scope where the event occurs (default for event.scope_id)
    scope_id: str
    correlation_id: uuid.UUID | None = None
    causation_id: uuid.UUID | None = None
    commit_kind: CommitKind = CommitKind.NORMAL
    #: Recording timestamp (`recorded_at`), separated from `occurred_at` (§5.2)
    recorded_at: datetime | None = None
    _events: list[EventSpec] = field(default_factory=list)

    def add(
        self,
        *,
        event_type: str,
        aggregate_type: str,
        aggregate_id: str,
        event_seq: int,
        payload_json: dict[str, Any] | None = None,
        occurred_at: datetime | None = None,
        scope_id: str | None = None,
        actor_id: str | None = None,
    ) -> int:
        """Register an event with a sequence allocated via LedgerWriter and return that sequence."""
        spec = EventSpec(
            event_type=event_type,
            aggregate_type=aggregate_type,
            aggregate_id=str(aggregate_id),
            payload_json=dict(payload_json or {}),
            occurred_at=occurred_at,
            event_seq=event_seq,
            scope_id=scope_id,
            actor_id=actor_id,
        )
        self._events.append(spec)
        return spec.event_seq

    @property
    def events(self) -> Sequence[EventSpec]:
        return tuple(self._events)

    @property
    def max_event_seq(self) -> int:
        """Highest event sequence registered in this transaction (0 if none)."""
        seqs = [e.event_seq for e in self._events if e.event_seq > 0]
        return max(seqs) if seqs else 0

    def idempotency_key_for(self, ordinal: int) -> str:
        """Return the idempotency key for the ordinal-th event (shared prefix, §6.7)."""
        return f"{self.idempotency_prefix}{IDEMPOTENCY_KEY_SEPARATOR}{ordinal}"

    def flush(self, session: Session, *, next_event_id: Callable[[], str]) -> list[DomainEvent]:
        """Insert collected events into `core.domain_events` (§7.1 Step 7) and return inserted rows.

        Flushes canonical records (Step 6 rows) first so event foreign keys
        (scope/actor) are satisfied; the ORM does not order inserts by bare FKs,
        so command bodies flush explicitly according to dependencies.
        """
        session.flush()
        rows: list[DomainEvent] = []
        for ordinal, spec in enumerate(self._events):
            row = DomainEvent(
                event_seq=spec.event_seq,
                event_id=uuid.UUID(next_event_id()),
                event_type=spec.event_type,
                event_version=EVENT_SCHEMA_VERSION,
                aggregate_type=spec.aggregate_type,
                aggregate_id=uuid.UUID(spec.aggregate_id),
                scope_id=uuid.UUID(spec.scope_id or self.scope_id),
                actor_id=uuid.UUID(spec.actor_id or self.actor_id),
                occurred_at=spec.occurred_at,
                recorded_at=self.recorded_at,
                correlation_id=self.correlation_id,
                causation_id=self.causation_id,
                idempotency_key=self.idempotency_key_for(ordinal),
                payload_json=spec.payload_json,
                payload_sha256=spec.payload_sha256,
                commit_kind=self.commit_kind.value,
            )
            session.add(row)
            rows.append(row)
        session.flush()
        return rows


__all__ = [
    "IDEMPOTENCY_KEY_SEPARATOR",
    "EventBuilder",
    "EventSpec",
    "canonical_json",
    "payload_digest",
]
