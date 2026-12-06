"""Projection subsystem foundation (Design Spec §9.1: projector interface & transaction discipline; §9.2:
idempotent application).

Each batch of events must execute strictly in three phases, and **no model call may
occur inside a database transaction**:

1. **Transaction A (read)**: read checkpoint -> fetch ordered events with
   `event_seq > last_event_seq` up to target watermark -> load all batch inputs ->
   commit and close session;
2. **Outside transaction (compute)**: call Embedding/LLM (guarded by guardrails) and
   persist results to StagingStore (with event watermark, input hash, algorithm
   identity); split long batches into sub-batch loops;
3. **Transaction B (write)**: re-verify lease fence -> idempotently apply projection rows
   from staging -> advance checkpoint to the last actual event_seq in the same
   transaction -> clean up staging after commit.

Checkpoint advancement and projection writes must share a transaction; if the transaction
fails after model computation, staging entries can be reused; never advance a checkpoint
without writing the projection rows (Design Spec §9.1).

Regression guardrail (INV-016): the runner sets `ThreadTxnMarker` during transaction
phases; gateways wrapped via `guardrails.wrap_with_txn_guard` raise immediately if
invoked inside a transaction phase.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.domain.errors import (
    InvariantViolationError,
    ProtocolError,
    StaleLeaseError,
)
from agent_memory.domain.ports import StagingEntry, StagingStore
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.db.models_core import Artifact, Claim, DomainEvent
from agent_memory.projection.checkpoint import ProjectionCheckpointStore

#: Reserved key for tombstone set returned by read_inputs (Design Spec §9.2: tombstones supersede earlier
#: batch items)
INPUT_TOMBSTONED = "_tombstoned"

#: Deletion event types (event_types contract): supersede earlier content within the same batch
_DELETION_EVENT_TYPES = frozenset({"ArtifactDeleted", "ContentDeleted"})


# --------------------------------------------------------------------------- #
# Value objects
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class EventRecord:
    """Read-only transfer view of a core.domain_events row (Design Spec §6.7). Projections read only the
    canonical ledger.
    """

    event_seq: int
    event_id: uuid.UUID | None
    event_type: str
    event_version: int
    aggregate_type: str
    aggregate_id: uuid.UUID
    scope_id: uuid.UUID
    actor_id: uuid.UUID
    recorded_at: datetime
    payload: Mapping[str, Any]

    @classmethod
    def from_row(cls, row: DomainEvent) -> EventRecord:
        """Construct from an ORM row (payload_json is already a dict)."""
        return cls(
            event_seq=int(row.event_seq),
            event_id=row.event_id,
            event_type=str(row.event_type),
            event_version=int(row.event_version),
            aggregate_type=str(row.aggregate_type),
            aggregate_id=row.aggregate_id,
            scope_id=row.scope_id,
            actor_id=row.actor_id,
            recorded_at=row.recorded_at,
            payload=dict(row.payload_json or {}),
        )


@dataclass(frozen=True, slots=True)
class ProjectionIdentity:
    """Projection identity (Design Spec §9.1): name + algorithm identity + min event schema + version.

    The algorithm identity string is computed from actual backend configuration
    (Design Spec §10.5) and must never be hardcoded.
    """

    projection_name: str
    algorithm_identity: str
    min_event_schema_version: int
    projection_version: str

    def to_json(self) -> dict[str, Any]:
        """Serialize into ops.projection_checkpoints.algorithm_identity_json."""
        return {
            "projection_name": self.projection_name,
            "algorithm_identity": self.algorithm_identity,
            "min_event_schema_version": self.min_event_schema_version,
            "projection_version": self.projection_version,
        }


@dataclass(frozen=True, slots=True)
class DeletionRef:
    """Single deletion directive (target_token aligns with core.tombstones.target_token, Design Spec
    §6.10).
    """

    target_type: str
    target_token: str


@dataclass(frozen=True, slots=True)
class PreparedItem:
    """Single projection input computed outside a transaction (persisted in StagingStore, Design Spec
    §9.1-2).
    """

    staging_key: str
    input_hash: str
    watermark: int
    #: Projection-internal item kind (e.g. "belief" / "search_document" / "embedding" / "edge" / "summary")
    kind: str
    #: Target reference (target_type:target_id[:target_version_id]) for debugging and auditing
    ref: str


@dataclass(frozen=True, slots=True)
class PreparedBatch:
    """Output of the out-of-transaction compute phase: staging items, deletions, and watermark (§9.1-2,
    §9.2).
    """

    identity: ProjectionIdentity
    #: Last actual event_seq in this batch (including unsupported events); checkpoint advances here atomically
    watermark: int
    items: tuple[PreparedItem, ...] = ()
    deletions: tuple[DeletionRef, ...] = ()
    staging_computed: int = 0
    staging_reused: int = 0

    @property
    def staging_keys(self) -> tuple[str, ...]:
        return tuple(item.staging_key for item in self.items)


@dataclass(frozen=True, slots=True)
class ApplyResult:
    """Projection write counts returned by Transaction B."""

    rows_written: int
    rows_deleted: int


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Single check outcome returned by validate()."""

    name: str
    passed: bool
    detail: Any = None


@dataclass(frozen=True, slots=True)
class ValidationReport:
    """Structured projection validation report (Design Spec §9.3 checklist, stored in validation_json)."""

    checks: tuple[CheckResult, ...]

    @property
    def ok(self) -> bool:
        return bool(self.checks) and all(c.passed for c in self.checks)

    def to_json(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "checks": [
                {"name": c.name, "passed": c.passed, "detail": c.detail} for c in self.checks
            ],
        }


@dataclass(frozen=True, slots=True)
class BatchRunResult:
    """Execution summary for one three-phase batch run."""

    projection_name: str
    projection_version: str
    events_seen: int
    events_supported: int
    watermark: int
    rows_written: int
    rows_deleted: int
    staging_computed: int
    staging_reused: int


# --------------------------------------------------------------------------- #
# Common utilities
# --------------------------------------------------------------------------- #
def stable_uuid(*parts: str | uuid.UUID | None) -> uuid.UUID:
    """Deterministic UUID derived by hashing the given parts.

    Re-consuming the same event/content yields the same primary key, guaranteeing
    idempotency together with ON CONFLICT (Design Spec §9.2).
    """
    joined = "|".join("" if p is None else str(p) for p in parts)
    return uuid.UUID(bytes=hashlib.sha256(joined.encode("utf-8")).digest()[:16])


def canonical_json(data: Any) -> bytes:
    """Deterministic JSON serialization (sort_keys, UTF-8) for input hashes and staging payloads."""
    return json.dumps(data, sort_keys=True, ensure_ascii=False).encode("utf-8")


def payload_input_hash(*parts: str | uuid.UUID | None) -> str:
    """Staging input hash: content hash over the input parts used in computation (§9.1-2)."""
    joined = "".join("" if p is None else str(p) for p in parts)
    return hashlib.sha256(canonical_json([joined])).hexdigest()


def event_resource(event: EventRecord) -> tuple[str, uuid.UUID] | None:
    """Extract canonical resource reference (resource_type, resource_id) from event payload."""
    resource_type = event.payload.get("resource_type")
    resource_id = event.payload.get("resource_id")
    if not isinstance(resource_type, str) or not resource_type:
        return None
    try:
        return resource_type, uuid.UUID(str(resource_id))
    except (TypeError, ValueError):
        return None


def is_deletion_event(event: EventRecord) -> bool:
    """Return True if the event is a deletion event (tombstones supersede earlier batch content, §9.2)."""
    return event.event_type in _DELETION_EVENT_TYPES


def deletion_ref(event: EventRecord) -> DeletionRef | None:
    """Convert a deletion event to DeletionRef (target_type + target_token aligned with core.tombstones)."""
    if not is_deletion_event(event):
        return None
    token = event.payload.get("target_token")
    target_type = event.payload.get("target_type")
    if isinstance(token, str) and token and isinstance(target_type, str) and target_type:
        return DeletionRef(target_type=target_type, target_token=token)
    ref = event_resource(event)
    if ref is not None:
        return DeletionRef(target_type=ref[0], target_token=str(ref[1]))
    return None


def stage_or_reuse(
    staging: StagingStore,
    *,
    key: str,
    payload: bytes,
    watermark: int,
    input_hash: str,
    algorithm_identity: str,
) -> bool:
    """Write or reuse a staging entry (Design Spec §9.1: reuse staging if Transaction B fails after compute).

    Reused when an existing entry has identical input_hash and algorithm_identity; otherwise
    overwritten. Returns True when newly written (computed), False when reused.
    """
    existing = staging.get(key)
    if (
        existing is not None
        and existing.input_hash == input_hash
        and existing.algorithm_identity == algorithm_identity
    ):
        return False
    staging.put(
        StagingEntry(
            key=key,
            payload=payload,
            watermark=watermark,
            input_hash=input_hash,
            algorithm_identity=algorithm_identity,
        )
    )
    return True


def batch_deletions(events: Sequence[EventRecord]) -> tuple[DeletionRef, ...]:
    """Collect deletion directives in this batch (in event_seq order, deduplicated)."""
    seen: set[tuple[str, str]] = set()
    refs: list[DeletionRef] = []
    for event in events:
        ref = deletion_ref(event)
        if ref is None:
            continue
        key = (ref.target_type, ref.target_token)
        if key not in seen:
            seen.add(key)
            refs.append(ref)
    return tuple(refs)


def tombstoned_tokens(session: Session, events: Sequence[EventRecord]) -> set[str]:
    """Union of in-batch deletion tokens and existing core.tombstones tokens (§9.2 no resurrection)."""
    from agent_memory.infrastructure.db.models_core import Tombstone

    tokens: set[str] = set()
    for ref in batch_deletions(events):
        tokens.add(ref.target_token)
    for event in events:
        ref = event_resource(event)
        if ref is not None:
            tokens.add(str(ref[1]))
    if not tokens:
        return set()
    rows = session.execute(
        select(Tombstone.target_token).where(Tombstone.target_token.in_(sorted(tokens)))
    ).scalars()
    return set(rows) | {ref.target_token for ref in batch_deletions(events)}


def expand_deletion_targets(session: Session, deletions: Sequence[DeletionRef]) -> set[str]:
    """Expand claim/artifact-level deletions to their version/segment IDs (exact token matching)."""
    from agent_memory.infrastructure.db.models_core import ArtifactSegment, ClaimVersion

    claim_ids: set[str] = set()
    artifact_ids: set[str] = set()
    direct: set[str] = set()
    for ref in deletions:
        if ref.target_type == "claim":
            claim_ids.add(ref.target_token)
        elif ref.target_type == "artifact":
            artifact_ids.add(ref.target_token)
        else:
            direct.add(ref.target_token)
    deleted = set(direct)
    if claim_ids:
        rows = session.execute(
            select(ClaimVersion.claim_version_id).where(ClaimVersion.claim_id.in_(
                [uuid.UUID(t) for t in claim_ids]
            ))
        ).scalars()
        deleted |= {str(r) for r in rows}
    if artifact_ids:
        rows = session.execute(
            select(ArtifactSegment.segment_id).where(ArtifactSegment.artifact_id.in_(
                [uuid.UUID(t) for t in artifact_ids]
            ))
        ).scalars()
        deleted |= {str(r) for r in rows}
    return deleted


# --------------------------------------------------------------------------- #
# Projector abstraction (Design Spec §9.1)
# --------------------------------------------------------------------------- #
class Projector(ABC):
    """Projector interface (Design Spec §9.1): identity / supports / prepare / apply /
    validate / rebuild / drop.

    `read_inputs` is the Transaction A read hook (loads all batch inputs) and together
    with the seven §9.1 methods forms the full protocol. Three-phase execution is driven
    uniformly by `ProjectorBatchRunner`; projectors must not hold sessions across phases.
    """

    @abstractmethod
    def identity(self) -> ProjectionIdentity:
        """Projection name, algorithm identity, and min event schema version (§9.1, §10.5)."""

    @abstractmethod
    def supports(self, event: EventRecord) -> bool:
        """Return whether this projector consumes the given event."""

    @abstractmethod
    def read_inputs(self, session: Session, events: Sequence[EventRecord]) -> Mapping[str, Any]:
        """Transaction A (read): load all inputs for this batch; session closes afterward."""

    @abstractmethod
    def prepare(self, events: Sequence[EventRecord], inputs: Mapping[str, Any]) -> PreparedBatch:
        """Outside transaction (compute): invoke guarded Embedding/LLM and stage results."""

    @abstractmethod
    def apply(self, session: Session, batch: PreparedBatch) -> ApplyResult:
        """Transaction B (write): idempotently write projection rows from staging; runner updates
        checkpoint.
        """

    @abstractmethod
    def validate(self, session: Session) -> ValidationReport:
        """Projection validation (projector portion of the Design Spec §9.3 checklist)."""

    @abstractmethod
    def rebuild(self, target_seq: int, *, runner: ProjectorBatchRunner) -> int:
        """Rebuild from an empty state in event order up to target_seq, returning final watermark (§9.3)."""

    @abstractmethod
    def drop(self, version: str, *, session: Session) -> int:
        """Delete all projection rows for the given version and return rows deleted (§9.1)."""


class BaseProjector(Projector):
    """Shared base implementation of rebuild (from empty) and drop (delete version rows)."""

    def rebuild(self, target_seq: int, *, runner: ProjectorBatchRunner) -> int:
        """Clear this version's rows and replay events in order up to target_seq (§9.3 build phase)."""
        with runner.open_session() as session:
            self.drop(self.identity().projection_version, session=session)
            session.commit()
        watermark = 0
        for _ in range(_MAX_REBUILD_BATCHES):
            result = runner.run_batch(target_seq=target_seq)
            if result.watermark == 0:
                break
            watermark = result.watermark
        return watermark

    @abstractmethod
    def delete_version_rows(self, session: Session, version: str) -> int:
        """Delete all projection rows belonging to the given projection version."""

    def drop(self, version: str, *, session: Session) -> int:
        return self.delete_version_rows(session, version)


#: Defensive ceiling on replay batches during rebuild (normally bounded by event count)
_MAX_REBUILD_BATCHES = 1_000_000


# --------------------------------------------------------------------------- #
# Three-phase batch runner (Design Spec §9.1)
# --------------------------------------------------------------------------- #
class ProjectorBatchRunner:
    """Three-phase batch runner: Transaction A (read) -> Out-of-tx (compute) -> Transaction B (write).

    - Automatically sets `ThreadTxnMarker` during transaction phases (INV-016 guardrail);
    - Transaction B re-verifies the lease fence (raising STALE_LEASE if fence returns False),
      idempotently writes projection rows from staging, advances the checkpoint in the same
      transaction, and deletes staging entries only after commit;
    - Deleting staging only post-commit ensures model results are reusable on tx failure (§9.1).
    """

    def __init__(
        self,
        *,
        projector: Projector,
        session_factory: sessionmaker[Session],
        checkpoints: ProjectionCheckpointStore,
        staging: StagingStore,
        marker: ThreadTxnMarker | None = None,
        batch_size: int = 100,
    ) -> None:
        if batch_size <= 0:
            raise InvariantViolationError("batch_size must be positive")
        self._projector = projector
        self._factory = session_factory
        self._checkpoints = checkpoints
        self._staging = staging
        self._marker = marker
        self._batch_size = batch_size

    @property
    def projector(self) -> Projector:
        return self._projector

    def open_session(self) -> Session:
        """Open a short-lived transaction session (caller is responsible for commit/close)."""
        return self._factory()

    def run_batch(
        self,
        *,
        target_seq: int | None = None,
        fence: Callable[[], bool] | None = None,
    ) -> BatchRunResult:
        """Run one three-phase batch; returns a zero-watermark result when no new events exist."""
        identity = self._projector.identity()
        name, version = identity.projection_name, identity.projection_version

        # ---- Transaction A (read): checkpoint -> events -> inputs -> commit & close ----
        events, inputs = self._phase_read(identity, target_seq)
        watermark = events[-1].event_seq if events else 0
        zero = BatchRunResult(
            projection_name=name,
            projection_version=version,
            events_seen=len(events),
            events_supported=sum(1 for e in events if self._projector.supports(e)),
            watermark=0,
            rows_written=0,
            rows_deleted=0,
            staging_computed=0,
            staging_reused=0,
        )
        if not events:
            return zero

        supported = tuple(e for e in events if self._projector.supports(e))

        # ---- Out-of-transaction (compute): Embedding/LLM -> StagingStore ----
        if supported:
            raw = self._projector.prepare(supported, inputs)
            batch = replace(raw, watermark=watermark)
        else:
            batch = PreparedBatch(identity=identity, watermark=watermark)

        # ---- Transaction B (write): fence -> projection rows + checkpoint atomically -> clean staging ----
        rows_written, rows_deleted = self._phase_write(identity, events, batch, fence)
        for key in batch.staging_keys:
            self._staging.delete(key)
        return BatchRunResult(
            projection_name=name,
            projection_version=version,
            events_seen=len(events),
            events_supported=len(supported),
            watermark=watermark,
            rows_written=rows_written,
            rows_deleted=rows_deleted,
            staging_computed=batch.staging_computed,
            staging_reused=batch.staging_reused,
        )

    # ------------------------------------------------------------------ #
    # Three-phase internals
    # ------------------------------------------------------------------ #
    def _phase_read(
        self, identity: ProjectionIdentity, target_seq: int | None
    ) -> tuple[list[EventRecord], Mapping[str, Any]]:
        session = self._factory()
        self._marker_open()
        try:
            cp = self._checkpoints.get(
                session, identity.projection_name, identity.projection_version
            )
            if cp is None:
                raise InvariantViolationError(
                    "projection checkpoint missing (call ensure before consuming)",
                    context={
                        "projection_name": identity.projection_name,
                        "projection_version": identity.projection_version,
                    },
                )
            stmt = select(DomainEvent).where(DomainEvent.event_seq > cp.last_event_seq)
            if target_seq is not None:
                stmt = stmt.where(DomainEvent.event_seq <= target_seq)
            stmt = stmt.order_by(DomainEvent.event_seq).limit(self._batch_size)
            rows = session.execute(stmt).scalars().all()
            events = [EventRecord.from_row(row) for row in rows]
            supported = [e for e in events if self._projector.supports(e)]
            for event in supported:
                if event.event_version < identity.min_event_schema_version:
                    raise ProtocolError(
                        "event schema version below projection floor (Design Spec §5.4 / §9.1)",
                        context={
                            "event_seq": event.event_seq,
                            "event_version": event.event_version,
                            "floor": identity.min_event_schema_version,
                        },
                    )
            inputs = self._projector.read_inputs(session, supported) if supported else {}
            session.commit()
            return events, inputs
        except BaseException:
            session.rollback()
            raise
        finally:
            session.close()
            self._marker_clear()

    def _phase_write(
        self,
        identity: ProjectionIdentity,
        events: Sequence[EventRecord],
        batch: PreparedBatch,
        fence: Callable[[], bool] | None,
    ) -> tuple[int, int]:
        session = self._factory()
        self._marker_open()
        try:
            # Transaction B re-verifies lease fence (Design Spec §9.1-3, §12.3)
            if fence is not None and not fence():
                raise StaleLeaseError(
                    "projection batch fence rejected (fencing token mismatch; commit rejected)",
                    context={
                        "projection_name": identity.projection_name,
                        "projection_version": identity.projection_version,
                    },
                )
            cp = self._checkpoints.get(
                session,
                identity.projection_name,
                identity.projection_version,
                for_update=True,
            )
            if cp is None:
                raise InvariantViolationError("projection checkpoint disappeared mid-batch")
            if cp.last_event_seq >= batch.watermark:
                # Already consumed (duplicate delivery): skip idempotently; never regress (INV-007)
                session.commit()
                return 0, 0
            if batch.items or batch.deletions:
                result = self._projector.apply(session, batch)
                rows_written, rows_deleted = result.rows_written, result.rows_deleted
            else:
                rows_written, rows_deleted = 0, 0
            # Advance checkpoint in the same transaction as projection writes (§9.1)
            self._checkpoints.advance(
                session,
                identity.projection_name,
                identity.projection_version,
                last_event_seq=batch.watermark,
                last_event_id=events[-1].event_id,
            )
            session.commit()
            return rows_written, rows_deleted
        except BaseException:
            session.rollback()
            raise
        finally:
            session.close()
            self._marker_clear()

    # ------------------------------------------------------------------ #
    # Guardrail marker
    # ------------------------------------------------------------------ #
    def _marker_open(self) -> None:
        if self._marker is not None:
            self._marker.set()

    def _marker_clear(self) -> None:
        if self._marker is not None:
            self._marker.clear()


# --------------------------------------------------------------------------- #
# Shared read-input helpers for projectors
# --------------------------------------------------------------------------- #
def load_deletion_state(
    session: Session, events: Sequence[EventRecord]
) -> tuple[tuple[DeletionRef, ...], set[str]]:
    """Transaction A helper: deletion directives + expanded deleted target IDs (including core.tombstones).

    Returned directives include in-batch deletion events and existing tombstones
    (target_type="*" matches any target by exact token); deleted_ids includes
    version/segment IDs expanded from claim/artifact-level tokens.
    """
    deletions = list(batch_deletions(events))
    tokens = tombstoned_tokens(session, events)
    covered = {ref.target_token for ref in deletions}
    deletions.extend(
        DeletionRef(target_type="*", target_token=t) for t in sorted(tokens - covered)
    )
    expanded = expand_deletion_targets(session, tuple(deletions))
    deleted_ids = {ref.target_token for ref in deletions} | expanded
    return tuple(deletions), deleted_ids


def tombstone_claims_for_ids(session: Session, claim_ids: Iterable[str]) -> set[str]:
    """Return claim tokens present in core.tombstones (used to verify no tombstone resurrection)."""
    from agent_memory.infrastructure.db.models_core import Tombstone

    ids = sorted(claim_ids)
    if not ids:
        return set()
    rows = session.execute(
        select(Tombstone.target_token).where(
            Tombstone.target_type == "claim", Tombstone.target_token.in_(ids)
        )
    ).scalars()
    return set(rows)


def canonical_scope_of(
    session: Session, *, target_type: str, target_id: uuid.UUID
) -> uuid.UUID | None:
    """Look up the canonical scope of an object (used to verify scope isolation)."""
    if target_type in ("claim", "claims"):
        row = session.execute(
            select(Claim.scope_id).where(Claim.claim_id == target_id)
        ).scalar_one_or_none()
        return row
    if target_type in ("artifact", "artifacts"):
        row = session.execute(
            select(Artifact.scope_id).where(Artifact.artifact_id == target_id)
        ).scalar_one_or_none()
        return row
    return None


__all__ = [
    "INPUT_TOMBSTONED",
    "ApplyResult",
    "BaseProjector",
    "BatchRunResult",
    "CheckResult",
    "DeletionRef",
    "EventRecord",
    "PreparedBatch",
    "PreparedItem",
    "ProjectionIdentity",
    "Projector",
    "ProjectorBatchRunner",
    "ValidationReport",
    "batch_deletions",
    "canonical_json",
    "canonical_scope_of",
    "deletion_ref",
    "event_resource",
    "expand_deletion_targets",
    "is_deletion_event",
    "load_deletion_state",
    "payload_input_hash",
    "stable_uuid",
    "stage_or_reuse",
    "tombstone_claims_for_ids",
    "tombstoned_tokens",
]
