"""CurrentBelief projection (Design Spec §6.12, §9.2, §9.4).

`projection.current_beliefs` is strictly a read view over the latest canonical
BeliefRevision and must never be mutated directly by APIs. Consumes
`BeliefRevisionAppended` events via guarded upserts:

- Older events must never overwrite newer state (§9.2): upsert is fenced with
  `excluded.last_event_seq > current_beliefs.last_event_seq`;
- Duplicate events must not create duplicate rows (INV-007): primary key
  `(projection_version, scope_id, claim_id)`;
- Tombstones supersede earlier content in the same batch (§9.2): deletions apply
  before writes, and rebuilds never resurrect tombstoned records;
- Degradation (§9.4): resolve directly from canonical BeliefRevision; never serve
  stale cached values as current.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from agent_memory.domain.ports import StagingStore
from agent_memory.infrastructure.db.models_core import BeliefRevision
from agent_memory.infrastructure.db.models_projection import CurrentBelief
from agent_memory.projection.base import (
    ApplyResult,
    BaseProjector,
    CheckResult,
    DeletionRef,
    EventRecord,
    PreparedBatch,
    PreparedItem,
    ProjectionIdentity,
    ProjectorBatchRunner,
    ValidationReport,
    canonical_json,
    event_resource,
    load_deletion_state,
    payload_input_hash,
    stage_or_reuse,
)
from agent_memory.projection.checkpoint import ProjectionCheckpointStore

#: Projection name (ops.projection_checkpoints.projection_name and identity prefix)
PROJECTION_NAME = "current_belief"

#: Ruleset version for algorithm identity (Design Spec §10.5: rule change requires new projection version)
RULESET_VERSION = "belief-summary-v1"

#: Minimum supported event schema version (Design Spec §9.1)
MIN_EVENT_SCHEMA_VERSION = 1

#: Event types consumed by this projector
_BELIEF_EVENT = "BeliefRevisionAppended"
_DELETE_EVENTS = frozenset({"ArtifactDeleted", "ContentDeleted"})


def algorithm_identity() -> str:
    """Return CurrentBelief algorithm identity (deterministic ruleset version)."""
    return f"belief:ruleset={RULESET_VERSION}"


class CurrentBeliefProjector(BaseProjector):
    """CurrentBelief projector (Design Spec §6.12, §9.2)."""

    def __init__(
        self,
        *,
        staging: StagingStore,
        projection_version: str,
        projection_name: str = PROJECTION_NAME,
    ) -> None:
        self._staging = staging
        self._version = projection_version
        self._name = projection_name

    # ------------------------------------------------------------------ #
    # Design Spec §9.1 interface
    # ------------------------------------------------------------------ #
    def identity(self) -> ProjectionIdentity:
        return ProjectionIdentity(
            projection_name=self._name,
            algorithm_identity=algorithm_identity(),
            min_event_schema_version=MIN_EVENT_SCHEMA_VERSION,
            projection_version=self._version,
        )

    def supports(self, event: EventRecord) -> bool:
        return event.event_type == _BELIEF_EVENT or event.event_type in _DELETE_EVENTS

    def read_inputs(self, session: Session, events: Sequence[EventRecord]) -> Mapping[str, Any]:
        """Transaction A: load canonical BeliefRevision rows and deletion state for this batch."""
        revisions: list[dict[str, Any]] = []
        seen: set[uuid.UUID] = set()
        for event in events:
            if event.event_type != _BELIEF_EVENT:
                continue
            ref = event_resource(event)
            if ref is None or ref[0] != "belief_revision":
                continue
            revision_id = ref[1]
            if revision_id in seen:
                continue
            seen.add(revision_id)
            row = session.execute(
                select(BeliefRevision).where(BeliefRevision.belief_revision_id == revision_id)
            ).scalar_one_or_none()
            if row is None:
                continue
            revisions.append(
                {
                    "belief_revision_id": str(row.belief_revision_id),
                    "claim_id": str(row.claim_id),
                    "claim_version_id": str(row.claim_version_id),
                    "scope_id": str(row.scope_id),
                    "epistemic_status": str(row.epistemic_status),
                    "verification_status": str(row.verification_status),
                    "availability_status": str(row.availability_status),
                    "confidence": None if row.confidence is None else float(row.confidence),
                    "event_seq": int(row.event_seq),
                    "recorded_at": row.recorded_at.isoformat(),
                }
            )
        deletions, deleted_ids = load_deletion_state(session, events)
        return {"revisions": revisions, "deletions": deletions, "deleted_ids": deleted_ids}

    def prepare(self, events: Sequence[EventRecord], inputs: Mapping[str, Any]) -> PreparedBatch:
        """Out-of-tx compute: deterministic packaging (no model calls) written to StagingStore."""
        identity = self.identity()
        deleted_ids: set[str] = set(inputs.get("deleted_ids", ()))
        deletions: tuple[DeletionRef, ...] = tuple(inputs.get("deletions", ()))
        items: list[PreparedItem] = []
        computed = reused = 0
        for rev in inputs.get("revisions", ()):
            # Tombstones supersede earlier content in the same batch (§9.2): skip deleted targets
            if rev["claim_id"] in deleted_ids or rev["belief_revision_id"] in deleted_ids:
                continue
            watermark = int(rev["event_seq"])
            input_hash = payload_input_hash(
                rev["belief_revision_id"], rev["claim_version_id"],
                rev["epistemic_status"], rev["verification_status"],
                rev["availability_status"], rev["confidence"], watermark,
            )
            key = f"projection/{self._name}/{self._version}/{rev['scope_id']}/{rev['claim_id']}"
            payload = canonical_json(rev)
            if stage_or_reuse(
                self._staging,
                key=key,
                payload=payload,
                watermark=watermark,
                input_hash=input_hash,
                algorithm_identity=identity.algorithm_identity,
            ):
                computed += 1
            else:
                reused += 1
            items.append(
                PreparedItem(
                    staging_key=key,
                    input_hash=input_hash,
                    watermark=watermark,
                    kind="belief",
                    ref=f"claim:{rev['claim_id']}",
                )
            )
        return PreparedBatch(
            identity=identity,
            watermark=max((i.watermark for i in items), default=0),
            items=tuple(items),
            deletions=deletions,
            staging_computed=computed,
            staging_reused=reused,
        )

    def apply(self, session: Session, batch: PreparedBatch) -> ApplyResult:
        """Transaction B: deletions first, then guarded upsert (older events never overwrite newer state,
        §9.2).
        """
        rows_deleted = 0
        for ref in batch.deletions:
            rows_deleted += self._delete_target(session, ref)
        rows_written = 0
        table = CurrentBelief.__table__
        for item in batch.items:
            entry = self._staging.get(item.staging_key)
            if entry is None:
                continue  # Missing staging entry treated as uncomputed; runner manages watermark
            rev = json.loads(entry.payload.decode("utf-8"))
            stmt = pg_insert(table).values(
                projection_version=self._version,
                scope_id=uuid.UUID(rev["scope_id"]),
                claim_id=uuid.UUID(rev["claim_id"]),
                claim_version_id=uuid.UUID(rev["claim_version_id"]),
                belief_revision_id=uuid.UUID(rev["belief_revision_id"]),
                epistemic_status=rev["epistemic_status"],
                verification_status=rev["verification_status"],
                availability_status=rev["availability_status"],
                confidence=rev["confidence"],
                last_event_seq=int(rev["event_seq"]),
                built_at=datetime.now(timezone.utc),
            )
            # Older events must never overwrite newer state (§9.2): only update on strictly higher event_seq
            stmt = stmt.on_conflict_do_update(
                index_elements=["projection_version", "scope_id", "claim_id"],
                set_={
                    "claim_version_id": stmt.excluded.claim_version_id,
                    "belief_revision_id": stmt.excluded.belief_revision_id,
                    "epistemic_status": stmt.excluded.epistemic_status,
                    "verification_status": stmt.excluded.verification_status,
                    "availability_status": stmt.excluded.availability_status,
                    "confidence": stmt.excluded.confidence,
                    "last_event_seq": stmt.excluded.last_event_seq,
                    "built_at": stmt.excluded.built_at,
                },
                where=(table.c.last_event_seq < stmt.excluded.last_event_seq),
            )
            # RETURNING yields only actually inserted/updated rows (rows fenced by WHERE are excluded)
            rows = session.execute(stmt.returning(table.c.claim_id)).all()
            rows_written += len(rows)
        return ApplyResult(rows_written=rows_written, rows_deleted=rows_deleted)

    def validate(self, session: Session) -> ValidationReport:
        """Projection validation: object count, tombstone non-resurrection, and scope isolation."""
        rows = (
            session.execute(
                select(CurrentBelief).where(CurrentBelief.projection_version == self._version)
            )
            .scalars()
            .all()
        )
        from agent_memory.infrastructure.db.models_core import Tombstone

        tombstoned = set(
            session.execute(
                select(Tombstone.target_token).where(Tombstone.target_type == "claim")
            ).scalars()
        )
        revived = [r.claim_id for r in rows if str(r.claim_id) in tombstoned]
        from agent_memory.infrastructure.db.models_core import Claim

        scope_ok = True
        for row in rows:
            canonical_scope = session.execute(
                select(Claim.scope_id).where(Claim.claim_id == row.claim_id)
            ).scalar_one_or_none()
            if canonical_scope is not None and canonical_scope != row.scope_id:
                scope_ok = False
                break
        return ValidationReport(
            checks=(
                CheckResult(name="object_count", passed=True, detail={"rows": len(rows)}),
                CheckResult(name="tombstone_not_resurrected", passed=not revived, detail=revived),
                CheckResult(name="scope_isolation", passed=scope_ok),
            )
        )

    # ------------------------------------------------------------------ #
    # Internals
    # ------------------------------------------------------------------ #
    def _delete_target(self, session: Session, ref: DeletionRef) -> int:
        """Remove projection rows matching the deletion directive (exact claim_id token match)."""
        try:
            token_uuid = uuid.UUID(ref.target_token)
        except ValueError:
            return 0
        if ref.target_type not in ("claim", "*", "belief_revision"):
            return 0
        result = session.execute(
            delete(CurrentBelief).where(
                CurrentBelief.projection_version == self._version,
                CurrentBelief.claim_id == token_uuid,
            )
        )
        return int(result.rowcount or 0)

    def delete_version_rows(self, session: Session, version: str) -> int:
        result = session.execute(
            delete(CurrentBelief).where(CurrentBelief.projection_version == version)
        )
        return int(result.rowcount or 0)


def build_current_belief_runner(
    *,
    staging: StagingStore,
    session_factory: Any,
    checkpoints: ProjectionCheckpointStore,
    projection_version: str,
    marker: Any = None,
    batch_size: int = 100,
) -> ProjectorBatchRunner:
    """Assemble a three-phase batch runner for CurrentBelief (convenience factory)."""
    projector = CurrentBeliefProjector(staging=staging, projection_version=projection_version)
    return ProjectorBatchRunner(
        projector=projector,
        session_factory=session_factory,
        checkpoints=checkpoints,
        staging=staging,
        marker=marker,
        batch_size=batch_size,
    )


def resolve_current_belief(
    session: Session,
    *,
    projection_version: str,
    scope_id: uuid.UUID,
    claim_id: uuid.UUID,
) -> Mapping[str, Any] | None:
    """Read current belief projection row (Design Spec §9.4: caller falls back to canonical if missing)."""
    row = session.execute(
        select(CurrentBelief).where(
            CurrentBelief.projection_version == projection_version,
            CurrentBelief.scope_id == scope_id,
            CurrentBelief.claim_id == claim_id,
        )
    ).scalar_one_or_none()
    if row is None:
        return None
    return {
        "claim_id": str(row.claim_id),
        "claim_version_id": str(row.claim_version_id),
        "belief_revision_id": str(row.belief_revision_id),
        "epistemic_status": str(row.epistemic_status),
        "verification_status": str(row.verification_status),
        "availability_status": str(row.availability_status),
        "confidence": None if row.confidence is None else float(row.confidence),
        "last_event_seq": int(row.last_event_seq),
    }


def resolve_from_canonical(
    session: Session,
    *,
    scope_id: uuid.UUID,
    claim_id: uuid.UUID,
) -> Mapping[str, Any] | None:
    """Degradation path (Design Spec §9.4): resolve current belief from canonical BeliefRevision."""
    row = session.execute(
        select(BeliefRevision)
        .where(BeliefRevision.scope_id == scope_id, BeliefRevision.claim_id == claim_id)
        .order_by(BeliefRevision.event_seq.desc())
        .limit(1)
    ).scalar_one_or_none()
    if row is None:
        return None
    return {
        "claim_id": str(row.claim_id),
        "claim_version_id": str(row.claim_version_id),
        "belief_revision_id": str(row.belief_revision_id),
        "epistemic_status": str(row.epistemic_status),
        "verification_status": str(row.verification_status),
        "availability_status": str(row.availability_status),
        "confidence": None if row.confidence is None else float(row.confidence),
        "last_event_seq": int(row.event_seq),
    }


__all__ = [
    "MIN_EVENT_SCHEMA_VERSION",
    "PROJECTION_NAME",
    "RULESET_VERSION",
    "CurrentBeliefProjector",
    "algorithm_identity",
    "build_current_belief_runner",
    "resolve_current_belief",
    "resolve_from_canonical",
]
