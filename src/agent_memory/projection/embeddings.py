"""Embedding vector projection (Design Spec §6.12, §9.2, §6.15-6, §10.6).

- Idempotent (§9.2): deduplicated by content hash + target version + algorithm identity;
- Calls EmbeddingGateway outside DB transactions during `prepare` (staging is reusable:
  retrying after a Transaction B failure does not recompute embeddings, §9.1);
- Fixed vector dimensions within a `projection_version` (§6.15-6): before apply, verifies
  existing rows match `embedding_model + model_revision + dimensions + normalization_version`,
  raising INVARIANT_VIOLATION / ALGORITHM_IDENTITY_MISMATCH on mismatch;
- Switching models requires a new projection version via blue-green rebuild (§10.6):
  constructors accept `expected_algorithm_identity` and block on mismatch.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import delete, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from agent_memory.domain.algorithm_identity import assert_identity_match
from agent_memory.domain.errors import InvariantViolationError
from agent_memory.domain.ports import EmbeddingGateway, StagingStore
from agent_memory.infrastructure.db.models_projection import Embedding
from agent_memory.projection.base import (
    ApplyResult,
    BaseProjector,
    CheckResult,
    DeletionRef,
    EventRecord,
    PreparedBatch,
    PreparedItem,
    ProjectionIdentity,
    ValidationReport,
    canonical_json,
    event_resource,
    load_deletion_state,
    payload_input_hash,
    stable_uuid,
    stage_or_reuse,
)

#: Projection name
PROJECTION_NAME = "embeddings"

#: Minimum supported event schema version
MIN_EVENT_SCHEMA_VERSION = 1

#: Consumed content and deletion event types
_CONTENT_EVENTS = frozenset({"ClaimCreated", "ClaimVersionAppended", "SegmentRecorded"})
_DELETE_EVENTS = frozenset({"ArtifactDeleted", "ContentDeleted"})


class EmbeddingProjector(BaseProjector):
    """Embedding vector projector."""

    def __init__(
        self,
        *,
        staging: StagingStore,
        projection_version: str,
        gateway: EmbeddingGateway,
        projection_name: str = PROJECTION_NAME,
        expected_algorithm_identity: str | None = None,
    ) -> None:
        self._staging = staging
        self._version = projection_version
        self._name = projection_name
        self._gateway = gateway
        # Cache gateway identity at construction (§9.1: never touch gateway methods inside transactions)
        self._identity = gateway.identity()
        actual = self._identity.render()
        # Model changes require a new projection version (§10.6): block on mismatch (INV-018)
        if expected_algorithm_identity is not None:
            assert_identity_match(expected_algorithm_identity, actual)

    # ------------------------------------------------------------------ #
    # Design Spec §9.1 interface
    # ------------------------------------------------------------------ #
    def identity(self) -> ProjectionIdentity:
        return ProjectionIdentity(
            projection_name=self._name,
            algorithm_identity=self._identity.render(),
            min_event_schema_version=MIN_EVENT_SCHEMA_VERSION,
            projection_version=self._version,
        )

    def supports(self, event: EventRecord) -> bool:
        return event.event_type in _CONTENT_EVENTS or event.event_type in _DELETE_EVENTS

    def read_inputs(self, session: Session, events: Sequence[EventRecord]) -> Mapping[str, Any]:
        """Transaction A: load batch text content, existing embeddings (for dedup), and deletion state."""
        contents: list[dict[str, Any]] = []
        seen: set[str] = set()
        for event in events:
            ref = event_resource(event)
            if ref is None:
                continue
            resource_type, resource_id = ref
            key = f"{resource_type}:{resource_id}"
            if key in seen:
                continue
            seen.add(key)
            row = self._load_content(session, resource_type, resource_id)
            if row is not None:
                contents.append(row)
        deletions, deleted_ids = load_deletion_state(session, events)
        # Existing vectors for deduplication by content hash + target version + algorithm identity (§9.2)
        existing = self._load_existing(session, contents)
        return {
            "contents": contents,
            "existing": existing,
            "deletions": deletions,
            "deleted_ids": deleted_ids,
        }

    def prepare(self, events: Sequence[EventRecord], inputs: Mapping[str, Any]) -> PreparedBatch:
        """Out-of-tx compute: call EmbeddingGateway (outside DB tx) and write to StagingStore.

        Deduplication (§9.2): skip existing vectors with matching content hash, target
        version, and algorithm identity; staging reuse (§9.1): skip recomputing entries
        with matching key, input hash, and algorithm identity.
        """
        identity = self.identity()
        deleted_ids: set[str] = set(inputs.get("deleted_ids", ()))
        existing: set[tuple[str, str, str]] = set(inputs.get("existing", ()))
        contents = list(inputs.get("contents", ()))
        items: list[PreparedItem] = []
        to_compute: list[dict[str, Any]] = []
        computed = reused = 0

        for content in contents:
            if (
                content["target_id"] in deleted_ids
                or content.get("target_version_id") in deleted_ids
            ):
                continue
            dedupe_key = (
                content["content_hash"],
                content.get("target_version_id") or "",
                identity.algorithm_identity,
            )
            if dedupe_key in existing:
                continue  # Deduplicated by content hash + target version + algorithm identity (§9.2)
            content_hash = content["content_hash"]
            key = (
                f"projection/{self._name}/{self._version}/"
                f"{content['target_type']}/{content['target_id']}/"
                f"{content.get('target_version_id') or '-'}/{content_hash}"
            )
            input_hash = payload_input_hash(content_hash, identity.algorithm_identity)
            cached = self._staging.get(key)
            if (
                cached is not None
                and cached.input_hash == input_hash
                and cached.algorithm_identity == identity.algorithm_identity
            ):
                reused += 1
                items.append(
                    PreparedItem(
                        staging_key=key,
                        input_hash=input_hash,
                        watermark=int(content["event_seq"]),
                        kind="embedding",
                        ref=f"{content['target_type']}:{content['target_id']}",
                    )
                )
                continue
            to_compute.append({**content, "_staging_key": key, "_input_hash": input_hash})

        # Embedding call happens outside any DB transaction (INV-016: enforced by guardrails)
        if to_compute:
            results = self._gateway.embed([c["content_text"] for c in to_compute])
            if len(results) != len(to_compute):
                raise InvariantViolationError("embedding gateway returned wrong result count")
            for content, result in zip(to_compute, results, strict=True):
                self._assert_same_identity(result)
                payload = canonical_json(
                    {
                        "vector": list(result.vector),
                        "dimensions": result.dimensions,
                        "embedding_model": result.embedding_model,
                        "model_revision": result.model_revision,
                        "normalization_version": result.normalization_version,
                        "content": content,
                    }
                )
                stage_or_reuse(
                    self._staging,
                    key=content["_staging_key"],
                    payload=payload,
                    watermark=int(content["event_seq"]),
                    input_hash=content["_input_hash"],
                    algorithm_identity=identity.algorithm_identity,
                )
                computed += 1
                items.append(
                    PreparedItem(
                        staging_key=content["_staging_key"],
                        input_hash=content["_input_hash"],
                        watermark=int(content["event_seq"]),
                        kind="embedding",
                        ref=f"{content['target_type']}:{content['target_id']}",
                    )
                )
        return PreparedBatch(
            identity=identity,
            watermark=max((i.watermark for i in items), default=0),
            items=tuple(items),
            deletions=tuple(inputs.get("deletions", ())),
            staging_computed=computed,
            staging_reused=reused,
        )

    def apply(self, session: Session, batch: PreparedBatch) -> ApplyResult:
        """Transaction B: verify fixed dimensions (§6.15-6), apply deletions first, then idempotently
        write embeddings.
        """
        rows_deleted = 0
        for ref in batch.deletions:
            rows_deleted += self._delete_target(session, ref)
        self._assert_dimension_fixed(session)
        rows_written = 0
        table = Embedding.__table__
        for item in batch.items:
            entry = self._staging.get(item.staging_key)
            if entry is None:
                continue
            doc = json.loads(entry.payload.decode("utf-8"))
            content = doc["content"]
            embedding_id = stable_uuid(
                "embedding",
                self._version,
                content["target_type"],
                content["target_id"],
                content.get("target_version_id"),
                content["content_hash"],
                self.identity().algorithm_identity,
            )
            stmt = pg_insert(table).values(
                projection_version=self._version,
                embedding_id=embedding_id,
                scope_id=uuid.UUID(content["scope_id"]),
                target_type=content["target_type"],
                target_id=uuid.UUID(content["target_id"]),
                target_version_id=(
                    None
                    if not content.get("target_version_id")
                    else uuid.UUID(content["target_version_id"])
                ),
                source_segment_id=(
                    None
                    if not content.get("source_segment_id")
                    else uuid.UUID(content["source_segment_id"])
                ),
                embedding_model=doc["embedding_model"],
                model_revision=doc["model_revision"],
                dimensions=int(doc["dimensions"]),
                normalization_version=doc["normalization_version"],
                vector=[float(x) for x in doc["vector"]],
                content_hash=content["content_hash"],
                last_event_seq=int(content["event_seq"]),
                created_at=datetime.now(timezone.utc),
            )
            stmt = stmt.on_conflict_do_nothing(
                index_elements=["projection_version", "embedding_id"]
            )
            rows = session.execute(stmt.returning(table.c.embedding_id)).all()
            rows_written += len(rows)
        return ApplyResult(rows_written=rows_written, rows_deleted=rows_deleted)

    def validate(self, session: Session) -> ValidationReport:
        """Projection validation: fixed dimensions, consistent algorithm identity, row count, no
        tombstone resurrection.
        """
        rows = (
            session.execute(
                select(Embedding).where(Embedding.projection_version == self._version)
            )
            .scalars()
            .all()
        )
        identity = self.identity().algorithm_identity
        dims = {int(r.dimensions) for r in rows}
        identities = {
            f"vector:{r.embedding_model}:{r.model_revision}"
            f":{r.dimensions}:{r.normalization_version}"
            for r in rows
        }
        revived = session.execute(
            text(
                "SELECT count(*) FROM projection.embeddings e "
                "JOIN core.tombstones t ON t.target_token IN "
                "(e.target_id::text, e.target_version_id::text) "
                "WHERE e.projection_version = :v"
            ),
            {"v": self._version},
        ).scalar_one()
        return ValidationReport(
            checks=(
                CheckResult(
                    name="dimension_fixed",
                    passed=len(dims) <= 1,
                    detail={"dimensions": sorted(dims)},
                ),
                CheckResult(
                    name="algorithm_identity_consistent",
                    passed=identities <= {identity},
                    detail={"identities": sorted(identities)},
                ),
                CheckResult(name="object_count", passed=True, detail={"rows": len(rows)}),
                CheckResult(
                    name="tombstone_not_resurrected",
                    passed=int(revived) == 0,
                    detail={"revived": int(revived)},
                ),
            )
        )

    # ------------------------------------------------------------------ #
    # Internals
    # ------------------------------------------------------------------ #
    def _assert_same_identity(self, result: Any) -> None:
        """Algorithm identity returned by gateway must match projection identity (§10.5 / §10.6)."""
        assert_identity_match(
            self._identity.render(),
            result.algorithm_identity().render(),
        )

    def _assert_dimension_fixed(self, session: Session) -> None:
        """Dimensions and algorithm identity are fixed within a projection_version (§6.15-6)."""
        row = session.execute(
            select(
                Embedding.dimensions,
                Embedding.embedding_model,
                Embedding.model_revision,
                Embedding.normalization_version,
            )
            .where(Embedding.projection_version == self._version)
            .limit(1)
        ).first()
        if row is None:
            return
        expected = self._identity
        actual_identity = (
            f"vector:{row.embedding_model}:{row.model_revision}"
            f":{row.dimensions}:{row.normalization_version}"
        )
        if int(row.dimensions) != expected.dimensions or actual_identity != (
            expected.render()
        ):
            raise InvariantViolationError(
                "embedding dimension/identity fixed per projection_version (Design Spec §6.15-6 / §10.6)",
                context={
                    "projection_version": self._version,
                    "existing_identity": actual_identity,
                    "expected_identity": expected.render(),
                },
            )

    def _load_content(
        self, session: Session, resource_type: str, resource_id: uuid.UUID
    ) -> dict[str, Any] | None:
        if resource_type == "claim_version":
            row = session.execute(
                text(
                    "SELECT cv.claim_version_id::text AS target_version_id, "
                    "cv.claim_id::text AS target_id, cv.scope_id::text AS scope_id, "
                    "cv.content_text AS content_text, cv.content_hash AS content_hash, "
                    "cv.event_seq AS event_seq "
                    "FROM core.claim_versions cv WHERE cv.claim_version_id = :rid"
                ),
                {"rid": resource_id},
            ).mappings().first()
            if row is None:
                return None
            return {
                "target_type": "claim",
                "target_id": row["target_id"],
                "target_version_id": row["target_version_id"],
                "scope_id": row["scope_id"],
                "source_segment_id": None,
                "content_text": row["content_text"],
                "content_hash": row["content_hash"],
                "event_seq": int(row["event_seq"]),
            }
        if resource_type == "artifact_segment":
            row = session.execute(
                text(
                    "SELECT s.segment_id::text AS target_id, s.scope_id::text AS scope_id, "
                    "COALESCE(s.content_text, '') AS content_text, "
                    "s.content_sha256 AS content_hash, s.event_seq AS event_seq "
                    "FROM core.artifact_segments s WHERE s.segment_id = :rid"
                ),
                {"rid": resource_id},
            ).mappings().first()
            if row is None:
                return None
            return {
                "target_type": "artifact_segment",
                "target_id": row["target_id"],
                "target_version_id": None,
                "scope_id": row["scope_id"],
                "source_segment_id": row["target_id"],
                "content_text": row["content_text"],
                "content_hash": row["content_hash"],
                "event_seq": int(row["event_seq"]),
            }
        return None

    def _load_existing(
        self, session: Session, contents: Sequence[Mapping[str, Any]]
    ) -> set[tuple[str, str, str]]:
        if not contents:
            return set()
        target_ids = [uuid.UUID(str(c["target_id"])) for c in contents]
        rows = session.execute(
            select(
                Embedding.content_hash,
                Embedding.target_version_id,
                Embedding.embedding_model,
                Embedding.model_revision,
                Embedding.dimensions,
                Embedding.normalization_version,
            ).where(
                Embedding.projection_version == self._version,
                Embedding.target_id.in_(target_ids),
            )
        ).all()
        return {
            (
                str(r.content_hash),
                "" if r.target_version_id is None else str(r.target_version_id),
                f"vector:{r.embedding_model}:{r.model_revision}"
                f":{r.dimensions}:{r.normalization_version}",
            )
            for r in rows
        }

    def _delete_target(self, session: Session, ref: DeletionRef) -> int:
        try:
            token_uuid = uuid.UUID(ref.target_token)
        except ValueError:
            return 0
        deleted = session.execute(
            delete(Embedding).where(
                Embedding.projection_version == self._version,
                Embedding.target_id == token_uuid,
            )
        ).rowcount or 0
        deleted += session.execute(
            delete(Embedding).where(
                Embedding.projection_version == self._version,
                Embedding.target_version_id == token_uuid,
            )
        ).rowcount or 0
        return int(deleted)

    def delete_version_rows(self, session: Session, version: str) -> int:
        result = session.execute(
            delete(Embedding).where(Embedding.projection_version == version)
        )
        return int(result.rowcount or 0)


__all__ = [
    "MIN_EVENT_SCHEMA_VERSION",
    "PROJECTION_NAME",
    "EmbeddingProjector",
]
