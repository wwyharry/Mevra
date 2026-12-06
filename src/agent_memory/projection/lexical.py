"""SearchDocument lexical projection (Design Spec §6.12, §10.3, §6.15-13/14, §9.2).

Events (ClaimVersion / Segment, etc.) -> normalized_text (JiebaLexicalEngine) ->
`to_tsvector('simple')` -> `projection.search_documents`:

- `tokenizer_version` / `algorithm_identity` are stored per row (§10.5: computed from
  actual backend configuration as `lexical:gin:{tokenizer_version}:simple:rank=ts_rank_cd`);
- Text config is fixed to `simple` (§10.3: `english` is forbidden);
- Idempotency (§9.2): keyed by target version and projection version (deterministic
  `search_document_id`), so duplicate events never produce duplicate documents;
- Indexed query helper: pushes scope, availability, and temporal filters into WHERE (§6.12);
- GIN index existence check (§6.15-14): queries `pg_indexes`; if absent, validation fails
  and the projection version stays in `building` without cutover (INV-019).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import cast, delete, func, literal, literal_column, select, text
from sqlalchemy.dialects.postgresql import TSTZRANGE
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from agent_memory.domain.ports import StagingStore
from agent_memory.infrastructure.adapters.lexical_engine import JiebaLexicalEngine
from agent_memory.infrastructure.db.models_projection import SearchDocument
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
PROJECTION_NAME = "search_documents"

#: Fixed PostgreSQL text search config (Design Spec §10.3: `english` corrupts segmented CJK tokens)
TEXT_CONFIG = "simple"

#: Fixed ranking function (§10.3: this path uses ts_rank, not BM25)
RANK_FUNCTION = "ts_rank_cd"

#: Minimum supported event schema version
MIN_EVENT_SCHEMA_VERSION = 1

#: Event types consumed by the lexical projection
_CONTENT_EVENTS = frozenset({"ClaimCreated", "ClaimVersionAppended", "SegmentRecorded"})
_DELETE_EVENTS = frozenset({"ArtifactDeleted", "ContentDeleted"})

#: Text config argument for to_tsvector/to_tsquery: must be a SQL literal (unknown -> regconfig)
_REGCONFIG = literal_column("'simple'")

#: GIN index name (defined in models_projection; existence verified per §6.15-14)
GIN_INDEX_NAME = "ix_search_documents_lexical_vector"

#: Target lookup/dedup/delete index name (must exist per §6.15-13)
TARGET_INDEX_NAME = "ix_search_documents_projection_version_target_type_target_id"


@dataclass(frozen=True, slots=True)
class RecallSelfTest:
    """Fixed recall / counterevidence recall self-test case (Design Spec §9.3 checklist)."""

    name: str
    query: str
    expected_target_id: str
    #: "fixed" (fixed recall) | "counterevidence" (counterevidence recall)
    kind: str = "fixed"


def algorithm_identity(lexical: JiebaLexicalEngine) -> str:
    """Lexical algorithm identity computed from actual backend config (§10.5); never hardcoded."""
    return lexical.algorithm_identity().render()


class SearchDocumentProjector(BaseProjector):
    """SearchDocument lexical projector."""

    def __init__(
        self,
        *,
        staging: StagingStore,
        projection_version: str,
        lexical: JiebaLexicalEngine | None = None,
        projection_name: str = PROJECTION_NAME,
        recall_self_tests: Sequence[RecallSelfTest] = (),
    ) -> None:
        self._staging = staging
        self._version = projection_version
        self._name = projection_name
        self._lexical = lexical if lexical is not None else JiebaLexicalEngine()
        self._self_tests = tuple(recall_self_tests)

    # ------------------------------------------------------------------ #
    # Design Spec §9.1 interface
    # ------------------------------------------------------------------ #
    def identity(self) -> ProjectionIdentity:
        return ProjectionIdentity(
            projection_name=self._name,
            algorithm_identity=algorithm_identity(self._lexical),
            min_event_schema_version=MIN_EVENT_SCHEMA_VERSION,
            projection_version=self._version,
        )

    def supports(self, event: EventRecord) -> bool:
        return event.event_type in _CONTENT_EVENTS or event.event_type in _DELETE_EVENTS

    def read_inputs(self, session: Session, events: Sequence[EventRecord]) -> Mapping[str, Any]:
        """Transaction A: load canonical text rows (claim_versions / artifact_segments) and deletion state."""
        docs: list[dict[str, Any]] = []
        seen: set[tuple[str, str]] = set()
        for event in events:
            ref = event_resource(event)
            if ref is None:
                continue
            resource_type, resource_id = ref
            key = (resource_type, str(resource_id))
            if key in seen:
                continue
            seen.add(key)
            if resource_type == "claim_version":
                row = session.execute(
                    _claim_version_input_sql(),
                    {"cvid": resource_id},
                ).mappings().first()
                if row is not None:
                    docs.append(_claim_version_doc(row))
            elif resource_type == "artifact_segment":
                row = session.execute(
                    _segment_input_sql(),
                    {"sid": resource_id},
                ).mappings().first()
                if row is not None:
                    docs.append(_segment_doc(row))
        deletions, deleted_ids = load_deletion_state(session, events)
        return {"docs": docs, "deletions": deletions, "deleted_ids": deleted_ids}

    def prepare(self, events: Sequence[EventRecord], inputs: Mapping[str, Any]) -> PreparedBatch:
        """Out-of-tx compute: jieba tokenization -> normalized_text (CPU-only, no model calls) -> staging."""
        identity = self.identity()
        deleted_ids: set[str] = set(inputs.get("deleted_ids", ()))
        items: list[PreparedItem] = []
        computed = reused = 0
        for doc in inputs.get("docs", ()):
            # Tombstones supersede earlier content in the same batch (§9.2)
            if doc["target_id"] in deleted_ids or doc.get("target_version_id") in deleted_ids:
                continue
            if doc.get("claim_id") in deleted_ids:
                continue
            normalized = self._lexical.to_tsvector_text(doc["content_text"])
            watermark = int(doc["event_seq"])
            input_hash = payload_input_hash(doc["content_hash"], normalized, watermark)
            key = (
                f"projection/{self._name}/{self._version}/"
                f"{doc['target_type']}/{doc['target_id']}/{doc.get('target_version_id') or '-'}"
            )
            payload = canonical_json({**doc, "normalized_text": normalized})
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
                    kind="search_document",
                    ref=f"{doc['target_type']}:{doc['target_id']}",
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
        """Transaction B: deletions first, then idempotent search_documents writes (deterministic PK,
        §9.2).
        """
        rows_deleted = 0
        for ref in batch.deletions:
            rows_deleted += self._delete_target(session, ref)
        rows_written = 0
        table = SearchDocument.__table__
        for item in batch.items:
            entry = self._staging.get(item.staging_key)
            if entry is None:
                continue
            doc = json.loads(entry.payload.decode("utf-8"))
            doc_id = stable_uuid(
                "search_document",
                self._version,
                doc["target_type"],
                doc["target_id"],
                doc.get("target_version_id"),
            )
            stmt = pg_insert(table).values(
                projection_version=self._version,
                search_document_id=doc_id,
                scope_id=uuid.UUID(doc["scope_id"]),
                target_type=doc["target_type"],
                target_id=uuid.UUID(doc["target_id"]),
                target_version_id=(
                    None
                    if not doc.get("target_version_id")
                    else uuid.UUID(doc["target_version_id"])
                ),
                content_text=doc["content_text"],
                normalized_text=doc["normalized_text"],
                lexical_vector=func.to_tsvector(_REGCONFIG, doc["normalized_text"]),
                tokenizer_version=self._lexical.tokenizer_version(),
                algorithm_identity=self.identity().algorithm_identity,
                source_segment_id=(
                    None
                    if not doc.get("source_segment_id")
                    else uuid.UUID(doc["source_segment_id"])
                ),
                availability_status=doc["availability_status"],
                valid_range=cast(literal(doc["valid_range"]), TSTZRANGE),
                recorded_at=datetime.fromisoformat(doc["recorded_at"]),
                last_event_seq=int(doc["event_seq"]),
            )
            stmt = stmt.on_conflict_do_nothing(
                index_elements=["projection_version", "search_document_id"]
            )
            rows = session.execute(stmt.returning(table.c.search_document_id)).all()
            rows_written += len(rows)
        return ApplyResult(rows_written=rows_written, rows_deleted=rows_deleted)

    def validate(self, session: Session) -> ValidationReport:
        """Projection validation: index existence (§6.15-14 / INV-019), row count, tombstones, recall
        self-tests.
        """
        checks: list[CheckResult] = []
        checks.append(self._check_index(session, GIN_INDEX_NAME, "gin_index_exists"))
        checks.append(self._check_index(session, TARGET_INDEX_NAME, "target_index_exists"))
        count = session.execute(
            select(func.count()).select_from(SearchDocument).where(
                SearchDocument.projection_version == self._version
            )
        ).scalar_one()
        checks.append(CheckResult(name="object_count", passed=True, detail={"rows": int(count)}))
        checks.extend(self._check_tombstones(session))
        checks.extend(self._run_self_tests(session))
        return ValidationReport(checks=tuple(checks))

    # ------------------------------------------------------------------ #
    # Query helper (Design Spec §6.12: scope/availability/time in WHERE)
    # ------------------------------------------------------------------ #
    def search(
        self,
        session: Session,
        *,
        query: str,
        scope_id: uuid.UUID,
        limit: int,
        availability_status: str = "active",
        world_as_of: datetime | None = None,
        projection_version: str | None = None,
    ) -> Sequence[Mapping[str, Any]]:
        """Lexical search helper pushing scope, availability, and temporal filters into WHERE."""
        if limit <= 0:
            raise ValueError("limit must be positive")
        version = projection_version if projection_version is not None else self._version
        tsquery = self._lexical.build_tsquery(query)
        if not tsquery:
            return ()
        tsq = func.to_tsquery(_REGCONFIG, tsquery)
        match = SearchDocument.lexical_vector.op("@@")(tsq)
        rank = func.ts_rank_cd(SearchDocument.lexical_vector, tsq)
        stmt = (
            select(
                SearchDocument.search_document_id,
                SearchDocument.target_type,
                SearchDocument.target_id,
                SearchDocument.target_version_id,
                SearchDocument.scope_id,
                rank.label("score"),
            )
            .where(
                SearchDocument.projection_version == version,
                SearchDocument.scope_id == scope_id,
                SearchDocument.availability_status == availability_status,
                match,
            )
            .order_by(rank.desc(), SearchDocument.search_document_id)
            .limit(limit)
        )
        if world_as_of is not None:
            stmt = stmt.where(SearchDocument.valid_range.op("@>")(world_as_of))
        return [dict(row) for row in session.execute(stmt).mappings().all()]

    # ------------------------------------------------------------------ #
    # Internals
    # ------------------------------------------------------------------ #
    def _check_index(self, session: Session, index_name: str, check_name: str) -> CheckResult:
        """Verify index existence in pg_indexes (§6.15-14: missing index keeps version in building)."""
        exists = session.execute(
            text(
                "SELECT count(*) FROM pg_indexes "
                "WHERE schemaname = 'projection' AND indexname = :idx"
            ),
            {"idx": index_name},
        ).scalar_one()
        return CheckResult(
            name=check_name,
            passed=int(exists) == 1,
            detail={"index_name": index_name, "found": int(exists)},
        )

    def _check_tombstones(self, session: Session) -> list[CheckResult]:
        """Verify no tombstone resurrection (§9.2 / §9.3): zero rows reference tombstoned targets."""
        rows = session.execute(
            text(
                "SELECT sd.target_id::text AS tid, sd.target_version_id::text AS vid "
                "FROM projection.search_documents sd "
                "JOIN core.tombstones t ON t.target_token IN "
                "(sd.target_id::text, sd.target_version_id::text) "
                "WHERE sd.projection_version = :v"
            ),
            {"v": self._version},
        ).all()
        return [
            CheckResult(
                name="tombstone_not_resurrected", passed=not rows, detail={"revived": len(rows)}
            )
        ]

    def _run_self_tests(self, session: Session) -> list[CheckResult]:
        """Run fixed recall and counterevidence recall self-tests (Design Spec §9.3 checklist)."""
        checks: list[CheckResult] = []
        for test in self._self_tests:
            results = self.search(
                session,
                query=test.query,
                scope_id=_scope_of_target(session, test.expected_target_id),
                limit=16,
                projection_version=self._version,
            )
            found = any(str(r["target_id"]) == test.expected_target_id for r in results)
            checks.append(
                CheckResult(
                    name=f"{test.kind}_recall:{test.name}",
                    passed=found,
                    detail={"query": test.query, "expected": test.expected_target_id},
                )
            )
        return checks

    def _delete_target(self, session: Session, ref: DeletionRef) -> int:
        """Delete matching projection rows (exact match on target_id or target_version_id)."""
        try:
            token_uuid = uuid.UUID(ref.target_token)
        except ValueError:
            return 0
        deleted = session.execute(
            delete(SearchDocument).where(
                SearchDocument.projection_version == self._version,
                SearchDocument.target_id == token_uuid,
            )
        ).rowcount or 0
        deleted += session.execute(
            delete(SearchDocument).where(
                SearchDocument.projection_version == self._version,
                SearchDocument.target_version_id == token_uuid,
            )
        ).rowcount or 0
        if ref.target_type in ("artifact", "*"):
            # Expand artifact-level deletion to segment documents (aligned with core.tombstones.target_token)
            segment_ids = session.execute(
                text("SELECT segment_id FROM core.artifact_segments WHERE artifact_id = :aid"),
                {"aid": token_uuid},
            ).scalars()
            for sid in segment_ids:
                deleted += session.execute(
                    delete(SearchDocument).where(
                        SearchDocument.projection_version == self._version,
                        SearchDocument.target_id == sid,
                    )
                ).rowcount or 0
        return int(deleted)

    def delete_version_rows(self, session: Session, version: str) -> int:
        result = session.execute(
            delete(SearchDocument).where(SearchDocument.projection_version == version)
        )
        return int(result.rowcount or 0)


# --------------------------------------------------------------------------- #
# Input loading (Transaction A SQL: pass valid_range as text to avoid range round-trip ambiguity)
# --------------------------------------------------------------------------- #
def _claim_version_input_sql() -> Any:
    return text(
        "SELECT cv.claim_version_id::text AS target_version_id, cv.claim_id::text AS claim_id, "
        "cv.claim_id::text AS target_id, cv.scope_id::text AS scope_id, "
        "cv.content_text AS content_text, cv.content_hash AS content_hash, "
        "cv.event_seq AS event_seq, cv.recorded_at::text AS recorded_at, "
        "(cv.valid_range)::text AS valid_range "
        "FROM core.claim_versions cv WHERE cv.claim_version_id = :cvid"
    )


def _segment_input_sql() -> Any:
    return text(
        "SELECT s.segment_id::text AS target_version_id, s.segment_id::text AS target_id, "
        "s.artifact_id::text AS claim_id, s.scope_id::text AS scope_id, "
        "COALESCE(s.content_text, '') AS content_text, s.content_sha256 AS content_hash, "
        "s.event_seq AS event_seq, s.recorded_at::text AS recorded_at, "
        "(tstzrange(COALESCE(s.observed_at, s.recorded_at), 'infinity', '[)'))::text "
        "AS valid_range "
        "FROM core.artifact_segments s WHERE s.segment_id = :sid"
    )


def _claim_version_doc(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "target_type": "claim",
        "target_id": row["target_id"],
        "target_version_id": row["target_version_id"],
        "claim_id": row["claim_id"],
        "scope_id": row["scope_id"],
        "content_text": row["content_text"],
        "content_hash": row["content_hash"],
        "source_segment_id": None,
        "availability_status": "active",
        "valid_range": row["valid_range"],
        "recorded_at": row["recorded_at"],
        "event_seq": int(row["event_seq"]),
    }


def _segment_doc(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "target_type": "artifact_segment",
        "target_id": row["target_id"],
        "target_version_id": None,
        "claim_id": None,
        "scope_id": row["scope_id"],
        "content_text": row["content_text"],
        "content_hash": row["content_hash"],
        "source_segment_id": row["target_id"],
        "availability_status": "active",
        "valid_range": row["valid_range"],
        "recorded_at": row["recorded_at"],
        "event_seq": int(row["event_seq"]),
    }


def _scope_of_target(session: Session, target_id: str) -> uuid.UUID:
    """Resolve the scope of a self-test target (fixed recall queries require a scope filter)."""
    row = session.execute(
        text(
            "SELECT scope_id::text FROM ("
            " SELECT scope_id, target_id::text AS tid FROM projection.search_documents "
            " UNION ALL "
            " SELECT scope_id, claim_id::text AS tid FROM core.claims"
            ") x WHERE x.tid = :tid LIMIT 1"
        ),
        {"tid": target_id},
    ).scalar_one_or_none()
    if row is None:
        raise ValueError(f"self-test target {target_id} has no scope")
    return uuid.UUID(str(row))


__all__ = [
    "GIN_INDEX_NAME",
    "MIN_EVENT_SCHEMA_VERSION",
    "PROJECTION_NAME",
    "RANK_FUNCTION",
    "TARGET_INDEX_NAME",
    "TEXT_CONFIG",
    "RecallSelfTest",
    "SearchDocumentProjector",
    "algorithm_identity",
]
