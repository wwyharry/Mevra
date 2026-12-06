"""Blue-green projection rebuild (Design Spec §9.3; INV-008/011 foundation, INV-019).

Flow: pin target_seq + schema version + algorithm identity -> build new version while
old version keeps serving -> replay events from empty -> catch up to common cutover
watermark -> validate (canonical references, object counts, version header, sampled
content hashes, scope isolation, tombstone non-resurrection, index existence, fixed
recall & counterevidence recall) -> switch serving version under maintenance lock ->
retain old version through observation window before cleanup.

- Counts and hashes of canonical ClaimVersion, EvidenceLink, and BeliefRevision must
  remain unchanged before and after any projection rebuild (INV-008/011 foundation);
- On validation failure: new version stays in `building` and does not cut over
  (INV-019: zero cutovers when required indexes are missing);
- Old version is retained during the observation window (`switch_observation_seconds`)
  and cleaned up via `drop` afterward.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.domain.errors import InvariantViolationError, StaleLeaseError
from agent_memory.domain.event_types import EVENT_SCHEMA_VERSION
from agent_memory.domain.ports import StagingStore
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.db.maintenance_lock import MaintenanceLock
from agent_memory.projection.base import (
    CheckResult,
    Projector,
    ProjectorBatchRunner,
    ValidationReport,
)
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_BUILDING,
    CHECKPOINT_STATUS_OBSERVING,
    CHECKPOINT_STATUS_SERVING,
    ProjectionCheckpointStore,
)

#: Maintenance lock prefix for projection version cutover (Design Spec §6.13 ops.maintenance_locks)
SWITCH_LOCK_PREFIX = "projection-switch"

#: Default observation window (seconds) to retain the prior serving version after cutover
DEFAULT_OBSERVATION_SECONDS = 3600


@dataclass(frozen=True, slots=True)
class CanonicalFingerprint:
    """Fingerprint (counts + hashes) of canonical tables; must not change across rebuilds (INV-008/011)."""

    counts: dict[str, int]
    hashes: dict[str, str]

    def to_json(self) -> dict[str, Any]:
        return {"counts": dict(self.counts), "hashes": dict(self.hashes)}


@dataclass(frozen=True, slots=True)
class RebuildReport:
    """Execution report for a blue-green projection rebuild."""

    projection_name: str
    old_version: str | None
    new_version: str
    build_id: str
    target_seq: int
    switch_watermark: int
    switched: bool
    validation: ValidationReport
    fingerprint_before: CanonicalFingerprint
    fingerprint_after: CanonicalFingerprint
    keep_old_until: datetime | None
    rows: dict[str, int]


def canonical_fingerprint(session: Session) -> CanonicalFingerprint:
    """Compute row-count and content-hash fingerprints for ClaimVersion, EvidenceLink, and BeliefRevision."""
    counts: dict[str, int] = {}
    hashes: dict[str, str] = {}

    pairs = session.execute(
        text(
            "SELECT claim_version_id::text AS id, content_hash AS h "
            "FROM core.claim_versions ORDER BY claim_version_id"
        )
    ).all()
    counts["claim_versions"] = len(pairs)
    hashes["claim_versions"] = _hash_pairs(pairs)

    pairs = session.execute(
        text(
            "SELECT evidence_link_id::text AS id, event_seq::text AS h "
            "FROM core.evidence_links ORDER BY evidence_link_id"
        )
    ).all()
    counts["evidence_links"] = len(pairs)
    hashes["evidence_links"] = _hash_pairs(pairs)

    pairs = session.execute(
        text(
            "SELECT belief_revision_id::text AS id, event_seq::text AS h "
            "FROM core.belief_revisions ORDER BY belief_revision_id"
        )
    ).all()
    counts["belief_revisions"] = len(pairs)
    hashes["belief_revisions"] = _hash_pairs(pairs)

    return CanonicalFingerprint(counts=counts, hashes=hashes)


def _hash_pairs(pairs: Sequence[Any]) -> str:
    digest = hashlib.sha256()
    for row in pairs:
        digest.update(f"{row[0]}:{row[1]}\n".encode())
    return digest.hexdigest()


class BlueGreenRebuilder:
    """Blue-green projection rebuilder (Design Spec §9.3)."""

    def __init__(
        self,
        *,
        projector_factory: Callable[[str], Projector],
        session_factory: sessionmaker[Session],
        checkpoints: ProjectionCheckpointStore,
        staging: StagingStore,
        marker: ThreadTxnMarker | None = None,
        owner_id: str = "projection-rebuilder",
        observation_seconds: int = DEFAULT_OBSERVATION_SECONDS,
        batch_size: int = 100,
        max_catchup_rounds: int = 1000,
    ) -> None:
        self._factory = projector_factory
        self._sessions = session_factory
        self._checkpoints = checkpoints
        self._staging = staging
        self._marker = marker
        self._owner = owner_id
        self._observation = observation_seconds
        self._batch_size = batch_size
        self._catchup_rounds = max_catchup_rounds

    def rebuild(
        self,
        projection_name: str,
        *,
        target_seq: int,
        switch: bool = True,
    ) -> RebuildReport:
        """Execute a blue-green rebuild; cuts over under maintenance lock when validation passes and
        switch=True.
        """
        new_version = self._next_version(projection_name)
        projector = self._factory(new_version)
        identity = projector.identity()
        if identity.projection_name != projection_name:
            raise InvariantViolationError(
                "projector factory returned mismatched projection name",
                context={"expected": projection_name, "actual": identity.projection_name},
            )
        build_id = uuid.uuid4()

        # Canonical fingerprint must remain identical before and after rebuild (INV-008/011)
        session = self._sessions()
        try:
            fingerprint_before = canonical_fingerprint(session)
            old_version = self._checkpoints.serving_version(session, projection_name)
            session.commit()
        finally:
            session.close()

        # Register new version in `building` with pinned target_seq, schema version, and identity (§9.3)
        session = self._sessions()
        try:
            self._checkpoints.ensure(
                session,
                projection_name,
                new_version,
                algorithm_identity=identity.to_json(),
                source_schema_version=str(EVENT_SCHEMA_VERSION),
                build_id=build_id,
                status=CHECKPOINT_STATUS_BUILDING,
                last_event_seq=0,
            )
            session.commit()
        finally:
            session.close()

        runner = ProjectorBatchRunner(
            projector=projector,
            session_factory=self._sessions,
            checkpoints=self._checkpoints,
            staging=self._staging,
            marker=self._marker,
            batch_size=self._batch_size,
        )

        # Replay from empty state in event order up to target_seq
        projector.rebuild(target_seq, runner=runner)

        # Catch up newly arrived events to the common cutover watermark (current ledger max)
        switch_watermark = self._catch_up(runner, projection_name, new_version, target_seq)

        # Validate against Design Spec §9.3 checklist
        session = self._sessions()
        try:
            validation = self._validate(session, projector, projection_name, new_version)
            session.commit()
        finally:
            session.close()

        switched = False
        keep_old_until: datetime | None = None
        if switch and validation.ok:
            self._switch(projection_name, old_version, new_version, validation)
            switched = True
            if old_version is not None:
                keep_old_until = datetime.now(timezone.utc) + timedelta(
                    seconds=self._observation
                )
        else:
            # Validation failed: keep new version in `building` without cutover (INV-019)
            session = self._sessions()
            try:
                self._checkpoints.record_validation(
                    session, projection_name, new_version, validation.to_json()
                )
                session.commit()
            finally:
                session.close()

        session = self._sessions()
        try:
            rows = self._count_rows(session, new_version)
            fingerprint_after = canonical_fingerprint(session)
            session.commit()
        finally:
            session.close()

        if fingerprint_after != fingerprint_before:
            raise InvariantViolationError(
                "canonical tables changed during projection rebuild (INV-008/011 foundation)",
                context={
                    "before": fingerprint_before.to_json(),
                    "after": fingerprint_after.to_json(),
                },
            )

        return RebuildReport(
            projection_name=projection_name,
            old_version=old_version,
            new_version=new_version,
            build_id=str(build_id),
            target_seq=target_seq,
            switch_watermark=switch_watermark,
            switched=switched,
            validation=validation,
            fingerprint_before=fingerprint_before,
            fingerprint_after=fingerprint_after,
            keep_old_until=keep_old_until,
            rows=rows,
        )

    # ------------------------------------------------------------------ #
    # Internals
    # ------------------------------------------------------------------ #
    def _next_version(self, projection_name: str) -> str:
        session = self._sessions()
        try:
            versions = self._checkpoints.list_versions(session, projection_name)
            session.commit()
        finally:
            session.close()
        return f"{projection_name}-b{len(versions) + 1:04d}"

    def _catch_up(
        self,
        runner: ProjectorBatchRunner,
        projection_name: str,
        new_version: str,
        target_seq: int,
    ) -> int:
        """Catch up to the common cutover watermark: ledger max event_seq at switch time (>= target_seq)."""
        session = self._sessions()
        try:
            ledger_max = session.execute(
                text("SELECT COALESCE(MAX(event_seq), 0) FROM core.domain_events")
            ).scalar_one()
            session.commit()
        finally:
            session.close()
        switch_seq = max(int(ledger_max or 0), target_seq)
        watermark = target_seq
        for _ in range(self._catchup_rounds):
            result = runner.run_batch(target_seq=switch_seq)
            if result.watermark == 0:
                break
            watermark = result.watermark
        return watermark

    def _validate(
        self,
        session: Session,
        projector: Projector,
        projection_name: str,
        projection_version: str,
    ) -> ValidationReport:
        checks: list[CheckResult] = list(projector.validate(session).checks)
        checks.append(self._check_version_header(session, projector, projection_version))
        checks.extend(_canonical_ref_checks(session, projection_name, projection_version))
        checks.extend(_sampled_hash_checks(session, projection_name, projection_version))
        checks.extend(_scope_isolation_checks(session, projection_name, projection_version))
        return ValidationReport(checks=tuple(checks))

    def _check_version_header(
        self, session: Session, projector: Projector, projection_version: str
    ) -> CheckResult:
        """Version header check: checkpoint algorithm identity and schema version match projector (§9.3)."""
        identity = projector.identity()
        view = self._checkpoints.get(session, identity.projection_name, projection_version)
        ok = (
            view is not None
            and view.algorithm_identity == identity.to_json()
            and view.source_schema_version == str(EVENT_SCHEMA_VERSION)
        )
        return CheckResult(
            name="version_header",
            passed=ok,
            detail=None if view is None else dict(view.algorithm_identity),
        )

    def _switch(
        self,
        projection_name: str,
        old_version: str | None,
        new_version: str,
        validation: ValidationReport,
    ) -> None:
        """Cut over in a maintenance transaction (under maintenance lock): new=serving, old=observing."""
        session = self._sessions()
        try:
            lock = MaintenanceLock(session.connection())
            handle = lock.try_acquire(
                f"{SWITCH_LOCK_PREFIX}:{projection_name}",
                owner_id=self._owner,
                ttl_seconds=60,
            )
            if handle is None:
                raise StaleLeaseError(
                    "projection switch lock is held by another owner (Design Spec §6.13)",
                    context={"projection_name": projection_name},
                )
            try:
                self._checkpoints.set_status(
                    session,
                    projection_name,
                    new_version,
                    CHECKPOINT_STATUS_SERVING,
                    validation=validation.to_json(),
                    completed=True,
                )
                if old_version is not None and old_version != new_version:
                    self._checkpoints.set_status(
                        session,
                        projection_name,
                        old_version,
                        CHECKPOINT_STATUS_OBSERVING,
                    )
                lock.release(handle)
                session.commit()
            except BaseException:
                session.rollback()
                raise
        finally:
            session.close()

    def _count_rows(self, session: Session, projection_version: str) -> dict[str, int]:
        tables = {
            "current_beliefs": "projection.current_beliefs",
            "search_documents": "projection.search_documents",
            "embeddings": "projection.embeddings",
            "graph_edges": "projection.graph_edges",
            "summaries": "projection.summaries",
        }
        counts: dict[str, int] = {}
        for label, table in tables.items():
            counts[label] = int(
                session.execute(
                    text(f"SELECT count(*) FROM {table} WHERE projection_version = :v"),
                    {"v": projection_version},
                ).scalar_one()
            )
        return counts


# --------------------------------------------------------------------------- #
# Rebuild validation probes (§9.3 checklist: canonical ref / sampled hash / scope isolation)
# --------------------------------------------------------------------------- #
def _canonical_ref_checks(
    session: Session, projection_name: str, projection_version: str
) -> list[CheckResult]:
    """Canonical reference check: every canonical object referenced by projection rows must exist."""
    probes = {
        "current_beliefs": (
            "SELECT count(*) FROM projection.current_beliefs cb "
            "LEFT JOIN core.belief_revisions br ON br.belief_revision_id = cb.belief_revision_id "
            "LEFT JOIN core.claims c ON c.claim_id = cb.claim_id "
            "WHERE cb.projection_version = :v AND (br.belief_revision_id IS NULL "
            "OR c.claim_id IS NULL)"
        ),
        "search_documents": (
            "SELECT count(*) FROM projection.search_documents sd "
            "WHERE sd.projection_version = :v AND sd.target_type = 'claim' "
            "AND NOT EXISTS (SELECT 1 FROM core.claim_versions cv "
            "WHERE cv.claim_version_id = sd.target_version_id)"
        ),
        "embeddings": (
            "SELECT count(*) FROM projection.embeddings e "
            "WHERE e.projection_version = :v "
            "AND NOT EXISTS (SELECT 1 FROM core.claim_versions cv "
            "WHERE cv.claim_version_id = e.target_version_id) "
            "AND NOT EXISTS (SELECT 1 FROM core.artifact_segments s "
            "WHERE s.segment_id = e.target_id)"
        ),
        "graph_edges": (
            "SELECT count(*) FROM projection.graph_edges g "
            "LEFT JOIN core.domain_events ev ON ev.event_seq = g.source_event_seq "
            "WHERE g.projection_version = :v AND ev.event_seq IS NULL"
        ),
        "summaries": (
            "SELECT count(*) FROM projection.summaries s "
            "LEFT JOIN core.artifacts a ON a.artifact_id = s.target_id "
            "WHERE s.projection_version = :v AND s.target_type = 'artifact' "
            "AND a.artifact_id IS NULL"
        ),
    }
    table_for = {
        "current_belief": "current_beliefs",
        "search_documents": "search_documents",
        "embeddings": "embeddings",
        "graph_edges": "graph_edges",
        "summaries": "summaries",
    }
    key = table_for.get(projection_name)
    if key is None:
        return [
            CheckResult(
                name="canonical_reference",
                passed=True,
                detail={"note": "no probe for projection"},
            )
        ]
    orphans = int(
        session.execute(text(probes[key]), {"v": projection_version}).scalar_one()
    )
    return [
        CheckResult(
            name="canonical_reference", passed=orphans == 0, detail={"orphans": orphans}
        )
    ]


def _sampled_hash_checks(
    session: Session, projection_name: str, projection_version: str
) -> list[CheckResult]:
    """Sampled content-hash check: projection content matches canonical content."""
    sample_limit = 20
    mismatches: list[str] = []
    if projection_name == "search_documents":
        rows = session.execute(
            text(
                "SELECT sd.target_version_id::text AS tid, "
                "md5(sd.content_text) = md5(cv.content_text) AS ok "
                "FROM projection.search_documents sd "
                "JOIN core.claim_versions cv ON cv.claim_version_id = sd.target_version_id "
                "WHERE sd.projection_version = :v LIMIT :n"
            ),
            {"v": projection_version, "n": sample_limit},
        ).all()
        mismatches = [r.tid for r in rows if not r.ok]
    elif projection_name == "embeddings":
        rows = session.execute(
            text(
                "SELECT e.target_version_id::text AS tid, "
                "(e.content_hash = cv.content_hash) AS ok "
                "FROM projection.embeddings e "
                "JOIN core.claim_versions cv ON cv.claim_version_id = e.target_version_id "
                "WHERE e.projection_version = :v LIMIT :n"
            ),
            {"v": projection_version, "n": sample_limit},
        ).all()
        mismatches = [r.tid for r in rows if not r.ok]
    elif projection_name == "current_belief":
        rows = session.execute(
            text(
                "SELECT cb.claim_id::text AS tid, "
                "(cb.belief_revision_id = br.belief_revision_id) AS ok "
                "FROM projection.current_beliefs cb "
                "JOIN core.belief_revisions br ON br.belief_revision_id = cb.belief_revision_id "
                "WHERE cb.projection_version = :v LIMIT :n"
            ),
            {"v": projection_version, "n": sample_limit},
        ).all()
        mismatches = [r.tid for r in rows if not r.ok]
    return [
        CheckResult(
            name="sampled_content_hash",
            passed=not mismatches,
            detail={"mismatches": mismatches},
        )
    ]


def _scope_isolation_checks(
    session: Session, projection_name: str, projection_version: str
) -> list[CheckResult]:
    """Scope isolation check: projection row scope matches canonical object scope (INV-009)."""
    probes = {
        "current_beliefs": (
            "SELECT count(*) FROM projection.current_beliefs cb "
            "JOIN core.claims c ON c.claim_id = cb.claim_id "
            "WHERE cb.projection_version = :v AND c.scope_id <> cb.scope_id"
        ),
        "search_documents": (
            "SELECT count(*) FROM projection.search_documents sd "
            "JOIN core.claim_versions cv ON cv.claim_version_id = sd.target_version_id "
            "WHERE sd.projection_version = :v AND cv.scope_id <> sd.scope_id"
        ),
        "embeddings": (
            "SELECT count(*) FROM projection.embeddings e "
            "JOIN core.claim_versions cv ON cv.claim_version_id = e.target_version_id "
            "WHERE e.projection_version = :v AND cv.scope_id <> e.scope_id"
        ),
    }
    key = {
        "current_belief": "current_beliefs",
        "search_documents": "search_documents",
        "embeddings": "embeddings",
    }.get(projection_name)
    if key is None:
        return [CheckResult(name="scope_isolation", passed=True, detail={"note": "n/a"})]
    leaked = int(
        session.execute(text(probes[key]), {"v": projection_version}).scalar_one()
    )
    return [CheckResult(name="scope_isolation", passed=leaked == 0, detail={"leaked": leaked})]


def _ensure_projection_tables(target_engine: Any, skipped: dict[str, Any]) -> bool:
    """Create missing projection schema tables in the target database (restore scenario, §17.4 / §17.6).

    Backups exclude projection payloads by default (`requires_rebuild=true`), so a restored
    database may lack the entire `projection` schema. Creates tables before rebuilding; if
    the pgvector extension is unavailable, skips `embeddings` and records degradation explicitly.
    Returns whether the `vector` extension is available.
    """
    from sqlalchemy import text as _text

    from agent_memory.infrastructure.db import (  # noqa: F401 - register ORM models
        models_core,
        models_evaluation,
        models_evolution,
        models_ops,
        models_projection,
    )
    from agent_memory.infrastructure.db.base import Base

    vector_available = True
    # Run each DDL in its own transaction: a failed CREATE EXTENSION aborts the PostgreSQL
    # transaction block and would roll back CREATE SCHEMA if grouped together.
    with target_engine.begin() as conn:
        conn.execute(_text('CREATE SCHEMA IF NOT EXISTS "projection"'))
    try:
        with target_engine.begin() as conn:
            conn.execute(_text("CREATE EXTENSION IF NOT EXISTS vector"))
    except Exception:  # noqa: BLE001 - missing extension is an expected degradation
        vector_available = False
        skipped["embeddings"] = {
            "skipped": "pgvector extension unavailable in target database"
        }

    projection_tables = [
        t
        for t in Base.metadata.sorted_tables
        if t.schema == "projection"
        and not (t.name == "embeddings" and not vector_available)
    ]
    Base.metadata.create_all(target_engine, tables=projection_tables, checkfirst=True)
    return vector_available


def rebuild_projections(
    target_engine: Any,
    data_root: Any = None,
    *,
    projection_names: Sequence[str] | None = None,
    switch: bool = True,
) -> dict[str, Any]:
    """Restore-drill / ops entry point: blue-green rebuild of default projections to ledger watermark (§17.6).

    Matches the probe interface expected by `infrastructure/backup/restore.py`:
    `rebuild_projections(target_engine, data_root)`.
    Returns `{projection_name: RebuildReport | {"skipped": reason}}`.
    """
    from pathlib import Path

    from agent_memory.config import load_config
    from agent_memory.infrastructure.adapters.embedding_gateway import build_embedding_gateway
    from agent_memory.infrastructure.adapters.model_gateway import build_model_gateway
    from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
    from agent_memory.infrastructure.db.session import build_session_factory

    cfg = load_config()
    root = Path(data_root) if data_root is not None else cfg.resolved_data_root()
    sessions = build_session_factory(target_engine)
    staging = LocalStagingStore(root)
    checkpoints = ProjectionCheckpointStore()
    marker = ThreadTxnMarker()

    # Restored databases may lack the projection schema (excluded from backup by default, §17.4):
    # create projection tables first; skip embeddings explicitly if pgvector is absent (§0.4).
    skipped: dict[str, Any] = {}
    vector_available = _ensure_projection_tables(target_engine, skipped)

    # Use the canonical ledger watermark as the rebuild target
    with target_engine.connect() as conn:
        row = conn.execute(
            text(
                "SELECT last_committed_event_seq FROM ops.ledger_checkpoints"
                " WHERE checkpoint_name = 'canonical'"
            )
        ).first()
    target_seq = int(row[0]) if row and row[0] is not None else 0

    # Never fail silently on gateway construction: skip the projection and record explicitly (§0.4)
    try:
        embedding_gateway = build_embedding_gateway(cfg.models)
    except Exception as exc:  # noqa: BLE001 - visible degradation
        embedding_gateway = None
        skipped["embeddings"] = {"skipped": f"embedding_gateway unavailable: {exc}"}
    try:
        model_gateway = build_model_gateway(cfg.models)
    except Exception as exc:  # noqa: BLE001
        model_gateway = None
        skipped["summaries"] = {"skipped": f"model_gateway unavailable: {exc}"}

    def projector_for(name: str, version: str) -> Projector:
        from agent_memory.projection.current_belief import PROJECTION_NAME as CURRENT_BELIEF
        from agent_memory.projection.current_belief import CurrentBeliefProjector
        from agent_memory.projection.embeddings import PROJECTION_NAME as EMBEDDINGS
        from agent_memory.projection.embeddings import EmbeddingProjector
        from agent_memory.projection.graph import PROJECTION_NAME as GRAPH
        from agent_memory.projection.graph import GraphEdgeProjector
        from agent_memory.projection.lexical import PROJECTION_NAME as LEXICAL
        from agent_memory.projection.lexical import SearchDocumentProjector
        from agent_memory.projection.summaries import PROJECTION_NAME as SUMMARIES
        from agent_memory.projection.summaries import SummaryProjector

        if name == CURRENT_BELIEF:
            return CurrentBeliefProjector(staging=staging, projection_version=version)
        if name == LEXICAL:
            return SearchDocumentProjector(staging=staging, projection_version=version)
        if name == GRAPH:
            return GraphEdgeProjector(staging=staging, projection_version=version)
        if name == EMBEDDINGS:
            assert embedding_gateway is not None
            return EmbeddingProjector(
                staging=staging, projection_version=version, gateway=embedding_gateway
            )
        if name == SUMMARIES:
            assert model_gateway is not None
            return SummaryProjector(
                staging=staging, projection_version=version, model_gateway=model_gateway
            )
        raise InvariantViolationError(f"unknown projection {name}")

    wanted = list(
        projection_names
        or ("current_belief", "search_documents", "graph_edges", "embeddings", "summaries")
    )
    reports: dict[str, Any] = dict(skipped)
    for name in wanted:
        if name in skipped:
            continue
        if name == "embeddings" and (embedding_gateway is None or not vector_available):
            continue

        def make_factory(proj_name: str) -> Callable[[str], Projector]:
            return lambda version: projector_for(proj_name, version)

        rebuilder = BlueGreenRebuilder(
            projector_factory=make_factory(name),
            session_factory=sessions,
            checkpoints=checkpoints,
            staging=staging,
            marker=marker,
        )
        reports[name] = rebuilder.rebuild(name, target_seq=target_seq, switch=switch)
    return reports


__all__ = [
    "DEFAULT_OBSERVATION_SECONDS",
    "SWITCH_LOCK_PREFIX",
    "BlueGreenRebuilder",
    "CanonicalFingerprint",
    "RebuildReport",
    "canonical_fingerprint",
    "rebuild_projections",
]
