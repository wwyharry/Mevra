"""Projection worker job handlers (Design Spec §12.1, §6.15-14 / INV-019 foundation).

`register_handlers(registry)` registers three job types:

- `projection_catch_up` (PROJECTION_CATCH_UP): consumes new events via the three-phase
  batch loop; `payload.projection_name` is optional and defaults to catching up all
  wired projections (§12.6 periodic scan, §13.8-9);
- `embedding_prepare` (EMBEDDING_PREPARE): prepares embeddings (deduplicated by content
  hash + algorithm identity, §12.1 idempotency target), i.e., catch-up consumption for
  the embeddings projection;
- `index_maintenance` (INDEX_MAINTENANCE): runs CREATE INDEX and verifies via
  `pg_indexes`; never cuts over on failure (§6.15-14 / INV-019 foundation): when the
  index is absent, validation fails and the projection version stays in `building`.

Handler semantics (registry contract): claiming within a transaction is handled by the
runner; handlers execute outside a transaction and must never hold an open DB transaction
across model calls (INV-016). Services are injected via `ctx.services["projection_services"]`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.domain.enums import ErrorCategory, JobType
from agent_memory.domain.ports import StagingStore
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.projection.base import Projector, ProjectorBatchRunner
from agent_memory.projection.checkpoint import ProjectionCheckpointStore
from agent_memory.workers.registry import HandlerRegistry, JobContext, JobError

#: Key for projection services in JobContext.services
SERVICES_KEY = "projection_services"

#: Max batches consumed per job invocation (guards against infinite poison-job loops, §12.4)
DEFAULT_MAX_BATCHES = 200


@dataclass(slots=True)
class ProjectionServices:
    """Bundle of services required by projection handlers (assembled and injected by bootstrap)."""

    session_factory: sessionmaker[Session]
    checkpoints: ProjectionCheckpointStore
    staging: StagingStore
    projectors: dict[str, Projector]
    marker: ThreadTxnMarker | None = None
    batch_size: int = 100
    max_batches: int = DEFAULT_MAX_BATCHES
    #: Optional index DDL executor (injectable test double); defaults to executing via session_factory
    index_executor: Any = None
    extra: dict[str, Any] = field(default_factory=dict)


def _services(ctx: JobContext) -> ProjectionServices:
    services = ctx.services.get(SERVICES_KEY)
    if not isinstance(services, ProjectionServices):
        raise JobError(
            "projection services not wired (ProjectionServices not injected by bootstrap)",
            category=ErrorCategory.PERMANENT,
        )
    return services


def _runner_for(services: ProjectionServices, projection_name: str) -> ProjectorBatchRunner:
    projector = services.projectors.get(projection_name)
    if projector is None:
        raise JobError(
            f"unknown projection {projection_name!r}",
            category=ErrorCategory.PERMANENT,
            detail={"known": sorted(services.projectors)},
        )
    return ProjectorBatchRunner(
        projector=projector,
        session_factory=services.session_factory,
        checkpoints=services.checkpoints,
        staging=services.staging,
        marker=services.marker,
        batch_size=services.batch_size,
    )


def _catch_up(
    services: ProjectionServices,
    projection_name: str,
    payload: dict[str, Any],
    *,
    fence: Any = None,
) -> dict[str, Any]:
    """Catch-up consumption loop (idempotent over event and projection version, Design Spec §12.1)."""
    runner = _runner_for(services, projection_name)
    target_seq = payload.get("target_seq")
    max_batches = int(payload.get("max_batches", services.max_batches))
    batches = 0
    events_seen = 0
    rows_written = 0
    rows_deleted = 0
    watermark = 0
    for _ in range(max(1, max_batches)):
        result = runner.run_batch(
            target_seq=None if target_seq is None else int(target_seq),
            fence=fence,
        )
        batches += 1
        events_seen += result.events_seen
        rows_written += result.rows_written
        rows_deleted += result.rows_deleted
        if result.watermark == 0:
            break
        watermark = result.watermark
    return {
        "projection_name": projection_name,
        "watermark": watermark,
        "batches": batches,
        "events_seen": events_seen,
        "rows_written": rows_written,
        "rows_deleted": rows_deleted,
    }


def _target_projection_names(services: ProjectionServices, payload: dict[str, Any]) -> list[str]:
    """Resolve target projections for this catch-up run (Design Spec §12.1, §12.6, §13.8-9).

    Supports three payload shapes:
    - `projection_name`: single projection (legacy path; preserves original return shape);
    - `projection_names`: explicit list (periodic scans can enqueue lagging projections in bulk);
    - neither provided: all wired projections (when evolution/commit.py or scheduler scanners
      only supply an event watermark, all read models must advance so projection watermarks
      do not stall behind canonical events).
    """
    projection_name = payload.get("projection_name")
    if isinstance(projection_name, str) and projection_name:
        return [projection_name]
    projection_names = payload.get("projection_names")
    if isinstance(projection_names, (list, tuple)):
        names = [name for name in projection_names if isinstance(name, str) and name]
        if names:
            return names
    names = sorted(services.projectors)
    if not names:
        raise JobError(
            "no projection wired for catch-up (no projector injected by bootstrap)",
            category=ErrorCategory.PERMANENT,
        )
    return names


def projection_catch_up_handler(ctx: JobContext) -> dict[str, Any]:
    """PROJECTION_CATCH_UP: consume new events (Design Spec §12.1, §12.6).

    `payload.projection_name` is optional: when omitted, iterates over all wired projections
    (or those listed in `payload.projection_names`) and aggregates watermarks. Periodic
    scanners only need to pass a watermark window to trigger full catch-up (§13.8-9: async
    worker projection updates).
    """
    services = _services(ctx)
    names = _target_projection_names(services, ctx.payload)

    def fence() -> bool:
        return ctx.heartbeat(extend_seconds=30)

    results = [_catch_up(services, name, ctx.payload, fence=fence) for name in names]
    if len(results) == 1 and isinstance(ctx.payload.get("projection_name"), str):
        # Single-projection legacy path: preserve existing return shape (result["projection_name"], etc.)
        return results[0]
    return {
        "projections": results,
        "watermark": max((r["watermark"] for r in results), default=0),
        "batches": sum(r["batches"] for r in results),
        "events_seen": sum(r["events_seen"] for r in results),
        "rows_written": sum(r["rows_written"] for r in results),
        "rows_deleted": sum(r["rows_deleted"] for r in results),
    }


def embedding_prepare_handler(ctx: JobContext) -> dict[str, Any]:
    """EMBEDDING_PREPARE: prepare embeddings (content hash + algorithm identity dedup, §12.1).

    Implemented as catch-up consumption for the embeddings projection: the prepare phase
    calls EmbeddingGateway outside any DB transaction, with reusable staging (§9.1).
    """
    services = _services(ctx)
    projection_name = str(ctx.payload.get("projection_name", "embeddings"))

    def fence() -> bool:
        return ctx.heartbeat(extend_seconds=30)

    return _catch_up(services, projection_name, ctx.payload, fence=fence)


def index_maintenance_handler(ctx: JobContext) -> dict[str, Any]:
    """INDEX_MAINTENANCE: build index and verify via pg_indexes (Design Spec §6.15-14 / INV-019).

    Payload:
    - index_name: expected index name;
    - ddl: CREATE INDEX statement (optional; omit to verify only);
    - projection_name / projection_version: write verification result back to the
      corresponding checkpoint's validation_json;
    - schema_name: defaults to `projection`.

    No cutover on failure: verification failure raises a retryable JobError, and rebuild
    validation blocks cutover based on validation_json and pg_indexes state.
    """
    services = _services(ctx)
    index_name = ctx.payload.get("index_name")
    if not isinstance(index_name, str) or not index_name:
        raise JobError("payload.index_name is required", category=ErrorCategory.PERMANENT)
    schema_name = str(ctx.payload.get("schema_name", "projection"))
    ddl = ctx.payload.get("ddl")

    if isinstance(ddl, str) and ddl.strip():
        _execute_index_ddl(services, ddl)

    exists = _index_exists(services, schema_name, index_name)
    projection_name = ctx.payload.get("projection_name")
    projection_version = ctx.payload.get("projection_version")
    validation_key = f"index:{index_name}"
    if isinstance(projection_name, str) and isinstance(projection_version, str):
        session = services.session_factory()
        try:
            view = services.checkpoints.get(session, projection_name, projection_version)
            validation = dict(view.validation) if view is not None else {}
            validation[validation_key] = bool(exists)
            if view is not None:
                services.checkpoints.record_validation(
                    session, projection_name, projection_version, validation
                )
            session.commit()
        finally:
            session.close()

    if not exists:
        # Guard against silent index failure (INV-019): fail loudly instead of logging a warning
        raise JobError(
            "index not found in pg_indexes after maintenance (Design Spec §6.15-14)",
            category=ErrorCategory.TRANSIENT,
            detail={"index_name": index_name, "schema_name": schema_name},
        )
    return {"index_name": index_name, "schema_name": schema_name, "exists": True}


def _execute_index_ddl(services: ProjectionServices, ddl: str) -> None:
    """Execute index DDL on a dedicated maintenance connection (CREATE INDEX CONCURRENTLY needs
    autocommit).
    """
    if services.index_executor is not None:
        services.index_executor(ddl)
        return
    statement = ddl.strip().rstrip(";").lower()
    probe = services.session_factory()
    try:
        engine = probe.get_bind()
    finally:
        probe.close()
    if engine is None:
        raise JobError(
            "session_factory is not bound to an engine; cannot execute index DDL",
            category=ErrorCategory.PERMANENT,
        )
    if "concurrently" in statement:
        # CREATE INDEX CONCURRENTLY cannot run inside a transaction block (§3.5 / §12.1)
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            conn.execute(text(ddl))
    else:
        with engine.begin() as conn:
            conn.execute(text(ddl))


def _index_exists(services: ProjectionServices, schema_name: str, index_name: str) -> bool:
    session = services.session_factory()
    try:
        row = session.execute(
            text(
                "SELECT count(*) FROM pg_indexes "
                "WHERE schemaname = :schema AND indexname = :idx"
            ),
            {"schema": schema_name, "idx": index_name},
        ).scalar_one()
        return int(row) > 0
    finally:
        session.close()


def register_handlers(registry: HandlerRegistry) -> None:
    """Register all projection subsystem worker handlers (called by workers.bootstrap)."""
    registry.register(
        JobType.PROJECTION_CATCH_UP,
        projection_catch_up_handler,
        lease_seconds=60,
    )
    registry.register(
        JobType.EMBEDDING_PREPARE,
        embedding_prepare_handler,
        lease_seconds=120,
    )
    registry.register(
        JobType.INDEX_MAINTENANCE,
        index_maintenance_handler,
        lease_seconds=300,
    )


__all__ = [
    "DEFAULT_MAX_BATCHES",
    "SERVICES_KEY",
    "ProjectionServices",
    "embedding_prepare_handler",
    "index_maintenance_handler",
    "projection_catch_up_handler",
    "register_handlers",
]