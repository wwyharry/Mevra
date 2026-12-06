"""Evolution worker job handlers (Design Spec §12.1 idempotency keys; workers/registry contract).

Registered jobs:
- `counterevidence_search`: idempotent by candidate_hash + strategy_version;
- `impact_analysis`: idempotent by candidate_hash + baseline_seq;
- `shadow_build` / `shadow_destroy`: idempotent by shadow_id;
- `evolution_evaluate`: idempotent by candidate_hash + dataset_version.

Handler semantics (registry contract): job claiming runs inside a runner transaction,
while handlers run outside with short transactions (read inputs -> compute -> write
result), never holding open DB transactions across model calls (INV-016). Services are
injected via `ctx.services["evolution_services"]`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.domain.enums import ErrorCategory, JobType, RunType, ShadowMode
from agent_memory.domain.ports import JobSpec
from agent_memory.evolution.counterevidence import search_counterevidence
from agent_memory.evolution.impact import analyze_impact
from agent_memory.workers.registry import HandlerRegistry, JobContext, JobError

#: Key in `JobContext.services` for evolution services
SERVICES_KEY = "evolution_services"


@dataclass(slots=True)
class EvolutionServices:
    """Service dependencies for evolution handlers (assembled and injected by bootstrap)."""

    session_factory: sessionmaker[Session]
    #: Full application environment (used when evaluate runs through the canonical command skeleton)
    env: Any = None
    #: Shadow manager (used by shadow_build/destroy)
    shadow_manager: Any = None
    extra: dict[str, Any] = field(default_factory=dict)


def _services(ctx: JobContext) -> EvolutionServices:
    services = ctx.services.get(SERVICES_KEY)
    if not isinstance(services, EvolutionServices):
        raise JobError(
            "evolution services not wired (EvolutionServices missing from bootstrap)",
            category=ErrorCategory.PERMANENT,
        )
    return services


# --------------------------------------------------------------------------- #
# Idempotency keys (Design Spec §12.1)
# --------------------------------------------------------------------------- #
def counterevidence_dedupe_key(candidate_hash: str, strategy_version: str) -> str:
    return f"counterevidence:{candidate_hash}:{strategy_version}"


def impact_dedupe_key(candidate_hash: str, baseline_seq: int) -> str:
    return f"impact:{candidate_hash}:{baseline_seq}"


def shadow_dedupe_key(shadow_id: str) -> str:
    return f"shadow:{shadow_id}"


def evaluate_dedupe_key(candidate_hash: str, dataset_version: str) -> str:
    return f"evolution_evaluate:{candidate_hash}:{dataset_version}"


# --------------------------------------------------------------------------- #
# Handlers
# --------------------------------------------------------------------------- #
def counterevidence_search_handler(ctx: JobContext) -> dict[str, Any]:
    """Run counterevidence search (§13.4); idempotent by candidate_hash + strategy_version (§12.1)."""
    services = _services(ctx)
    payload = ctx.payload
    proposal_id = str(payload.get("proposal_id", ""))
    if not proposal_id:
        raise JobError("payload missing proposal_id", category=ErrorCategory.PERMANENT)

    session = services.session_factory()
    try:
        from agent_memory.evolution.proposals import load_proposal

        load_proposal(session, proposal_id)  # Existence check (short read transaction)
    finally:
        session.close()

    def body(session: Session, env: Any) -> dict[str, str]:
        report = search_counterevidence(
            session,
            proposal_id=proposal_id,
            env=env,
            budget=payload.get("budget"),
        )
        existing = _find_run(session, proposal_id, RunType.COUNTEREVIDENCE, report.input_hash)
        if existing is not None:
            return {"run_id": str(existing.run_id), "idempotent_replay": "true"}
        run_id = _write_run(
            session,
            env,
            proposal_id=proposal_id,
            run_type=RunType.COUNTEREVIDENCE,
            status="truncated" if report.budget_exhausted else "succeeded",
            input_hash=report.input_hash,
            budget={"budget": report.budget, "report": report.to_json()},
            failure_code="budget_exhausted" if report.budget_exhausted else None,
        )
        return {"run_id": run_id, "found_any": str(report.found_any).lower()}

    return _with_short_transaction(services, body)


def impact_analysis_handler(ctx: JobContext) -> dict[str, Any]:
    """Run impact analysis (§13.5); idempotent by candidate_hash + baseline_seq (§12.1)."""
    services = _services(ctx)
    payload = ctx.payload
    proposal_id = str(payload.get("proposal_id", ""))
    if not proposal_id:
        raise JobError("payload missing proposal_id", category=ErrorCategory.PERMANENT)

    def body(session: Session, env: Any) -> dict[str, str]:
        from agent_memory.evolution.proposals import load_operations, load_proposal

        proposal = load_proposal(session, proposal_id)
        operations = load_operations(session, proposal_id)
        result = analyze_impact(
            session,
            proposal_id=proposal_id,
            scope_id=str(proposal.scope_id),
            baseline_seq=proposal.baseline_seq,
            operations=operations,
            budget=payload.get("budget"),
        )
        existing = _find_run(session, proposal_id, RunType.IMPACT, result.input_hash)
        if existing is not None:
            return {"run_id": str(existing.run_id), "idempotent_replay": "true"}
        impact_id, run_id = _persist_impact_row(session, env, result, proposal_id=proposal_id)
        return {"impact_id": impact_id, "run_id": run_id, "truncated": str(result.truncated)}

    return _with_short_transaction(services, body)


def shadow_build_handler(ctx: JobContext) -> dict[str, Any]:
    """Build shadow environment (§14.1); idempotent by shadow_id (§12.1)."""
    services = _services(ctx)
    if services.shadow_manager is None:
        raise JobError("shadow manager not wired", category=ErrorCategory.PERMANENT)
    payload = ctx.payload
    shadow_id = str(payload.get("shadow_id", ""))
    if not shadow_id:
        raise JobError("payload missing shadow_id", category=ErrorCategory.PERMANENT)

    def body(session: Session, env: Any) -> dict[str, str]:
        from agent_memory.infrastructure.db.models_evolution import ShadowSnapshot

        existing = session.get(
            ShadowSnapshot, __import__("uuid").UUID(shadow_id)
        )
        if existing is not None:
            return {"shadow_id": shadow_id, "idempotent_replay": "true"}
        handle = services.shadow_manager.create_empty_shadow(
            preferred_mode=(
                ShadowMode.safe_parse(payload["shadow_mode"])
                if payload.get("shadow_mode")
                else None
            )
        )
        from agent_memory.evolution.shadow.replay import export_and_replay

        with services.session_factory() as source_session:
            manifest, report = export_and_replay(
                handle,
                source_session,
                knowledge_seq=int(payload.get("knowledge_seq", 0)),
                world_as_of=payload.get("world_as_of"),
                candidate_hash=str(payload.get("candidate_hash", "")),
            )
        from agent_memory.evolution.shadow.manager import (
            mark_shadow_destroyed,
            record_shadow_snapshot,
        )

        # Idempotency by shadow_id: record manifest under the job-provided shadow_id
        object.__setattr__(manifest, "shadow_id", shadow_id)
        record_shadow_snapshot(
            session,
            env=env,
            proposal_id=str(payload.get("proposal_id", "")),
            manifest=manifest,
        )
        _ = mark_shadow_destroyed
        return {
            "shadow_id": shadow_id,
            "mode": handle.mode.value,
            "validation_passed": str(report.validation_passed),
        }

    return _with_short_transaction(services, body)


def shadow_destroy_handler(ctx: JobContext) -> dict[str, Any]:
    """Destroy shadow (§14.5: keep plaintext-free manifest & evals); idempotent by shadow_id.

    Periodic scanner payload (`payload["scanner"] == "shadow_staging_expiry"` with no
    `shadow_id`): enumerates expired non-destroyed shadows and enqueues one
    `SHADOW_DESTROY` job per `shadow_id` (§12.6) rather than treating the scanner name as a
    business primary key.
    """
    services = _services(ctx)
    scanner = ctx.payload.get("scanner")
    shadow_id = str(ctx.payload.get("shadow_id", ""))
    if not shadow_id and scanner == "shadow_staging_expiry":
        return _scan_expired_shadows(ctx, services)
    if not shadow_id:
        raise JobError("payload missing shadow_id", category=ErrorCategory.PERMANENT)
    if services.shadow_manager is None:
        raise JobError("shadow manager not wired", category=ErrorCategory.PERMANENT)

    def body(session: Session, env: Any) -> dict[str, str]:
        from agent_memory.evolution.shadow.manager import mark_shadow_destroyed
        from agent_memory.infrastructure.db.models_evolution import ShadowSnapshot

        row = session.get(ShadowSnapshot, __import__("uuid").UUID(shadow_id))
        if row is None:
            raise JobError("shadow snapshot not found", category=ErrorCategory.PERMANENT)
        if row.destroyed_at is not None:
            return {"shadow_id": shadow_id, "idempotent_replay": "true"}
        mark_shadow_destroyed(session, shadow_id)
        return {"shadow_id": shadow_id, "destroyed": "true"}

    return _with_short_transaction(services, body)


def _scan_expired_shadows(ctx: JobContext, services: EvolutionServices) -> dict[str, Any]:
    """Scan expired shadows (§12.6) and enqueue one `SHADOW_DESTROY` per `shadow_id`.

    Selects non-destroyed shadows (`destroyed_at IS NULL` and `build_status != 'destroyed'`)
    with `expires_at <= now`, deduplicated by `shadow_id` (§12.1).
    """
    from agent_memory.infrastructure.db.models_evolution import ShadowSnapshot

    now = _now(ctx, services)
    with services.session_factory() as session:
        rows = session.execute(
            select(ShadowSnapshot).where(
                ShadowSnapshot.destroyed_at.is_(None),
                ShadowSnapshot.build_status != "destroyed",
                ShadowSnapshot.expires_at <= now,
            )
        ).scalars()
        shadow_ids = [str(row.shadow_id) for row in rows]
    enqueued: dict[str, str] = {}
    for shadow_id in shadow_ids:
        enqueued[shadow_id] = ctx.queue.enqueue(
            JobSpec(
                job_type=JobType.SHADOW_DESTROY,
                job_version=1,
                payload={"shadow_id": shadow_id, "scanner": "shadow_staging_expiry"},
                scope_id=None,
                priority=200,
                dedupe_key=shadow_dedupe_key(shadow_id),
                max_attempts=5,
            )
        )
    return {
        "scanner": "shadow_staging_expiry",
        "expired": len(shadow_ids),
        "enqueued": enqueued,
    }


def _now(ctx: JobContext, services: EvolutionServices) -> datetime:
    clock = ctx.services.get("clock")
    if clock is not None:
        return clock.now()
    env = services.env
    env_clock = getattr(env, "clock", None) if env is not None else None
    if env_clock is not None:
        return env_clock.now()
    return datetime.now(UTC)


def evolution_evaluate_handler(ctx: JobContext) -> dict[str, Any]:
    """Run shadow evaluation (§14.3); idempotent by candidate_hash + dataset_version (§12.1)."""
    services = _services(ctx)
    if services.env is None:
        raise JobError("app env not wired", category=ErrorCategory.PERMANENT)
    payload = ctx.payload
    proposal_id = str(payload.get("proposal_id", ""))
    if not proposal_id:
        raise JobError("payload missing proposal_id", category=ErrorCategory.PERMANENT)

    from agent_memory.application.dto import CommandRequest
    from agent_memory.evolution.evaluation import MetricSpec, evaluate_proposal

    metrics = [MetricSpec(**dict(item)) for item in payload.get("metrics") or []]
    dataset_version = str(payload.get("dataset_version", ""))
    existing_hash = f"{proposal_id}:{dataset_version}"
    session = services.session_factory()
    try:
        found = _find_run_by_budget(session, proposal_id, RunType.EVALUATE, existing_hash)
        if found is not None:
            return {"run_id": str(found.run_id), "idempotent_replay": "true"}
    finally:
        session.close()

    request = CommandRequest(
        scope_id=str(payload["scope_id"]),
        actor_id=str(payload["actor_id"]),
        idempotency_key=str(payload.get("idempotency_key") or f"evolve-eval:{existing_hash}"),
        correlation_id=ctx.correlation_id,
    )
    outcome = evaluate_proposal(
        services.env,
        request,
        proposal_id=proposal_id,
        metrics=metrics,
        shadow_mode=ShadowMode.safe_parse(payload.get("shadow_mode", "s2_database")),
        shadow_id=payload.get("shadow_id"),
        dataset_run_id=payload.get("dataset_run_id"),
    )
    return dict(outcome.resource_ids)


# --------------------------------------------------------------------------- #
# Internal: short-transaction helper (compute outside tx, write in short tx)
# --------------------------------------------------------------------------- #
def _with_short_transaction(services: EvolutionServices, body: Any) -> dict[str, Any]:
    session = services.session_factory()
    try:
        env = services.extra.get("env") or services.env
        result = body(session, env)
        session.commit()
        return result
    except JobError:
        session.rollback()
        raise
    except Exception as exc:  # noqa: BLE001
        session.rollback()
        raise JobError(f"evolution handler failed: {exc}", category=ErrorCategory.CONFLICT) from exc
    finally:
        session.close()


def _find_run(session: Session, proposal_id: str, run_type: RunType, input_hash: str) -> Any:
    from sqlalchemy import select

    from agent_memory.infrastructure.db.models_evolution import EvolutionRun

    stmt = select(EvolutionRun).where(
        EvolutionRun.proposal_id == __import__("uuid").UUID(proposal_id),
        EvolutionRun.run_type == run_type.value,
        EvolutionRun.input_hash == input_hash,
    )
    return session.execute(stmt).scalars().first()


def _find_run_by_budget(
    session: Session, proposal_id: str, run_type: RunType, marker: str
) -> Any:
    from sqlalchemy import select

    from agent_memory.infrastructure.db.models_evolution import EvolutionRun

    stmt = select(EvolutionRun).where(
        EvolutionRun.proposal_id == __import__("uuid").UUID(proposal_id),
        EvolutionRun.run_type == run_type.value,
        EvolutionRun.budget_json.cast(__import__("sqlalchemy").Text).like(f"%{marker}%"),
    )
    return session.execute(stmt).scalars().first()


def _write_run(
    session: Session,
    env: Any,
    *,
    proposal_id: str,
    run_type: RunType,
    status: str,
    input_hash: str,
    budget: dict[str, Any],
    failure_code: str | None = None,
) -> str:
    import uuid

    from agent_memory.infrastructure.db.models_evolution import EvolutionRun

    run_id = str(uuid.uuid4())
    now = datetime.now(UTC)
    session.add(
        EvolutionRun(
            run_id=uuid.UUID(run_id),
            proposal_id=uuid.UUID(proposal_id),
            run_type=run_type.value,
            status=status,
            input_hash=input_hash,
            budget_json=dict(budget),
            started_at=now,
            completed_at=now,
            failure_code=failure_code,
            failure_detail_json=None,
            correlation_id=None,
        )
    )
    return run_id


def _persist_impact_row(session: Session, env: Any, result: Any, *, proposal_id: str) -> Any:
    import uuid

    from agent_memory.infrastructure.db.models_evolution import ImpactAnalysis

    impact_id = str(uuid.uuid4())
    session.add(
        ImpactAnalysis(
            impact_id=uuid.UUID(impact_id),
            proposal_id=uuid.UUID(proposal_id),
            baseline_seq=result.baseline_seq,
            direct_targets_json=result.direct_targets,
            dependent_objects_json={
                "items": result.dependent_objects,
                "evidence_impact": result.evidence_impact,
                "read_impact": result.read_impact,
                "needs_review_boundaries": result.needs_review_boundaries,
            },
            affected_scopes_json=result.affected_scopes,
            omitted_objects_json=result.omitted_objects,
            truncated=result.truncated,
            node_count=result.node_count,
            max_depth=result.max_depth,
            risk_factors_json=result.risk_factors,
            analysis_version=result.analysis_version,
            event_seq=1,
            recorded_at=datetime.now(UTC),
        )
    )
    run_id = _write_run(
        session,
        env,
        proposal_id=proposal_id,
        run_type=RunType.IMPACT,
        status="truncated" if result.truncated else "succeeded",
        input_hash=result.input_hash,
        budget={"truncated": result.truncated, "omitted": result.omitted_objects},
    )
    return impact_id, run_id


def register_handlers(registry: HandlerRegistry) -> None:
    """Register evolution worker handlers (called by workers.bootstrap; Design Spec §12.1)."""
    registry.register(
        JobType.COUNTEREVIDENCE_SEARCH,
        counterevidence_search_handler,
        lease_seconds=120,
    )
    registry.register(JobType.IMPACT_ANALYSIS, impact_analysis_handler, lease_seconds=120)
    registry.register(JobType.SHADOW_BUILD, shadow_build_handler, lease_seconds=600)
    registry.register(JobType.SHADOW_DESTROY, shadow_destroy_handler, lease_seconds=120)
    registry.register(JobType.EVOLUTION_EVALUATE, evolution_evaluate_handler, lease_seconds=300)


__all__ = [
    "EvolutionServices",
    "SERVICES_KEY",
    "counterevidence_dedupe_key",
    "counterevidence_search_handler",
    "evaluate_dedupe_key",
    "evolution_evaluate_handler",
    "impact_analysis_handler",
    "impact_dedupe_key",
    "register_handlers",
    "shadow_build_handler",
    "shadow_destroy_handler",
    "shadow_dedupe_key",
]
