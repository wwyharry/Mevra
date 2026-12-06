"""Judgment-domain worker job handlers (Design Spec §11.2, §11.4, §12.1; `workers/registry` contract).

- `VERIFICATION_DUE` (§12.1: `plan_id` + adapter + external outcome key): due-plan scanning
  enqueues durable jobs (`run_due_scan`, independent of in-memory scheduler state; §11.2);
  the handler advances the plan state machine (`scheduled -> due -> settling -> settled / expired`)
  and settles via adapters; `expired` does not equal `miss` and writes no miss outcome;
- `OUTCOME_ATTRIBUTION` (§12.1: deduplicated by `outcome_id` + method version): triggered by
  `OutcomeRecorded` or outcome corrections to execute three-layer attribution (§11.4, §11.7).

Handlers never hold DB transactions across model calls (INV-016): read/compute/write phases
are separated. Module exposes `register_handlers(registry)` per the `workers.bootstrap` contract.
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from sqlalchemy import exists, select

from agent_memory.application.commands import AppEnv, as_uuid
from agent_memory.application.dto import AttributeOutcomeRequest, RecordOutcomeRequest
from agent_memory.application.events import EventBuilder
from agent_memory.domain.enums import ErrorCategory, JobType, PlanStatus
from agent_memory.infrastructure.adapters.outcome_adapters import get_adapter
from agent_memory.infrastructure.db.models_core import OutcomeEvent, VerificationPlan
from agent_memory.judgment.attribution import attribute_outcome
from agent_memory.judgment.outcomes import record_outcome
from agent_memory.judgment.verification import (
    enqueue_verification_due,
    plan_settle_targets,
    plan_window_closed,
    scan_due_plans,
    transition_plan,
)
from agent_memory.workers.registry import HandlerRegistry, JobContext, JobError


def register_handlers(registry: HandlerRegistry) -> None:
    """Register judgment-domain handlers with `HandlerRegistry` (`workers/registry` contract)."""
    registry.register(JobType.VERIFICATION_DUE, handle_verification_due, job_version=1)
    registry.register(JobType.OUTCOME_ATTRIBUTION, handle_outcome_attribution, job_version=1)


def run_due_scan(env: AppEnv) -> list[str]:
    """Due-plan scanner (Design Spec §11.2): durably enqueues due plans into `ops.jobs`, returning job IDs.

    State transitions are performed by `handle_verification_due`. Enqueueing is idempotent
    (keyed by `plan_id` + adapter + external outcome key; §12.1), so repeated scans create
    no duplicate jobs.
    """
    now = env.clock.now()
    job_ids: list[str] = []
    with env.session_factory() as session:
        for plan_id in scan_due_plans(session, now):
            plan = session.get(VerificationPlan, as_uuid(plan_id))
            if plan is None:
                continue
            job_ids.append(enqueue_verification_due(env, session, plan))
        session.commit()
    return job_ids


# --------------------------------------------------------------------------- #
# VERIFICATION_DUE (Design Spec §11.2, §12.1)
# --------------------------------------------------------------------------- #
def handle_verification_due(ctx: JobContext) -> dict[str, Any] | None:
    """Handle due verification plans: adapter settlement and state advancement (`expired != miss`).

    Periodic scanner payloads (`payload["scanner"] == "verification_due"` with no `plan_id`)
    trigger due-plan scanning, durably enqueuing per-plan `VERIFICATION_DUE` jobs carrying
    `plan_id` + `adapter_key` (Design Spec §12.6, §11.2) rather than treating the scanner name
    as a business key.
    """
    env = _env(ctx)
    plan_id = ctx.payload.get("plan_id")
    if not plan_id and ctx.payload.get("scanner") == "verification_due":
        job_ids = run_due_scan(env)
        return {
            "scanner": "verification_due",
            "count": len(job_ids),
            "enqueued": job_ids,
        }
    if not plan_id:
        raise JobError("plan_id is required", category=ErrorCategory.PERMANENT)
    scope_id = str(ctx.payload.get("scope_id") or ctx.scope_id or "")
    actor_id = str(ctx.payload.get("actor_id") or "")
    now = env.clock.now()

    # --- Transaction A: short read of plan and outcome state (read/compute/write split, INV-016) ---
    with env.session_factory() as session:
        plan = session.get(VerificationPlan, as_uuid(str(plan_id)))
        if plan is None:
            raise JobError("verification plan not found", category=ErrorCategory.PERMANENT)
        plan_status = PlanStatus.safe_parse(plan.plan_status)
        outcome_exists = session.execute(
            select(exists().where(OutcomeEvent.plan_id == plan.plan_id))
        ).scalar_one()
        adapter_key = plan.adapter_key
        metric_json = dict(plan.metric_json or {})
        window_closed = plan_window_closed(plan, now)

    if plan_status in (PlanStatus.SETTLED, PlanStatus.CANCELLED, PlanStatus.EXPIRED):
        return {"skipped": f"plan_{plan_status.value}"}

    external_result = ctx.payload.get("external_result")
    result_summary: dict[str, Any] = {}
    if isinstance(external_result, dict) and not outcome_exists:
        # --- Outside transaction: adapter evaluation (no model calls in DB txn, INV-016) ---
        adapter = get_adapter(adapter_key)
        gateway = ctx.model_gateway or env.model_gateway
        verdict = adapter.evaluate(
            metric_json=metric_json,
            result=external_result,
            model_gateway=gateway,
        )
        external_event_key = (
            str(ctx.payload.get("external_event_key") or "")
            or (verdict.external_event_key or "")
            or f"job:{ctx.job_id}"
        )
        # Idempotent (Design Spec §12.1): duplicate settlement returns the first outcome
        outcome = record_outcome(
            env,
            RecordOutcomeRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"job:{ctx.job_id}",
                correlation_id=str(ctx.correlation_id) if ctx.correlation_id else None,
                plan_id=str(plan_id),
                outcome_status=verdict.outcome_status,
                outcome_value_json={"adapter_input": dict(external_result)},
                observed_at=now,
                adapter_key=adapter_key,
                external_event_key=external_event_key,
            ),
        )
        result_summary = {"settled": outcome.resource_ids.get("outcome_id", "")}
        return {"plan_id": str(plan_id), **result_summary}

    # --- Transaction B: advance window state (closed without outcome -> expired; expired != miss) ---
    def body(session: Any, events: EventBuilder) -> dict[str, str]:
        row = session.get(VerificationPlan, as_uuid(str(plan_id)))
        if row is None:
            raise JobError("verification plan not found", category=ErrorCategory.PERMANENT)
        current = PlanStatus.safe_parse(row.plan_status)
        has_outcome = session.execute(
            select(exists().where(OutcomeEvent.plan_id == row.plan_id))
        ).scalar_one()
        if has_outcome:
            targets = plan_settle_targets(current)
            if targets:
                transition_plan(session, row, targets, emit=_emit_for(env, events, row))
            return {"plan_id": str(plan_id), "status": row.plan_status}
        if window_closed:
            # Window closed with no usable outcome -> expired (Design Spec §11.2); emit no miss outcome
            path = []
            if current is PlanStatus.SCHEDULED:
                path.append(PlanStatus.DUE)
            if current in (PlanStatus.SCHEDULED, PlanStatus.DUE, PlanStatus.SETTLING):
                path.append(PlanStatus.EXPIRED)
            transition_plan(session, row, path, emit=_emit_for(env, events, row))
            return {"plan_id": str(plan_id), "status": row.plan_status, "expired": "true"}
        if current is PlanStatus.SCHEDULED:
            transition_plan(
                session, row, [PlanStatus.DUE], emit=_emit_for(env, events, row)
            )
        return {"plan_id": str(plan_id), "status": row.plan_status}

    return _worker_write(env, ctx, scope_id, body)


# --------------------------------------------------------------------------- #
# OUTCOME_ATTRIBUTION (Design Spec §11.4, §11.7, §12.1)
# --------------------------------------------------------------------------- #
def handle_outcome_attribution(ctx: JobContext) -> dict[str, Any] | None:
    """Outcome attribution job: three-layer attribution (idempotent by outcome_id + version; §12.1)."""
    env = _env(ctx)
    outcome_id = ctx.payload.get("outcome_id")
    scope_id = str(ctx.payload.get("scope_id") or ctx.scope_id or "")
    actor_id = str(ctx.payload.get("actor_id") or "")
    method_version = str(ctx.payload.get("method_version") or "attribution-v1")
    if not outcome_id or not scope_id or not actor_id:
        raise JobError(
            "outcome_id, scope_id and actor_id are required", category=ErrorCategory.PERMANENT
        )
    outcome = attribute_outcome(
        env,
        AttributeOutcomeRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            # Job idempotency: repeated runs for same outcome + version add zero records (§12.1)
            idempotency_key=f"attr:{outcome_id}:{method_version}",
            correlation_id=str(ctx.correlation_id) if ctx.correlation_id else None,
            outcome_id=str(outcome_id),
            method_version=method_version,
        ),
    )
    return {"outcome": outcome.model_dump(mode="json")}


# --------------------------------------------------------------------------- #
# Internal helpers
# --------------------------------------------------------------------------- #
def _env(ctx: JobContext) -> AppEnv:
    env = ctx.services.get("app_env")
    if not isinstance(env, AppEnv):
        raise JobError("services['app_env'] is not configured", category=ErrorCategory.PERMANENT)
    return env


def _emit_for(env: AppEnv, events: EventBuilder, plan: VerificationPlan) -> Any:
    """Plan status transition event emitter (Design Spec §11.2 `VERIFICATION_PLAN_STATUS_CHANGED`)."""

    def _send(event_type: str, payload: dict[str, Any]) -> int:
        return events.add(
            event_type=event_type,
            aggregate_type="verification_plan",
            aggregate_id=str(plan.plan_id),
            event_seq=env.ledger.next_event_seq(),
            payload_json=payload,
        )

    return _send


def _worker_write(env: AppEnv, ctx: JobContext, scope_id: str, body: Any) -> dict[str, Any]:
    """Short worker write txn: allocates seqs via `LedgerWriter` and advances checkpoint (§7.3, §8.6)."""
    now = env.clock.now()
    uow = env.new_uow()
    with uow:
        events = EventBuilder(
            idempotency_prefix=f"job:{ctx.job_id}",
            actor_id=str(ctx.payload.get("actor_id") or ""),
            scope_id=scope_id,
            correlation_id=UUID(str(ctx.correlation_id)) if ctx.correlation_id else None,
            recorded_at=now,
        )
        if not events.actor_id:
            raise JobError("actor_id is required in job payload", category=ErrorCategory.PERMANENT)
        result = body(uow.session, events)
        events.flush(uow.session, next_event_id=env.idgen.new_id)
        max_seq = events.max_event_seq
        if max_seq > 0:
            env.ledger.update_checkpoint(max_seq)
        uow.commit()
    env.ledger.notify_wakeup()
    return result


__all__ = [
    "handle_outcome_attribution",
    "handle_verification_due",
    "register_handlers",
    "run_due_scan",
]
