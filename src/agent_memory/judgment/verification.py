"""Verification plans (Design Spec §11.2, §6.8): registration, state machine, due scan, and durable enqueue.

- Plans must be registered before outcomes; plans registered retroactively after the
  window has closed must be marked `is_retrospective` and excluded from hindsight-free
  calibration reports (§6.8, §11.2);
- State machine uses `domain.verification_states` (`scheduled -> due -> settling -> settled`,
  with derived `expired` / `cancelled`); `settled` does not block appending correction outcomes;
- Due-plan scanning only durably enqueues due plans into `ops.jobs` (independent of
  in-memory scheduler state) with idempotency key `plan_id + adapter + external_event_key`
  (§12.1 `verification_due`);
- `expired` is not `miss`: expiration never synthesizes a miss outcome (§11.2).
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Any

from sqlalchemy import exists, func, select
from sqlalchemy.dialects.postgresql import Range
from sqlalchemy.orm import Session

from agent_memory.application.commands import (
    AppEnv,
    CommandContext,
    as_uuid,
    execute_canonical,
)
from agent_memory.application.dto import CommandOutcome, RegisterVerificationPlanRequest
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import JobType, PlanStatus
from agent_memory.domain.errors import (
    ResourceNotFoundError,
    ScopeForbiddenError,
    ValidationError,
)
from agent_memory.domain.verification_states import check_plan_transition
from agent_memory.infrastructure.adapters.outcome_adapters import get_adapter
from agent_memory.infrastructure.db.models_core import (
    ClaimVersion,
    JudgmentSnapshot,
    OutcomeEvent,
    VerificationPlan,
)
from agent_memory.infrastructure.db.models_ops import Job

#: Idempotency key prefix for due-window checks (§12.1: plan_id + adapter + external_event_key)
VERIFICATION_DUE_DEDUPE_PREFIX = "verification_due"

#: Adapter methods that do not require numeric threshold/unit in metric_json (§6.8)
_NON_NUMERIC_METHODS = frozenset({"human_annotation", "local_test", "tool_result"})


def register_verification_plan(
    env: AppEnv,
    req: RegisterVerificationPlanRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Register a verification plan (Design Spec §11.2; retroactive plans set `is_retrospective`)."""
    # --- Outside transaction (§7.1 step 1): structural validation ---
    metric = dict(req.metric_json)
    _validate_metric(metric, req.adapter_key)
    if req.window_lower is None:
        raise ValidationError("window_lower is required (Design Spec §6.8 window_range)")
    if req.window_upper is not None and req.window_upper <= req.window_lower:
        raise ValidationError(
            "window_upper must be after window_lower (Design Spec §6.8 non-empty window_range)"
        )
    # Reject unknown adapter keys (§5.4: never silently fall back)
    get_adapter(req.adapter_key)
    now = env.clock.now()
    is_retrospective = req.window_upper is not None and req.window_upper <= now
    window_json = {
        "lower": req.window_lower.isoformat(),
        "upper": req.window_upper.isoformat() if req.window_upper else None,
    }
    dedupe_key = req.dedupe_key or (
        f"plan:{req.judgment_id}:{req.adapter_key}:"
        f"{req.window_lower.isoformat()}:"
        f"{req.window_upper.isoformat() if req.window_upper else 'open'}"
    )
    payload: dict[str, Any] = {
        "judgment_id": req.judgment_id,
        "metric_json": metric,
        "window": window_json,
        "source_policy_json": dict(req.source_policy_json),
        "counterevidence_policy_json": dict(req.counterevidence_policy_json),
        "adapter_key": req.adapter_key,
        "dedupe_key": dedupe_key,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        judgment = ctx.session.get(JudgmentSnapshot, as_uuid(req.judgment_id))
        if judgment is None:
            raise ResourceNotFoundError(
                "judgment not found", context={"judgment_id": req.judgment_id}
            )
        if str(judgment.scope_id) != req.scope_id:
            raise ScopeForbiddenError("judgment belongs to another scope")

        # Pre-registered tested targets (§11.4 directness rule 1): all references must exist
        tested_ids = list(req.source_policy_json.get("tested_claim_version_ids") or [])
        for claim_version_id in tested_ids:
            version = ctx.session.get(ClaimVersion, as_uuid(str(claim_version_id)))
            if version is None:
                raise ResourceNotFoundError(
                    "tested claim_version not found",
                    context={"claim_version_id": str(claim_version_id)},
                )
            if str(version.scope_id) != req.scope_id:
                raise ScopeForbiddenError("tested claim_version belongs to another scope")

        # Domain unique-key guard (§7.4): idempotently return existing plan for same dedupe_key
        existing = ctx.session.execute(
            select(VerificationPlan).where(VerificationPlan.dedupe_key == dedupe_key)
        ).scalar_one_or_none()
        if existing is not None:
            return {
                "plan_id": str(existing.plan_id),
                "judgment_id": str(existing.judgment_id),
                "skipped": "duplicate_dedupe_key",
            }

        plan_id = ctx.env.idgen.new_id()
        event_seq = ctx.emit(
            event_type=et.VERIFICATION_PLAN_REGISTERED,
            aggregate_type="verification_plan",
            aggregate_id=plan_id,
            payload_json={
                "resource_type": "verification_plan",
                "resource_id": plan_id,
                "judgment_id": req.judgment_id,
                "adapter_key": req.adapter_key,
                "is_retrospective": is_retrospective,
                "window": window_json,
            },
        )
        ctx.session.add(
            VerificationPlan(
                plan_id=as_uuid(plan_id),
                judgment_id=as_uuid(req.judgment_id),
                scope_id=as_uuid(req.scope_id),
                metric_json=metric,
                window_range=Range(req.window_lower, req.window_upper, bounds="[)"),
                source_policy_json=dict(req.source_policy_json),
                counterevidence_policy_json=dict(req.counterevidence_policy_json),
                adapter_key=req.adapter_key,
                plan_status=PlanStatus.SCHEDULED.value,
                dedupe_key=dedupe_key,
                is_retrospective=is_retrospective,
                event_seq=event_seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        # Durably enqueue due check (§11.2: independent of in-memory scheduler state)
        ctx.enqueue_job(
            job_type=JobType.VERIFICATION_DUE,
            payload={
                "plan_id": plan_id,
                "adapter_key": req.adapter_key,
                "scope_id": req.scope_id,
                "actor_id": req.actor_id,
            },
            scope_id=req.scope_id,
            dedupe_key=plan_due_dedupe_key(plan_id, req.adapter_key),
            available_at=req.window_upper or req.window_lower,
            created_event_seq=event_seq,
        )
        return {"plan_id": plan_id, "judgment_id": req.judgment_id}

    return execute_canonical(
        env,
        operation="judgment.register_verification_plan",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


def plan_due_dedupe_key(
    plan_id: str, adapter_key: str, external_event_key: str | None = None
) -> str:
    """Build `verification_due` job idempotency key (§12.1: plan_id + adapter + external_event_key)."""
    suffix = external_event_key if external_event_key else "window"
    return f"{VERIFICATION_DUE_DEDUPE_PREFIX}:{plan_id}:{adapter_key}:{suffix}"


def plan_window_closed(plan: VerificationPlan, now: datetime) -> bool:
    upper = plan.window_range.upper if plan.window_range is not None else None
    return upper is not None and upper <= now


def transition_plan(
    session: Session,
    plan: VerificationPlan,
    targets: list[PlanStatus],
    *,
    emit: Callable[[str, dict[str, Any]], int],
) -> PlanStatus:
    """Step through plan status transitions via state machine and emit status-change events (§11.2).

    `emit(event_type, payload) -> event_seq` is supplied by the caller (canonical command or worker tx).
    """
    current = PlanStatus.safe_parse(plan.plan_status)
    for target in targets:
        if target is current:
            continue
        check_plan_transition(current, target)  # Raises INVALID_STATE_TRANSITION on illegal jump
        previous = current
        plan.plan_status = target.value
        emit(
            et.VERIFICATION_PLAN_STATUS_CHANGED,
            {
                "resource_type": "verification_plan",
                "resource_id": str(plan.plan_id),
                "from": previous.value,
                "to": target.value,
            },
        )
        current = target
    return current


def plan_settle_targets(current: PlanStatus) -> list[PlanStatus]:
    """Compute transition path upon outcome arrival (§11.2: ... -> settling -> settled)."""
    if current in (PlanStatus.SETTLED, PlanStatus.EXPIRED, PlanStatus.CANCELLED):
        return []
    path: list[PlanStatus] = []
    if current is PlanStatus.SCHEDULED:
        path.append(PlanStatus.DUE)
    path.extend([PlanStatus.SETTLING, PlanStatus.SETTLED])
    return path


def scan_due_plans(session: Session, now: datetime) -> list[str]:
    """Scan for due/expirable plans (§11.2) and return plan_ids to enqueue for VERIFICATION_DUE.

    - Plans with opened window (`window_lower <= now`) still in `scheduled` -> transition to `due`;
    - Plans with closed window (`window_upper <= now`) and no outcome -> transition to `expired`.
    Scanning only selects candidates; state transitions execute in the handler (§11.2).
    """
    outcome_exists = exists().where(OutcomeEvent.plan_id == VerificationPlan.plan_id)
    openable = select(VerificationPlan.plan_id).where(
        VerificationPlan.plan_status == PlanStatus.SCHEDULED.value,
        func.lower(VerificationPlan.window_range) <= now,
    )
    expirable = select(VerificationPlan.plan_id).where(
        VerificationPlan.plan_status.in_(
            [PlanStatus.SCHEDULED.value, PlanStatus.DUE.value, PlanStatus.SETTLING.value]
        ),
        func.upper(VerificationPlan.window_range) <= now,
        ~outcome_exists,
    )
    rows = session.execute(openable.union(expirable)).scalars().all()
    return [str(plan_id) for plan_id in rows]


def enqueue_verification_due(
    env: AppEnv,
    session: Session,
    plan: VerificationPlan,
    *,
    correlation_id: Any = None,
    external_event_key: str | None = None,
) -> str:
    """Durably enqueue a due plan into `ops.jobs` (§12.1 key: plan_id + adapter + external_event_key).

    Returns the existing job_id if an active job with the same dedupe_key exists (backed by
    the §6.15-8 partial unique index).
    """
    dedupe_key = plan_due_dedupe_key(str(plan.plan_id), plan.adapter_key, external_event_key)
    existing = session.execute(
        select(Job.job_id).where(
            Job.dedupe_key == dedupe_key,
            Job.status.in_(["queued", "leased", "running", "retry_wait"]),
        )
    ).scalar_one_or_none()
    if existing is not None:
        return str(existing)
    job_id = env.idgen.new_id()
    now = env.clock.now()
    session.add(
        Job(
            job_id=as_uuid(job_id),
            scope_id=plan.scope_id,
            job_type=JobType.VERIFICATION_DUE.value,
            job_version=1,
            payload_json={
                "plan_id": str(plan.plan_id),
                "adapter_key": plan.adapter_key,
                "scope_id": str(plan.scope_id),
                "external_event_key": external_event_key,
            },
            status="queued",
            priority=100,
            dedupe_key=dedupe_key,
            available_at=now,
            lease_owner=None,
            lease_expires_at=None,
            heartbeat_at=None,
            fence_token=0,
            max_attempts=5,
            attempt_count=0,
            last_error_code=None,
            correlation_id=correlation_id,
            created_event_seq=1,
            created_at=now,
            updated_at=now,
        )
    )
    return job_id


# --------------------------------------------------------------------------- #
# Internals
# --------------------------------------------------------------------------- #
def _validate_metric(metric: dict[str, Any], adapter_key: str) -> None:
    """Validate `metric_json` (Design Spec §6.8: metric, threshold, unit, and computation)."""
    for key in ("metric", "computation"):
        if not str(metric.get(key) or "").strip():
            raise ValidationError(
                f"metric_json.{key} is required (Design Spec §6.8: metric/computation)",
                context={"metric_json": metric},
            )
    method = str(metric.get("method") or adapter_key)
    if method not in _NON_NUMERIC_METHODS and adapter_key not in _NON_NUMERIC_METHODS:
        if metric.get("threshold") is None:
            raise ValidationError(
                "metric_json.threshold is required for numeric verification (Design Spec §6.8)"
            )
        if not str(metric.get("unit") or "").strip():
            raise ValidationError("metric_json.unit is required (Design Spec §6.8)")


__all__ = [
    "VERIFICATION_DUE_DEDUPE_PREFIX",
    "enqueue_verification_due",
    "plan_due_dedupe_key",
    "plan_settle_targets",
    "plan_window_closed",
    "register_verification_plan",
    "scan_due_plans",
    "transition_plan",
]
