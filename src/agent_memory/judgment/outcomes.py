"""Verification outcomes `OutcomeEvent` (Design Spec §11.3, §11.7, §6.8).

- Deterministic adapters come first (local tests, numeric comparisons, tool outputs,
  human annotations, sourced document fields); model-assisted adapters must preserve
  cited excerpts, rubric version, and an undecidable option (`model_gateway` is invoked
  **outside transactions**, INV-016);
- Unique deduplication on `(plan_id, adapter_key, external_event_key)` (§6.8): duplicate
  settlements return the first outcome with zero new writes (INV-005 foundation);
- Correction outcomes append a new row pointing to `corrects_outcome_id` without
  overwriting prior outcomes (§11.7): supports both "current effective outcome" and
  "historical outcome used at the time" views for replay (INV-006 foundation);
- Recording an outcome settles `hit`/`miss`/`partial`/`inconclusive` without directly
  mutating all linked memories (§11.3); belief updates are handled by three-layer
  attribution (`attribution.py`).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from sqlalchemy import select

from agent_memory.application.commands import (
    AppEnv,
    CommandContext,
    as_uuid,
    execute_canonical,
)
from agent_memory.application.dto import CommandOutcome, RecordOutcomeRequest
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import JobType, OutcomeStatus, PlanStatus
from agent_memory.domain.errors import (
    IdempotencyConflictError,
    ResourceNotFoundError,
    ScopeForbiddenError,
    ValidationError,
)
from agent_memory.infrastructure.adapters.outcome_adapters import (
    ADAPTER_KIND_MODEL_ASSISTED,
    AdapterVerdict,
    get_adapter,
)
from agent_memory.infrastructure.db.models_core import (
    JudgmentSnapshot,
    OutcomeEvent,
    VerificationPlan,
)
from agent_memory.judgment import calibration
from agent_memory.judgment.verification import plan_settle_targets, transition_plan

#: Default attribution method version (aligned with dto.AttributeOutcomeRequest.method_version)
DEFAULT_ATTRIBUTION_METHOD_VERSION = "attribution-v1"


def record_outcome(
    env: AppEnv,
    req: RecordOutcomeRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
    calibration_policy: calibration.CalibrationPolicy = calibration.DEFAULT_POLICY,
) -> CommandOutcome:
    """Record a verification outcome (Design Spec §11.3): adapter runs outside tx; write uses canonical
    skeleton.
    """
    now = env.clock.now()
    observed_at = req.observed_at if req.observed_at is not None else now
    if observed_at > now:
        raise ValidationError(
            "observed_at must not be in the future (Design Spec §5.2: observation vs record time)",
            context={"observed_at": observed_at.isoformat()},
        )
    status = OutcomeStatus.safe_parse(req.outcome_status.value)

    # --- Outside transaction (§7.1 step 1): adapter evaluation (model calls never in tx, INV-016) ---
    adapter = get_adapter(req.adapter_key)
    adapter_input = req.outcome_value_json.get("adapter_input")
    verdict: AdapterVerdict | None = None
    if adapter.kind == ADAPTER_KIND_MODEL_ASSISTED or isinstance(adapter_input, dict):
        # Evaluate against the plan's metric_json (short read of metadata only)
        plan_metric: dict[str, Any] = {}
        with env.session_factory() as read_session:
            plan_row = read_session.get(VerificationPlan, as_uuid(req.plan_id))
            if plan_row is not None:
                plan_metric = dict(plan_row.metric_json or {})
        if adapter.kind == ADAPTER_KIND_MODEL_ASSISTED and not isinstance(adapter_input, dict):
            raise ValidationError(
                "model_assisted adapter requires outcome_value_json.adapter_input "
                "(must preserve cited excerpts and rubric inputs, Design Spec §11.3)"
            )
        verdict = adapter.evaluate(
            metric_json=plan_metric,
            result=adapter_input if isinstance(adapter_input, dict) else {},
            model_gateway=env.model_gateway,
        )
    if verdict is not None and verdict.outcome_status is not status:
        raise ValidationError(
            "outcome_status does not match adapter verdict (Design Spec §11.3)",
            context={"given": status.value, "verdict": verdict.outcome_status.value},
        )
    if verdict is not None and verdict.undecidable_used and status not in (
        OutcomeStatus.INCONCLUSIVE,
        OutcomeStatus.UNVERIFIABLE,
    ):
        raise ValidationError(
            "undecidable verdict must map to inconclusive/unverifiable (Design Spec §11.3)"
        )

    outcome_value = dict(req.outcome_value_json)
    if verdict is not None:
        outcome_value["adapter_verdict"] = verdict.to_artifact_json()
        outcome_value["result_value"] = dict(verdict.result_value)
    external_event_key = req.external_event_key
    if not external_event_key and req.corrects_outcome_id:
        external_event_key = f"correction:{req.corrects_outcome_id}"

    payload: dict[str, Any] = {
        "plan_id": req.plan_id,
        "outcome_status": status.value,
        "outcome_value_json": dict(req.outcome_value_json),
        "result_segment_id": req.result_segment_id,
        "observed_at": observed_at.isoformat(),
        "adapter_key": req.adapter_key,
        "external_event_key": external_event_key,
        "corrects_outcome_id": req.corrects_outcome_id,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        plan = ctx.session.get(VerificationPlan, as_uuid(req.plan_id))
        if plan is None:
            raise ResourceNotFoundError(
                "verification plan not found (Design Spec §11.2: plan must precede outcome)",
                context={"plan_id": req.plan_id},
            )
        if str(plan.scope_id) != req.scope_id:
            raise ScopeForbiddenError("verification plan belongs to another scope")
        plan_status = PlanStatus.safe_parse(plan.plan_status)
        if plan_status is PlanStatus.CANCELLED:
            raise ValidationError(
                "plan is cancelled; outcomes are not accepted (Design Spec §11.2 state machine)",
                context={"plan_id": req.plan_id},
            )

        # Idempotent deduplication (§6.8 unique key; INV-005: zero duplicate settlements)
        existing = ctx.session.execute(
            select(OutcomeEvent).where(
                OutcomeEvent.plan_id == as_uuid(req.plan_id),
                OutcomeEvent.adapter_key == req.adapter_key,
                OutcomeEvent.external_event_key == external_event_key,
            )
        ).scalar_one_or_none()
        if existing is not None:
            same_meaning = (req.corrects_outcome_id or None) == (
                str(existing.corrects_outcome_id) if existing.corrects_outcome_id else None
            )
            if same_meaning:
                return {
                    "outcome_id": str(existing.outcome_id),
                    "plan_id": req.plan_id,
                    "skipped": "duplicate_settlement",
                }
            raise IdempotencyConflictError(
                "external_event_key already settled with different meaning (Design Spec §11.3)",
                context={
                    "plan_id": req.plan_id,
                    "adapter_key": req.adapter_key,
                    "external_event_key": external_event_key,
                },
            )

        corrects_outcome: OutcomeEvent | None = None
        if req.corrects_outcome_id:
            corrects_outcome = _load_correction_target(ctx, req, plan)

        outcome_id = ctx.env.idgen.new_id()
        event_type = et.OUTCOME_CORRECTED if corrects_outcome is not None else et.OUTCOME_RECORDED
        event_seq = ctx.emit(
            event_type=event_type,
            aggregate_type="outcome",
            aggregate_id=outcome_id,
            occurred_at=observed_at,
            payload_json={
                "resource_type": "outcome_event",
                "resource_id": outcome_id,
                "plan_id": req.plan_id,
                "judgment_id": str(plan.judgment_id),
                "outcome_status": status.value,
                "adapter_key": req.adapter_key,
                "external_event_key": external_event_key,
                "corrects_outcome_id": req.corrects_outcome_id,
            },
        )
        ctx.session.add(
            OutcomeEvent(
                outcome_id=as_uuid(outcome_id),
                plan_id=as_uuid(req.plan_id),
                scope_id=as_uuid(req.scope_id),
                outcome_status=status.value,
                outcome_value_json=outcome_value,
                result_segment_id=(
                    as_uuid(req.result_segment_id) if req.result_segment_id else None
                ),
                observed_at=observed_at,
                corrects_outcome_id=(
                    as_uuid(req.corrects_outcome_id) if req.corrects_outcome_id else None
                ),
                adapter_key=req.adapter_key,
                external_event_key=external_event_key,
                event_seq=event_seq,
                recorded_at=ctx.events.recorded_at,
            )
        )

        # Plan state machine (§11.2): advance to settling/settled on outcome; expired stays terminal
        targets = plan_settle_targets(plan_status)
        if targets:
            transition_plan(
                ctx.session,
                plan,
                targets,
                emit=lambda event_type_, payload_: ctx.emit(
                    event_type=event_type_,
                    aggregate_type="verification_plan",
                    aggregate_id=str(plan.plan_id),
                    payload_json=payload_,
                ),
            )

        # Calibration sample (§8.5 footnote): gated by audit_complete, excludes retrospective, handles
        # supersede
        judgment = ctx.session.get(JudgmentSnapshot, plan.judgment_id)
        if judgment is None:
            raise ResourceNotFoundError(
                "judgment not found", context={"judgment_id": str(plan.judgment_id)}
            )
        topic, term = calibration.grouping_of(judgment)
        context = calibration.get_or_create_context(
            ctx.session,
            scope_id=req.scope_id,
            judgment_type=judgment.judgment_type,
            topic_key=topic,
            term_class=term,
            policy=calibration_policy,
            new_id=ctx.env.idgen.new_id,
            now=ctx.events.recorded_at,
        )
        probability = float(dict(judgment.statement_json or {}).get("probability") or 0.0)
        calibration.record_outcome_sample(
            ctx.session,
            context=context,
            judgment=judgment,
            plan=plan,
            outcome_status=status,
            outcome_id=outcome_id,
            probability=probability,
            new_id=ctx.env.idgen.new_id,
            now=ctx.events.recorded_at,
            supersedes_outcome_id=req.corrects_outcome_id,
            policy=calibration_policy,
        )

        # Enqueue attribution and revision job (§11.7: corrections trigger a new job; §12.1 idempotent)
        ctx.enqueue_job(
            job_type=JobType.OUTCOME_ATTRIBUTION,
            payload={
                "outcome_id": outcome_id,
                "method_version": DEFAULT_ATTRIBUTION_METHOD_VERSION,
                "scope_id": req.scope_id,
                "actor_id": req.actor_id,
            },
            scope_id=req.scope_id,
            dedupe_key=(
                f"outcome_attribution:{outcome_id}:{DEFAULT_ATTRIBUTION_METHOD_VERSION}"
            ),
            created_event_seq=event_seq,
        )
        return {
            "outcome_id": outcome_id,
            "plan_id": req.plan_id,
            "judgment_id": str(plan.judgment_id),
        }

    return execute_canonical(
        env,
        operation="judgment.record_outcome",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


def effective_outcome_id(session: Any, outcome_id: str) -> str:
    """Current-effective outcome view (§11.7): walk forward along the correction chain to the tail."""
    current = session.get(OutcomeEvent, as_uuid(outcome_id))
    if current is None:
        raise ResourceNotFoundError("outcome not found", context={"outcome_id": outcome_id})
    seen: set[str] = {str(current.outcome_id)}
    guard = 0
    while guard < 1000:
        nxt = session.execute(
            select(OutcomeEvent).where(OutcomeEvent.corrects_outcome_id == current.outcome_id)
        ).scalar_one_or_none()
        if nxt is None:
            return str(current.outcome_id)
        key = str(nxt.outcome_id)
        if key in seen:
            raise ValidationError("correction chain cycle detected", context={"outcome_id": key})
        seen.add(key)
        current = nxt
        guard += 1
    return str(current.outcome_id)


def correction_chain(session: Any, outcome_id: str) -> list[str]:
    """Historical outcome view (§11.7): return the ordered correction chain (oldest -> newest) for replay."""
    current = session.get(OutcomeEvent, as_uuid(outcome_id))
    if current is None:
        raise ResourceNotFoundError("outcome not found", context={"outcome_id": outcome_id})
    guard = 0
    while current.corrects_outcome_id is not None and guard < 1000:
        parent = session.get(OutcomeEvent, current.corrects_outcome_id)
        if parent is None:
            break
        current = parent
        guard += 1
    chain = [str(current.outcome_id)]
    while guard < 1000:
        nxt = session.execute(
            select(OutcomeEvent).where(OutcomeEvent.corrects_outcome_id == current.outcome_id)
        ).scalar_one_or_none()
        if nxt is None:
            break
        chain.append(str(nxt.outcome_id))
        current = nxt
        guard += 1
    return chain


# --------------------------------------------------------------------------- #
# Internals
# --------------------------------------------------------------------------- #
def _load_correction_target(
    ctx: CommandContext, req: RecordOutcomeRequest, plan: VerificationPlan
) -> OutcomeEvent:
    """Validate correction target (§11.7): same plan, chain tail (current effective), never overwrite."""
    target = ctx.session.get(OutcomeEvent, as_uuid(req.corrects_outcome_id or ""))
    if target is None:
        raise ResourceNotFoundError(
            "corrects_outcome_id not found",
            context={"corrects_outcome_id": req.corrects_outcome_id},
        )
    if str(target.plan_id) != req.plan_id:
        raise ValidationError(
            "correction target belongs to another plan (Design Spec §11.7)",
            context={"corrects_outcome_id": req.corrects_outcome_id},
        )
    # Linear correction chain: only the current effective outcome (tail) may be corrected
    tail = effective_outcome_id(ctx.session, str(target.outcome_id))
    if tail != str(target.outcome_id):
        raise ValidationError(
            "correction must target the current effective outcome (Design Spec §11.7)",
            context={"corrects_outcome_id": req.corrects_outcome_id, "effective": tail},
        )
    return target


__all__ = [
    "DEFAULT_ATTRIBUTION_METHOD_VERSION",
    "correction_chain",
    "effective_outcome_id",
    "record_outcome",
]
