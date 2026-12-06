"""Evolution approvals (Design Spec §6.11 `evolution.approvals`, §13.6, §13.9, §13.10).

- Persists `decision`, `approved_candidate_hash`, and `conditions`; at commit time the
  candidate hash must equal the approved hash (§13.7); narrowing scope requires a new
  candidate hash and re-evaluation (`scope_reduced` is recorded and the old candidate
  cannot be committed directly);
- State transitions go through `domain.evolution_states` (§13.6) and emit domain events;
- Auto-approval runs stability checks (§13.10): oscillation is observable and defaults to
  suspending automatic proposals for the same family (`suspend_family`) instead of tuning
  scores;
- Pinned targets cancel automatic evolution except security quarantine (§13.7, INV-025).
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
from agent_memory.application.dto import ApproveProposalRequest, CommandOutcome
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import (
    ApprovalDecision,
    CommitKind,
    ProposalStatus,
    RiskLevel,
)
from agent_memory.domain.errors import (
    InvalidStateTransitionError,
    ValidationError,
)
from agent_memory.domain.stability import (
    RevisionEvent,
    StabilityAction,
    StabilityPolicy,
    StabilityRequest,
    TransitionTrigger,
    evaluate_stability,
)
from agent_memory.evolution.proposals import load_proposal, transition_proposal
from agent_memory.infrastructure.db.models_core import Actor
from agent_memory.infrastructure.db.models_evolution import Approval, EvolutionEvent


def decide(
    env: AppEnv,
    req: ApproveProposalRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Record an approval decision (Design Spec §6.11).

    `decision`:
    - `approved`: freezes `approved_candidate_hash` and `approved_risk_level` (must cover
      current risk) and transitions status -> `approved`;
    - `rejected`: transitions status -> `rejected`, retains rationale, and cannot be
      restarted in place (§13.6);
    - `scope_reduced` / `changes_requested`: records review feedback while keeping status
      (modifying or narrowing scope requires a new candidate hash and re-evaluation; the
      old candidate cannot be committed, §13.7).
    """
    decision = ApprovalDecision.safe_parse(req.decision)
    payload: dict[str, Any] = {
        "proposal_id": req.proposal_id,
        "decision": decision.value,
        "approved_risk_level": req.approved_risk_level.value if req.approved_risk_level else None,
        "conditions_json": req.conditions_json,
        "reason": req.reason,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        proposal = load_proposal(ctx.session, req.proposal_id)
        if str(proposal.scope_id) != req.scope_id:
            raise ValidationError("proposal belongs to another scope")
        # Lock-order step 3: proposal row (Design Spec §7.1-4)
        ctx.uow.lock_row(
            select(proposal.__class__).where(
                proposal.__class__.proposal_id == as_uuid(req.proposal_id)
            )
        )
        current = ProposalStatus.safe_parse(proposal.status)
        risk_level = RiskLevel.safe_parse(proposal.risk_level)
        actor = ctx.session.get(Actor, as_uuid(req.actor_id))

        approval_id = ctx.env.idgen.new_id()
        approved_hash = proposal.candidate_hash
        approved_risk = risk_level

        if decision is ApprovalDecision.APPROVED:
            if current not in (ProposalStatus.APPROVAL_PENDING, ProposalStatus.EVALUATING):
                raise InvalidStateTransitionError(
                    f"proposal status {current.value} cannot be approved (Design Spec §13.6)",
                    context={"status": current.value},
                )
            if req.approved_risk_level is not None:
                approved_risk = RiskLevel.safe_parse(req.approved_risk_level.value)
            if not approved_risk.covers(risk_level):
                raise ValidationError(
                    "approved_risk_level must cover current risk (Design Spec §13.7)",
                    context={
                        "approved": approved_risk.value,
                        "current": risk_level.value,
                    },
                )
            # Auto-approval: stability check (§13.10); suspend family on detected oscillation
            conditions = dict(req.conditions_json)
            if actor is not None and actor.actor_type in ("automation", "agent"):
                outcome = check_stability(
                    ctx.session, proposal, automatic=True
                )
                conditions["stability"] = {
                    "decision": outcome.decision.value,
                    "reason_code": outcome.reason_code,
                    "suspend_family": outcome.suspend_family,
                }
                if outcome.suspend_family:
                    conditions["auto_approval_suspended"] = True
            ctx.session.add(
                _approval_row(
                    approval_id=approval_id,
                    ctx=ctx,
                    req=req,
                    decision=decision,
                    approved_hash=approved_hash,
                    approved_risk=approved_risk,
                    conditions=conditions,
                )
            )
            ctx.emit(
                event_type=et.EVOLUTION_APPROVED,
                aggregate_type="evolution_proposal",
                aggregate_id=req.proposal_id,
                payload_json={
                    "resource_type": "evolution_approval",
                    "resource_id": approval_id,
                    "proposal_id": req.proposal_id,
                    "approved_candidate_hash": approved_hash,
                    "approved_risk_level": approved_risk.value,
                },
            )
            transition_proposal(
                ctx, proposal, ProposalStatus.APPROVED, reason=req.reason or "approved"
            )
        elif decision is ApprovalDecision.REJECTED:
            if current not in (
                ProposalStatus.APPROVAL_PENDING,
                ProposalStatus.EVALUATING,
                ProposalStatus.VALIDATING,
            ):
                raise InvalidStateTransitionError(
                    f"proposal status {current.value} cannot be rejected (Design Spec §13.6)",
                    context={"status": current.value},
                )
            ctx.session.add(
                _approval_row(
                    approval_id=approval_id,
                    ctx=ctx,
                    req=req,
                    decision=decision,
                    approved_hash=approved_hash,
                    approved_risk=approved_risk,
                    conditions=dict(req.conditions_json),
                )
            )
            ctx.emit(
                event_type=et.EVOLUTION_REJECTED,
                aggregate_type="evolution_proposal",
                aggregate_id=req.proposal_id,
                payload_json={
                    "resource_type": "evolution_approval",
                    "resource_id": approval_id,
                    "proposal_id": req.proposal_id,
                    "reason": req.reason,
                },
            )
            transition_proposal(
                ctx, proposal, ProposalStatus.REJECTED, reason=req.reason or "rejected"
            )
        else:
            # scope_reduced / changes_requested: record feedback and keep status; the old
            # candidate cannot be committed and narrowing scope requires a new candidate hash
            # plus re-evaluation (§6.11, §13.7).
            if current not in (
                ProposalStatus.APPROVAL_PENDING,
                ProposalStatus.EVALUATING,
                ProposalStatus.PROPOSED,
                ProposalStatus.VALIDATING,
            ):
                raise InvalidStateTransitionError(
                    f"proposal status {current.value} cannot record {decision.value}",
                    context={"status": current.value},
                )
            conditions = dict(req.conditions_json)
            conditions["requires_new_candidate_hash"] = True
            ctx.session.add(
                _approval_row(
                    approval_id=approval_id,
                    ctx=ctx,
                    req=req,
                    decision=decision,
                    approved_hash=approved_hash,
                    approved_risk=approved_risk,
                    conditions=conditions,
                )
            )
            ctx.emit(
                event_type=et.EVOLUTION_STATUS_CHANGED,
                aggregate_type="evolution_proposal",
                aggregate_id=req.proposal_id,
                payload_json={
                    "resource_type": "evolution_approval",
                    "resource_id": approval_id,
                    "proposal_id": req.proposal_id,
                    "decision": decision.value,
                    "reason": req.reason,
                    "requires_new_candidate_hash": True,
                },
            )
        return {
            "proposal_id": req.proposal_id,
            "approval_id": approval_id,
            "decision": decision.value,
            "approved_candidate_hash": approved_hash,
        }

    return execute_canonical(
        env,
        operation="evolution.decide",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
        commit_kind=CommitKind.EVOLUTION,
    )


def load_latest_approval(session: Any, proposal_id: str) -> Approval | None:
    """Return the most recent approval for a proposal (for commit-time re-verification; §13.7)."""
    stmt = (
        select(Approval)
        .where(Approval.proposal_id == as_uuid(proposal_id))
        .order_by(Approval.event_seq.desc())
    )
    return session.execute(stmt).scalars().first()


def check_stability(
    session: Any, proposal: Any, *, automatic: bool
) -> Any:
    """Run stability checks for proposal targets (§13.10): oscillation detection, cooldown, caps.

    Historical revisions are extracted from committed `evolution_events` for the same targets
    (folded by operator direction) and evaluated via pure `domain.stability.evaluate_stability`.
    """
    history = revision_history(session, proposal)
    policy = StabilityPolicy()
    request = StabilityRequest(
        action=StabilityAction.PROMOTE,
        trigger=TransitionTrigger.AUTO_REVISE,
        automatic=automatic,
    )
    import datetime as _dt

    now = _dt.datetime.now(_dt.UTC)
    return evaluate_stability(request, history, policy, now=now)


def revision_history(session: Any, proposal: Any) -> tuple[RevisionEvent, ...]:
    """Build historical revision sequence for proposal targets (`EvolutionEvent` -> `RevisionEvent`;
    §13.10).
    """
    from agent_memory.infrastructure.db.models_evolution import Operation

    target_ids = [
        str(row.target_id)
        for row in session.execute(
            select(Operation).where(Operation.proposal_id == as_uuid(str(proposal.proposal_id)))
        ).scalars()
    ]
    events = list(
        session.execute(
            select(EvolutionEvent).order_by(EvolutionEvent.event_seq)
        ).scalars()
    )
    out: list[RevisionEvent] = []
    for ev in events:
        summary = dict(ev.result_summary_json or {})
        targets = {str(t) for t in summary.get("target_ids", [])}
        if not targets & set(target_ids) and str(ev.proposal_id) != str(proposal.proposal_id):
            continue
        kind = summary.get("direction", "promote")
        action = (
            StabilityAction.PROMOTE if kind == "promote" else StabilityAction.DEMOTE
        )
        out.append(
            RevisionEvent(
                changed_at=ev.recorded_at,
                action=action,
                trigger=TransitionTrigger.AUTO_REVISE,
                automatic=True,
            )
        )
    return tuple(out)


def _approval_row(
    *,
    approval_id: str,
    ctx: CommandContext,
    req: ApproveProposalRequest,
    decision: ApprovalDecision,
    approved_hash: str,
    approved_risk: RiskLevel,
    conditions: dict[str, Any],
) -> Approval:
    return Approval(
        approval_id=as_uuid(approval_id),
        proposal_id=as_uuid(req.proposal_id),
        scope_id=as_uuid(req.scope_id),
        decision=decision.value,
        actor_id=as_uuid(req.actor_id),
        approved_risk_level=approved_risk.value,
        approved_candidate_hash=approved_hash,
        conditions_json=conditions,
        reason=req.reason,
        event_seq=max(ctx.events.max_event_seq + 1, 1),
        recorded_at=ctx.events.recorded_at,
    )


__all__ = ["check_stability", "decide", "load_latest_approval", "revision_history"]
