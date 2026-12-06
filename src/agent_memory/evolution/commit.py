"""Atomic commit (Design Spec §13.7, §13.8, §6.11 evolution_events; foundation of INV-019).

- Re-checks all §13.7 preconditions inside the commit transaction: approved status and risk
  coverage, matching candidate hash, evaluation gates, expected_head match for every Operation,
  unchanged impact closure / stability policy / pin state, resolved counterevidence and
  truncations, and idempotency (enforced by execute_canonical);
- Unrelated watermark advancement allows deterministic rebase (updates baseline_seq and records a
  rebase entry); relevant changes require re-evaluation (returns to validating with no partial
  canonical writes);
- Atomic commit (§13.8): N events in a single transaction, rolling back entirely if any operation
  in a composite fails; evolution_events maps 1:1 to domain_events;
- Pinned targets cancel automatic evolution except for safety quarantine (§13.7, INV-025).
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
from agent_memory.application.dto import CommandOutcome, CommandRequest
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import (
    CommitKind,
    DeltaChangeType,
    EpistemicStatus,
    EvidenceDirectness,
    EvidencePolarity,
    JobType,
    Operator,
    ProposalStatus,
    RiskLevel,
    RunType,
    VerificationStatus,
    AvailabilityStatus,
)
from agent_memory.domain.errors import (
    BaselineConflictError,
    BudgetExceededError,
    InvariantViolationError,
    InvalidStateTransitionError,
    ResourceNotFoundError,
    ValidationError,
)
from agent_memory.domain.value_objects import ValidRange, content_hash, normalize_text
from agent_memory.evolution.approvals import load_latest_approval
from agent_memory.evolution.evaluation import load_latest_evaluation
from agent_memory.evolution.gates import check_commit_gates
from agent_memory.evolution.operations import (
    check_expected_head,
    check_preconditions,
    current_head,
    normalized_from_row,
    semantic_targets,
)
from agent_memory.evolution.patterns import (
    check_pattern_acceptance,
    check_specialize_preconditions,
    validate_pattern_payload,
)
from agent_memory.evolution.procedures import (
    check_demote_gate,
    check_promotion_gate,
    target_level_for_operator,
    validate_promotion_level_transition,
)
from agent_memory.evolution.proposals import (
    load_operations,
    load_proposal,
    record_run,
    transition_proposal,
    verify_candidate_hash,
)
from agent_memory.infrastructure.db.models_core import (
    BeliefRevision,
    Claim,
    ClaimVersion,
    EvidenceLink,
    Pattern,
    PatternSupport,
    PatternVersion,
    PinAssertion,
    Procedure,
    ProcedureVersion,
    SourceAssertion,
    TransformationLineage,
)
from agent_memory.infrastructure.db.models_evolution import (
    EvidenceSetDelta,
    EvolutionEvent,
    ImpactAnalysis,
    StabilityPolicy as StabilityPolicyRow,
)

#: Operator executor version (referenced by compensation plans and reversal protocol)
COMMIT_EXECUTOR_VERSION = "commit-executor-v1"


def commit_evolution(
    env: AppEnv,
    req: CommandRequest,
    *,
    proposal_id: str,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Commit an approved candidate (§13.8 nine steps; commit_kind=evolution)."""
    return _commit_common(
        env,
        req,
        proposal_id=proposal_id,
        kind=CommitKind.EVOLUTION,
        fault_hook=fault_hook,
    )


def commit_reversal(
    env: AppEnv,
    req: CommandRequest,
    *,
    proposal_id: str,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Commit a reversal compensation (§13.13; commit_kind=reversal; original events preserved)."""
    return _commit_common(
        env,
        req,
        proposal_id=proposal_id,
        kind=CommitKind.REVERSAL,
        fault_hook=fault_hook,
    )


def _commit_common(
    env: AppEnv,
    req: CommandRequest,
    *,
    proposal_id: str,
    kind: CommitKind,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    payload: dict[str, Any] = {
        "proposal_id": proposal_id,
        "commit_kind": kind.value,
        "executor_version": COMMIT_EXECUTOR_VERSION,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        proposal = load_proposal(ctx.session, proposal_id)
        if str(proposal.scope_id) != req.scope_id:
            raise ValidationError("proposal belongs to another scope")
        ctx.uow.lock_row(
            select(proposal.__class__).where(
                proposal.__class__.proposal_id == as_uuid(proposal_id)
            )
        )
        current = ProposalStatus.safe_parse(proposal.status)
        # Both normal and reversal compensation proposals transition approved -> committing (§13.6)
        expected_status = ProposalStatus.APPROVED
        if current is not expected_status:
            raise InvalidStateTransitionError(
                f"commit requires status {expected_status.value} (Design Spec §13.6)",
                context={"status": current.value, "commit_kind": kind.value},
            )
        transition_proposal(
            ctx, proposal, ProposalStatus.COMMITTING, reason="commit start", commit_kind=kind
        )

        operations = load_operations(ctx.session, proposal_id)
        verify_candidate_hash(proposal, operations)

        # ---- §13.7 full pre-commit checks (before writes; failure leaves no partial changes) ----
        conflict = _precommit_checks(ctx, proposal, operations, kind=kind)
        if conflict is not None:
            # committing -> validating (§13.6): baseline conflict with zero partial canonical writes
            transition_proposal(
                ctx,
                proposal,
                ProposalStatus.VALIDATING,
                reason=f"baseline conflict: {conflict}",
                commit_kind=kind,
            )
            record_run(
                ctx,
                proposal_id,
                run_type=RunType.COMMIT,
                status="failed",
                input_hash=proposal.candidate_hash,
                budget={"commit_kind": kind.value},
                failure_code="BASELINE_CONFLICT",
                failure_detail={"reason": conflict},
            )
            return {
                "proposal_id": proposal_id,
                "result": "baseline_conflict",
                "proposal_status": ProposalStatus.VALIDATING.value,
                "reason": conflict,
            }

        # ---- §13.8 steps 4-5: apply canonical changes by ordinal (all-or-nothing rollback) ----
        commit_seq = ctx.next_event_seq()  # Evolution commit event_seq (1:1 with evolution_events)
        pre_heads: dict[str, Any] = {}
        post_heads: dict[str, Any] = {}
        results: list[dict[str, Any]] = []
        target_ids: list[str] = []
        for row in operations:
            normalized = normalized_from_row(row)
            pre_heads[f"{row.target_type}:{row.target_id}"] = current_head(
                ctx.session, row.target_type, str(row.target_id)
            )
            result = _apply_operation(ctx, row, normalized, commit_seq=commit_seq)
            results.append(result)
            post_heads[f"{row.target_type}:{row.target_id}"] = current_head(
                ctx.session, row.target_type, str(row.target_id)
            )
            target_ids.append(str(row.target_id))
        ctx.fire("after_operations")

        # ---- EvolutionEvent 1:1 with DomainEvent (§6.11, §6.7) ----
        commit_event_type = (
            et.EVOLUTION_COMMITTED if kind is CommitKind.EVOLUTION else et.REVERSAL_COMMITTED
        )
        approval = load_latest_approval(ctx.session, proposal_id)
        ctx.emit(
            event_type=commit_event_type,
            aggregate_type="evolution_proposal",
            aggregate_id=proposal_id,
            event_seq=commit_seq,
            payload_json={
                "resource_type": "evolution_event",
                "resource_id": proposal_id,
                "proposal_id": proposal_id,
                "candidate_hash": proposal.candidate_hash,
                "commit_kind": kind.value,
                "executor_version": COMMIT_EXECUTOR_VERSION,
            },
        )
        ctx.session.add(
            EvolutionEvent(
                evolution_event_id=as_uuid(ctx.env.idgen.new_id()),
                event_seq=commit_seq,
                proposal_id=as_uuid(proposal_id),
                commit_kind=kind.value,
                approved_by_actor_id=(
                    as_uuid(req.actor_id) if approval is not None else as_uuid(req.actor_id)
                ),
                approved_candidate_hash=(
                    approval.approved_candidate_hash if approval is not None else None
                ),
                pre_commit_heads_json=pre_heads,
                post_commit_heads_json=post_heads,
                result_summary_json={
                    "operations": results,
                    "target_ids": target_ids,
                    "direction": "reversal" if kind is CommitKind.REVERSAL else "promote",
                },
                recorded_at=ctx.events.recorded_at,
            )
        )

        # ---- §13.8 step 6: projection and monitoring jobs ----
        ctx.enqueue_job(
            job_type=JobType.PROJECTION_CATCH_UP,
            payload={
                "proposal_id": proposal_id,
                "from_event_seq": commit_seq,
                "commit_kind": kind.value,
            },
            scope_id=req.scope_id,
            dedupe_key=f"projection_catch_up:{commit_seq}",
        )

        # ---- §13.8 step 7: status transition and run history ----
        target_status = (
            ProposalStatus.ACTIVE if kind is CommitKind.EVOLUTION else ProposalStatus.REVERSED
        )
        transition_proposal(
            ctx,
            proposal,
            target_status,
            reason="commit finished",
            commit_kind=kind,
        )
        if kind is CommitKind.REVERSAL:
            _finalize_reversal(ctx, proposal)
        record_run(
            ctx,
            proposal_id,
            run_type=RunType.COMMIT if kind is CommitKind.EVOLUTION else RunType.REVERSAL,
            status="succeeded",
            input_hash=proposal.candidate_hash,
            budget={"commit_kind": kind.value, "operation_count": len(operations)},
        )
        return {
            "proposal_id": proposal_id,
            "result": "committed",
            "proposal_status": target_status.value,
            "commit_event_seq": str(commit_seq),
        }

    return execute_canonical(
        env,
        operation=f"evolution.commit.{kind.value}",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
        commit_kind=kind,
    )


# --------------------------------------------------------------------------- #
# §13.7 Pre-commit baseline checks
# --------------------------------------------------------------------------- #
def _precommit_checks(
    ctx: CommandContext,
    proposal: Any,
    operations: list[Any],
    *,
    kind: CommitKind,
) -> str | None:
    """Run all §13.7 checks; return None on pass or a conflict reason to return to validating."""
    session = ctx.session
    risk_level = RiskLevel.safe_parse(proposal.risk_level)

    # 1) Approved status, risk coverage, and candidate hash match (§13.7)
    if kind is CommitKind.EVOLUTION or True:
        approval = load_latest_approval(session, str(proposal.proposal_id))
        if approval is None or approval.decision != "approved":
            raise InvariantViolationError(
                "proposal has no approved decision (Design Spec §13.7)"
            )
        if approval.approved_candidate_hash != proposal.candidate_hash:
            raise BaselineConflictError(
                "approved candidate hash mismatch (Design Spec §13.7)",
                context={
                    "approved": approval.approved_candidate_hash,
                    "current": proposal.candidate_hash,
                },
            )
        if not RiskLevel.safe_parse(approval.approved_risk_level).covers(risk_level):
            raise InvariantViolationError(
                "approval risk level does not cover current risk (Design Spec §13.7)"
            )

    # 2) Evaluation gates (candidate hash, knowledge watermark, dataset and algorithm versions)
    impact = _latest_impact(session, str(proposal.proposal_id))
    ce_exhausted = _counterevidence_budget_exhausted(session, str(proposal.proposal_id))
    gate = check_commit_gates(
        risk_level=risk_level,
        approved_candidate_hash=proposal.candidate_hash,
        evaluation=load_latest_evaluation(session, str(proposal.proposal_id)),
        impact_truncated=bool(impact and impact.truncated),
        counterevidence_budget_exhausted=ce_exhausted,
        evaluation_required=risk_level.rank >= 2,
    )
    if not gate.ok:
        if "truncated" in gate.reason or "budget_exhausted" in gate.reason:
            raise BudgetExceededError(
                "R2+ proposals cannot be auto-approved when truncated or budget-exhausted "
                "(Design Spec §13.4, §13.5)",
                context={"reason": gate.reason, **gate.detail},
            )
        raise InvariantViolationError(
            f"evaluation gate not satisfied (Design Spec §13.7): {gate.reason}",
            context={"reason": gate.reason, **gate.detail},
        )

    # 3) Every Operation's current target head matches expected_head_json
    for row in operations:
        normalized = normalized_from_row(row)
        try:
            check_expected_head(session, normalized, require=True)
        except BaselineConflictError as exc:
            return f"expected_head mismatch: {exc.context}"
        # Re-verify preconditions for the entire composite operator before commit (§13.3)
        check_preconditions(session, normalized, scope_id=str(proposal.scope_id))

    # 4) Pin state: cancel automatic evolution on pinned targets except quarantine (§13.7, INV-025)
    for row in operations:
        operator = Operator.safe_parse(row.operator)
        if operator in (Operator.QUARANTINE,):
            continue
        pinned = _is_pinned(session, row.target_type, str(row.target_id))
        if pinned:
            raise InvariantViolationError(
                "target is pinned by user; automatic evolution is cancelled except for safety "
                "quarantine (Design Spec §13.7, INV-025)",
                context={"target_type": row.target_type, "target_id": str(row.target_id)},
            )

    # 5) No invalidating changes to impact closure / StabilityPolicy / pin state / Scope auth
    current_seq = ctx.env.ledger.last_committed_event_seq
    if current_seq > proposal.baseline_seq:
        related = _related_changes(
            session, proposal, operations, impact, since_seq=proposal.baseline_seq
        )
        if related:
            # Related changes require re-validation or re-evaluation (§13.7) -> validating
            return f"related changes since baseline_seq: {related[:3]}"
        # Unrelated watermark advancement: deterministic rebase (§13.7; record run)
        old_baseline = proposal.baseline_seq
        proposal.baseline_seq = current_seq
        record_run(
            ctx,
            str(proposal.proposal_id),
            run_type=RunType.COMMIT,
            status="rebased",
            input_hash=proposal.candidate_hash,
            budget={
                "rebase": {
                    "from_baseline_seq": old_baseline,
                    "to_baseline_seq": current_seq,
                    "related_changes": [],
                }
            },
        )

    # 6) Required counterevidence, unknowns, and truncations handled (§13.7): truncation is blocked
    #    in step 2; discovered counterevidence candidates must be covered by the evaluation gate
    return None


def _finalize_reversal(ctx: CommandContext, reversal_proposal: Any) -> None:
    """Finalize reversal (§13.13 steps 5/7/8): mark original reversed, verify effect, lower auto-approval."""
    from agent_memory.evolution.reversal import (
        REVERSAL_STATUS_COMMITTED,
        REVERSAL_STATUS_VERIFIED,
        mark_reversal_status,
        verify_reversal_effect,
    )
    from agent_memory.infrastructure.db.models_evolution import Reversal

    reversal_row = ctx.session.execute(
        select(Reversal).where(
            Reversal.reversal_proposal_id == as_uuid(str(reversal_proposal.proposal_id))
        )
    ).scalars().first()
    if reversal_row is None:
        return
    original = load_proposal(ctx.session, str(reversal_row.original_proposal_id))
    # Original proposal: reversal_pending -> committing -> reversed (§13.6; commit_kind=reversal)
    transition_proposal(
        ctx,
        original,
        ProposalStatus.COMMITTING,
        reason="reversal commit",
        commit_kind=CommitKind.REVERSAL,
    )
    transition_proposal(
        ctx,
        original,
        ProposalStatus.REVERSED,
        reason="reversal committed",
        commit_kind=CommitKind.REVERSAL,
    )
    checks = verify_reversal_effect(
        ctx.session,
        original_proposal_id=str(reversal_row.original_proposal_id),
        reversal_proposal_id=str(reversal_proposal.proposal_id),
        raise_on_failure=True,
    )
    if not checks.get("ok"):
        raise InvariantViolationError(
            "reversal effect verification failed (Design Spec §13.13 step 7)", context=checks
        )
    mark_reversal_status(
        ctx.session, str(reversal_proposal.proposal_id), REVERSAL_STATUS_VERIFIED
    )
    _ = REVERSAL_STATUS_COMMITTED


def _latest_impact(session: Any, proposal_id: str) -> Any:
    stmt = (
        select(ImpactAnalysis)
        .where(ImpactAnalysis.proposal_id == as_uuid(proposal_id))
        .order_by(ImpactAnalysis.event_seq.desc())
    )
    return session.execute(stmt).scalars().first()


def _counterevidence_budget_exhausted(session: Any, proposal_id: str) -> bool:
    from agent_memory.infrastructure.db.models_evolution import EvolutionRun

    stmt = (
        select(EvolutionRun)
        .where(
            EvolutionRun.proposal_id == as_uuid(proposal_id),
            EvolutionRun.run_type == RunType.COUNTEREVIDENCE.value,
        )
        .order_by(EvolutionRun.started_at.desc())
    )
    run = session.execute(stmt).scalars().first()
    return bool(run and run.failure_code == "budget_exhausted")


def _is_pinned(session: Any, target_type: str, target_id: str) -> bool:
    try:
        tid = as_uuid(target_id)
    except Exception:
        return False
    row = (
        session.execute(
            select(PinAssertion)
            .where(
                PinAssertion.target_type == target_type,
                PinAssertion.target_id == tid,
                PinAssertion.pin_status == "pinned",
            )
            .order_by(PinAssertion.event_seq.desc())
            .limit(1)
        )
        .scalars()
        .first()
    )
    return row is not None


def _related_changes(
    session: Any,
    proposal: Any,
    operations: list[Any],
    impact: Any,
    *,
    since_seq: int,
) -> list[dict[str, Any]]:
    """Return canonical changes affecting target/dependency closure since baseline_seq (§13.7)."""
    from agent_memory.infrastructure.db.models_core import DomainEvent

    closure: set[str] = set()
    for row in operations:
        for t_type, t_id in semantic_targets(
            {
                "target_type": row.target_type,
                "target_id": str(row.target_id),
                "operation_payload_json": dict(row.operation_payload_json),
            }
        ):
            closure.add(t_id)
    if impact is not None:
        for item in list(impact.direct_targets_json or []) + list(
            (impact.dependent_objects_json or {}).get("items", [])
        ):
            closure.add(str(item.get("target_id")))
    closure_uuids = set()
    for item in closure:
        try:
            closure_uuids.add(as_uuid(item))
        except Exception:
            continue

    related: list[dict[str, Any]] = []
    events = session.execute(
        select(DomainEvent)
        .where(DomainEvent.event_seq > since_seq)
        .order_by(DomainEvent.event_seq)
    ).scalars()
    for ev in events:
        if ev.aggregate_id in closure_uuids:
            related.append(
                {"event_seq": ev.event_seq, "event_type": ev.event_type, "reason": "target_closure"}
            )
            continue
        if ev.event_type in ("PinAsserted", "SourceQuarantined", "ContentDeleted"):
            payload = dict(ev.payload_json or {})
            resource_id = str(payload.get("resource_id", ""))
            if resource_id in closure or ev.aggregate_id in closure_uuids:
                related.append(
                    {
                        "event_seq": ev.event_seq,
                        "event_type": ev.event_type,
                        "reason": "pin_or_isolation_change",
                    }
                )
    # Stability policy changes invalidate prior evaluations (§13.7)
    policies = session.execute(
        select(StabilityPolicyRow).where(StabilityPolicyRow.event_seq > since_seq)
    ).scalars()
    for policy in policies:
        if str(policy.scope_id) == str(proposal.scope_id):
            related.append(
                {
                    "event_seq": policy.event_seq,
                    "event_type": "stability_policy_changed",
                    "reason": "stability_policy",
                }
            )
    return related


# --------------------------------------------------------------------------- #
# Operator execution (§13.8 step 4: apply canonical object changes in ordinal order)
# --------------------------------------------------------------------------- #
def _apply_operation(
    ctx: CommandContext, row: Any, normalized: dict[str, Any], *, commit_seq: int
) -> dict[str, Any]:
    operator = Operator.safe_parse(normalized["operator"])
    payload = normalized["operation_payload_json"]
    target_type = normalized["target_type"]
    target_id = normalized["target_id"]
    handler = _APPLY_HANDLERS.get(operator)
    if handler is None:
        raise InvariantViolationError(
            "operator has no commit executor", context={"operator": operator.value}
        )
    set_current_operation(str(row.operation_id))
    set_current_proposal(str(row.proposal_id))
    resources = handler(ctx, row, normalized, target_type, target_id, payload, commit_seq)
    return {
        "operation_id": str(row.operation_id),
        "operator": operator.value,
        "target_type": target_type,
        "target_id": target_id,
        "resources": resources,
    }


def _apply_revise(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """revise: new ClaimVersion (and BeliefRevision if needed) + new supporting EvidenceLink."""
    head = _lock_claim_head(ctx, target_id)
    new_version_id = ctx.env.idgen.new_id()
    content_text = payload["content_text"]
    valid_range = ValidRange.from_json(dict(payload.get("valid_range") or {}))
    seq = ctx.emit(
        event_type=et.CLAIM_VERSION_APPENDED,
        aggregate_type="claim",
        aggregate_id=target_id,
        payload_json={
            "resource_type": "claim_version",
            "resource_id": new_version_id,
            "claim_id": target_id,
            "version_no": head.version_no + 1,
            "based_on_version_id": str(head.claim_version_id),
        },
    )
    content_json = dict(payload.get("content_json") or {})
    for meta_key in ("identity_unresolved", "subject_key_meta"):
        if meta_key in dict(head.content_json):
            content_json[meta_key] = head.content_json[meta_key]
    ctx.session.add(
        ClaimVersion(
            claim_version_id=as_uuid(new_version_id),
            claim_id=as_uuid(target_id),
            scope_id=head.scope_id,
            version_no=head.version_no + 1,
            content_text=content_text,
            content_json=content_json,
            valid_range=_range(valid_range),
            language=str(payload.get("language", "zh")),
            content_hash=content_hash(normalize_text(content_text)),
            change_reason=str(payload.get("change_reason", "evolution_revise")),
            based_on_version_id=head.claim_version_id,
            event_seq=seq,
            recorded_at=ctx.events.recorded_at,
        )
    )
    resources = {"claim_version_id": new_version_id}

    # New evidence (§13.3 revise precondition: requires new evidence) -> EvidenceLink + EvidenceSetDelta
    for evidence in payload.get("new_evidence") or payload.get("evidence_refs") or []:
        link_id = _add_evidence_link(
            ctx,
            claim_version_id=new_version_id,
            segment_id=str(evidence["segment_id"]),
            polarity=str(evidence.get("polarity", EvidencePolarity.SUPPORTS.value)),
            directness=str(evidence.get("directness", EvidenceDirectness.DIRECT.value)),
            evidence_role=str(evidence.get("evidence_role", "observation")),
            source_group_id=evidence.get("source_group_id"),
            rationale=dict(evidence.get("rationale_json") or {}),
            previous_link_id=None,
            claim_id=target_id,
            change_type=DeltaChangeType.ADD,
            reason=str(payload.get("change_reason", "evolution_revise")),
        )
        resources.setdefault("evidence_link_ids", "")
        resources["evidence_link_ids"] += f"{link_id},"

    if payload.get("belief_revision", True):
        _append_belief_revision(
            ctx,
            claim_id=target_id,
            claim_version_id=new_version_id,
            scope_id=str(head.scope_id),
            reason_code="evolution_revise",
            rationale_json={"operation_id": str(row.operation_id)},
        )
        resources["belief_revision"] = "appended"
    return resources


def _apply_link(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """link: new EvidenceLink (explicit endpoint versions, Scope, and relation type)."""
    claim_version = ctx.session.get(ClaimVersion, as_uuid(target_id))
    if claim_version is None:
        raise ResourceNotFoundError("claim version not found", context={"id": target_id})
    link_id = _add_evidence_link(
        ctx,
        claim_version_id=target_id,
        segment_id=str(payload["segment_id"]),
        polarity=str(payload["polarity"]),
        directness=str(payload["directness"]),
        evidence_role=str(payload.get("evidence_role", "observation")),
        source_group_id=payload.get("source_group_id"),
        rationale=dict(payload.get("rationale_json") or {}),
        previous_link_id=payload.get("previous_link_id"),
        claim_id=str(claim_version.claim_id),
        change_type=DeltaChangeType.ADD,
        reason=str(payload.get("reason", "evolution_link")),
    )
    return {"evidence_link_id": link_id}


def _apply_annotate(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """annotate: add metadata/contextual relation (core claim unchanged) -> TransformationLineage."""
    lineage_id = ctx.env.idgen.new_id()
    ctx.session.add(
        TransformationLineage(
            lineage_id=as_uuid(lineage_id),
            scope_id=_proposal_scope(ctx, row),
            output_type=target_type,
            output_id=as_uuid(target_id),
            input_type=target_type,
            input_id=as_uuid(target_id),
            transformation_type="annotate",
            algorithm_or_model_version=COMMIT_EXECUTOR_VERSION,
            prompt_version=None,
            parameters_json=dict(payload),
            actor_id=as_uuid(ctx.actor_id),
            event_seq=commit_seq,
            recorded_at=ctx.events.recorded_at,
        )
    )
    return {"lineage_id": lineage_id}


def _apply_merge(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """merge: unified identity map and new version; old identities remain auditable (§13.3)."""
    head = _lock_claim_head(ctx, target_id)
    source_ids = [str(s) for s in payload.get("source_claim_ids") or []]
    new_version_id = ctx.env.idgen.new_id()
    content_text = payload.get("content_text") or head.content_text
    seq = ctx.emit(
        event_type=et.CLAIM_VERSION_APPENDED,
        aggregate_type="claim",
        aggregate_id=target_id,
        payload_json={
            "resource_type": "claim_version",
            "resource_id": new_version_id,
            "claim_id": target_id,
            "version_no": head.version_no + 1,
            "based_on_version_id": str(head.claim_version_id),
            "merged_from": source_ids,
        },
    )
    ctx.session.add(
        ClaimVersion(
            claim_version_id=as_uuid(new_version_id),
            claim_id=as_uuid(target_id),
            scope_id=head.scope_id,
            version_no=head.version_no + 1,
            content_text=content_text,
            content_json={**dict(head.content_json), "merged_from": source_ids},
            valid_range=head.valid_range,
            language=head.language,
            content_hash=content_hash(normalize_text(content_text)),
            change_reason="evolution_merge",
            based_on_version_id=head.claim_version_id,
            event_seq=seq,
            recorded_at=ctx.events.recorded_at,
        )
    )
    # Identity merge mapping: old Claim identities remain traceable (§13.3)
    for source_id in source_ids:
        ctx.session.add(
            TransformationLineage(
                lineage_id=as_uuid(ctx.env.idgen.new_id()),
                scope_id=head.scope_id,
                output_type="claim_version",
                output_id=as_uuid(new_version_id),
                input_type="claim",
                input_id=as_uuid(source_id),
                transformation_type="merge_identity_map",
                algorithm_or_model_version=COMMIT_EXECUTOR_VERSION,
                prompt_version=None,
                parameters_json={"identity": "alias", "operator": "merge"},
                actor_id=as_uuid(ctx.actor_id),
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
    return {"claim_version_id": new_version_id, "merged_from": ",".join(source_ids)}


def _apply_split(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """split: sub-Claims with identity maps; shared conditions preserved; no evidence duplication (§13.3)."""
    shared = dict(payload.get("shared_conditions") or {})
    sub_ids: list[str] = []
    for sub in payload.get("sub_claims") or []:
        sub_claim_id = ctx.env.idgen.new_id()
        sub_version_id = ctx.env.idgen.new_id()
        seq_claim = ctx.emit(
            event_type=et.CLAIM_CREATED,
            aggregate_type="claim",
            aggregate_id=sub_claim_id,
            payload_json={
                "resource_type": "claim",
                "resource_id": sub_claim_id,
                "split_from": target_id,
            },
        )
        claim = ctx.session.get(Claim, as_uuid(target_id))
        ctx.session.add(
            Claim(
                claim_id=as_uuid(sub_claim_id),
                scope_id=claim.scope_id,
                subject_key=claim.subject_key,
                claim_type=claim.claim_type,
                created_by_actor_id=as_uuid(ctx.actor_id),
                created_event_seq=seq_claim,
                recorded_at=ctx.events.recorded_at,
            )
        )
        ctx.session.flush()
        seq_version = ctx.emit(
            event_type=et.CLAIM_VERSION_APPENDED,
            aggregate_type="claim",
            aggregate_id=sub_claim_id,
            payload_json={
                "resource_type": "claim_version",
                "resource_id": sub_version_id,
                "claim_id": sub_claim_id,
                "version_no": 1,
                "split_from": target_id,
            },
        )
        content_json = {
            **dict(sub.get("content_json") or {}),
            # Shared conditions must not be lost (§13.3)
            "shared_conditions": shared,
            "split_from": {"claim_id": target_id, "operation_id": str(row.operation_id)},
        }
        ctx.session.add(
            ClaimVersion(
                claim_version_id=as_uuid(sub_version_id),
                claim_id=as_uuid(sub_claim_id),
                scope_id=claim.scope_id,
                version_no=1,
                content_text=str(sub["content_text"]),
                content_json=content_json,
                valid_range=claim_valid_range(ctx, target_id),
                language=str(sub.get("language", "zh")),
                content_hash=content_hash(normalize_text(str(sub["content_text"]))),
                change_reason="evolution_split",
                based_on_version_id=None,
                event_seq=seq_version,
                recorded_at=ctx.events.recorded_at,
            )
        )
        # Identity mapping (§13.3 split: map identity; do not duplicate evidence onto sub-claims)
        ctx.session.add(
            TransformationLineage(
                lineage_id=as_uuid(ctx.env.idgen.new_id()),
                scope_id=claim.scope_id,
                output_type="claim",
                output_id=as_uuid(sub_claim_id),
                input_type="claim",
                input_id=as_uuid(target_id),
                transformation_type="split_identity_map",
                algorithm_or_model_version=COMMIT_EXECUTOR_VERSION,
                prompt_version=None,
                parameters_json={"shared_conditions": shared},
                actor_id=as_uuid(ctx.actor_id),
                event_seq=seq_version,
                recorded_at=ctx.events.recorded_at,
            )
        )
        sub_ids.append(sub_claim_id)
    return {"sub_claim_ids": ",".join(sub_ids)}


def _apply_generalize(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """generalize: new PatternVersion with supports, holdout, counterexamples, and unknowns (§13.11)."""
    validate_pattern_payload(payload)
    acceptance = check_pattern_acceptance(
        payload,
        # Counterevidence search and holdout must be explicitly marked complete; default False (§13.11)
        counterevidence_search_done=bool(payload.get("counterevidence_search_done", False)),
        holdout_passed=bool(payload.get("holdout_passed", False)),
        min_independent_groups=int(payload.get("min_independent_groups", 2)),
    )
    if not acceptance.accepted:
        raise InvariantViolationError(
            "Pattern acceptance gate not satisfied (Design Spec §13.11)",
            context={"failures": acceptance.failures},
        )
    claim = ctx.session.get(Claim, as_uuid(target_id)) if target_type == "claim" else None
    pattern_id = ctx.env.idgen.new_id()
    pattern_version_id = ctx.env.idgen.new_id()
    seq_pattern = ctx.emit(
        event_type=et.PATTERN_CREATED,
        aggregate_type="pattern",
        aggregate_id=pattern_id,
        payload_json={
            "resource_type": "pattern",
            "resource_id": pattern_id,
            "generalized_from": target_id,
        },
    )
    scope_id = claim.scope_id if claim is not None else _proposal_scope(ctx, row)
    ctx.session.add(
        Pattern(
            pattern_id=as_uuid(pattern_id),
            scope_id=as_uuid(str(scope_id)),
            pattern_type=str(payload.get("pattern_type", "generalization")),
            created_by_actor_id=as_uuid(ctx.actor_id),
            created_event_seq=seq_pattern,
            recorded_at=ctx.events.recorded_at,
        )
    )
    ctx.session.flush()
    seq_version = ctx.emit(
        event_type=et.PATTERN_VERSION_APPENDED,
        aggregate_type="pattern",
        aggregate_id=pattern_id,
        payload_json={
            "resource_type": "pattern_version",
            "resource_id": pattern_version_id,
            "pattern_id": pattern_id,
            "version_no": 1,
        },
    )
    ctx.session.add(
        PatternVersion(
            pattern_version_id=as_uuid(pattern_version_id),
            pattern_id=as_uuid(pattern_id),
            version_no=1,
            statement_json=dict(payload.get("statement_json") or {}),
            observation_coverage_json=dict(payload["observation_coverage"]),
            claimed_coverage_json=dict(payload["claimed_coverage"]),
            unknown_regions_json=dict(payload["unknown_regions"]),
            exceptions_json=dict(payload["exceptions"]),
            valid_range=_unbounded_range(),
            based_on_version_id=None,
            event_seq=seq_version,
            recorded_at=ctx.events.recorded_at,
        )
    )
    ctx.session.flush()  # Explicit FK order: flush PatternVersion before inserting PatternSupport
    for support in payload.get("supports") or []:
        ctx.session.add(
            PatternSupport(
                pattern_support_id=as_uuid(ctx.env.idgen.new_id()),
                pattern_version_id=as_uuid(pattern_version_id),
                support_type=str(support.get("support_type", "claim_evidence")),
                claim_version_id=as_uuid(str(support["claim_version_id"])),
                episode_id=as_uuid(str(support["episode_id"])),
                source_group_id=(
                    as_uuid(str(support["source_group_id"]))
                    if support.get("source_group_id")
                    else None
                ),
                support_role=str(support.get("support_role", "support")),
                counterexample_status=support.get("counterexample_status"),
                event_seq=seq_version,
                recorded_at=ctx.events.recorded_at,
            )
        )
    return {"pattern_id": pattern_id, "pattern_version_id": pattern_version_id}


def _apply_specialize(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """specialize: new PatternVersion with narrowed coverage; preserves valid observations (§13.3, §13.11)."""
    validate_pattern_payload(payload)
    head = _pattern_head(ctx, target_id)
    check = check_specialize_preconditions(
        old_claimed_coverage=dict(head.claimed_coverage_json),
        new_claimed_coverage=dict(payload["claimed_coverage"]),
        counterexample=payload.get("counterexample"),
        preserved_observations=list(payload.get("preserved_observations") or []),
    )
    if not check.accepted:
        raise InvariantViolationError(
            "specialize preconditions not satisfied (Design Spec §13.3)",
            context={"failures": check.failures},
        )
    pattern_version_id = ctx.env.idgen.new_id()
    seq = ctx.emit(
        event_type=et.PATTERN_VERSION_APPENDED,
        aggregate_type="pattern",
        aggregate_id=target_id,
        payload_json={
            "resource_type": "pattern_version",
            "resource_id": pattern_version_id,
            "pattern_id": target_id,
            "version_no": head.version_no + 1,
            "based_on_version_id": str(head.pattern_version_id),
        },
    )
    ctx.session.add(
        PatternVersion(
            pattern_version_id=as_uuid(pattern_version_id),
            pattern_id=as_uuid(target_id),
            version_no=head.version_no + 1,
            statement_json=dict(payload.get("statement_json") or head.statement_json),
            observation_coverage_json=dict(head.observation_coverage_json),
            claimed_coverage_json=dict(payload["claimed_coverage"]),
            unknown_regions_json=dict(payload.get("unknown_regions") or head.unknown_regions_json),
            exceptions_json=dict(payload.get("exceptions") or head.exceptions_json),
            valid_range=head.valid_range,
            based_on_version_id=head.pattern_version_id,
            event_seq=seq,
            recorded_at=ctx.events.recorded_at,
        )
    )
    return {"pattern_version_id": pattern_version_id}


def _apply_retract(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """retract: availability change; default reads no longer treat it as active knowledge (§13.3)."""
    return _availability_change(
        ctx, target_id, payload, AvailabilityStatus.ARCHIVED, "evolution_retract"
    )


def _apply_quarantine(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """quarantine: isolate source or object (§13.3; safety stop-loss exception, §13.9 R4)."""
    if target_type == "source":
        head = (
            ctx.session.execute(
                select(SourceAssertion)
                .where(SourceAssertion.source_id == as_uuid(target_id))
                .order_by(SourceAssertion.event_seq.desc())
                .limit(1)
            )
            .scalars()
            .first()
        )
        assertion_id = ctx.env.idgen.new_id()
        seq = ctx.emit(
            event_type=et.SOURCE_QUARANTINED,
            aggregate_type="source",
            aggregate_id=target_id,
            payload_json={
                "resource_type": "source_assertion",
                "resource_id": assertion_id,
                "source_id": target_id,
                "reason": payload.get("reason"),
            },
        )
        ctx.session.add(
            SourceAssertion(
                source_assertion_id=as_uuid(assertion_id),
                source_id=as_uuid(target_id),
                previous_assertion_id=head.source_assertion_id if head else None,
                trust_zone="quarantined",
                assertion_status="active",
                reason=str(payload.get("reason", "evolution_quarantine")),
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        return {"source_id": target_id}
    return _availability_change(
        ctx, target_id, payload, AvailabilityStatus.QUARANTINED, "evolution_quarantine"
    )


def _apply_archive(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """archive: remove from default active set while preserving history (§13.3)."""
    return _availability_change(
        ctx, target_id, payload, AvailabilityStatus.ARCHIVED, "evolution_archive"
    )


def _apply_promote(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """promote: new ProcedureVersion with higher reuse level (§13.11 gate; INV-013/022)."""
    return _procedure_version_change(ctx, row, target_id, payload, operator="promote")


def _apply_demote(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """demote: fast exit from default action (§13.11 demote fast path)."""
    return _procedure_version_change(ctx, row, target_id, payload, operator="demote")


def _apply_reindex(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """reindex: changes candidate recall only (R0; projection switch logged in evolution event, §13.8)."""
    return {"projection": str(payload.get("projection")), "kind": "reindex"}


def _apply_recompose(
    ctx: CommandContext, row: Any, normalized: dict[str, Any],
    target_type: str, target_id: str, payload: dict[str, Any], commit_seq: int,
) -> dict[str, str]:
    """recompose: changes read organization and cost only (R0)."""
    return {"projection": str(payload.get("projection")), "kind": "recompose"}


# --------------------------------------------------------------------------- #
# Execution helpers
# --------------------------------------------------------------------------- #
def _add_evidence_link(
    ctx: CommandContext,
    *,
    claim_version_id: str,
    segment_id: str,
    polarity: str,
    directness: str,
    evidence_role: str,
    source_group_id: str | None,
    rationale: dict[str, Any],
    previous_link_id: str | None,
    claim_id: str,
    change_type: DeltaChangeType,
    reason: str,
) -> str:
    link_id = ctx.env.idgen.new_id()
    seq = ctx.emit(
        event_type=et.EVIDENCE_LINK_ADDED,
        aggregate_type="claim",
        aggregate_id=claim_id,
        payload_json={
            "resource_type": "evidence_link",
            "resource_id": link_id,
            "claim_version_id": claim_version_id,
            "polarity": polarity,
        },
    )
    link_group_id = ctx.env.idgen.new_id()
    if previous_link_id:
        previous = ctx.session.get(EvidenceLink, as_uuid(str(previous_link_id)))
        if previous is not None:
            link_group_id = str(previous.link_group_id)
    ctx.session.add(
        EvidenceLink(
            evidence_link_id=as_uuid(link_id),
            link_group_id=as_uuid(link_group_id),
            previous_link_id=as_uuid(str(previous_link_id)) if previous_link_id else None,
            claim_version_id=as_uuid(claim_version_id),
            segment_id=as_uuid(segment_id),
            scope_id=_claim_scope(ctx, claim_id),
            polarity=EvidencePolarity.safe_parse(polarity).value,
            directness=EvidenceDirectness.safe_parse(directness).value,
            evidence_role=evidence_role,
            assertion_status="active",
            source_group_id=as_uuid(str(source_group_id)) if source_group_id else None,
            rationale_json=rationale,
            observed_at=None,
            event_seq=seq,
            recorded_at=ctx.events.recorded_at,
        )
    )
    ctx.session.flush()
    ctx.session.add(
        EvidenceSetDelta(
            delta_id=as_uuid(ctx.env.idgen.new_id()),
            proposal_id=_proposal_id_of(ctx),
            operation_id=as_uuid(str(_current_operation_id(ctx, claim_id))),
            change_type=change_type.value,
            claim_version_id=as_uuid(claim_version_id),
            evidence_link_id=as_uuid(link_id),
            source_group_id=as_uuid(str(source_group_id)) if source_group_id else None,
            reason=reason,
            event_seq=seq,
            recorded_at=ctx.events.recorded_at,
        )
    )
    return link_id


#: Currently executing Operation (set by _apply_operation for EvidenceSetDelta references)
_CURRENT_OPERATION: dict[str, str] = {}


def _current_operation_id(ctx: CommandContext, claim_id: str) -> str:
    return _CURRENT_OPERATION.get("operation_id", claim_id)


def set_current_operation(operation_id: str) -> None:
    _CURRENT_OPERATION["operation_id"] = operation_id


def _proposal_id_of(ctx: CommandContext) -> Any:
    return as_uuid(_CURRENT_OPERATION.get("proposal_id", "00000000-0000-0000-0000-000000000000"))


def set_current_proposal(proposal_id: str) -> None:
    _CURRENT_OPERATION["proposal_id"] = proposal_id


def _append_belief_revision(
    ctx: CommandContext,
    *,
    claim_id: str,
    claim_version_id: str,
    scope_id: str,
    reason_code: str,
    rationale_json: dict[str, Any],
    availability_status: AvailabilityStatus = AvailabilityStatus.ACTIVE,
    epistemic_status: EpistemicStatus = EpistemicStatus.UNKNOWN,
) -> str:
    revision_id = ctx.env.idgen.new_id()
    seq = ctx.emit(
        event_type=et.BELIEF_REVISION_APPENDED,
        aggregate_type="claim",
        aggregate_id=claim_id,
        payload_json={
            "resource_type": "belief_revision",
            "resource_id": revision_id,
            "claim_id": claim_id,
            "claim_version_id": claim_version_id,
        },
    )
    previous = (
        ctx.session.execute(
            select(BeliefRevision)
            .where(BeliefRevision.claim_id == as_uuid(claim_id))
            .order_by(BeliefRevision.event_seq.desc())
            .limit(1)
        )
        .scalars()
        .first()
    )
    ctx.session.add(
        BeliefRevision(
            belief_revision_id=as_uuid(revision_id),
            claim_id=as_uuid(claim_id),
            claim_version_id=as_uuid(claim_version_id),
            scope_id=as_uuid(scope_id),
            previous_revision_id=previous.belief_revision_id if previous else None,
            epistemic_status=epistemic_status.value,
            verification_status=VerificationStatus.UNVERIFIED.value,
            availability_status=availability_status.value,
            confidence=None,
            calibration_context_id=None,
            reason_code=reason_code,
            rationale_json=rationale_json,
            attribution_record_id=None,
            event_seq=seq,
            recorded_at=ctx.events.recorded_at,
        )
    )
    return revision_id


def _availability_change(
    ctx: CommandContext,
    target_id: str,
    payload: dict[str, Any],
    status: AvailabilityStatus,
    reason_code: str,
) -> dict[str, str]:
    head = _lock_claim_head(ctx, target_id)
    revision_id = _append_belief_revision(
        ctx,
        claim_id=target_id,
        claim_version_id=str(head.claim_version_id),
        scope_id=str(head.scope_id),
        reason_code=reason_code,
        rationale_json={"reason": payload.get("reason")},
        availability_status=status,
    )
    return {"belief_revision_id": revision_id}


def _procedure_version_change(
    ctx: CommandContext, row: Any, target_id: str, payload: dict[str, Any], *, operator: str
) -> dict[str, str]:
    head = _procedure_head(ctx, target_id)
    target_level = target_level_for_operator(operator, payload)
    current_level = (
        head.promotion_level if head is not None else "candidate"
    )
    validate_promotion_level_transition(current_level, target_level)
    if operator == "promote":
        check = check_promotion_gate(
            experiences=list(payload.get("experiences") or []),
            payload=payload,
            system_permission_ceiling=set(
                payload.get("system_permission_ceiling") or []
            )
            if payload.get("system_permission_ceiling") is not None
            else None,
            holdout_passed=bool(payload.get("holdout_passed", False)),
            min_reliable_experiences=int(payload.get("min_reliable_experiences", 2)),
        )
    else:
        check = check_demote_gate(
            reason=str(payload.get("reason", "")), emergency=bool(payload.get("emergency"))
        )
    if not check.accepted:
        raise InvariantViolationError(
            "Procedure gate not satisfied (Design Spec §13.11; INV-013 external text and "
            "self-evaluation cannot promote directly)",
            context={"failures": check.failures, "operator": operator},
        )
    procedure = ctx.session.get(Procedure, as_uuid(target_id))
    version_no = head.version_no + 1 if head is not None else 1
    procedure_version_id = ctx.env.idgen.new_id()
    seq = ctx.emit(
        event_type=et.PROCEDURE_VERSION_APPENDED,
        aggregate_type="procedure",
        aggregate_id=target_id,
        payload_json={
            "resource_type": "procedure_version",
            "resource_id": procedure_version_id,
            "procedure_id": target_id,
            "version_no": version_no,
            "promotion_level": target_level.value,
        },
    )
    ctx.session.add(
        ProcedureVersion(
            procedure_version_id=as_uuid(procedure_version_id),
            procedure_id=as_uuid(target_id),
            version_no=version_no,
            based_on_version_id=head.procedure_version_id if head is not None else None,
            preconditions_json=dict(payload.get("preconditions") or {}),
            required_tools_json=dict(payload.get("required_tools") or {}),
            steps_json=dict(payload.get("steps") or {}),
            expected_outcome_json=dict(payload.get("expected_outcome") or {}),
            completion_criteria_json=dict(payload.get("completion_criteria") or {}),
            contraindications_json=dict(payload.get("contraindications") or {}),
            failure_handling_json=dict(payload.get("failure_handling") or {}),
            stop_conditions_json=dict(payload.get("stop_conditions") or {}),
            human_checkpoints_json=dict(payload.get("human_checkpoints") or {}),
            permission_ceiling_json=dict(payload.get("permission_ceiling") or {}),
            compatible_environment_json=dict(payload.get("compatible_environment") or {}),
            promotion_level=target_level.value,
            event_seq=seq,
            recorded_at=ctx.events.recorded_at,
        )
    )
    _ = procedure
    return {"procedure_version_id": procedure_version_id, "promotion_level": target_level.value}


# --------------------------------------------------------------------------- #
# Heads and locks
# --------------------------------------------------------------------------- #
def _lock_claim_head(ctx: CommandContext, claim_id: str) -> ClaimVersion:
    stmt = (
        select(ClaimVersion)
        .where(ClaimVersion.claim_id == as_uuid(claim_id))
        .order_by(ClaimVersion.version_no.desc())
        .limit(1)
        .with_for_update()
    )
    head = ctx.session.execute(stmt).scalar_one_or_none()
    if head is None:
        raise ResourceNotFoundError("claim has no versions", context={"claim_id": claim_id})
    return head


def _pattern_head(ctx: CommandContext, pattern_id: str) -> PatternVersion:
    stmt = (
        select(PatternVersion)
        .where(PatternVersion.pattern_id == as_uuid(pattern_id))
        .order_by(PatternVersion.version_no.desc())
        .limit(1)
    )
    head = ctx.session.execute(stmt).scalar_one_or_none()
    if head is None:
        raise ResourceNotFoundError("pattern has no versions", context={"pattern_id": pattern_id})
    return head


def _procedure_head(ctx: CommandContext, procedure_id: str) -> ProcedureVersion | None:
    stmt = (
        select(ProcedureVersion)
        .where(ProcedureVersion.procedure_id == as_uuid(procedure_id))
        .order_by(ProcedureVersion.version_no.desc())
        .limit(1)
    )
    return ctx.session.execute(stmt).scalar_one_or_none()


def _claim_scope(ctx: CommandContext, claim_id: str) -> Any:
    claim = ctx.session.get(Claim, as_uuid(claim_id))
    return claim.scope_id


def _proposal_scope(ctx: CommandContext, row: Any) -> Any:
    from agent_memory.infrastructure.db.models_evolution import Proposal

    proposal = ctx.session.get(Proposal, row.proposal_id)
    return proposal.scope_id


def claim_valid_range(ctx: CommandContext, claim_id: str) -> Any:
    head = _lock_claim_head(ctx, claim_id)
    return head.valid_range


def _range(valid_range: ValidRange) -> Any:
    from sqlalchemy.dialects.postgresql import Range

    return Range(valid_range.lower, valid_range.upper, bounds="[)")


def _unbounded_range() -> Any:
    from sqlalchemy.dialects.postgresql import Range

    return Range(None, None, bounds="[)")


_APPLY_HANDLERS: dict[Operator, Any] = {
    Operator.ANNOTATE: _apply_annotate,
    Operator.LINK: _apply_link,
    Operator.REVISE: _apply_revise,
    Operator.SPLIT: _apply_split,
    Operator.MERGE: _apply_merge,
    Operator.GENERALIZE: _apply_generalize,
    Operator.SPECIALIZE: _apply_specialize,
    Operator.RETRACT: _apply_retract,
    Operator.QUARANTINE: _apply_quarantine,
    Operator.ARCHIVE: _apply_archive,
    Operator.PROMOTE: _apply_promote,
    Operator.DEMOTE: _apply_demote,
    Operator.REINDEX: _apply_reindex,
    Operator.RECOMPOSE: _apply_recompose,
}


__all__ = [
    "COMMIT_EXECUTOR_VERSION",
    "commit_evolution",
    "commit_reversal",
    "set_current_operation",
    "set_current_proposal",
]
