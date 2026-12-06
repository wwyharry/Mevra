"""`ProposeEvolution` and proposal lifecycle helpers (Design Spec §13.2, §13.1, §13.6, §6.11).

- Freezes trigger signals/source events, `baseline_seq` and target version heads,
  normalized Operation list and `candidate_hash`, initial risk, pre-registered rejection
  criteria, budget, and compensation path (§13.2);
- `candidate_hash` binds targets, Operations, target versions, policy versions, and
  evaluation config; model explanation prose does not affect the hash while parameter
  changes always yield a new hash;
- `dedupe_key` merges duplicate signals (§13.1): aggregated records retain all signal
  sources without counting duplicates as multiple independent evidences; new direct
  counterevidence is never swallowed by cooldowns and always escalates to manual review;
- State machine validated throughout (§13.6): every transition passes through
  `transition_proposal` and emits an event;
- `evolution.runs` records every attempt (§6.11: current Proposal status never replaces
  execution history).
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from agent_memory.application.commands import (
    AppEnv,
    CommandContext,
    as_uuid,
    execute_canonical,
)
from agent_memory.application.dto import CommandOutcome, ProposeEvolutionRequest
from agent_memory.application.events import canonical_json
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import (
    CommitKind,
    JobType,
    Operator,
    ProposalStatus,
    RiskLevel,
    RunType,
)
from agent_memory.domain.errors import (
    InvariantViolationError,
    ResourceNotFoundError,
    ValidationError,
)
from agent_memory.domain.evolution_states import check_commit_transition, check_transition
from agent_memory.domain.risk import RISK_POLICY_VERSION, RiskFactors, propose_risk_level
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.evolution.operations import (
    check_preconditions,
    normalize_operation,
    operation_hash,
    semantic_targets,
)
from agent_memory.infrastructure.db.models_evolution import EvolutionRun, Proposal

#: Version of the candidate_hash binding schema (bump whenever bound fields change)
CANDIDATE_HASH_VERSION = "candidate-hash-v1"

#: Counterevidence search strategy version (§12.1 dedupe key component; bump on strategy change)
COUNTEREVIDENCE_STRATEGY_VERSION = "counterevidence-v1"

#: Impact analysis version (`impact_analyses.analysis_version`)
IMPACT_ANALYSIS_VERSION = "impact-v1"

#: Key inside `target_summary_json` holding evaluation configuration (§13.2)
EVALUATION_CONFIG_KEY = "evaluation_config"

#: Default proposal budget (Appendix B local defaults; versionable, not domain truth)
DEFAULT_PROPOSAL_BUDGET: dict[str, Any] = {
    "time_budget_ms": 60_000,
    "max_nodes": 200,
    "max_depth": 2,
    "max_scopes": 4,
    "max_model_tokens": 0,
    "storage_bytes": 0,
}


# --------------------------------------------------------------------------- #
# Candidate hash (Design Spec §13.2)
# --------------------------------------------------------------------------- #
def compute_candidate_hash(
    *,
    target_summary: dict[str, Any],
    normalized_ops: list[dict[str, Any]],
    rejection_criteria: list[str],
    evaluation_config: dict[str, Any] | None = None,
    policy_versions: dict[str, str] | None = None,
) -> str:
    """Compute candidate hash binding targets, Operations (with heads), policy versions, and eval config.

    Model explanation prose is stripped via `operations.strip_explanation`; any change to
    operator parameters, targets, scope, or rejection criteria produces a new hash (§13.2).
    """
    from agent_memory.evolution.operations import strip_explanation

    policy = dict(policy_versions or {})
    policy.setdefault("risk_policy_version", RISK_POLICY_VERSION)
    payload = {
        "candidate_hash_version": CANDIDATE_HASH_VERSION,
        "target": strip_explanation(dict(target_summary)),
        "operations": normalized_ops,
        "rejection_criteria": sorted(rejection_criteria),
        "evaluation_config": strip_explanation(dict(evaluation_config or {})),
        "policy_versions": policy,
    }
    return sha256_hex(canonical_json(payload))


# --------------------------------------------------------------------------- #
# State machine helpers (§13.6: every status transition emits a domain event)
# --------------------------------------------------------------------------- #
def transition_proposal(
    ctx: CommandContext,
    proposal: Proposal,
    target: ProposalStatus,
    *,
    reason: str,
    commit_kind: CommitKind | None = None,
    run_id: str | None = None,
) -> int:
    """Validate and apply a proposal status transition, returning the `EVOLUTION_STATUS_CHANGED` seq.

    Transitions out of `committing` are refined by `commit_kind` via `check_commit_transition` (§13.6).
    """
    current = ProposalStatus.safe_parse(proposal.status)
    if commit_kind is not None:
        check_commit_transition(current, target, commit_kind)
    else:
        check_transition(current, target)
    seq = ctx.emit(
        event_type=et.EVOLUTION_STATUS_CHANGED,
        aggregate_type="evolution_proposal",
        aggregate_id=str(proposal.proposal_id),
        payload_json={
            "resource_type": "evolution_proposal",
            "resource_id": str(proposal.proposal_id),
            "from_status": current.value,
            "to_status": target.value,
            "reason": reason,
            "run_id": run_id,
        },
    )
    proposal.status = target.value
    return seq


def record_run(
    ctx: CommandContext,
    proposal_id: str,
    *,
    run_type: RunType,
    status: str,
    input_hash: str,
    budget: dict[str, Any],
    failure_code: str | None = None,
    failure_detail: dict[str, Any] | None = None,
) -> str:
    """Record a single execution attempt in `evolution.runs` and return `run_id` (§6.11).

    Failure/truncation details are stored in `failure_detail_json`; intermediate reports
    (e.g., counterevidence) are persisted inside `budget_json`.
    """
    run_id = ctx.env.idgen.new_id()
    now = ctx.events.recorded_at
    ctx.session.add(
        EvolutionRun(
            run_id=as_uuid(run_id),
            proposal_id=as_uuid(proposal_id),
            run_type=run_type.value,
            status=status,
            input_hash=input_hash,
            budget_json=dict(budget),
            started_at=now,
            completed_at=now,
            failure_code=failure_code,
            failure_detail_json=dict(failure_detail) if failure_detail else None,
            correlation_id=ctx.correlation_id,
        )
    )
    return run_id


# --------------------------------------------------------------------------- #
# ProposeEvolution (Design Spec §13.2)
# --------------------------------------------------------------------------- #
def propose_evolution(
    env: AppEnv,
    req: ProposeEvolutionRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Create an evolution proposal (§13.2): freeze ops, candidate hash, risk, criteria, budget, compensation.

    Duplicate signals with the same `dedupe_key` and `candidate_hash` merge into the
    existing proposal (§13.1); a matching `dedupe_key` with a different `candidate_hash`
    registers a new proposal.
    """
    # ---- Outside transaction (§7.1 step 1): normalization and candidate hash ----
    if not req.operations:
        raise ValidationError("operations must not be empty")
    normalized_ops = [
        normalize_operation(spec.model_dump(), ordinal)
        for ordinal, spec in enumerate(req.operations)
    ]
    target_summary = dict(req.target_summary_json)
    evaluation_config = dict(target_summary.get(EVALUATION_CONFIG_KEY) or {})
    rejection_criteria = list(req.rejection_criteria_json)
    candidate_hash = compute_candidate_hash(
        target_summary=target_summary,
        normalized_ops=normalized_ops,
        rejection_criteria=rejection_criteria,
        evaluation_config=evaluation_config,
    )
    budget = {**DEFAULT_PROPOSAL_BUDGET, **dict(req.budget_json)}
    trigger = dict(req.trigger_json)
    dedupe_key = req.dedupe_key or f"auto:{candidate_hash}"

    payload: dict[str, Any] = {
        "trigger_json": trigger,
        "operations": normalized_ops,
        "target_summary_json": target_summary,
        "rejection_criteria_json": rejection_criteria,
        "dedupe_key": dedupe_key,
        "budget_json": budget,
        "candidate_hash": candidate_hash,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        _require_actor_in_scope(ctx, req.actor_id, req.scope_id)

        # ---- Signal deduplication merge (Design Spec §13.1) ----
        merged = _find_mergeable(ctx.session, dedupe_key, candidate_hash)
        if merged is not None:
            _merge_signal(ctx, merged, trigger)
            return {
                "proposal_id": str(merged.proposal_id),
                "candidate_hash": candidate_hash,
                "merged": "true",
            }

        baseline_seq = ctx.env.ledger.last_committed_event_seq
        if baseline_seq <= 0:
            raise InvariantViolationError(
                "baseline_seq must be positive (Design Spec §13.2)",
                context={"baseline_seq": baseline_seq},
            )

        # ---- Preconditions (§13.3; re-verified again prior to commit) ----
        for normalized in normalized_ops:
            check_preconditions(ctx.session, normalized, scope_id=req.scope_id)

        # ---- Initial risk assessment (§13.2, §13.9: maximum across 6 risk factors) ----
        risk_level = _initial_risk(ctx.session, req, normalized_ops, target_summary)

        proposal_id = ctx.env.idgen.new_id()
        now = ctx.events.recorded_at
        proposal = Proposal(
            proposal_id=as_uuid(proposal_id),
            scope_id=as_uuid(req.scope_id),
            trigger_json=trigger,
            baseline_seq=baseline_seq,
            baseline_manifest_id=None,
            target_summary_json=target_summary,
            risk_level=(
                RiskLevel.safe_parse(req.risk_level.value).value
                if req.risk_level is not None
                else risk_level.value
            ),
            status=ProposalStatus.DRAFT.value,
            rejection_criteria_json=rejection_criteria,
            candidate_hash=candidate_hash,
            dedupe_key=dedupe_key,
            created_by_actor_id=as_uuid(req.actor_id),
            created_event_seq=1,  # Placeholder backfilled once event seq is assigned below
            recorded_at=now,
            current_run_id=None,
        )
        ctx.session.add(proposal)

        # Persist each frozen normalized operation (§6.7: one event per canonical record)
        operation_ids: list[str] = []
        for normalized in normalized_ops:
            operation_id = ctx.env.idgen.new_id()
            op_seq = ctx.emit(
                event_type=et.EVOLUTION_PROPOSED,
                aggregate_type="evolution_operation",
                aggregate_id=operation_id,
                payload_json={
                    "resource_type": "evolution_operation",
                    "resource_id": operation_id,
                    "proposal_id": proposal_id,
                    "operator": normalized["operator"],
                    "ordinal": normalized["ordinal"],
                },
            )
            from agent_memory.infrastructure.db.models_evolution import Operation

            ctx.session.add(
                Operation(
                    operation_id=as_uuid(operation_id),
                    proposal_id=as_uuid(proposal_id),
                    ordinal=normalized["ordinal"],
                    operator=normalized["operator"],
                    target_type=normalized["target_type"],
                    target_id=as_uuid(normalized["target_id"]),
                    expected_head_json=normalized["expected_head_json"],
                    operation_payload_json=normalized["operation_payload_json"],
                    operation_hash=operation_hash(normalized),
                    compensation_hint_json=normalized["compensation_hint_json"],
                    event_seq=op_seq,
                    recorded_at=now,
                )
            )
            operation_ids.append(operation_id)

        # Proposal creation event (§13.2 freeze complete)
        seq = ctx.emit(
            event_type=et.EVOLUTION_PROPOSED,
            aggregate_type="evolution_proposal",
            aggregate_id=proposal_id,
            payload_json={
                "resource_type": "evolution_proposal",
                "resource_id": proposal_id,
                "candidate_hash": candidate_hash,
                "baseline_seq": baseline_seq,
                "risk_level": proposal.risk_level,
                "operation_ids": operation_ids,
            },
        )
        proposal.created_event_seq = seq

        # draft -> proposed (§13.6: ProposeEvolution freezes operations immediately)
        proposal.status = ProposalStatus.PROPOSED.value
        ctx.emit(
            event_type=et.EVOLUTION_STATUS_CHANGED,
            aggregate_type="evolution_proposal",
            aggregate_id=proposal_id,
            payload_json={
                "resource_type": "evolution_proposal",
                "resource_id": proposal_id,
                "from_status": ProposalStatus.DRAFT.value,
                "to_status": ProposalStatus.PROPOSED.value,
                "reason": "operations frozen",
            },
        )
        check_transition(ProposalStatus.DRAFT, ProposalStatus.PROPOSED)

        run_id = record_run(
            ctx,
            proposal_id,
            run_type=RunType.GENERATE,
            status="succeeded",
            input_hash=candidate_hash,
            budget=budget,
        )
        proposal.current_run_id = as_uuid(run_id)

        # ---- Enqueue counterevidence & impact jobs (§12.1 dedupe keys) ----
        ctx.enqueue_job(
            job_type=JobType.COUNTEREVIDENCE_SEARCH,
            payload={
                "proposal_id": proposal_id,
                "candidate_hash": candidate_hash,
                "strategy_version": COUNTEREVIDENCE_STRATEGY_VERSION,
                "baseline_seq": baseline_seq,
            },
            scope_id=req.scope_id,
            dedupe_key=(
                f"counterevidence:{candidate_hash}:{COUNTEREVIDENCE_STRATEGY_VERSION}"
            ),
        )
        ctx.enqueue_job(
            job_type=JobType.IMPACT_ANALYSIS,
            payload={
                "proposal_id": proposal_id,
                "candidate_hash": candidate_hash,
                "baseline_seq": baseline_seq,
                "analysis_version": IMPACT_ANALYSIS_VERSION,
            },
            scope_id=req.scope_id,
            dedupe_key=f"impact:{candidate_hash}:{baseline_seq}",
        )
        return {
            "proposal_id": proposal_id,
            "candidate_hash": candidate_hash,
            "risk_level": proposal.risk_level,
            "operation_ids": ",".join(operation_ids),
            "run_id": run_id,
            "merged": "false",
        }

    return execute_canonical(
        env,
        operation="evolution.propose",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
        commit_kind=CommitKind.EVOLUTION,
    )


# --------------------------------------------------------------------------- #
# Internal helpers
# --------------------------------------------------------------------------- #
def _find_mergeable(
    session: Session, dedupe_key: str, candidate_hash: str
) -> Proposal | None:
    """Find a non-terminal proposal matching both `dedupe_key` and `candidate_hash` (§13.1)."""
    stmt = (
        select(Proposal)
        .where(Proposal.dedupe_key == dedupe_key, Proposal.candidate_hash == candidate_hash)
        .order_by(Proposal.recorded_at.desc())
    )
    for row in session.execute(stmt).scalars():
        if ProposalStatus.safe_parse(row.status) not in (
            ProposalStatus.REJECTED,
            ProposalStatus.CANCELLED,
            ProposalStatus.REVERSED,
            ProposalStatus.SUPERSEDED,
        ):
            return row
    return None


def _merge_signal(ctx: CommandContext, proposal: Proposal, trigger: dict[str, Any]) -> None:
    """Aggregate duplicate signals while retaining provenance without inflating evidence counts (§13.1).

    New direct counterevidence forces manual review even when merged so cooldowns cannot suppress it.
    """
    merged = list(proposal.trigger_json.get("merged_signals") or [])
    entry = dict(trigger)
    entry["merged_at"] = ctx.events.recorded_at.isoformat()
    merged.append(entry)
    trigger_json = dict(proposal.trigger_json)
    trigger_json["merged_signals"] = merged
    # Duplicate signals count once: independent evidence count does not increase
    trigger_json["merged_signal_count"] = len(merged)
    if trigger.get("trigger_kind") == "new_direct_counterevidence":
        trigger_json["needs_manual_review"] = True
    proposal.trigger_json = trigger_json
    ctx.session.add(proposal)


def _initial_risk(
    session: Session,
    req: ProposeEvolutionRequest,
    normalized_ops: list[dict[str, Any]],
    target_summary: dict[str, Any],
) -> RiskLevel:
    """Compute initial risk across all operations (§13.2, §13.9), taking the highest risk rank."""
    levels: list[RiskLevel] = []
    for normalized in normalized_ops:
        factors = _risk_factors_for(session, req, normalized, target_summary)
        levels.append(propose_risk_level(factors))
    return max(levels, key=lambda lv: lv.rank)


def _risk_factors_for(
    session: Session,
    req: ProposeEvolutionRequest,
    normalized: dict[str, Any],
    target_summary: dict[str, Any],
) -> RiskFactors:
    operator = Operator.safe_parse(normalized["operator"])
    payload = normalized["operation_payload_json"]
    target_scope = _target_scope(session, normalized)
    cross_scope = target_scope is not None and target_scope != req.scope_id
    compensation = normalized["compensation_hint_json"]
    semantic_needs_compensation = operator not in (
        Operator.ANNOTATE,
        Operator.REINDEX,
        Operator.RECOMPOSE,
    )
    return RiskFactors(
        operator=operator,
        high_privilege=bool((payload.get("permission_ceiling") or {}).get("grants")),
        direct_target_count=max(1, len(semantic_targets(normalized))),
        downstream_target_count=len(payload.get("depends_on") or []),
        cross_scope=cross_scope,
        reversal_ambiguous=semantic_needs_compensation and not compensation,
        changes_procedure=operator in (Operator.PROMOTE, Operator.DEMOTE),
        changes_default_automation=bool(payload.get("changes_default_automation")),
        external_action=bool(payload.get("external_action")),
    )


def _target_scope(session: Session, normalized: dict[str, Any]) -> str | None:
    """Resolve the Scope owning a target (cross-scope auto-elevates risk; §13.5), or None."""
    import uuid as _uuid

    if session is None:
        return None
    from agent_memory.infrastructure.db.models_core import (
        Claim,
        ClaimVersion,
        Pattern,
        Procedure,
        Source,
    )

    model_by_type = {
        "claim": Claim,
        "claim_version": ClaimVersion,
        "pattern": Pattern,
        "procedure": Procedure,
        "source": Source,
    }
    model = model_by_type.get(normalized["target_type"])
    if model is None:
        return None
    try:
        row = session.get(model, _uuid.UUID(normalized["target_id"]))
    except ValueError:
        return None
    scope_id = getattr(row, "scope_id", None)
    return str(scope_id) if scope_id is not None else None


def _require_actor_in_scope(ctx: CommandContext, actor_id: str, scope_id: str) -> None:
    from agent_memory.infrastructure.db.models_core import Actor

    actor = ctx.session.get(Actor, as_uuid(actor_id))
    if actor is None:
        raise ResourceNotFoundError("actor not found", context={"actor_id": actor_id})
    if str(actor.scope_id) != scope_id:
        # Proposing actor must belong to the proposal Scope (§13.12 cross-scope needs separate auth)
        raise ValidationError(
            "actor belongs to another scope", context={"actor_id": actor_id}
        )


def load_proposal(session: Session, proposal_id: str) -> Proposal:
    """Load a proposal row or raise `ResourceNotFoundError`."""
    row = session.get(Proposal, as_uuid(proposal_id))
    if row is None:
        raise ResourceNotFoundError(
            "proposal not found", context={"proposal_id": proposal_id}
        )
    return row


def load_operations(session: Session, proposal_id: str) -> list[Any]:
    """Load frozen `Operation` rows for a proposal ordered by `ordinal`."""
    from agent_memory.infrastructure.db.models_evolution import Operation

    stmt = (
        select(Operation)
        .where(Operation.proposal_id == as_uuid(proposal_id))
        .order_by(Operation.ordinal)
    )
    return list(session.execute(stmt).scalars())


def verify_candidate_hash(proposal: Proposal, operations: list[Any]) -> None:
    """Re-verify that frozen operations match the proposal's `candidate_hash` (Design Spec §13.7)."""
    from agent_memory.evolution.operations import normalized_from_row

    normalized_ops = [normalized_from_row(row) for row in operations]
    expected = compute_candidate_hash(
        target_summary=dict(proposal.target_summary_json),
        normalized_ops=normalized_ops,
        rejection_criteria=list(proposal.rejection_criteria_json),
        evaluation_config=dict(
            proposal.target_summary_json.get(EVALUATION_CONFIG_KEY) or {}
        ),
    )
    if expected != proposal.candidate_hash:
        raise InvariantViolationError(
            "candidate hash mismatch (Design Spec §13.7)",
            context={"expected": expected, "recorded": proposal.candidate_hash},
        )


def now_utc(env: AppEnv) -> datetime:
    return env.clock.now()


__all__ = [
    "CANDIDATE_HASH_VERSION",
    "COUNTEREVIDENCE_STRATEGY_VERSION",
    "DEFAULT_PROPOSAL_BUDGET",
    "EVALUATION_CONFIG_KEY",
    "IMPACT_ANALYSIS_VERSION",
    "compute_candidate_hash",
    "load_operations",
    "load_proposal",
    "propose_evolution",
    "record_run",
    "transition_proposal",
    "verify_candidate_hash",
]
