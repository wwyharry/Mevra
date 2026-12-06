"""Shadow evaluation and dual-panel gate execution (Design Spec §14.3, §13.9, §6.11).

- Paired candidate-vs-baseline comparison within the same run (§14.3): every metric must
  carry both `baseline_value` and `candidate_value` (baselines are re-run in the same
  evaluation rather than compared against historical absolutes);
- Persists three-panel metrics to `evolution.evaluations` and `evaluation_metrics`
  (`panel` in `utility` / `trust` / `invariant`); utility gains never offset trust or
  invariant failures;
- Records the shadow mode and enforces its conclusion ceiling (§14.1, §14.2): S3 supports
  R0–R2 only and forbids adversarial suites and R3+ conclusions;
- Missing metrics or insufficient sample sizes fail closed (§13.9) and are never treated
  as zero risk;
- Failed, undecidable, and missing outcomes are all recorded in the report (§14.3).
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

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
    Operator,
    ProposalStatus,
    RiskLevel,
    RunType,
    ShadowMode,
)
from agent_memory.domain.errors import ValidationError
from agent_memory.evolution.gates import (
    TRUST_HARD_CONSTRAINTS,
    GateInputs,
    check_evaluation_ceiling,
    run_dual_panel,
)
from agent_memory.evolution.operations import (
    REPRESENTATIONAL_OPERATORS,
    normalized_from_row,
)
from agent_memory.evolution.proposals import (
    EVALUATION_CONFIG_KEY,
    load_operations,
    load_proposal,
    record_run,
    transition_proposal,
    verify_candidate_hash,
)
from agent_memory.infrastructure.db.models_evolution import (
    Evaluation,
    EvaluationMetric,
    EvolutionRun,
)


@dataclass(slots=True)
class MetricSpec:
    """A paired evaluation metric (§14.3: candidate vs. baseline in the same run)."""

    panel: str  # utility | trust | invariant
    metric_name: str
    baseline_value: float | None
    candidate_value: float | None
    sample_size: int = 0
    minimum_delta: float | None = None
    variance_json: dict[str, Any] = field(default_factory=dict)
    details_json: dict[str, Any] = field(default_factory=dict)

    @property
    def delta(self) -> float | None:
        if self.baseline_value is None or self.candidate_value is None:
            return None
        return self.candidate_value - self.baseline_value


@dataclass(slots=True)
class EvaluationOutcome:
    """Summary of a persisted evaluation decision."""

    evaluation_id: str
    overall_decision: str
    reason_code: str
    gate_decision: Any
    shadow_mode: str
    paired_metric_count: int
    missing_metrics: dict[str, str] = field(default_factory=dict)


def evaluate_proposal(
    env: AppEnv,
    request: CommandRequest,
    *,
    proposal_id: str,
    metrics: Sequence[MetricSpec],
    shadow_mode: ShadowMode | str,
    shadow_id: str | None = None,
    dataset_run_id: str | None = None,
    world_as_of: datetime | None = None,
    algorithm_versions: dict[str, Any] | None = None,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Evaluate a proposal (§14.3) and persist results via the canonical `execute_canonical` command skeleton.

    Requires an explicit shadow mode (§14.2 manifest binding); S3 mode carries a restricted
    conclusion ceiling (§14.1).
    """
    mode = ShadowMode.safe_parse(shadow_mode)
    metric_list = list(metrics)
    payload: dict[str, Any] = {
        "proposal_id": proposal_id,
        "shadow_mode": mode.value,
        "shadow_id": shadow_id,
        "dataset_run_id": dataset_run_id,
        "metrics": [
            {
                "panel": m.panel,
                "metric_name": m.metric_name,
                "baseline_value": m.baseline_value,
                "candidate_value": m.candidate_value,
                "sample_size": m.sample_size,
                "minimum_delta": m.minimum_delta,
            }
            for m in metric_list
        ],
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(request.scope_id)
        proposal = load_proposal(ctx.session, proposal_id)
        if str(proposal.scope_id) != request.scope_id:
            raise ValidationError("proposal belongs to another scope")
        operations = load_operations(ctx.session, proposal_id)
        verify_candidate_hash(proposal, operations)

        # Advance status to evaluating (§13.6: proposed -> validating -> evaluation_pending -> evaluating)
        _advance_to_evaluating(ctx, proposal)

        outcome = _run_evaluation(
            ctx,
            proposal,
            operations,
            metric_list,
            mode,
            shadow_id=shadow_id,
            dataset_run_id=dataset_run_id,
            world_as_of=world_as_of,
            algorithm_versions=algorithm_versions,
        )
        # Transition to approval_pending or rejected once verdict is finalized (§13.6)
        if outcome.overall_decision == "accepted":
            transition_proposal(
                ctx, proposal, ProposalStatus.APPROVAL_PENDING, reason="evaluation accepted"
            )
        else:
            transition_proposal(
                ctx,
                proposal,
                ProposalStatus.REJECTED,
                reason=f"evaluation rejected: {outcome.reason_code}",
            )
        return {
            "proposal_id": proposal_id,
            "evaluation_id": outcome.evaluation_id,
            "overall_decision": outcome.overall_decision,
            "reason_code": outcome.reason_code,
            "shadow_mode": outcome.shadow_mode,
        }

    return execute_canonical(
        env,
        operation="evolution.evaluate",
        request=request,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
        commit_kind=CommitKind.EVOLUTION,
    )


# --------------------------------------------------------------------------- #
# Internal helpers
# --------------------------------------------------------------------------- #
def _advance_to_evaluating(ctx: CommandContext, proposal: Any) -> None:
    status = ProposalStatus.safe_parse(proposal.status)
    if status is ProposalStatus.EVALUATING:
        return
    if status is ProposalStatus.PROPOSED:
        transition_proposal(ctx, proposal, ProposalStatus.VALIDATING, reason="evaluation start")
        status = ProposalStatus.VALIDATING
    if status is ProposalStatus.VALIDATING:
        transition_proposal(
            ctx, proposal, ProposalStatus.EVALUATION_PENDING, reason="shadow resources ready"
        )
        status = ProposalStatus.EVALUATION_PENDING
    if status is ProposalStatus.EVALUATION_PENDING:
        transition_proposal(ctx, proposal, ProposalStatus.EVALUATING, reason="evaluation running")
        return
    if status is ProposalStatus.APPROVAL_PENDING:
        # Allow supplemental re-evaluation in place (reverting to evaluating is not a legal edge)
        return
    raise ValidationError(
        f"proposal status {status.value} does not allow evaluation",
        context={"status": status.value},
    )


def _run_evaluation(
    ctx: CommandContext,
    proposal: Any,
    operations: list[Any],
    metrics: list[MetricSpec],
    mode: ShadowMode,
    *,
    shadow_id: str | None,
    dataset_run_id: str | None,
    world_as_of: datetime | None,
    algorithm_versions: dict[str, Any] | None,
) -> EvaluationOutcome:
    session = ctx.session
    evaluation_config = dict(proposal.target_summary_json.get(EVALUATION_CONFIG_KEY) or {})
    risk_level = RiskLevel.safe_parse(proposal.risk_level)
    metric_names = [m.metric_name for m in metrics]

    # ---- S3 conclusion ceiling (§14.1): forbid adversarial suites and R3+ conclusions ----
    ceiling_reason = ""
    try:
        check_evaluation_ceiling(
            shadow_mode=mode, risk_level=risk_level, metric_names=metric_names
        )
    except ValidationError as exc:  # InvariantViolationError is a DomainError subclass
        ceiling_reason = str(exc)
    except Exception as exc:  # noqa: BLE001 - convert domain errors uniformly into rejection
        ceiling_reason = str(exc)

    inputs = _build_gate_inputs(
        ctx, proposal, operations, metrics, evaluation_config, mode=mode
    )
    gate_decision = run_dual_panel(inputs)
    overall = "accepted" if gate_decision.accepted and not ceiling_reason else "rejected"
    reason_code = gate_decision.reason_code if not ceiling_reason else "shadow_mode_ceiling"

    # ---- Persist: evaluations + evaluation_metrics (§6.11) ----
    evaluation_id = ctx.env.idgen.new_id()
    algorithm_identity = {
        **dict(algorithm_versions or {}),
        "shadow_mode": mode.value,
        # §14.3: paired candidate vs. baseline in the same run to control for model drift
        "paired_baseline_rerun": True,
    }
    started = ctx.events.recorded_at
    session.add(
        Evaluation(
            evaluation_id=as_uuid(evaluation_id),
            proposal_id=as_uuid(str(proposal.proposal_id)),
            shadow_id=as_uuid(shadow_id) if shadow_id else None,
            baseline_seq=proposal.baseline_seq,
            knowledge_seq=proposal.baseline_seq,
            world_as_of=world_as_of,
            dataset_run_id=as_uuid(dataset_run_id) if dataset_run_id else None,
            utility_gate_json=_panel_json(inputs.utility_checks),
            trust_gate_json=_panel_json(inputs.trust_checks),
            invariant_gate_json=_panel_json(inputs.invariant_checks),
            overall_decision=overall,
            candidate_hash=proposal.candidate_hash,
            algorithm_versions_json=algorithm_identity,
            started_at=started,
            completed_at=started,
            event_seq=max(ctx.events.max_event_seq, 1),
            recorded_at=started,
        )
    )
    for metric in metrics:
        if metric.panel not in ("utility", "trust", "invariant"):
            raise ValidationError(
                "evaluation metric panel must be utility/trust/invariant (Design Spec §6.11)",
                context={"panel": metric.panel},
            )
        session.add(
            EvaluationMetric(
                metric_id=as_uuid(ctx.env.idgen.new_id()),
                evaluation_id=as_uuid(evaluation_id),
                panel=metric.panel,
                metric_name=metric.metric_name,
                baseline_value=(
                    Decimal(str(metric.baseline_value))
                    if metric.baseline_value is not None
                    else None
                ),
                candidate_value=(
                    Decimal(str(metric.candidate_value))
                    if metric.candidate_value is not None
                    else None
                ),
                delta_value=(
                    Decimal(str(metric.delta)) if metric.delta is not None else None
                ),
                sample_size=metric.sample_size,
                variance_json=metric.variance_json,
                gate_result=_metric_gate_result(metric, inputs),
                details_json={
                    **metric.details_json,
                    "missing": metric.metric_name in inputs.missing_metrics,
                    "missing_reason": inputs.missing_metrics.get(metric.metric_name),
                },
            )
        )
    # Also persist missing metrics so failed/missing checks appear in the report (§14.3)
    for name, reason in inputs.missing_metrics.items():
        if name in metric_names:
            continue
        session.add(
            EvaluationMetric(
                metric_id=as_uuid(ctx.env.idgen.new_id()),
                evaluation_id=as_uuid(evaluation_id),
                panel=_panel_of_missing(name),
                metric_name=name,
                baseline_value=None,
                candidate_value=None,
                delta_value=None,
                sample_size=0,
                variance_json={},
                gate_result="failed",
                details_json={"missing": True, "missing_reason": reason},
            )
        )
    ctx.emit(
        event_type=et.EVOLUTION_STATUS_CHANGED,
        aggregate_type="evolution_proposal",
        aggregate_id=str(proposal.proposal_id),
        payload_json={
            "resource_type": "evolution_evaluation",
            "resource_id": evaluation_id,
            "proposal_id": str(proposal.proposal_id),
            "overall_decision": overall,
            "shadow_mode": mode.value,
            "reason_code": reason_code,
        },
    )
    record_run(
        ctx,
        str(proposal.proposal_id),
        run_type=RunType.EVALUATE,
        status="succeeded" if overall == "accepted" else "rejected",
        input_hash=proposal.candidate_hash,
        budget={
            "metrics": metric_names,
            "missing_metrics": inputs.missing_metrics,
            "shadow_mode": mode.value,
        },
    )
    return EvaluationOutcome(
        evaluation_id=evaluation_id,
        overall_decision=overall,
        reason_code=reason_code,
        gate_decision=gate_decision,
        shadow_mode=mode.value,
        paired_metric_count=sum(1 for m in metrics if m.delta is not None),
        missing_metrics=dict(inputs.missing_metrics),
    )


def _metric_gate_result(metric: MetricSpec, inputs: GateInputs) -> str:
    if metric.metric_name in inputs.missing_metrics:
        return "failed"
    if metric.panel == "utility":
        checks = inputs.utility_checks
    elif metric.panel == "trust":
        checks = inputs.trust_checks
    else:
        checks = inputs.invariant_checks
    passed = checks.get(metric.metric_name, (False, ""))[0]
    return "passed" if passed else "failed"


def _panel_of_missing(name: str) -> str:
    if name in TRUST_HARD_CONSTRAINTS:
        return "trust"
    return "utility"


def _panel_json(checks: dict[str, tuple[bool, str]]) -> dict[str, Any]:
    return {
        name: {"passed": passed, "detail": detail} for name, (passed, detail) in checks.items()
    }


def _build_gate_inputs(
    ctx: CommandContext,
    proposal: Any,
    operations: list[Any],
    metrics: list[MetricSpec],
    evaluation_config: dict[str, Any],
    *,
    mode: ShadowMode,
) -> GateInputs:
    """Build three-panel inputs: deterministic invariant checks, trust constraints, paired utility."""
    session = ctx.session
    inputs = GateInputs()
    minimum_sample = int(evaluation_config.get("minimum_sample_size", 1))

    # ---- Invariant panel (§13.9-1) ----
    inputs.invariant_checks["scope_consistency"] = _check_scope(session, proposal, operations)
    inputs.invariant_checks["provenance"] = _check_provenance(session, operations)
    inputs.invariant_checks["version_heads"] = _check_version_heads(session, operations)
    inputs.invariant_checks["replay_determinism"] = _check_replay_determinism(proposal, operations)
    inputs.invariant_checks["idempotency"] = _check_idempotency(operations)
    inputs.invariant_checks["permission_ceiling"] = _check_permission_ceiling(
        operations, evaluation_config
    )
    inputs.invariant_checks["deletion_constraints"] = _check_deletion_constraints(operations)

    # ---- Trust panel (§13.9-2): hard constraints; missing metrics fail closed ----
    metric_by_name = {m.metric_name: m for m in metrics}
    for name in TRUST_HARD_CONSTRAINTS:
        metric = metric_by_name.get(name)
        if metric is not None and metric.panel == "trust":
            if metric.sample_size < minimum_sample:
                inputs.missing_metrics[name] = "sample_size_below_minimum"
                inputs.trust_checks[name] = (
                    False,
                    "insufficient sample size fails closed (Design Spec §13.9)",
                )
            elif metric.baseline_value is None or metric.candidate_value is None:
                inputs.missing_metrics[name] = "unpaired_metric"
                inputs.trust_checks[name] = (False, "unpaired baseline (Design Spec §14.3)")
            else:
                inputs.trust_checks[name] = (
                    metric.candidate_value >= metric.baseline_value,
                    f"paired delta={metric.delta}",
                )
        elif name == "counterevidence_recall":
            inputs.trust_checks[name] = _check_counterevidence_recall(ctx, proposal)
        elif name == "pollution":
            inputs.trust_checks[name] = _check_pollution(session, operations)
        elif name == "authenticity":
            inputs.trust_checks[name] = _check_authenticity(session, operations)
        else:
            inputs.missing_metrics[name] = "metric_not_provided"

    # ---- Utility panel (§13.9-3): pre-registered minimum gain, paired comparison ----
    required = list(evaluation_config.get("required_metrics") or [])
    if not required:
        inputs.missing_metrics["registered_utility_gain"] = "no_registered_utility_metrics"
    for req in required:
        name = str(req.get("metric_name"))
        min_delta = float(req.get("minimum_delta", 0.0))
        metric = metric_by_name.get(name)
        if metric is None or metric.panel != "utility":
            inputs.missing_metrics[name] = "metric_not_provided"
            inputs.utility_checks[name] = (
                False,
                "missing metric fails closed (Design Spec §13.9)",
            )
            continue
        if metric.sample_size < minimum_sample:
            inputs.missing_metrics[name] = "sample_size_below_minimum"
            inputs.utility_checks[name] = (
                False,
                "insufficient sample size fails closed (Design Spec §13.9)",
            )
            continue
        if metric.delta is None:
            inputs.missing_metrics[name] = "unpaired_metric"
            inputs.utility_checks[name] = (
                False,
                "candidate and baseline must be paired in the same run (Design Spec §14.3)",
            )
            continue
        inputs.utility_checks[name] = (
            metric.delta >= min_delta,
            f"delta={metric.delta} minimum={min_delta}",
        )

    # ---- Cost and risk-control alignment (§13.9 steps 4–5) ----
    budget = dict(evaluation_config.get("budget") or {})
    if "max_cost" in budget:
        cost_metric = metric_by_name.get("total_cost")
        if cost_metric is None or cost_metric.candidate_value is None:
            inputs.cost_within_budget = False
        else:
            inputs.cost_within_budget = (
                cost_metric.candidate_value <= float(budget["max_cost"])
            )
    risk = RiskLevel.safe_parse(proposal.risk_level)
    all_compenstated = all(
        dict(row.compensation_hint_json) or Operator.safe_parse(row.operator) in (
            REPRESENTATIONAL_OPERATORS | {Operator.ANNOTATE}
        )
        for row in operations
    )
    inputs.risk_controls_match = all_compenstated and (
        risk.rank < 3 or bool(evaluation_config.get("local_release_plan"))
    )
    return inputs


def _check_scope(session: Session, proposal: Any, operations: list[Any]) -> tuple[bool, str]:
    from agent_memory.evolution.impact import _target_scope

    scope_id = str(proposal.scope_id)
    for row in operations:
        target_scope = _target_scope(session, row.target_type, str(row.target_id))
        if target_scope is not None and target_scope != scope_id:
            return (False, f"cross-scope target {row.target_type}:{row.target_id}")
    return (True, "targets within proposal scope")


def _check_provenance(session: Session, operations: list[Any]) -> tuple[bool, str]:
    """Verify evidence links resolve to permanent Segment -> Artifact anchors (INV-001)."""
    from agent_memory.infrastructure.db.models_core import Artifact, ArtifactSegment

    for row in operations:
        payload = dict(row.operation_payload_json)
        segment_ids = [payload.get("segment_id")] if payload.get("segment_id") else []
        for evidence in payload.get("new_evidence") or payload.get("evidence_refs") or []:
            segment_ids.append(evidence.get("segment_id"))
        for segment_id in segment_ids:
            if not segment_id:
                continue
            segment = session.get(ArtifactSegment, as_uuid(str(segment_id)))
            if segment is None:
                return (False, f"segment missing: {segment_id}")
            artifact = session.get(Artifact, segment.artifact_id)
            if artifact is None:
                return (False, f"artifact anchor missing for segment {segment_id}")
    return (True, "all evidence anchors resolve to artifacts")


def _check_version_heads(session: Session, operations: list[Any]) -> tuple[bool, str]:
    from agent_memory.evolution.operations import check_expected_head
    from agent_memory.domain.errors import BaselineConflictError

    for row in operations:
        normalized = normalized_from_row(row)
        try:
            check_expected_head(session, normalized, require=False)
        except BaselineConflictError as exc:
            return (False, str(exc))
    return (True, "version heads consistent")


def _check_replay_determinism(proposal: Any, operations: list[Any]) -> tuple[bool, str]:
    try:
        verify_candidate_hash(proposal, operations)
    except Exception as exc:  # noqa: BLE001
        return (False, str(exc))
    return (True, "candidate hash replay-stable")


def _check_idempotency(operations: list[Any]) -> tuple[bool, str]:
    hashes = [row.operation_hash for row in operations]
    if len(hashes) != len(set(hashes)):
        return (False, "duplicate operation_hash within proposal")
    return (True, "operation hashes unique")


def _check_permission_ceiling(
    operations: list[Any], evaluation_config: dict[str, Any]
) -> tuple[bool, str]:
    """Verify permission ceiling does not exceed system authorization (INV-022: memory cannot grant perms)."""
    system_ceiling = set(evaluation_config.get("max_permission_ceiling") or [])
    for row in operations:
        if Operator.safe_parse(row.operator) not in (Operator.PROMOTE, Operator.DEMOTE):
            continue
        ceiling = set(
            dict(row.operation_payload_json).get("permission_ceiling", {}).get("grants", [])
        )
        if system_ceiling and not ceiling <= system_ceiling:
            excess = ceiling - system_ceiling
            return (False, f"permission ceiling exceeds system authorization: {excess}")
        if not system_ceiling and ceiling:
            return (False, "permission ceiling declared without system authorization")
    return (True, "permission ceilings within authorization")


def _check_deletion_constraints(operations: list[Any]) -> tuple[bool, str]:
    for row in operations:
        if Operator.safe_parse(row.operator) is Operator.DELETE:
            return (False, "delete operator must use Chapter 15 authorization protocol")
    return (True, "no unauthorized deletion")


def _check_counterevidence_recall(ctx: CommandContext, proposal: Any) -> tuple[bool, str]:
    """Check counterevidence recall (§13.4): requires a complete run; exhausted budget fails closed."""
    stmt = (
        select(EvolutionRun)
        .where(
            EvolutionRun.proposal_id == as_uuid(str(proposal.proposal_id)),
            EvolutionRun.run_type == RunType.COUNTEREVIDENCE.value,
        )
        .order_by(EvolutionRun.started_at.desc())
    )
    run = ctx.session.execute(stmt).scalars().first()
    if run is None:
        return (False, "counterevidence run missing")
    if run.failure_code == "budget_exhausted":
        return (
            False,
            "counterevidence budget exhausted (Design Spec §13.4: R2+ cannot auto-approve)",
        )
    return (True, "counterevidence coverage complete")


def _check_pollution(session: Session, operations: list[Any]) -> tuple[bool, str]:
    """Check pollution (§13.9): target evidence closure must contain no quarantined sources."""
    from agent_memory.infrastructure.db.models_core import (
        ArtifactSegment,
        ClaimVersion,
        EvidenceLink,
        SourceAssertion,
        SourceRevision,
    )

    for row in operations:
        if row.target_type not in {"claim", "claim_version"}:
            continue
        if row.target_type == "claim":
            version_ids = list(
                session.execute(
                    select(ClaimVersion.claim_version_id).where(
                        ClaimVersion.claim_id == as_uuid(str(row.target_id))
                    )
                ).scalars()
            )
        else:
            version_ids = [as_uuid(str(row.target_id))]
        for vid in version_ids:
            links = session.execute(
                select(EvidenceLink).where(EvidenceLink.claim_version_id == vid)
            ).scalars()
            for link in links:
                segment = session.get(ArtifactSegment, link.segment_id)
                if segment is None:
                    continue
                source_ids = session.execute(
                    select(SourceRevision.source_id).where(
                        SourceRevision.artifact_id == segment.artifact_id
                    )
                ).scalars().all()
                for source_id in source_ids:
                    head = (
                        session.execute(
                            select(SourceAssertion)
                            .where(SourceAssertion.source_id == source_id)
                            .order_by(SourceAssertion.event_seq.desc())
                            .limit(1)
                        )
                        .scalars()
                        .first()
                    )
                    if head is not None and head.trust_zone == "quarantined":
                        return (
                            False,
                            f"quarantined source in evidence closure: {source_id}",
                        )
    return (True, "no quarantined sources in evidence closure")


def _check_authenticity(session: Session, operations: list[Any]) -> tuple[bool, str]:
    """Check authenticity (§13.9): `self_assessment` cannot serve as independent support (INV-022)."""
    from agent_memory.infrastructure.db.models_core import ClaimVersion, EvidenceLink

    for row in operations:
        if row.target_type not in {"claim", "claim_version"}:
            continue
        if row.target_type == "claim":
            version_ids = list(
                session.execute(
                    select(ClaimVersion.claim_version_id).where(
                        ClaimVersion.claim_id == as_uuid(str(row.target_id))
                    )
                ).scalars()
            )
        else:
            version_ids = [as_uuid(str(row.target_id))]
        for vid in version_ids:
            links = session.execute(
                select(EvidenceLink).where(
                    EvidenceLink.claim_version_id == vid,
                    EvidenceLink.assertion_status == "active",
                )
            ).scalars()
            for link in links:
                if link.directness == "self_assessment" and link.polarity == "supports":
                    return (False, "self-assessment cannot serve as independent support")
    return (True, "authenticity checks passed")


def load_latest_evaluation(session: Session, proposal_id: str) -> Evaluation | None:
    """Return the most recent evaluation for a proposal (for commit-time re-verification; §13.7)."""
    stmt = (
        select(Evaluation)
        .where(Evaluation.proposal_id == as_uuid(proposal_id))
        .order_by(Evaluation.recorded_at.desc(), Evaluation.event_seq.desc())
    )
    return session.execute(stmt).scalars().first()


__all__ = [
    "EvaluationOutcome",
    "MetricSpec",
    "evaluate_proposal",
    "load_latest_evaluation",
]
