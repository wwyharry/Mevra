"""Three-layer attribution (Design Spec §11.4, §11.5, §11.6, §6.8).

- Judgment layer: OutcomeStatus scoring (forbids equating a failed judgment with
  all underlying basis claims being false);
- Evidence layer: AttributionRecord; directness priority rules (§11.4, 5 rules):
  1. Tested targets explicitly listed in the pre-registered VerificationPlan;
  2. Deterministic match between outcome text and Claim subject, predicate, time, and unit;
  3. Judgment basis items whose role is direct support or counterevidence;
  4. Model-assisted assessment (must cite evidence snippets and allow unresolved);
  5. When indeterminate, emit no automatic BeliefRevision and route to human review (needs_review);
- Dependency layer: bounded propagation (§11.5: max depth / max nodes / Scope / time budget,
  persisting both paths and truncation metadata; do not mechanically negate downstream nodes
  with independent support); any resulting BeliefRevision must reference an AttributionRecord
  or manual command rationale (§11.6);
- Attribution records only describe what an outcome is attributed to and do not directly
  rewrite beliefs (§6.8); historical JudgmentSnapshots are immutable (§11.5).

Same-source duplicates do not count as independent (§6.5): `independent_source_groups`
deduplicates by `source_group_id`, while ungrouped links each form their own group (`ungrouped:{id}`).
"""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import select

from agent_memory.application.commands import (
    AppEnv,
    CommandContext,
    as_uuid,
    execute_canonical,
)
from agent_memory.application.dto import AttributeOutcomeRequest, CommandOutcome
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import (
    AssertionStatus,
    AttributionEffect,
    AttributionTargetType,
    AvailabilityStatus,
    BasisRole,
    EpistemicStatus,
    EvidenceDirectness,
    EvidencePolarity,
    OutcomeStatus,
    VerificationStatus,
)
from agent_memory.domain.errors import ResourceNotFoundError, ScopeForbiddenError
from agent_memory.infrastructure.adapters.outcome_adapters import (
    ADAPTER_KIND_MODEL_ASSISTED,
    get_adapter,
)
from agent_memory.infrastructure.db.models_core import (
    BeliefRevision,
    Claim,
    ClaimVersion,
    EvidenceLink,
    JudgmentBasis,
    JudgmentSnapshot,
    OutcomeEvent,
    VerificationPlan,
)
from agent_memory.infrastructure.db.models_projection import GraphEdge

#: Attribution method version (Design Spec §6.8 method_version; upgrades preserve legacy lineage)
METHOD_VERSION = "attribution-v1"

#: Dependency-layer propagation edge types (Design Spec §11.5: depends_on / derived_from / supports)
DEPENDENCY_EDGE_TYPES = ("depends_on", "derived_from", "supports")

#: Judgment-layer scoring mapping (Design Spec §11.4: whether the judgment itself hit)
_JUDGMENT_EFFECT: dict[OutcomeStatus, AttributionEffect] = {
    OutcomeStatus.HIT: AttributionEffect.SUPPORTS,
    OutcomeStatus.MISS: AttributionEffect.REFUTES,
    OutcomeStatus.PARTIAL: AttributionEffect.INCONCLUSIVE,
    OutcomeStatus.INCONCLUSIVE: AttributionEffect.INCONCLUSIVE,
    OutcomeStatus.UNVERIFIABLE: AttributionEffect.INCONCLUSIVE,
}


@dataclass(frozen=True, slots=True)
class PropagationBudget:
    """Dependency-layer propagation budget (Design Spec §11.5: max depth / nodes / time budget)."""

    max_depth: int = 2
    max_nodes: int = 50
    time_budget_ms: int = 200


@dataclass(frozen=True, slots=True)
class PropagationStep:
    """A downstream node reached along a bounded dependency path."""

    node_id: str
    depth: int
    path: tuple[str, ...]
    edge_type: str


@dataclass(frozen=True, slots=True)
class PropagationResult:
    """Propagation result: traversed paths and truncation flags (Design Spec §11.5: persist truncation)."""

    steps: tuple[PropagationStep, ...] = ()
    truncated: bool = False
    omitted_count: int = 0
    truncate_reasons: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class AttributionPolicy:
    """Attribution policy (Design Spec §11.5 budget; §11.6 auto-revision toggle—defaults to needs_review)."""

    budget: PropagationBudget = field(default_factory=PropagationBudget)
    #: Generate downstream BeliefRevision only when policy enables automation
    #: (Design Spec §11.5); default manual review
    auto_revise_downstream: bool = False


DEFAULT_POLICY = AttributionPolicy()


def propagate_downstream(
    edges: Sequence[tuple[str, str, str]],
    roots: Sequence[str],
    budget: PropagationBudget,
    *,
    now_ms: Callable[[], float] | None = None,
) -> PropagationResult:
    """Bounded dependency propagation (Design Spec §11.5): pure BFS within budget, always flags truncation.

    `edges` are `(from_id, to_id, edge_type)` where `from_id` depends on / is derived from /
    supports `to_id` (i.e. `from_id` is downstream of `to_id`). Propagates strictly downstream
    with no unbounded recursion (§11.5 forbidden action).
    """
    clock = now_ms if now_ms is not None else (lambda: time.monotonic() * 1000.0)
    deadline = clock() + budget.time_budget_ms
    downstream: dict[str, list[tuple[str, str]]] = {}
    for from_id, to_id, edge_type in edges:
        downstream.setdefault(to_id, []).append((from_id, edge_type))

    root_set = set(roots)
    visited: set[str] = set(root_set)
    steps: list[PropagationStep] = []
    truncated = False
    omitted = 0
    reasons: list[str] = []
    queue: list[tuple[str, int, tuple[str, ...]]] = [
        (root, 0, (root,)) for root in sorted(root_set)
    ]
    head = 0
    while head < len(queue):
        node_id, depth, path = queue[head]
        head += 1
        if clock() > deadline:
            truncated = True
            reasons.append("time_budget_exceeded")
            omitted += len(queue) - head + len(downstream.get(node_id, ()))
            break
        if depth >= budget.max_depth:
            if downstream.get(node_id):
                truncated = True
                reasons.append("max_depth_reached")
                omitted += len(downstream[node_id])
            continue
        for next_id, edge_type in sorted(downstream.get(node_id, ())):
            if next_id in visited:
                continue
            if len(steps) >= budget.max_nodes:
                truncated = True
                reasons.append("max_nodes_reached")
                omitted += 1
                continue
            visited.add(next_id)
            step_path = (*path, next_id)
            steps.append(
                PropagationStep(
                    node_id=next_id, depth=depth + 1, path=step_path, edge_type=edge_type
                )
            )
            queue.append((next_id, depth + 1, step_path))
    return PropagationResult(
        steps=tuple(steps),
        truncated=truncated,
        omitted_count=omitted,
        truncate_reasons=tuple(dict.fromkeys(reasons)),
    )


def role_effect(role: BasisRole, outcome_status: OutcomeStatus) -> AttributionEffect:
    """Effect mapping for basis role x outcome status (Design Spec §11.4 Rule 3).

    On HIT, supporting basis is supported and counterevidence is weakened; on MISS, the reverse.
    PARTIAL / INCONCLUSIVE / UNVERIFIABLE always yield INCONCLUSIVE (no mechanical side-taking).
    """
    base = _JUDGMENT_EFFECT[outcome_status]
    if role is BasisRole.SUPPORT:
        return base
    if role is BasisRole.COUNTEREVIDENCE:
        if outcome_status is OutcomeStatus.HIT:
            return AttributionEffect.REFUTES
        if outcome_status is OutcomeStatus.MISS:
            return AttributionEffect.SUPPORTS
        return AttributionEffect.INCONCLUSIVE
    return AttributionEffect.NEEDS_REVIEW


def deterministic_match(
    result: dict[str, Any], claim_version: ClaimVersion
) -> AttributionEffect | None:
    """Deterministic match on Claim subject, predicate, time, and unit (Design Spec §11.4 Rule 2).

    Performs deterministic field comparisons only; returns None when incomparable (falling through
    to the next priority rule) without guessing.
    """
    content = dict(claim_version.content_json or {})
    subject = result.get("subject")
    predicate = result.get("predicate")
    if not subject or not predicate:
        return None
    if str(content.get("subject") or "") != str(subject):
        return None
    if str(content.get("predicate") or "") != str(predicate):
        return None
    if result.get("unit") is not None and content.get("unit") is not None:
        if str(result["unit"]) != str(content["unit"]):
            return None
    result_value = result.get("value")
    claim_value = content.get("object", content.get("value"))
    if result_value is None or claim_value is None:
        return None
    if str(result_value) == str(claim_value):
        return AttributionEffect.SUPPORTS
    return AttributionEffect.REFUTES


def independent_source_groups(links: Sequence[EvidenceLink]) -> list[str]:
    """Independent source groups (Design Spec §6.5).

    Same-source duplicates are not independent; ungrouped links each form their own group.
    """
    groups: list[str] = []
    for link in links:
        key = (
            str(link.source_group_id)
            if link.source_group_id is not None
            else f"ungrouped:{link.evidence_link_id}"
        )
        if key not in groups:
            groups.append(key)
    return sorted(groups)


def attribute_outcome(
    env: AppEnv,
    req: AttributeOutcomeRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
    policy: AttributionPolicy = DEFAULT_POLICY,
) -> CommandOutcome:
    """Three-layer attribution (Design Spec §11.4): judgment -> evidence -> dependency."""
    method_version = req.method_version or METHOD_VERSION

    payload: dict[str, Any] = {
        "outcome_id": req.outcome_id,
        "method_version": method_version,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        outcome = ctx.session.get(OutcomeEvent, as_uuid(req.outcome_id))
        if outcome is None:
            raise ResourceNotFoundError(
                "outcome not found", context={"outcome_id": req.outcome_id}
            )
        if str(outcome.scope_id) != req.scope_id:
            raise ScopeForbiddenError("outcome belongs to another scope")

        # Idempotency target (Design Spec §12.1: outcome_id + method_version deduplication):
        # return with zero new records if already attributed
        existing = _existing_attribution(ctx, req.outcome_id, method_version)
        if existing:
            return {
                "outcome_id": req.outcome_id,
                "skipped": "already_attributed",
                "attribution_ids": ",".join(existing),
            }

        plan = ctx.session.get(VerificationPlan, outcome.plan_id)
        if plan is None:
            raise ResourceNotFoundError(
                "verification plan not found", context={"plan_id": str(outcome.plan_id)}
            )
        judgment = ctx.session.get(JudgmentSnapshot, plan.judgment_id)
        if judgment is None:
            raise ResourceNotFoundError(
                "judgment not found", context={"judgment_id": str(plan.judgment_id)}
            )
        basis_rows = (
            ctx.session.execute(
                select(JudgmentBasis).where(
                    JudgmentBasis.judgment_id == judgment.judgment_id
                )
            )
            .scalars()
            .all()
        )
        status = OutcomeStatus.safe_parse(outcome.outcome_status)
        result = _result_fields(outcome)
        tested_ids = {
            str(item)
            for item in (plan.source_policy_json or {}).get("tested_claim_version_ids") or []
        }
        links_by_claim = _links_by_claim_version(ctx, [b.claim_version_id for b in basis_rows])
        judgment_groups = independent_source_groups(
            [link for links in links_by_claim.values() for link in links]
        )

        attribution_ids: list[str] = []

        # --- Judgment layer (Design Spec §11.4): whether the judgment itself hit ---
        judgment_record_id = _write_record(
            ctx,
            req,
            method_version=method_version,
            target_type=AttributionTargetType.JUDGMENT,
            target_id=str(judgment.judgment_id),
            directness=EvidenceDirectness.DIRECT,
            effect=_JUDGMENT_EFFECT[status],
            independent_source_groups=judgment_groups,
            dependency_path_json={},
            rationale_json={
                "layer": "judgment",
                "outcome_status": status.value,
                "rule": "outcome_status_scoring",
                "note": "judgment miss does not imply all basis claims are false (Design Spec §11.4)",
            },
        )
        attribution_ids.append(judgment_record_id)

        # --- Evidence layer (Design Spec §11.4 five-rule priority order) ---
        direct_targets: list[str] = []
        for basis in basis_rows:
            claim_version = ctx.session.get(ClaimVersion, basis.claim_version_id)
            if claim_version is None:
                continue
            directness, effect, rule = _evidence_layer_rule(
                basis=basis,
                claim_version=claim_version,
                result=result,
                outcome=outcome,
                status=status,
                tested_ids=tested_ids,
                adapter_key=outcome.adapter_key,
                outcome_value=dict(outcome.outcome_value_json or {}),
            )
            if directness is EvidenceDirectness.DIRECT:
                direct_targets.append(str(claim_version.claim_version_id))
            record_id = _write_record(
                ctx,
                req,
                method_version=method_version,
                target_type=AttributionTargetType.CLAIM_VERSION,
                target_id=str(claim_version.claim_version_id),
                directness=directness,
                effect=effect,
                independent_source_groups=independent_source_groups(
                    links_by_claim.get(claim_version.claim_version_id, [])
                ),
                dependency_path_json={},
                rationale_json={
                    "layer": "evidence",
                    "rule": rule,
                    "basis_role": basis.basis_role,
                    "outcome_status": status.value,
                },
            )
            attribution_ids.append(record_id)

        # --- Dependency layer (Design Spec §11.5 bounded propagation; §11.6 cite attribution) ---
        if direct_targets:
            edges = _fetch_dependency_edges(ctx, req.scope_id, direct_targets, policy.budget)
            propagation = propagate_downstream(
                edges, direct_targets, policy.budget
            )
            tested_groups = set(judgment_groups)
            for step in propagation.steps:
                downstream_groups = _downstream_independent_groups(
                    ctx, step.node_id, tested_groups
                )
                if downstream_groups:
                    # Downstream retains independent support: do not mechanically refute (Design Spec §11.5)
                    effect = AttributionEffect.INCONCLUSIVE
                    note = "independent_support_present"
                else:
                    effect = (
                        AttributionEffect.NEEDS_REVIEW
                        if not policy.auto_revise_downstream
                        else _JUDGMENT_EFFECT[status]
                    )
                    note = "auto_revision" if policy.auto_revise_downstream else "needs_review"
                dependency_path = {
                    "path": list(step.path),
                    "depth": step.depth,
                    "edge_type": step.edge_type,
                    "truncated": propagation.truncated,
                    "omitted_count": propagation.omitted_count,
                    "truncate_reasons": list(propagation.truncate_reasons),
                    "budget": {
                        "max_depth": policy.budget.max_depth,
                        "max_nodes": policy.budget.max_nodes,
                        "time_budget_ms": policy.budget.time_budget_ms,
                    },
                }
                record_id = _write_record(
                    ctx,
                    req,
                    method_version=method_version,
                    target_type=AttributionTargetType.DEPENDENCY,
                    target_id=step.node_id,
                    directness=EvidenceDirectness.INDIRECT,
                    effect=effect,
                    independent_source_groups=sorted(downstream_groups),
                    dependency_path_json=dependency_path,
                    rationale_json={
                        "layer": "dependency",
                        "note": note,
                        "outcome_status": status.value,
                        "independent_support": bool(downstream_groups),
                    },
                )
                attribution_ids.append(record_id)
                if policy.auto_revise_downstream:
                    _auto_revise_downstream(ctx, req, step.node_id, record_id)

        return {
            "outcome_id": req.outcome_id,
            "attribution_ids": ",".join(attribution_ids),
            "method_version": method_version,
        }

    return execute_canonical(
        env,
        operation="judgment.attribute_outcome",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


# --------------------------------------------------------------------------- #
# Internal helpers
# --------------------------------------------------------------------------- #
def _existing_attribution(ctx: CommandContext, outcome_id: str, method_version: str) -> list[str]:
    from agent_memory.infrastructure.db.models_core import AttributionRecord

    rows = (
        ctx.session.execute(
            select(AttributionRecord.attribution_id)
            .where(
                AttributionRecord.outcome_id == as_uuid(outcome_id),
                AttributionRecord.method_version == method_version,
            )
            .order_by(AttributionRecord.event_seq)
        )
        .scalars()
        .all()
    )
    return [str(row) for row in rows]


def _result_fields(outcome: OutcomeEvent) -> dict[str, Any]:
    value = dict(outcome.outcome_value_json or {})
    result = value.get("result_value") or value.get("result") or {}
    return dict(result) if isinstance(result, dict) else {}


def _links_by_claim_version(
    ctx: CommandContext, claim_version_ids: Sequence[Any]
) -> dict[Any, list[EvidenceLink]]:
    if not claim_version_ids:
        return {}
    rows = (
        ctx.session.execute(
            select(EvidenceLink).where(
                EvidenceLink.claim_version_id.in_(list(claim_version_ids)),
                EvidenceLink.assertion_status == AssertionStatus.ACTIVE.value,
            )
        )
        .scalars()
        .all()
    )
    grouped: dict[Any, list[EvidenceLink]] = {}
    for link in rows:
        grouped.setdefault(link.claim_version_id, []).append(link)
    return grouped


def _evidence_layer_rule(
    *,
    basis: JudgmentBasis,
    claim_version: ClaimVersion,
    result: dict[str, Any],
    outcome: OutcomeEvent,
    status: OutcomeStatus,
    tested_ids: set[str],
    adapter_key: str,
    outcome_value: dict[str, Any],
) -> tuple[EvidenceDirectness, AttributionEffect, str]:
    """Directness priority rules (Design Spec §11.4, 5 rules): first match wins, Rule 5 fallback."""
    role = BasisRole.safe_parse(basis.basis_role)
    # 1. Tested targets explicitly listed in the pre-registered VerificationPlan
    if str(claim_version.claim_version_id) in tested_ids:
        effect = (
            role_effect(role, status)
            if role in (BasisRole.SUPPORT, BasisRole.COUNTEREVIDENCE)
            else _JUDGMENT_EFFECT[status]
        )
        return EvidenceDirectness.DIRECT, effect, "rule1_plan_preregistered"
    # 2. Deterministic match between outcome payload and Claim subject, predicate, time, and unit
    matched = deterministic_match(result, claim_version)
    if matched is not None:
        return EvidenceDirectness.DIRECT, matched, "rule2_deterministic_match"
    # 3. Judgment basis items with direct support or counterevidence role
    if role in (BasisRole.SUPPORT, BasisRole.COUNTEREVIDENCE):
        return EvidenceDirectness.DIRECT, role_effect(role, status), "rule3_basis_role"
    # 4. Model-assisted judgment: must provide citations and allow unresolved
    adapter = get_adapter(adapter_key)
    if adapter.kind == ADAPTER_KIND_MODEL_ASSISTED:
        verdict = dict(outcome_value.get("adapter_verdict") or {})
        snippets = verdict.get("evidence_snippets") or []
        if snippets and not verdict.get("undecidable_used"):
            return (
                EvidenceDirectness.INDIRECT,
                _JUDGMENT_EFFECT[status],
                "rule4_model_assisted_cited",
            )
    # 5. Cannot confirm: emit no automatic BeliefRevision; route to manual review (Design Spec §11.4)
    return EvidenceDirectness.UNRESOLVED, AttributionEffect.NEEDS_REVIEW, "rule5_needs_review"


def _fetch_dependency_edges(
    ctx: CommandContext,
    scope_id: str,
    direct_targets: Sequence[str],
    budget: PropagationBudget,
) -> list[tuple[str, str, str]]:
    """Fetch downstream dependency edges level by level (`to_id` = directly tested target).

    Bounded by scope (Design Spec §11.5).
    """
    edges: list[tuple[str, str, str]] = []
    frontier = list(direct_targets)
    seen: set[str] = set(frontier)
    # Fetch one extra boundary layer so the propagator can observe budget truncation (Design Spec §11.5)
    for _depth in range(budget.max_depth + 1):
        if not frontier or len(seen) > budget.max_nodes + 100:
            break
        rows = (
            ctx.session.execute(
                select(GraphEdge).where(
                    GraphEdge.scope_id == as_uuid(scope_id),
                    GraphEdge.edge_type.in_(list(DEPENDENCY_EDGE_TYPES)),
                    GraphEdge.to_id.in_([as_uuid(node) for node in frontier]),
                )
            )
            .scalars()
            .all()
        )
        next_frontier: list[str] = []
        for row in rows:
            from_id = str(row.from_id)
            edges.append((from_id, str(row.to_id), str(row.edge_type)))
            if from_id not in seen:
                seen.add(from_id)
                next_frontier.append(from_id)
        frontier = next_frontier
    return edges


def _downstream_independent_groups(
    ctx: CommandContext, node_id: str, tested_groups: set[str]
) -> list[str]:
    """Independent supporting source groups for a downstream target (Design Spec §6.5, §11.5)."""
    try:
        node_uuid = as_uuid(node_id)
    except Exception:
        return []
    links = (
        ctx.session.execute(
            select(EvidenceLink).where(
                EvidenceLink.claim_version_id == node_uuid,
                EvidenceLink.assertion_status == AssertionStatus.ACTIVE.value,
                EvidenceLink.polarity == EvidencePolarity.SUPPORTS.value,
            )
        )
        .scalars()
        .all()
    )
    return [
        group
        for group in independent_source_groups(links)
        if group not in tested_groups
    ]


def _write_record(
    ctx: CommandContext,
    req: AttributeOutcomeRequest,
    *,
    method_version: str,
    target_type: AttributionTargetType,
    target_id: str,
    directness: EvidenceDirectness,
    effect: AttributionEffect,
    independent_source_groups: list[str],
    dependency_path_json: dict[str, Any],
    rationale_json: dict[str, Any],
) -> str:
    """Write AttributionRecord + ATTRIBUTION_RECORDED event (one event per record; Design Spec §6.7)."""
    from agent_memory.infrastructure.db.models_core import AttributionRecord

    attribution_id = ctx.env.idgen.new_id()
    event_seq = ctx.emit(
        event_type=et.ATTRIBUTION_RECORDED,
        aggregate_type="attribution",
        aggregate_id=attribution_id,
        payload_json={
            "resource_type": "attribution_record",
            "resource_id": attribution_id,
            "outcome_id": req.outcome_id,
            "target_type": target_type.value,
            "target_id": target_id,
            "directness": directness.value,
            "attribution_effect": effect.value,
            "method_version": method_version,
        },
    )
    ctx.session.add(
        AttributionRecord(
            attribution_id=as_uuid(attribution_id),
            outcome_id=as_uuid(req.outcome_id),
            scope_id=as_uuid(req.scope_id),
            target_type=target_type.value,
            target_id=as_uuid(target_id),
            directness=directness.value,
            attribution_effect=effect.value,
            independent_source_groups=independent_source_groups,
            dependency_path_json=dependency_path_json,
            method_version=method_version,
            rationale_json=rationale_json,
            event_seq=event_seq,
            recorded_at=ctx.events.recorded_at,
        )
    )
    return attribution_id


def _auto_revise_downstream(
    ctx: CommandContext,
    req: AttributeOutcomeRequest,
    node_id: str,
    attribution_id: str,
) -> str | None:
    """Downstream re-evaluation when automation is enabled (Design Spec §11.5/§11.6).

    Every generated BeliefRevision must cite its AttributionRecord.
    """
    claim_version = ctx.session.get(ClaimVersion, as_uuid(node_id))
    if claim_version is None:
        return None
    head = ctx.session.execute(
        select(BeliefRevision)
        .where(
            BeliefRevision.scope_id == as_uuid(req.scope_id),
            BeliefRevision.claim_id == claim_version.claim_id,
        )
        .order_by(BeliefRevision.event_seq.desc())
        .limit(1)
        .with_for_update()
    ).scalar_one_or_none()
    if head is not None and str(head.attribution_record_id or "") == attribution_id:
        return None  # Equivalent revision already exists (Design Spec §11.6 idempotency target)
    claim = ctx.session.get(Claim, claim_version.claim_id)
    event_seq = ctx.emit(
        event_type=et.BELIEF_REVISION_APPENDED,
        aggregate_type="claim",
        aggregate_id=str(claim_version.claim_id),
        payload_json={
            "resource_type": "belief_revision",
            "claim_id": str(claim_version.claim_id),
            "reason_code": "attribution_dependency_recheck",
            "attribution_record_id": attribution_id,
        },
    )
    revision = BeliefRevision(
        belief_revision_id=as_uuid(ctx.env.idgen.new_id()),
        claim_id=claim_version.claim_id,
        claim_version_id=claim_version.claim_version_id,
        scope_id=as_uuid(req.scope_id),
        previous_revision_id=head.belief_revision_id if head is not None else None,
        epistemic_status=(
            head.epistemic_status if head is not None else EpistemicStatus.UNKNOWN.value
        ),
        verification_status=(
            head.verification_status
            if head is not None
            else VerificationStatus.UNVERIFIED.value
        ),
        availability_status=AvailabilityStatus.NEEDS_REVIEW.value,
        confidence=None,  # No calibration context -> NULL (Design Spec §8.5)
        calibration_context_id=None,
        reason_code="attribution_dependency_recheck",
        rationale_json={
            "attribution_record_id": attribution_id,
            "claim_subject": claim.subject_key if claim is not None else None,
            "note": (
                "dependency-layer re-evaluation (Design Spec §11.5); "
                "cites AttributionRecord (Design Spec §11.6)"
            ),
        },
        attribution_record_id=as_uuid(attribution_id),
        event_seq=event_seq,
        recorded_at=ctx.events.recorded_at,
    )
    ctx.session.add(revision)
    return str(revision.belief_revision_id)


__all__ = [
    "DEFAULT_POLICY",
    "DEPENDENCY_EDGE_TYPES",
    "METHOD_VERSION",
    "AttributionPolicy",
    "PropagationBudget",
    "PropagationResult",
    "PropagationStep",
    "attribute_outcome",
    "deterministic_match",
    "independent_source_groups",
    "propagate_downstream",
    "role_effect",
]
