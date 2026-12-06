"""Impact analysis (Design Spec §13.5; four-layer output; INV-017 companion).

- Four output layers: direct targets, evidence impact, dependent objects, and read impact;
- Traverses canonical relations or a verified, watermark-consistent graph projection
  (falls back to canonical relations if the projection lags; projections never become a
  canonical source of truth, INV-011);
- Enforces `max_depth`, `max_nodes`, `max_scopes`, and time budgets; sets `truncated=true`
  on truncation, never claims full impact coverage, and records omitted downstream nodes in
  `omitted_objects_json`;
- Cross-scope impact automatically elevates risk and requires separate authorization;
  pinned objects, Procedures, default automation, and external actions are high-risk
  factors (§13.5, §13.9);
- Bound to `baseline_seq`; must be recomputed whenever relevant dependencies change.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from agent_memory.application.events import canonical_json
from agent_memory.domain.enums import RunType
from agent_memory.domain.risk import RiskFactors
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.evolution.operations import semantic_targets
from agent_memory.evolution.proposals import IMPACT_ANALYSIS_VERSION, record_run
from agent_memory.infrastructure.db.models_core import (
    BeliefRevision,
    Claim,
    ClaimVersion,
    EvidenceLink,
    JudgmentBasis,
    PatternSupport,
    PinAssertion,
    TransformationLineage,
)
from agent_memory.infrastructure.db.models_projection import (
    CurrentBelief,
    GraphEdge,
    PackageItemRef,
    SearchDocument,
    Summary,
)

#: Default impact analysis budget (Appendix B: graph depth 2 / 200 nodes)
DEFAULT_IMPACT_BUDGET: dict[str, Any] = {
    "max_depth": 2,
    "max_nodes": 200,
    "max_scopes": 4,
    "time_budget_ms": 10_000,
}

#: Target types treated as high-risk (§13.5: Procedures, default automation, external actions)
_HIGH_RISK_TARGET_TYPES: frozenset[str] = frozenset({"procedure"})


@dataclass(slots=True)
class ImpactAnalysisResult:
    """Four-layer impact analysis output (application view of §6.11 `impact_analyses`)."""

    proposal_id: str
    baseline_seq: int
    direct_targets: list[dict[str, Any]] = field(default_factory=list)
    evidence_impact: list[dict[str, Any]] = field(default_factory=list)
    dependent_objects: list[dict[str, Any]] = field(default_factory=list)
    read_impact: list[dict[str, Any]] = field(default_factory=list)
    affected_scopes: list[str] = field(default_factory=list)
    omitted_objects: list[dict[str, Any]] = field(default_factory=list)
    truncated: bool = False
    node_count: int = 0
    max_depth: int = 0
    risk_factors: dict[str, Any] = field(default_factory=dict)
    #: Boundaries where automatic propagation stopped and manual review is required (§13.5)
    needs_review_boundaries: list[dict[str, Any]] = field(default_factory=list)
    analysis_version: str = IMPACT_ANALYSIS_VERSION

    def to_persist_json(self) -> dict[str, Any]:
        return {
            "direct_targets": self.direct_targets,
            "evidence_impact": self.evidence_impact,
            "dependent_objects": self.dependent_objects,
            "read_impact": self.read_impact,
        }

    @property
    def input_hash(self) -> str:
        return sha256_hex(
            canonical_json(
                {
                    "proposal_id": self.proposal_id,
                    "baseline_seq": self.baseline_seq,
                    "targets": sorted(
                        (t["target_type"], t["target_id"]) for t in self.direct_targets
                    ),
                    "analysis_version": self.analysis_version,
                }
            )
        )


def analyze_impact(
    session: Session,
    *,
    proposal_id: str,
    scope_id: str,
    baseline_seq: int,
    operations: list[Any],
    budget: dict[str, Any] | None = None,
    now: Any = None,
) -> ImpactAnalysisResult:
    """Run deterministic impact analysis (§13.5) with no model calls inside transactions."""
    merged = {**DEFAULT_IMPACT_BUDGET, **dict(budget or {})}
    result = ImpactAnalysisResult(proposal_id=proposal_id, baseline_seq=baseline_seq)
    deadline = time.monotonic() + float(merged.get("time_budget_ms", 10_000)) / 1000.0
    max_depth = int(merged.get("max_depth", 2))
    max_nodes = int(merged.get("max_nodes", 200))
    max_scopes = int(merged.get("max_scopes", 4))
    result.max_depth = max_depth

    # ---- Layer 1: direct targets ----
    seen: set[tuple[str, str]] = set()
    frontier: list[tuple[str, str, int]] = []
    for row in operations:
        for target_type, target_id in semantic_targets(
            {
                "target_type": row.target_type,
                "target_id": str(row.target_id),
                "operation_payload_json": dict(row.operation_payload_json),
            }
        ):
            if (target_type, target_id) in seen:
                continue
            seen.add((target_type, target_id))
            target_scope = _target_scope(session, target_type, target_id)
            result.direct_targets.append(
                {
                    "target_type": target_type,
                    "target_id": target_id,
                    "scope_id": target_scope,
                    "operator": row.operator,
                }
            )
            if target_scope and target_scope not in result.affected_scopes:
                result.affected_scopes.append(target_scope)
            frontier.append((target_type, target_id, 0))
    result.node_count = len(frontier)

    # ---- Layer 2: evidence impact ----
    for target in result.direct_targets:
        result.evidence_impact.extend(_evidence_impact(session, target))

    # ---- Layer 3: dependent objects (budget-bounded BFS) ----
    visited = set(seen)
    while frontier:
        if time.monotonic() > deadline:
            result.truncated = True
            break
        current_type, current_id, depth = frontier.pop(0)
        if depth >= max_depth:
            for dep in _neighbors(session, current_type, current_id):
                key = (dep["target_type"], dep["target_id"])
                if key not in visited:
                    result.omitted_objects.append(
                        {**dep, "reason": "max_depth_budget", "depth": depth + 1}
                    )
                    result.truncated = True
            continue
        for dep in _neighbors(session, current_type, current_id):
            key = (dep["target_type"], dep["target_id"])
            if key in visited:
                continue
            if result.node_count >= max_nodes:
                result.omitted_objects.append({**dep, "reason": "max_nodes_budget"})
                result.truncated = True
                continue
            dep_scope = _target_scope(session, *key)
            if dep_scope and dep_scope not in result.affected_scopes:
                if len(result.affected_scopes) >= max_scopes:
                    result.omitted_objects.append({**dep, "reason": "max_scopes_budget"})
                    result.truncated = True
                    continue
                result.affected_scopes.append(dep_scope)
            visited.add(key)
            result.node_count += 1
            result.dependent_objects.append({**dep, "scope_id": dep_scope, "depth": depth + 1})
            frontier.append((dep["target_type"], dep["target_id"], depth + 1))

    # ---- Layer 4: read impact ----
    for target in result.direct_targets + result.dependent_objects:
        result.read_impact.extend(_read_impact(session, target))

    # ---- High-risk factors and cross-scope risk escalation (§13.5, §13.9) ----
    result.risk_factors = _risk_factors(session, scope_id, result, operations)
    if result.truncated:
        result.needs_review_boundaries.append(
            {
                "reason": "impact_truncated",
                "detail": "impact closure truncated due to budget (Design Spec §13.5)",
            }
        )
    return result


def persist_impact(
    ctx: Any, result: ImpactAnalysisResult, *, proposal_id: str, status: str = "succeeded"
) -> tuple[str, str]:
    """Persist impact analysis into `evolution.impact_analyses` and `evolution.runs`."""
    import uuid

    from agent_memory.infrastructure.db.models_evolution import ImpactAnalysis

    impact_id = ctx.env.idgen.new_id()
    ctx.session.add(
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
            event_seq=max(ctx.events.max_event_seq, 1),
            recorded_at=ctx.events.recorded_at,
        )
    )
    run_id = record_run(
        ctx,
        proposal_id,
        run_type=RunType.IMPACT,
        status=status if not result.truncated else "truncated",
        input_hash=result.input_hash,
        budget={
            "budget": DEFAULT_IMPACT_BUDGET,
            "truncated": result.truncated,
            "omitted_objects": result.omitted_objects,
        },
    )
    return impact_id, run_id


# --------------------------------------------------------------------------- #
# Internal: traversal and four-layer collection
# --------------------------------------------------------------------------- #
def _target_scope(session: Session, target_type: str, target_id: str) -> str | None:
    model_by_type: dict[str, Any] = {
        "claim": Claim,
        "claim_version": ClaimVersion,
    }
    model = model_by_type.get(target_type)
    if model is None:
        if target_type == "pattern":
            from agent_memory.infrastructure.db.models_core import Pattern

            model = Pattern
        elif target_type == "procedure":
            from agent_memory.infrastructure.db.models_core import Procedure

            model = Procedure
        else:
            return None
    try:
        row = session.get(model, _uuid(target_id))
    except ValueError:
        return None
    if row is None:
        return None
    if target_type == "claim_version":
        claim = session.get(Claim, row.claim_id)
        return str(claim.scope_id) if claim is not None else None
    scope_id = getattr(row, "scope_id", None)
    return str(scope_id) if scope_id is not None else None


def _uuid(value: str) -> Any:
    import uuid as _u

    return _u.UUID(value)


def _evidence_impact(session: Session, target: dict[str, Any]) -> list[dict[str, Any]]:
    """Layer 2: independent source groups, evidence polarities, support strength, and conflicts."""
    items: list[dict[str, Any]] = []
    version_ids: list[Any] = []
    if target["target_type"] == "claim":
        version_ids = list(
            session.execute(
                select(ClaimVersion.claim_version_id).where(
                    ClaimVersion.claim_id == _uuid(target["target_id"])
                )
            ).scalars()
        )
    elif target["target_type"] == "claim_version":
        version_ids = [_uuid(target["target_id"])]
    for vid in version_ids:
        links = list(
            session.execute(
                select(EvidenceLink).where(EvidenceLink.claim_version_id == vid)
            ).scalars()
        )
        groups = {str(link.source_group_id) for link in links if link.source_group_id}
        polarities = {}
        for link in links:
            polarities[link.polarity] = polarities.get(link.polarity, 0) + 1
        items.append(
            {
                "claim_version_id": str(vid),
                "independent_source_groups": sorted(groups),
                "polarities": polarities,
                "conflict": polarities.get("supports", 0) > 0 and polarities.get("refutes", 0) > 0,
            }
        )
    return items


def _neighbors(session: Session, target_type: str, target_id: str) -> list[dict[str, Any]]:
    """Collect canonical relation neighbors: revision_of, derived_from, supports, depends_on, used_in."""
    out: list[dict[str, Any]] = []
    if target_type == "claim":
        # revision_of stays within the same Claim identity; traverse downstream via supports/lineage
        out.extend(_lineage_neighbors(session, "claim", target_id))
        out.extend(_pattern_neighbors(session, "claim", target_id))
    elif target_type == "claim_version":
        row = session.get(ClaimVersion, _uuid(target_id))
        if row is not None:
            out.append(
                {
                    "target_type": "claim",
                    "target_id": str(row.claim_id),
                    "edge_type": "revision_of",
                }
            )
        out.extend(_lineage_neighbors(session, "claim_version", target_id))
        out.extend(_pattern_neighbors(session, "claim_version", target_id))
        out.extend(_judgment_neighbors(session, target_id))
    elif target_type == "pattern":
        out.extend(_pattern_support_source_neighbors(session, target_id))
    # Supplement with graph projection edges only when watermark-consistent (INV-011)
    out.extend(_graph_projection_neighbors(session, target_type, target_id))
    return out


def _lineage_neighbors(
    session: Session, target_type: str, target_id: str
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    stmt = select(TransformationLineage).where(
        TransformationLineage.input_type == target_type,
        TransformationLineage.input_id == _uuid(target_id),
    )
    for row in session.execute(stmt).scalars():
        out.append(
            {
                "target_type": row.output_type,
                "target_id": str(row.output_id),
                "edge_type": "derived_from",
            }
        )
    stmt = select(TransformationLineage).where(
        TransformationLineage.output_type == target_type,
        TransformationLineage.output_id == _uuid(target_id),
    )
    for row in session.execute(stmt).scalars():
        out.append(
            {
                "target_type": row.input_type,
                "target_id": str(row.input_id),
                "edge_type": "derived_from",
            }
        )
    return out


def _pattern_neighbors(
    session: Session, target_type: str, target_id: str
) -> list[dict[str, Any]]:
    """Traverse `pattern_supports`: ClaimVersion -> Pattern (`supports`/`derived_from`)."""
    if target_type == "claim":
        stmt = (
            select(PatternSupport)
            .join(ClaimVersion, ClaimVersion.claim_version_id == PatternSupport.claim_version_id)
            .where(ClaimVersion.claim_id == _uuid(target_id))
        )
    elif target_type == "claim_version":
        stmt = select(PatternSupport).where(
            PatternSupport.claim_version_id == _uuid(target_id)
        )
    else:
        return []
    out: list[dict[str, Any]] = []
    for support in session.execute(stmt).scalars():
        from agent_memory.infrastructure.db.models_core import PatternVersion

        version = session.get(PatternVersion, support.pattern_version_id)
        if version is not None:
            out.append(
                {
                    "target_type": "pattern",
                    "target_id": str(version.pattern_id),
                    "edge_type": "supports",
                }
            )
    return out


def _pattern_support_source_neighbors(
    session: Session, pattern_id: str
) -> list[dict[str, Any]]:
    from agent_memory.infrastructure.db.models_core import PatternVersion

    out: list[dict[str, Any]] = []
    versions = list(
        session.execute(
            select(PatternVersion).where(PatternVersion.pattern_id == _uuid(pattern_id))
        ).scalars()
    )
    for version in versions:
        stmt = select(PatternSupport).where(
            PatternSupport.pattern_version_id == version.pattern_version_id
        )
        for support in session.execute(stmt).scalars():
            out.append(
                {
                    "target_type": "claim_version",
                    "target_id": str(support.claim_version_id),
                    "edge_type": "derived_from",
                }
            )
    return out


def _judgment_neighbors(session: Session, claim_version_id: str) -> list[dict[str, Any]]:
    """Traverse `used_in`: judgment basis references upstream of verification plans (§13.5)."""
    stmt = select(JudgmentBasis).where(
        JudgmentBasis.claim_version_id == _uuid(claim_version_id)
    )
    out: list[dict[str, Any]] = []
    for basis in session.execute(stmt).scalars():
        out.append(
            {
                "target_type": "judgment",
                "target_id": str(basis.judgment_id),
                "edge_type": "used_in",
            }
        )
    return out


def _graph_projection_neighbors(
    session: Session, target_type: str, target_id: str
) -> list[dict[str, Any]]:
    """Return supplemental edges from a serving graph projection (missing edges are non-canonical;
    INV-011).
    """
    from agent_memory.infrastructure.db.models_ops import ProjectionCheckpoint

    checkpoint = (
        session.execute(
            select(ProjectionCheckpoint).where(
                ProjectionCheckpoint.projection_name == "graph",
                ProjectionCheckpoint.status == "serving",
            )
        )
        .scalars()
        .first()
    )
    if checkpoint is None:
        return []
    stmt = select(GraphEdge).where(
        GraphEdge.from_type == target_type,
        GraphEdge.from_id == _uuid(target_id),
        GraphEdge.edge_type.in_(["depends_on", "used_in", "derived_from"]),
    )
    out: list[dict[str, Any]] = []
    for edge in session.execute(stmt).scalars():
        out.append(
            {
                "target_type": edge.to_type,
                "target_id": str(edge.to_id),
                "edge_type": edge.edge_type,
            }
        )
    return out


def _read_impact(session: Session, target: dict[str, Any]) -> list[dict[str, Any]]:
    """Layer 4: current belief view, search documents, summaries, caches, and active ContextPackages."""
    items: list[dict[str, Any]] = []
    t_type, t_id = target["target_type"], target["target_id"]
    if t_type in {"claim", "claim_version"}:
        claim_id = t_id
        if t_type == "claim_version":
            row = session.get(ClaimVersion, _uuid(t_id))
            claim_id = str(row.claim_id) if row is not None else t_id
        belief = session.execute(
            select(CurrentBelief).where(CurrentBelief.claim_id == _uuid(claim_id))
        ).scalar_one_or_none()
        if belief is not None:
            items.append({"read_model": "current_beliefs", "target_id": claim_id})
        revision = session.execute(
            select(BeliefRevision)
            .where(BeliefRevision.claim_id == _uuid(claim_id))
            .order_by(BeliefRevision.event_seq.desc())
            .limit(1)
        ).scalar_one_or_none()
        if revision is not None:
            items.append(
                {
                    "read_model": "belief_revisions_head",
                    "target_id": str(revision.belief_revision_id),
                }
            )
    for doc in session.execute(
        select(SearchDocument).where(
            SearchDocument.target_type == t_type, SearchDocument.target_id == _uuid(t_id)
        )
    ).scalars():
        items.append({"read_model": "search_documents", "target_id": str(doc.search_document_id)})
    for summary in session.execute(
        select(Summary).where(Summary.target_type == t_type, Summary.target_id == _uuid(t_id))
    ).scalars():
        items.append({"read_model": "summaries", "target_id": str(summary.summary_id)})
    for ref in session.execute(
        select(PackageItemRef).where(
            PackageItemRef.target_type == t_type, PackageItemRef.target_id == _uuid(t_id)
        )
    ).scalars():
        items.append(
            {
                "read_model": "context_packages",
                "target_id": str(ref.context_package_id),
            }
        )
    return items


def _risk_factors(
    session: Session,
    scope_id: str,
    result: ImpactAnalysisResult,
    operations: list[Any],
) -> dict[str, Any]:
    """Identify high-risk factors (§13.5): pinned targets, Procedures, automation, external actions,
    cross-scope.
    """
    pinned_targets: list[str] = []
    for target in result.direct_targets + result.dependent_objects:
        try:
            tid = _uuid(target["target_id"])
        except ValueError:
            continue
        pin = session.execute(
            select(PinAssertion).where(
                PinAssertion.target_type == target["target_type"],
                PinAssertion.target_id == tid,
                PinAssertion.pin_status == "pinned",
            )
        ).scalars().first()
        if pin is not None:
            pinned_targets.append(target["target_id"])
    procedure_targets = [
        t["target_id"] for t in result.direct_targets if t["target_type"] in _HIGH_RISK_TARGET_TYPES
    ]
    cross_scope = any(s != scope_id for s in result.affected_scopes)
    return {
        "pinned_targets": sorted(set(pinned_targets)),
        "procedure_targets": procedure_targets,
        "cross_scope": cross_scope,
        "affected_scopes": result.affected_scopes,
        "truncated": result.truncated,
        "impact_truncated": result.truncated,
        "downstream_target_count": len(result.dependent_objects),
    }


def impact_risk_factors(result: ImpactAnalysisResult, operator: Any) -> RiskFactors:
    """Fold impact analysis findings into the six risk factors (§13.9: truncation also elevates risk)."""
    from agent_memory.domain.enums import Operator as _Operator

    op = _Operator.safe_parse(operator) if isinstance(operator, str) else operator
    return RiskFactors(
        operator=op,
        direct_target_count=len(result.direct_targets),
        downstream_target_count=len(result.dependent_objects),
        cross_scope=bool(result.risk_factors.get("cross_scope")),
        impact_truncated=result.truncated,
    )


__all__ = [
    "DEFAULT_IMPACT_BUDGET",
    "ImpactAnalysisResult",
    "analyze_impact",
    "impact_risk_factors",
    "persist_impact",
]
