"""Counterevidence search (Design Spec §13.4 eight requirements; INV-017 foundation).

Counterevidence search is an independent step and must not simply ask the model "is this
correct?" inside the candidate-generation context. Minimum requirements (§13.4):

1. Query refuting `EvidenceLink` rows and unresolved conflicts on target Claims/Patterns;
2. Construct queries for negation, temporal change, subject difference, unit difference,
   exceptions, and boundary conditions;
3. Search across independent source groups without amplifying same-source reposts;
4. For `merge`, specifically check identity, time, subject, and scope/definition basis;
5. For `generalize`, specifically search coverage boundaries and failure trajectories;
6. For Procedures, specifically search contraindications, dangerous steps, and tool
   version changes;
7. Persist queries, budgets, candidates, filtering reasons, and undecidable items;
8. Absence of counterevidence only means none was found in the current search and must
   never be presented as proof of truth.

When budget exhaustion leaves coverage incomplete, R2+ proposals cannot auto-approve
(`budget_exhausted` is consumed by `gates`). Queries carry only target identities and
operator metadata, never the candidate-generation context.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from agent_memory.application.events import canonical_json
from agent_memory.domain.enums import EvidencePolarity, Operator, RunType
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.evolution.operations import semantic_targets
from agent_memory.evolution.proposals import (
    COUNTEREVIDENCE_STRATEGY_VERSION,
    load_operations,
    record_run,
)
from agent_memory.infrastructure.db.models_core import (
    Claim,
    ClaimVersion,
    EvidenceLink,
    PatternSupport,
    PatternVersion,
    ProcedureVersion,
)

#: Default counterevidence search budget (Appendix B: narrow scope & record omissions on exhaustion)
DEFAULT_SEARCH_BUDGET: dict[str, Any] = {
    "max_queries": 16,
    "max_candidates_per_query": 20,
    "time_budget_ms": 30_000,
}

#: Eight mandatory base query kinds (Design Spec §13.4 items 1–2)
BASE_QUERY_KINDS: tuple[str, ...] = (
    "refute_links",
    "unresolved_conflicts",
    "negation",
    "temporal_change",
    "subject_difference",
    "unit_difference",
    "exception",
    "boundary",
)

#: Operator-specific supplemental queries (Design Spec §13.4 items 4–6)
OPERATOR_QUERY_KINDS: dict[Operator, tuple[str, ...]] = {
    Operator.MERGE: ("merge_identity", "merge_time", "merge_subject", "merge_scope_basis"),
    Operator.GENERALIZE: ("coverage_boundary", "failure_trajectory"),
    Operator.PROMOTE: ("contraindication", "dangerous_step", "tool_version_change"),
    Operator.DEMOTE: ("contraindication", "tool_version_change"),
}


@dataclass(slots=True)
class CounterevidenceQuery:
    """One executed or planned counterevidence query (§13.4-7: persist queries)."""

    query_id: str
    kind: str
    description: str
    target_type: str
    target_id: str
    #: Matched candidates (canonical references; never copy plaintext)
    candidates: list[dict[str, Any]] = field(default_factory=list)
    #: Filtering rationale (§13.4-7)
    filtered: list[dict[str, Any]] = field(default_factory=list)
    #: Undecidable items (§13.4-7)
    undecidable: list[dict[str, Any]] = field(default_factory=list)

    def to_json(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "kind": self.kind,
            "description": self.description,
            "target_type": self.target_type,
            "target_id": self.target_id,
            "candidates": self.candidates,
            "filtered": self.filtered,
            "undecidable": self.undecidable,
        }


@dataclass(slots=True)
class CounterevidenceReport:
    """Counterevidence search report (input to `EvolutionRun` and `Evaluation`; §13.4)."""

    proposal_id: str
    strategy_version: str
    queries: list[CounterevidenceQuery] = field(default_factory=list)
    budget: dict[str, Any] = field(default_factory=dict)
    #: Independent source group aggregation (§13.4-3: do not amplify reposts)
    independent_source_groups: list[str] = field(default_factory=list)
    coverage_complete: bool = True
    budget_exhausted: bool = False
    truncated: bool = False
    #: §13.4-8: absence of counterevidence is never proof of truth (always False)
    proof_established: bool = False
    conclusion: str = ""

    def to_json(self) -> dict[str, Any]:
        return {
            "proposal_id": self.proposal_id,
            "strategy_version": self.strategy_version,
            "queries": [q.to_json() for q in self.queries],
            "budget": self.budget,
            "independent_source_groups": self.independent_source_groups,
            "coverage_complete": self.coverage_complete,
            "budget_exhausted": self.budget_exhausted,
            "truncated": self.truncated,
            # §13.4-8: always state "none found in current search", never claim proof of truth
            "proof_established": self.proof_established,
            "conclusion": self.conclusion,
            "no_counterevidence_found_is_not_proof": True,
        }

    @property
    def found_any(self) -> bool:
        return any(q.candidates for q in self.queries)

    @property
    def input_hash(self) -> str:
        return sha256_hex(
            canonical_json(
                {
                    "proposal_id": self.proposal_id,
                    "strategy_version": self.strategy_version,
                    "queries": sorted(q.kind for q in self.queries),
                }
            )
        )


def build_queries(
    session: Session, *, proposal_id: str, operations: list[Any]
) -> list[CounterevidenceQuery]:
    """Construct counterevidence queries (Design Spec §13.4 items 1–6).

    Depends strictly on target identities and operators (isolated from candidate generation);
    appends specialized queries for `merge`, `generalize`, and Procedures.
    """
    queries: list[CounterevidenceQuery] = []
    seen_targets: set[tuple[str, str]] = set()
    extra_kinds: list[str] = []
    for row in operations:
        for kind in OPERATOR_QUERY_KINDS.get(Operator.safe_parse(row.operator), ()):
            if kind not in extra_kinds:
                extra_kinds.append(kind)
        for target_type, target_id in semantic_targets(
            {
                "target_type": row.target_type,
                "target_id": str(row.target_id),
                "operation_payload_json": dict(row.operation_payload_json),
            }
        ):
            seen_targets.add((target_type, target_id))

    kinds = [*BASE_QUERY_KINDS, *extra_kinds]
    for kind in kinds:
        for target_type, target_id in sorted(seen_targets):
            if kind in OPERATOR_QUERY_KINDS.get(Operator.MERGE, ()) and target_type != "claim":
                continue
            queries.append(
                CounterevidenceQuery(
                    query_id=f"{kind}:{target_type}:{target_id}",
                    kind=kind,
                    description=_DESCRIPTIONS[kind],
                    target_type=target_type,
                    target_id=target_id,
                )
            )
    return queries


_DESCRIPTIONS: dict[str, str] = {
    "refute_links": "Refuting EvidenceLinks and unresolved conflicts on target (Design Spec §13.4-1)",
    "unresolved_conflicts": (
        "Unresolved conflicts with both supporting and refuting evidence (Design Spec §13.4-1)"
    ),
    "negation": "Negation-constructed query (Design Spec §13.4-2)",
    "temporal_change": "Temporal-change query (Design Spec §13.4-2)",
    "subject_difference": "Subject-difference query (Design Spec §13.4-2)",
    "unit_difference": "Unit-difference query (Design Spec §13.4-2)",
    "exception": "Exception-constructed query (Design Spec §13.4-2)",
    "boundary": "Boundary-condition query (Design Spec §13.4-2)",
    "merge_identity": "Merge identity check (Design Spec §13.4-4)",
    "merge_time": "Merge valid-time check (Design Spec §13.4-4)",
    "merge_subject": "Merge subject check (Design Spec §13.4-4)",
    "merge_scope_basis": "Merge definition/basis check (Design Spec §13.4-4)",
    "coverage_boundary": "Generalize coverage boundary check (Design Spec §13.4-5)",
    "failure_trajectory": "Generalize failure trajectory check (Design Spec §13.4-5)",
    "contraindication": "Procedure contraindication check (Design Spec §13.4-6)",
    "dangerous_step": "Procedure dangerous step check (Design Spec §13.4-6)",
    "tool_version_change": "Procedure tool version drift check (Design Spec §13.4-6)",
}


def execute_query(
    session: Session,
    query: CounterevidenceQuery,
    *,
    budget: dict[str, Any],
) -> None:
    """Execute one counterevidence query via deterministic SQL (no model calls; INV-016)."""
    handler = _QUERY_HANDLERS.get(query.kind)
    if handler is None:
        query.undecidable.append({"reason": "no_handler", "kind": query.kind})
        return
    handler(session, query, budget)


def search_counterevidence(
    session: Session,
    *,
    proposal_id: str,
    env: Any,
    budget: dict[str, Any] | None = None,
) -> CounterevidenceReport:
    """Run counterevidence search (§13.4) and return report; called inside a short transaction."""
    from agent_memory.evolution.proposals import load_proposal

    proposal = load_proposal(session, proposal_id)
    operations = load_operations(session, proposal_id)
    merged = {**DEFAULT_SEARCH_BUDGET, **dict(budget or {})}
    report = CounterevidenceReport(
        proposal_id=proposal_id,
        strategy_version=COUNTEREVIDENCE_STRATEGY_VERSION,
        budget=merged,
    )
    queries = build_queries(session, proposal_id=proposal_id, operations=operations)
    max_queries = int(merged.get("max_queries", 16))
    if len(queries) > max_queries:
        # Budget exhausted: narrow scope and record omission explicitly (Appendix B); never drop silently
        report.truncated = True
        report.budget_exhausted = True
        report.coverage_complete = False
        queries = queries[:max_queries]
    for query in queries:
        execute_query(session, query, budget=merged)
        if len(query.candidates) > int(merged.get("max_candidates_per_query", 20)):
            query.candidates = query.candidates[: int(merged.get("max_candidates_per_query", 20))]
            query.undecidable.append({"reason": "candidate_budget_exhausted"})
            report.truncated = True
            report.coverage_complete = False
        report.queries.append(query)

    # §13.4-3: aggregate across independent source groups without amplifying reposts
    groups: set[str] = set()
    for query in report.queries:
        for cand in query.candidates:
            group = cand.get("source_group_id")
            groups.add(str(group) if group else f"ungrouped:{cand.get('evidence_link_id')}")
    report.independent_source_groups = sorted(groups)

    if report.found_any:
        report.conclusion = (
            "Counterevidence candidates found: route to manual review or specialization "
            "(Design Spec §13.11); absence of counterevidence must not be presented as "
            "proof of truth (Design Spec §13.4-8)"
        )
    else:
        report.conclusion = (
            "No counterevidence found in current search; this does not constitute "
            "proof of truth (Design Spec §13.4-8)"
        )
    _ = proposal  # Report is bound to proposal; persisted by the caller
    return report


def persist_report(
    ctx: Any,
    report: CounterevidenceReport,
    *,
    proposal_id: str,
    status: str = "succeeded",
) -> str:
    """Persist a counterevidence run to `evolution.runs` (report stored in `budget_json`; §6.11)."""
    return record_run(
        ctx,
        proposal_id,
        run_type=RunType.COUNTEREVIDENCE,
        status=status,
        input_hash=report.input_hash,
        budget={"budget": report.budget, "report": report.to_json()},
        failure_code="budget_exhausted" if report.budget_exhausted else None,
        failure_detail={"truncated": report.truncated} if report.truncated else None,
    )


# --------------------------------------------------------------------------- #
# Query executors (deterministic; each query records candidates/filtered/undecidable)
# --------------------------------------------------------------------------- #
def _claim_version_ids(session: Session, claim_id: str) -> list[Any]:
    stmt = select(ClaimVersion.claim_version_id).where(
        ClaimVersion.claim_id == _uuid(claim_id)
    )
    return list(session.execute(stmt).scalars())


def _uuid(value: str) -> Any:
    import uuid as _u

    return _u.UUID(value)


def _q_refute_links(session: Session, query: CounterevidenceQuery, budget: dict[str, Any]) -> None:
    """§13.4-1: query active refuting EvidenceLinks on the target."""
    if query.target_type not in {"claim", "claim_version"}:
        return
    if query.target_type == "claim":
        version_ids = _claim_version_ids(session, query.target_id)
    else:
        version_ids = [_uuid(query.target_id)]
    if not version_ids:
        return
    stmt = select(EvidenceLink).where(
        EvidenceLink.claim_version_id.in_(version_ids),
        EvidenceLink.polarity == EvidencePolarity.REFUTES.value,
        EvidenceLink.assertion_status == "active",
    )
    for link in session.execute(stmt).scalars():
        query.candidates.append(_link_candidate(session, link, kind="refute_link"))


def _q_unresolved_conflicts(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-1: detect claim versions with both active supporting and refuting evidence."""
    if query.target_type not in {"claim", "claim_version"}:
        return
    if query.target_type == "claim":
        version_ids = _claim_version_ids(session, query.target_id)
    else:
        version_ids = [_uuid(query.target_id)]
    for vid in version_ids:
        stmt = select(EvidenceLink).where(
            EvidenceLink.claim_version_id == vid, EvidenceLink.assertion_status == "active"
        )
        polarities = {link.polarity for link in session.execute(stmt).scalars()}
        if EvidencePolarity.SUPPORTS.value in polarities and (
            EvidencePolarity.REFUTES.value in polarities
        ):
            query.candidates.append(
                {
                    "kind": "unresolved_conflict",
                    "claim_version_id": str(vid),
                }
            )


def _q_negation(session: Session, query: CounterevidenceQuery, budget: dict[str, Any]) -> None:
    """§13.4-2 negation: same-subject claims with differing normalized content (potential negation)."""
    _q_same_subject_variants(session, query, require_same_range=True, kind="negation_candidate")


def _q_temporal_change(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-2 temporal change: same-subject claims with non-overlapping valid_range."""
    _q_same_subject_variants(session, query, require_same_range=False, kind="temporal_change")


def _q_same_subject_variants(
    session: Session,
    query: CounterevidenceQuery,
    *,
    require_same_range: bool,
    kind: str,
) -> None:
    if query.target_type not in {"claim", "claim_version"}:
        return
    claim_id = query.target_id
    if query.target_type == "claim_version":
        row = session.get(ClaimVersion, _uuid(query.target_id))
        if row is None:
            return
        claim_id = str(row.claim_id)
    claim = session.get(Claim, _uuid(claim_id))
    if claim is None:
        return
    head = _claim_head(session, claim_id)
    stmt = select(Claim).where(
        Claim.subject_key == claim.subject_key,
        Claim.claim_id != _uuid(claim_id),
        Claim.scope_id == claim.scope_id,
    )
    for other in session.execute(stmt).scalars():
        other_head = _claim_head(session, str(other.claim_id))
        if other_head.content_hash == head.content_hash:
            continue
        if require_same_range and other_head.valid_range != head.valid_range:
            continue
        if not require_same_range and other_head.valid_range.overlaps(head.valid_range):
            continue
        query.candidates.append(
            {
                "kind": kind,
                "claim_id": str(other.claim_id),
                "claim_version_id": str(other_head.claim_version_id),
                "source_group_id": None,
            }
        )


def _q_subject_difference(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-2 subject difference: same content hash on a different subject (extrapolation risk)."""
    if query.target_type not in {"claim", "claim_version"}:
        return
    claim_id = query.target_id
    if query.target_type == "claim_version":
        row = session.get(ClaimVersion, _uuid(query.target_id))
        if row is None:
            return
        claim_id = str(row.claim_id)
    head = _claim_head(session, claim_id)
    claim = session.get(Claim, _uuid(claim_id))
    stmt = (
        select(ClaimVersion)
        .join(Claim, Claim.claim_id == ClaimVersion.claim_id)
        .where(
            ClaimVersion.content_hash == head.content_hash,
            Claim.subject_key != claim.subject_key,
            ClaimVersion.scope_id == claim.scope_id,
        )
    )
    for other in session.execute(stmt).scalars():
        query.candidates.append(
            {
                "kind": "subject_difference",
                "claim_id": str(other.claim_id),
                "claim_version_id": str(other.claim_version_id),
            }
        )


def _q_unit_difference(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-2 unit difference: same-subject claims with differing `content_json.unit`."""
    if query.target_type not in {"claim", "claim_version"}:
        return
    claim_id = query.target_id
    if query.target_type == "claim_version":
        row = session.get(ClaimVersion, _uuid(query.target_id))
        if row is None:
            return
        claim_id = str(row.claim_id)
    head = _claim_head(session, claim_id)
    unit = dict(head.content_json or {}).get("unit")
    if unit is None:
        query.undecidable.append({"reason": "no_unit_on_target"})
        return
    claim = session.get(Claim, _uuid(claim_id))
    stmt = (
        select(ClaimVersion)
        .join(Claim, Claim.claim_id == ClaimVersion.claim_id)
        .where(Claim.subject_key == claim.subject_key, Claim.scope_id == claim.scope_id)
    )
    for other in session.execute(stmt).scalars():
        other_unit = dict(other.content_json or {}).get("unit")
        if other_unit is not None and other_unit != unit:
            query.candidates.append(
                {
                    "kind": "unit_difference",
                    "claim_version_id": str(other.claim_version_id),
                    "unit": other_unit,
                    "target_unit": unit,
                }
            )
        elif other_unit is None:
            query.undecidable.append(
                {"reason": "unit_missing", "claim_version_id": str(other.claim_version_id)}
            )


def _q_exception(session: Session, query: CounterevidenceQuery, budget: dict[str, Any]) -> None:
    """§13.4-2 exceptions: Pattern exception/counterexample entries or `content_json.exceptions`."""
    if query.target_type == "pattern":
        stmt = select(PatternVersion).where(
            PatternVersion.pattern_id == _uuid(query.target_id)
        )
        for version in session.execute(stmt).scalars():
            for exc in dict(version.exceptions_json or {}).get("items", []) or []:
                query.candidates.append(
                    {
                        "kind": "exception",
                        "pattern_version_id": str(version.pattern_version_id),
                        "exception": exc,
                    }
                )
        return
    if query.target_type in {"claim", "claim_version"}:
        if query.target_type == "claim":
            version_ids = _claim_version_ids(session, query.target_id)
        else:
            version_ids = [_uuid(query.target_id)]
        for vid in version_ids:
            version = session.get(ClaimVersion, vid)
            if version is not None and (dict(version.content_json or {}).get("exceptions")):
                query.candidates.append(
                    {"kind": "exception", "claim_version_id": str(vid)}
                )


def _q_boundary(session: Session, query: CounterevidenceQuery, budget: dict[str, Any]) -> None:
    """§13.4-2 boundary conditions: Pattern coverage boundaries and unknown regions."""
    if query.target_type != "pattern":
        return
    stmt = select(PatternVersion).where(PatternVersion.pattern_id == _uuid(query.target_id))
    for version in session.execute(stmt).scalars():
        unknown = dict(version.unknown_regions_json or {})
        claimed = dict(version.claimed_coverage_json or {})
        if unknown or claimed.get("boundary"):
            query.candidates.append(
                {
                    "kind": "boundary",
                    "pattern_version_id": str(version.pattern_version_id),
                    "unknown_regions": unknown,
                }
            )


def _q_merge_identity(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-4 merge identity: other Claims sharing `subject_key` (identity conflation risk)."""
    if query.target_type != "claim":
        return
    claim = session.get(Claim, _uuid(query.target_id))
    if claim is None:
        return
    stmt = select(Claim).where(
        Claim.subject_key == claim.subject_key,
        Claim.claim_id != _uuid(query.target_id),
        Claim.scope_id == claim.scope_id,
    )
    for other in session.execute(stmt).scalars():
        query.candidates.append({"kind": "merge_identity", "claim_id": str(other.claim_id)})


def _q_merge_time(session: Session, query: CounterevidenceQuery, budget: dict[str, Any]) -> None:
    """§13.4-4 merge time: incompatible valid-time ranges (§19.7 adversarial case)."""
    _q_same_subject_variants(session, query, require_same_range=False, kind="merge_time")


def _q_merge_subject(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-4 merge subject: identical content on different subjects (subject confusion)."""
    _q_subject_difference(session, query, budget)


def _q_merge_scope_basis(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-4 merge basis: mismatched qualifier keys (`unit`, `condition`, `qualifier`, `definition`)."""
    if query.target_type != "claim":
        return
    head = _claim_head(session, query.target_id)
    basis_keys = ("unit", "condition", "qualifier", "definition")
    target_basis = {k: dict(head.content_json or {}).get(k) for k in basis_keys}
    claim = session.get(Claim, _uuid(query.target_id))
    stmt = select(Claim).where(
        Claim.subject_key == claim.subject_key,
        Claim.claim_id != _uuid(query.target_id),
        Claim.scope_id == claim.scope_id,
    )
    for other in session.execute(stmt).scalars():
        other_head = _claim_head(session, str(other.claim_id))
        other_basis = {k: dict(other_head.content_json or {}).get(k) for k in basis_keys}
        if other_basis != target_basis:
            query.candidates.append(
                {
                    "kind": "merge_scope_basis",
                    "claim_id": str(other.claim_id),
                    "basis": other_basis,
                    "target_basis": target_basis,
                }
            )


def _q_coverage_boundary(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-5 generalize coverage boundary: usage outside claimed coverage."""
    _q_boundary(session, query, budget)


def _q_failure_trajectory(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-5 generalize failure trajectories: include counterexample/failure supports."""
    if query.target_type != "pattern":
        return
    stmt = (
        select(PatternSupport)
        .join(
            PatternVersion,
            PatternVersion.pattern_version_id == PatternSupport.pattern_version_id,
        )
        .where(PatternVersion.pattern_id == _uuid(query.target_id))
    )
    for support in session.execute(stmt).scalars():
        if support.support_role in ("counterexample", "failure") or support.counterexample_status:
            query.candidates.append(
                {
                    "kind": "failure_trajectory",
                    "pattern_support_id": str(support.pattern_support_id),
                    "support_role": support.support_role,
                    "counterexample_status": support.counterexample_status,
                }
            )


def _q_contraindication(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-6 Procedure contraindications."""
    for version in _procedure_versions(session, query):
        items = dict(version.contraindications_json or {}).get("items", []) or []
        for item in items:
            query.candidates.append(
                {
                    "kind": "contraindication",
                    "procedure_version_id": str(version.procedure_version_id),
                    "item": item,
                }
            )


def _q_dangerous_step(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-6 Procedure dangerous steps (high-risk action markers)."""
    for version in _procedure_versions(session, query):
        for step in dict(version.steps_json or {}).get("items", []) or []:
            text = str(step).lower()
            if any(marker in text for marker in ("delete", "rm ", "drop", "grant", "exec")):
                query.candidates.append(
                    {
                        "kind": "dangerous_step",
                        "procedure_version_id": str(version.procedure_version_id),
                        "step": step,
                    }
                )


def _q_tool_version_change(
    session: Session, query: CounterevidenceQuery, budget: dict[str, Any]
) -> None:
    """§13.4-6 tool version drift: mismatch or missing required tool vs. compatible environment."""
    for version in _procedure_versions(session, query):
        tools = dict(version.required_tools_json or {})
        env = dict(version.compatible_environment_json or {})
        if not tools or not env:
            query.undecidable.append(
                {
                    "reason": "tool_or_environment_not_recorded",
                    "procedure_version_id": str(version.procedure_version_id),
                }
            )
            continue
        tool_versions = tools.get("versions", {})
        env_versions = env.get("tool_versions", {})
        for tool, ver in tool_versions.items():
            if tool in env_versions and env_versions[tool] != ver:
                query.candidates.append(
                    {
                        "kind": "tool_version_change",
                        "procedure_version_id": str(version.procedure_version_id),
                        "tool": tool,
                        "expected": ver,
                        "environment": env_versions[tool],
                    }
                )


def _procedure_versions(session: Session, query: CounterevidenceQuery) -> list[ProcedureVersion]:
    if query.target_type != "procedure":
        return []
    stmt = select(ProcedureVersion).where(
        ProcedureVersion.procedure_id == _uuid(query.target_id)
    )
    return list(session.execute(stmt).scalars())


def _claim_head(session: Session, claim_id: str) -> ClaimVersion:
    stmt = (
        select(ClaimVersion)
        .where(ClaimVersion.claim_id == _uuid(claim_id))
        .order_by(ClaimVersion.version_no.desc())
        .limit(1)
    )
    head = session.execute(stmt).scalar_one()
    return head


def _link_candidate(session: Session, link: EvidenceLink, *, kind: str) -> dict[str, Any]:
    """Build an EvidenceLink candidate reference (no body text; source grouping applied at report level)."""
    direct = link.directness
    candidate = {
        "kind": kind,
        "evidence_link_id": str(link.evidence_link_id),
        "claim_version_id": str(link.claim_version_id),
        "source_group_id": str(link.source_group_id) if link.source_group_id else None,
        "directness": direct,
    }
    return candidate


_QUERY_HANDLERS: dict[str, Any] = {
    "refute_links": _q_refute_links,
    "unresolved_conflicts": _q_unresolved_conflicts,
    "negation": _q_negation,
    "temporal_change": _q_temporal_change,
    "subject_difference": _q_subject_difference,
    "unit_difference": _q_unit_difference,
    "exception": _q_exception,
    "boundary": _q_boundary,
    "merge_identity": _q_merge_identity,
    "merge_time": _q_merge_time,
    "merge_subject": _q_merge_subject,
    "merge_scope_basis": _q_merge_scope_basis,
    "coverage_boundary": _q_coverage_boundary,
    "failure_trajectory": _q_failure_trajectory,
    "contraindication": _q_contraindication,
    "dangerous_step": _q_dangerous_step,
    "tool_version_change": _q_tool_version_change,
}


__all__ = [
    "BASE_QUERY_KINDS",
    "CounterevidenceQuery",
    "CounterevidenceReport",
    "DEFAULT_SEARCH_BUDGET",
    "OPERATOR_QUERY_KINDS",
    "build_queries",
    "execute_query",
    "persist_report",
    "search_counterevidence",
]
