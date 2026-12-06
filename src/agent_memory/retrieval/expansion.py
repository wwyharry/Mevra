"""Evidence and conflict expansion (Design Spec §10.2 Stage 6, §10.7 conflict & counterevidence expansion).

Checks at least (§10.7): support/refute links on the exact version; other versions with
the same subject and predicate whose valid ranges/conditions overlap; resolved and
unresolved conflicts; Pattern exceptions, unknown regions, and counterexample status;
Procedure contraindications, stop conditions, and demote/quarantine status; quarantined,
withdrawn, or needs-review direct dependencies; and raw segments relevant to task risk.

Priority order (§10.7): direct refutation & unresolved conflict > key applicability
conditions > direct support > key dependencies > background.
Graph expansion queries `projection.graph_edges` with depth and node bounds (§6.12 / §6.15-10).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.domain.assertion_chain import chain_heads
from agent_memory.domain.enums import AssertionStatus
from agent_memory.infrastructure.db.models_core import (
    Claim,
    ClaimVersion,
    EvidenceLink,
    Pattern,
    PatternSupport,
    PatternVersion,
    Procedure,
    ProcedureVersion,
)
from agent_memory.infrastructure.db.models_projection import GraphEdge
from agent_memory.retrieval.canonical_check import (
    CanonicalFacts,
    ProvenanceFact,
    deleted_tokens,
    load_claim_facts,
    load_segment_facts,
    range_lower,
    range_upper,
)
from agent_memory.retrieval.fusion import FusedEntry, FusedSet

# --------------------------------------------------------------------------- #
# Expansion priority tiers (§10.7 table): 1 is highest
# --------------------------------------------------------------------------- #
PRIORITY_COUNTER_CONFLICT = 1  # Direct refutation and unresolved conflicts
PRIORITY_CONDITIONS = 2  # Key applicability conditions (exceptions/taboos/stop conditions/resolved conflicts)
PRIORITY_SUPPORT = 3  # Direct support
PRIORITY_DEPENDENCIES = 4  # Key dependencies
PRIORITY_BACKGROUND = 5  # Background

# Expansion categories (used in Trace and selection_reason)
CATEGORY_MAIN = "main"
CATEGORY_COUNTER = "counterevidence"
CATEGORY_CONFLICT = "conflict"
CATEGORY_CONDITION = "condition"
CATEGORY_SUPPORT = "support"
CATEGORY_DEPENDENCY = "dependency"
CATEGORY_BACKGROUND = "background"

#: Seed cap for expansion: only the top-N fused entries expand into conflicts/evidence/graph
#: (prevents conflict siblings of low-relevance candidates from crowding out budget under §10.7;
#: changing N requires bumping strategy version in Trace)
MAX_EXPAND_SEEDS = 12

#: Unknown / risk markers (surfaced in `unknowns`)
UNKNOWN_QUARANTINED_DEPENDENCY = "dependency_quarantined"
UNKNOWN_WITHDRAWN_DEPENDENCY = "dependency_withdrawn"
UNKNOWN_NEEDS_REVIEW_DEPENDENCY = "dependency_needs_review"
UNKNOWN_PATTERN_REGION = "pattern_unknown_region"
UNKNOWN_PATTERN_DELETED = "pattern_deleted"
UNKNOWN_PROCEDURE_DEMOTED = "procedure_demoted_or_quarantined"
UNKNOWN_PROCEDURE_DELETED = "procedure_deleted"


@dataclass(frozen=True, slots=True)
class ExpandedItem:
    """Expanded item: canonical facts, category, priority tier, and relations."""

    facts: CanonicalFacts
    category: str
    priority: int
    selection_reason: tuple[str, ...]
    relations: dict[str, list[str]] = field(default_factory=dict)
    extrapolated: bool = False
    unverified_inference: bool = False
    fusion_score: float = 0.0
    pattern_summary: dict[str, Any] | None = None
    procedure_summary: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class ConflictRecord:
    """Conflict entry surfaced in `ContextPackage.conflicts` (Design Spec §10.8)."""

    description: str
    claim_version_ids: tuple[str, ...]
    resolved: bool
    conflict_group: str


@dataclass(frozen=True, slots=True)
class ExpandedSet:
    """Stage 6 output: expanded items, conflicts, unknowns, and graph traversal stats."""

    items: tuple[ExpandedItem, ...]
    conflicts: tuple[ConflictRecord, ...]
    unknowns: tuple[str, ...]
    graph_nodes_visited: int
    graph_depth_reached: int
    graph_truncated: bool

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "item_count": len(self.items),
            "conflict_count": len(self.conflicts),
            "unknowns": list(self.unknowns),
            "graph_nodes_visited": self.graph_nodes_visited,
            "graph_depth_reached": self.graph_depth_reached,
            "graph_truncated": self.graph_truncated,
            "items": [
                {
                    "target_type": it.facts.target_type,
                    "target_id": it.facts.target_id,
                    "target_version_id": it.facts.target_version_id,
                    "category": it.category,
                    "priority": it.priority,
                }
                for it in self.items
            ],
        }


def _as_uuid(value: str) -> uuid.UUID:
    return uuid.UUID(str(value))


def _ranges_overlap(
    a_lower: datetime | None,
    a_upper: datetime | None,
    b_lower: datetime | None,
    b_upper: datetime | None,
) -> bool:
    """Half-open `[)` range overlap test (§5.1). Unbounded ends are treated as overlapping."""
    if a_lower is not None and b_upper is not None and a_lower >= b_upper:
        return False
    if b_lower is not None and a_upper is not None and b_lower >= a_upper:
        return False
    return True


def _plain_facts(
    *,
    target_type: str,
    target_id: str,
    target_version_id: str | None,
    content_text: str,
    content_hash: str,
    event_seq: int,
    provenance: tuple[ProvenanceFact, ...] = (),
    claim_id: str | None = None,
    subject_key: str | None = None,
) -> CanonicalFacts:
    """Lightweight facts for expansion targets (e.g. GraphEdge endpoints without full canonical rows)."""
    return CanonicalFacts(
        target_type=target_type,
        target_id=target_id,
        target_version_id=target_version_id,
        claim_id=claim_id,
        version_no=None,
        content_text=content_text,
        content_hash=content_hash,
        valid_range_lower=None,
        valid_range_upper=None,
        event_seq=event_seq,
        subject_key=subject_key,
        claim_type=None,
        predicate=None,
        source_group_ids=(),
        provenance=provenance,
        is_head=False,
        epistemic_status="unknown",
        verification_status="unverified",
        availability_status="active",
    )


@dataclass(frozen=True, slots=True)
class _EdgeView:
    """Read-only graph edge projection (avoids loading raw tstzrange with infinity in psycopg)."""

    graph_edge_id: str
    from_type: str
    from_id: str
    edge_type: str
    to_type: str
    to_id: str
    source_event_seq: int
    last_event_seq: int


def _edges_around(
    session: Session,
    *,
    nodes: set[tuple[str, str]],
    scope_id: str,
    target_seq: int,
    projection_version: str,
) -> list[_EdgeView]:
    """Fetch bidirectional graph edges incident to `nodes`, bounded by scope and watermark."""
    if not nodes:
        return []
    from_ids = [uuid.UUID(nid) for _, nid in nodes]
    stmt = select(
        GraphEdge.graph_edge_id,
        GraphEdge.from_type,
        GraphEdge.from_id,
        GraphEdge.edge_type,
        GraphEdge.to_type,
        GraphEdge.to_id,
        GraphEdge.source_event_seq,
        GraphEdge.last_event_seq,
    ).where(
        GraphEdge.projection_version == projection_version,
        GraphEdge.scope_id == scope_id,
        GraphEdge.last_event_seq <= target_seq,
        (
            (
                GraphEdge.from_type.in_(sorted({t for t, _ in nodes}))
                & GraphEdge.from_id.in_(from_ids)
            )
            | (
                GraphEdge.to_type.in_(sorted({t for t, _ in nodes}))
                & GraphEdge.to_id.in_(from_ids)
            )
        ),
    ).limit(500)
    _res = session.execute(stmt).all()
    return [
        _EdgeView(
            graph_edge_id=str(row.graph_edge_id),
            from_type=str(row.from_type),
            from_id=str(row.from_id),
            edge_type=str(row.edge_type),
            to_type=str(row.to_type),
            to_id=str(row.to_id),
            source_event_seq=int(row.source_event_seq),
            last_event_seq=int(row.last_event_seq),
        )
        for row in _res
    ]


def _expand_graph(
    session: Session,
    *,
    seed_nodes: set[tuple[str, str]],
    scope_id: str,
    target_seq: int,
    projection_version: str,
    max_depth: int,
    max_nodes: int,
) -> tuple[list[tuple[_EdgeView, int]], set[tuple[str, str]], int, bool]:
    """Depth- and node-bounded BFS (§6.15-10). Returns `(edges_with_depth, nodes, depth_reached,
    truncated)`.
    """
    seen: set[tuple[str, str]] = set(seed_nodes)
    frontier: set[tuple[str, str]] = set(seed_nodes)
    edges_with_depth: list[tuple[_EdgeView, int]] = []
    seen_edge_ids: set[str] = set()
    truncated = False
    depth_reached = 0
    for depth in range(1, max_depth + 1):
        if not frontier:
            break
        edges = _edges_around(
            session,
            nodes=frontier,
            scope_id=scope_id,
            target_seq=target_seq,
            projection_version=projection_version,
        )
        next_frontier: set[tuple[str, str]] = set()
        for edge in edges:
            eid = str(edge.graph_edge_id)
            if eid in seen_edge_ids:
                continue
            seen_edge_ids.add(eid)
            edges_with_depth.append((edge, depth))
            for node in (
                (str(edge.from_type), str(edge.from_id)),
                (str(edge.to_type), str(edge.to_id)),
            ):
                if node not in seen:
                    if len(seen) >= max_nodes:
                        truncated = True
                        continue
                    seen.add(node)
                    next_frontier.add(node)
        depth_reached = depth
        frontier = next_frontier
    return edges_with_depth, seen, depth_reached, truncated


def _evidence_items(
    session: Session,
    *,
    entry: FusedEntry,
    scope_id: str,
    target_seq: int,
    include_counterevidence: bool,
    parent_score: float = 0.0,
) -> tuple[list[ExpandedItem], list[ExpandedItem]]:
    """Support and refute links on the exact claim version (§10.7) -> `(supports, counters)`.

    Assertion chain (§6.5, §8.4): retractions/revisions append new rows sharing
    `link_group_id`; only the chain head is effective. Load full history before taking
    `chain_heads` rather than filtering row-level `assertion_status=active`, so retracted
    evidence never resurrects as supporting provenance (§8.4, §8.5, §10.7).
    """
    facts = entry.facts
    if facts.target_version_id is None or facts.target_type != "claim":
        return [], []
    links = (
        session.execute(
            select(EvidenceLink)
            .where(
                EvidenceLink.claim_version_id == _as_uuid(facts.target_version_id),
                EvidenceLink.event_seq <= target_seq,
            )
            .order_by(EvidenceLink.event_seq)
        )
        .scalars()
        .all()
    )
    supports: list[ExpandedItem] = []
    counters: list[ExpandedItem] = []
    for link in chain_heads(list(links)):
        if link.assertion_status != AssertionStatus.ACTIVE.value:
            continue  # Chain head is retracted or quarantined -> evidence link is inactive
        seg_facts, _ = load_segment_facts(
            session,
            segment_id=link.segment_id,
            scope_id=scope_id,
            target_seq=target_seq,
        )
        if seg_facts is None:
            continue
        is_counter = link.polarity == "refutes"
        if is_counter and not include_counterevidence:
            continue
        if link.evidence_role == "context":
            category, priority = CATEGORY_BACKGROUND, PRIORITY_BACKGROUND
        elif is_counter:
            category, priority = CATEGORY_COUNTER, PRIORITY_COUNTER_CONFLICT
        else:
            category, priority = CATEGORY_SUPPORT, PRIORITY_SUPPORT
        item = ExpandedItem(
            facts=seg_facts,
            category=category,
            priority=priority,
            selection_reason=("evidence_link", link.polarity),
            relations={
                link.polarity: [facts.target_version_id],
            },
            fusion_score=parent_score,
        )
        (counters if is_counter else supports).append(item)
    return supports, counters


def _overlapping_versions(
    session: Session,
    *,
    entry: FusedEntry,
    target_seq: int,
    scope_id: str,
    parent_score: float = 0.0,
) -> list[ExpandedItem]:
    """Other versions sharing subject and predicate with overlapping valid ranges (§10.7)."""
    facts = entry.facts
    if facts.subject_key is None:
        return []
    # Explicit column projection: use lower()/upper() for tstzrange to avoid psycopg infinity issues
    stmt = (
        select(
            ClaimVersion.claim_version_id,
            ClaimVersion.claim_id,
            ClaimVersion.content_hash,
            ClaimVersion.content_json,
            ClaimVersion.event_seq,
            range_lower(ClaimVersion.valid_range).label("valid_lower"),
            range_upper(ClaimVersion.valid_range).label("valid_upper"),
        )
        .join(Claim, Claim.claim_id == ClaimVersion.claim_id)
        .where(
            Claim.scope_id == _as_uuid(scope_id),
            Claim.subject_key == facts.subject_key,
            ClaimVersion.event_seq <= target_seq,
        )
        .limit(200)
    )
    items: list[ExpandedItem] = []
    seen_versions = {facts.target_version_id}
    for row in session.execute(stmt).all():
        vid = str(row.claim_version_id)
        if vid in seen_versions:
            continue
        seen_versions.add(vid)
        other_lower, other_upper = row.valid_lower, row.valid_upper
        if not _ranges_overlap(
            facts.valid_range_lower, facts.valid_range_upper, other_lower, other_upper
        ):
            continue
        content_json = dict(row.content_json or {})
        predicate = content_json.get("predicate")
        if (
            facts.predicate is not None
            and predicate is not None
            and str(predicate) != facts.predicate
        ):
            continue  # Different predicate -> not a same-predicate overlapping version
        other_facts, reason = load_claim_facts(
            session,
            claim_id=row.claim_id,
            claim_version_id=row.claim_version_id,
            scope_id=scope_id,
            target_seq=target_seq,
        )
        if other_facts is None:
            continue
        _ = reason
        is_conflict = other_facts.content_hash != facts.content_hash
        items.append(
            ExpandedItem(
                facts=other_facts,
                category=CATEGORY_CONFLICT if is_conflict else CATEGORY_BACKGROUND,
                priority=PRIORITY_COUNTER_CONFLICT if is_conflict else PRIORITY_BACKGROUND,
                selection_reason=("overlapping_version",),
                relations={},
                fusion_score=parent_score,
            )
        )
    return items


def _dedupe_covered(items: list[ExpandedItem]) -> tuple[ExpandedItem, ...]:
    """Deduplicate covered targets: drop lower-priority items already covered via target or provenance
    (§10.7).

    For example, when a Claim item already covers its raw segment via evidence links,
    the standalone segment item is omitted while provenance remains structured on the Claim (§10.8).
    """
    ordered = sorted(
        items,
        key=lambda it: (
            it.priority,
            -it.fusion_score,
            it.facts.target_type,
            it.facts.target_id,
            it.facts.target_version_id or "",
        ),
    )
    covered: set[str] = set()
    kept: list[ExpandedItem] = []
    for item in ordered:
        tid = item.facts.target_id
        if tid in covered:
            continue
        covered.add(tid)
        if item.facts.target_version_id:
            covered.add(item.facts.target_version_id)
        for prov in item.facts.provenance:
            if prov.segment_id:
                covered.add(prov.segment_id)
        kept.append(item)
    return tuple(kept)


def _conflict_records(
    *,
    items: list[ExpandedItem],
    fused_conflicts: FusedSet,
) -> list[ConflictRecord]:
    """Register conflicts from fusion conflict versions and same-subject overlapping versions (§10.7)."""
    records: list[ConflictRecord] = []
    by_group: dict[str, list[ExpandedItem]] = {}
    for item in items:
        if item.category != CATEGORY_CONFLICT or item.facts.claim_id is None:
            continue
        by_group.setdefault(f"claim:{item.facts.claim_id}", []).append(item)
    for group_id in sorted(by_group):
        members = by_group[group_id]
        version_ids = tuple(sorted(m.facts.target_version_id or "" for m in members))
        unresolved = any(m.facts.epistemic_status in ("unknown", "contested") for m in members)
        records.append(
            ConflictRecord(
                description=f"Same-subject version content conflict ({group_id})",
                claim_version_ids=version_ids,
                resolved=not unresolved,
                conflict_group=group_id,
            )
        )
    for conflict in fused_conflicts.conflict_versions:
        group_id = conflict.conflict_group or ""
        if any(rec.conflict_group == group_id for rec in records):
            continue
        facts = conflict.facts
        unresolved = facts.epistemic_status in ("unknown", "contested")
        records.append(
            ConflictRecord(
                description=f"Temporal-slice multi-version conflict ({group_id})",
                claim_version_ids=(facts.target_version_id or "",),
                resolved=not unresolved,
                conflict_group=group_id,
            )
        )
    return records


def _pattern_items(
    session: Session, *, seed_version_ids: set[str], target_seq: int, scope_id: str
) -> tuple[list[ExpandedItem], list[str]]:
    """Pattern exceptions, unknown regions, and counterexample status (§10.7) -> `(items, unknowns)`.

    Canonical verification (§10.7): the Pattern must belong to the current scope (cross-scope
    patterns are silently filtered so responses never leak other scopes); if the Pattern or
    PatternVersion is tombstoned, skip it and record an unknown (§6.10).
    """
    if not seed_version_ids:
        return [], []
    supports = (
        session.execute(
            select(PatternSupport).where(
                PatternSupport.claim_version_id.in_(
                    [_as_uuid(v) for v in sorted(seed_version_ids)]
                ),
                PatternSupport.event_seq <= target_seq,
            )
        )
        .scalars()
        .all()
    )
    items: list[ExpandedItem] = []
    unknowns: list[str] = []
    seen_patterns: set[str] = set()
    for support in supports:
        pv_id = str(support.pattern_version_id)
        if pv_id in seen_patterns:
            continue
        seen_patterns.add(pv_id)
        # Explicit column projection (avoid loading PatternVersion.valid_range tstzrange directly);
        # join Pattern to verify scope_id against canonical core (§10.7).
        version = session.execute(
            select(
                PatternVersion.pattern_version_id,
                PatternVersion.pattern_id,
                PatternVersion.statement_json,
                PatternVersion.observation_coverage_json,
                PatternVersion.claimed_coverage_json,
                PatternVersion.unknown_regions_json,
                PatternVersion.exceptions_json,
                PatternVersion.event_seq,
                Pattern.scope_id,
            )
            .join(Pattern, Pattern.pattern_id == PatternVersion.pattern_id)
            .where(PatternVersion.pattern_version_id == support.pattern_version_id)
        ).one_or_none()
        if version is None:
            continue
        pattern_id = str(version.pattern_id)
        # Tombstone (§6.10): skip tombstoned Pattern or PatternVersion and record unknown
        deleted = deleted_tokens(session, {pattern_id, pv_id})
        if pattern_id in deleted or pv_id in deleted:
            unknowns.append(f"{UNKNOWN_PATTERN_DELETED}:{pv_id}")
            continue
        # Scope authorization (§5.3, §10.7): never include patterns from other scopes
        if str(version.scope_id) != scope_id:
            continue
        exceptions = list(version.exceptions_json or [])
        unknown_regions = list(version.unknown_regions_json or [])
        summary = {
            "pattern_version_id": pv_id,
            "observation_coverage": dict(version.observation_coverage_json or {}),
            "claimed_coverage": dict(version.claimed_coverage_json or {}),
            "unknown_regions": unknown_regions,
            "exceptions": exceptions,
            "counterexample_status": support.counterexample_status,
        }
        items.append(
            ExpandedItem(
                facts=_plain_facts(
                    target_type="pattern",
                    target_id=pattern_id,
                    target_version_id=pv_id,
                    content_text=str(dict(version.statement_json or {}).get("text", "")),
                    content_hash="",
                    event_seq=int(version.event_seq),
                    subject_key=None,
                ),
                category=CATEGORY_CONDITION,
                priority=PRIORITY_CONDITIONS,
                selection_reason=("pattern_exception_or_coverage",),
                pattern_summary=summary,
            )
        )
        for region in unknown_regions:
            unknowns.append(f"{UNKNOWN_PATTERN_REGION}:{pv_id}:{region}")
    return items, unknowns


def _procedure_items(
    session: Session,
    *,
    edge_targets: set[tuple[str, str]],
    target_seq: int,
    scope_id: str,
) -> tuple[list[ExpandedItem], list[str]]:
    """Procedure contraindications, stop conditions, and demote/quarantine status (§10.7).

    Canonical verification (§10.7): Procedure must belong to the current scope; if the
    Procedure or ProcedureVersion is tombstoned, skip it and record an unknown (§6.10).
    """
    procedure_ids = {nid for ntype, nid in edge_targets if ntype == "procedure"}
    items: list[ExpandedItem] = []
    unknowns: list[str] = []
    for pid in sorted(procedure_ids):
        head = session.execute(
            select(ProcedureVersion)
            .where(
                ProcedureVersion.procedure_id == _as_uuid(pid),
                ProcedureVersion.event_seq <= target_seq,
            )
            .order_by(ProcedureVersion.version_no.desc())
            .limit(1)
        ).scalar_one_or_none()
        if head is None:
            continue
        pv_id = str(head.procedure_version_id)
        # Tombstone (§6.10): skip tombstoned Procedure or ProcedureVersion and record unknown
        deleted = deleted_tokens(session, {pid, pv_id})
        if pid in deleted or pv_id in deleted:
            unknowns.append(f"{UNKNOWN_PROCEDURE_DELETED}:{pv_id}")
            continue
        procedure = session.get(Procedure, _as_uuid(pid))
        if procedure is not None and str(procedure.scope_id) != scope_id:
            continue
        summary = {
            "procedure_version_id": str(head.procedure_version_id),
            "contraindications": list(head.contraindications_json or []),
            "stop_conditions": list(head.stop_conditions_json or []),
            "permission_ceiling": dict(head.permission_ceiling_json or {}),
            "promotion_level": head.promotion_level,
        }
        items.append(
            ExpandedItem(
                facts=_plain_facts(
                    target_type="procedure",
                    target_id=pid,
                    target_version_id=str(head.procedure_version_id),
                    content_text=str(dict(head.expected_outcome_json or {}).get("text", "")),
                    content_hash="",
                    event_seq=int(head.event_seq),
                ),
                category=CATEGORY_CONDITION,
                priority=PRIORITY_CONDITIONS,
                selection_reason=("procedure_contraindication_or_stop",),
                procedure_summary=summary,
            )
        )
        if head.promotion_level in ("demoted", "quarantined"):
            unknowns.append(f"{UNKNOWN_PROCEDURE_DEMOTED}:{head.procedure_version_id}")
    return items, unknowns


def _dependency_risks(
    session: Session,
    *,
    edge_targets: set[tuple[str, str]],
    target_seq: int,
    scope_id: str,
) -> tuple[list[ExpandedItem], list[str]]:
    """Direct dependencies that are quarantined, withdrawn, or need review (§10.7) -> `(items, unknowns)`."""
    items: list[ExpandedItem] = []
    unknowns: list[str] = []
    claim_version_targets = {
        nid for ntype, nid in edge_targets if ntype in ("claim_version", "claim")
    }
    for tid in sorted(claim_version_targets):
        try:
            uuid_val = _as_uuid(tid)
        except ValueError:
            continue
        # Resolve head version if target is a claim_id; load directly if it is a claim_version_id
        version_row = session.execute(
            select(ClaimVersion.claim_version_id, ClaimVersion.claim_id).where(
                ClaimVersion.claim_version_id == uuid_val
            )
        ).one_or_none()
        if version_row is None:
            claim_id_val = uuid_val
        else:
            claim_id_val = version_row.claim_id
        claim = session.get(Claim, claim_id_val)
        if claim is None or str(claim.scope_id) != scope_id:
            continue
        if version_row is not None:
            target_version = version_row.claim_version_id
        else:
            # Target is a claim_id: resolve its current head version before loading facts
            target_version = session.execute(
                select(ClaimVersion.claim_version_id)
                .where(ClaimVersion.claim_id == claim_id_val)
                .order_by(ClaimVersion.version_no.desc())
                .limit(1)
            ).scalar_one_or_none()
            if target_version is None:
                continue
        facts, _ = load_claim_facts(
            session,
            claim_id=claim_id_val,
            claim_version_id=target_version,
            scope_id=scope_id,
            target_seq=target_seq,
        )
        if facts is None:
            continue
        category, priority = CATEGORY_DEPENDENCY, PRIORITY_DEPENDENCIES
        reason = "direct_dependency"
        if facts.availability_status == "quarantined":
            reason = UNKNOWN_QUARANTINED_DEPENDENCY
            unknowns.append(f"{UNKNOWN_QUARANTINED_DEPENDENCY}:{facts.target_version_id}")
        elif facts.availability_status == "needs_review":
            reason = UNKNOWN_NEEDS_REVIEW_DEPENDENCY
            unknowns.append(f"{UNKNOWN_NEEDS_REVIEW_DEPENDENCY}:{facts.target_version_id}")
        elif facts.availability_status == "archived":
            reason = UNKNOWN_WITHDRAWN_DEPENDENCY
            unknowns.append(f"{UNKNOWN_WITHDRAWN_DEPENDENCY}:{facts.target_version_id}")
        items.append(
            ExpandedItem(
                facts=facts,
                category=category,
                priority=priority,
                selection_reason=(reason,),
            )
        )
    return items, unknowns


def expand(
    session_factory: sessionmaker[Session],
    fused: FusedSet,
    *,
    scope_id: str,
    target_seq: int,
    world_as_of: datetime | None,
    include_counterevidence: bool,
    max_graph_depth: int,
    max_graph_nodes: int,
    graph_projection_version: str | None,
    max_seed_entries: int = MAX_EXPAND_SEEDS,
) -> ExpandedSet:
    """Stage 6: evidence and conflict expansion (§10.7 priority table; bounded graph expansion).

    Seeds are limited to the top `max_seed_entries` fused entries so conflict siblings of
    low-relevance candidates do not crowd out budget (§10.7 priorities govern selection
    among relevant materials). Expanded items inherit parent Query Relevance while ranking
    factors remain orthogonal (§10.7 table).
    """
    del world_as_of  # Temporal overlap is handled via interval checks in _overlapping_versions
    main_items: list[ExpandedItem] = []
    support_items: list[ExpandedItem] = []
    counter_items: list[ExpandedItem] = []
    conflict_items: list[ExpandedItem] = []
    condition_items: list[ExpandedItem] = []
    dependency_items: list[ExpandedItem] = []
    background_items: list[ExpandedItem] = []
    unknowns: list[str] = []
    seed_version_ids: set[str] = set()

    with session_factory() as session:
        for entry in fused.entries:
            facts = entry.facts
            # Main item priority: contested/refuted claims elevate to conflict tier (§10.7)
            contested = facts.epistemic_status in ("contested", "refuted")
            main_items.append(
                ExpandedItem(
                    facts=facts,
                    category=CATEGORY_MAIN,
                    priority=(
                        PRIORITY_COUNTER_CONFLICT if contested else PRIORITY_SUPPORT
                    ),
                    selection_reason=("query_relevance", "fusion_rank"),
                    fusion_score=entry.fusion_score,
                )
            )
        # Expansion seeds: top N entries by fusion rank (deterministic)
        for entry in fused.entries[: max(1, max_seed_entries)]:
            facts = entry.facts
            if facts.target_version_id:
                seed_version_ids.add(facts.target_version_id)
            supports, counters = _evidence_items(
                session,
                entry=entry,
                scope_id=scope_id,
                target_seq=target_seq,
                include_counterevidence=include_counterevidence,
                parent_score=entry.fusion_score,
            )
            support_items.extend(supports)
            counter_items.extend(counters)
            conflict_items.extend(
                _overlapping_versions(
                    session,
                    entry=entry,
                    target_seq=target_seq,
                    scope_id=scope_id,
                    parent_score=entry.fusion_score,
                )
            )

        # Graph expansion (depth- and node-bounded, §6.15-10) using the same top-N seeds
        seed_nodes: set[tuple[str, str]] = set()
        for entry in fused.entries[: max(1, max_seed_entries)]:
            seed_nodes.add((entry.facts.target_type, entry.facts.target_id))
            if entry.facts.target_version_id:
                seed_nodes.add(("claim_version", entry.facts.target_version_id))
        graph_nodes_visited = 0
        graph_depth_reached = 0
        graph_truncated = False
        edge_targets: set[tuple[str, str]] = set()
        if graph_projection_version is not None and seed_nodes:
            edges_with_depth, nodes, depth_reached, truncated = _expand_graph(
                session,
                seed_nodes=seed_nodes,
                scope_id=scope_id,
                target_seq=target_seq,
                projection_version=graph_projection_version,
                max_depth=max_graph_depth,
                max_nodes=max_graph_nodes,
            )
            graph_nodes_visited = len(nodes)
            graph_depth_reached = depth_reached
            graph_truncated = truncated
            # Enforce tombstones on graph expansion targets (§6.10: never bring back deleted items)
            node_ids = {nid for _, nid in nodes}
            deleted = deleted_tokens(session, node_ids)
            for edge, depth in edges_with_depth:
                _ = depth
                if edge.to_id in deleted or edge.from_id in deleted:
                    continue
                edge_targets.add((str(edge.to_type), str(edge.to_id)))
                edge_targets.add((str(edge.from_type), str(edge.from_id)))
                if edge.edge_type == "supports":
                    support_items.append(
                        ExpandedItem(
                            facts=_plain_facts(
                                target_type=str(edge.to_type),
                                target_id=str(edge.to_id),
                                target_version_id=None,
                                content_text="",
                                content_hash="",
                                event_seq=int(edge.source_event_seq),
                            ),
                            category=CATEGORY_SUPPORT,
                            priority=PRIORITY_SUPPORT,
                            selection_reason=("graph_support_edge",),
                        )
                    )
                elif edge.edge_type == "refutes":
                    counter_items.append(
                        ExpandedItem(
                            facts=_plain_facts(
                                target_type=str(edge.to_type),
                                target_id=str(edge.to_id),
                                target_version_id=None,
                                content_text="",
                                content_hash="",
                                event_seq=int(edge.source_event_seq),
                            ),
                            category=CATEGORY_COUNTER,
                            priority=PRIORITY_COUNTER_CONFLICT,
                            selection_reason=("graph_refute_edge",),
                        )
                    )

        pattern_items, pattern_unknowns = _pattern_items(
            session,
            seed_version_ids=seed_version_ids,
            target_seq=target_seq,
            scope_id=scope_id,
        )
        condition_items.extend(pattern_items)
        unknowns.extend(pattern_unknowns)

        procedure_items, procedure_unknowns = _procedure_items(
            session,
            edge_targets=edge_targets,
            target_seq=target_seq,
            scope_id=scope_id,
        )
        condition_items.extend(procedure_items)
        unknowns.extend(procedure_unknowns)

        dependency_items_dep, dependency_unknowns = _dependency_risks(
            session,
            edge_targets=edge_targets,
            target_seq=target_seq,
            scope_id=scope_id,
        )
        dependency_items.extend(dependency_items_dep)
        unknowns.extend(dependency_unknowns)

        if not include_counterevidence and counter_items:
            unknowns.append("counterevidence_excluded_by_request")

    conflict_records = _conflict_records(
        items=conflict_items, fused_conflicts=fused
    )

    items = _dedupe_covered(
        counter_items
        + conflict_items
        + condition_items
        + support_items
        + dependency_items
        + background_items
        + main_items
    )
    return ExpandedSet(
        items=items,
        conflicts=tuple(conflict_records),
        unknowns=tuple(sorted(set(unknowns))),
        graph_nodes_visited=graph_nodes_visited,
        graph_depth_reached=graph_depth_reached,
        graph_truncated=graph_truncated,
    )


__all__ = [
    "CATEGORY_CONDITION",
    "CATEGORY_CONFLICT",
    "CATEGORY_COUNTER",
    "CATEGORY_DEPENDENCY",
    "CATEGORY_MAIN",
    "CATEGORY_SUPPORT",
    "MAX_EXPAND_SEEDS",
    "PRIORITY_CONDITIONS",
    "PRIORITY_COUNTER_CONFLICT",
    "PRIORITY_DEPENDENCIES",
    "PRIORITY_SUPPORT",
    "ConflictRecord",
    "ExpandedItem",
    "ExpandedSet",
    "expand",
]
