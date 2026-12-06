"""Ranking and budget allocation (Design Spec §10.2 Stage 7, §10.7 ranking factor table).

Ranking factors are kept strictly orthogonal and **must never be combined into a factual
credibility score** (§10.7 table):

| Factor | Purpose | Forbidden Use |
|---|---|---|
| Query Relevance | Relevance to current query | Altering factual truth |
| Decision Importance | Prioritizing context budget | Replacing evidence strength |
| Evidence Quality | Explaining provenance and directness | Deriving from vector score |
| Freshness / Staleness | Prompting re-verification and ordering volatile facts | Auto-marking refuted |
| Risk | Surfacing conflicts, taboos, and stop conditions first | Offsetting with average utility |
| Usage Statistics | Caching and performance profiling | Downgrading truth due to inactivity |

When budget is exhausted, retain high-risk conflicts and provenance, omit low-value
background items, and record structured `omissions` (§10.7).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.application.dto import RecallBudget
from agent_memory.infrastructure.db.models_core import PinAssertion
from agent_memory.retrieval.expansion import (
    CATEGORY_MAIN,
    PRIORITY_COUNTER_CONFLICT,
    ExpandedItem,
    ExpandedSet,
)

# --------------------------------------------------------------------------- #
# Orthogonal ranking factors (§10.7 table; recorded separately, never combined into truth)
# --------------------------------------------------------------------------- #
FACTOR_QUERY_RELEVANCE = "query_relevance"
FACTOR_DECISION_IMPORTANCE = "decision_importance"
FACTOR_EVIDENCE_QUALITY = "evidence_quality"
FACTOR_FRESHNESS = "freshness"
FACTOR_RISK = "risk"
FACTOR_USAGE_STATISTICS = "usage_statistics"

#: Omission reasons (OmissionItem.reason)
OMISSION_TOKEN_BUDGET = "token_budget"
OMISSION_ITEM_BUDGET = "item_budget"
OMISSION_LATENCY_BUDGET = "latency_budget"

#: Coarse deterministic token estimator: 1 token per CJK char, 1 per 4 non-CJK chars (versioned)
TOKEN_ESTIMATE_VERSION = "cjk1-latin4-v1"

#: Fixed structural token overhead per item
ITEM_TOKEN_OVERHEAD = 8


def estimate_tokens(text: str) -> int:
    """Deterministic token estimation (no model calls; version `TOKEN_ESTIMATE_VERSION`)."""
    if not text:
        return 0
    total = 0
    run = 0
    for ch in text:
        if ord(ch) > 0x2E7F:  # Count CJK and higher codepoints as 1 token each
            if run:
                total += max(1, math.ceil(run / 4))
                run = 0
            total += 1
        else:
            run += 1
    if run:
        total += max(1, math.ceil(run / 4))
    return total


@dataclass(frozen=True, slots=True)
class RankedItem:
    """Ranked item with orthogonal factors, priority tier, and estimated token cost."""

    item: ExpandedItem
    factors: dict[str, float]
    estimated_tokens: int

    @property
    def priority(self) -> int:
        return self.item.priority

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "target_type": self.item.facts.target_type,
            "target_id": self.item.facts.target_id,
            "target_version_id": self.item.facts.target_version_id,
            "priority": self.item.priority,
            "category": self.item.category,
            "factors": self.factors,
            "estimated_tokens": self.estimated_tokens,
        }


@dataclass(frozen=True, slots=True)
class OmissionGroup:
    """Structured omission summary (§10.9: grouped by `target_type` + `reason` + `count`)."""

    reason: str
    target_type: str
    count: int

    def to_trace_json(self) -> dict[str, Any]:
        return {"reason": self.reason, "target_type": self.target_type, "count": self.count}


@dataclass(frozen=True, slots=True)
class BudgetOutcome:
    """Stage 7 output: selected items, omission groups, and ranking trace."""

    selected: tuple[RankedItem, ...]
    omitted: tuple[OmissionGroup, ...]
    token_estimate_version: str = TOKEN_ESTIMATE_VERSION

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "selected_count": len(self.selected),
            "omitted": [g.to_trace_json() for g in self.omitted],
            "token_estimate_version": self.token_estimate_version,
            "selected": [item.to_trace_json() for item in self.selected],
        }


def _pinned_targets(session: Session, target_ids: list[str]) -> set[str]:
    """Pinned targets -> Decision Importance factor (Design Spec §10.7).

    Assertion chain (§6.9): take latest assertion per target by `event_seq`; only
    `pin_status == 'pinned'` counts as pinned.
    """
    if not target_ids:
        return set()
    rows = session.execute(
        select(PinAssertion.target_id, PinAssertion.pin_status, PinAssertion.event_seq)
        .where(PinAssertion.target_id.in_(sorted(set(target_ids))))
        .order_by(PinAssertion.target_id, PinAssertion.event_seq)
    ).all()
    latest: dict[str, str] = {}
    for tid, status, _seq in rows:
        latest[str(tid)] = str(status)
    return {tid for tid, status in latest.items() if status == "pinned"}


def _factors(
    item: ExpandedItem,
    *,
    pinned: set[str],
    target_seq: int,
    max_fusion: float,
) -> dict[str, float]:
    """Compute orthogonal ranking factors (§10.7 table: factors must not derive from each other)."""
    facts = item.facts
    query_relevance = 0.0
    if max_fusion > 0 and item.fusion_score > 0:
        query_relevance = min(1.0, item.fusion_score / max_fusion)
    decision_importance = 1.0 if facts.target_id in pinned else 0.0
    # Evidence Quality: provenance directness; never derived from vector score (§10.7 table)
    if item.unverified_inference:
        evidence_quality = 0.0
    elif facts.provenance:
        evidence_quality = 1.0
    elif item.category == CATEGORY_MAIN:
        evidence_quality = 0.3
    else:
        evidence_quality = 0.1
    # Freshness: normalized watermark (advisory only; never marks a claim refuted)
    freshness = 0.0
    if target_seq > 0:
        freshness = min(1.0, facts.event_seq / target_seq)
    risk = 0.0
    if item.priority == PRIORITY_COUNTER_CONFLICT:
        risk += 0.6
    if facts.epistemic_status in ("contested", "refuted"):
        risk += 0.3
    if facts.availability_status in ("quarantined", "needs_review"):
        risk += 0.3
    if item.procedure_summary is not None or item.pattern_summary is not None:
        risk += 0.1
    risk = min(1.0, risk)
    return {
        FACTOR_QUERY_RELEVANCE: round(query_relevance, 6),
        FACTOR_DECISION_IMPORTANCE: round(decision_importance, 6),
        FACTOR_EVIDENCE_QUALITY: round(evidence_quality, 6),
        FACTOR_FRESHNESS: round(freshness, 6),
        FACTOR_RISK: round(risk, 6),
        # Usage Statistics is strictly for caching/profiling (§10.7 table), not ranking weight
        FACTOR_USAGE_STATISTICS: 0.0,
    }


def _sort_key(entry: RankedItem) -> tuple[Any, ...]:
    """Selection order (not credibility): priority -> relevance -> importance -> provenance ->
    freshness -> risk -> deterministic key."""
    f = entry.factors
    return (
        entry.priority,
        -f[FACTOR_QUERY_RELEVANCE],
        -f[FACTOR_DECISION_IMPORTANCE],
        -f[FACTOR_EVIDENCE_QUALITY],
        -f[FACTOR_FRESHNESS],
        -f[FACTOR_RISK],
        entry.item.facts.target_type,
        entry.item.facts.target_id,
        entry.item.facts.target_version_id or "",
    )


def rank_and_select(
    session_factory: sessionmaker[Session],
    expanded: ExpandedSet,
    *,
    budget: RecallBudget,
    target_seq: int,
    elapsed_ms: float,
) -> BudgetOutcome:
    """Stage 7: orthogonal ranking and budget allocation.

    - Under budget exhaustion, retain high-risk conflicts (`priority=1`) and provenance
      while omitting low-value background (§10.7);
    - `max_latency_ms` acts as a soft budget: once exceeded, only `priority <= 2` items
      are kept and remaining items are recorded in `omissions`.
    """
    with session_factory() as session:
        pinned = _pinned_targets(
            session, [it.facts.target_id for it in expanded.items]
        )
    max_fusion = max((it.fusion_score for it in expanded.items), default=0.0)
    ranked = [
        RankedItem(
            item=it,
            factors=_factors(it, pinned=pinned, target_seq=target_seq, max_fusion=max_fusion),
            estimated_tokens=estimate_tokens(it.facts.content_text) + ITEM_TOKEN_OVERHEAD,
        )
        for it in expanded.items
    ]
    ranked.sort(key=_sort_key)

    latency_pressure = elapsed_ms > budget.max_latency_ms
    selected: list[RankedItem] = []
    omitted_counter: dict[tuple[str, str], int] = {}

    def _omit(entry: RankedItem, reason: str) -> None:
        key = (reason, entry.item.facts.target_type)
        omitted_counter[key] = omitted_counter.get(key, 0) + 1

    tokens_used = 0
    for entry in ranked:
        # Soft latency budget: drop background and low-priority items (§10.7)
        if latency_pressure and entry.priority > 2:
            _omit(entry, OMISSION_LATENCY_BUDGET)
            continue
        if len(selected) >= budget.max_context_items:
            # High-risk conflicts with provenance must be retained (§10.7)
            if entry.priority == PRIORITY_COUNTER_CONFLICT and entry.item.facts.provenance:
                # Evict the lowest-value selected item (background evicted first)
                replaced = False
                for idx in range(len(selected) - 1, -1, -1):
                    if selected[idx].priority >= 4:
                        victim = selected.pop(idx)
                        _omit(victim, OMISSION_ITEM_BUDGET)
                        replaced = True
                        break
                if not replaced and len(selected) >= budget.max_context_items:
                    _omit(entry, OMISSION_ITEM_BUDGET)
                    continue
            else:
                _omit(entry, OMISSION_ITEM_BUDGET)
                continue
        if tokens_used + entry.estimated_tokens > budget.max_tokens:
            if entry.priority == PRIORITY_COUNTER_CONFLICT and entry.item.facts.provenance:
                replaced = False
                for idx in range(len(selected) - 1, -1, -1):
                    if selected[idx].priority >= 4:
                        victim = selected.pop(idx)
                        tokens_used -= victim.estimated_tokens
                        _omit(victim, OMISSION_TOKEN_BUDGET)
                        replaced = True
                        break
                if not replaced:
                    _omit(entry, OMISSION_TOKEN_BUDGET)
                    continue
            else:
                _omit(entry, OMISSION_TOKEN_BUDGET)
                continue
        selected.append(entry)
        tokens_used += entry.estimated_tokens

    omitted = tuple(
        OmissionGroup(reason=reason, target_type=ttype, count=count)
        for (reason, ttype), count in sorted(omitted_counter.items())
    )
    return BudgetOutcome(selected=tuple(selected), omitted=omitted)


__all__ = [
    "FACTOR_DECISION_IMPORTANCE",
    "FACTOR_EVIDENCE_QUALITY",
    "FACTOR_FRESHNESS",
    "FACTOR_QUERY_RELEVANCE",
    "FACTOR_RISK",
    "FACTOR_USAGE_STATISTICS",
    "ITEM_TOKEN_OVERHEAD",
    "OMISSION_ITEM_BUDGET",
    "OMISSION_LATENCY_BUDGET",
    "OMISSION_TOKEN_BUDGET",
    "TOKEN_ESTIMATE_VERSION",
    "BudgetOutcome",
    "OmissionGroup",
    "RankedItem",
    "estimate_tokens",
    "rank_and_select",
]
