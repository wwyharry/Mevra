"""RetrievalTrace and omission auditing (Design Spec §10.9, §6.12 projection.retrieval_traces).

Traces must support post-hoc review of (§10.9): why each item was recalled, filtered,
expanded, selected, and ranked; which projection versions, models, tokenizers, and fusion
parameters were used; which counterevidence items were found and which were omitted due
to budget; which objects were filtered by tombstone, scope, validity time, or quarantine;
whether projection degradation or watermark waits occurred; and final token count, item
count, latency, and cache hit status.

- Raw query text is omitted by default (§10.9): only `query_hash` and interpretation are
  stored; when explicitly persisted (`store_query_text=True`), the trace is marked
  `cleanup_required` so it is included in content deletion;
- Omissions must never be reduced to vague text like "more results": they are aggregated
  by `scope_safe_target_type + reason + count` (`OmissionGroup`).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from sqlalchemy.orm import Session

from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.db.models_projection import RetrievalTrace as RetrievalTraceRow
from agent_memory.retrieval.budget import BudgetOutcome
from agent_memory.retrieval.canonical_check import EligibleSet
from agent_memory.retrieval.channels import ChannelResult
from agent_memory.retrieval.expansion import ExpandedSet
from agent_memory.retrieval.fusion import FusedSet
from agent_memory.retrieval.package import WatermarkResolution
from agent_memory.retrieval.plan import RecallPlan


@dataclass(frozen=True, slots=True)
class RetrievalTrace:
    """Auditable retrieval decision record (Design Spec §10.9; omits raw query text by default)."""

    trace_id: str
    context_package_id: str
    scope_id: str
    query_hash: str
    recall_plan: dict[str, Any]
    candidates: dict[str, Any]
    fusion: dict[str, Any]
    filter_results: dict[str, Any]
    expansion: dict[str, Any]
    budget: dict[str, Any]
    omissions: dict[str, Any]
    timings: dict[str, Any]
    algorithm_versions: dict[str, Any]

    def to_row_kwargs(self) -> dict[str, Any]:
        return {
            "trace_id": uuid.UUID(self.trace_id),
            "context_package_id": uuid.UUID(self.context_package_id),
            "scope_id": uuid.UUID(self.scope_id),
            "query_hash": self.query_hash,
            "recall_plan_json": self.recall_plan,
            "candidates_json": self.candidates,
            "fusion_json": self.fusion,
            "filter_results_json": self.filter_results,
            "expansion_json": self.expansion,
            "budget_json": self.budget,
            "omissions_json": self.omissions,
            "timings_json": self.timings,
            "algorithm_versions_json": self.algorithm_versions,
            "created_at": datetime.now(timezone.utc),
        }


@dataclass(frozen=True, slots=True)
class TraceInputs:
    """All intermediate pipeline outputs needed to construct a RetrievalTrace."""

    plan: RecallPlan
    channel_results: dict[str, ChannelResult]
    eligible: EligibleSet
    fused: FusedSet
    expanded: ExpandedSet
    budget_outcome: BudgetOutcome
    resolution: WatermarkResolution
    timings: dict[str, float]
    cache_hit: bool = False
    store_query_text: bool = False
    extra: dict[str, Any] = field(default_factory=dict)


def build_trace(
    inputs: TraceInputs,
    *,
    trace_id: str,
    context_package_id: str,
    token_count: int,
    item_count: int,
) -> RetrievalTrace:
    """Assemble RetrievalTrace covering the §10.9 checklist (omits raw query text by default)."""
    plan = inputs.plan
    recall_plan = plan.to_trace_json()
    if inputs.store_query_text:
        recall_plan["query_text"] = plan.task
        recall_plan["cleanup_required"] = True  # Stored query text must be subject to deletion (§10.9)
    algorithm_versions: dict[str, Any] = {
        "lexical": None,
        "vector": None,
        "canonical": None,
        "fusion": inputs.fused.params.to_trace_json(),
        "strategy_version": plan.strategy_version,
    }
    for name, result in inputs.channel_results.items():
        if name in algorithm_versions:
            algorithm_versions[name] = result.algorithm_version
    degradation_markers: list[str] = []
    for result in inputs.channel_results.values():
        degradation_markers.extend(result.degradation_markers)
    degradation_markers.extend(inputs.resolution.degraded_markers)

    candidates_json = {
        "channels": {
            name: result.to_trace_json() for name, result in sorted(inputs.channel_results.items())
        },
        "watermarks": inputs.resolution.to_trace_json(),
    }
    filter_results = {
        "canonical_check": inputs.eligible.to_trace_json(),
        "degraded_markers": sorted(set(degradation_markers)),
        "tombstone_scope_time_filters": [
            rec.to_trace_json()
            for rec in inputs.eligible.filtered
            if rec.reason in ("tombstone", "scope", "valid_time", "availability")
        ],
        "watermark_waits": list(inputs.resolution.waited),
    }
    budget_json = inputs.budget_outcome.to_trace_json()
    omissions_json = {
        "omission_groups": [g.to_trace_json() for g in inputs.budget_outcome.omitted],
        "counterevidence_found": [
            {
                "target_type": it.facts.target_type,
                "target_id": it.facts.target_id,
                "target_version_id": it.facts.target_version_id,
            }
            for it in inputs.expanded.items
            if it.category == "counterevidence"
        ],
        "unknowns": list(inputs.expanded.unknowns),
    }
    timings_json = {
        "latency_ms": {k: round(v * 1000, 3) for k, v in sorted(inputs.timings.items())},
        "token_count": token_count,
        "item_count": item_count,
        "cache_hit": inputs.cache_hit,
    }
    return RetrievalTrace(
        trace_id=trace_id,
        context_package_id=context_package_id,
        scope_id=plan.scope_id,
        query_hash=plan.query_hash,
        recall_plan=recall_plan,
        candidates=candidates_json,
        fusion=inputs.fused.to_trace_json(),
        filter_results=filter_results,
        expansion=inputs.expanded.to_trace_json(),
        budget=budget_json,
        omissions=omissions_json,
        timings=timings_json,
        algorithm_versions=algorithm_versions,
    )


def save_trace(session: Session, trace: RetrievalTrace) -> None:
    """Persist into projection.retrieval_traces (retention independent of package body, §6.12 / §12.3)."""
    session.add(RetrievalTraceRow(**trace.to_row_kwargs()))


def query_hash_of(query: str) -> str:
    """Hash of raw query text (used to identify queries in logs and traces, §10.9)."""
    return sha256_hex(query)


__all__ = [
    "RetrievalTrace",
    "TraceInputs",
    "build_trace",
    "query_hash_of",
    "save_trace",
]
