"""Retrieval & ContextPackage: query interpretation and RecallPlan (Design Spec §10, §10.1, §10.2 Stage 1).

- `RecallPlan` carries task, subject, time hint, scope, risk context, budget, query
  type, time basis, and strategy version;
- Scope and temporal bounds are fixed before recall (§10.1: never run unscoped top-k
  first and rely on prompt masking afterward);
- When both `knowledge_as_of` and `knowledge_seq` are provided, their resolved values
  must agree (§10.1); mismatches raise `ValidationError`;
- Query interpretation is strictly rule-based and deterministic (no model calls): date
  phrases, negation markers, and subject hints are extracted via regex/lexical rules,
  and any rule change requires bumping `STRATEGY_VERSION`.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from agent_memory.application.dto import RecallBudget, RecallRequest
from agent_memory.domain.enums import ConsistencyMode
from agent_memory.domain.errors import ValidationError
from agent_memory.domain.value_objects import normalize_text, sha256_hex

#: Query-interpretation strategy version (must be bumped on rule changes; recorded in Trace)
STRATEGY_VERSION = "recall-plan-v1"

#: Temporal basis identifiers for request boundaries (Design Spec §10.1 / §5.2)
TIME_BASIS_KNOWLEDGE_AS_OF = "knowledge_as_of"
TIME_BASIS_KNOWLEDGE_SEQ = "knowledge_seq"
TIME_BASIS_CURRENT = "current_watermark"
TIME_BASIS_CONSISTENT = "knowledge_as_of+knowledge_seq_consistent"

#: Supported query types (DTO field is open TEXT; unknown values default to "research")
QUERY_TYPES = ("research", "decision", "monitoring", "debug")

#: Multilingual negation markers (intentional CJK + English tokens for counterevidence
#: recall support across Chinese and English queries; Design Spec §19.5)
_NEGATION_MARKERS = ("不", "未", "失败", "无", "非", "拒绝", "错误", "cannot", "not", "fail")

#: Deterministic date-phrase patterns (hints only; hard temporal bounds come from request fields).
#: Includes intentional CJK year/month/day date pattern for multilingual Chinese query support.
_ISO_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?)?")
_CN_DATE_RE = re.compile(r"\d{4}\s*年\s*\d{1,2}\s*月(?:\s*\d{1,2}\s*日)?")

#: Knowledge watermark resolver: (knowledge_as_of, knowledge_seq) -> event_seq
KnowledgeResolver = Callable[[datetime | None, int | None], int]


@dataclass(frozen=True, slots=True)
class QueryInterpretation:
    """Deterministic Stage 1 query interpretation result (no model calls)."""

    task: str
    subject: str | None
    time_hint: str | None
    has_negation: bool
    exact_terms: tuple[str, ...]
    interpretation_rules: str = STRATEGY_VERSION


@dataclass(frozen=True, slots=True)
class RecallPlan:
    """RecallPlan (Design Spec §10.2 Stage 1 output): fixes scope and temporal bounds before recall."""

    scope_id: str
    task: str
    subject: str | None
    time_hint: str | None
    query_type: str
    time_basis: str
    strategy_version: str
    risk_context: str
    budget: RecallBudget
    query_hash: str
    # Request temporal boundaries (§10.1): if both are given, they must resolve identically
    knowledge_as_of: datetime | None
    knowledge_seq: int | None
    world_as_of: datetime | None
    consistency_mode: ConsistencyMode
    minimum_event_seq: int | None
    include_counterevidence: bool
    allowed_projections: tuple[str, ...]
    exact_terms: tuple[str, ...] = ()
    has_negation: bool = False
    # Stage 2 resolved watermark (populated by build_recall_plan)
    target_knowledge_seq: int = 0

    def with_target_seq(self, target_knowledge_seq: int) -> RecallPlan:
        return replace(self, target_knowledge_seq=target_knowledge_seq)

    def to_trace_json(self) -> dict[str, Any]:
        """Serialize for Trace: omits raw query text by default (§10.9), storing hash and interpretation."""
        return {
            "query_hash": self.query_hash,
            "query_type": self.query_type,
            "subject": self.subject,
            "time_hint": self.time_hint,
            "has_negation": self.has_negation,
            "exact_terms": list(self.exact_terms),
            "scope_id": self.scope_id,
            "risk_context": self.risk_context,
            "time_basis": self.time_basis,
            "strategy_version": self.strategy_version,
            "knowledge_as_of": self.knowledge_as_of.isoformat() if self.knowledge_as_of else None,
            "knowledge_seq": self.knowledge_seq,
            "world_as_of": self.world_as_of.isoformat() if self.world_as_of else None,
            "consistency_mode": self.consistency_mode.value,
            "minimum_event_seq": self.minimum_event_seq,
            "include_counterevidence": self.include_counterevidence,
            "allowed_projections": list(self.allowed_projections),
            "target_knowledge_seq": self.target_knowledge_seq,
            "budget": self.budget.model_dump(),
        }


def query_hash(query: str) -> str:
    """Normalized query hash (for cache keys and Trace; Design Spec §10.7)."""
    return sha256_hex(normalize_text(query))


def interpret_query(query: str) -> QueryInterpretation:
    """Deterministic query interpretation (Design Spec §10.2 Stage 1).

    - Time hint: ISO dates or Chinese year/month/day phrases (hint only; hard bounds
      come from request fields);
    - Subject: normalized query with date phrases stripped (no heuristic truncation
      so proper nouns are preserved);
    - Negation hits only influence counterevidence expansion weighting and never alter
      factual truth (§10.7 ranking factor table).
    """
    text = query.strip()
    if not text:
        raise ValidationError("query must not be empty (Design Spec §10.1)")
    normalized = normalize_text(text)
    time_parts = [m.group(0) for m in _ISO_DATE_RE.finditer(text)]
    time_parts += [m.group(0) for m in _CN_DATE_RE.finditer(text)]
    time_hint = " | ".join(time_parts) if time_parts else None
    subject = normalized
    for pattern in (_ISO_DATE_RE, _CN_DATE_RE):
        subject = pattern.sub(" ", subject)
    subject = re.sub(r"\s+", " ", subject).strip() or normalized
    lower = normalized.lower()
    has_negation = any(marker.lower() in lower for marker in _NEGATION_MARKERS)
    exact_terms = extract_exact_terms(text)
    return QueryInterpretation(
        task=text,
        subject=subject,
        time_hint=time_hint,
        has_negation=has_negation,
        exact_terms=exact_terms,
    )


def extract_exact_terms(text: str) -> tuple[str, ...]:
    """Extract exact-match terms for the canonical exact channel (`channels.CanonicalExactChannel`).

    Deterministic rules: quoted phrases (ASCII quotes and CJK corner brackets for
    multilingual query support) plus alphanumeric/numeric tokens (length >= 3) to match
    identifiers, English terms, and numbers; deduplicated preserving order.
    """
    terms: list[str] = []
    # Match ASCII quotes and CJK corner brackets for multilingual queries
    for quoted in re.findall(r"[\"'「『]([^\"'」』]{2,64})[\"'」』]", text):
        t = quoted.strip()
        if t and t not in terms:
            terms.append(t)
    for tok in re.findall(r"[A-Za-z0-9][A-Za-z0-9._/-]{2,}", text):
        if tok not in terms:
            terms.append(tok)
    return tuple(terms)


def resolve_knowledge_seq(
    *,
    knowledge_as_of: datetime | None,
    knowledge_seq: int | None,
    resolver: KnowledgeResolver,
) -> tuple[int, str]:
    """Validate consistency when both temporal bounds are given (Design Spec §10.1).

    Returns `(target_knowledge_seq, time_basis)`. The injected `resolver` maps
    `knowledge_as_of` to `max(event_seq WHERE recorded_at <= T)` (§5.2) without
    this function touching the database directly.
    """
    if knowledge_as_of is not None and knowledge_seq is not None:
        resolved = int(resolver(knowledge_as_of, None))
        if resolved != int(knowledge_seq):
            raise ValidationError(
                "knowledge_as_of and knowledge_seq resolved to different watermarks "
                "(Design Spec §10.1)",
                context={
                    "knowledge_as_of": knowledge_as_of.isoformat(),
                    "resolved_seq": resolved,
                    "knowledge_seq": int(knowledge_seq),
                },
            )
        return int(knowledge_seq), TIME_BASIS_CONSISTENT
    if knowledge_seq is not None:
        if knowledge_seq < 0:
            raise ValidationError("knowledge_seq must be >= 0")
        return int(knowledge_seq), TIME_BASIS_KNOWLEDGE_SEQ
    if knowledge_as_of is not None:
        return int(resolver(knowledge_as_of, None)), TIME_BASIS_KNOWLEDGE_AS_OF
    return int(resolver(None, None)), TIME_BASIS_CURRENT


def _validate_budget(budget: RecallBudget) -> None:
    for name in (
        "max_candidates",
        "max_context_items",
        "max_tokens",
        "max_graph_depth",
        "max_graph_nodes",
        "max_latency_ms",
    ):
        if getattr(budget, name) <= 0:
            raise ValidationError(
                f"budget.{name} must be positive", context={"field": name}
            )


def build_recall_plan(
    req: RecallRequest,
    *,
    resolver: KnowledgeResolver,
    strategy_version: str = STRATEGY_VERSION,
) -> RecallPlan:
    """Stage 1 + §10.1 validation: build RecallPlan and resolve knowledge watermark.

    Scope and temporal bounds are fixed here and may never be relaxed later (§10.1).
    """
    _validate_budget(req.budget)
    if not req.scope_id:
        raise ValidationError("scope_id is required (Design Spec §10.1)")
    allowed = tuple(req.allowed_projections)
    for name in allowed:
        if name not in ("lexical", "vector", "graph", "summary"):
            raise ValidationError(
                "unknown projection in allowed_projections",
                context={"projection": name},
            )
    interpretation = interpret_query(req.query)
    target_seq, time_basis = resolve_knowledge_seq(
        knowledge_as_of=req.knowledge_as_of,
        knowledge_seq=req.knowledge_seq,
        resolver=resolver,
    )
    if req.minimum_event_seq is not None and req.minimum_event_seq < 0:
        raise ValidationError("minimum_event_seq must be >= 0")
    query_type = req.query_type if req.query_type in QUERY_TYPES else "research"
    return RecallPlan(
        scope_id=req.scope_id,
        task=interpretation.task,
        subject=interpretation.subject,
        time_hint=interpretation.time_hint,
        query_type=query_type,
        time_basis=time_basis,
        strategy_version=strategy_version,
        risk_context=req.risk_context,
        budget=req.budget,
        query_hash=query_hash(req.query),
        knowledge_as_of=req.knowledge_as_of,
        knowledge_seq=req.knowledge_seq,
        world_as_of=req.world_as_of,
        consistency_mode=req.consistency_mode,
        minimum_event_seq=req.minimum_event_seq,
        include_counterevidence=req.include_counterevidence,
        allowed_projections=allowed,
        exact_terms=interpretation.exact_terms,
        has_negation=interpretation.has_negation,
        target_knowledge_seq=target_seq,
    )


def plan_from_request_json(data: dict[str, Any]) -> dict[str, Any]:
    """Canonicalized request payload for hashing (excludes volatile transport fields; §10.7 cache key)."""
    keys: Sequence[str] = (
        "scope_id",
        "query",
        "query_type",
        "knowledge_as_of",
        "knowledge_seq",
        "world_as_of",
        "consistency_mode",
        "minimum_event_seq",
        "risk_context",
        "include_counterevidence",
        "allowed_projections",
    )
    return {k: data.get(k) for k in keys}


__all__ = [
    "STRATEGY_VERSION",
    "TIME_BASIS_CONSISTENT",
    "TIME_BASIS_CURRENT",
    "TIME_BASIS_KNOWLEDGE_AS_OF",
    "TIME_BASIS_KNOWLEDGE_SEQ",
    "KnowledgeResolver",
    "QueryInterpretation",
    "RecallPlan",
    "build_recall_plan",
    "extract_exact_terms",
    "interpret_query",
    "plan_from_request_json",
    "query_hash",
    "resolve_knowledge_seq",
]
