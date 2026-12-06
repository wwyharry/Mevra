"""Parallel candidate recall orchestration (Design Spec §10.2 Stage 3, §10.7 defaults).

- Channels run in parallel (§10.2 Stage 3 "Parallel Candidate Recall") with deterministic
  result merging;
- Default candidate caps (§10.7): lexical 80, vector 80, pre-fusion cap 160, post-canonical-
  check cap 120 — local starting defaults recorded in RecallPlan and Trace, not universal
  constants;
- `ThreadTxnMarker` guardrail: marks transactions active during channel queries so any
  model/network invocation triggers INV-016 (§9.1 regression guardrail).
"""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Callable

from agent_memory.domain.ports import IdGenerator
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.retrieval.channels import (
    CanonicalExactChannel,
    ChannelCandidate,
    ChannelResult,
    LexicalChannel,
    VectorChannel,
    run_channels_parallel,
)
from agent_memory.retrieval.plan import RecallPlan

#: Design Spec §10.7 local starting defaults (recorded in RecallPlan and Trace; not global optima)
DEFAULT_LEXICAL_CANDIDATES = 80
DEFAULT_VECTOR_CANDIDATES = 80
DEFAULT_CANONICAL_CANDIDATES = 20
DEFAULT_FUSION_INPUT_CAP = 160
DEFAULT_POST_CHECK_CAP = 120


@dataclass(frozen=True, slots=True)
class RecallLimits:
    """Candidate caps (§10.7 defaults; any override via config/request is recorded in Trace)."""

    lexical_candidates: int = DEFAULT_LEXICAL_CANDIDATES
    vector_candidates: int = DEFAULT_VECTOR_CANDIDATES
    canonical_candidates: int = DEFAULT_CANONICAL_CANDIDATES
    fusion_input_cap: int = DEFAULT_FUSION_INPUT_CAP
    post_check_cap: int = DEFAULT_POST_CHECK_CAP

    def to_trace_json(self) -> dict[str, int]:
        return {
            "lexical_candidates": self.lexical_candidates,
            "vector_candidates": self.vector_candidates,
            "canonical_candidates": self.canonical_candidates,
            "fusion_input_cap": self.fusion_input_cap,
            "post_check_cap": self.post_check_cap,
        }


@dataclass(frozen=True, slots=True)
class CandidateSet:
    """Stage 3 output: per-channel candidates, limits, and channel timings."""

    channels: Mapping[str, ChannelResult]
    limits: RecallLimits
    timings: Mapping[str, float] = field(default_factory=dict)

    def all_candidates(self) -> tuple[ChannelCandidate, ...]:
        """Fusion input: deterministic round-robin interleave by rank truncated to fusion_input_cap."""
        merged = interleave_by_rank(self.channels)
        return merged[: self.limits.fusion_input_cap]

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "limits": self.limits.to_trace_json(),
            "timings_ms": {k: round(v * 1000, 3) for k, v in sorted(self.timings.items())},
            "channels": {
                name: result.to_trace_json() for name, result in sorted(self.channels.items())
            },
        }


def interleave_by_rank(channels: Mapping[str, ChannelResult]) -> tuple[ChannelCandidate, ...]:
    """Deterministically interleave channel results by rank (rank 1 across channels, rank 2, etc.)."""
    ordered = sorted(channels)
    merged: list[ChannelCandidate] = []
    max_len = max((len(channels[name].candidates) for name in ordered), default=0)
    for i in range(max_len):
        for name in ordered:
            cands = channels[name].candidates
            if i < len(cands):
                merged.append(cands[i])
    return tuple(merged)


def recall_candidates(
    plan: RecallPlan,
    *,
    lexical: LexicalChannel | None,
    vector: VectorChannel | None,
    canonical: CanonicalExactChannel | None,
    query_vector: Sequence[float] | None,
    limits: RecallLimits,
    marker: ThreadTxnMarker,
    max_workers: int = 3,
    monotonic: Callable[[], float] = time.monotonic,
) -> CandidateSet:
    """Stage 3: parallel candidate recall returning a CandidateSet with channels, scores, ranks, and
    versions.
    """
    timings: dict[str, float] = {}

    def guarded(name: str, fn: Callable[[], ChannelResult]) -> Callable[[], ChannelResult]:
        def run() -> ChannelResult:
            marker.set()  # Channels perform DB reads only; model/network calls are blocked (INV-016)
            started = monotonic()
            try:
                return fn()
            finally:
                timings[name] = monotonic() - started
                marker.clear()

        return run

    runs: dict[str, Callable[[], ChannelResult]] = {}
    if lexical is not None and "lexical" in plan.allowed_projections:
        runs["lexical"] = guarded(
            "lexical",
            lambda: lexical.run(
                query=plan.task,
                scope_id=plan.scope_id,
                target_seq=plan.target_knowledge_seq,
                limit=limits.lexical_candidates,
                world_as_of=plan.world_as_of,
            ),
        )
    if vector is not None and "vector" in plan.allowed_projections:
        runs["vector"] = guarded(
            "vector",
            lambda: vector.run(
                query_vector=query_vector,
                scope_id=plan.scope_id,
                target_seq=plan.target_knowledge_seq,
                limit=limits.vector_candidates,
                world_as_of=plan.world_as_of,
            ),
        )
    if canonical is not None:
        runs["canonical"] = guarded(
            "canonical",
            lambda: canonical.run(
                exact_terms=plan.exact_terms,
                scope_id=plan.scope_id,
                target_seq=plan.target_knowledge_seq,
                limit=limits.canonical_candidates,
                world_as_of=plan.world_as_of,
            ),
        )
    results = run_channels_parallel(runs, max_workers=max_workers)
    return CandidateSet(channels=results, limits=limits, timings=timings)


def empty_candidate_set(limits: RecallLimits) -> CandidateSet:
    return CandidateSet(channels={}, limits=limits, timings={})


def idgen_new_id(idgen: IdGenerator) -> str:
    """Unified ID generation helper (UUIDv7 for packages, items, and traces)."""
    return idgen.new_id()


__all__ = [
    "DEFAULT_CANONICAL_CANDIDATES",
    "DEFAULT_FUSION_INPUT_CAP",
    "DEFAULT_LEXICAL_CANDIDATES",
    "DEFAULT_POST_CHECK_CAP",
    "DEFAULT_VECTOR_CANDIDATES",
    "CandidateSet",
    "RecallLimits",
    "empty_candidate_set",
    "idgen_new_id",
    "interleave_by_rank",
    "recall_candidates",
]
