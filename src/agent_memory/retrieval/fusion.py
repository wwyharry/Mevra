"""Deterministic RRF fusion (Design Spec §10.7 Stage 5).

- `fusion_score(d) = sum_channel weight_channel / (k + rank_channel(d))`;
- `k`, channel weights, and tie-breaking rules are versioned (`FUSION_STRATEGY_VERSION`);
  fusion score represents retrieval priority only and must never be written into
  `BeliefRevision` or evidence strength (§10.7);
- Candidate key is `(target_type, target_version_id)` (falling back to `target_id`);
- Multiple versions of the same Claim resolve visibility by temporal slice; conflicting
  versions are preserved for conflict expansion and never silently overwritten;
- Deduplicates by target version and source group (reprints from the same source group do
  not amplify support), recording all dedupe relations in Trace.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from agent_memory.retrieval.canonical_check import CheckedCandidate

#: Fusion strategy version (must be bumped whenever k, weights, or tie rules change)
FUSION_STRATEGY_VERSION = "rrf-v1"

#: RRF constant k (§10.7 default 60, sourced from config.RetrievalConfig.rrf_k)
DEFAULT_RRF_K = 60

#: Default channel weights (canonical exact channel is supplementary, default 1.0)
DEFAULT_CHANNEL_WEIGHTS: dict[str, float] = {
    "lexical": 1.0,
    "vector": 1.0,
    "canonical": 1.0,
}

# Deduplication relation rules (recorded in Trace)
DEDUPE_SAME_TARGET_VERSION = "same_target_version"
DEDUPE_SAME_CONTENT_SOURCE_GROUP = "same_content_source_group"
DEDUPE_SUPERSEDED_VERSION = "superseded_version"


@dataclass(frozen=True, slots=True)
class FusionParams:
    """Versioned fusion parameters (recorded in Trace, Design Spec §10.7)."""

    k: int = DEFAULT_RRF_K
    channel_weights: dict[str, float] = field(
        default_factory=lambda: dict(DEFAULT_CHANNEL_WEIGHTS)
    )
    strategy_version: str = FUSION_STRATEGY_VERSION
    tie_rule: str = "score_desc,best_rank_asc,candidate_key_asc"

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "strategy_version": self.strategy_version,
            "k": self.k,
            "channel_weights": dict(sorted(self.channel_weights.items())),
            "tie_rule": self.tie_rule,
        }


@dataclass(frozen=True, slots=True)
class FusedEntry:
    """Fused candidate entry: verified candidate + RRF score and per-channel contributions."""

    candidate: CheckedCandidate
    fusion_score: float
    contributions: dict[str, float]
    conflict_group: str | None = None

    @property
    def facts(self) -> Any:
        return self.candidate.facts


@dataclass(frozen=True, slots=True)
class DedupeRelation:
    """Deduplication relation (Design Spec §10.2 Stage 5 requires recording dedupe relations)."""

    rule: str
    kept_key: tuple[str, str]
    dropped_key: tuple[str, str]
    detail: dict[str, Any] = field(default_factory=dict)

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "rule": self.rule,
            "kept": list(self.kept_key),
            "dropped": list(self.dropped_key),
            "detail": self.detail,
        }


@dataclass(frozen=True, slots=True)
class FusedSet:
    """Stage 5 output: visible entries, conflicting versions (for expansion), and dedupe relations."""

    entries: tuple[FusedEntry, ...]
    conflict_versions: tuple[FusedEntry, ...]
    dedupe_relations: tuple[DedupeRelation, ...]
    params: FusionParams

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "fusion_params": self.params.to_trace_json(),
            "entry_count": len(self.entries),
            "conflict_version_count": len(self.conflict_versions),
            "dedupe_relations": [rel.to_trace_json() for rel in self.dedupe_relations],
            "entries": [
                {
                    "target_type": e.facts.target_type,
                    "target_id": e.facts.target_id,
                    "target_version_id": e.facts.target_version_id,
                    "fusion_score": e.fusion_score,
                    "contributions": e.contributions,
                    "conflict_group": e.conflict_group,
                }
                for e in self.entries
            ],
        }


def rrf_score(entry: CheckedCandidate, params: FusionParams) -> tuple[float, dict[str, float]]:
    """Compute RRF score (§10.7): `sum(weight / (k + rank))`. Returns `(score, contributions)`."""
    contributions: dict[str, float] = {}
    score = 0.0
    for channel_rec in entry.channels:
        weight = params.channel_weights.get(channel_rec.channel, 1.0)
        part = weight / (params.k + channel_rec.rank)
        contributions[channel_rec.channel] = contributions.get(channel_rec.channel, 0.0) + part
        score += part
    return score, contributions


def _visible_and_conflicts(
    entries: list[FusedEntry],
    *,
    world_as_of: datetime | None,
) -> tuple[list[FusedEntry], list[FusedEntry], list[DedupeRelation]]:
    """Resolve multi-version visibility per Claim by temporal slice, retaining conflicts for expansion
    (§10.7).
    """
    by_claim: dict[str, list[FusedEntry]] = {}
    singles: list[FusedEntry] = []
    for entry in entries:
        claim_id = entry.facts.claim_id
        if claim_id is None:
            singles.append(entry)
        else:
            by_claim.setdefault(claim_id, []).append(entry)

    visible: list[FusedEntry] = list(singles)
    conflicts: list[FusedEntry] = []
    relations: list[DedupeRelation] = []

    for claim_id in sorted(by_claim):
        group = sorted(
            by_claim[claim_id],
            key=lambda e: (e.facts.version_no or 0, e.facts.target_version_id or ""),
        )
        if len(group) == 1:
            visible.append(group[0])
            continue
        if world_as_of is not None:
            # Temporal slice: all entries passed valid_time, so multiple versions overlap -> conflict
            # (§10.7: preserve still-relevant conflicting versions for expansion; never silently overwrite)
            representative = max(group, key=lambda e: (e.fusion_score, -e.candidate.best_rank))
            group_id = f"claim:{claim_id}"
            visible.append(
                FusedEntry(
                    candidate=representative.candidate,
                    fusion_score=representative.fusion_score,
                    contributions=representative.contributions,
                    conflict_group=group_id,
                )
            )
            for other in group:
                if other is representative:
                    continue
                if other.facts.content_hash == representative.facts.content_hash:
                    relations.append(
                        DedupeRelation(
                            rule=DEDUPE_SAME_CONTENT_SOURCE_GROUP,
                            kept_key=representative.candidate.candidate_key(),
                            dropped_key=other.candidate.candidate_key(),
                            detail={"content_hash": other.facts.content_hash},
                        )
                    )
                    continue
                conflicts.append(
                    FusedEntry(
                        candidate=other.candidate,
                        fusion_score=other.fusion_score,
                        contributions=other.contributions,
                        conflict_group=group_id,
                    )
                )
            continue
        # No world_as_of slice: head version is visible (marked in Stage 4, §10.2)
        head = next((e for e in group if e.facts.is_head), None)
        if head is None:
            head = max(group, key=lambda e: (e.facts.version_no or 0, e.fusion_score))
        group_id = f"claim:{claim_id}"
        for other in group:
            if other is head:
                visible.append(
                    FusedEntry(
                        candidate=other.candidate,
                        fusion_score=other.fusion_score,
                        contributions=other.contributions,
                        conflict_group=group_id if len(group) > 1 else None,
                    )
                )
                continue
            if other.facts.content_hash == head.facts.content_hash:
                relations.append(
                    DedupeRelation(
                        rule=DEDUPE_SAME_CONTENT_SOURCE_GROUP,
                        kept_key=head.candidate.candidate_key(),
                        dropped_key=other.candidate.candidate_key(),
                        detail={"content_hash": other.facts.content_hash},
                    )
                )
                continue
            if _ranges_overlap(other, head):
                # Overlapping non-head version -> pass to conflict expansion (§10.7)
                conflicts.append(
                    FusedEntry(
                        candidate=other.candidate,
                        fusion_score=other.fusion_score,
                        contributions=other.contributions,
                        conflict_group=group_id,
                    )
                )
            else:
                relations.append(
                    DedupeRelation(
                        rule=DEDUPE_SUPERSEDED_VERSION,
                        kept_key=head.candidate.candidate_key(),
                        dropped_key=other.candidate.candidate_key(),
                        detail={"version_no": other.facts.version_no},
                    )
                )
    return visible, conflicts, relations


def _ranges_overlap(a: FusedEntry, b: FusedEntry) -> bool:
    """Half-open `[)` range overlap test (§5.1). Unbounded ends are treated as overlapping."""
    a_lo, a_hi = a.facts.valid_range_lower, a.facts.valid_range_upper
    b_lo, b_hi = b.facts.valid_range_lower, b.facts.valid_range_upper
    if a_lo is not None and b_hi is not None and a_lo >= b_hi:
        return False
    if b_lo is not None and a_hi is not None and b_lo >= a_hi:
        return False
    return True


def _source_group_dedupe(
    entries: list[FusedEntry],
) -> tuple[list[FusedEntry], list[DedupeRelation]]:
    """Source-group deduplication (§10.7: reprints from the same source group do not amplify).

    Rule: entries with identical `content_hash` and intersecting `source_group_ids` retain
    only the highest fusion score; entries without source groups are untouched so independent
    evidence is never accidentally dropped.
    """
    kept: list[FusedEntry] = []
    relations: list[DedupeRelation] = []
    for entry in sorted(
        entries, key=lambda e: (-e.fusion_score, e.candidate.candidate_key())
    ):
        groups = set(entry.facts.source_group_ids)
        shadowed = None
        if groups:
            for prev in kept:
                prev_groups = set(prev.facts.source_group_ids)
                if (
                    prev.facts.content_hash == entry.facts.content_hash
                    and groups & prev_groups
                ):
                    shadowed = prev
                    break
        if shadowed is not None:
            relations.append(
                DedupeRelation(
                    rule=DEDUPE_SAME_CONTENT_SOURCE_GROUP,
                    kept_key=shadowed.candidate.candidate_key(),
                    dropped_key=entry.candidate.candidate_key(),
                    detail={
                        "content_hash": entry.facts.content_hash,
                        "shared_source_groups": sorted(
                            groups & set(shadowed.facts.source_group_ids)
                        ),
                    },
                )
            )
            continue
        kept.append(entry)
    kept.sort(key=lambda e: (-e.fusion_score, e.candidate.best_rank, e.candidate.candidate_key()))
    return kept, relations


def fuse(
    eligible: tuple[CheckedCandidate, ...],
    *,
    params: FusionParams | None = None,
    world_as_of: datetime | None = None,
) -> FusedSet:
    """Stage 5: deterministic RRF fusion, version visibility resolution, and source-group dedup."""
    params = params or FusionParams()
    scored: list[FusedEntry] = []
    for entry in eligible:
        score, contributions = rrf_score(entry, params)
        scored.append(
            FusedEntry(candidate=entry, fusion_score=score, contributions=contributions)
        )
    visible, conflict_versions, relations = _visible_and_conflicts(
        scored, world_as_of=world_as_of
    )
    visible, source_relations = _source_group_dedupe(visible)
    relations.extend(source_relations)
    visible.sort(
        key=lambda e: (-e.fusion_score, e.candidate.best_rank, e.candidate.candidate_key())
    )
    conflict_versions.sort(
        key=lambda e: (-e.fusion_score, e.candidate.best_rank, e.candidate.candidate_key())
    )
    return FusedSet(
        entries=tuple(visible),
        conflict_versions=tuple(conflict_versions),
        dedupe_relations=tuple(relations),
        params=params,
    )


__all__ = [
    "DEFAULT_CHANNEL_WEIGHTS",
    "DEFAULT_RRF_K",
    "DEDUPE_SAME_CONTENT_SOURCE_GROUP",
    "DEDUPE_SAME_TARGET_VERSION",
    "DEDUPE_SUPERSEDED_VERSION",
    "FUSION_STRATEGY_VERSION",
    "DedupeRelation",
    "FusedEntry",
    "FusedSet",
    "FusionParams",
    "fuse",
    "rrf_score",
]
