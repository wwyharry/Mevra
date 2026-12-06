"""Projection degradation matrix (Design Spec §9.4).

- CurrentBelief: resolve from canonical BeliefRevision (forbidden: serving stale cached values).
- Lexical: exact/keyword candidates over canonical text, marked as degraded (forbidden: modifying
  Claim or belief state).
- Vector: disable vector channel (retain lexical and dependency expansion); small-scale exact
  cosine scan must be explicitly tagged (forbidden: mixing vectors from different models).
- Graph: depth-limited traversal or canonical recursive CTE (forbidden: returning unbounded
  closures).
- Summary: return raw fragments with omission notes (forbidden: fabricating sourceless summaries).

All degradations are recorded in `degraded_capabilities` and the capability matrix so
they remain visible upstream (consumed by the `degraded_capabilities` field on
the ContextPackage DTO).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from agent_memory.observability.capability import CapabilityRegistry, CapabilityStatus

#: Prefix for degraded capability markers (entry format: `{capability}:{mode}`)
DEGRADATION_PREFIX = "projection"


@dataclass(frozen=True, slots=True)
class DegradationRecord:
    """Single degradation record.

    Visible upstream; recorded in `degraded_capabilities` and the capability matrix.
    """

    capability: str
    mode: str
    allowed: str
    forbidden: str
    detail: str = ""

    @property
    def marker(self) -> str:
        """Entry for `degraded_capabilities` (e.g. `vector:disabled`)."""
        return f"{self.capability}:{self.mode}"

    def to_dict(self) -> dict[str, str]:
        return {
            "capability": self.capability,
            "mode": self.mode,
            "allowed": self.allowed,
            "forbidden": self.forbidden,
            "detail": self.detail,
        }


#: Structured projection degradation matrix (Design Spec §9.4); helpers derive from this constant
#: so degradation semantics are never invented ad hoc.
DEGRADATION_TABLE: dict[str, dict[str, str]] = {
    "current_belief": {
        "allowed": "Resolve from canonical BeliefRevision",
        "forbidden": "Serving stale cached values as current",
    },
    "lexical": {
        "allowed": "Exact/keyword candidates over canonical text, marked as degraded",
        "forbidden": "Modifying Claim or belief state",
    },
    "vector": {
        "allowed": (
            "Disable vector channel (retain lexical and dependency expansion); "
            "small-scale exact cosine scan must be explicitly tagged"
        ),
        "forbidden": "Mixing vectors from different models",
    },
    "graph": {
        "allowed": "Depth-limited traversal or canonical recursive CTE",
        "forbidden": "Returning unbounded closures",
    },
    "summary": {
        "allowed": "Return raw fragments with omission notes",
        "forbidden": "Fabricating sourceless summaries",
    },
}


def _record(capability: str, mode: str, detail: str = "") -> DegradationRecord:
    rule = DEGRADATION_TABLE[capability]
    return DegradationRecord(
        capability=capability,
        mode=mode,
        allowed=rule["allowed"],
        forbidden=rule["forbidden"],
        detail=detail,
    )


def current_belief_degraded() -> DegradationRecord:
    """CurrentBelief degradation: resolve from canonical BeliefRevision.

    Never serves stale cached values as current.
    """
    return _record(
        "current_belief",
        "canonical_resolve",
        "Projection missing or lagging; falling back to canonical resolution",
    )


def lexical_degraded() -> DegradationRecord:
    """Lexical degradation: exact/keyword candidates over canonical text (never modify Claim or belief)."""
    return _record(
        "lexical",
        "keyword_candidates",
        "Lexical projection unavailable; falling back to canonical text candidates",
    )


def vector_degraded(*, exact_scan: bool = False) -> DegradationRecord:
    """Vector degradation: disable vector channel or run explicitly tagged small-scale exact cosine scan."""
    if exact_scan:
        return _record(
            "vector",
            "exact_scan",
            "Small-scale exact cosine scan (explicitly tagged)",
        )
    return _record(
        "vector",
        "disabled",
        "Vector channel disabled; retaining lexical search and dependency expansion",
    )


def graph_degraded(*, max_depth: int, max_nodes: int) -> DegradationRecord:
    """Graph degradation: depth/node-limited traversal (or canonical recursive CTE).

    Never returns unbounded closures.
    """
    return _record(
        "graph",
        "depth_limited",
        f"Recursion bounded to depth<={max_depth}, nodes<={max_nodes}",
    )


def summary_degraded() -> DegradationRecord:
    """Summary degradation: return raw fragments and omission notes (never fabricate sourceless summaries)."""
    return _record(
        "summary",
        "raw_fragments",
        "Summary unavailable; returning raw fragments with omission notes",
    )


@dataclass(slots=True)
class DegradedCapabilities:
    """Collector of degraded capabilities producing the `degraded_capabilities` list (Design Spec §9.4)."""

    _records: list[DegradationRecord]

    def __init__(self) -> None:
        self._records = []

    def add(self, record: DegradationRecord | None) -> None:
        """Record a degradation entry (deduplicated by marker to preserve deterministic ordering)."""
        if record is None:
            return
        if all(r.marker != record.marker for r in self._records):
            self._records.append(record)

    def markers(self) -> list[str]:
        """List of `degraded_capabilities` markers (`{capability}:{mode}`)."""
        return [r.marker for r in self._records]

    def to_list(self) -> list[dict[str, str]]:
        return [r.to_dict() for r in self._records]

    def apply_to_registry(self, registry: CapabilityRegistry) -> None:
        """Sync degradations into the capability matrix.

        Degraded status must always state a degradation path (Design Spec §0.4).
        """
        for record in self._records:
            registry.register(
                f"{DEGRADATION_PREFIX}.{record.capability}",
                CapabilityStatus.DEGRADED,
                basis=record.detail or record.mode,
                degradation_path=f"{record.allowed}; forbidden: {record.forbidden}",
            )

    def __bool__(self) -> bool:
        return bool(self._records)

    def as_context(self) -> dict[str, Any]:
        """Context snippet embedded in ContextPackage or service responses."""
        return {"degraded_capabilities": self.markers()}


__all__ = [
    "DEGRADATION_PREFIX",
    "DEGRADATION_TABLE",
    "DegradationRecord",
    "DegradedCapabilities",
    "current_belief_degraded",
    "graph_degraded",
    "lexical_degraded",
    "summary_degraded",
    "vector_degraded",
]
