"""Deletion selector resolution (Design Spec §15.4 steps 1–2).

Selectors (`dto.DeletionSelector`) support single Artifact, Source, Scope, time range,
Claim, and generic targets (`target:<type>:<id>`). Every selector **must resolve to a
deterministic target manifest**, persisted alongside its resolution watermark in
`ops.deletion_items` and `selector_json.resolved`.

Impact closures rely strictly on structured references (Design Spec §15.4): exact joins
over `package_item_refs`, `EvidenceLink`, `TransformationLineage`, `GraphEdge`, and
`JudgmentBasis`. **JSONB body LIKE scans are prohibited** (`jsonb_path_exists` + GIN is
reserved only for transitional supplemental diagnostics and is unused here).

The manifest has two layers:
- **Purge set (`purge`)**: objects whose plaintext/derived copies will be physically
  removed and tombstoned;
- **Affected set (`affected`)**: surviving objects that lose supporting evidence due to
  the purge and require recomputation or audit notice without being deleted
  (Design Spec §15.4 step 7 surviving-object recomputation).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from agent_memory.domain.errors import ValidationError
from agent_memory.infrastructure.db.models_core import (
    Artifact,
    ArtifactSegment,
    BeliefRevision,
    Claim,
    ClaimVersion,
    Episode,
    EvidenceLink,
    JudgmentBasis,
    Observation,
    Pattern,
    PatternSupport,
    PatternVersion,
    Procedure,
    ProcedureVersion,
    Source,
    SourceRevision,
    TransformationLineage,
)
from agent_memory.infrastructure.db.models_projection import PackageItemRef

if TYPE_CHECKING:  # pragma: no cover - typing only (deferred to avoid deletion <-> application cycle)
    from agent_memory.application.dto import DeletionSelector

#: Supported selector kinds (aligned with dto.DeletionSelector.target_type / DeletionType; §5.4)
SELECTOR_KINDS = ("artifact", "source", "scope", "claim", "time_range", "target")

#: Concrete target types accepted by the generic `target` selector (`<type>:<id>`)
GENERIC_TARGET_TYPES = (
    "artifact",
    "segment",
    "observation",
    "claim",
    "claim_version",
    "evidence_link",
    "source",
    "pattern_version",
    "procedure_version",
    "context_package",
)

#: Maximum purgeable objects per resolution (exceeding rejects: bulk deletes must narrow scope; §15.4)
MAX_RESOLVED_OBJECTS = 50_000


def _as_uuid(value: str, *, field_name: str) -> uuid.UUID:
    try:
        return uuid.UUID(str(value))
    except ValueError as exc:
        raise ValidationError(
            "invalid uuid in selector", context={"field": field_name, "value": str(value)}
        ) from exc


def _sorted_ids(ids: set[uuid.UUID]) -> tuple[str, ...]:
    return tuple(str(i) for i in sorted(ids, key=str))


@dataclass(frozen=True, slots=True)
class ResolvedDeletion:
    """Deterministic deletion manifest (Design Spec §15.4): purge set, affected set, and watermark.

    All collections are deterministically sorted tuples of strings so the exact same manifest
    can be persisted and replayed upon crash resumption; `resolved_watermark` captures the
    canonical event watermark at resolution time.
    """

    scope_id: str
    deletion_type: str
    resolved_watermark: int
    resolved_at: datetime
    # ---- Purge set (physical removal + Tombstone) ----
    artifact_ids: tuple[str, ...] = ()
    segment_ids: tuple[str, ...] = ()
    observation_ids: tuple[str, ...] = ()
    claim_ids: tuple[str, ...] = ()
    claim_version_ids: tuple[str, ...] = ()
    evidence_link_ids: tuple[str, ...] = ()
    source_ids: tuple[str, ...] = ()
    pattern_version_ids: tuple[str, ...] = ()
    procedure_version_ids: tuple[str, ...] = ()
    context_package_ids: tuple[str, ...] = ()
    episode_ids: tuple[str, ...] = ()
    storage_keys: tuple[str, ...] = ()
    seed_refs: tuple[tuple[str, str], ...] = ()
    # ---- Affected set (recompute / audit notice, not deleted) ----
    recompute_claim_ids: tuple[str, ...] = ()
    judgment_ids: tuple[str, ...] = ()
    pattern_ids: tuple[str, ...] = ()
    procedure_ids: tuple[str, ...] = ()
    lineage_ids: tuple[str, ...] = ()
    belief_revision_ids: tuple[str, ...] = ()
    warnings: tuple[str, ...] = field(default_factory=tuple)

    def all_target_refs(self) -> tuple[tuple[str, str], ...]:
        """Return all purge targets `(target_type, target_id)` for DeletionItem and Tombstone creation."""
        typed: tuple[tuple[str, tuple[str, ...]], ...] = (
            ("artifact", self.artifact_ids),
            ("segment", self.segment_ids),
            ("observation", self.observation_ids),
            ("claim", self.claim_ids),
            ("claim_version", self.claim_version_ids),
            ("evidence_link", self.evidence_link_ids),
            ("source", self.source_ids),
            ("pattern_version", self.pattern_version_ids),
            ("procedure_version", self.procedure_version_ids),
            ("context_package", self.context_package_ids),
            ("episode", self.episode_ids),
        )
        refs: list[tuple[str, str]] = []
        seen: set[tuple[str, str]] = set()
        for target_type, ids in typed:
            for target_id in ids:
                key = (target_type, target_id)
                if key not in seen:
                    seen.add(key)
                    refs.append(key)
        return tuple(sorted(refs))

    def to_manifest(self) -> dict[str, Any]:
        """Serialize the deterministic manifest for `ops.deletion_requests.selector_json.resolved`."""
        return {
            "scope_id": self.scope_id,
            "deletion_type": self.deletion_type,
            "resolved_watermark": self.resolved_watermark,
            "resolved_at": self.resolved_at.isoformat(),
            "purge": {
                "artifact_ids": list(self.artifact_ids),
                "segment_ids": list(self.segment_ids),
                "observation_ids": list(self.observation_ids),
                "claim_ids": list(self.claim_ids),
                "claim_version_ids": list(self.claim_version_ids),
                "evidence_link_ids": list(self.evidence_link_ids),
                "source_ids": list(self.source_ids),
                "pattern_version_ids": list(self.pattern_version_ids),
                "procedure_version_ids": list(self.procedure_version_ids),
                "context_package_ids": list(self.context_package_ids),
                "episode_ids": list(self.episode_ids),
                "storage_keys": list(self.storage_keys),
            },
            "affected": {
                "recompute_claim_ids": list(self.recompute_claim_ids),
                "judgment_ids": list(self.judgment_ids),
                "pattern_ids": list(self.pattern_ids),
                "procedure_ids": list(self.procedure_ids),
                "lineage_ids": list(self.lineage_ids),
                "belief_revision_ids": list(self.belief_revision_ids),
            },
            "seed_refs": [list(r) for r in self.seed_refs],
            "warnings": list(self.warnings),
            "object_count": len(self.all_target_refs()),
        }

    @classmethod
    def from_manifest(
        cls, manifest: dict[str, Any], *, resolved_at: datetime
    ) -> ResolvedDeletion:
        """Reconstruct from a persisted manifest to replay identically on crash resumption."""
        purge = manifest.get("purge", {})
        affected = manifest.get("affected", {})
        return cls(
            scope_id=str(manifest["scope_id"]),
            deletion_type=str(manifest["deletion_type"]),
            resolved_watermark=int(manifest["resolved_watermark"]),
            resolved_at=resolved_at,
            artifact_ids=tuple(purge.get("artifact_ids", ())),
            segment_ids=tuple(purge.get("segment_ids", ())),
            observation_ids=tuple(purge.get("observation_ids", ())),
            claim_ids=tuple(purge.get("claim_ids", ())),
            claim_version_ids=tuple(purge.get("claim_version_ids", ())),
            evidence_link_ids=tuple(purge.get("evidence_link_ids", ())),
            source_ids=tuple(purge.get("source_ids", ())),
            pattern_version_ids=tuple(purge.get("pattern_version_ids", ())),
            procedure_version_ids=tuple(purge.get("procedure_version_ids", ())),
            context_package_ids=tuple(purge.get("context_package_ids", ())),
            episode_ids=tuple(purge.get("episode_ids", ())),
            storage_keys=tuple(purge.get("storage_keys", ())),
            recompute_claim_ids=tuple(affected.get("recompute_claim_ids", ())),
            judgment_ids=tuple(affected.get("judgment_ids", ())),
            pattern_ids=tuple(affected.get("pattern_ids", ())),
            procedure_ids=tuple(affected.get("procedure_ids", ())),
            lineage_ids=tuple(affected.get("lineage_ids", ())),
            belief_revision_ids=tuple(affected.get("belief_revision_ids", ())),
            seed_refs=tuple(tuple(r) for r in manifest.get("seed_refs", ())),
            warnings=tuple(manifest.get("warnings", ())),
        )


@dataclass(slots=True)
class _Closure:
    """Mutable closure sets accumulated during selector resolution."""

    scope_ids: set[uuid.UUID] = field(default_factory=set)
    source_ids: set[uuid.UUID] = field(default_factory=set)
    artifact_ids: set[uuid.UUID] = field(default_factory=set)
    segment_ids: set[uuid.UUID] = field(default_factory=set)
    observation_ids: set[uuid.UUID] = field(default_factory=set)
    claim_ids: set[uuid.UUID] = field(default_factory=set)
    claim_version_ids: set[uuid.UUID] = field(default_factory=set)
    evidence_link_ids: set[uuid.UUID] = field(default_factory=set)
    belief_revision_ids: set[uuid.UUID] = field(default_factory=set)
    judgment_ids: set[uuid.UUID] = field(default_factory=set)
    pattern_ids: set[uuid.UUID] = field(default_factory=set)
    pattern_version_ids: set[uuid.UUID] = field(default_factory=set)
    procedure_ids: set[uuid.UUID] = field(default_factory=set)
    procedure_version_ids: set[uuid.UUID] = field(default_factory=set)
    lineage_ids: set[uuid.UUID] = field(default_factory=set)
    context_package_ids: set[uuid.UUID] = field(default_factory=set)
    episode_ids: set[uuid.UUID] = field(default_factory=set)
    storage_keys: set[str] = field(default_factory=set)
    seed_refs: set[tuple[str, str]] = field(default_factory=set)
    #: Claim-level purge (direct claim hit or full-chain scope/time-range purge; §15.4 step 7)
    claim_purge: set[uuid.UUID] = field(default_factory=set)
    #: Version-level purge (single version via generic target selector; chain spliced)
    version_purge: set[uuid.UUID] = field(default_factory=set)


def resolve_selector(
    session: Session,
    selector: DeletionSelector,
    *,
    scope_id: str,
    deletion_type: str,
    resolved_watermark: int,
    resolved_at: datetime,
) -> ResolvedDeletion:
    """Resolve a selector into a deterministic object manifest (Design Spec §15.4).

    Closure expansion uses only exact joins over structured references (`package_item_refs`,
    `EvidenceLink`, `TransformationLineage`, `JudgmentBasis`, `PatternSupport`), never JSONB
    body scans.
    """
    kind = selector.target_type
    if kind not in SELECTOR_KINDS:
        raise ValidationError(
            "unknown selector kind",
            context={"target_type": kind, "allowed": list(SELECTOR_KINDS)},
        )
    closure = _Closure()
    closure.scope_ids.add(_as_uuid(scope_id, field_name="scope_id"))

    if kind == "artifact":
        artifact_id = _require_target_id(selector)
        closure.seed_refs.add(("artifact", artifact_id))
        closure.artifact_ids.add(_as_uuid(artifact_id, field_name="target_id"))
    elif kind == "source":
        source_id = _require_target_id(selector)
        closure.seed_refs.add(("source", source_id))
        closure.source_ids.add(_as_uuid(source_id, field_name="target_id"))
    elif kind == "scope":
        target_scope = _require_target_id(selector)
        closure.seed_refs.add(("scope", target_scope))
        closure.scope_ids.add(_as_uuid(target_scope, field_name="target_id"))
    elif kind == "claim":
        claim_id = _require_target_id(selector)
        closure.seed_refs.add(("claim", claim_id))
        closure.claim_purge.add(_as_uuid(claim_id, field_name="target_id"))
    elif kind == "time_range":
        _seed_time_range(session, selector, scope_id=scope_id, closure=closure)
    else:  # target: generic single target (<type>:<id>)
        target_type, target_id = _parse_generic_target(selector)
        closure.seed_refs.add((target_type, target_id))
        _seed_generic(closure, target_type, target_id)

    _expand_closure(session, closure)

    purge_link_ids = _purgeable_evidence_links(session, closure)
    purge_version_ids = set(closure.version_purge)
    for claim_id in closure.claim_purge:
        purge_version_ids.update(_versions_of_claim(session, claim_id))

    total = (
        len(closure.artifact_ids)
        + len(closure.segment_ids)
        + len(closure.observation_ids)
        + len(closure.claim_purge)
        + len(purge_version_ids)
        + len(purge_link_ids)
        + len(closure.source_ids)
        + len(closure.pattern_version_ids)
        + len(closure.procedure_version_ids)
        + len(closure.context_package_ids)
    )
    if total > MAX_RESOLVED_OBJECTS:
        raise ValidationError(
            "deletion selector resolves to too many objects (narrow the scope and retry; §15.4)",
            context={"object_count": total, "limit": MAX_RESOLVED_OBJECTS},
        )

    return ResolvedDeletion(
        scope_id=scope_id,
        deletion_type=deletion_type,
        resolved_watermark=resolved_watermark,
        resolved_at=resolved_at,
        artifact_ids=_sorted_ids(closure.artifact_ids),
        segment_ids=_sorted_ids(closure.segment_ids),
        observation_ids=_sorted_ids(closure.observation_ids),
        claim_ids=_sorted_ids(closure.claim_purge),
        claim_version_ids=_sorted_ids(purge_version_ids),
        evidence_link_ids=_sorted_ids(purge_link_ids),
        source_ids=_sorted_ids(closure.source_ids),
        pattern_version_ids=_sorted_ids(closure.pattern_version_ids),
        procedure_version_ids=_sorted_ids(closure.procedure_version_ids),
        context_package_ids=_sorted_ids(closure.context_package_ids),
        episode_ids=_sorted_ids(closure.episode_ids),
        storage_keys=tuple(sorted(closure.storage_keys)),
        seed_refs=tuple(sorted(closure.seed_refs)),
        recompute_claim_ids=_sorted_ids(closure.claim_ids - closure.claim_purge),
        judgment_ids=_sorted_ids(closure.judgment_ids),
        pattern_ids=_sorted_ids(closure.pattern_ids),
        procedure_ids=_sorted_ids(closure.procedure_ids),
        lineage_ids=_sorted_ids(closure.lineage_ids),
        belief_revision_ids=_sorted_ids(closure.belief_revision_ids),
    )


# --------------------------------------------------------------------------- #
# Seed resolution
# --------------------------------------------------------------------------- #
def _require_target_id(selector: DeletionSelector) -> str:
    if not selector.target_id:
        raise ValidationError(
            "selector requires target_id", context={"target_type": selector.target_type}
        )
    return str(selector.target_id)


def _parse_generic_target(selector: DeletionSelector) -> tuple[str, str]:
    """Parse generic target selector `<type>:<id>` (Design Spec §15.4 target selector)."""
    raw = _require_target_id(selector)
    if ":" not in raw:
        raise ValidationError(
            "generic target selector must be '<type>:<id>'",
            context={"value": raw, "allowed": list(GENERIC_TARGET_TYPES)},
        )
    target_type, target_id = raw.split(":", 1)
    if target_type not in GENERIC_TARGET_TYPES:
        raise ValidationError(
            "unknown generic target type",
            context={"target_type": target_type, "allowed": list(GENERIC_TARGET_TYPES)},
        )
    _as_uuid(target_id, field_name="target_id")
    return target_type, target_id


def _seed_generic(closure: _Closure, target_type: str, target_id: str) -> None:
    uid = uuid.UUID(target_id)
    if target_type == "claim":
        closure.claim_purge.add(uid)
    elif target_type == "claim_version":
        closure.version_purge.add(uid)
    elif target_type == "artifact":
        closure.artifact_ids.add(uid)
    elif target_type == "segment":
        closure.segment_ids.add(uid)
    elif target_type == "observation":
        closure.observation_ids.add(uid)
    elif target_type == "evidence_link":
        closure.evidence_link_ids.add(uid)
    elif target_type == "source":
        closure.source_ids.add(uid)
    elif target_type == "pattern_version":
        closure.pattern_version_ids.add(uid)
    elif target_type == "procedure_version":
        closure.procedure_version_ids.add(uid)
    elif target_type == "context_package":
        closure.context_package_ids.add(uid)


def _seed_time_range(
    session: Session, selector: DeletionSelector, *, scope_id: str, closure: _Closure
) -> None:
    """Resolve time_range selector into Artifacts, Observations, and ClaimVersions (§15.4)."""
    if not selector.time_range:
        raise ValidationError("time_range selector requires time_range bounds")
    lower = selector.time_range.get("lower")
    upper = selector.time_range.get("upper")
    if not lower and not upper:
        raise ValidationError("time_range requires at least one bound")
    lo = _parse_time(lower, field_name="lower")
    hi = _parse_time(upper, field_name="upper")
    if lo is not None and hi is not None and lo >= hi:
        raise ValidationError("time_range lower must be before upper")
    scope = uuid.UUID(scope_id)
    closure.seed_refs.add(("time_range", f"{lower or ''}..{upper or ''}"))

    def _in_range(column: Any) -> list[Any]:
        cond: list[Any] = []
        if lo is not None:
            cond.append(column >= lo)
        if hi is not None:
            cond.append(column < hi)
        return cond

    rows = session.execute(
        select(Artifact.artifact_id).where(
            Artifact.scope_id == scope,
            Artifact.captured_at.is_not(None),
            *_in_range(Artifact.captured_at),
        )
    ).scalars()
    closure.artifact_ids.update(rows)
    rows = session.execute(
        select(Observation.observation_id).where(
            Observation.scope_id == scope,
            Observation.observed_at.is_not(None),
            *_in_range(Observation.observed_at),
        )
    ).scalars()
    closure.observation_ids.update(rows)
    pairs = session.execute(
        select(ClaimVersion.claim_version_id, ClaimVersion.claim_id).where(
            ClaimVersion.scope_id == scope, *_in_range(ClaimVersion.recorded_at)
        )
    ).all()
    closure.claim_version_ids.update(p[0] for p in pairs)
    # Linear version chains cannot have broken links (§6.15-1): purge entire Claim chain for matched versions.
    closure.claim_purge.update(p[1] for p in pairs)


def _parse_time(value: Any, *, field_name: str) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value))
    except ValueError as exc:
        raise ValidationError(
            "invalid time bound in selector",
            context={"field": field_name, "value": str(value)},
        ) from exc


# --------------------------------------------------------------------------- #
# Impact closure (exact joins on structured references; Design Spec §15.4 step 2)
# --------------------------------------------------------------------------- #
def _expand_closure(session: Session, closure: _Closure) -> None:
    """Expand impact closure to a fixed point (bounded iterations; exact joins only)."""
    for _ in range(16):  # Bounded-iteration guard (typically converges in 2–4 rounds)
        before = _snapshot_size(closure)
        _expand_artifacts(session, closure)
        _expand_sources(session, closure)
        _expand_scopes(session, closure)
        _expand_claims(session, closure)
        _expand_segments(session, closure)
        _expand_lineage(session, closure)
        _expand_patterns_procedures(session, closure)
        _expand_packages(session, closure)
        if _snapshot_size(closure) == before:
            break

    # Storage keys (internal physical file keys; never plaintext)
    if closure.artifact_ids:
        rows = session.execute(
            select(Artifact.storage_key).where(
                Artifact.artifact_id.in_(sorted(closure.artifact_ids, key=str))
            )
        ).scalars()
        closure.storage_keys.update(str(r) for r in rows)


def _snapshot_size(closure: _Closure) -> int:
    return sum(
        len(getattr(closure, name))
        for name in (
            "source_ids",
            "artifact_ids",
            "segment_ids",
            "observation_ids",
            "claim_ids",
            "claim_version_ids",
            "evidence_link_ids",
            "belief_revision_ids",
            "judgment_ids",
            "pattern_ids",
            "pattern_version_ids",
            "procedure_ids",
            "procedure_version_ids",
            "lineage_ids",
            "context_package_ids",
            "episode_ids",
        )
    )


def _expand_artifacts(session: Session, closure: _Closure) -> None:
    if closure.artifact_ids:
        rows = session.execute(
            select(ArtifactSegment.segment_id).where(
                ArtifactSegment.artifact_id.in_(sorted(closure.artifact_ids, key=str))
            )
        ).scalars()
        closure.segment_ids.update(rows)


def _expand_sources(session: Session, closure: _Closure) -> None:
    if closure.source_ids:
        rows = session.execute(
            select(SourceRevision.artifact_id).where(
                SourceRevision.source_id.in_(sorted(closure.source_ids, key=str))
            )
        ).scalars()
        closure.artifact_ids.update(rows)


def _expand_scopes(session: Session, closure: _Closure) -> None:
    """Scope selector: include all content objects within the scope for full-scope purge."""
    seeded_scopes = {uuid.UUID(tid) for t, tid in closure.seed_refs if t == "scope"}
    for scope in sorted(seeded_scopes, key=str):
        closure.artifact_ids.update(
            session.execute(
                select(Artifact.artifact_id).where(Artifact.scope_id == scope)
            ).scalars()
        )
        closure.claim_purge.update(
            session.execute(select(Claim.claim_id).where(Claim.scope_id == scope)).scalars()
        )
        closure.observation_ids.update(
            session.execute(
                select(Observation.observation_id).where(Observation.scope_id == scope)
            ).scalars()
        )
        closure.episode_ids.update(
            session.execute(select(Episode.episode_id).where(Episode.scope_id == scope)).scalars()
        )
        closure.source_ids.update(
            session.execute(select(Source.source_id).where(Source.scope_id == scope)).scalars()
        )
        closure.pattern_ids.update(
            session.execute(select(Pattern.pattern_id).where(Pattern.scope_id == scope)).scalars()
        )
        closure.procedure_ids.update(
            session.execute(
                select(Procedure.procedure_id).where(Procedure.scope_id == scope)
            ).scalars()
        )


def _expand_claims(session: Session, closure: _Closure) -> None:
    if closure.claim_ids or closure.claim_purge:
        claim_ids = closure.claim_ids | closure.claim_purge
        rows = session.execute(
            select(ClaimVersion.claim_version_id).where(
                ClaimVersion.claim_id.in_(sorted(claim_ids, key=str))
            )
        ).scalars()
        closure.claim_version_ids.update(rows)
        rows = session.execute(
            select(BeliefRevision.belief_revision_id).where(
                BeliefRevision.claim_id.in_(sorted(claim_ids, key=str))
            )
        ).scalars()
        closure.belief_revision_ids.update(rows)
    if closure.claim_version_ids:
        cv_sorted = sorted(closure.claim_version_ids, key=str)
        rows = session.execute(
            select(EvidenceLink.evidence_link_id).where(EvidenceLink.claim_version_id.in_(cv_sorted))
        ).scalars()
        closure.evidence_link_ids.update(rows)
        rows = session.execute(
            select(JudgmentBasis.judgment_id).where(JudgmentBasis.claim_version_id.in_(cv_sorted))
        ).scalars()
        closure.judgment_ids.update(rows)
        rows = session.execute(
            select(PatternSupport.pattern_version_id).where(
                PatternSupport.claim_version_id.in_(cv_sorted)
            )
        ).scalars()
        closure.pattern_version_ids.update(rows)


def _expand_segments(session: Session, closure: _Closure) -> None:
    if not closure.segment_ids:
        return
    seg_sorted = sorted(closure.segment_ids, key=str)
    rows = session.execute(
        select(EvidenceLink.evidence_link_id).where(EvidenceLink.segment_id.in_(seg_sorted))
    ).scalars()
    closure.evidence_link_ids.update(rows)
    pairs = session.execute(
        select(EvidenceLink.claim_version_id, ClaimVersion.claim_id)
        .join(ClaimVersion, ClaimVersion.claim_version_id == EvidenceLink.claim_version_id)
        .where(EvidenceLink.segment_id.in_(seg_sorted))
    ).all()
    closure.claim_version_ids.update(p[0] for p in pairs)
    closure.claim_ids.update(p[1] for p in pairs)  # Affected Claims (recomputation candidates)
    rows = session.execute(
        select(Observation.observation_id).where(Observation.source_segment_id.in_(seg_sorted))
    ).scalars()
    closure.observation_ids.update(rows)


def _expand_lineage(session: Session, closure: _Closure) -> None:
    """Bidirectional exact join on TransformationLineage (Design Spec §6.9 input/output index)."""
    inputs: list[tuple[str, uuid.UUID]] = [("segment", i) for i in closure.segment_ids]
    inputs += [("claim_version", i) for i in closure.claim_version_ids]
    inputs += [("claim", i) for i in closure.claim_ids | closure.claim_purge]
    if not inputs:
        return
    ors = [
        (TransformationLineage.input_type == t) & (TransformationLineage.input_id == i)
        for t, i in inputs
    ]
    rows = session.execute(select(TransformationLineage).where(or_(*ors))).scalars().all()
    for row in rows:
        closure.lineage_ids.add(row.lineage_id)
        out_type, out_id = str(row.output_type), row.output_id
        if out_type == "claim":
            closure.claim_ids.add(out_id)
        elif out_type == "claim_version":
            closure.claim_version_ids.add(out_id)
        elif out_type == "observation":
            closure.observation_ids.add(out_id)


def _expand_patterns_procedures(session: Session, closure: _Closure) -> None:
    if closure.pattern_ids:
        rows = session.execute(
            select(PatternVersion.pattern_version_id).where(
                PatternVersion.pattern_id.in_(sorted(closure.pattern_ids, key=str))
            )
        ).scalars()
        closure.pattern_version_ids.update(rows)
    if closure.pattern_version_ids:
        rows = session.execute(
            select(PatternVersion.pattern_id).where(
                PatternVersion.pattern_version_id.in_(
                    sorted(closure.pattern_version_ids, key=str)
                )
            )
        ).scalars()
        closure.pattern_ids.update(rows)
    if closure.procedure_ids:
        rows = session.execute(
            select(ProcedureVersion.procedure_version_id).where(
                ProcedureVersion.procedure_id.in_(sorted(closure.procedure_ids, key=str))
            )
        ).scalars()
        closure.procedure_version_ids.update(rows)
    if closure.procedure_version_ids:
        rows = session.execute(
            select(ProcedureVersion.procedure_id).where(
                ProcedureVersion.procedure_version_id.in_(
                    sorted(closure.procedure_version_ids, key=str)
                )
            )
        ).scalars()
        closure.procedure_ids.update(rows)


def _expand_packages(session: Session, closure: _Closure) -> None:
    """Locate context packages containing deleted items via `package_item_refs` (§6.12, §15.4 step 2)."""
    pairs: list[tuple[str, uuid.UUID]] = []
    for t, ids in (
        ("artifact", closure.artifact_ids),
        ("segment", closure.segment_ids),
        ("observation", closure.observation_ids),
        ("claim", closure.claim_ids | closure.claim_purge),
        ("claim_version", closure.claim_version_ids | closure.version_purge),
        ("pattern_version", closure.pattern_version_ids),
        ("procedure_version", closure.procedure_version_ids),
    ):
        pairs.extend((t, i) for i in ids)
    if not pairs:
        return
    ors = [(PackageItemRef.target_type == t) & (PackageItemRef.target_id == i) for t, i in pairs]
    rows = session.execute(select(PackageItemRef.context_package_id).where(or_(*ors))).scalars()
    closure.context_package_ids.update(rows)


# --------------------------------------------------------------------------- #
# Purge-set determination (distinguish "delete" vs "recompute"; §15.4 steps 5/7)
# --------------------------------------------------------------------------- #
def _versions_of_claim(session: Session, claim_id: uuid.UUID) -> set[uuid.UUID]:
    rows = session.execute(
        select(ClaimVersion.claim_version_id).where(ClaimVersion.claim_id == claim_id)
    ).scalars()
    return set(rows)


def _purgeable_evidence_links(session: Session, closure: _Closure) -> set[uuid.UUID]:
    """Purge only evidence links referencing deleted segments/versions; keep surviving Claim evidence."""
    if not closure.evidence_link_ids:
        return set()
    purge_versions = set(closure.version_purge)
    for claim_id in closure.claim_purge:
        purge_versions.update(_versions_of_claim(session, claim_id))
    rows = session.execute(
        select(
            EvidenceLink.evidence_link_id, EvidenceLink.segment_id, EvidenceLink.claim_version_id
        ).where(EvidenceLink.evidence_link_id.in_(sorted(closure.evidence_link_ids, key=str)))
    ).all()
    purge_segments = set(closure.segment_ids)
    return {
        link_id
        for link_id, segment_id, cv_id in rows
        if segment_id in purge_segments or cv_id in purge_versions
    }


__all__ = [
    "GENERIC_TARGET_TYPES",
    "MAX_RESOLVED_OBJECTS",
    "SELECTOR_KINDS",
    "ResolvedDeletion",
    "resolve_selector",
]
