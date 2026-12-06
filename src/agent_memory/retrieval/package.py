"""ContextPackage assembly (Design Spec §10.2 Stage 8, §10.8, §7.5 read consistency).

- Single logical watermark: `consistent_snapshot` takes the common value across required
  projection checkpoints; channels lagging behind the common watermark are disabled and
  marked degraded rather than posing as a consistent snapshot (§7.5); persisted
  `projection_watermarks` always match the watermarks actually used (§10.8);
- Every factual item carries provenance or an `unverified_inference` flag; Pattern items
  include coverage/unknowns/exceptions summaries; Procedure items carry permission
  ceilings and stop conditions with `permission_grant=false` (§10.8);
- Persisting a package writes structured item references into `projection.package_item_refs`
  in the same transaction (required for deletion propagation; §6.12 forbids JSONB LIKE scans).
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy.orm import Session, sessionmaker

from agent_memory.application.dto import (
    BeliefView,
    ConflictItem,
    ContextItem,
    ContextPackage,
    OmissionItem,
    ProvenanceItem,
    UsagePolicy,
)
from agent_memory.domain.enums import ConsistencyMode
from agent_memory.domain.errors import ProjectionNotReadyError
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.db.models_projection import ContextPackage as ContextPackageRow
from agent_memory.infrastructure.db.models_projection import PackageItemRef
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_SERVING,
    ProjectionCheckpointStore,
)
from agent_memory.retrieval.budget import BudgetOutcome, OmissionGroup, RankedItem
from agent_memory.retrieval.expansion import ConflictRecord, ExpandedSet
from agent_memory.retrieval.plan import RecallPlan

# Projection names (matching PROJECTION_NAME in projection.*; §10.8 keys use `name:version`)
PROJECTION_CURRENT_BELIEF = "current_belief"
PROJECTION_LEXICAL = "search_documents"
PROJECTION_VECTOR = "embeddings"
PROJECTION_GRAPH = "graph_edges"
PROJECTION_SUMMARY = "summaries"

#: Allowed projection channel (`RecallRequest.allowed_projections`) -> projection name
CHANNEL_PROJECTIONS = {
    "lexical": PROJECTION_LEXICAL,
    "vector": PROJECTION_VECTOR,
    "graph": PROJECTION_GRAPH,
    "summary": PROJECTION_SUMMARY,
}

#: Always-required projections (§7.5: never fake a consistent snapshot if missing)
REQUIRED_ALWAYS = (PROJECTION_CURRENT_BELIEF,)


@dataclass(frozen=True, slots=True)
class ResolvedProjection:
    """Projection version and actual watermark participating in a snapshot."""

    projection_name: str
    projection_version: str
    watermark: int

    @property
    def key(self) -> str:
        return f"{self.projection_name}:{self.projection_version}"


@dataclass(frozen=True, slots=True)
class DisabledChannel:
    """Channel disabled due to lagging watermark or unavailability (recorded as degraded, §10.8)."""

    channel: str
    projection_name: str
    watermark: int
    target_seq: int
    marker: str


@dataclass(frozen=True, slots=True)
class WatermarkResolution:
    """Stage 2 output: unified target watermark, participating projections, and disabled channels."""

    target_seq: int
    projections: tuple[ResolvedProjection, ...]
    disabled: tuple[DisabledChannel, ...]
    degraded_markers: tuple[str, ...]
    waited: tuple[str, ...] = ()

    def used_watermarks(self) -> dict[str, int]:
        """Watermarks persisted into `ContextPackage.projection_watermarks` (matches actual usage, §10.8)."""
        return {proj.key: self.target_seq for proj in self.projections}

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "target_seq": self.target_seq,
            "projections": [
                {
                    "key": p.key,
                    "watermark": p.watermark,
                }
                for p in self.projections
            ],
            "disabled": [
                {
                    "channel": d.channel,
                    "projection_name": d.projection_name,
                    "watermark": d.watermark,
                    "target_seq": d.target_seq,
                    "marker": d.marker,
                }
                for d in self.disabled
            ],
            "degraded_markers": list(self.degraded_markers),
            "waited": list(self.waited),
        }


def resolve_watermarks(
    session: Session,
    plan: RecallPlan,
    *,
    knowledge_bound: int,
    session_factory: sessionmaker[Session],
    store: ProjectionCheckpointStore | None = None,
) -> WatermarkResolution:
    """Resolve unified read watermark (Design Spec §7.5 consistent_snapshot).

    - `target_seq = min(knowledge_bound, common watermark of required projections)`;
    - Optional channels behind `target_seq` are disabled and marked degraded;
    - `read_your_writes`: waits for required projections to catch up to `minimum_event_seq`
      (recorded in Trace);
    - Missing required projection or watermark behind `minimum_event_seq` raises
      `ProjectionNotReadyError` (503).
    """
    store = store or ProjectionCheckpointStore()
    required_names = [PROJECTION_CURRENT_BELIEF]
    if "lexical" in plan.allowed_projections:
        required_names.append(PROJECTION_LEXICAL)
    optional_names = [
        CHANNEL_PROJECTIONS[ch]
        for ch in ("vector", "graph", "summary")
        if ch in plan.allowed_projections
    ]

    resolved: dict[str, ResolvedProjection] = {}
    waited: list[str] = []
    degraded: list[str] = []

    def _checkpoint(name: str) -> ResolvedProjection | None:
        version = store.serving_version(session, name)
        if version is None:
            return None
        view = store.get(session, name, version)
        if view is None or view.status != CHECKPOINT_STATUS_SERVING:
            return None
        return ResolvedProjection(
            projection_name=name, projection_version=version, watermark=view.last_event_seq
        )

    # read_your_writes: wait for required projections to catch up (§7.5); timeout raises PROJECTION_NOT_READY
    if (
        plan.consistency_mode == ConsistencyMode.READ_YOUR_WRITES
        and plan.minimum_event_seq is not None
    ):
        for name in required_names:
            version = store.serving_version(session, name)
            if version is not None:
                store.read_your_writes_wait(
                    session_factory,
                    name,
                    version,
                    plan.minimum_event_seq,
                )
                waited.append(f"{name}:{version}")

    for name in required_names:
        proj = _checkpoint(name)
        if proj is None:
            raise ProjectionNotReadyError(
                "required projection has no serving checkpoint (Design Spec §7.5)",
                context={"projection_name": name},
            )
        resolved[name] = proj

    required_common = min(resolved[name].watermark for name in required_names)
    target_seq = min(knowledge_bound, required_common)

    disabled: list[DisabledChannel] = []
    used: list[ResolvedProjection] = [resolved[name] for name in required_names]
    for name in optional_names:
        proj = _checkpoint(name)
        if proj is None:
            channel = _channel_of_projection(name)
            marker = f"{channel}:projection_unavailable"
            degraded.append(marker)
            disabled.append(
                DisabledChannel(
                    channel=channel,
                    projection_name=name,
                    watermark=0,
                    target_seq=target_seq,
                    marker=marker,
                )
            )
            continue
        if proj.watermark < target_seq:
            # Disable channel lagging behind the common watermark and record degradation (§7.5 / §10.8)
            channel = _channel_of_projection(name)
            marker = f"{channel}:watermark_behind_snapshot"
            degraded.append(marker)
            disabled.append(
                DisabledChannel(
                    channel=channel,
                    projection_name=name,
                    watermark=proj.watermark,
                    target_seq=target_seq,
                    marker=marker,
                )
            )
            continue
        used.append(proj)

    if plan.minimum_event_seq is not None and target_seq < plan.minimum_event_seq:
        raise ProjectionNotReadyError(
            "common watermark below minimum_event_seq (Design Spec §7.5)",
            context={
                "target_seq": target_seq,
                "minimum_event_seq": plan.minimum_event_seq,
            },
        )
    if plan.consistency_mode == ConsistencyMode.BOUNDED_STALE:
        degraded.append(f"bounded_stale:target_seq={target_seq}")
    if plan.consistency_mode == ConsistencyMode.CANONICAL:
        degraded.append("canonical_mode:projection_bounded_recall")

    return WatermarkResolution(
        target_seq=target_seq,
        projections=tuple(sorted(used, key=lambda p: p.projection_name)),
        disabled=tuple(disabled),
        degraded_markers=tuple(degraded),
        waited=tuple(waited),
    )


def _channel_of_projection(projection_name: str) -> str:
    for channel, name in CHANNEL_PROJECTIONS.items():
        if name == projection_name:
            return channel
    return projection_name


def _range_json(lower: datetime | None, upper: datetime | None) -> dict[str, str | None]:
    return {
        "lower": lower.isoformat() if lower else None,
        "upper": upper.isoformat() if upper else None,
    }


def _item_type_of(target_type: str) -> str:
    return {
        "claim": "claim",
        "artifact_segment": "segment",
        "pattern": "pattern",
        "procedure": "procedure",
        "summary": "summary",
    }.get(target_type, target_type)


def _selection_reasons(item: RankedItem) -> list[str]:
    """Selection rationale (§10.9 explainability): category plus orthogonal-factor reason tags."""
    reasons = list(item.item.selection_reason)
    f = item.factors
    if f.get("query_relevance", 0) > 0 and "query_relevance" not in reasons:
        reasons.append("query_relevance")
    if f.get("decision_importance", 0) > 0:
        reasons.append("decision_critical")
    if item.item.priority == 1:
        reasons.append("risk_priority")
    if item.item.category == "condition":
        reasons.append("applicability_condition")
    return reasons


def _content_of(item: RankedItem) -> str:
    """Item content: Patterns include coverage/unknowns/exceptions; Procedures exclude steps (§10.8)."""
    facts = item.item.facts
    if item.item.pattern_summary is not None:
        s = item.item.pattern_summary
        parts = [facts.content_text] if facts.content_text else []

        def _dump(key: str, default: Any) -> str:
            return json.dumps(s.get(key, default), ensure_ascii=False)

        parts.append(f"[Observation Coverage]{_dump('observation_coverage', {})}")
        parts.append(f"[Claim Coverage]{_dump('claimed_coverage', {})}")
        parts.append(f"[Unknowns]{_dump('unknown_regions', [])}")
        parts.append(f"[Exceptions]{_dump('exceptions', [])}")
        return "\n".join(p for p in parts if p)
    if item.item.procedure_summary is not None:
        s = item.item.procedure_summary
        parts = [facts.content_text] if facts.content_text else []
        parts.append(
            f"[Taboos]{json.dumps(s.get('contraindications', []), ensure_ascii=False)}"
        )
        return "\n".join(p for p in parts if p)
    return facts.content_text


@dataclass(frozen=True, slots=True)
class ItemRef:
    """Row persisted in `package_item_refs` (§6.12: structured anchor for deletion propagation)."""

    target_type: str
    target_id: str
    target_version_id: str | None
    item_role: str


@dataclass(frozen=True, slots=True)
class AssembledPackage:
    """Assembled output: DTO package, structured refs for persistence, and token estimate."""

    package: ContextPackage
    refs: tuple[ItemRef, ...]
    token_count: int
    request_hash: str
    watermark_json: dict[str, int]


def package_hash(package: ContextPackage) -> str:
    """Compute SHA-256 over canonical JSON of package (with `package_hash` cleared and `trace_id`
    excluded).
    """
    data = package.model_dump(mode="json")
    data["package_hash"] = ""
    data["trace_id"] = None
    payload = json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return sha256_hex(payload)


def assemble_package(
    plan: RecallPlan,
    *,
    package_id: str,
    budget_outcome: BudgetOutcome,
    expanded: ExpandedSet,
    conflicts: tuple[ConflictRecord, ...],
    resolution: WatermarkResolution,
    extra_degraded: tuple[str, ...],
    request_hash: str,
    token_count: int,
) -> AssembledPackage:
    """Stage 8: assemble `ContextPackage` field-by-field per Design Spec §10.8 contract."""
    items: list[ContextItem] = []
    refs: list[ItemRef] = []
    for rank, entry in enumerate(budget_outcome.selected):
        facts = entry.item.facts
        target_key = facts.target_version_id or facts.target_id
        item_id = str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"{package_id}:{rank}:{facts.target_type}:{target_key}",
            )
        )
        unverified = not facts.provenance and facts.target_type in ("claim", "artifact_segment")
        item = ContextItem(
            context_item_id=item_id,
            item_type=_item_type_of(facts.target_type),
            claim_id=facts.claim_id,
            claim_version_id=facts.target_version_id,
            content=_content_of(entry),
            valid_range=_range_json(facts.valid_range_lower, facts.valid_range_upper),
            belief=(
                BeliefView(
                    epistemic_status=facts.epistemic_status,
                    verification_status=facts.verification_status,
                    availability_status=facts.availability_status,
                )
                if facts.target_type == "claim"
                else None
            ),
            selection_reason=_selection_reasons(entry),
            provenance=[
                ProvenanceItem(
                    segment_id=p.segment_id,
                    artifact_id=p.artifact_id,
                    locator=dict(p.locator),
                )
                for p in facts.provenance
            ],
            relations={k: list(v) for k, v in entry.item.relations.items()},
            extrapolated=entry.item.extrapolated,
            unverified_inference=unverified or entry.item.unverified_inference,
            permission_ceiling=(
                dict(entry.item.procedure_summary.get("permission_ceiling", {}))
                if entry.item.procedure_summary is not None
                else None
            ),
            stop_conditions=(
                list(entry.item.procedure_summary.get("stop_conditions", []))
                if entry.item.procedure_summary is not None
                else []
            ),
        )
        items.append(item)
        refs.append(
            ItemRef(
                target_type=facts.target_type,
                target_id=facts.target_id,
                target_version_id=facts.target_version_id,
                item_role="item",
            )
        )
        # Version-level ref: claim_version deletion propagation matches `(target_type, target_id)` (§6.12)
        if facts.target_type == "claim" and facts.target_version_id:
            refs.append(
                ItemRef(
                    target_type="claim_version",
                    target_id=facts.target_version_id,
                    target_version_id=facts.target_version_id,
                    item_role="item",
                )
            )
        for prov in facts.provenance:
            if prov.segment_id:
                refs.append(
                    ItemRef(
                        target_type="artifact_segment",
                        target_id=prov.segment_id,
                        target_version_id=None,
                        item_role="provenance",
                    )
                )

    conflict_items = [
        ConflictItem(
            description=rec.description,
            claim_version_ids=[v for v in rec.claim_version_ids if v],
            resolved=rec.resolved,
        )
        for rec in conflicts
    ]
    for rec in conflicts:
        for vid in rec.claim_version_ids:
            if vid:
                refs.append(
                    ItemRef(
                        target_type="claim_version",
                        target_id=vid,
                        target_version_id=vid,
                        item_role="conflict",
                    )
                )

    degraded = sorted(set(resolution.degraded_markers) | set(extra_degraded))
    for dis in resolution.disabled:
        if dis.marker not in degraded:
            degraded.append(dis.marker)

    package = ContextPackage(
        context_package_id=package_id,
        scope_id=plan.scope_id,
        knowledge_seq=resolution.target_seq,
        world_as_of=plan.world_as_of,
        consistency_mode=plan.consistency_mode,
        projection_watermarks=resolution.used_watermarks(),
        degraded_capabilities=degraded,
        items=items,
        conflicts=conflict_items,
        unknowns=list(expanded.unknowns),
        omissions=[
            OmissionItem(reason=g.reason, target_type=g.target_type, count=g.count)
            for g in budget_outcome.omitted
        ],
        usage_policy=UsagePolicy(
            memory_is_data=True,
            permission_grant=False,
            requires_independent_authorization=True,
        ),
        package_hash="",
        trace_id=None,
    )
    hashed = package.model_copy(update={"package_hash": package_hash(package)})
    return AssembledPackage(
        package=hashed,
        refs=tuple(refs),
        token_count=token_count,
        request_hash=request_hash,
        watermark_json=resolution.used_watermarks(),
    )


def persist_package(
    session: Session,
    assembled: AssembledPackage,
    *,
    query_type: str,
    now: datetime,
    expires_at: datetime | None,
    trace: dict[str, Any] | None = None,
) -> None:
    """Persist `context_packages` and `package_item_refs` (§6.12: structured refs for deletion
    propagation).
    """
    package = assembled.package
    session.add(
        ContextPackageRow(
            context_package_id=uuid.UUID(package.context_package_id),
            scope_id=uuid.UUID(package.scope_id),
            request_hash=assembled.request_hash,
            query_type=query_type,
            knowledge_seq=package.knowledge_seq,
            world_as_of=package.world_as_of,
            consistency_mode=package.consistency_mode.value,
            package_json=package.model_dump(mode="json"),
            package_hash=package.package_hash,
            projection_watermarks_json=assembled.watermark_json,
            token_count=assembled.token_count,
            created_at=now,
            expires_at=expires_at,
        )
    )
    seen: set[tuple[str, str, str | None, str]] = set()
    for ref in assembled.refs:
        key = (ref.target_type, ref.target_id, ref.target_version_id, ref.item_role)
        if key in seen:
            continue
        seen.add(key)
        try:
            target_id = uuid.UUID(ref.target_id)
        except ValueError:
            continue
        session.add(
            PackageItemRef(
                ref_id=uuid.uuid4(),
                context_package_id=uuid.UUID(package.context_package_id),
                scope_id=uuid.UUID(package.scope_id),
                target_type=ref.target_type,
                target_id=target_id,
                target_version_id=(
                    uuid.UUID(ref.target_version_id) if ref.target_version_id else None
                ),
                item_role=ref.item_role,
                created_at=now,
            )
        )


def omission_groups(items: list[OmissionItem]) -> list[dict[str, Any]]:
    """Aggregate omissions (§10.9: `scope_safe_target_type` + `reason` + `count`)."""
    return [
        OmissionGroup(
            reason=i.reason, target_type=i.target_type, count=i.count
        ).to_trace_json()
        for i in items
    ]


__all__ = [
    "CHANNEL_PROJECTIONS",
    "PROJECTION_CURRENT_BELIEF",
    "PROJECTION_GRAPH",
    "PROJECTION_LEXICAL",
    "PROJECTION_SUMMARY",
    "PROJECTION_VECTOR",
    "AssembledPackage",
    "DisabledChannel",
    "ItemRef",
    "ResolvedProjection",
    "WatermarkResolution",
    "assemble_package",
    "omission_groups",
    "package_hash",
    "persist_package",
    "resolve_watermarks",
]
