"""Canonical table verification (Design Spec §10.2 Stage 4, §10.7 authorization & caching).

Verifies each candidate against canonical tables for scope authorization, tombstones,
availability, version head, valid time (`world_as_of`), and knowledge watermark cutoff.
Filtered items record reasons in `projection.retrieval_traces` (visible only to authorized
debug views); normal responses must never leak the existence of other scopes (§10.7).

Reads canonical `core` tables as the final authorization and version gate before fusion;
no unverified item may enter a `ContextPackage` (§10.7).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.domain.assertion_chain import chain_heads
from agent_memory.domain.enums import AssertionStatus
from agent_memory.infrastructure.db.models_core import (
    ArtifactSegment,
    BeliefRevision,
    Claim,
    ClaimVersion,
    EvidenceLink,
    SourceAssertion,
    SourceGroupMember,
    SourceRevision,
    Tombstone,
)
from agent_memory.retrieval.channels import ChannelCandidate
from agent_memory.retrieval.plan import RecallPlan

# --------------------------------------------------------------------------- #
# Filter reasons (recorded in Trace; §10.9 requires every filter to be auditable)
# --------------------------------------------------------------------------- #
FILTER_SCOPE = "scope"
FILTER_TOMBSTONE = "tombstone"
FILTER_AVAILABILITY = "availability"
FILTER_VERSION_HEAD = "version_head"
FILTER_VALID_TIME = "valid_time"
FILTER_KNOWLEDGE_CUT = "knowledge_cut"
FILTER_CANDIDATE_CAP = "candidate_cap"
FILTER_SOURCE_QUARANTINED = "source_quarantined"


@dataclass(frozen=True, slots=True)
class ProvenanceFact:
    """Provenance anchor (§10.8: every factual item carries provenance or `unverified_inference`)."""

    segment_id: str | None
    artifact_id: str | None
    locator: dict[str, Any] = field(default_factory=dict)
    source_id: str | None = None


@dataclass(frozen=True, slots=True)
class CanonicalFacts:
    """Authoritative canonical facts loaded from core tables for fusion, expansion, and packaging."""

    target_type: str
    target_id: str
    target_version_id: str | None
    claim_id: str | None
    version_no: int | None
    content_text: str
    content_hash: str
    valid_range_lower: datetime | None
    valid_range_upper: datetime | None
    event_seq: int
    subject_key: str | None
    claim_type: str | None
    predicate: str | None
    source_group_ids: tuple[str, ...]
    provenance: tuple[ProvenanceFact, ...]
    is_head: bool
    epistemic_status: str
    verification_status: str
    availability_status: str


@dataclass(frozen=True, slots=True)
class CheckedCandidate:
    """Candidate that passed canonical verification: channel records + canonical facts."""

    channels: tuple[ChannelCandidate, ...]
    facts: CanonicalFacts

    @property
    def best_rank(self) -> int:
        return min(c.rank for c in self.channels)

    @property
    def best_score(self) -> float:
        return max(c.score for c in self.channels)

    def candidate_key(self) -> tuple[str, str]:
        return self.channels[0].candidate_key()


@dataclass(frozen=True, slots=True)
class FilterRecord:
    """Filtered candidate record (Trace-only; never included in normal responses, §10.7)."""

    target_type: str
    target_id: str
    target_version_id: str | None
    reason: str
    detail: dict[str, Any] = field(default_factory=dict)

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "target_type": self.target_type,
            "target_id": self.target_id,
            "target_version_id": self.target_version_id,
            "reason": self.reason,
            "detail": self.detail,
        }


@dataclass(frozen=True, slots=True)
class EligibleSet:
    """Stage 4 output: verified candidates + filter records."""

    eligible: tuple[CheckedCandidate, ...]
    filtered: tuple[FilterRecord, ...]
    head_versions: dict[str, str] = field(default_factory=dict)  # claim_id -> head version ID

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "eligible_count": len(self.eligible),
            "filtered_count": len(self.filtered),
            "filtered": [rec.to_trace_json() for rec in self.filtered],
        }


def _as_uuid(value: str) -> uuid.UUID:
    return uuid.UUID(str(value))


def deleted_tokens(session: Session, tokens: set[str]) -> set[str]:
    """Tombstoned tokens: exact match plus expansion of claim/artifact-level tombstones (§6.10)."""
    if not tokens:
        return set()
    rows = session.execute(
        select(Tombstone.target_token, Tombstone.target_type).where(
            Tombstone.target_token.in_(sorted(tokens))
        )
    ).all()
    deleted = {str(token) for token, _ in rows}
    claim_tokens = {str(token) for token, tt in rows if tt == "claim"}
    artifact_tokens = {str(token) for token, tt in rows if tt == "artifact"}
    if claim_tokens:
        version_ids = session.execute(
            select(ClaimVersion.claim_version_id).where(
                ClaimVersion.claim_id.in_([_as_uuid(t) for t in claim_tokens])
            )
        ).scalars()
        deleted |= {str(v) for v in version_ids}
    if artifact_tokens:
        segment_ids = session.execute(
            select(ArtifactSegment.segment_id).where(
                ArtifactSegment.artifact_id.in_([_as_uuid(t) for t in artifact_tokens])
            )
        ).scalars()
        deleted |= {str(s) for s in segment_ids}
    return deleted


def range_lower(col: Any) -> Any:
    """Project tstzrange lower bound, normalizing `-infinity` to NULL (psycopg limitation, §5.1)."""
    return func.nullif(func.lower(col), text("'-infinity'::timestamptz"))


def range_upper(col: Any) -> Any:
    """Project tstzrange upper bound, normalizing `infinity` to NULL (half-open `[)`, §5.1)."""
    return func.nullif(func.upper(col), text("'infinity'::timestamptz"))


def _source_group_ids(session: Session, source_id: uuid.UUID | None) -> tuple[str, ...]:
    if source_id is None:
        return ()
    rows = session.execute(
        select(SourceGroupMember.source_group_id).where(
            SourceGroupMember.source_id == source_id
        )
    ).scalars()
    return tuple(sorted(str(g) for g in rows))


def _source_id_for_artifact(
    session: Session, artifact_id: uuid.UUID
) -> uuid.UUID | None:
    """Resolve source ID for an artifact via `core.source_revisions` (§6.3)."""
    return session.execute(
        select(SourceRevision.source_id)
        .where(SourceRevision.artifact_id == artifact_id)
        .limit(1)
    ).scalar_one_or_none()


def _source_quarantined(session: Session, artifact_id: uuid.UUID) -> bool:
    """Return True if the artifact's source is currently quarantined (chain head `trust_zone=quarantined`).

    Quarantined sources are excluded from normal recall (§6.3, §15.2 / §15.3); only the
    chain-head assertion governs current quarantine state.
    """
    source_ids = session.execute(
        select(SourceRevision.source_id).where(SourceRevision.artifact_id == artifact_id)
    ).scalars().all()
    for source_id in source_ids:
        head = session.execute(
            select(SourceAssertion)
            .where(SourceAssertion.source_id == source_id)
            .order_by(SourceAssertion.event_seq.desc())
            .limit(1)
        ).scalar_one_or_none()
        if head is not None and head.trust_zone == "quarantined":
            return True
    return False


def _belief_status(
    session: Session, *, claim_id: uuid.UUID, scope_id: uuid.UUID, target_seq: int
) -> tuple[str, str, str]:
    """Resolve 3-axis belief state from canonical `BeliefRevision` at `event_seq <= target_seq`."""
    row = session.execute(
        select(BeliefRevision)
        .where(
            BeliefRevision.claim_id == claim_id,
            BeliefRevision.scope_id == scope_id,
            BeliefRevision.event_seq <= target_seq,
        )
        .order_by(BeliefRevision.event_seq.desc())
        .limit(1)
    ).scalar_one_or_none()
    if row is None:
        return ("unknown", "unverified", "active")
    return (row.epistemic_status, row.verification_status, row.availability_status)


def load_claim_facts(
    session: Session,
    *,
    claim_id: uuid.UUID,
    claim_version_id: uuid.UUID,
    scope_id: str,
    target_seq: int,
) -> tuple[CanonicalFacts | None, str | None]:
    """Load canonical claim-version facts, returning `(facts, filter_reason)`.

    Note: projects `lower()`/`upper()` instead of selecting the raw `tstzrange` column
    because psycopg cannot load `infinity` bounds; unbounded ends normalize to NULL (§5.1).
    """
    row = session.execute(
        select(
            ClaimVersion.claim_version_id,
            ClaimVersion.claim_id,
            ClaimVersion.scope_id,
            ClaimVersion.version_no,
            ClaimVersion.content_text,
            ClaimVersion.content_hash,
            ClaimVersion.content_json,
            ClaimVersion.event_seq,
            range_lower(ClaimVersion.valid_range).label("valid_lower"),
            range_upper(ClaimVersion.valid_range).label("valid_upper"),
            Claim.subject_key,
            Claim.claim_type,
        )
        .join(Claim, Claim.claim_id == ClaimVersion.claim_id)
        .where(ClaimVersion.claim_version_id == claim_version_id)
    ).one_or_none()
    if row is None:
        return None, FILTER_VERSION_HEAD
    if row.claim_id != claim_id:
        return None, FILTER_VERSION_HEAD
    # Tombstones (§6.10): deleted objects must never enter a ContextPackage (§10.7)
    tomb = deleted_tokens(
        session, {str(row.claim_id), str(row.claim_version_id)}
    )
    if str(row.claim_id) in tomb or str(row.claim_version_id) in tomb:
        return None, FILTER_TOMBSTONE
    # Scope authorization (verify canonical row scope, §5.3)
    if str(row.scope_id) != scope_id:
        return None, FILTER_SCOPE
    if int(row.event_seq) > target_seq:
        return None, FILTER_KNOWLEDGE_CUT
    head = session.execute(
        select(ClaimVersion.claim_version_id)
        .where(ClaimVersion.claim_id == claim_id, ClaimVersion.event_seq <= target_seq)
        .order_by(ClaimVersion.version_no.desc())
        .limit(1)
    ).scalar_one_or_none()
    is_head = head is not None and head == row.claim_version_id
    lower, upper = row.valid_lower, row.valid_upper
    content_json = dict(row.content_json or {})
    predicate = content_json.get("predicate")
    links = (
        session.execute(
            select(EvidenceLink)
            .where(
                EvidenceLink.claim_version_id == claim_version_id,
                EvidenceLink.event_seq <= target_seq,
            )
            .order_by(EvidenceLink.event_seq)
        )
        .scalars()
        .all()
    )
    provenance: list[ProvenanceFact] = []
    source_groups: set[str] = set()
    # Assertion chain (§6.5, §8.4): retractions/revisions append new rows, so only chain
    # heads are effective. Reuses the same `chain_heads` helper as belief aggregation so
    # retracted evidence never leaks into retrieval provenance.
    for link in chain_heads(list(links)):
        if link.assertion_status != AssertionStatus.ACTIVE.value:
            continue  # Retracted/quarantined chain head does not provide provenance (§6.5)
        if link.source_group_id is not None:
            source_groups.add(str(link.source_group_id))
        seg = session.get(ArtifactSegment, link.segment_id)
        if seg is None:
            continue
        source_id = _source_id_for_artifact(session, seg.artifact_id)
        if source_id is not None:
            source_groups.update(_source_group_ids(session, source_id))
        provenance.append(
            ProvenanceFact(
                segment_id=str(seg.segment_id),
                artifact_id=str(seg.artifact_id),
                locator=dict(seg.locator_json or {}),
                source_id=str(source_id) if source_id is not None else None,
            )
        )
    epistemic, verification, availability = _belief_status(
        session, claim_id=claim_id, scope_id=row.scope_id, target_seq=target_seq
    )
    facts = CanonicalFacts(
        target_type="claim",
        target_id=str(row.claim_id),
        target_version_id=str(row.claim_version_id),
        claim_id=str(row.claim_id),
        version_no=int(row.version_no),
        content_text=row.content_text,
        content_hash=row.content_hash,
        valid_range_lower=lower,
        valid_range_upper=upper,
        event_seq=int(row.event_seq),
        subject_key=row.subject_key,
        claim_type=row.claim_type,
        predicate=str(predicate) if predicate is not None else None,
        source_group_ids=tuple(sorted(source_groups)),
        provenance=tuple(provenance),
        is_head=is_head,
        epistemic_status=epistemic,
        verification_status=verification,
        availability_status=availability,
    )
    return facts, None


def load_segment_facts(
    session: Session,
    *,
    segment_id: uuid.UUID,
    scope_id: str,
    target_seq: int,
) -> tuple[CanonicalFacts | None, str | None]:
    """Load canonical facts for an `artifact_segment` (segment, artifact, and source groups)."""
    seg = session.get(ArtifactSegment, segment_id)
    if seg is None:
        return None, FILTER_VERSION_HEAD
    tomb = deleted_tokens(session, {str(seg.segment_id), str(seg.artifact_id)})
    if str(seg.segment_id) in tomb or str(seg.artifact_id) in tomb:
        return None, FILTER_TOMBSTONE
    if str(seg.scope_id) != scope_id:
        return None, FILTER_SCOPE
    if int(seg.event_seq) > target_seq:
        return None, FILTER_KNOWLEDGE_CUT
    source_id = _source_id_for_artifact(session, seg.artifact_id)
    source_groups = _source_group_ids(session, source_id)
    lower = seg.observed_at if seg.observed_at is not None else None
    facts = CanonicalFacts(
        target_type="artifact_segment",
        target_id=str(seg.segment_id),
        target_version_id=None,
        claim_id=None,
        version_no=None,
        content_text=seg.content_text or "",
        content_hash=seg.content_sha256,
        valid_range_lower=lower,
        valid_range_upper=None,
        event_seq=int(seg.event_seq),
        subject_key=None,
        claim_type=None,
        predicate=None,
        source_group_ids=source_groups,
        provenance=(
            ProvenanceFact(
                segment_id=str(seg.segment_id),
                artifact_id=str(seg.artifact_id),
                locator=dict(seg.locator_json or {}),
                source_id=str(source_id) if source_id is not None else None,
            ),
        ),
        is_head=True,
        epistemic_status="unknown",
        verification_status="unverified",
        availability_status="active",
    )
    return facts, None


def check_candidates(
    session_factory: sessionmaker[Session],
    plan: RecallPlan,
    candidates: tuple[ChannelCandidate, ...],
    *,
    post_check_cap: int,
) -> EligibleSet:
    """Stage 4: canonical table verification.

    Groups multi-channel hits by candidate key `(target_type, target_version_id|target_id)`
    and verifies each against canonical tables; candidates beyond `post_check_cap` are
    truncated by best channel rank and logged with `candidate_cap` (§10.7).
    """
    grouped: dict[tuple[str, str], list[ChannelCandidate]] = {}
    for cand in candidates:
        grouped.setdefault(cand.candidate_key(), []).append(cand)

    eligible: list[CheckedCandidate] = []
    filtered: list[FilterRecord] = []
    head_versions: dict[str, str] = {}

    with session_factory() as session:
        tokens: set[str] = set()
        for key in grouped:
            tokens.update(key)
        for cand in candidates:
            tokens.add(cand.target_id)
            if cand.target_version_id:
                tokens.add(cand.target_version_id)
        deleted = deleted_tokens(session, tokens)

        for key in sorted(grouped):
            channel_records = tuple(
                sorted(grouped[key], key=lambda c: (c.channel, c.rank))
            )
            first = channel_records[0]
            target_type, target_token = key

            def _filter(reason: str, **detail: Any) -> None:
                filtered.append(
                    FilterRecord(
                        target_type=target_type,
                        target_id=first.target_id,
                        target_version_id=first.target_version_id,
                        reason=reason,
                        detail=detail,
                    )
                )

            # Scope authorization (§5.3 / §10.7): unauthorized candidates never enter the package (Trace-only)
            if any(c.scope_id != plan.scope_id for c in channel_records):
                _filter(FILTER_SCOPE)
                continue
            # Tombstones (§6.10): exact token match plus claim/artifact expansion
            if target_token in deleted or first.target_id in deleted:
                _filter(FILTER_TOMBSTONE)
                continue
            if first.target_version_id and first.target_version_id in deleted:
                _filter(FILTER_TOMBSTONE)
                continue

            if target_type == "claim":
                facts, reason = load_claim_facts(
                    session,
                    claim_id=_as_uuid(first.target_id),
                    claim_version_id=_as_uuid(first.target_version_id or first.target_id),
                    scope_id=plan.scope_id,
                    target_seq=plan.target_knowledge_seq,
                )
            elif target_type == "artifact_segment":
                # §15.2 / §15.3: quarantined sources are excluded from normal recall (blocks
                # segment candidates without changing load_segment_facts as an expansion helper)
                seg_row = session.get(ArtifactSegment, _as_uuid(first.target_id))
                if seg_row is not None and _source_quarantined(session, seg_row.artifact_id):
                    facts, reason = None, FILTER_SOURCE_QUARANTINED
                else:
                    facts, reason = load_segment_facts(
                        session,
                        segment_id=_as_uuid(first.target_id),
                        scope_id=plan.scope_id,
                        target_seq=plan.target_knowledge_seq,
                    )
            else:
                facts, reason = None, FILTER_VERSION_HEAD
            if facts is None:
                _filter(reason or FILTER_VERSION_HEAD)
                continue
            # Availability (§6.10 / §6.6): quarantined/deleting/archived/needs_review never enter
            if facts.availability_status != "active":
                _filter(FILTER_AVAILABILITY, status=facts.availability_status)
                continue
            # Valid time (`world_as_of`): half-open `[)` containment (§5.1)
            if plan.world_as_of is not None:
                t = plan.world_as_of
                lo, hi = facts.valid_range_lower, facts.valid_range_upper
                if (lo is not None and t < lo) or (hi is not None and t >= hi):
                    _filter(
                        FILTER_VALID_TIME,
                        world_as_of=t.isoformat(),
                        lower=lo.isoformat() if lo else None,
                        upper=hi.isoformat() if hi else None,
                    )
                    continue
            if facts.claim_id is not None:
                head_versions.setdefault(facts.claim_id, "")
                if facts.is_head:
                    head_versions[facts.claim_id] = facts.target_version_id or ""
            eligible.append(CheckedCandidate(channels=channel_records, facts=facts))

    # Post-check candidate cap (§10.7): deterministic truncation by best rank then candidate key
    eligible.sort(key=lambda c: (c.best_rank, c.candidate_key()))
    if len(eligible) > post_check_cap:
        for dropped in eligible[post_check_cap:]:
            filtered.append(
                FilterRecord(
                    target_type=dropped.facts.target_type,
                    target_id=dropped.facts.target_id,
                    target_version_id=dropped.facts.target_version_id,
                    reason=FILTER_CANDIDATE_CAP,
                    detail={"cap": post_check_cap},
                )
            )
        eligible = eligible[:post_check_cap]

    head_versions = {k: v for k, v in head_versions.items() if v}
    return EligibleSet(
        eligible=tuple(eligible),
        filtered=tuple(filtered),
        head_versions=head_versions,
    )


__all__ = [
    "FILTER_AVAILABILITY",
    "FILTER_CANDIDATE_CAP",
    "FILTER_KNOWLEDGE_CUT",
    "FILTER_SCOPE",
    "FILTER_TOMBSTONE",
    "FILTER_VALID_TIME",
    "FILTER_VERSION_HEAD",
    "CanonicalFacts",
    "CheckedCandidate",
    "EligibleSet",
    "FilterRecord",
    "ProvenanceFact",
    "check_candidates",
    "deleted_tokens",
    "load_claim_facts",
    "load_segment_facts",
    "range_lower",
    "range_upper",
]
