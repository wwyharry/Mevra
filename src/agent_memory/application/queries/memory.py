"""Memory query service (Design Spec §5.2, §5.3, §6.5, §6.6; dto.MemoryQueryServiceProto).

- resolve_knowledge_seq (§5.2): resolves `knowledge_as_of(T)` to
  `max(event_seq WHERE recorded_at <= T)`; validates and returns explicit knowledge_seq directly;
- get_claim: version chain (linear based_on) and evidence assertion chain;
- list_claims: claims within a Scope (filterable by subject_key; no cross-Scope visibility, §5.3);
- get_segment_text: returns CONTENT_DELETED for deleted segments (410 semantics, §6.10);
- get_current_belief: current belief resolution (§6.6: latest BeliefRevision ordered by
  (scope_id, claim_id, event_seq DESC); M1 canonical fallback reads core directly, independent of
  projections).
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.domain.errors import (
    ContentDeletedError,
    ResourceNotFoundError,
    ValidationError,
)
from agent_memory.infrastructure.db.models_core import (
    ArtifactSegment,
    BeliefRevision,
    Claim,
    ClaimVersion,
    DomainEvent,
    EvidenceLink,
    Tombstone,
)


class MemoryQueryService:
    """`dto.MemoryQueryServiceProto` implementation: canonical core read-only queries."""

    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self._factory = session_factory

    # ------------------------------------------------------------------ #
    # §5.2 Three time axes and event watermark
    # ------------------------------------------------------------------ #
    def resolve_knowledge_seq(
        self, *, knowledge_as_of: datetime | None = None, knowledge_seq: int | None = None
    ) -> int:
        """Resolve knowledge_as_of to a knowledge watermark (§5.2: max(event_seq WHERE recorded_at <= T)).

        When both `knowledge_as_of` and `knowledge_seq` are provided, verify that they resolve to
        the same sequence (§10.1) and reject the request on mismatch; when only `knowledge_seq` is
        provided, validate non-negativity and honor the caller-supplied watermark.
        """
        if knowledge_seq is not None and knowledge_seq < 0:
            raise ValidationError("knowledge_seq must be >= 0")
        if knowledge_as_of is None:
            if knowledge_seq is not None:
                return int(knowledge_seq)
            # Unbounded -> current ledger watermark
            return self._current_watermark()
        resolved = self._resolve_as_of(knowledge_as_of)
        if knowledge_seq is not None:
            # Must match when both are supplied (Design Spec §10.1); never silently pick one
            if int(knowledge_seq) != resolved:
                raise ValidationError(
                    "knowledge_as_of and knowledge_seq resolved to different sequences "
                    "(Design Spec §10.1)",
                    context={
                        "knowledge_as_of": knowledge_as_of.isoformat(),
                        "knowledge_seq": int(knowledge_seq),
                        "resolved_seq": resolved,
                    },
                )
            return int(knowledge_seq)
        return resolved

    def _resolve_as_of(self, knowledge_as_of: datetime) -> int:
        with self._factory() as session:
            max_seq = session.execute(
                select(func.max(DomainEvent.event_seq)).where(
                    DomainEvent.recorded_at <= knowledge_as_of
                )
            ).scalar_one_or_none()
            return int(max_seq or 0)

    # ------------------------------------------------------------------ #
    # 6.5 Claim / ClaimVersion / EvidenceLink
    # ------------------------------------------------------------------ #
    def get_claim(self, claim_id: str) -> dict[str, Any]:
        """Claim, version chain, and evidence assertion chain (§6.5).

        Versions are ordered by ascending version_no with chained based_on references.
        """
        with self._factory() as session:
            claim = session.get(Claim, _uuid(claim_id))
            if claim is None:
                raise ResourceNotFoundError("claim not found", context={"claim_id": claim_id})
            versions = (
                session.execute(
                    select(ClaimVersion)
                    .where(ClaimVersion.claim_id == _uuid(claim_id))
                    .order_by(ClaimVersion.version_no)
                )
                .scalars()
                .all()
            )
            version_dicts: list[dict[str, Any]] = []
            for v in versions:
                links = (
                    session.execute(
                        select(EvidenceLink)
                        .where(EvidenceLink.claim_version_id == v.claim_version_id)
                        .order_by(EvidenceLink.event_seq)
                    )
                    .scalars()
                    .all()
                )
                version_dicts.append(
                    {
                        "claim_version_id": str(v.claim_version_id),
                        "version_no": v.version_no,
                        "content_text": v.content_text,
                        "content_json": dict(v.content_json or {}),
                        "valid_range": _range_to_json(v.valid_range),
                        "language": v.language,
                        "content_hash": v.content_hash,
                        "change_reason": v.change_reason,
                        "based_on_version_id": (
                            str(v.based_on_version_id) if v.based_on_version_id else None
                        ),
                        "event_seq": v.event_seq,
                        "recorded_at": v.recorded_at.isoformat(),
                        "evidence_links": [_link_to_dict(link) for link in links],
                    }
                )
            return {
                "claim_id": str(claim.claim_id),
                "scope_id": str(claim.scope_id),
                "subject_key": claim.subject_key,
                "claim_type": claim.claim_type,
                "created_by_actor_id": str(claim.created_by_actor_id),
                "created_event_seq": claim.created_event_seq,
                "recorded_at": claim.recorded_at.isoformat(),
                "versions": version_dicts,
            }

    def list_claims(
        self, scope_id: str, *, subject_key: str | None = None
    ) -> list[dict[str, Any]]:
        """Claim summaries within a Scope (including head version summary); no cross-Scope reads (§5.3)."""
        with self._factory() as session:
            stmt = select(Claim).where(Claim.scope_id == _uuid(scope_id))
            if subject_key is not None:
                stmt = stmt.where(Claim.subject_key == subject_key)
            claims = session.execute(stmt.order_by(Claim.created_event_seq)).scalars().all()
            result: list[dict[str, Any]] = []
            for claim in claims:
                head = session.execute(
                    select(ClaimVersion)
                    .where(ClaimVersion.claim_id == claim.claim_id)
                    .order_by(ClaimVersion.version_no.desc())
                    .limit(1)
                ).scalar_one_or_none()
                result.append(
                    {
                        "claim_id": str(claim.claim_id),
                        "scope_id": str(claim.scope_id),
                        "subject_key": claim.subject_key,
                        "claim_type": claim.claim_type,
                        "created_event_seq": claim.created_event_seq,
                        "head_version_no": head.version_no if head else None,
                        "head_claim_version_id": (
                            str(head.claim_version_id) if head else None
                        ),
                        "head_content_hash": head.content_hash if head else None,
                    }
                )
            return result

    # ------------------------------------------------------------------ #
    # §6.4 Segment / §6.6 Current belief
    # ------------------------------------------------------------------ #
    def get_segment_text(self, segment_id: str) -> dict[str, Any]:
        """Segment body text; returns CONTENT_DELETED if deleted (410, §6.10, §5.6).

        Empty content_text with a Tombstone (or purged body) is treated as deleted; empty text on a
        binary artifact returns status=empty rather than masquerading as deleted.
        """
        with self._factory() as session:
            segment = session.get(ArtifactSegment, _uuid(segment_id))
            if segment is None:
                raise ContentDeletedError(
                    "segment content is deleted (tombstone only; body read halted)",
                    context={"segment_id": segment_id},
                )
            if segment.content_text is None:
                tomb = session.execute(
                    select(Tombstone).where(
                        Tombstone.target_type == "segment",
                        Tombstone.target_token == str(segment_id),
                    )
                ).scalars().first()
                if tomb is not None:
                    raise ContentDeletedError(
                        "segment content is deleted (tombstone only; body read halted)",
                        context={"segment_id": segment_id},
                    )
                return {
                    "segment_id": str(segment.segment_id),
                    "artifact_id": str(segment.artifact_id),
                    "status": "empty",
                    "content_text": None,
                }
            return {
                "segment_id": str(segment.segment_id),
                "artifact_id": str(segment.artifact_id),
                "status": "ok",
                "content_text": segment.content_text,
                "content_sha256": segment.content_sha256,
                "locator_json": dict(segment.locator_json or {}),
                "event_seq": segment.event_seq,
            }

    def get_current_belief(self, claim_id: str) -> dict[str, Any]:
        """Current belief resolution (§6.6): latest BeliefRevision, or unknown baseline view if none."""
        with self._factory() as session:
            claim = session.get(Claim, _uuid(claim_id))
            if claim is None:
                raise ResourceNotFoundError("claim not found", context={"claim_id": claim_id})
            head = session.execute(
                select(BeliefRevision)
                .where(
                    BeliefRevision.scope_id == claim.scope_id,
                    BeliefRevision.claim_id == claim.claim_id,
                )
                .order_by(BeliefRevision.event_seq.desc())
                .limit(1)
            ).scalar_one_or_none()
            if head is None:
                return {
                    "claim_id": claim_id,
                    "has_revision": False,
                    "epistemic_status": "unknown",
                    "verification_status": "unverified",
                    "availability_status": "active",
                    "confidence": None,
                }
            return {
                "claim_id": claim_id,
                "has_revision": True,
                "belief_revision_id": str(head.belief_revision_id),
                "claim_version_id": str(head.claim_version_id),
                "previous_revision_id": (
                    str(head.previous_revision_id) if head.previous_revision_id else None
                ),
                "epistemic_status": head.epistemic_status,
                "verification_status": head.verification_status,
                "availability_status": head.availability_status,
                "confidence": str(head.confidence) if head.confidence is not None else None,
                "reason_code": head.reason_code,
                "rationale_json": dict(head.rationale_json or {}),
                "event_seq": head.event_seq,
                "recorded_at": head.recorded_at.isoformat(),
            }

    # ------------------------------------------------------------------ #
    # Internal
    # ------------------------------------------------------------------ #
    def _current_watermark(self) -> int:
        with self._factory() as session:
            row = session.execute(checkpoint_seq_sql()).first()
            return int(row[0] or 0) if row else 0


def _link_to_dict(link: EvidenceLink) -> dict[str, Any]:
    return {
        "evidence_link_id": str(link.evidence_link_id),
        "link_group_id": str(link.link_group_id),
        "previous_link_id": (
            str(link.previous_link_id) if link.previous_link_id else None
        ),
        "segment_id": str(link.segment_id),
        "polarity": link.polarity,
        "directness": link.directness,
        "evidence_role": link.evidence_role,
        "assertion_status": link.assertion_status,
        "source_group_id": str(link.source_group_id) if link.source_group_id else None,
        "event_seq": link.event_seq,
    }


def _range_to_json(value: Any) -> dict[str, str | None]:
    lower = getattr(value, "lower", None)
    upper = getattr(value, "upper", None)
    return {
        "lower": lower.isoformat() if lower else None,
        "upper": upper.isoformat() if upper else None,
    }


def checkpoint_seq_sql() -> Any:
    """Current ledger watermark (ops.ledger_checkpoints.canonical; 0 if absent)."""
    return text(
        "SELECT COALESCE((SELECT last_committed_event_seq FROM ops.ledger_checkpoints"
        " WHERE checkpoint_name = 'canonical'), 0)"
    )


def _uuid(value: str) -> Any:
    import uuid as _uuid_mod

    try:
        return _uuid_mod.UUID(str(value))
    except ValueError as exc:
        raise ValidationError("invalid uuid", context={"value": str(value)}) from exc


__all__ = ["MemoryQueryService"]
