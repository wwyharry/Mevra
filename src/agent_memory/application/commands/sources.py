"""Source commands: registration and quarantine (Design Spec §6.3, §15.3, §8.5).

- `register_source`: a Source is the unit of independence, trust, and
  remediation management — not synonymous with a single file.
  `locator_fingerprint` is only a same-scope deduplication hint and does not
  determine source identity (§6.3), so sources with identical fingerprints are
  never force-merged: each registration creates a new source identity;
- `quarantine_source` (§15.3 lite): appends a `SourceAssertion`
  (`trust_zone=quarantined`), enqueues an impact-analysis job, and enqueues
  belief recomputation for affected claims. The current trust zone is resolved
  via the append-only assertion chain without overwriting history.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from sqlalchemy import select

from agent_memory.application.commands import (
    AppEnv,
    CommandContext,
    as_uuid,
    execute_canonical,
)
from agent_memory.application.dto import (
    CommandOutcome,
    QuarantineSourceRequest,
    RegisterSourceRequest,
)
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import JobType, SourceType, TrustZone
from agent_memory.domain.errors import ResourceNotFoundError, ScopeForbiddenError
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.db.models_core import (
    ArtifactSegment,
    ClaimVersion,
    EvidenceLink,
    Source,
    SourceAssertion,
    SourceRevision,
)

#: Scan cap for quarantine impact analysis and targeted recomputation (overflow truncated into omitted, §6.11)
QUARANTINE_IMPACT_LIMIT = 200


def register_source(
    env: AppEnv,
    req: RegisterSourceRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Register a Source (Design Spec §6.3). Sources sharing a locator are kept as distinct identities."""
    source_type = SourceType.safe_parse(req.source_type)
    trust_zone = TrustZone.safe_parse(req.initial_trust_zone)
    fingerprint = (
        sha256_hex(req.canonical_locator) if req.canonical_locator is not None else None
    )

    payload: dict[str, Any] = {
        "source_type": source_type.value,
        "canonical_locator": req.canonical_locator,
        "initial_trust_zone": trust_zone.value,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)  # First link in lock order (§7.1-4)
        source_id = ctx.env.idgen.new_id()
        seq = ctx.emit(
            event_type=et.SOURCE_REGISTERED,
            aggregate_type="source",
            aggregate_id=source_id,
            payload_json={
                "resource_type": "source",
                "resource_id": source_id,
                "source_type": source_type.value,
            },
        )
        ctx.session.add(
            Source(
                source_id=as_uuid(source_id),
                scope_id=as_uuid(req.scope_id),
                source_type=source_type.value,
                canonical_locator=req.canonical_locator,
                locator_fingerprint=fingerprint,
                initial_trust_zone=trust_zone.value,
                created_event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        # Explicit FK ordering: flush Source before inserting SourceAssertion
        ctx.session.flush()
        # Initial trust zone as the first link in the assertion chain (resolved via append-only chain, §6.3)
        ctx.session.add(
            SourceAssertion(
                source_assertion_id=as_uuid(ctx.env.idgen.new_id()),
                source_id=as_uuid(source_id),
                previous_assertion_id=None,
                trust_zone=trust_zone.value,
                assertion_status="active",
                reason="initial_registration",
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        return {"source_id": source_id}

    return execute_canonical(
        env,
        operation="source.register",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


def quarantine_source(
    env: AppEnv,
    req: QuarantineSourceRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Quarantine a Source (Design Spec §15.3 lite).

    Within one transaction: append a `SourceAssertion` (`quarantined`), emit
    `SOURCE_QUARANTINED`, enqueue `IMPACT_ANALYSIS`, and enqueue
    `BELIEF_RECOMPUTE` for affected claims.
    """
    trust_zone = TrustZone.safe_parse(req.trust_zone)
    payload: dict[str, Any] = {
        "source_id": req.source_id,
        "reason": req.reason,
        "trust_zone": trust_zone.value,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        source = ctx.session.get(Source, as_uuid(req.source_id))
        if source is None:
            raise ResourceNotFoundError(
                "source not found", context={"source_id": req.source_id}
            )
        if str(source.scope_id) != req.scope_id:
            raise ScopeForbiddenError("source belongs to another scope")

        # Append to assertion chain (§6.3): predecessor = current chain head (highest event_seq)
        head = ctx.session.execute(
            select(SourceAssertion)
            .where(SourceAssertion.source_id == as_uuid(req.source_id))
            .order_by(SourceAssertion.event_seq.desc())
            .limit(1)
        ).scalar_one_or_none()

        assertion_id = ctx.env.idgen.new_id()
        seq = ctx.emit(
            event_type=et.SOURCE_QUARANTINED,
            aggregate_type="source",
            aggregate_id=req.source_id,
            payload_json={
                "resource_type": "source_assertion",
                "resource_id": assertion_id,
                "source_id": req.source_id,
                "trust_zone": trust_zone.value,
            },
        )
        ctx.session.add(
            SourceAssertion(
                source_assertion_id=as_uuid(assertion_id),
                source_id=as_uuid(req.source_id),
                previous_assertion_id=head.source_assertion_id if head else None,
                trust_zone=trust_zone.value,
                assertion_status="active",
                reason=req.reason,
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )

        # Impact analysis job (§15.3): stores only object IDs and watermarks (§8.6)
        ctx.enqueue_job(
            job_type=JobType.IMPACT_ANALYSIS,
            payload={
                "source_id": req.source_id,
                "scope_id": req.scope_id,
                "actor_id": req.actor_id,
                "trigger": "source_quarantined",
                "event_watermark": seq,
            },
            dedupe_key=f"impact_analysis:{req.source_id}:{seq}",
            created_event_seq=seq,
        )
        # Enqueue targeted recomputation (§15.3): recompute all claims evidenced by artifacts from this source
        claim_ids = _affected_claim_ids(ctx, req.source_id)
        for claim_id in claim_ids[:QUARANTINE_IMPACT_LIMIT]:
            ctx.enqueue_job(
                job_type=JobType.BELIEF_RECOMPUTE,
                payload={
                    "claim_id": claim_id,
                    "scope_id": req.scope_id,
                    "actor_id": req.actor_id,
                    "trigger": "source_quarantined",
                    "event_watermark": seq,
                },
                dedupe_key=f"belief_recompute:{claim_id}:{seq}",
                created_event_seq=seq,
            )
        return {
            "source_id": req.source_id,
            "source_assertion_id": assertion_id,
            "affected_claims": str(len(claim_ids[:QUARANTINE_IMPACT_LIMIT])),
        }

    return execute_canonical(
        env,
        operation="source.quarantine",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


def _affected_claim_ids(ctx: CommandContext, source_id: str) -> list[str]:
    """Return claim IDs whose evidence segments belong to artifacts from this source (§15.3 blast radius)."""
    rows = ctx.session.execute(
        select(EvidenceLink.claim_version_id)
        .join(ArtifactSegment, ArtifactSegment.segment_id == EvidenceLink.segment_id)
        .join(SourceRevision, SourceRevision.artifact_id == ArtifactSegment.artifact_id)
        .where(SourceRevision.source_id == as_uuid(source_id))
        .distinct()
    ).all()
    claim_ids: list[str] = []
    seen: set[str] = set()
    for (claim_version_id,) in rows:
        version = ctx.session.get(ClaimVersion, claim_version_id)
        if version is None:
            continue
        cid = str(version.claim_id)
        if cid not in seen:
            seen.add(cid)
            claim_ids.append(cid)
    return claim_ids


__all__ = ["QUARANTINE_IMPACT_LIMIT", "quarantine_source", "register_source"]
