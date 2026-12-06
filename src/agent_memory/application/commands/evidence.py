"""EvidenceLink command (Design Spec §8.4, §6.5).

Pre-commit checks (§8.4):
1. Target `ClaimVersion` and evidence `Segment` belong to the authorized scope;
2. The segment exists and has not been deleted;
3. Polarity, directness, and evidence role are complete;
4. Source group is specified or flagged as pending review;
5. `self_assessment` cannot serve as independent external verification (treated
   as contextual by the belief algorithm, §8.5);
6. Evidence points to an exact `ClaimVersion` — version changes do not
   automatically inherit old links.

Withdrawals append to the assertion chain: a new assertion (`withdrawn`) under
the same `link_group_id` without deleting historical links unless an authorized
deletion is executed (§8.4). The chain head (highest `event_seq`) is the active
assertion for that evidence relationship.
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
from agent_memory.application.dto import AddEvidenceLinkRequest, CommandOutcome
from agent_memory.domain import event_types as et
from agent_memory.domain.assertion_chain import chain_heads
from agent_memory.domain.enums import AssertionStatus, EvidenceRole, JobType
from agent_memory.domain.errors import (
    ContentDeletedError,
    ResourceNotFoundError,
    ScopeForbiddenError,
)
from agent_memory.infrastructure.db.models_core import (
    ArtifactSegment,
    ClaimVersion,
    EvidenceLink,
    SourceGroup,
    Tombstone,
)

#: Intent key in rationale_json for assertion-chain appends: withdrawn | active (§6.5)
ASSERTION_ACTION_KEY = "assertion_status"


def add_evidence_link(
    env: AppEnv,
    req: AddEvidenceLinkRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Commit an evidence-link assertion (Design Spec §8.4).

    When `previous_link_id` is given, appends to the existing assertion chain
    (withdrawal/revision) reusing `link_group_id`; the assertion status comes
    from `rationale_json["assertion_status"]` (default `active`). New evidence
    adds only an `EvidenceLink` without creating a `ClaimVersion` (§8.3) and
    enqueues belief recomputation.
    """
    # Schema validation outside transaction (§7.1 Step 1)
    evidence_role = EvidenceRole.safe_parse(req.evidence_role)
    rationale = dict(req.rationale_json)
    action_raw = rationale.get(ASSERTION_ACTION_KEY, AssertionStatus.ACTIVE.value)
    assertion_status = AssertionStatus.safe_parse(action_raw)
    if req.directness.value == "self_assessment" and assertion_status == AssertionStatus.ACTIVE:
        # Self-assessment may remain as context but never as independent external verification (§8.4, §8.5)
        rationale.setdefault("self_assessment_note", "not_independent_verification")
    if req.source_group_id is None:
        # Unspecified source group -> flag for review (§8.4 Check 4)
        rationale.setdefault("source_group_pending_review", True)

    payload: dict[str, Any] = {
        "claim_version_id": req.claim_version_id,
        "segment_id": req.segment_id,
        "polarity": req.polarity.value,
        "directness": req.directness.value,
        "evidence_role": evidence_role.value,
        "source_group_id": req.source_group_id,
        "rationale_json": rationale,
        "observed_at": req.observed_at.isoformat() if req.observed_at else None,
        "previous_link_id": req.previous_link_id,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)  # First link in lock order (§7.1-4)

        # Checks 1 & 6: ClaimVersion exists, is in the authorized scope, and targets an exact version (§8.4)
        claim_version = ctx.session.get(ClaimVersion, as_uuid(req.claim_version_id))
        if claim_version is None:
            raise ResourceNotFoundError(
                "claim version not found",
                context={"claim_version_id": req.claim_version_id},
            )
        if str(claim_version.scope_id) != req.scope_id:
            raise ScopeForbiddenError("claim version belongs to another scope")

        # Check 2: segment exists, is not deleted, and matches scope (§8.4)
        segment = ctx.session.get(ArtifactSegment, as_uuid(req.segment_id))
        tomb = ctx.session.execute(
            select(Tombstone).where(
                Tombstone.target_type == "segment",
                Tombstone.target_token == str(req.segment_id),
            )
        ).scalars().first()
        if tomb is not None:
            # Authorized deletion -> CONTENT_DELETED (410, §6.10)
            raise ContentDeletedError(
                "segment content is deleted (tombstone only; stop reading content)",
                context={"segment_id": req.segment_id},
            )
        if segment is None:
            raise ResourceNotFoundError(
                "segment not found", context={"segment_id": req.segment_id}
            )
        if str(segment.scope_id) != req.scope_id:
            raise ScopeForbiddenError("segment belongs to another scope")

        # Check 4: source group existence (pending-review flag already set on rationale)
        if req.source_group_id is not None:
            group = ctx.session.get(SourceGroup, as_uuid(req.source_group_id))
            if group is None:
                raise ResourceNotFoundError(
                    "source group not found",
                    context={"source_group_id": req.source_group_id},
                )
            if str(group.scope_id) != req.scope_id:
                raise ScopeForbiddenError("source group belongs to another scope")

        # Assertion chain (§6.5): no predecessor -> new logical link; predecessor -> append to same group
        previous: EvidenceLink | None = None
        if req.previous_link_id is not None:
            previous = ctx.session.get(EvidenceLink, as_uuid(req.previous_link_id))
            if previous is None:
                raise ResourceNotFoundError(
                    "previous evidence link not found",
                    context={"previous_link_id": req.previous_link_id},
                )
            if str(previous.scope_id) != req.scope_id:
                raise ScopeForbiddenError("previous link belongs to another scope")
            link_group_id = previous.link_group_id
        else:
            link_group_id = as_uuid(ctx.env.idgen.new_id())

        evidence_link_id = ctx.env.idgen.new_id()
        event_type = (
            et.EVIDENCE_LINK_WITHDRAWN
            if assertion_status == AssertionStatus.WITHDRAWN
            else et.EVIDENCE_LINK_ADDED
        )
        seq = ctx.emit(
            event_type=event_type,
            aggregate_type="evidence_link",
            aggregate_id=evidence_link_id,
            payload_json={
                "resource_type": "evidence_link",
                "resource_id": evidence_link_id,
                "claim_version_id": req.claim_version_id,
                "segment_id": req.segment_id,
                "assertion_status": assertion_status.value,
            },
            occurred_at=req.observed_at,
        )
        ctx.session.add(
            EvidenceLink(
                evidence_link_id=as_uuid(evidence_link_id),
                link_group_id=link_group_id,
                previous_link_id=previous.evidence_link_id if previous else None,
                claim_version_id=as_uuid(req.claim_version_id),
                segment_id=as_uuid(req.segment_id),
                scope_id=as_uuid(req.scope_id),
                polarity=req.polarity.value,
                directness=req.directness.value,
                evidence_role=evidence_role.value,
                assertion_status=assertion_status.value,
                source_group_id=as_uuid(req.source_group_id) if req.source_group_id else None,
                rationale_json=rationale,
                observed_at=req.observed_at,
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        # Enqueue belief recomputation for new evidence (§8.3), deduped by target head + cause event (§12.1)
        ctx.enqueue_job(
            job_type=JobType.BELIEF_RECOMPUTE,
            payload={
                "claim_id": str(claim_version.claim_id),
                "scope_id": req.scope_id,
                "actor_id": req.actor_id,
                "trigger": "evidence_link_added",
                "event_watermark": seq,
            },
            dedupe_key=f"belief_recompute:{claim_version.claim_id}:{seq}",
            created_event_seq=seq,
        )
        return {
            "evidence_link_id": evidence_link_id,
            "link_group_id": str(link_group_id),
            "claim_id": str(claim_version.claim_id),
        }

    return execute_canonical(
        env,
        operation="evidence.add_link",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


# `chain_heads` is provided centrally by the domain assertion-chain utility (§6.5, §8.5)
# and re-exported here for callers importing `application.commands.evidence.chain_heads`.
__all__ = ["ASSERTION_ACTION_KEY", "add_evidence_link", "chain_heads"]
