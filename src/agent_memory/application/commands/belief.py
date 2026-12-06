"""Belief recomputation command (Design Spec §8.5, §11.6, §6.6; M1 deliverable).

Flow (§8.5):
1. Fix target Claim, Scope, and knowledge watermark (`knowledge_seq`);
2. Collect ClaimVersions, active EvidenceLinks, source groups, isolation, and
   pin state visible at that watermark;
3. Deduplicate independence by `source_group_id` (inside `domain.belief`),
   separating direct / indirect / self-assessment / unresolved evidence;
4. Preserve all four evidence sets independently without collapsing into simple
   vote counts (`domain.belief`);
5. Apply status rules and `StabilityPolicy` (versioned `RULE_TABLE_VERSION`);
6. If changed -> append `BeliefRevision` (lock head and verify
   `previous_revision_id`; raise `BASELINE_CONFLICT` if head moved, §11.6);
   otherwise keep state and enqueue a review job if required;
7. Ordinary automated flows must not weaken user-pinned content, while security
   issues may still quarantine it (§8.5-7).

`confidence` is always NULL (no calibration context before M3, §8.5); the three
status dimensions must never be collapsed.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from agent_memory.application.commands import (
    AppEnv,
    CommandContext,
    as_uuid,
    execute_canonical,
)
from agent_memory.application.commands.evidence import chain_heads
from agent_memory.application.dto import CommandOutcome, RecomputeBeliefRequest
from agent_memory.domain import event_types as et
from agent_memory.domain.belief import (
    BeliefEvaluation,
    EvidenceItem,
    EvidenceSets,
    diff_evaluations,
    evaluate_belief,
    evaluation_to_dict,
)
from agent_memory.domain.enums import (
    AssertionStatus,
    AvailabilityStatus,
    EpistemicStatus,
    EvidenceDirectness,
    EvidencePolarity,
    JobType,
    VerificationStatus,
)
from agent_memory.domain.errors import (
    BaselineConflictError,
    ResourceNotFoundError,
    ScopeForbiddenError,
)
from agent_memory.infrastructure.db.models_core import (
    ArtifactSegment,
    BeliefRevision,
    Claim,
    ClaimVersion,
    EvidenceLink,
    PinAssertion,
    SourceAssertion,
    SourceRevision,
    Tombstone,
)

#: Epistemic strength order (pinned weakening guard, §8.5-7): used solely for non-weakening checks
_EPISTEMIC_RANK = {
    EpistemicStatus.SUPPORTED.value: 3,
    EpistemicStatus.CONTESTED.value: 2,
    EpistemicStatus.UNVERIFIABLE.value: 1,
    EpistemicStatus.UNKNOWN.value: 1,
    EpistemicStatus.REFUTED.value: 0,
}


def recompute_belief(
    env: AppEnv,
    req: RecomputeBeliefRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Deterministically recompute belief and append `BeliefRevision` if changed (Design Spec §8.5, §11.6)."""
    payload: dict[str, Any] = {
        "claim_id": req.claim_id,
        "knowledge_seq": req.knowledge_seq,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        claim = ctx.session.get(Claim, as_uuid(req.claim_id))
        if claim is None:
            raise ResourceNotFoundError("claim not found", context={"claim_id": req.claim_id})
        if str(claim.scope_id) != req.scope_id:
            raise ScopeForbiddenError("claim belongs to another scope")

        knowledge_seq = (
            req.knowledge_seq
            if req.knowledge_seq is not None
            else ctx.env.ledger.last_committed_event_seq
        )

        # --- Collection phase (§8.5 Steps 1-2): watermark-visible evidence (unlocked read) ---
        items = _collect_evidence_items(ctx, req.claim_id, req.scope_id, knowledge_seq)
        head_version = _head_version(ctx, req.claim_id)
        identity_unresolved = bool(
            (head_version.content_json or {}).get("identity_unresolved", False)
        )
        expected_head = _read_head_revision(ctx, req.scope_id, req.claim_id)

        # Fault-injection hook: after collect, before locking (baseline-conflict tests in tests/recovery)
        ctx.fire("belief_after_collect")

        # --- Commit phase (§7.1-4 lock order, §11.6): lock Scope -> lock belief head and verify ---
        ctx.uow.lock_scope(req.scope_id)  # First link in lock order (§7.1-4)
        locked_head = _lock_head_revision(ctx, req.scope_id, req.claim_id)
        if (locked_head.belief_revision_id if locked_head else None) != (
            expected_head.belief_revision_id if expected_head else None
        ):
            raise BaselineConflictError(
                "belief revision head changed during recompute; re-run on new head (Design Spec §11.6)",
                context={"claim_id": req.claim_id},
            )

        user_pinned = _is_pinned(ctx, req.scope_id, "claim", req.claim_id)
        evaluation = evaluate_belief(
            items,
            verification_status_hint=_verification_hint(locked_head),
            identity_unresolved=identity_unresolved,
            user_pinned=user_pinned,
        )
        diff = diff_evaluations(_as_evaluation(locked_head), evaluation)

        if not diff.changed:
            # Unchanged: keep current status; enqueue review job when review is required (§8.5 Step 6)
            if evaluation.requires_review:
                ctx.enqueue_job(
                    job_type=JobType.BELIEF_RECOMPUTE,
                    payload={
                        "claim_id": req.claim_id,
                        "scope_id": req.scope_id,
                        "actor_id": req.actor_id,
                        "trigger": "review_required",
                        "event_watermark": knowledge_seq,
                    },
                    dedupe_key=(
                        f"belief_review:{req.claim_id}:"
                        f"{locked_head.belief_revision_id if locked_head else 'base'}"
                    ),
                )
            return {
                "claim_id": req.claim_id,
                "belief_revision_id": str(locked_head.belief_revision_id),
                "changed": "false",
            }

        # Pinned weakening guard (§8.5-7): ordinary automated flows must not weaken pinned content
        if user_pinned and _is_weakening(locked_head, evaluation):
            return {
                "claim_id": req.claim_id,
                "belief_revision_id": (
                    str(locked_head.belief_revision_id) if locked_head else ""
                ),
                "changed": "false",
                "pinned_guard": "true",
            }

        # --- Append BeliefRevision (§6.6, §11.6): confidence is always NULL before M3 ---
        belief_revision_id = ctx.env.idgen.new_id()
        seq = ctx.emit(
            event_type=et.BELIEF_REVISION_APPENDED,
            aggregate_type="claim",
            aggregate_id=req.claim_id,
            payload_json={
                "resource_type": "belief_revision",
                "resource_id": belief_revision_id,
                "claim_id": req.claim_id,
                "claim_version_id": str(head_version.claim_version_id),
                "epistemic_status": evaluation.epistemic_status.value,
            },
        )
        rationale_json = {
            **evaluation_to_dict(evaluation),
            "knowledge_seq": knowledge_seq,
            "field_changes": list(diff.field_changes),
            "previous_reason_code": (
                locked_head.reason_code if locked_head is not None else None
            ),
        }
        revision = BeliefRevision(
            belief_revision_id=as_uuid(belief_revision_id),
            claim_id=as_uuid(req.claim_id),
            claim_version_id=head_version.claim_version_id,
            scope_id=as_uuid(req.scope_id),
            previous_revision_id=(
                locked_head.belief_revision_id if locked_head is not None else None
            ),
            epistemic_status=evaluation.epistemic_status.value,
            verification_status=evaluation.verification_status.value,
            availability_status=evaluation.availability_status.value,
            confidence=None,  # Always NULL without calibration context before M3 (§8.5)
            calibration_context_id=None,
            reason_code=evaluation.reason_code,
            rationale_json=rationale_json,
            attribution_record_id=None,
            event_seq=seq,
            recorded_at=ctx.events.recorded_at,
        )
        try:
            ctx.session.add(revision)
            ctx.session.flush()
        except IntegrityError as exc:
            # Unique-predecessor backstop (§6.15-4): concurrent revision -> BASELINE_CONFLICT (§11.6)
            raise BaselineConflictError(
                "belief revision chain conflict (Design Spec §11.6)",
                context={"claim_id": req.claim_id},
            ) from exc
        return {
            "claim_id": req.claim_id,
            "belief_revision_id": belief_revision_id,
            "claim_version_id": str(head_version.claim_version_id),
            "changed": "true",
        }

    return execute_canonical(
        env,
        operation="belief.recompute",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


# --------------------------------------------------------------------------- #
# Collection (§8.5 Steps 2-4)
# --------------------------------------------------------------------------- #
def collect_evidence_items(
    ctx_or_session: Any,
    claim_id: str,
    scope_id: str,
    knowledge_seq: int,
) -> tuple[EvidenceItem, ...]:
    """Collect active evidence (chain-head assertions) visible at watermark as `domain.belief` inputs.

    Shared by the command and the `BELIEF_RECOMPUTE` worker handler (§8.5).
    """
    session = getattr(ctx_or_session, "session", ctx_or_session)
    versions = session.execute(
        select(ClaimVersion).where(ClaimVersion.claim_id == as_uuid(claim_id))
    ).scalars().all()
    version_ids = [v.claim_version_id for v in versions]
    if not version_ids:
        return ()
    links = session.execute(
        select(EvidenceLink)
        .where(
            EvidenceLink.claim_version_id.in_(version_ids),
            EvidenceLink.event_seq <= knowledge_seq,
        )
        .order_by(EvidenceLink.event_seq)
    ).scalars().all()

    items: list[EvidenceItem] = []
    for link in chain_heads(list(links)):
        segment = session.get(ArtifactSegment, link.segment_id)
        deleted = segment is None or _segment_deleted(session, link.segment_id)
        isolated = (
            link.assertion_status == AssertionStatus.QUARANTINED.value
            or (segment is not None and _source_isolated(session, segment.artifact_id))
        )
        # Source trust zone (§15.2): used by refuted precondition (§8.5 "direct, trusted refutation");
        # defaults to trusted when no source metadata exists for backward compatibility.
        trusted = segment is None or _source_trusted(session, segment.artifact_id)
        items.append(
            EvidenceItem(
                evidence_link_id=str(link.evidence_link_id),
                claim_version_id=str(link.claim_version_id),
                source_group_id=str(link.source_group_id) if link.source_group_id else None,
                polarity=EvidencePolarity.safe_parse(link.polarity),
                directness=EvidenceDirectness.safe_parse(link.directness),
                assertion_status=AssertionStatus.safe_parse(link.assertion_status),
                source_isolated=isolated,
                segment_deleted=deleted,
                source_trusted=trusted,
            )
        )
    return tuple(items)


def _collect_evidence_items(
    ctx: CommandContext, claim_id: str, scope_id: str, knowledge_seq: int
) -> tuple[EvidenceItem, ...]:
    return collect_evidence_items(ctx, claim_id, scope_id, knowledge_seq)


def _segment_deleted(session: Any, segment_id: UUID) -> bool:
    """Return whether a segment was authorized-deleted (tombstone counts as deleted, §6.10, §8.4)."""
    tokens = [str(segment_id)]
    found = session.execute(
        select(Tombstone).where(
            Tombstone.target_type == "segment",
            Tombstone.target_token.in_(tokens),
        )
    ).scalars().first()
    return found is not None


def _source_isolated(session: Any, artifact_id: UUID) -> bool:
    """Return whether the evidence source is quarantined (chain head trust_zone=quarantined, §6.3, §15.3)."""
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


#: Trust zones eligible for "trusted refutation" (§15.2 capability matrix): external_untrusted
#: may serve as counterevidence leads, model_derived lacks independent factual authority, and
#: quarantined is handled by isolation propagation.
_TRUSTED_REFUTE_ZONES = frozenset(
    {"user_confirmed", "reproducible", "private_material"}
)


def _source_trusted(session: Any, artifact_id: UUID) -> bool:
    """Return whether the evidence source is in a trusted zone (assertion chain head, §6.3, §15.2).

    All linked sources must be trusted when multiple exist; returns True if no
    source records are present (backward-compatible default).
    """
    source_ids = session.execute(
        select(SourceRevision.source_id).where(SourceRevision.artifact_id == artifact_id)
    ).scalars().all()
    if not source_ids:
        return True
    for source_id in source_ids:
        head = session.execute(
            select(SourceAssertion)
            .where(SourceAssertion.source_id == source_id)
            .order_by(SourceAssertion.event_seq.desc())
            .limit(1)
        ).scalar_one_or_none()
        if head is not None and head.trust_zone not in _TRUSTED_REFUTE_ZONES:
            return False
    return True


# --------------------------------------------------------------------------- #
# Head lookup and locking (§11.6)
# --------------------------------------------------------------------------- #
def _head_version(ctx: CommandContext, claim_id: str) -> ClaimVersion:
    row = ctx.session.execute(
        select(ClaimVersion)
        .where(ClaimVersion.claim_id == as_uuid(claim_id))
        .order_by(ClaimVersion.version_no.desc())
        .limit(1)
    ).scalar_one_or_none()
    if row is None:
        raise ResourceNotFoundError("claim has no versions", context={"claim_id": claim_id})
    return row


def _read_head_revision(
    ctx: CommandContext, scope_id: str, claim_id: str
) -> BeliefRevision | None:
    """Read the belief head during collection (unlocked; compared against locked head for §11.6 conflicts)."""
    return ctx.session.execute(
        select(BeliefRevision)
        .where(
            BeliefRevision.scope_id == as_uuid(scope_id),
            BeliefRevision.claim_id == as_uuid(claim_id),
        )
        .order_by(BeliefRevision.event_seq.desc())
        .limit(1)
    ).scalar_one_or_none()


def _lock_head_revision(
    ctx: CommandContext, scope_id: str, claim_id: str
) -> BeliefRevision | None:
    """Lock the current `BeliefRevision` head (`SELECT ... FOR UPDATE`, §7.1-4, §11.6)."""
    return ctx.session.execute(
        select(BeliefRevision)
        .where(
            BeliefRevision.scope_id == as_uuid(scope_id),
            BeliefRevision.claim_id == as_uuid(claim_id),
        )
        .order_by(BeliefRevision.event_seq.desc())
        .limit(1)
        .with_for_update()
    ).scalar_one_or_none()


def _verification_hint(head: BeliefRevision | None) -> VerificationStatus:
    if head is None:
        return VerificationStatus.UNVERIFIED
    return VerificationStatus.safe_parse(head.verification_status)


def _as_evaluation(head: BeliefRevision | None) -> BeliefEvaluation | None:
    """Convert an existing belief head into a comparable evaluation view (§8.5 Step 6 diff)."""
    if head is None:
        return None
    return BeliefEvaluation(
        epistemic_status=EpistemicStatus.safe_parse(head.epistemic_status),
        verification_status=VerificationStatus.safe_parse(head.verification_status),
        availability_status=_availability(head),
        reason_code=head.reason_code,
        rule_table_version=(head.rationale_json or {}).get("rule_table_version", ""),
        evidence_sets=EvidenceSets(
            support_groups=frozenset(),
            refute_groups=frozenset(),
            contextual_groups=frozenset(),
            unresolved_groups=frozenset(),
        ),
    )


def _availability(head: BeliefRevision) -> AvailabilityStatus:
    return AvailabilityStatus.safe_parse(head.availability_status)


def _is_weakening(head: BeliefRevision | None, after: BeliefEvaluation) -> bool:
    """Return whether the update would weaken pinned content (§8.5-7: forbidden for automated flows)."""
    if head is None:
        return False
    before_rank = _EPISTEMIC_RANK.get(head.epistemic_status, 1)
    after_rank = _EPISTEMIC_RANK.get(after.epistemic_status.value, 1)
    return after_rank < before_rank


def _is_pinned(ctx: CommandContext, scope_id: str, target_type: str, target_id: str) -> bool:
    """Return whether the target is currently pinned by a user (§6.9 `pin_assertions` chain head)."""
    head = ctx.session.execute(
        select(PinAssertion)
        .where(
            PinAssertion.scope_id == as_uuid(scope_id),
            PinAssertion.target_type == target_type,
            PinAssertion.target_id == as_uuid(target_id),
        )
        .order_by(PinAssertion.event_seq.desc())
        .limit(1)
    ).scalar_one_or_none()
    return head is not None and head.pin_status == "pinned"


__all__ = ["collect_evidence_items", "recompute_belief"]
