"""Reversal protocol (Design Spec §13.13 eight steps; INV-023 foundation).

Reversal is a new compensating evolution, never a database restore:

1. Identify the original `EvolutionEvent`, reason, and current `baseline_seq`;
2. Read all relevant canonical events after the original commit and classify them into
   subsequent legitimate evidence, user corrections, outcomes, dependency changes, and
   projection-only changes;
3. Construct a Reversal Proposal specifying which effects are compensated, which
   subsequent changes are preserved, and which downstream objects require re-evaluation;
4. Execute counterevidence, impact, and required shadow evaluation according to risk
   (emergencies may quarantine/demote first to stop bleeding);
5. Atomically commit compensating events and new versions while preserving original
   events (`commit.reversal`);
6. Catch up all read projections to the same logical watermark (projection jobs);
7. Verify that the original erroneous state no longer drives default reads and that
   subsequent legitimate evidence still exists (INV-012 foundation);
8. Check whether related auto-approval policies should be downgraded to prevent immediate
   recurrence of the same candidate.

Never delete subsequent `EvidenceLink` rows by restoring an old `ClaimVersion` snapshot,
and never roll back subsequent user corrections alongside the reversal (§13.13).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, NoReturn

from sqlalchemy import select

from agent_memory.application.commands import (
    AppEnv,
    CommandContext,
    as_uuid,
    execute_canonical,
)
from agent_memory.application.dto import CommandOutcome, RequestReversalRequest
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import (
    CommitKind,
    Operator,
    ProposalStatus,
    RiskLevel,
    RunType,
)
from agent_memory.domain.errors import (
    InvalidStateTransitionError,
    InvariantViolationError,
    ValidationError,
)
from agent_memory.evolution.operations import current_head, normalize_operation, operation_hash
from agent_memory.evolution.proposals import (
    compute_candidate_hash,
    load_operations,
    load_proposal,
    record_run,
    transition_proposal,
)
from agent_memory.infrastructure.db.models_core import ClaimVersion, DomainEvent, EvidenceLink
from agent_memory.infrastructure.db.models_evolution import (
    EvolutionEvent,
    Operation,
    Proposal,
    Reversal,
)

#: Reversal plan status values (`evolution.reversals.status` is open TEXT; fixed vocabulary here)
REVERSAL_STATUS_PLANNED = "planned"
REVERSAL_STATUS_COMMITTED = "committed"
REVERSAL_STATUS_VERIFIED = "verified"

#: Follow-up event classes (Design Spec §13.13 step 2)
EVENT_CLASSES: tuple[str, ...] = (
    "subsequent_legitimate_evidence",
    "user_correction",
    "outcome",
    "dependency_change",
    "projection_only",
)


def request_reversal(
    env: AppEnv,
    req: RequestReversalRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Initiate a reversal (§13.13 steps 1–4): classify follow-up events and build Reversal Proposal."""
    payload: dict[str, Any] = {
        "original_proposal_id": req.original_proposal_id,
        "reason": req.reason,
        "emergency": req.emergency,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        original = load_proposal(ctx.session, req.original_proposal_id)
        if str(original.scope_id) != req.scope_id:
            raise ValidationError("proposal belongs to another scope")
        current = ProposalStatus.safe_parse(original.status)
        if current not in (ProposalStatus.ACTIVE, ProposalStatus.SUPERSEDED):
            raise InvalidStateTransitionError(
                f"proposal status {current.value} cannot request reversal (Design Spec §13.6)",
                context={"status": current.value},
            )

        # ---- 1. Identify original EvolutionEvent and current baseline_seq ----
        original_event = ctx.session.execute(
            select(EvolutionEvent)
            .where(EvolutionEvent.proposal_id == as_uuid(req.original_proposal_id))
            .order_by(EvolutionEvent.event_seq.desc())
            .limit(1)
        ).scalar_one_or_none()
        if original_event is None:
            raise InvariantViolationError(
                "original proposal has no committed evolution event",
                context={"proposal_id": req.original_proposal_id},
            )
        original_ops = load_operations(ctx.session, req.original_proposal_id)

        # ---- 2. Read and classify canonical events after original commit (§13.13 step 2) ----
        classification = classify_followup_events(
            ctx.session,
            original_event_seq=original_event.event_seq,
            original_operations=original_ops,
        )

        # ---- 3. Build Reversal Proposal with explicit compensation and preservation ----
        compensation_ops = build_compensation_operations(
            ctx.session, original_ops, classification, emergency=req.emergency
        )
        reversal_proposal_id = ctx.env.idgen.new_id()
        preserved = classification
        compensation_plan = {
            "original_proposal_id": req.original_proposal_id,
            "original_event_seq": original_event.event_seq,
            "compensated_operations": [
                {"operation_id": str(row.operation_id), "operator": row.operator}
                for row in original_ops
            ],
            "preserved_events": preserved,
            "reversal_semantics": "compensation_not_restore",
            "emergency": req.emergency,
            # Step 8: check whether related auto-approval policies should be downgraded
            "auto_approval_review_required": True,
        }
        normalized_ops = [
            normalize_operation(op, ordinal) for ordinal, op in enumerate(compensation_ops)
        ]
        reversal_target_summary = {
            "kind": "reversal",
            "original_proposal_id": req.original_proposal_id,
            "reason": req.reason,
            # Freeze evaluation_config inside target_summary so verify_candidate_hash matches (§13.2)
            "evaluation_config": {
                "dataset_types": ["holdout"],
                "required_metrics": [
                    {"metric_name": "task_success", "minimum_delta": 0.0}
                ],
                "minimum_sample_size": 1,
            },
        }
        candidate_hash = compute_candidate_hash(
            target_summary=reversal_target_summary,
            normalized_ops=normalized_ops,
            rejection_criteria=["subsequent legitimate evidence must not be lost (INV-023)"],
            evaluation_config=reversal_target_summary["evaluation_config"],
        )
        risk_level = max(
            (RiskLevel.safe_parse(original.risk_level), RiskLevel.R2),
            key=lambda lv: lv.rank,
        )
        if req.emergency:
            risk_level = max(risk_level, RiskLevel.R3, key=lambda lv: lv.rank)

        now = ctx.events.recorded_at
        baseline_seq = ctx.env.ledger.last_committed_event_seq
        reversal_proposal = Proposal(
            proposal_id=as_uuid(reversal_proposal_id),
            scope_id=as_uuid(req.scope_id),
            trigger_json={
                "trigger_kind": "reversal_request",
                "original_proposal_id": req.original_proposal_id,
                "reason": req.reason,
                "emergency": req.emergency,
                "source_events": [original_event.event_seq],
            },
            baseline_seq=baseline_seq,
            baseline_manifest_id=None,
            target_summary_json=reversal_target_summary,
            risk_level=risk_level.value,
            status=ProposalStatus.DRAFT.value,
            rejection_criteria_json=["subsequent legitimate evidence must not be lost (INV-023)"],
            candidate_hash=candidate_hash,
            dedupe_key=f"reversal:{req.original_proposal_id}",
            created_by_actor_id=as_uuid(req.actor_id),
            created_event_seq=1,
            recorded_at=now,
            current_run_id=None,
        )
        ctx.session.add(reversal_proposal)
        for normalized in normalized_ops:
            operation_id = ctx.env.idgen.new_id()
            op_seq = ctx.emit(
                event_type=et.EVOLUTION_PROPOSED,
                aggregate_type="evolution_operation",
                aggregate_id=operation_id,
                payload_json={
                    "resource_type": "evolution_operation",
                    "resource_id": operation_id,
                    "proposal_id": reversal_proposal_id,
                    "operator": normalized["operator"],
                    "ordinal": normalized["ordinal"],
                    "reversal_of": req.original_proposal_id,
                },
            )
            ctx.session.add(
                Operation(
                    operation_id=as_uuid(operation_id),
                    proposal_id=as_uuid(reversal_proposal_id),
                    ordinal=normalized["ordinal"],
                    operator=normalized["operator"],
                    target_type=normalized["target_type"],
                    target_id=as_uuid(normalized["target_id"]),
                    expected_head_json=normalized["expected_head_json"],
                    operation_payload_json=normalized["operation_payload_json"],
                    operation_hash=operation_hash(normalized),
                    compensation_hint_json=normalized["compensation_hint_json"],
                    event_seq=op_seq,
                    recorded_at=now,
                )
            )
        proposal_seq = ctx.emit(
            event_type=et.EVOLUTION_PROPOSED,
            aggregate_type="evolution_proposal",
            aggregate_id=reversal_proposal_id,
            payload_json={
                "resource_type": "evolution_proposal",
                "resource_id": reversal_proposal_id,
                "kind": "reversal",
                "original_proposal_id": req.original_proposal_id,
                "candidate_hash": candidate_hash,
            },
        )
        reversal_proposal.created_event_seq = proposal_seq
        reversal_proposal.status = ProposalStatus.PROPOSED.value
        ctx.emit(
            event_type=et.EVOLUTION_STATUS_CHANGED,
            aggregate_type="evolution_proposal",
            aggregate_id=reversal_proposal_id,
            payload_json={
                "resource_type": "evolution_proposal",
                "resource_id": reversal_proposal_id,
                "from_status": ProposalStatus.DRAFT.value,
                "to_status": ProposalStatus.PROPOSED.value,
                "reason": "reversal proposal frozen",
            },
        )

        # ---- Reversal record (§6.11 `evolution.reversals`) ----
        reversal_id = ctx.env.idgen.new_id()
        ctx.session.add(
            Reversal(
                reversal_id=as_uuid(reversal_id),
                original_proposal_id=as_uuid(req.original_proposal_id),
                original_event_seq=original_event.event_seq,
                reversal_proposal_id=as_uuid(reversal_proposal_id),
                reason=req.reason,
                current_baseline_seq=baseline_seq,
                preserved_events_json=preserved,
                compensation_plan_json=compensation_plan,
                status=REVERSAL_STATUS_PLANNED,
                requested_by_actor_id=as_uuid(req.actor_id),
                event_seq=proposal_seq,
                recorded_at=now,
            )
        )

        # ---- Original proposal -> reversal_pending (§13.6) + REVERSAL_REQUESTED event ----
        ctx.emit(
            event_type=et.REVERSAL_REQUESTED,
            aggregate_type="evolution_proposal",
            aggregate_id=req.original_proposal_id,
            payload_json={
                "resource_type": "evolution_reversal",
                "resource_id": reversal_id,
                "original_proposal_id": req.original_proposal_id,
                "reversal_proposal_id": reversal_proposal_id,
                "reason": req.reason,
                "emergency": req.emergency,
            },
        )
        transition_proposal(
            ctx,
            original,
            ProposalStatus.REVERSAL_PENDING,
            reason=f"reversal requested: {req.reason}",
        )
        run_id = record_run(
            ctx,
            reversal_proposal_id,
            run_type=RunType.REVERSAL,
            status="planned",
            input_hash=candidate_hash,
            budget={
                "classification_counts": {
                    cls: len(items) for cls, items in preserved.items()
                },
                "emergency": req.emergency,
            },
        )
        return {
            "proposal_id": reversal_proposal_id,
            "reversal_id": reversal_id,
            "original_proposal_id": req.original_proposal_id,
            "run_id": run_id,
            "candidate_hash": candidate_hash,
            "risk_level": risk_level.value,
        }

    return execute_canonical(
        env,
        operation="evolution.request_reversal",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
        commit_kind=CommitKind.EVOLUTION,
    )


# --------------------------------------------------------------------------- #
# Step 2: follow-up event classification
# --------------------------------------------------------------------------- #
def classify_followup_events(
    session: Any,
    *,
    original_event_seq: int,
    original_operations: list[Any],
) -> dict[str, list[dict[str, Any]]]:
    """Classify canonical events after the original commit into five categories (§13.13 step 2).

    - `subsequent_legitimate_evidence`: `EvidenceLink` rows added after the original commit;
    - `user_correction`: user-authored `ClaimVersion` appends on targeted objects;
    - `outcome`: `OutcomeRecorded` / `OutcomeCorrected`;
    - `dependency_change`: other revisions touching the dependency closure;
    - `projection_only`: events outside the canonical closure (read-side changes).
    """
    closure: set[Any] = set()
    for row in original_operations:
        closure.add(row.target_id)
        try:
            closure.add(as_uuid(str(row.target_id)))
        except Exception:
            continue

    out: dict[str, list[dict[str, Any]]] = {cls: [] for cls in EVENT_CLASSES}
    events = session.execute(
        select(DomainEvent)
        .where(DomainEvent.event_seq > original_event_seq)
        .order_by(DomainEvent.event_seq)
    ).scalars()
    for ev in events:
        entry = {
            "event_seq": ev.event_seq,
            "event_type": ev.event_type,
            "aggregate_type": ev.aggregate_type,
            "aggregate_id": str(ev.aggregate_id),
            "actor_id": str(ev.actor_id),
        }
        if ev.event_type in (et.OUTCOME_RECORDED, et.OUTCOME_CORRECTED):
            out["outcome"].append(entry)
            continue
        if ev.event_type == et.EVIDENCE_LINK_ADDED:
            out["subsequent_legitimate_evidence"].append(entry)
            continue
        if ev.event_type == et.CLAIM_VERSION_APPENDED and ev.aggregate_id in closure:
            actor_type = _actor_type(session, ev.actor_id)
            if actor_type == "user":
                out["user_correction"].append(entry)
            else:
                out["dependency_change"].append(entry)
            continue
        if ev.aggregate_id in closure:
            out["dependency_change"].append(entry)
        else:
            out["projection_only"].append(entry)
    return out


def _actor_type(session: Any, actor_id: Any) -> str | None:
    from agent_memory.infrastructure.db.models_core import Actor

    actor = session.get(Actor, actor_id)
    return actor.actor_type if actor is not None else None


# --------------------------------------------------------------------------- #
# Step 3: compensating operation construction
# --------------------------------------------------------------------------- #
def build_compensation_operations(
    session: Any,
    original_operations: list[Any],
    classification: dict[str, list[dict[str, Any]]],
    *,
    emergency: bool,
) -> list[dict[str, Any]]:
    """Build compensating Operations with explicit compensation and preservation (§13.13 step 3).

    Per §13.13, subsequent user corrections must never be rolled back. When a target has a
    user correction:
    - If the current head still descends from the latest user correction, preserve it via
      `annotate` without overwriting body text;
    - If the version chain cannot be verified safely, set `reversal_blocked_needs_human`
      and raise to block automatic commit.
    When `previous_content_text` is missing, refuse to synthesize a no-op REVISE compensation.
    """
    ops: list[dict[str, Any]] = []
    preserved_evidence = [
        entry["event_seq"] for entry in classification.get("subsequent_legitimate_evidence", [])
    ]
    corrections = _user_correction_versions(session, classification)
    if emergency:
        # Emergency stop-loss: quarantine/demote first (§13.13 step 4)
        for row in original_operations:
            ops.append(
                {
                    "operator": Operator.QUARANTINE.value,
                    "target_type": row.target_type,
                    "target_id": str(row.target_id),
                    "expected_head_json": {},
                    "operation_payload_json": {
                        "reason": "reversal_emergency_stop_loss",
                        "emergency": True,
                    },
                    "compensation_hint_json": {"restorable": True},
                }
            )
            break  # Stop-loss on primary target; remaining compensations follow in order
    for row in original_operations:
        operator = Operator.safe_parse(row.operator)
        hint = dict(row.compensation_hint_json or {})
        payload = dict(row.operation_payload_json or {})
        target_id = str(row.target_id)
        if hint.get("compensation_operations"):
            ops.extend(dict(op) for op in hint["compensation_operations"])
            continue
        if operator in (Operator.REVISE, Operator.RETRACT):
            correction = corrections.get(target_id)
            if correction is not None:
                # §13.13: user correction takes precedence; never overwrite head with old text
                ops.append(
                    _preserve_user_correction_operation(
                        session, row, correction, preserved_evidence=preserved_evidence
                    )
                )
                continue
            previous_text = hint.get("previous_content_text") or payload.get(
                "previous_content_text"
            )
            if previous_text is None:
                # §13.13 step 3: cannot design REVISE compensation without prior text; route to human
                _raise_reversal_blocked(
                    "missing previous_content_text; cannot construct REVISE compensation "
                    "(Design Spec §13.13)",
                    operation_id=str(row.operation_id),
                    target_id=target_id,
                )
            ops.append(
                {
                    "operator": Operator.REVISE.value,
                    "target_type": row.target_type,
                    "target_id": target_id,
                    "expected_head_json": _current_expected_head(session, row),
                    "operation_payload_json": {
                        "content_text": previous_text,
                        "change_reason": "reversal_compensation",
                        # Preserve subsequent legitimate evidence: never drop later EvidenceLinks (INV-023)
                        "preserve_evidence_event_seqs": preserved_evidence,
                        "new_evidence": [],
                        # Reversal decision itself supplies new basis for revise (§13.3)
                        "based_on_evidence": [f"reversal:{row.operation_id}"],
                    },
                    "compensation_hint_json": {"reversal_of": str(row.operation_id)},
                }
            )
        elif operator is Operator.PROMOTE:
            ops.append(
                {
                    "operator": Operator.DEMOTE.value,
                    "target_type": row.target_type,
                    "target_id": str(row.target_id),
                    "expected_head_json": _current_expected_head(session, row),
                    "operation_payload_json": {
                        "promotion_level": "demoted",
                        "reason": "reversal_compensation",
                    },
                    "compensation_hint_json": {"reversal_of": str(row.operation_id)},
                }
            )
        elif operator in REPRESENTATIONAL_OP_HINTS:
            ops.append(
                {
                    "operator": Operator.ANNOTATE.value,
                    "target_type": row.target_type,
                    "target_id": str(row.target_id),
                    "expected_head_json": {},
                    "operation_payload_json": {
                        "note": "reversal_compensation",
                        "reversal_of": str(row.operation_id),
                    },
                    "compensation_hint_json": {"reversal_of": str(row.operation_id)},
                }
            )
        else:
            # No explicit reversal semantics -> elevate risk and quarantine conservatively (§13.3)
            ops.append(
                {
                    "operator": Operator.QUARANTINE.value,
                    "target_type": row.target_type,
                    "target_id": str(row.target_id),
                    "expected_head_json": {},
                    "operation_payload_json": {
                        "reason": f"reversal_compensation:{operator.value}",
                    },
                    "compensation_hint_json": {"reversal_of": str(row.operation_id)},
                }
            )
    return ops


REPRESENTATIONAL_OP_HINTS: frozenset[Operator] = frozenset(
    {Operator.ANNOTATE, Operator.REINDEX, Operator.RECOMPOSE}
)


def _user_correction_versions(
    session: Any, classification: dict[str, list[dict[str, Any]]]
) -> dict[str, ClaimVersion]:
    """Return latest user-correction version per claim (`claim_id -> ClaimVersion`; §13.13 step 2)."""
    seqs = [int(entry["event_seq"]) for entry in classification.get("user_correction", [])]
    if not seqs:
        return {}
    rows = session.execute(
        select(ClaimVersion).where(ClaimVersion.event_seq.in_(seqs))
    ).scalars()
    latest: dict[str, ClaimVersion] = {}
    for row in rows:
        key = str(row.claim_id)
        current = latest.get(key)
        if current is None or row.version_no > current.version_no:
            latest[key] = row
    return latest


def _preserve_user_correction_operation(
    session: Any,
    row: Any,
    correction: ClaimVersion,
    *,
    preserved_evidence: list[int],
) -> dict[str, Any]:
    """Construct a non-overwriting compensation preserving the latest user correction (§13.13)."""
    head = _claim_head_version(session, str(row.target_id))
    if head is None or not _descends_from(session, head, correction):
        _raise_reversal_blocked(
            "current head does not descend from latest user correction; "
            "cannot compensate safely (Design Spec §13.13)",
            operation_id=str(row.operation_id),
            target_id=str(row.target_id),
            correction_version_id=str(correction.claim_version_id),
        )
    # `annotate` writes metadata/context without altering claim body (§13.3): user correction stays head
    return {
        "operator": Operator.ANNOTATE.value,
        "target_type": row.target_type,
        "target_id": str(row.target_id),
        "expected_head_json": {},
        "operation_payload_json": {
            "note": "reversal_preserves_user_correction",
            "context": {
                "user_correction_version_id": str(correction.claim_version_id),
                "preserve_evidence_event_seqs": preserved_evidence,
            },
        },
        "compensation_hint_json": {
            "reversal_of": str(row.operation_id),
            "user_correction_version_id": str(correction.claim_version_id),
        },
    }


def _claim_head_version(session: Any, claim_id: str) -> ClaimVersion | None:
    return session.execute(
        select(ClaimVersion)
        .where(ClaimVersion.claim_id == as_uuid(claim_id))
        .order_by(ClaimVersion.version_no.desc())
        .limit(1)
    ).scalar_one_or_none()


def _descends_from(session: Any, head: ClaimVersion, ancestor: ClaimVersion) -> bool:
    """Return whether `head`'s version chain includes `ancestor` (§13.13 user-correction preservation)."""
    seen: set[Any] = set()
    current: ClaimVersion | None = head
    while current is not None and current.claim_version_id not in seen:
        if current.claim_version_id == ancestor.claim_version_id:
            return True
        seen.add(current.claim_version_id)
        if current.based_on_version_id is None:
            return False
        current = session.get(ClaimVersion, current.based_on_version_id)
    return False


def _raise_reversal_blocked(reason: str, **context: Any) -> NoReturn:
    """Flag reversal as requiring human intervention and reject automatic commit (§13.13 step 3)."""
    raise InvariantViolationError(
        f"reversal rejected, human intervention required: {reason}",
        context={"reversal_blocked_needs_human": True, **context},
    )


def _current_expected_head(session: Any, row: Any) -> dict[str, Any]:
    return current_head(session, row.target_type, str(row.target_id))


# --------------------------------------------------------------------------- #
# Step 7: reversal effect verification (INV-012 / INV-023 foundation)
# --------------------------------------------------------------------------- #
def verify_reversal_effect(
    session: Any,
    *,
    original_proposal_id: str,
    reversal_proposal_id: str,
    raise_on_failure: bool = False,
) -> dict[str, Any]:
    """Semantic verification for Design Spec §13.13 step 7 (INV-012/023).

    - Original erroneous state no longer drives default reads (original REVISE's erroneous
      version is no longer the current head);
    - Subsequent user corrections remain on the active version chain (§13.13);
    - Subsequent legitimate `EvidenceLink` rows remain intact (not deleted by snapshot restore);
    - Original events are preserved and compensating events have committed.
    When `raise_on_failure=True`, raises on any failed check to abort reversal commit.
    """
    checks: dict[str, Any] = {}
    # 1) Original events preserved (reversal never erases history)
    original_events = session.execute(
        select(EvolutionEvent).where(
            EvolutionEvent.proposal_id == as_uuid(original_proposal_id)
        )
    ).scalars().all()
    checks["original_events_preserved"] = len(original_events) > 0

    # 2) Original erroneous state no longer drives default reads
    wrong_heads = _original_revise_wrong_heads(original_events)
    error_detail: dict[str, Any] = {}
    error_state_not_head = True
    for target_key, wrong_hash in wrong_heads.items():
        target_type, target_id = target_key.split(":", 1)
        current = current_head(session, target_type, target_id)
        current_hash = current.get("content_hash")
        ok = current_hash is not None and current_hash != wrong_hash
        error_detail[target_key] = {
            "wrong_hash": wrong_hash,
            "current_hash": current_hash,
            "ok": ok,
        }
        error_state_not_head = error_state_not_head and ok
    checks["error_state_not_head"] = error_state_not_head
    checks["error_state_detail"] = error_detail

    # 3) Reversal record and preserved follow-up event set (§13.13 steps 2–3)
    reversal_row = session.execute(
        select(Reversal).where(
            Reversal.reversal_proposal_id == as_uuid(reversal_proposal_id)
        )
    ).scalars().first()
    preserved_events: dict[str, list[dict[str, Any]]] = (
        dict(reversal_row.preserved_events_json or {}) if reversal_row is not None else {}
    )
    preserved_seqs = {
        int(entry["event_seq"])
        for items in preserved_events.values()
        for entry in items
    }
    checks["preserved_event_seqs"] = sorted(preserved_seqs)

    # 3a) Subsequent legitimate EvidenceLinks still exist (never lost to mechanical restore; INV-023)
    evidence_seqs = {
        int(entry["event_seq"])
        for entry in preserved_events.get("subsequent_legitimate_evidence", [])
    }
    present_links = {
        int(seq)
        for seq in session.execute(
            select(EvidenceLink.event_seq).where(
                EvidenceLink.event_seq.in_(evidence_seqs or {-1})
            )
        ).scalars()
    }
    checks["followup_evidence_preserved"] = evidence_seqs <= present_links
    checks["followup_evidence_link_seqs"] = sorted(evidence_seqs)

    # 3b) Subsequent user corrections remain on the active chain (§13.13: never rolled back)
    correction_detail: dict[int, Any] = {}
    corrections_preserved = True
    for entry in preserved_events.get("user_correction", []):
        seq = int(entry["event_seq"])
        version = session.execute(
            select(ClaimVersion).where(ClaimVersion.event_seq == seq)
        ).scalar_one_or_none()
        if version is None:
            corrections_preserved = False
            correction_detail[seq] = {"present": False}
            continue
        head = _claim_head_version(session, str(version.claim_id))
        on_chain = head is not None and _descends_from(session, head, version)
        corrections_preserved = corrections_preserved and on_chain
        correction_detail[seq] = {
            "claim_version_id": str(version.claim_version_id),
            "on_chain": on_chain,
        }
    checks["user_corrections_preserved"] = corrections_preserved
    checks["user_correction_detail"] = correction_detail

    # 4) Compensating evolution committed (reversal is a new evolution, not a snapshot restore)
    reversal_events = session.execute(
        select(EvolutionEvent).where(
            EvolutionEvent.proposal_id == as_uuid(reversal_proposal_id)
        )
    ).scalars().all()
    checks["compensation_committed"] = len(reversal_events) > 0

    checks["ok"] = all(
        checks[k]
        for k in (
            "original_events_preserved",
            "error_state_not_head",
            "followup_evidence_preserved",
            "user_corrections_preserved",
            "compensation_committed",
        )
    )
    if raise_on_failure and not checks["ok"]:
        raise InvariantViolationError(
            "reversal effect verification failed (Design Spec §13.13 step 7)", context=checks
        )
    return checks


def _original_revise_wrong_heads(events: list[EvolutionEvent]) -> dict[str, str]:
    """Extract erroneous head content hashes produced by original REVISE ops (`claim:<id> -> hash`)."""
    wrong: dict[str, str] = {}
    for event in events:
        summary = dict(event.result_summary_json or {})
        posted = dict(event.post_commit_heads_json or {})
        for operation in summary.get("operations", []):
            if operation.get("operator") != Operator.REVISE.value:
                continue
            if operation.get("target_type") != "claim":
                continue
            key = f"claim:{operation.get('target_id')}"
            wrong_hash = (posted.get(key) or {}).get("content_hash")
            if wrong_hash is not None:
                wrong[key] = str(wrong_hash)
    return wrong


def mark_reversal_status(session: Any, reversal_proposal_id: str, status: str) -> None:
    """Update reversal record status (e.g., to `verified` after commit; §6.11)."""
    row = session.execute(
        select(Reversal).where(
            Reversal.reversal_proposal_id == as_uuid(reversal_proposal_id)
        )
    ).scalars().first()
    if row is not None:
        row.status = status
        session.add(row)


__all__ = [
    "EVENT_CLASSES",
    "REVERSAL_STATUS_COMMITTED",
    "REVERSAL_STATUS_PLANNED",
    "REVERSAL_STATUS_VERIFIED",
    "build_compensation_operations",
    "classify_followup_events",
    "mark_reversal_status",
    "request_reversal",
    "verify_reversal_effect",
]
