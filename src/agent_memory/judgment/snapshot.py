"""Judgment snapshot registration `RegisterJudgment` (Design Spec §11.1, §6.8).

- Validates judgment statement, type, probability, and temporal bounds (§11.1); pins
  `knowledge_seq` and optional `world_as_of`; references an actual `ContextPackage`
  matching `knowledge_seq`;
- Persists the exact `ClaimVersion` / `BeliefRevision` / `EvidenceLink` and basis roles
  used into `JudgmentBasis` (covering support, counterevidence, constraint, background,
  and procedure; §6.8 forbids storing bare Claim IDs without versions and roles);
- Marks `audit_complete=false` when frozen basis is incomplete (§6.8: incomplete
  diagnostic samples are excluded from full calibration reports); judgment snapshots
  are immutable once created (§6.8);
- Emits `JudgmentRegistered` in the same transaction (§11.1);
- Promotes verifiable form (§11.1): emits hints to specify subject, metric, window, and
  criterion, and tracks `verifiable_judgment_ratio` from M3 onward.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from agent_memory.application.commands import (
    AppEnv,
    CommandContext,
    as_uuid,
    execute_canonical,
)
from agent_memory.application.dto import CommandOutcome, RegisterJudgmentRequest
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import BasisRole
from agent_memory.domain.errors import (
    ResourceNotFoundError,
    ScopeForbiddenError,
    ValidationError,
)
from agent_memory.infrastructure.db.models_core import (
    BeliefRevision,
    ClaimVersion,
    EvidenceLink,
    JudgmentBasis,
    JudgmentSnapshot,
)
from agent_memory.infrastructure.db.models_projection import ContextPackage, PackageItemRef

#: Canonical judgment types (Design Spec §6.8: prediction, classification, selection, or evaluation)
JUDGMENT_TYPES: dict[str, str] = {
    "prediction": "prediction",
    "classification": "classification",
    "selection": "selection",
    "evaluation": "evaluation",
}

#: Four elements of verifiable form (Design Spec §11.1: subject, metric, window, criterion)
VERIFIABLE_FIELDS: tuple[str, ...] = ("subject", "metric", "window", "criterion")


def parse_judgment_type(raw: str) -> str:
    """Validate judgment type (Design Spec §11.1); raises VALIDATION_FAILED on unknown values."""
    normalized = JUDGMENT_TYPES.get(str(raw).strip())
    if normalized is None:
        raise ValidationError(
            "unknown judgment_type (expected prediction/classification/selection/evaluation, "
            "Design Spec §11.1)",
            context={"judgment_type": str(raw)},
        )
    return normalized


def verifiable_form(statement_json: dict[str, Any]) -> dict[str, Any]:
    """Check verifiable form (Design Spec §11.1): subject, metric, window, and criterion.

    Returns `{"verifiable_form": bool, "missing": [...], "hints": [...]}`.
    Registration does not reject non-verifiable judgments (which would distort the ratio
    metric); it records advisory hints and tracks statistics.
    """
    missing = [
        name for name in VERIFIABLE_FIELDS if not str(statement_json.get(name) or "").strip()
    ]
    hints: list[str] = []
    if missing:
        hints.append(
            "Verifiable form hint: specify subject, metric, window, and criterion "
            "(Design Spec §11.1) -- missing: " + ", ".join(missing)
        )
    return {"verifiable_form": not missing, "missing": missing, "hints": hints}


def register_judgment(
    env: AppEnv,
    req: RegisterJudgmentRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Register a judgment snapshot (Design Spec §11.1; one commit = one JudgmentRegistered event)."""
    # --- Outside transaction (§7.1 step 1): structural, type, probability, and temporal checks ---
    judgment_type = parse_judgment_type(req.judgment_type)
    statement = dict(req.statement_json)
    _validate_statement(statement)
    now = env.clock.now()
    judged_at = req.judged_at if req.judged_at is not None else now
    if judged_at > now:
        raise ValidationError(
            "judged_at must not be in the future (temporal bounds, Design Spec §11.1)",
            context={"judged_at": judged_at.isoformat(), "now": now.isoformat()},
        )
    if req.world_as_of is not None and req.world_as_of > judged_at:
        raise ValidationError(
            "world_as_of must not be after judged_at (temporal bounds, Design Spec §11.1)",
            context={"world_as_of": req.world_as_of.isoformat()},
        )
    if req.knowledge_seq < 1:
        raise ValidationError(
            "knowledge_seq must be >= 1", context={"knowledge_seq": req.knowledge_seq}
        )
    watermark = env.ledger.last_committed_event_seq
    if req.knowledge_seq > watermark:
        # knowledge_seq must be a committed watermark at registration time
        raise ValidationError(
            "knowledge_seq exceeds current knowledge watermark "
            "(Design Spec §11.1: pinned knowledge_seq)",
            context={"knowledge_seq": req.knowledge_seq, "watermark": watermark},
        )

    verifiability = verifiable_form(statement)
    stored_statement = dict(statement)
    stored_statement["verifiability"] = verifiability
    basis_items = [dict(item.model_dump()) for item in req.basis]

    payload: dict[str, Any] = {
        "judgment_type": judgment_type,
        "statement_json": statement,
        "knowledge_seq": req.knowledge_seq,
        "world_as_of": req.world_as_of.isoformat() if req.world_as_of else None,
        "context_package_id": req.context_package_id,
        "basis": basis_items,
        "judged_at": judged_at.isoformat(),
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        _require_actor(ctx, req.actor_id)
        _check_context_package(ctx, req)

        judgment_id = ctx.env.idgen.new_id()
        event_seq = ctx.emit(
            event_type=et.JUDGMENT_REGISTERED,
            aggregate_type="judgment",
            aggregate_id=judgment_id,
            occurred_at=judged_at,
            payload_json={
                "resource_type": "judgment_snapshot",
                "resource_id": judgment_id,
                "judgment_type": judgment_type,
                "knowledge_seq": req.knowledge_seq,
                "audit_complete_hint": True,  # Final value determined after writing basis rows
                "verifiable_form": verifiability["verifiable_form"],
            },
        )
        # Explicit FK ordering (§6.15-11): insert JudgmentSnapshot before JudgmentBasis
        snapshot = JudgmentSnapshot(
            judgment_id=as_uuid(judgment_id),
            scope_id=as_uuid(req.scope_id),
            episode_id=None,
            judgment_type=judgment_type,
            statement_json=stored_statement,
            knowledge_seq=req.knowledge_seq,
            world_as_of=req.world_as_of,
            context_package_id=as_uuid(req.context_package_id),
            audit_complete=False,
            actor_id=as_uuid(req.actor_id),
            judged_at=judged_at,
            event_seq=event_seq,
            recorded_at=ctx.events.recorded_at,
        )
        ctx.session.add(snapshot)
        ctx.session.flush()
        complete = _write_basis_rows(ctx, req, judgment_id, basis_items, event_seq)
        snapshot.audit_complete = complete
        return {
            "judgment_id": judgment_id,
            "judgment_type": judgment_type,
            "audit_complete": "true" if complete else "false",
        }

    return execute_canonical(
        env,
        operation="judgment.register",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


def verifiable_judgment_ratio(
    session: Session,
    *,
    scope_id: str | None = None,
) -> dict[str, Any]:
    """Compute verifiable judgment registration ratio (Design Spec §11.1, tracked from M3).

    Denominator includes all judgment snapshots (including incomplete diagnostic samples);
    numerator counts those registered in verifiable form.
    """
    total = select(func.count(JudgmentSnapshot.judgment_id))
    verifiable = select(func.count(JudgmentSnapshot.judgment_id)).where(
        JudgmentSnapshot.statement_json["verifiability"]["verifiable_form"].as_boolean().is_(True)
    )
    if scope_id is not None:
        total = total.where(JudgmentSnapshot.scope_id == as_uuid(scope_id))
        verifiable = verifiable.where(JudgmentSnapshot.scope_id == as_uuid(scope_id))
    n_total = int(session.execute(total).scalar_one())
    n_verifiable = int(session.execute(verifiable).scalar_one())
    return {
        "judgments": n_total,
        "verifiable": n_verifiable,
        "ratio": (n_verifiable / n_total) if n_total else None,
    }


# --------------------------------------------------------------------------- #
# Internals
# --------------------------------------------------------------------------- #
def _validate_statement(statement: dict[str, Any]) -> None:
    """Validate judgment statement text and probability (Design Spec §11.1)."""
    text = str(statement.get("statement") or "").strip()
    if not text:
        raise ValidationError(
            "statement_json.statement must not be empty (Design Spec §11.1)"
        )
    probability = statement.get("probability")
    if isinstance(probability, bool) or not isinstance(probability, int | float):
        raise ValidationError(
            "statement_json.probability must be numeric (Design Spec §11.1)",
            context={"probability": probability},
        )
    if not 0.0 <= float(probability) <= 1.0:
        raise ValidationError(
            "statement_json.probability must be within [0, 1] (Design Spec §11.1)",
            context={"probability": probability},
        )


def _require_actor(ctx: CommandContext, actor_id: str) -> None:
    from agent_memory.infrastructure.db.models_core import Actor

    if ctx.session.get(Actor, as_uuid(actor_id)) is None:
        raise ResourceNotFoundError("actor not found", context={"actor_id": actor_id})


def _check_context_package(ctx: CommandContext, req: RegisterJudgmentRequest) -> None:
    """Verify referenced ContextPackage (§11.1): must exist, match scope, and match watermark."""
    package = ctx.session.get(ContextPackage, as_uuid(req.context_package_id))
    if package is None:
        raise ResourceNotFoundError(
            "context package not found (Design Spec §11.1: must reference actual ContextPackage)",
            context={"context_package_id": req.context_package_id},
        )
    if str(package.scope_id) != req.scope_id:
        raise ScopeForbiddenError("context package belongs to another scope")
    if int(package.knowledge_seq) != int(req.knowledge_seq):
        raise ValidationError(
            "knowledge_seq must equal the context package watermark (Design Spec §11.1)",
            context={
                "knowledge_seq": req.knowledge_seq,
                "package_knowledge_seq": int(package.knowledge_seq),
            },
        )


def _write_basis_rows(
    ctx: CommandContext,
    req: RegisterJudgmentRequest,
    judgment_id: str,
    basis_items: list[dict[str, Any]],
    event_seq: int,
) -> bool:
    """Persist `JudgmentBasis` rows (§6.8: version + role) and return `audit_complete`."""
    if not basis_items:
        return False
    role_seen: set[str] = set()
    anchored = False
    for item in basis_items:
        role = BasisRole.safe_parse(item.get("basis_role"))
        claim_version_id = item.get("claim_version_id")
        if not claim_version_id:
            raise ValidationError(
                "basis item requires claim_version_id (Design Spec §6.8: preserve version)"
            )
        claim_version = ctx.session.get(ClaimVersion, as_uuid(claim_version_id))
        if claim_version is None:
            raise ResourceNotFoundError(
                "basis claim_version not found",
                context={"claim_version_id": str(claim_version_id)},
            )
        if str(claim_version.scope_id) != req.scope_id:
            raise ScopeForbiddenError("basis claim_version belongs to another scope")
        belief_revision_id = item.get("belief_revision_id")
        if belief_revision_id:
            revision = ctx.session.get(BeliefRevision, as_uuid(belief_revision_id))
            if revision is None:
                raise ResourceNotFoundError(
                    "basis belief_revision not found",
                    context={"belief_revision_id": str(belief_revision_id)},
                )
            anchored = True
        evidence_link_id = item.get("evidence_link_id")
        if evidence_link_id:
            link = ctx.session.get(EvidenceLink, as_uuid(evidence_link_id))
            if link is None:
                raise ResourceNotFoundError(
                    "basis evidence_link not found",
                    context={"evidence_link_id": str(evidence_link_id)},
                )
            anchored = True
        context_item_id = item.get("context_item_id")
        if context_item_id:
            ref = ctx.session.get(PackageItemRef, as_uuid(context_item_id))
            if ref is None or str(ref.context_package_id) != req.context_package_id:
                raise ResourceNotFoundError(
                    "basis context_item not found in the referenced context package",
                    context={"context_item_id": str(context_item_id)},
                )
        ctx.session.add(
            JudgmentBasis(
                judgment_basis_id=as_uuid(ctx.env.idgen.new_id()),
                judgment_id=as_uuid(judgment_id),
                claim_version_id=as_uuid(claim_version_id),
                belief_revision_id=as_uuid(belief_revision_id) if belief_revision_id else None,
                evidence_link_id=as_uuid(evidence_link_id) if evidence_link_id else None,
                basis_role=role.value,
                context_item_id=as_uuid(context_item_id) if context_item_id else None,
                event_seq=event_seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        role_seen.add(role.value)

    has_direct_role = bool(role_seen & {BasisRole.SUPPORT.value, BasisRole.COUNTEREVIDENCE.value})
    # Completeness rule (§6.8 audit_complete): non-empty basis + all refs valid (checked above) +
    # at least one direct support/counterevidence + at least one anchor to evidence_link or belief_revision
    return has_direct_role and anchored


__all__ = [
    "JUDGMENT_TYPES",
    "VERIFIABLE_FIELDS",
    "parse_judgment_type",
    "register_judgment",
    "verifiable_form",
    "verifiable_judgment_ratio",
]
