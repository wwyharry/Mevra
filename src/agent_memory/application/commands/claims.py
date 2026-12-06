"""Claim and ClaimVersion commands (Design Spec §6.5, §8.3, §7.1).

- `create_claim`: creates a stable Claim identity plus its initial version (one
  commit = two events: `ClaimCreated` + `ClaimVersionAppended`, sharing
  `correlation_id` and idempotency prefix, §6.7);
- `append_claim_version`: **only changes to semantic content, subject,
  qualifiers, or validity range produce a new version**; new evidence never
  creates a `ClaimVersion` (§6.5, §8.3). `based_on_version_id` forms a linear
  chain (unique predecessor), and a failed precondition check on
  `expected_version_no` raises `BASELINE_CONFLICT` (§11.6).
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select

from agent_memory.application.commands import (
    AppEnv,
    CommandContext,
    as_uuid,
    execute_canonical,
)
from agent_memory.application.dto import (
    AppendClaimVersionRequest,
    CommandOutcome,
    CreateClaimRequest,
)
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import ClaimType
from agent_memory.domain.errors import (
    BaselineConflictError,
    ResourceNotFoundError,
    ScopeForbiddenError,
    ValidationError,
)
from agent_memory.domain.value_objects import (
    ValidRange,
    content_hash,
    normalize_text,
)
from agent_memory.infrastructure.db.models_core import Actor, Claim, ClaimVersion

#: Content normalization version bound to content_hash (§5.1 text normalization)
CONTENT_NORMALIZATION_VERSION = "content-norm-v1"


def create_claim(
    env: AppEnv,
    req: CreateClaimRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Create a Claim stable identity and its initial version (Design Spec §6.5).

    `subject_key` is deterministically normalized (§8.3); the
    `identity_unresolved` flag is stored on the initial version's `content_json`
    for handling via merge proposals in the evolution workflow.
    """
    # Outside txn (§7.1 Step 1): schema validation, normalization, and subject_key resolution
    claim_type = ClaimType.safe_parse(req.claim_type.value)
    if not req.content_text.strip():
        raise ValidationError("content_text must not be empty")
    subject = env.subject_keys.resolve(req.subject_key)
    valid_range = ValidRange(lower=req.valid_range_lower, upper=req.valid_range_upper)
    norm_hash = content_hash(normalize_text(req.content_text))

    payload: dict[str, Any] = {
        "subject_key": req.subject_key,
        "claim_type": claim_type.value,
        "content_text": req.content_text,
        "content_json": req.content_json,
        "valid_range": valid_range.to_json(),
        "language": req.language,
        "change_reason": req.change_reason,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)  # First link in lock order (§7.1-4)
        _require_actor(ctx, req.scope_id, req.actor_id)

        claim_id = ctx.env.idgen.new_id()
        claim_version_id = ctx.env.idgen.new_id()
        # N events in one commit (§6.7): ClaimCreated (identity) + ClaimVersionAppended (v1)
        seq_claim = ctx.emit(
            event_type=et.CLAIM_CREATED,
            aggregate_type="claim",
            aggregate_id=claim_id,
            payload_json={"resource_type": "claim", "resource_id": claim_id},
        )
        content_json = dict(req.content_json)
        content_json["identity_unresolved"] = subject.identity_unresolved
        content_json["subject_key_meta"] = {
            "subject_key": subject.subject_key,
            "alias_applied": subject.alias_applied,
            "subject_key_version": subject.subject_key_version,
            "alias_table_version": subject.alias_table_version,
        }
        seq_version = ctx.emit(
            event_type=et.CLAIM_VERSION_APPENDED,
            aggregate_type="claim",
            aggregate_id=claim_id,
            payload_json={
                "resource_type": "claim_version",
                "resource_id": claim_version_id,
                "claim_id": claim_id,
                "version_no": 1,
            },
        )
        now = ctx.events.recorded_at
        ctx.session.add(
            Claim(
                claim_id=as_uuid(claim_id),
                scope_id=as_uuid(req.scope_id),
                subject_key=subject.subject_key,
                claim_type=claim_type.value,
                created_by_actor_id=as_uuid(req.actor_id),
                created_event_seq=seq_claim,
                recorded_at=now,
            )
        )
        # Explicit FK ordering: flush Claim before inserting ClaimVersion (ORM ignores bare FK order)
        ctx.session.flush()
        ctx.session.add(
            ClaimVersion(
                claim_version_id=as_uuid(claim_version_id),
                claim_id=as_uuid(claim_id),
                scope_id=as_uuid(req.scope_id),
                version_no=1,
                content_text=req.content_text,
                content_json=content_json,
                valid_range=_range(valid_range),
                language=req.language,
                content_hash=norm_hash,
                change_reason=req.change_reason,
                based_on_version_id=None,
                event_seq=seq_version,
                recorded_at=now,
            )
        )
        return {"claim_id": claim_id, "claim_version_id": claim_version_id}

    return execute_canonical(
        env,
        operation="claim.create",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


def append_claim_version(
    env: AppEnv,
    req: AppendClaimVersionRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Append a ClaimVersion (Design Spec §6.5).

    Only changes to semantic text (normalized hash), qualifiers (`content_json`),
    or validity range create a new version. When semantically identical, returns
    the current head version idempotently with no new event (§8.3: new evidence
    never creates a `ClaimVersion`).
    """
    if not req.content_text.strip():
        raise ValidationError("content_text must not be empty")
    valid_range = ValidRange(lower=req.valid_range_lower, upper=req.valid_range_upper)
    norm_hash = content_hash(normalize_text(req.content_text))

    payload: dict[str, Any] = {
        "claim_id": req.claim_id,
        "expected_version_no": req.expected_version_no,
        "content_text": req.content_text,
        "content_json": req.content_json,
        "valid_range": valid_range.to_json(),
        "language": req.language,
        "change_reason": req.change_reason,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        claim = ctx.session.get(Claim, as_uuid(req.claim_id))
        if claim is None:
            raise ResourceNotFoundError("claim not found", context={"claim_id": req.claim_id})
        if str(claim.scope_id) != req.scope_id:
            raise ScopeForbiddenError("claim belongs to another scope")

        head = _lock_head_version(ctx, req.claim_id)
        if req.expected_version_no is not None and req.expected_version_no != head.version_no:
            # Precondition head check (§11.6): mismatch with expected head -> BASELINE_CONFLICT
            raise BaselineConflictError(
                "claim version head moved; re-evaluate before appending (Design Spec §11.6)",
                context={
                    "claim_id": req.claim_id,
                    "expected_version_no": req.expected_version_no,
                    "actual_version_no": head.version_no,
                },
            )
        if _semantically_identical(head, norm_hash, req.content_json, valid_range):
            # No semantic change -> no new version (§6.5); return current head idempotently
            return {"claim_id": req.claim_id, "claim_version_id": str(head.claim_version_id)}

        claim_version_id = ctx.env.idgen.new_id()
        seq = ctx.emit(
            event_type=et.CLAIM_VERSION_APPENDED,
            aggregate_type="claim",
            aggregate_id=req.claim_id,
            payload_json={
                "resource_type": "claim_version",
                "resource_id": claim_version_id,
                "claim_id": req.claim_id,
                "version_no": head.version_no + 1,
                "based_on_version_id": str(head.claim_version_id),
            },
        )
        # Carry identity metadata across versions (subject_key does not change on version append)
        content_json = dict(req.content_json)
        for meta_key in ("identity_unresolved", "subject_key_meta"):
            if meta_key in head.content_json:
                content_json[meta_key] = head.content_json[meta_key]
        ctx.session.add(
            ClaimVersion(
                claim_version_id=as_uuid(claim_version_id),
                claim_id=as_uuid(req.claim_id),
                scope_id=as_uuid(req.scope_id),
                version_no=head.version_no + 1,
                content_text=req.content_text,
                content_json=content_json,
                valid_range=_range(valid_range),
                language=req.language,
                content_hash=norm_hash,
                change_reason=req.change_reason,
                # Linear chain: unique predecessor (§6.5, §6.15-1)
                based_on_version_id=head.claim_version_id,
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        return {"claim_id": req.claim_id, "claim_version_id": claim_version_id}

    return execute_canonical(
        env,
        operation="claim.append_version",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


# --------------------------------------------------------------------------- #
# Internal
# --------------------------------------------------------------------------- #
def _lock_head_version(ctx: CommandContext, claim_id: str) -> ClaimVersion:
    """Lock and return the head `ClaimVersion` (`SELECT ... FOR UPDATE`, §7.1-4 aggregate head)."""
    stmt = (
        select(ClaimVersion)
        .where(ClaimVersion.claim_id == as_uuid(claim_id))
        .order_by(ClaimVersion.version_no.desc())
        .limit(1)
        .with_for_update()
    )
    head = ctx.session.execute(stmt).scalar_one_or_none()
    if head is None:
        raise ResourceNotFoundError(
            "claim has no versions", context={"claim_id": claim_id}
        )
    return head


def _semantically_identical(
    head: ClaimVersion,
    norm_hash: str,
    content_json: dict[str, Any],
    valid_range: ValidRange,
) -> bool:
    """Semantic identity check (§6.5): matching hash, qualifiers, and validity range -> no new version.

    Compares semantic fields only; registration metadata (`subject_key_meta` /
    `identity_unresolved`) is excluded (§8.3: subject is carried by `claim.subject_key`).
    """
    if head.content_hash != norm_hash:
        return False
    if _strip_meta(dict(head.content_json)) != _strip_meta(dict(content_json)):
        return False
    # Compare validity bounds as UTC instants (§5.1): identical instants in +08:00 vs UTC are
    # semantically equal and must not produce a spurious new version due to offset formatting (§6.5).
    return _range_instants(head.valid_range) == _range_instants(valid_range)


#: Registration metadata keys in version content_json (excluded from semantic identity comparison)
_META_KEYS = ("identity_unresolved", "subject_key_meta")


def _strip_meta(content_json: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in content_json.items() if k not in _META_KEYS}


def _range(valid_range: ValidRange) -> Any:
    """Half-open `tstzrange` `[)` with None endpoints as unbounded (§5.1)."""
    from sqlalchemy.dialects.postgresql import Range

    return Range(valid_range.lower, valid_range.upper, bounds="[)")


def _utc_instant(value: datetime | None) -> datetime | None:
    """Normalize a timestamp boundary to a UTC instant (§5.1); unbounded endpoints stay None."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _range_instants(value: Any) -> tuple[datetime | None, datetime | None]:
    """Extract `(lower, upper)` UTC instants from a psycopg Range or ValidRange."""
    return (
        _utc_instant(getattr(value, "lower", None)),
        _utc_instant(getattr(value, "upper", None)),
    )


def _require_actor(ctx: CommandContext, scope_id: str, actor_id: str) -> Actor:
    actor = ctx.session.get(Actor, as_uuid(actor_id))
    if actor is None:
        raise ResourceNotFoundError("actor not found", context={"actor_id": actor_id})
    if str(actor.scope_id) != scope_id:
        raise ScopeForbiddenError(
            "actor belongs to another scope", context={"actor_id": actor_id}
        )
    return actor


__all__ = ["CONTENT_NORMALIZATION_VERSION", "append_claim_version", "create_claim"]
