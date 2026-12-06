"""Pin command: `PinAssertion` assertion chain (Design Spec §6.9, §8.5-7).

Ordinary automated evolution must not semantically alter pinned objects;
security quarantine may still suspend their default use (§6.9). Both pinning
and unpinning append to the `previous_assertion_id` singly linked chain without
mutating history.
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
from agent_memory.application.dto import CommandOutcome, PinTargetRequest
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import PinStatus
from agent_memory.domain.errors import (
    ResourceNotFoundError,
    ScopeForbiddenError,
    ValidationError,
)
from agent_memory.infrastructure.db.models_core import Claim, ClaimVersion, PinAssertion

#: Target types allowed to be pinned in M1; adding types is a protocol upgrade (§5.4)
PINNABLE_TARGET_TYPES = ("claim", "claim_version", "pattern", "procedure")


def pin_target(
    env: AppEnv,
    req: PinTargetRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Append a pin assertion (Design Spec §6.9).

    Target existence is checked per type (`claim` and `claim_version` have
    dedicated tables); `previous_assertion_id` points to the current chain head
    to form a linear chain (§6.15-1).
    """
    pin_status = PinStatus.safe_parse(req.pin_status)
    if req.target_type not in PINNABLE_TARGET_TYPES:
        raise ValidationError(
            "target_type not pinnable in M1",
            context={"target_type": req.target_type, "allowed": list(PINNABLE_TARGET_TYPES)},
        )

    payload: dict[str, Any] = {
        "target_type": req.target_type,
        "target_id": req.target_id,
        "pin_status": pin_status.value,
        "reason": req.reason,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)  # First link in lock order (§7.1-4)
        _check_target(ctx, req.scope_id, req.target_type, req.target_id)

        head = ctx.session.execute(
            select(PinAssertion)
            .where(
                PinAssertion.scope_id == as_uuid(req.scope_id),
                PinAssertion.target_type == req.target_type,
                PinAssertion.target_id == as_uuid(req.target_id),
            )
            .order_by(PinAssertion.event_seq.desc())
            .limit(1)
        ).scalar_one_or_none()

        pin_assertion_id = ctx.env.idgen.new_id()
        seq = ctx.emit(
            event_type=et.PIN_ASSERTED,
            aggregate_type="pin",
            aggregate_id=pin_assertion_id,
            payload_json={
                "resource_type": "pin_assertion",
                "resource_id": pin_assertion_id,
                "target_type": req.target_type,
                "target_id": req.target_id,
                "pin_status": pin_status.value,
            },
        )
        ctx.session.add(
            PinAssertion(
                pin_assertion_id=as_uuid(pin_assertion_id),
                scope_id=as_uuid(req.scope_id),
                target_type=req.target_type,
                target_id=as_uuid(req.target_id),
                previous_assertion_id=head.pin_assertion_id if head else None,
                pin_status=pin_status.value,
                reason=req.reason,
                actor_id=as_uuid(req.actor_id),
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        return {"pin_assertion_id": pin_assertion_id, "target_id": req.target_id}

    return execute_canonical(
        env,
        operation="pin.target",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


def _check_target(ctx: CommandContext, scope_id: str, target_type: str, target_id: str) -> None:
    """Ensure target exists in the command scope (cross-scope copy requires an evolution proposal, §5.3)."""
    if target_type == "claim":
        row = ctx.session.get(Claim, as_uuid(target_id))
        owner = str(row.scope_id) if row else None
    elif target_type == "claim_version":
        row = ctx.session.get(ClaimVersion, as_uuid(target_id))
        owner = str(row.scope_id) if row else None
    else:
        # pattern / procedure: no M1 command entrypoint; existence checks deferred to those modules
        return
    if row is None:
        raise ResourceNotFoundError(
            "pin target not found", context={"target_type": target_type, "target_id": target_id}
        )
    if owner != scope_id:
        raise ScopeForbiddenError("pin target belongs to another scope")


__all__ = ["PINNABLE_TARGET_TYPES", "pin_target"]
