"""Scope and Actor commands (Design Spec §5.3, §6.3, §7.1).

- `create_scope`: Scope is the smallest unit of data isolation and policy; its
  parent pointer is immutable after creation (§5.3), and acyclicity is
  guaranteed by the immutable parent pointer plus insert-time checks (§6.3);
- `register_actor`: `(scope_id, actor_type, external_key)` is unique (§6.3);
  model or tool upgrades must not reuse an `external_key` with a different
  meaning — same key with same meaning returns idempotently, while same key
  with a different meaning fails validation.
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
from agent_memory.application.dto import CommandOutcome, CreateScopeRequest, RegisterActorRequest
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import ActorType, ScopeType
from agent_memory.domain.errors import ValidationError
from agent_memory.infrastructure.db.models_core import Actor, Scope


def create_scope(
    env: AppEnv,
    req: CreateScopeRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Create a Scope (Design Spec §5.3).

    `req.scope_id` is the new Scope's identifier (per `CommandRequest` header
    semantics). Parent pointers are immutable after creation — this command only
    creates scopes and offers no reparenting path, so new nodes cannot form a
    cycle (§6.3). The acting principal must already exist to satisfy the
    `SCOPE_CREATED` event actor FK (§6.7).
    """
    # Schema validation outside transaction (§7.1 Step 1)
    scope_type = ScopeType.safe_parse(req.scope_type)
    if not req.name.strip():
        raise ValidationError("scope name must not be empty")
    as_uuid(req.scope_id)  # New scope_id must be a valid UUID

    payload: dict[str, Any] = {
        "parent_scope_id": req.parent_scope_id,
        "scope_type": scope_type.value,
        "name": req.name,
        "policy_json": req.policy_json,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        scope_id = req.scope_id
        if req.parent_scope_id is not None:
            # First link in lock order (§7.1-4): verify parent exists (parent pointer is immutable)
            ctx.uow.lock_scope(req.parent_scope_id)
        if ctx.session.get(Scope, as_uuid(scope_id)) is not None:
            raise ValidationError(
                "scope already exists", context={"scope_id": scope_id}
            )
        seq = ctx.emit(
            event_type=et.SCOPE_CREATED,
            aggregate_type="scope",
            aggregate_id=scope_id,
            payload_json={
                "resource_type": "scope",
                "resource_id": scope_id,
                "scope_type": scope_type.value,
            },
        )
        ctx.session.add(
            Scope(
                scope_id=as_uuid(scope_id),
                parent_scope_id=as_uuid(req.parent_scope_id) if req.parent_scope_id else None,
                scope_type=scope_type.value,
                name=req.name,
                policy_json=dict(req.policy_json),
                created_event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        return {"scope_id": scope_id}

    return execute_canonical(
        env,
        operation="scope.create",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


def register_actor(
    env: AppEnv,
    req: RegisterActorRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Register an Actor (Design Spec §6.3).

    `external_key` is unique (enforced by DB unique constraint): same key with
    same meaning returns the existing actor idempotently; same key with a
    different `display_name` is rejected as semantic key reuse (§6.3).
    """
    actor_type = ActorType.safe_parse(req.actor_type)
    if not req.external_key.strip():
        raise ValidationError("external_key must not be empty")

    payload: dict[str, Any] = {
        "actor_type": actor_type.value,
        "display_name": req.display_name,
        "external_key": req.external_key,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)  # First link in lock order (§7.1-4)
        # Actor existence is validated by the executor; actor registration is an admin action
        # whose cross-scope authorization is handled by PolicyEngine (not blocked in M1)
        stmt = select(Actor).where(
            Actor.scope_id == as_uuid(req.scope_id),
            Actor.actor_type == actor_type.value,
            Actor.external_key == req.external_key,
        )
        existing = ctx.session.execute(stmt).scalar_one_or_none()
        if existing is not None:
            # Same key + same meaning -> idempotent return (no new event); different meaning -> reject (§6.3)
            if existing.display_name != req.display_name:
                raise ValidationError(
                    "external_key reuse with different meaning is forbidden (Design Spec §6.3)",
                    context={"external_key": req.external_key},
                )
            return {"actor_id": str(existing.actor_id)}

        actor_id = ctx.env.idgen.new_id()
        seq = ctx.emit(
            event_type=et.ACTOR_REGISTERED,
            aggregate_type="actor",
            aggregate_id=actor_id,
            payload_json={"resource_type": "actor", "resource_id": actor_id},
        )
        ctx.session.add(
            Actor(
                actor_id=as_uuid(actor_id),
                scope_id=as_uuid(req.scope_id),
                actor_type=actor_type.value,
                display_name=req.display_name,
                external_key=req.external_key,
                created_event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        return {"actor_id": actor_id}

    return execute_canonical(
        env,
        operation="actor.register",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


__all__ = ["create_scope", "register_actor"]
