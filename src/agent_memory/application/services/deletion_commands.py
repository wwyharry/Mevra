"""DeletionCommandService: implementation of dto.DeletionCommandServiceProto (Design Spec §5.6, §15.4).

- `request_deletion`: async command (202 + AsyncCommandOutcome, §5.6) -- resolves the selector
  into a deterministic target manifest (persisting the resolution watermark, §15.4 steps 1-2) ->
  verifies explicit user authorization for R4 bulk deletions -> persists ops.deletion_requests and
  ops.deletion_items (for crash resume) -> emits DELETION_REQUESTED -> enqueues DELETE_CONTENT in
  the same transaction (§12.1: idempotent on deletion_request_id + item);
- `get_deletion_report`: queries request status, item progress, and completion report (§15.4 step 9).

`build_deletion_command_service(container)` is the api.container service resolution factory (where
container is agent_memory.api.container.ServiceContainer), wired via
application/services/__init__.py.
"""

from __future__ import annotations

import uuid as _uuid
from typing import TYPE_CHECKING, Any

from sqlalchemy import func, select

from agent_memory.application.commands import AppEnv, CommandContext, as_uuid, execute_canonical
from agent_memory.application.dto import (
    AsyncCommandOutcome,
    RequestDeletionRequest,
)
from agent_memory.application.subject_key import SubjectKeyService
from agent_memory.application.uow import UnitOfWorkFactory
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import ActorType, CommitKind, DeletionType, JobType, RiskLevel
from agent_memory.domain.errors import (
    CapabilityUnavailableError,
    ResourceNotFoundError,
    ValidationError,
)
from agent_memory.deletion.propagation import (
    REQUEST_STATUS_APPROVED,
    ensure_items,
)
from agent_memory.deletion.selectors import resolve_selector
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.db.models_core import Actor
from agent_memory.infrastructure.db.models_ops import DeletionItem, DeletionRequest

if TYPE_CHECKING:  # pragma: no cover -- typing only
    from agent_memory.api.container import ServiceContainer

#: R4 bulk deletion threshold (exceeding this requires explicit user authorization, §15.4)
BULK_OBJECT_THRESHOLD = 50

#: Deletion types that always require explicit user authorization (full-scope / time-range bulk)
_BULK_DELETION_TYPES = frozenset({DeletionType.SCOPE.value, DeletionType.TIME_RANGE.value})


def requires_explicit_authorization(deletion_type: str, object_count: int) -> bool:
    """Return whether the deletion is an R4 bulk deletion requiring explicit user authorization."""
    return deletion_type in _BULK_DELETION_TYPES or object_count > BULK_OBJECT_THRESHOLD


def _check_authorization(
    req: RequestDeletionRequest,
    *,
    deletion_type: str,
    object_count: int,
    session: Any = None,
) -> None:
    """R4 bulk deletions require explicit user authorization (§15.4): reject if unauthorized.

    `authorized_by` must resolve to an existing user Actor within the target Scope (§15.1/§15.4:
    memory content and forged tokens cannot substitute for real user authorization), not an
    arbitrary string.
    """
    if not requires_explicit_authorization(deletion_type, object_count):
        return
    auth = dict(req.authorization_json or {})
    authorized_by = str(auth.get("authorized_by") or "").strip()
    if auth.get("user_authorized") is not True or not authorized_by:
        raise ValidationError(
            "R4 bulk deletion requires explicit user authorization "
            "(authorization_json.user_authorized + authorized_by)",
            context={
                "deletion_type": deletion_type,
                "object_count": object_count,
                "risk_level": RiskLevel.R4.value,
            },
        )
    if session is not None:
        # Anti-forgery check: authorized_by must resolve to a real user Actor in the same Scope
        try:
            authorized_id = _uuid.UUID(authorized_by)
        except ValueError:
            authorized_id = None
        actor = session.get(Actor, authorized_id) if authorized_id is not None else None
        if (
            actor is None
            or str(actor.scope_id) != str(req.scope_id)
            or actor.actor_type != ActorType.USER.value
        ):
            raise ValidationError(
                "authorized_by must be a real user Actor in the target Scope "
                "(Design Spec §15.4: explicit user authorization)",
                context={"authorized_by": authorized_by, "scope_id": str(req.scope_id)},
            )


class DeletionCommandService:
    """Authorized deletion async command service (sole api/cli deletion entry point, §21.2)."""

    def __init__(
        self,
        env: AppEnv,
        *,
        key_provider: Any | None = None,
        staging_store: Any | None = None,
    ) -> None:
        self._env = env
        self._key_provider = key_provider
        self._staging_store = staging_store

    # ------------------------------------------------------------------ #
    # dto.DeletionCommandServiceProto
    # ------------------------------------------------------------------ #
    def request_deletion(self, req: RequestDeletionRequest) -> AsyncCommandOutcome:
        outcome = execute_canonical(
            self._env,
            operation="deletion.request",
            request=req,
            request_payload=_request_payload(req),
            body=self._body(req),
            commit_kind=CommitKind.DELETION,
        )
        return AsyncCommandOutcome(
            job_id=outcome.resource_ids.get("job_id", ""),
            status="queued",
            query_location=(
                f"/deletion/requests/{outcome.resource_ids.get('deletion_request_id', '')}"
            ),
        )

    def get_deletion_report(self, deletion_request_id: str) -> dict[str, Any]:
        """Query deletion request status and report (§15.4 step 9; never expands deleted content)."""
        rid = as_uuid(deletion_request_id)
        with self._env.session_factory() as session:
            row = session.get(DeletionRequest, rid)
            if row is None:
                raise ResourceNotFoundError(
                    "deletion request not found",
                    context={"deletion_request_id": deletion_request_id},
                )
            item_rows = session.execute(
                select(DeletionItem.action, DeletionItem.status, func.count())
                .where(DeletionItem.deletion_request_id == rid)
                .group_by(DeletionItem.action, DeletionItem.status)
            ).all()
            item_summary = {
                f"{action}:{status}": int(count) for action, status, count in item_rows
            }
            return {
                "deletion_request_id": str(row.deletion_request_id),
                "status": row.status,
                "deletion_type": str(dict(row.selector_json or {}).get("deletion_type", "")),
                "created_at": row.created_at.isoformat(),
                "approved_at": row.approved_at.isoformat() if row.approved_at else None,
                "completed_at": row.completed_at.isoformat() if row.completed_at else None,
                "item_summary": item_summary,
                "report": dict(row.report_json) if row.report_json else None,
            }

    # ------------------------------------------------------------------ #
    # Canonical command body (§7.1 steps 4-6)
    # ------------------------------------------------------------------ #
    def _body(self, req: RequestDeletionRequest) -> Any:
        env = self._env

        def body(ctx: CommandContext) -> dict[str, str]:
            selector_kind = str(req.selector.target_type)
            deletion_type = str(req.deletion_type)
            if deletion_type != selector_kind:
                raise ValidationError(
                    "deletion_type must match selector.target_type "
                    "(Design Spec §15.4 deterministic manifest)",
                    context={"deletion_type": deletion_type, "target_type": selector_kind},
                )
            DeletionType.safe_parse(deletion_type)  # Reject unknown types (§5.4 enum contract)

            # Steps 1-2: resolve selector to a deterministic target manifest (watermark persisted, §15.4)
            resolved = resolve_selector(
                ctx.session,
                req.selector,
                scope_id=req.scope_id,
                deletion_type=deletion_type,
                resolved_watermark=env.ledger.last_committed_event_seq,
                resolved_at=env.clock.now(),
            )
            object_count = len(resolved.all_target_refs())
            _check_authorization(
                req,
                deletion_type=deletion_type,
                object_count=object_count,
                session=ctx.session,
            )

            request_id = env.idgen.new_id()
            now = env.clock.now()
            selector_json = {"selector": req.selector.model_dump(mode="json")}
            selector_json["deletion_type"] = deletion_type
            selector_json["resolved"] = resolved.to_manifest()
            session = ctx.session
            session.add(
                DeletionRequest(
                    deletion_request_id=as_uuid(request_id),
                    scope_id=as_uuid(req.scope_id),
                    requested_by_actor_id=as_uuid(req.actor_id),
                    authorization_json={
                        **dict(req.authorization_json or {}),
                        "risk_level": (
                            RiskLevel.R4.value
                            if requires_explicit_authorization(deletion_type, object_count)
                            else RiskLevel.R1.value
                        ),
                    },
                    selector_json=selector_json,
                    deletion_policy=(
                        "anonymize" if req.allow_anonymization else "purge"
                    ),
                    status=REQUEST_STATUS_APPROVED,
                    backup_policy_json=dict(req.backup_policy_json or {}),
                    created_at=now,
                    approved_at=now,
                    completed_at=None,
                    report_json=None,
                )
            )
            # Explicit FK order: flush DeletionRequest before inserting DeletionItem rows
            session.flush()
            # Persist DeletionItem rows (crash-resumable, §15.4; atomic with the request row)
            ensure_items(
                env, deletion_request_id=request_id, resolved=resolved, session=ctx.session
            )

            ctx.emit(
                event_type=et.DELETION_REQUESTED,
                aggregate_type="deletion_request",
                aggregate_id=request_id,
                payload_json={
                    "resource_type": "deletion_request",
                    "resource_id": request_id,
                    "deletion_type": deletion_type,
                    "object_count": object_count,
                    "frozen_watermark": resolved.resolved_watermark,
                },
            )
            job_id = ctx.enqueue_job(
                job_type=JobType.DELETE_CONTENT,
                payload={
                    "deletion_request_id": request_id,
                    "scope_id": req.scope_id,
                    "actor_id": req.actor_id,
                },
                scope_id=req.scope_id,
                # §12.1: deletion_request_id + item idempotency (per-item tracked by DeletionItem)
                dedupe_key=f"delete_content:{request_id}",
            )
            return {"deletion_request_id": request_id, "job_id": job_id}

        return body


def _request_payload(req: RequestDeletionRequest) -> dict[str, Any]:
    """Request hash payload (§7.4 idempotency: same key + same hash returns original result)."""
    return {
        "scope_id": req.scope_id,
        "selector": req.selector.model_dump(mode="json"),
        "deletion_type": req.deletion_type,
        "allow_anonymization": req.allow_anonymization,
        "backup_policy_json": dict(req.backup_policy_json or {}),
        "authorization_json": dict(req.authorization_json or {}),
    }


def build_deletion_command_service(container: ServiceContainer) -> DeletionCommandService:
    """api.container service resolution factory: assemble AppEnv and construct the service."""
    env = _app_env_from_container(container)
    key_provider = None
    staging_store = None
    try:
        key_provider = container.key_provider
    except Exception:  # Unavailable key backend does not block deterministic deletion (§15.6)
        key_provider = None
    try:
        staging_store = container.staging_store
    except Exception:
        staging_store = None
    return DeletionCommandService(env, key_provider=key_provider, staging_store=staging_store)


def _app_env_from_container(container: Any) -> AppEnv:
    """Assemble AppEnv from ServiceContainer (in-process shared writer/marker, §3.5 single writer)."""
    cached = getattr(container, "_deletion_app_env", None)
    if isinstance(cached, AppEnv):
        return cached
    ledger = container.ledger_writer
    own_ledger = False
    if ledger is None:
        from agent_memory.application.ledger import SqlLedgerWriter

        writer = SqlLedgerWriter(
            container.config.database.dsn,
            advisory_key=container.config.database.writer_advisory_key,
            clock=container.clock,
        )
        if not writer.start():
            writer.close()
            raise CapabilityUnavailableError(
                "deletion service requires the ledger writer role (Design Spec §3.5 single writer)"
            )
        ledger = writer
        own_ledger = True
    marker = getattr(container, "_deletion_txn_marker", None)
    if not isinstance(marker, ThreadTxnMarker):
        marker = ThreadTxnMarker()
        setattr(container, "_deletion_txn_marker", marker)
    env = AppEnv(
        session_factory=container.session_factory,
        ledger=ledger,
        idgen=container.idgen,
        clock=container.clock,
        subject_keys=SubjectKeyService(),
        uows=UnitOfWorkFactory(
            container.session_factory, ledger, marker=marker, clock=container.clock
        ),
        marker=marker,
        artifact_store=container.artifact_store,
        key_provider=_container_key_provider(container),
        encryption_enabled=bool(container.config.security.encryption_enabled),
        model_gateway=None,
        allowed_media_types=tuple(container.config.artifact.allowed_media_types),
    )
    setattr(container, "_deletion_app_env", env)
    if own_ledger:
        setattr(container, "_deletion_own_ledger", ledger)
    return env


def _container_key_provider(container: Any) -> Any:
    """Return KeyProvider if key storage is available; otherwise None (degraded in capability matrix)."""
    try:
        return container.key_provider
    except Exception:  # noqa: BLE001 -- unavailable key backend does not block deterministic commands
        return None


__all__ = [
    "BULK_OBJECT_THRESHOLD",
    "DeletionCommandService",
    "build_deletion_command_service",
    "requires_explicit_authorization",
]
