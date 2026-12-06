"""Deletion and retention worker job handlers (Design Spec §12.1, §15.4, §12.5; workers/registry contract).

- `DELETE_CONTENT` (Design Spec §12.1: idempotent by deletion_request_id + item): executes
  the 10-step authorized deletion propagation protocol (Design Spec §15.4). DeletionItem
  idempotency guarantees safe resumption without redundant cleanup; a completion report is
  generated only after all required items succeed, otherwise the request stays incomplete
  pending resumption (Design Spec §15.4).
- `RETENTION_SWEEP` (Design Spec §12.1: deduplicated by policy_id + execution window):
  executes retention policies (Design Spec §12.5) with batched deletion, audit exemptions,
  and `ops.retention_runs` persistence.

Handlers never hold transactions across model calls (INV-016): deletion and retention are
deterministic sequences of short transactions with no model or network calls. This module
must expose `register_handlers(registry)` (workers.bootstrap).
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import select

from agent_memory.application.commands import AppEnv
from agent_memory.domain.enums import ErrorCategory, JobType
from agent_memory.domain.ports import JobSpec
from agent_memory.deletion.propagation import (
    REQUEST_STATUS_APPROVED,
    REQUEST_STATUS_FAILED,
    REQUEST_STATUS_RUNNING,
    execute_deletion,
    verify_residues,
)
from agent_memory.deletion.retention import run_retention_sweep, window_of
from agent_memory.infrastructure.db.models_ops import DeletionRequest
from agent_memory.workers.registry import HandlerRegistry, JobContext, JobError


def register_handlers(registry: HandlerRegistry) -> None:
    """Register deletion and retention handlers with HandlerRegistry (workers/registry contract)."""
    # Deletion propagation may span multiple short resumable transactions: use a longer lease
    # with per-object progress persisted (Design Spec §15.4).
    registry.register(
        JobType.DELETE_CONTENT, handle_delete_content, job_version=1, lease_seconds=300
    )
    registry.register(
        JobType.RETENTION_SWEEP, handle_retention_sweep, job_version=1, lease_seconds=300
    )


def handle_delete_content(ctx: JobContext) -> dict[str, Any] | None:
    """Execute authorized deletion (Design Spec §15.4 10-step propagation; idempotent resumption).

    Periodic scanner payloads (`payload["scanner"]`, Design Spec §12.6):
    - `deletion_resume`: lists unfinished deletion requests and enqueues a `DELETE_CONTENT`
      job carrying `deletion_request_id` for each (dead jobs do not occupy active dedupe keys
      and can be re-enqueued to resume; Design Spec §7.6);
    - `verify_residues`: runs dual-channel online residue verification on unfinished requests
      and reports findings.
    """
    env = _env(ctx)
    scanner = ctx.payload.get("scanner")
    deletion_request_id = ctx.payload.get("deletion_request_id")
    if scanner == "deletion_resume" and not deletion_request_id:
        return _resume_unfinished_deletions(ctx, env)
    if scanner == "verify_residues" and not deletion_request_id:
        return _scan_unfinished_residues(ctx, env)
    if not deletion_request_id:
        raise JobError("deletion_request_id is required", category=ErrorCategory.PERMANENT)
    report = execute_deletion(
        env,
        deletion_request_id=str(deletion_request_id),
        actor_id=str(ctx.payload.get("actor_id") or "") or None,
        key_provider=ctx.services.get("key_provider"),
        artifact_store=ctx.services.get("artifact_store") or env.artifact_store,
        staging_store=ctx.services.get("staging_store"),
    )
    if not report.get("completed"):
        # Incomplete (failed items or residue): raise a transient error to trigger resumption
        # (Design Spec §15.4: deletion can resume across multiple short transactions).
        raise JobError(
            "deletion not completed (resume to clean up failed items; Design Spec §15.4)",
            category=ErrorCategory.TRANSIENT,
            detail={
                "failures": report.get("failures", []),
                "item_summary": report.get("item_summary", {}),
            },
        )
    return {
        "deletion_request_id": report.get("deletion_request_id"),
        "item_summary": report.get("item_summary", {}),
        "recomputed_claims": report.get("recomputed_claims", []),
    }


def _unfinished_requests(env: AppEnv) -> list[tuple[str, str, str]]:
    """Return unfinished deletion requests (approved/running/failed without completed_at; §15.4, §7.6)."""
    with env.session_factory() as session:
        rows = session.execute(
            select(DeletionRequest).where(
                DeletionRequest.status.in_(
                    [
                        REQUEST_STATUS_APPROVED,
                        REQUEST_STATUS_RUNNING,
                        REQUEST_STATUS_FAILED,
                    ]
                ),
                DeletionRequest.completed_at.is_(None),
            )
        ).scalars()
        return [
            (
                str(row.deletion_request_id),
                str(row.scope_id),
                str(row.requested_by_actor_id),
            )
            for row in rows
        ]


def _resume_unfinished_deletions(ctx: JobContext, env: AppEnv) -> dict[str, Any]:
    """Scan and resume unfinished deletion requests (§12.6, §7.6) without getting stuck on max_attempts.

    Dead/failed jobs are excluded from active dedupe keys, so re-enqueuing creates a fresh
    attempt; `execute_deletion` skips `DeletionItem` rows already marked done (§15.4).
    """
    enqueued: dict[str, str] = {}
    for request_id, scope_id, actor_id in _unfinished_requests(env):
        enqueued[request_id] = ctx.queue.enqueue(
            JobSpec(
                job_type=JobType.DELETE_CONTENT,
                job_version=1,
                payload={
                    "deletion_request_id": request_id,
                    "scope_id": scope_id,
                    "actor_id": actor_id,
                },
                scope_id=scope_id,
                # Design Spec §12.1: deletion_request_id + item idempotency (item tracked via DeletionItem)
                dedupe_key=f"delete_content:{request_id}",
                max_attempts=5,
            )
        )
    return {
        "scanner": "deletion_resume",
        "unfinished": len(enqueued),
        "enqueued": enqueued,
    }


def _scan_unfinished_residues(ctx: JobContext, env: AppEnv) -> dict[str, Any]:
    """Scan unfinished requests via dual-channel verification and report online residues (§12.6)."""
    artifact_store = ctx.services.get("artifact_store") or env.artifact_store
    staging_store = ctx.services.get("staging_store")
    results: dict[str, Any] = {}
    residue_total = 0
    for request_id, _scope_id, _actor_id in _unfinished_requests(env):
        try:
            report = verify_residues(
                env,
                deletion_request_id=request_id,
                artifact_store=artifact_store,
                staging_store=staging_store,
            )
        except Exception as exc:  # noqa: BLE001 - single request error must not block remaining scans
            results[request_id] = {"error": f"{type(exc).__name__}: {exc}"}
            continue
        residues = list(report["channel_reference"]["residues"]) + list(
            report["channel_sampling"]["residues"]
        )
        residue_total += len(residues)
        results[request_id] = {
            "ok": bool(report.get("ok")),
            "residue_count": len(residues),
            "residues": residues[:20],
        }
    return {
        "scanner": "verify_residues",
        "checked": len(results),
        "residue_total": residue_total,
        "results": results,
    }


def handle_retention_sweep(ctx: JobContext) -> dict[str, Any] | None:
    """Execute retention policies (Design Spec §12.5): batched deletion, audit exemptions, retention_runs."""
    env = _env(ctx)
    result = run_retention_sweep(
        env,
        batch_size=int(ctx.payload.get("batch_size", 100)),
        policy_ids=[str(p) for p in ctx.payload.get("policy_ids", [])] or None,
        staging_store=ctx.services.get("staging_store"),
        data_root=ctx.services.get("data_root"),
        actor_id=str(ctx.payload.get("actor_id") or "") or None,
        scope_id=str(ctx.payload.get("scope_id") or "") or None,
    )
    failed = result.get("failed_items", [])
    if failed:
        raise JobError(
            "retention sweep finished with failures (recorded in retention_runs for later resumption)",
            category=ErrorCategory.TRANSIENT,
            detail={"failed_items": failed[:20]},
        )
    return {
        "runs": [
            {
                "run_id": r["run_id"],
                "target_type": r["target_type"],
                "deleted": r["deleted"],
                "exempt": r["exempt"],
                "status": r["status"],
            }
            for r in result.get("runs", [])
        ]
    }


def retention_window() -> str:
    """Return the current execution window (for Design Spec §12.1 dedupe_key; called by Scheduler)."""
    from datetime import UTC, datetime

    return window_of(datetime.now(UTC))


def _env(ctx: JobContext) -> AppEnv:
    env = ctx.services.get("app_env")
    if not isinstance(env, AppEnv):
        raise JobError("services['app_env'] is not configured", category=ErrorCategory.PERMANENT)
    return env


__all__ = [
    "handle_delete_content",
    "handle_retention_sweep",
    "register_handlers",
    "retention_window",
]