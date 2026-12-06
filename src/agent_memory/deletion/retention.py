"""Retention policy execution (Design Spec §12.5).

`retention_sweep` is triggered periodically by the Scheduler and deduplicated via
`dedupe_key` (Design Spec §12.1: `policy_id` + execution window, built by
`retention_dedupe_key`):

- Targets: `retrieval_traces`, `context_packages`, `idempotency_records`, `job_attempts`,
  staging, shadow stores, export files, and backups (per their retention policies);
- Batched deletion (`LIMIT` + looping short transactions), recoverable per batch
  (each batch commits independently; failed items are recorded in
  `ops.retention_runs.failed_items_json`, and resumptions naturally skip deleted rows);
- **Exemption rule (INV-021 foundation)**: ContextPackages referenced by a
  `JudgmentSnapshot` with `audit_complete=true` are retained under the audit policy;
  references are determined precisely via `package_item_refs` and `JudgmentBasis`
  (Design Spec §12.5) without JSONB body scans;
- Cleanup is integrated into the deletion propagation framework (deletion residue scans
  also catch partially swept retention states via Design Spec §15.4 step 8 dual-channel
  verification);
- Every run records scope, counts, exemptions, and failures in `ops.retention_runs` (§12.5).

Retention policies (`ops.retention_policies`): a NULL `scope_id` denotes the global
default; default durations align with `config.RetentionConfig` and changes are versioned
via `policy_version` (§12.5).
"""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import delete, or_, select
from sqlalchemy.orm import Session

from agent_memory.domain import event_types as et
from agent_memory.domain.enums import CommitKind, RetentionTarget
from agent_memory.domain.errors import ValidationError
from agent_memory.infrastructure.db.models_core import JudgmentBasis, JudgmentSnapshot
from agent_memory.infrastructure.db.models_ops import (
    IdempotencyRecord,
    Job,
    JobAttempt,
    RetentionPolicy,
    RetentionRun,
)
from agent_memory.infrastructure.db.models_projection import (
    ContextPackage,
    PackageItemRef,
    RetrievalTrace,
)
from agent_memory.platform import fs

if TYPE_CHECKING:  # pragma: no cover - typing only
    # Deferred import: deletion <-> application form a package cycle; avoid top-level import.
    from agent_memory.application.commands import AppEnv
    from agent_memory.domain.ports import StagingStore


def as_uuid(value: str) -> uuid.UUID:
    """Convert string to UUID (defers importing application.commands to break circular import)."""
    from agent_memory.application.commands import as_uuid as _application_as_uuid

    return _application_as_uuid(value)

#: Default retention days (matches config.RetentionConfig defaults; Design Spec §17.2)
DEFAULT_RETENTION_DAYS: dict[str, int] = {
    RetentionTarget.TRACE.value: 30,
    RetentionTarget.CONTEXT_PACKAGE.value: 7,
    RetentionTarget.IDEMPOTENCY.value: 14,
    RetentionTarget.JOB_ATTEMPT.value: 30,
    RetentionTarget.STAGING.value: 7,
    RetentionTarget.SHADOW.value: 7,
    RetentionTarget.EXPORT.value: 30,
    RetentionTarget.BACKUP.value: 90,
}

#: Audit exemption rule (§12.5): retain ContextPackages referenced by audit_complete judgments
AUDIT_EXEMPT_RULE: dict[str, Any] = {"audit_complete_judgments": True}

RUN_STATUS_RUNNING = "running"
RUN_STATUS_SUCCEEDED = "succeeded"
RUN_STATUS_PARTIAL = "partial"
RUN_STATUS_FAILED = "failed"

#: JobAttempt cleanup is restricted to terminal Jobs (never remove attempts of active jobs)
_TERMINAL_JOB_STATUSES = ("succeeded", "failed", "dead", "cancelled")


def retention_dedupe_key(policy_id: str, window: str) -> str:
    """Build the RETENTION_SWEEP idempotency key (§12.1: policy_id + execution window)."""
    return f"retention_sweep:{policy_id}:{window}"


def window_of(now: datetime) -> str:
    """Return hourly execution window so duplicate triggers in the same hour collapse (§12.1)."""
    return now.strftime("%Y%m%d%H")


@dataclass(slots=True)
class SweepResult:
    """Summary of a single retention_sweep execution (persisted via RetentionRun rows)."""

    runs: list[dict[str, Any]] = field(default_factory=list)
    failed_items: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {"runs": list(self.runs), "failed_items": list(self.failed_items)}


# --------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------- #
def run_retention_sweep(
    env: AppEnv,
    *,
    now: datetime | None = None,
    batch_size: int = 100,
    policy_ids: list[str] | None = None,
    staging_store: StagingStore | None = None,
    data_root: Path | None = None,
    actor_id: str | None = None,
    scope_id: str | None = None,
) -> dict[str, Any]:
    """Run retention sweep (§12.5): batched per-policy deletion, audit exemptions, retention_runs."""
    if batch_size < 1:
        raise ValidationError("batch_size must be positive")
    ts = now if now is not None else datetime.now(UTC)
    result = SweepResult()
    policies = _load_policies(env, ts, policy_ids)
    for policy in policies:
        run = _run_policy(
            env,
            policy,
            now=ts,
            batch_size=batch_size,
            staging_store=staging_store,
            data_root=data_root,
        )
        result.runs.append(run)
        result.failed_items.extend(run.get("failed_items", ()))
    if actor_id and scope_id:
        _emit_completed_event(env, result, actor_id=actor_id, scope_id=scope_id, now=ts)
    return result.to_dict()


# --------------------------------------------------------------------------- #
# Policy loading (auto-seeds global default rows, versioned by policy_version)
# --------------------------------------------------------------------------- #
def _load_policies(
    env: AppEnv, now: datetime, policy_ids: list[str] | None
) -> list[dict[str, Any]]:
    with env.session_factory() as session:
        if policy_ids:
            rows = session.execute(
                select(RetentionPolicy).where(
                    RetentionPolicy.policy_id.in_([as_uuid(p) for p in policy_ids])
                )
            ).scalars().all()
            return [_policy_view(r) for r in rows]
        rows = session.execute(
            select(RetentionPolicy)
            .order_by(RetentionPolicy.target_type, RetentionPolicy.policy_version.desc())
        ).scalars().all()
        # Pick the highest policy_version global row per target_type; seed defaults if missing.
        chosen: dict[str, dict[str, Any]] = {}
        for row in rows:
            if row.scope_id is not None:
                continue
            if row.target_type not in chosen:
                chosen[row.target_type] = _policy_view(row)
        for target_type, days in DEFAULT_RETENTION_DAYS.items():
            if target_type in chosen:
                continue
            chosen[target_type] = _create_default_policy(session, target_type, days, now)
        session.commit()
        return [chosen[t] for t in sorted(chosen)]


def _policy_view(row: RetentionPolicy) -> dict[str, Any]:
    return {
        "policy_id": str(row.policy_id),
        "scope_id": str(row.scope_id) if row.scope_id else None,
        "target_type": row.target_type,
        "retention_days": int(row.retention_days),
        "audit_exempt_rule_json": dict(row.audit_exempt_rule_json or {}),
        "policy_version": int(row.policy_version),
    }


def _create_default_policy(
    session: Session, target_type: str, days: int, now: datetime
) -> dict[str, Any]:
    row = RetentionPolicy(
        policy_id=uuid.uuid4(),
        scope_id=None,
        target_type=target_type,
        retention_days=days,
        audit_exempt_rule_json=dict(AUDIT_EXEMPT_RULE),
        policy_version=1,
        created_at=now,
    )
    session.add(row)
    return _policy_view(row)


# --------------------------------------------------------------------------- #
# Per-policy execution (LIMIT + looping short transactions; batch-recoverable)
# --------------------------------------------------------------------------- #
def _run_policy(
    env: AppEnv,
    policy: dict[str, Any],
    *,
    now: datetime,
    batch_size: int,
    staging_store: StagingStore | None,
    data_root: Path | None,
) -> dict[str, Any]:
    policy_id = policy["policy_id"]
    cutoff = now - timedelta(days=int(policy["retention_days"]))
    run_id = uuid.UUID(env.idgen.new_id())
    started_at = now
    with env.session_factory() as session:
        session.add(
            RetentionRun(
                run_id=run_id,
                policy_id=as_uuid(policy_id),
                started_at=started_at,
                completed_at=None,
                scanned_count=0,
                deleted_count=0,
                exempt_count=0,
                failed_items_json=[],
                status=RUN_STATUS_RUNNING,
            )
        )
        session.commit()

    scanned = deleted = exempt = 0
    failed: list[dict[str, Any]] = []
    try:
        handler = _SWEEPERS.get(policy["target_type"])
        if handler is None:
            failed.append({"target_type": policy["target_type"], "error": "no_sweeper"})
        else:
            outcome = handler(
                env,
                policy,
                cutoff=cutoff,
                now=now,
                batch_size=batch_size,
                staging_store=staging_store,
                data_root=data_root,
            )
            scanned = int(outcome.get("scanned", 0))
            deleted = int(outcome.get("deleted", 0))
            exempt = int(outcome.get("exempt", 0))
            failed.extend(outcome.get("failed", ()))
    except Exception as exc:  # noqa: BLE001 - record failure for audit without stopping other policies
        failed.append(
            {"target_type": policy["target_type"], "error": f"{type(exc).__name__}: {exc}"}
        )

    status = RUN_STATUS_SUCCEEDED
    if failed and deleted:
        status = RUN_STATUS_PARTIAL
    elif failed:
        status = RUN_STATUS_FAILED
    with env.session_factory() as session:
        run = session.get(RetentionRun, run_id)
        if run is not None:
            run.scanned_count = scanned
            run.deleted_count = deleted
            run.exempt_count = exempt
            run.failed_items_json = failed
            run.status = status
            run.completed_at = datetime.now(UTC)
        session.commit()
    return {
        "run_id": str(run_id),
        "policy_id": policy_id,
        "target_type": policy["target_type"],
        "cutoff": cutoff.isoformat(),
        "scanned": scanned,
        "deleted": deleted,
        "exempt": exempt,
        "status": status,
        "failed_items": failed,
    }


# --------------------------------------------------------------------------- #
# Target sweepers (Design Spec §12.5 target list)
# --------------------------------------------------------------------------- #
def _sweep_traces(
    env: AppEnv,
    policy: dict[str, Any],
    *,
    cutoff: datetime,
    now: datetime,
    batch_size: int,
    staging_store: StagingStore | None,
    data_root: Path | None,
) -> dict[str, Any]:
    return _sweep_simple(
        env,
        model=RetrievalTrace,
        id_col=RetrievalTrace.trace_id,
        time_col=RetrievalTrace.created_at,
        cutoff=cutoff,
        batch_size=batch_size,
        scope_id=policy["scope_id"],
        scope_col=RetrievalTrace.scope_id,
    )


def _sweep_idempotency(
    env: AppEnv,
    policy: dict[str, Any],
    *,
    cutoff: datetime,
    now: datetime,
    batch_size: int,
    staging_store: StagingStore | None,
    data_root: Path | None,
) -> dict[str, Any]:
    """Sweep expired idempotency records (§12.5) without affecting domain-event deduplication (§6.13)."""
    deleted = scanned = 0
    failed: list[dict[str, Any]] = []
    while True:
        with env.session_factory() as session:
            rows = session.execute(
                select(IdempotencyRecord)
                .where(
                    (
                        (IdempotencyRecord.expires_at.is_not(None))
                        & (IdempotencyRecord.expires_at < datetime.now(UTC))
                    )
                    | (
                        (IdempotencyRecord.expires_at.is_(None))
                        & (IdempotencyRecord.created_at < cutoff)
                    )
                )
                .order_by(IdempotencyRecord.created_at)
                .limit(batch_size)
            ).scalars().all()
            scanned += len(rows)
            if not rows:
                break
            for row in rows:
                session.delete(row)
            deleted += len(rows)
            session.commit()
        if len(rows) < batch_size:
            break
    return {"scanned": scanned, "deleted": deleted, "exempt": 0, "failed": failed}


def _sweep_job_attempts(
    env: AppEnv,
    policy: dict[str, Any],
    *,
    cutoff: datetime,
    now: datetime,
    batch_size: int,
    staging_store: StagingStore | None,
    data_root: Path | None,
) -> dict[str, Any]:
    """Sweep JobAttempt rows (§12.5): only terminal Jobs past cutoff, preserving recent failure
    diagnostics.
    """
    deleted = scanned = 0
    failed: list[dict[str, Any]] = []
    while True:
        with env.session_factory() as session:
            rows = session.execute(
                select(JobAttempt.attempt_id)
                .join(Job, Job.job_id == JobAttempt.job_id)
                .where(
                    Job.status.in_(_TERMINAL_JOB_STATUSES),
                    JobAttempt.started_at < cutoff,
                )
                .order_by(JobAttempt.started_at)
                .limit(batch_size)
            ).scalars().all()
            scanned += len(rows)
            if not rows:
                break
            session.execute(delete(JobAttempt).where(JobAttempt.attempt_id.in_(list(rows))))
            deleted += len(rows)
            session.commit()
        if len(rows) < batch_size:
            break
    return {"scanned": scanned, "deleted": deleted, "exempt": 0, "failed": failed}


def _sweep_context_packages(
    env: AppEnv,
    policy: dict[str, Any],
    *,
    cutoff: datetime,
    now: datetime,
    batch_size: int,
    staging_store: StagingStore | None,
    data_root: Path | None,
) -> dict[str, Any]:
    """Sweep ContextPackage rows (§12.5) with exact audit-exemption checks and zero false deletes
    (INV-021).
    """
    deleted = scanned = exempt = 0
    failed: list[dict[str, Any]] = []
    while True:
        with env.session_factory() as session:
            exempt_ids = audit_exempt_package_ids(session)
            stmt = select(ContextPackage).where(ContextPackage.created_at < cutoff)
            if policy["scope_id"]:
                stmt = stmt.where(ContextPackage.scope_id == as_uuid(policy["scope_id"]))
            rows = (
                session.execute(
                    stmt.order_by(ContextPackage.created_at).limit(batch_size * 2)
                )
                .scalars()
                .all()
            )
            candidates = [r for r in rows if str(r.context_package_id) not in exempt_ids]
            scanned += len(rows)
            exempt += len(rows) - len(candidates)
            batch = candidates[:batch_size]
            if not batch:
                break
            for row in batch:
                # Re-check exemptions inside the same transaction to guard against concurrent judgments.
                if str(row.context_package_id) in audit_exempt_package_ids(session):
                    exempt += 1
                    continue
                pkg_id = row.context_package_id
                session.execute(
                    delete(PackageItemRef).where(PackageItemRef.context_package_id == pkg_id)
                )
                session.execute(
                    delete(RetrievalTrace).where(RetrievalTrace.context_package_id == pkg_id)
                )
                session.delete(row)
                deleted += 1
            session.commit()
        if len(batch) < batch_size or not candidates:
            break
    return {"scanned": scanned, "deleted": deleted, "exempt": exempt, "failed": failed}


def audit_exempt_package_ids(session: Session) -> set[str]:
    """Return ContextPackage IDs exempted by `audit_complete=true` judgments (Design Spec §12.5).

    Exact determination (INV-021):
    1. Direct reference via `judgment_snapshots.context_package_id`;
    2. Structured join `judgment_basis` -> `package_item_refs`: the basis's
       `claim_version`, `evidence_link`, `belief_revision`, or `context_item` (`ref_id`)
       matches an item reference in that package.
    """
    exempt: set[str] = set()
    rows = session.execute(
        select(JudgmentSnapshot.context_package_id).where(
            JudgmentSnapshot.audit_complete.is_(True),
            JudgmentSnapshot.context_package_id.is_not(None),
        )
    ).scalars()
    exempt |= {str(r) for r in rows}

    basis_rows = session.execute(
        select(
            JudgmentBasis.claim_version_id,
            JudgmentBasis.evidence_link_id,
            JudgmentBasis.belief_revision_id,
            JudgmentBasis.context_item_id,
        ).join(
            JudgmentSnapshot,
            JudgmentSnapshot.judgment_id == JudgmentBasis.judgment_id,
            )
        .where(JudgmentSnapshot.audit_complete.is_(True))
    ).all()
    target_ids: set[uuid.UUID] = set()
    item_ids: set[uuid.UUID] = set()
    for claim_version_id, evidence_link_id, belief_revision_id, context_item_id in basis_rows:
        for value in (claim_version_id, evidence_link_id, belief_revision_id):
            if value is not None:
                target_ids.add(value)
        if context_item_id is not None:
            item_ids.add(context_item_id)
    if target_ids or item_ids:
        conds = []
        if target_ids:
            conds.append(PackageItemRef.target_id.in_(sorted(target_ids, key=str)))
        if item_ids:
            conds.append(PackageItemRef.ref_id.in_(sorted(item_ids, key=str)))
        rows = session.execute(
            select(PackageItemRef.context_package_id).where(or_(*conds))
        ).scalars()
        exempt |= {str(r) for r in rows}
    return exempt


def _sweep_staging(
    env: AppEnv,
    policy: dict[str, Any],
    *,
    cutoff: datetime,
    now: datetime,
    batch_size: int,
    staging_store: StagingStore | None,
    data_root: Path | None,
) -> dict[str, Any]:
    """Sweep staging entries (§12.5) expired by mtime (located by key without reading payload)."""
    deleted = scanned = 0
    failed: list[dict[str, Any]] = []
    if staging_store is None:
        return {"scanned": 0, "deleted": 0, "exempt": 0, "failed": [{"error": "no_staging_store"}]}
    staging_dir = getattr(staging_store, "_staging_dir", None)
    keys = list(staging_store.list_keys())
    for key in keys:
        scanned += 1
        age = _staging_age(staging_dir, key)
        if age is None or age >= cutoff:
            continue
        try:
            staging_store.delete(key)
            deleted += 1
        except Exception as exc:  # noqa: BLE001 - single entry failure must not block remaining items
            failed.append({"key": key, "error": f"{type(exc).__name__}: {exc}"})
    return {"scanned": scanned, "deleted": deleted, "exempt": 0, "failed": failed}


def _staging_age(staging_dir: Any, key: str) -> datetime | None:
    """Return mtime of a staging entry (physical filename is sha256(key); §3.4/§17.1 convention)."""
    if staging_dir is None:
        return None
    path = Path(staging_dir) / f"{hashlib.sha256(key.encode('utf-8')).hexdigest()}.json"
    if not path.is_file():
        return None
    return datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)


def _sweep_shadow(
    env: AppEnv,
    policy: dict[str, Any],
    *,
    cutoff: datetime,
    now: datetime,
    batch_size: int,
    staging_store: StagingStore | None,
    data_root: Path | None,
) -> dict[str, Any]:
    """Sweep expired shadow stores (§12.5): mark destroyed (keeping plaintext-free manifest, §14.5) and
    halt evals.
    """
    from agent_memory.evolution.shadow.manager import (
        mark_shadow_destroyed,
        stop_evaluations_for_deletion,
    )
    from agent_memory.infrastructure.db.models_evolution import ShadowSnapshot

    deleted = scanned = 0
    failed: list[dict[str, Any]] = []
    with env.session_factory() as session:
        rows = session.execute(
            select(ShadowSnapshot).where(
                ShadowSnapshot.expires_at.is_not(None),
                ShadowSnapshot.expires_at < now,
                ShadowSnapshot.destroyed_at.is_(None),
            )
        ).scalars().all()
        scanned = len(rows)
        for row in rows:
            try:
                stop_evaluations_for_deletion(session, shadow_id=str(row.shadow_id))
                mark_shadow_destroyed(session, str(row.shadow_id))
                deleted += 1
            except Exception as exc:  # noqa: BLE001
                failed.append(
                    {"shadow_id": str(row.shadow_id), "error": f"{type(exc).__name__}: {exc}"}
                )
        session.commit()
    return {"scanned": scanned, "deleted": deleted, "exempt": 0, "failed": failed}


def _sweep_dir(
    env: AppEnv,
    policy: dict[str, Any],
    *,
    cutoff: datetime,
    now: datetime,
    batch_size: int,
    staging_store: StagingStore | None,
    data_root: Path | None,
    subdir: str,
) -> dict[str, Any]:
    """Sweep expired files in export/backup directories (§12.5) with handle-lock retry."""
    deleted = scanned = 0
    failed: list[dict[str, Any]] = []
    if data_root is None:
        return {"scanned": 0, "deleted": 0, "exempt": 0, "failed": [{"error": "no_data_root"}]}
    from agent_memory.platform.paths import ensure_data_layout

    target_dir = ensure_data_layout(data_root)[subdir]
    for path in sorted(target_dir.glob("**/*")):
        if not path.is_file():
            continue
        scanned += 1
        mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)
        if mtime >= cutoff:
            continue
        try:
            fs.retry_on_handle_occupied(lambda p=path: p.unlink(missing_ok=True))
            deleted += 1
        except Exception as exc:  # noqa: BLE001
            failed.append({"path": path.name, "error": f"{type(exc).__name__}: {exc}"})
    return {"scanned": scanned, "deleted": deleted, "exempt": 0, "failed": failed}


def _sweep_exports(env: AppEnv, policy: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
    return _sweep_dir(env, policy, subdir="exports", **kwargs)


def _sweep_backups(env: AppEnv, policy: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
    return _sweep_dir(env, policy, subdir="backups", **kwargs)


def _sweep_simple(
    env: AppEnv,
    *,
    model: Any,
    id_col: Any,
    time_col: Any,
    cutoff: datetime,
    batch_size: int,
    scope_id: str | None,
    scope_col: Any | None = None,
) -> dict[str, Any]:
    """Generic batched deletion (`LIMIT` + looping short transactions; independently recoverable)."""
    deleted = scanned = 0
    failed: list[dict[str, Any]] = []
    while True:
        with env.session_factory() as session:
            stmt = select(id_col).where(time_col < cutoff)
            if scope_id and scope_col is not None:
                stmt = stmt.where(scope_col == as_uuid(scope_id))
            rows = session.execute(
                stmt.order_by(time_col).limit(batch_size)
            ).scalars().all()
            scanned += len(rows)
            if not rows:
                break
            session.execute(delete(model).where(id_col.in_(list(rows))))
            deleted += len(rows)
            session.commit()
        if len(rows) < batch_size:
            break
    return {"scanned": scanned, "deleted": deleted, "exempt": 0, "failed": failed}


_SWEEPERS: dict[str, Any] = {
    RetentionTarget.TRACE.value: _sweep_traces,
    RetentionTarget.CONTEXT_PACKAGE.value: _sweep_context_packages,
    RetentionTarget.IDEMPOTENCY.value: _sweep_idempotency,
    RetentionTarget.JOB_ATTEMPT.value: _sweep_job_attempts,
    RetentionTarget.STAGING.value: _sweep_staging,
    RetentionTarget.SHADOW.value: _sweep_shadow,
    RetentionTarget.EXPORT.value: _sweep_exports,
    RetentionTarget.BACKUP.value: _sweep_backups,
}


# --------------------------------------------------------------------------- #
# RETENTION_SWEEP_COMPLETED event (optional: when triggered with actor/scope)
# --------------------------------------------------------------------------- #
def _emit_completed_event(
    env: AppEnv, result: SweepResult, *, actor_id: str, scope_id: str, now: datetime
) -> None:
    """Emit sweep completion event carrying only counts and run IDs (never deleted body text)."""
    from agent_memory.application.events import EventBuilder

    uow = env.new_uow()
    with uow:
        events = EventBuilder(
            idempotency_prefix=f"retention:{window_of(now)}",
            actor_id=actor_id,
            scope_id=scope_id,
            commit_kind=CommitKind.NORMAL,
            recorded_at=now,
        )
        seq = env.ledger.next_event_seq()
        events.add(
            event_type=et.RETENTION_SWEEP_COMPLETED,
            aggregate_type="retention_run",
            aggregate_id=result.runs[0]["run_id"] if result.runs else str(uuid.uuid4()),
            event_seq=seq,
            payload_json={
                "resource_type": "retention_run",
                "run_ids": [r["run_id"] for r in result.runs],
                "deleted_total": sum(int(r.get("deleted", 0)) for r in result.runs),
                "exempt_total": sum(int(r.get("exempt", 0)) for r in result.runs),
            },
        )
        events.flush(uow.session, next_event_id=env.idgen.new_id)
        env.ledger.update_checkpoint(seq)
        uow.commit()
    env.ledger.notify_wakeup()


def sweep_statistics(session: Session, *, run_id: str) -> dict[str, Any] | None:
    """Query audit statistics for a single retention run (`ops.retention_runs`, §12.5)."""
    run = session.get(RetentionRun, as_uuid(run_id))
    if run is None:
        return None
    return {
        "run_id": str(run.run_id),
        "policy_id": str(run.policy_id),
        "started_at": run.started_at.isoformat(),
        "completed_at": run.completed_at.isoformat() if run.completed_at else None,
        "scanned_count": int(run.scanned_count),
        "deleted_count": int(run.deleted_count),
        "exempt_count": int(run.exempt_count),
        "failed_items_json": list(run.failed_items_json or []),
        "status": run.status,
    }


__all__ = [
    "AUDIT_EXEMPT_RULE",
    "DEFAULT_RETENTION_DAYS",
    "RUN_STATUS_FAILED",
    "RUN_STATUS_PARTIAL",
    "RUN_STATUS_RUNNING",
    "RUN_STATUS_SUCCEEDED",
    "SweepResult",
    "audit_exempt_package_ids",
    "retention_dedupe_key",
    "run_retention_sweep",
    "sweep_statistics",
    "window_of",
]
