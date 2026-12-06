"""Backup and restore-drill worker handlers (Design Spec §12.1, §12.6, §17.5-§17.6).

Registers two thin handlers so periodic `backup` / `restore_verify` jobs enqueued by the
Scheduler do not fail unconditionally due to missing handlers (§12.6):

- `BACKUP`: invokes `infrastructure.backup.run_backup` for consistent backups (§17.5);
  parameters come from `payload` or application services (`data_root` / `engine`). When
  `pg_dump` is unavailable, honestly records degraded/unavailable capability and returns
  `skipped` instead of generating recurring permanent failures (Design Spec §0.4);
- `RESTORE_VERIFY`: invokes `restore.run_restore` for isolated restore drills (§17.6).
  Requires operators to supply a target DSN and backup directory; returns `skipped` and
  marks `restore_verify` unavailable when unconfigured, while manual jobs can pass them
  explicitly in `payload`.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

from agent_memory.domain.enums import ErrorCategory
from agent_memory.infrastructure.backup.backup import run_backup
from agent_memory.infrastructure.backup.restore import run_restore
from agent_memory.observability.capability import CapabilityStatus
from agent_memory.workers.registry import HandlerRegistry, JobContext, JobError

#: Handler lease durations: backup/restore may run for extended periods (§12.3)
BACKUP_LEASE_SECONDS = 3600
RESTORE_VERIFY_LEASE_SECONDS = 3600


def register_handlers(registry: HandlerRegistry) -> None:
    """Register periodic backup and restore-drill handlers (`workers/registry` contract)."""
    from agent_memory.domain.enums import JobType

    registry.register(
        JobType.BACKUP, handle_backup, job_version=1, lease_seconds=BACKUP_LEASE_SECONDS
    )
    registry.register(
        JobType.RESTORE_VERIFY,
        handle_restore_verify,
        job_version=1,
        lease_seconds=RESTORE_VERIFY_LEASE_SECONDS,
    )


def handle_backup(ctx: JobContext) -> dict[str, Any]:
    """BACKUP: execute the consistent backup workflow (Design Spec §17.5)."""
    engine = ctx.services.get("engine")
    data_root = ctx.services.get("data_root")
    if engine is None or data_root is None:
        raise JobError(
            "backup requires services['engine'] and services['data_root']",
            category=ErrorCategory.PERMANENT,
        )
    pg_dump_cmd = str(ctx.payload.get("pg_dump_cmd") or "pg_dump")
    if shutil.which(pg_dump_cmd) is None:
        _mark_capability(
            ctx,
            "backup",
            CapabilityStatus.UNAVAILABLE,
            basis=f"pg_dump unavailable: {pg_dump_cmd}",
            degradation_path="Install PostgreSQL client tools and restart; backup jobs will skip",
        )
        return {"skipped": "pg_dump_unavailable", "pg_dump_cmd": pg_dump_cmd}

    output_root = ctx.payload.get("output_root")
    result = run_backup(
        engine=engine,
        data_root=Path(data_root),
        output_root=Path(output_root) if output_root else None,
        include_projection_content=bool(ctx.payload.get("include_projection_content", False)),
        config=ctx.services.get("config"),
        pg_dump_cmd=pg_dump_cmd,
        owner_id=f"job:{ctx.job_id}",
        clock=ctx.services.get("clock"),
    )
    return {
        "backup_dir": str(result.backup_dir),
        "watermark": result.watermark,
        "artifact_count": result.artifact_count,
        "dump_bytes": result.dump_bytes,
    }


def handle_restore_verify(ctx: JobContext) -> dict[str, Any]:
    """RESTORE_VERIFY: isolated restore drill (Design Spec §17.6).

    `payload` must provide `target_dsn` (isolated target DB); `backup_dir` defaults to the
    latest backup under `data_root`. Missing `target_dsn` returns `skipped` and marks the
    capability unavailable so periodic scheduling does not produce recurring failures.
    """
    data_root = ctx.services.get("data_root")
    target_dsn = ctx.payload.get("target_dsn")
    if not target_dsn:
        _mark_capability(
            ctx,
            "restore_verify",
            CapabilityStatus.UNAVAILABLE,
            basis="restore drill target DSN not configured (payload.target_dsn)",
            degradation_path="Configure an isolated target database and trigger a manual restore drill",
        )
        return {"skipped": "restore_target_not_configured"}

    backup_dir = ctx.payload.get("backup_dir")
    if not backup_dir:
        latest = _latest_backup_dir(data_root)
        if latest is None:
            return {"skipped": "no_backup_available"}
        backup_dir = str(latest)
    restore_data_root = ctx.payload.get("restore_data_root") or str(
        Path(data_root) / "restore_verify"
    )
    report = run_restore(
        backup_dir=Path(str(backup_dir)),
        target_dsn=str(target_dsn),
        restore_data_root=Path(str(restore_data_root)),
        admin_dsn=ctx.payload.get("admin_dsn"),
        create_database=bool(ctx.payload.get("create_database", True)),
        psql_cmd=str(ctx.payload.get("psql_cmd") or "psql"),
        clock=ctx.services.get("clock"),
    )
    if not report.success:
        raise JobError(
            "restore drill failed (Design Spec §17.6)",
            category=ErrorCategory.PERMANENT,
            detail={"failures": report.failures[:20]},
        )
    return report.to_dict()


def _latest_backup_dir(data_root: Any) -> Path | None:
    """Return the newest backup directory containing `manifest.json` under `data_root/backups`."""
    if data_root is None:
        return None
    backups_root = Path(data_root) / "backups"
    if not backups_root.is_dir():
        return None
    candidates = sorted(
        (path for path in backups_root.iterdir() if (path / "manifest.json").is_file()),
        key=lambda path: path.name,
    )
    return candidates[-1] if candidates else None


def _mark_capability(
    ctx: JobContext,
    name: str,
    status: CapabilityStatus,
    *,
    basis: str,
    degradation_path: str,
) -> None:
    """Record runtime degradation honestly in the capability registry (Design Spec §0.4)."""
    registry = ctx.services.get("capabilities")
    if registry is None:
        return
    try:
        registry.register(
            name,
            status,
            basis=basis,
            degradation_path=degradation_path,
        )
    except Exception:  # noqa: BLE001 - capability update failure must not break job semantics
        return


__all__ = [
    "handle_backup",
    "handle_restore_verify",
    "register_handlers",
]
