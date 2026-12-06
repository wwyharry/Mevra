"""Maintenance command: orphan artifact object sweep (Design Spec §7.6, §3.4, §17.2).

Scheduling (decoupled from BACKUP jobs, Design Spec §7.6): invoked periodically by
deployment cron/task scheduler via `agent-memory artifact-orphan-sweep`. The database
reference manifest is the source of truth, so re-running after a crash converges without
in-memory state.
"""

from __future__ import annotations

import json
from pathlib import Path

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from agent_memory.config import load_config
from agent_memory.deletion.orphans import sweep_orphan_artifacts
from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore


def sweep_orphans(
    *,
    data_root: Path | None = None,
    grace_seconds: int | None = None,
    dry_run: bool = False,
) -> int:
    """Run orphan sweep and print JSON report; return 1 if any deletion errors occurred (Design Spec §7.6)."""
    config = load_config()
    root = data_root if data_root is not None else config.resolved_data_root()
    effective_grace = (
        grace_seconds
        if grace_seconds is not None
        else int(config.artifact.orphan_grace_seconds)
    )
    engine = create_engine(config.database.dsn, pool_pre_ping=True)
    try:
        factory = sessionmaker(bind=engine, expire_on_commit=False, future=True)
        store = LocalArtifactStore(root)
        result = sweep_orphan_artifacts(
            session_factory=factory,
            artifact_store=store,
            data_root=root,
            grace_seconds=effective_grace,
            dry_run=dry_run,
        )
    finally:
        engine.dispose()
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    return 1 if result["errors"] else 0
