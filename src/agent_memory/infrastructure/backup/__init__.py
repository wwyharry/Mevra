"""Backup and restore: BackupManifest, consistent backup flow, and restore drills (Design Spec
§17.4-§17.6, §3.5, §6.13).

- `manifest.BackupManifest`: recoverable backup manifest (JSON + SHA-256 self-check, §17.4);
- `backup.run_backup`: nine-step consistent backup workflow (§17.5);
- `restore.run_restore`: isolated restore drill and restore report (§17.6).
"""

from __future__ import annotations

from agent_memory.infrastructure.backup.backup import (
    BACKUP_LOCK_NAME,
    BackupResult,
    prune_backups,
    run_backup,
)
from agent_memory.infrastructure.backup.manifest import (
    MANIFEST_FORMAT,
    ArtifactHashEntry,
    BackupManifest,
    DekStatusEntry,
    finalize_backup_files,
    verify_backup_dir,
    write_checksum_file,
)
from agent_memory.infrastructure.backup.restore import RestoreReport, count_objects, run_restore

__all__ = [
    "BACKUP_LOCK_NAME",
    "MANIFEST_FORMAT",
    "ArtifactHashEntry",
    "BackupManifest",
    "BackupResult",
    "DekStatusEntry",
    "RestoreReport",
    "count_objects",
    "finalize_backup_files",
    "prune_backups",
    "run_backup",
    "run_restore",
    "verify_backup_dir",
    "write_checksum_file",
]
