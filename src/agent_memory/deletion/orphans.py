"""Orphan Artifact object cleanup (Design Spec §7.6, §3.4, §17.2).

Unified workflow (Design Spec §3.4: crash recovery relies on database reference inventory +
file hash verification + orphan cleanup):

1. Database reference inventory: live set of `core.artifacts.storage_key` values (the
   cleared placeholder `deleted` does not count as a reference);
2. File hash verification: each object filename must equal the SHA-256 of its actual
   content; mismatched files are never deleted and are only reported (disk corruption or
   tampering requires manual intervention rather than silent orphan removal);
3. Grace period: files whose mtime is newer than `config.artifact.orphan_grace_seconds`
   are skipped to avoid deleting objects that have been staged on disk before their
   canonical DB transaction commits (Design Spec §7.6);
4. Deletion: `ArtifactStore.delete` (with internal handle-lock retry, Design Spec §3.4)
   is invoked only for objects that are unreferenced, past the grace period, and hash-valid.

This function is decoupled from BACKUP jobs (Design Spec §7.6 prohibits coupling with
backup scans) and is invoked via the CLI `agent-memory artifact-orphan-sweep` (scheduled
externally via cron/task scheduler), without adding a new JobType so the `domain.enums`
contract remains stable.
"""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.deletion.propagation import DELETED_STORAGE_KEY
from agent_memory.domain.ports import ArtifactStore
from agent_memory.infrastructure.db.models_core import Artifact
from agent_memory.platform import paths

#: Storage key format (mirrors artifact_store to prevent path traversal; Design Spec §3.3)
_OBJECT_KEY_RE = re.compile(r"\Aobjects/([0-9a-f]{2})/([0-9a-f]{64})\Z")

#: Streaming hash chunk size (1 MiB; avoids loading entire files into memory)
_HASH_CHUNK = 1024 * 1024

#: Maximum number of itemized entries included in the report (prevents oversized reports)
_MAX_REPORTED = 100


def _sha256_file(path: Path) -> str:
    """Compute file SHA-256 via streaming reads without buffering entire large objects."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(_HASH_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def _referenced_storage_keys(session_factory: sessionmaker[Session]) -> set[str]:
    """Return the database reference inventory of live Artifact storage keys (Design Spec §7.6)."""
    with session_factory() as session:
        rows = session.execute(
            select(Artifact.storage_key).where(
                Artifact.storage_key != DELETED_STORAGE_KEY,
                Artifact.storage_key != "",
            )
        ).scalars()
        return {str(key) for key in rows}


def sweep_orphan_artifacts(
    *,
    session_factory: sessionmaker[Session],
    artifact_store: ArtifactStore,
    data_root: Path,
    grace_seconds: int,
    now: datetime | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Sweep physical Artifact objects with no database references (Design Spec §7.6, §3.4).

    When `dry_run=True`, counts only without deleting. Files with hash mismatches, invalid
    keys, or within the grace period are always retained and reported.
    """
    if grace_seconds < 0:
        raise ValueError("grace_seconds must be non-negative")
    current = now if now is not None else datetime.now(UTC)
    objects_dir = paths.ensure_data_layout(data_root)["artifacts_objects"]
    referenced = _referenced_storage_keys(session_factory)

    deleted: list[str] = []
    would_delete: list[str] = []
    retained_grace: list[str] = []
    hash_mismatch: list[str] = []
    invalid_keys: list[str] = []
    errors: list[dict[str, str]] = []
    total_files = 0

    if objects_dir.is_dir():
        for prefix_dir in sorted(objects_dir.iterdir()):
            if not prefix_dir.is_dir():
                continue
            for file_path in sorted(prefix_dir.iterdir()):
                if not file_path.is_file():
                    continue
                total_files += 1
                key = f"objects/{prefix_dir.name}/{file_path.name}"
                match = _OBJECT_KEY_RE.fullmatch(key)
                if match is None or match.group(1) != match.group(2)[:2]:
                    invalid_keys.append(key)
                    continue
                if key in referenced:
                    continue
                age_seconds = current.timestamp() - file_path.stat().st_mtime
                if age_seconds < grace_seconds:
                    retained_grace.append(key)
                    continue
                # File hash verification (Design Spec §3.4): never delete on mismatch, report only.
                if _sha256_file(file_path) != match.group(2):
                    hash_mismatch.append(key)
                    continue
                if dry_run:
                    would_delete.append(key)
                    continue
                try:
                    artifact_store.delete(key)
                except Exception as exc:  # noqa: BLE001 - single file failure must not block cleanup
                    errors.append({"key": key, "error": f"{type(exc).__name__}: {exc}"})
                    continue
                deleted.append(key)

    return {
        "objects_dir": str(objects_dir),
        "grace_seconds": grace_seconds,
        "dry_run": dry_run,
        "total_files": total_files,
        "referenced": len(referenced),
        "deleted": len(deleted),
        "would_delete": len(would_delete),
        "retained_by_grace": len(retained_grace),
        "hash_mismatch": len(hash_mismatch),
        "invalid_keys": len(invalid_keys),
        "errors": errors[:_MAX_REPORTED],
        "deleted_keys": deleted[:_MAX_REPORTED],
        "would_delete_keys": would_delete[:_MAX_REPORTED],
        "retained_by_grace_keys": retained_grace[:_MAX_REPORTED],
        "hash_mismatch_keys": hash_mismatch[:_MAX_REPORTED],
        "invalid_key_samples": invalid_keys[:_MAX_REPORTED],
    }


__all__ = ["sweep_orphan_artifacts"]
