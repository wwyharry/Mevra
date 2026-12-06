"""Restore drill (Design Spec §17.6).

Restore steps (§17.6):
1. Prepare an isolated compatible PostgreSQL database and extensions (tests use a
   separate database on the same server);
2. Restore the database (`psql`; custom-format variants use `pg_restore`, see `deploy/backup/README.md`);
3. Restore artifacts (verify SHA-256 for every content object before placement);
4. Verify hashes, event watermark, and version chains;
5. Apply latest tombstones and deletion list; verify DEK destruction state (crypto-shredding
   prevents resurrection, §15.6);
6. Rebuild or verify projections — invokes `projection.rebuild` if present, otherwise
   verifies metadata and flags `requires_rebuild` (dependent capabilities stay closed
   until rebuild and verification finish, §17.4);
7. Run scope, replay, deletion, and retrieval samples before permitting local service reads.

The restore report (§17.6) includes at minimum: database object counts, max `event_seq`,
missing artifact count, applied tombstones count, projection rebuild status, and sample
retrieval results. Any missing raw material or future-information leak (rows beyond the
backup watermark) fails the restore drill.

Cross-platform constraint (§3.2): `psql` resolves via PATH with no platform branches.
"""

from __future__ import annotations

import importlib
import logging
import re
import subprocess
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.pool import NullPool

from agent_memory.domain.errors import (
    CapabilityUnavailableError,
    ContentDeletedError,
    ValidationError,
)
from agent_memory.domain.ports import Clock, KeyProvider
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.backup.backup import (
    BASE_SCHEMAS,
    DEFAULT_PG_TIMEOUT_SECONDS,
    PROJECTION_SCHEMA,
    pg_conninfo,
)
from agent_memory.infrastructure.backup.manifest import BackupManifest, verify_backup_dir
from agent_memory.platform import fs, paths

logger = logging.getLogger("agent_memory.restore")

#: Root prefix for content objects relative to the backup directory
_ARTIFACT_PREFIX = "artifacts"

#: Lowercase hex SHA-256 pattern
_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z")

#: Content-addressed storage key pattern (matches LocalArtifactStore, Design Spec §3.3)
_STORAGE_KEY_RE = re.compile(r"\Aobjects/([0-9a-f]{2})/([0-9a-f]{64})\Z")

#: Safe database/extension identifier regex (for CREATE DATABASE/EXTENSION injection defense)
_IDENT_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")

#: CJK text sampling regex (for auto-deriving sample retrieval queries)
_CJK_RE = re.compile(r"[\u4e00-\u9fff]{2,4}")


@dataclass(slots=True)
class RestoreReport:
    """Restore drill report (Design Spec §17.6).

    Covers counts, watermark, missing objects, tombstones, projection, and samples.
    """

    backup_dir: str
    target_database: str
    restored_at: str = ""
    object_counts: dict[str, int] = field(default_factory=dict)
    max_event_seq: int = 0
    event_watermark: int = 0
    artifacts_restored: int = 0
    artifact_missing_count: int = 0
    tombstones_applied: int = 0
    dek_check: dict[str, Any] = field(default_factory=dict)
    projection: dict[str, Any] = field(default_factory=dict)
    samples: dict[str, Any] = field(default_factory=dict)
    #: Warnings for missing non-payload-required extensions (degradation hint, not a restore failure)
    extension_warnings: list[str] = field(default_factory=list)
    future_leak_detected: bool = False
    failures: list[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        """Any failure (such as missing raw material or future-information leak) fails the restore (§17.6)."""
        return not self.failures

    def to_dict(self) -> dict[str, Any]:
        return {
            "backup_dir": self.backup_dir,
            "target_database": self.target_database,
            "restored_at": self.restored_at,
            "success": self.success,
            "object_counts": self.object_counts,
            "max_event_seq": self.max_event_seq,
            "event_watermark": self.event_watermark,
            "artifacts_restored": self.artifacts_restored,
            "artifact_missing_count": self.artifact_missing_count,
            "tombstones_applied": self.tombstones_applied,
            "dek_check": self.dek_check,
            "projection": self.projection,
            "samples": self.samples,
            "extension_warnings": list(self.extension_warnings),
            "future_leak_detected": self.future_leak_detected,
            "failures": list(self.failures),
        }


def run_restore(
    *,
    backup_dir: Path,
    target_dsn: str,
    restore_data_root: Path,
    admin_dsn: str | None = None,
    create_database: bool = True,
    key_provider_factory: Callable[[Path], KeyProvider] | None = None,
    sample_query: str | None = None,
    psql_cmd: str = "psql",
    pg_timeout_seconds: int = DEFAULT_PG_TIMEOUT_SECONDS,
    clock: Clock | None = None,
) -> RestoreReport:
    """Execute an isolated restore drill (Design Spec §17.6).

    :param backup_dir: Backup directory (`backups/<timestamp>/`).
    :param target_dsn: Target database DSN (isolated environment; tests use a sibling DB).
    :param restore_data_root: Data root for restored artifacts (Design Spec §17.1 layout).
    :param admin_dsn: Admin DSN for CREATE DATABASE (defaults to `postgres` DB);
        ignored if `create_database=False`.
    :param key_provider_factory: Factory for KeyProvider after restoring DEK state (§15.6);
        omitting it when the manifest has DEK entries fails verification.
    :param sample_query: Sample retrieval query term; auto-derived from restored data if omitted.
    """
    clock = clock if clock is not None else SystemClock()
    backup_dir = Path(backup_dir)
    restore_data_root = Path(restore_data_root)
    target_url = make_url(_normalize_dsn(target_dsn))
    report = RestoreReport(
        backup_dir=str(backup_dir),
        target_database=str(target_url.database or ""),
        restored_at=clock.now().isoformat(),
    )

    # Step 0: manifest self-check + all payload file digests (abort immediately on tampering)
    manifest = verify_backup_dir(backup_dir)

    # Step 1: prepare isolated environment (target DB + extensions, Design Spec §17.6)
    if create_database:
        _create_database(admin_dsn, target_dsn, str(target_url.database or ""))

    target_engine = create_engine(
        _normalize_dsn(target_dsn), poolclass=NullPool, future=True
    )
    try:
        _create_extensions(target_engine, manifest, report)
        if report.failures:
            return report

        # Step 2: restore database via psql (ON_ERROR_STOP aborts on first error)
        _restore_database(target_dsn, backup_dir / "dump.sql", psql_cmd, pg_timeout_seconds, report)

        # Step 3: restore artifacts (verifying SHA-256 for each) + DEK state files
        _restore_artifacts(backup_dir, restore_data_root, manifest, report)
        _restore_dek_state(backup_dir, restore_data_root)

        # Step 4: verify hashes, event watermark, and version chains
        _verify_database(target_engine, manifest, report)

        # Step 5: apply tombstones/deletion list and verify DEK destruction state
        report.tombstones_applied = _apply_tombstones(
            target_engine, restore_data_root, manifest, report
        )
        _check_dek_status(manifest, restore_data_root, key_provider_factory, report)

        # Step 6: rebuild or verify projections
        _handle_projection(target_engine, restore_data_root, manifest, report)

        # Step 7: run scope, replay, deletion, and retrieval samples
        _run_samples(target_engine, manifest, sample_query, report)
    finally:
        target_engine.dispose()

    if not report.success:
        logger.warning("restore drill FAILED: %s", report.failures)
    else:
        logger.info(
            "restore drill ok: max_event_seq=%s tombstones_applied=%s",
            report.max_event_seq,
            report.tombstones_applied,
        )
    return report


# --------------------------------------------------------------------------- #
# Step 1: isolated environment preparation
# --------------------------------------------------------------------------- #
def _create_database(admin_dsn: str | None, target_dsn: str, dbname: str) -> None:
    """Create the target database (identifier allowlist prevents SQL injection)."""
    if not dbname or _IDENT_RE.fullmatch(dbname) is None:
        raise ValidationError(
            "target database name is empty or contains illegal characters",
            context={"database": dbname},
        )
    if admin_dsn is None:
        admin_url = make_url(_normalize_dsn(target_dsn)).set(database="postgres")
        admin_dsn = admin_url.render_as_string(hide_password=False)
    admin_engine = create_engine(
        _normalize_dsn(admin_dsn), poolclass=NullPool, future=True
    )
    try:
        with admin_engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            conn.execute(text(f'CREATE DATABASE "{dbname}"'))
    finally:
        admin_engine.dispose()


def _create_extensions(
    target_engine: Engine, manifest: BackupManifest, report: RestoreReport
) -> None:
    """Create extensions from manifest (Design Spec §17.6: compatible PostgreSQL & extensions).

    Missing payload-required extensions (`required_by_payload`) fail the restore; missing
    optional extensions used only by excluded projection content (e.g., pgvector) are
    recorded in `extension_warnings` for preparation before projection rebuild (§17.4).
    """
    for ext in manifest.extensions:
        name = str(ext.get("name", ""))
        if name in ("plpgsql", ""):  # plpgsql is a default built-in extension
            continue
        if _IDENT_RE.fullmatch(name) is None:
            report.failures.append(f"invalid extension name: {name}")
            continue
        required = bool(ext.get("required_by_payload", True))
        try:
            with target_engine.begin() as conn:
                conn.execute(text(f'CREATE EXTENSION IF NOT EXISTS "{name}"'))
        except Exception as exc:
            if required:
                report.failures.append(f"failed to create payload-required extension: {name} ({exc})")
            else:
                report.extension_warnings.append(f"optional extension not created: {name} ({exc})")
            continue
        # Verify presence after CREATE EXTENSION (IF NOT EXISTS alone does not verify installation, §17.4)
        with target_engine.connect() as conn:
            present = conn.execute(
                text("SELECT 1 FROM pg_extension WHERE extname = :name"), {"name": name}
            ).first()
        if present is None:
            if required:
                report.failures.append(f"payload-required extension missing: {name}")
            else:
                report.extension_warnings.append(f"optional extension missing: {name}")


# --------------------------------------------------------------------------- #
# Step 2: database restore
# --------------------------------------------------------------------------- #
def _restore_database(
    target_dsn: str, dump_path: Path, psql_cmd: str, timeout_seconds: int, report: RestoreReport
) -> None:
    if not dump_path.is_file():
        report.failures.append("missing raw material: dump.sql does not exist")
        return
    conninfo, env = pg_conninfo(target_dsn)
    args = [
        psql_cmd,
        f"--dbname={conninfo}",
        "--no-psqlrc",
        "--set",
        "ON_ERROR_STOP=1",
        "--set",
        "QUIET=1",
        "--file",
        str(dump_path),
    ]
    try:
        proc = subprocess.run(
            args,
            capture_output=True,
            env=env,
            timeout=timeout_seconds,
            check=False,
        )
    except FileNotFoundError as exc:
        raise CapabilityUnavailableError(
            "psql not found in PATH (Design Spec §17.6: commands resolve via PATH, no hardcoded paths)",
            context={"cmd": psql_cmd},
        ) from exc
    except subprocess.TimeoutExpired:
        report.failures.append(f"psql restore timed out ({timeout_seconds}s)")
        return
    if proc.returncode != 0:
        stderr = proc.stderr.decode("utf-8", errors="replace")
        report.failures.append(f"psql restore failed (rc={proc.returncode}): {stderr[-500:]}")


# --------------------------------------------------------------------------- #
# Step 3: restore artifacts and DEK state files
# --------------------------------------------------------------------------- #
def _restore_artifacts(
    backup_dir: Path, restore_data_root: Path, manifest: BackupManifest, report: RestoreReport
) -> None:
    """Restore content objects with per-file SHA-256 verification (§3.4; missing raw material fails §17.6)."""
    layout = paths.ensure_data_layout(restore_data_root)
    artifacts_dir = layout["artifacts_objects"].parent  # artifacts/ root: storage keys join relative to it
    for entry in manifest.artifact_hashes:
        rel = f"{_ARTIFACT_PREFIX}/{entry.storage_key}"
        src = backup_dir.joinpath(*rel.split("/"))
        dst = artifacts_dir.joinpath(*entry.storage_key.split("/"))
        if not src.is_file():
            report.artifact_missing_count += 1
            report.failures.append(f"missing raw material: {rel} not found in backup")
            continue
        data = fs.read_verified(src)
        actual = fs.sha256_bytes(data)
        if actual != entry.sha256:
            report.failures.append(
                f"Artifact hash mismatch: {rel} (expected {entry.sha256}, actual {actual})"
            )
            continue
        dst.parent.mkdir(parents=True, exist_ok=True)
        fs.write_bytes_atomic(dst, data)
        report.artifacts_restored += 1


def _restore_dek_state(backup_dir: Path, restore_data_root: Path) -> None:
    """Restore DEK status manifest and wrapped DEK ciphertexts (KEK is never in backups, §15.6)."""
    layout = paths.ensure_data_layout(restore_data_root)
    src_manifest = backup_dir / "deks.json"
    if src_manifest.is_file():
        fs.write_bytes_atomic(layout["manifests"] / "deks.json", fs.read_verified(src_manifest))
    src_deks = backup_dir / "secrets" / "deks"
    if src_deks.is_dir():
        dst_dir = layout["secrets"] / "deks"
        dst_dir.mkdir(parents=True, exist_ok=True)
        for wrapped in sorted(src_deks.glob("*.wrapped")):
            fs.write_bytes_atomic(dst_dir / wrapped.name, fs.read_verified(wrapped))


# --------------------------------------------------------------------------- #
# Step 4: verify event watermark and version chains
# --------------------------------------------------------------------------- #
def _verify_database(
    target_engine: Engine, manifest: BackupManifest, report: RestoreReport
) -> None:
    schemas = _counted_schemas()
    report.object_counts = count_objects(target_engine, schemas)
    with target_engine.connect() as conn:
        report.max_event_seq = int(
            conn.execute(
                text("SELECT COALESCE(MAX(event_seq), 0) FROM core.domain_events")
            ).scalar()
        )
        report.event_watermark = manifest.event_watermark
        if report.max_event_seq != manifest.event_watermark:
            report.failures.append(
                f"event watermark mismatch: restored max(event_seq)={report.max_event_seq} "
                f"!= backup watermark {manifest.event_watermark}"
            )
        # Version chain integrity check (Design Spec §17.6, §6.5/§6.6 predecessor chains)
        broken = int(
            conn.execute(
                text(
                    "SELECT count(*) FROM core.claim_versions cv"
                    " LEFT JOIN core.claim_versions prev"
                    "   ON prev.claim_version_id = cv.based_on_version_id"
                    " WHERE cv.based_on_version_id IS NOT NULL"
                    "   AND (prev.claim_version_id IS NULL OR prev.claim_id != cv.claim_id"
                    "        OR prev.version_no != cv.version_no - 1)"
                )
            ).scalar()
        )
        if broken:
            report.failures.append(f"broken claim version chain: {broken} unresolvable predecessors")
        broken_belief = int(
            conn.execute(
                text(
                    "SELECT count(*) FROM core.belief_revisions br"
                    " LEFT JOIN core.belief_revisions prev"
                    "   ON prev.belief_revision_id = br.previous_revision_id"
                    " WHERE br.previous_revision_id IS NOT NULL"
                    "   AND (prev.belief_revision_id IS NULL OR prev.claim_id != br.claim_id"
                    "        OR prev.scope_id != br.scope_id)"
                )
            ).scalar()
        )
        if broken_belief:
            report.failures.append(
                f"broken belief revision chain: {broken_belief} unresolvable predecessors"
            )
        # Schema version verification
        restored_schema = conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
        if restored_schema is None or str(restored_schema) != manifest.schema_version:
            report.failures.append(
                f"schema version mismatch: restored {restored_schema} != manifest {manifest.schema_version}"
            )
        # Future-information leak check: no event_seq may exceed the backup watermark (§17.6)
        leaks = _future_leaks(conn, schemas, manifest.event_watermark)
        if leaks:
            report.future_leak_detected = True
            report.failures.append(
                f"future-information leak: {len(leaks)} tables contain rows past watermark: {leaks[:5]}"
            )


def _future_leaks(conn: Any, schemas: tuple[str, ...], watermark: int) -> list[str]:
    """Scan all `event_seq`/`created_event_seq` columns; anything beyond watermark is a future leak."""
    schema_list = ", ".join(f"'{s}'" for s in schemas)
    cols = conn.execute(
        text(
            "SELECT table_schema, table_name, column_name FROM information_schema.columns"
            f" WHERE table_schema IN ({schema_list})"
            "   AND column_name IN ('event_seq', 'created_event_seq')"
            " ORDER BY table_schema, table_name"
        )
    ).all()
    leaks: list[str] = []
    for sch, tbl, col in cols:
        high = conn.execute(text(f'SELECT MAX("{col}") FROM "{sch}"."{tbl}"')).scalar()
        if high is not None and int(high) > watermark:
            leaks.append(f"{sch}.{tbl}.{col}={int(high)}")
    return leaks


# --------------------------------------------------------------------------- #
# Step 5: tombstone application and DEK destruction verification
# --------------------------------------------------------------------------- #
def _apply_tombstones(
    target_engine: Engine, restore_data_root: Path, manifest: BackupManifest, report: RestoreReport
) -> int:
    """Apply latest tombstones and deletion list (§17.6) so deleted content never revives.

    - Content-addressable targets: if the object still exists under restore_data_root and
      is unreferenced, delete it; if still referenced, record a content-revival failure;
    - Non-object targets: DB rows were already deleted in the snapshot; counted as applied.
    Returns the number of applied tombstones.
    """
    layout = paths.ensure_data_layout(restore_data_root)
    artifacts_dir = layout["artifacts_objects"].parent
    applied = 0

    targets: list[tuple[str, str]] = []  # (source label, token)
    for tomb in manifest.tombstones:
        tid = tomb.get("tombstone_id", "?")
        targets.append((f"tombstone:{tid}", str(tomb.get("target_token", ""))))
    for item in _iter_deletion_items(manifest):
        iid = item.get("deletion_item_id", "?")
        targets.append((f"deletion_item:{iid}", str(item.get("target_token", ""))))
        loc = item.get("storage_location")
        if isinstance(loc, str) and loc:
            targets.append((f"deletion_item_loc:{iid}", loc))

    with target_engine.connect() as conn:
        for label, token in targets:
            sha = _token_sha256(token)
            if sha is None:
                continue  # Non-object target: no physical file; DB rows already removed in snapshot
            obj_path = artifacts_dir.joinpath(*f"objects/{sha[:2]}/{sha}".split("/"))
            referenced = conn.execute(
                text("SELECT 1 FROM core.artifacts WHERE sha256 = :sha LIMIT 1"), {"sha": sha}
            ).first()
            revived = f"Tombstone target still referenced (content revived): {label} token={token}"
            if obj_path.is_file():
                if referenced is not None:
                    report.failures.append(revived)
                    continue
                # Bind current path via default arg (B023) so retries never capture next iteration's path
                fs.retry_on_handle_occupied(
                    lambda p=obj_path: p.unlink(missing_ok=True)  # type: ignore[misc]
                )
                applied += 1
            else:
                if referenced is not None:
                    report.failures.append(revived)
                else:
                    applied += 1  # Confirmed absent (not revived), count as applied
    return applied


def _iter_deletion_items(manifest: BackupManifest) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for req in manifest.deletion_list:
        for item in req.get("items", []):
            items.append(item)
        if "target_token" in req:  # Orphaned item (flat shape from backup._collect_deletion_list)
            items.append(req)
    return items


def _token_sha256(token: str) -> str | None:
    """Resolve a tombstone/deletion token to a content SHA-256, or None if not object-addressed."""
    token = token.strip()
    if _SHA256_RE.fullmatch(token) is not None:
        return token
    m = _STORAGE_KEY_RE.fullmatch(token)
    if m is not None and m.group(1) == m.group(2)[:2]:
        return m.group(2)
    return None


def _check_dek_status(
    manifest: BackupManifest,
    restore_data_root: Path,
    key_provider_factory: Callable[[Path], KeyProvider] | None,
    report: RestoreReport,
) -> None:
    """Verify DEK destruction state (§17.6, §15.6): destroyed DEKs must remain unusable."""
    report.dek_check = {"checked": 0, "mismatches": [], "skipped": False}
    if not manifest.dek_status:
        report.dek_check["skipped"] = True
        return
    if key_provider_factory is None:
        report.failures.append(
            "cannot verify DEK destruction state: manifest contains DEK entries "
            "but no KeyProvider was supplied (§17.6)"
        )
        return
    provider = key_provider_factory(Path(restore_data_root))
    mismatches: list[str] = []
    for entry in manifest.dek_status:
        expected_destroyed = entry.status == "destroyed"
        actual_destroyed = provider.dek_destroyed(entry.scope_id)
        report.dek_check["checked"] += 1
        if actual_destroyed != expected_destroyed:
            actual_label = "destroyed" if actual_destroyed else "active"
            mismatches.append(
                f"scope={entry.scope_id} manifest={entry.status} restored={actual_label}"
            )
            continue
        if expected_destroyed:
            # Verify destroyed path: accessing a destroyed DEK must be rejected (no resurrection)
            try:
                provider.get_or_create_dek(entry.scope_id)
            except ContentDeletedError:
                pass
            except Exception as exc:
                mismatches.append(f"scope={entry.scope_id} destruction check error: {exc}")
            else:
                mismatches.append(f"scope={entry.scope_id} destroyed DEK is still accessible (revived)")
    report.dek_check["mismatches"] = mismatches
    if mismatches:
        report.failures.append(f"DEK destruction state verification failed: {mismatches[:5]}")


# --------------------------------------------------------------------------- #
# Step 6: projection rebuild or verification
# --------------------------------------------------------------------------- #
def _handle_projection(
    target_engine: Engine,
    restore_data_root: Path,
    manifest: BackupManifest,
    report: RestoreReport,
) -> None:
    """Rebuild or verify projections (Design Spec §17.6).

    Invokes `projection.rebuild` if present; otherwise verifies projection metadata and
    marks `requires_rebuild` so dependent capabilities stay disabled until rebuilt (§17.4).
    """
    rebuild = _try_load_projection_rebuild()
    checkpoints = 0
    with target_engine.connect() as conn:
        row = conn.execute(text("SELECT count(*) FROM ops.projection_checkpoints")).scalar()
        checkpoints = int(row or 0)
    if rebuild is not None and manifest.requires_rebuild:
        try:
            rebuild(target_engine, Path(restore_data_root))
            report.projection = {
                "performed": True,
                "requires_rebuild": False,
                "checkpoints": checkpoints,
            }
            return
        except Exception as exc:
            report.projection = {
                "performed": False,
                "requires_rebuild": True,
                "checkpoints": checkpoints,
                "detail": f"projection.rebuild failed: {exc}",
            }
            report.failures.append(f"projection rebuild failed: {exc}")
            return
    report.projection = {
        "performed": False,
        "requires_rebuild": manifest.requires_rebuild,
        "checkpoints": checkpoints,
        "detail": (
            (
                "projection.rebuild interface not found "
                "(Design Spec §17.6: verified and flagged requires_rebuild)"
            )
            if rebuild is None
            else "backup already contains projection content; rebuild skipped"
        ),
    }


def _try_load_projection_rebuild() -> Callable[..., Any] | None:
    """Attempt to import `projection.rebuild` (§17.6); returns None if absent.

    Becomes active once the projection module (§9.x) is installed; otherwise falls back
    to metadata verification + `requires_rebuild`.
    """
    for module_name in (
        "agent_memory.infrastructure.projection.rebuild",
        "agent_memory.projection.rebuild",
    ):
        try:
            module = importlib.import_module(module_name)
        except ImportError:
            continue
        fn = getattr(module, "rebuild_projections", None) or getattr(module, "rebuild", None)
        if callable(fn):
            return fn
    return None


# --------------------------------------------------------------------------- #
# Step 7: sample checks (Design Spec §17.6: scope, replay, deletion, retrieval)
# --------------------------------------------------------------------------- #
def _run_samples(
    target_engine: Engine, manifest: BackupManifest, sample_query: str | None, report: RestoreReport
) -> None:
    with target_engine.connect() as conn:
        scopes = conn.execute(text("SELECT name FROM core.scopes ORDER BY name LIMIT 5")).all()
        report.samples["scope"] = {
            "count": _count(conn, "core.scopes"),
            "names": [str(r[0]) for r in scopes],
        }

        # Replay sample: event ledger total order is readable (gaps permitted, Design Spec §6.7)
        report.samples["replay"] = {
            "events": _count(conn, "core.domain_events"),
            "max_event_seq": report.max_event_seq,
            "claim_versions": _count(conn, "core.claim_versions"),
        }

        # Deletion sample: tombstones exist and targets were not revived (checked in step 5)
        report.samples["deletion"] = {
            "tombstones": _count(conn, "core.tombstones"),
            "deleted_targets_absent": not any("content revived" in f for f in report.failures),
        }

        # Retrieval sample: substring lookup over claim_versions content (§17.6)
        query = sample_query if sample_query else _derive_query(conn)
        hits = 0
        if query:
            hits = int(
                conn.execute(
                    text("SELECT count(*) FROM core.claim_versions WHERE content_text LIKE :q"),
                    {"q": f"%{query}%"},
                ).scalar()
            )
        report.samples["retrieval"] = {"query": query, "hits": hits}


def _count(conn: Any, table: str) -> int:
    return int(conn.execute(text(f"SELECT count(*) FROM {table}")).scalar())


def _derive_query(conn: Any) -> str:
    """Derive a sample CJK retrieval query from the most recent claim version text."""
    row = conn.execute(
        text("SELECT content_text FROM core.claim_versions ORDER BY recorded_at DESC LIMIT 1")
    ).first()
    if row is None or not row[0]:
        return ""
    m = _CJK_RE.search(str(row[0]))
    return m.group(0) if m is not None else ""


# --------------------------------------------------------------------------- #
# Utilities
# --------------------------------------------------------------------------- #
def count_objects(engine: Engine, schemas: tuple[str, ...] | None = None) -> dict[str, int]:
    """Count rows across all business tables (for restore report & test reconciliation)."""
    schemas = schemas if schemas is not None else _counted_schemas()
    schema_list = ", ".join(f"'{s}'" for s in schemas)
    counts: dict[str, int] = {}
    with engine.connect() as conn:
        tables = conn.execute(
            text(
                "SELECT table_schema, table_name FROM information_schema.tables"
                f" WHERE table_type = 'BASE TABLE' AND table_schema IN ({schema_list})"
                " ORDER BY table_schema, table_name"
            )
        ).all()
        for sch, tbl in tables:
            counts[f"{sch}.{tbl}"] = _count(conn, f'"{sch}"."{tbl}"')
    return counts


def _counted_schemas() -> tuple[str, ...]:
    return (*BASE_SCHEMAS, PROJECTION_SCHEMA)


def _normalize_dsn(dsn: str) -> str:
    """Normalize psycopg3 driver prefix (consistent with migrations/env.py)."""
    if dsn.startswith("postgresql://"):
        return "postgresql+psycopg://" + dsn[len("postgresql://") :]
    return dsn


def drop_restore_database(admin_dsn: str, dbname: str) -> None:
    """Teardown helper: terminate remaining connections and drop the isolated restore DB."""
    if _IDENT_RE.fullmatch(dbname or "") is None:
        raise ValidationError(
            "database name is empty or contains illegal characters", context={"database": dbname}
        )
    admin_engine = create_engine(_normalize_dsn(admin_dsn), poolclass=NullPool, future=True)
    try:
        with admin_engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                    " WHERE datname = :name AND pid <> pg_backend_pid()"
                ),
                {"name": dbname},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{dbname}"'))
    finally:
        admin_engine.dispose()


def new_restore_database_name(prefix: str = "agent_memory_restore_test") -> str:
    """Generate a unique restore database name to prevent concurrent drill collisions."""
    return f"{prefix}_{uuid.uuid4().hex[:8]}"
