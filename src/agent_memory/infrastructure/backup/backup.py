"""Consistent backup workflow (Design Spec §17.5, nine steps).

1. Acquire the backup maintenance lock (`ops.maintenance_locks`, Design Spec §3.5) without
   blocking canonical writes — the maintenance lock only coordinates maintenance jobs,
   while canonical writes use the single-writer advisory lock (ADR-004);
2. Record the backup starting watermark and perform a consistent logical dump — export a
   PostgreSQL snapshot (`pg_export_snapshot`) inside a REPEATABLE READ transaction so the
   watermark, artifact reference list, and `pg_dump --snapshot` all read from the exact
   same snapshot (§17.5 steps 2/3/5);
3. Export the artifact reference list from that database snapshot;
4. Copy immutable content objects from the reference list and verify SHA-256 for each
   (streaming copy outside transactions, Design Spec §7.1);
5. Record the max committed watermark and schema info (Alembic version + server version);
6. Generate `BackupManifest` including extensions, app version, and algorithm versions (§17.4);
7. Compute checksums and verify backup readability (`SHA256SUMS.json` + dump header);
8. Encrypt and transfer to off-site/off-media storage per retention policy — output lands
   in `backups/<timestamp>/`; off-media copy is handled by operations (`deploy/backup/README.md`);
9. Periodically run real isolated restore drills (`restore.run_restore`, §17.6) rather than
   merely checking file existence.

Because artifact files are written before DB commit, unreferenced files created after the
DB snapshot are excluded from the backup set; recovery uses the snapshot reference list (§17.5).

Cross-platform constraint (§3.2/§3.9): `pg_dump` is resolved via PATH with no hardcoded paths.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import URL, Engine, make_url

from agent_memory.config import AppConfig
from agent_memory.domain.errors import (
    CapabilityUnavailableError,
    InvariantViolationError,
    ResourceNotFoundError,
    ValidationError,
)
from agent_memory.domain.ports import Clock
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.backup.manifest import (
    MANIFEST_FILENAME,
    ArtifactHashEntry,
    BackupManifest,
    DekStatusEntry,
    finalize_backup_files,
    verify_backup_dir,
    write_checksum_file,
)
from agent_memory.infrastructure.db.maintenance_lock import LockHandle, MaintenanceLock
from agent_memory.platform import fs, paths

logger = logging.getLogger("agent_memory.backup")

#: Backup maintenance lock name (Design Spec §3.5, §6.13 ops.maintenance_locks)
BACKUP_LOCK_NAME = "backup"

#: Default maintenance lock TTL (seconds); renewed between backup stages
DEFAULT_LOCK_TTL_SECONDS = 600

#: Default pg_dump / psql timeout (seconds)
DEFAULT_PG_TIMEOUT_SECONDS = 1800

#: Streaming copy chunk size (1 MiB)
_CHUNK_BYTES = 1024 * 1024

#: Core business schemas always included in backups (Design Spec §17.4)
BASE_SCHEMAS = ("core", "evolution", "ops", "evaluation")

#: Projection payload schema (optional; excluding it sets requires_rebuild=true)
PROJECTION_SCHEMA = "projection"

#: Runtime mutex tables excluded from backup data (restored DB must not carry live locks)
_EXCLUDE_TABLE_DATA = ("ops.maintenance_locks",)


def pg_conninfo(dsn: str) -> tuple[str, dict[str, str]]:
    """Convert SQLAlchemy/URL DSN to pg CLI conninfo + environment.

    Passes password via `PGPASSWORD` env var instead of CLI arguments (Design Spec §18.1);
    strips driver suffix (`+psycopg`) to standard `postgresql://`.
    """
    url: URL = make_url(_normalize_dsn(dsn))
    env = dict(os.environ)
    if url.password:
        env["PGPASSWORD"] = url.password
    clean = url.set(password=None, drivername="postgresql")
    return clean.render_as_string(hide_password=False), env


def _normalize_dsn(dsn: str) -> str:
    """Normalize psycopg3 driver prefix (consistent with migrations/env.py)."""
    if dsn.startswith("postgresql://"):
        return "postgresql+psycopg://" + dsn[len("postgresql://") :]
    return dsn


def _resolve_app_version() -> str:
    """Resolve application version (Design Spec §17.4): package metadata or fallback."""
    from importlib.metadata import PackageNotFoundError, version

    try:
        return version("agent-memory")
    except PackageNotFoundError:
        return "0+unknown"


@dataclass(frozen=True, slots=True)
class BackupResult:
    """Minimal operator-facing backup summary."""

    backup_dir: Path
    manifest: BackupManifest
    watermark: int
    artifact_count: int
    dump_bytes: int


def run_backup(
    *,
    engine: Engine,
    data_root: Path,
    output_root: Path | None = None,
    app_version: str | None = None,
    include_projection_content: bool = False,
    config: AppConfig | None = None,
    pg_dump_cmd: str = "pg_dump",
    owner_id: str | None = None,
    lock_ttl_seconds: int = DEFAULT_LOCK_TTL_SECONDS,
    pg_timeout_seconds: int = DEFAULT_PG_TIMEOUT_SECONDS,
    clock: Clock | None = None,
) -> BackupResult:
    """Execute the consistent backup workflow (Design Spec §17.5).

    :param engine: Source DB engine (short txns + snapshot txn without external calls, INV-016).
    :param data_root: Data root directory (Design Spec §17.1 layout; source of artifacts & DEKs).
    :param output_root: Backup destination root; defaults to `<data_root>/backups`.
    :param include_projection_content: Whether to include projection payloads
        (sets requires_rebuild if False).
    :param config: Optional AppConfig for recording model/embedding backend identities (§17.4).
    """
    clock = clock if clock is not None else SystemClock()
    data_root = Path(data_root)
    layout = paths.ensure_data_layout(data_root)
    backups_root = Path(output_root) if output_root is not None else layout["backups"]
    backups_root.mkdir(parents=True, exist_ok=True)
    owner = owner_id if owner_id is not None else f"backup-{uuid.uuid4().hex}"
    now = clock.now()
    stamp = now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    backup_dir = backups_root / stamp

    lock = _BackupLock(engine, owner=owner, ttl_seconds=lock_ttl_seconds)
    lock.acquire()
    try:
        return _run_locked_backup(
            engine=engine,
            data_root=data_root,
            backup_dir=backup_dir,
            now=now,
            app_version=app_version,
            include_projection_content=include_projection_content,
            config=config,
            pg_dump_cmd=pg_dump_cmd,
            pg_timeout_seconds=pg_timeout_seconds,
            clock=clock,
            lock=lock,
        )
    finally:
        lock.release()


# --------------------------------------------------------------------------- #
# Workflow body
# --------------------------------------------------------------------------- #
def _run_locked_backup(
    *,
    engine: Engine,
    data_root: Path,
    backup_dir: Path,
    now: datetime,
    app_version: str | None,
    include_projection_content: bool,
    config: AppConfig | None,
    pg_dump_cmd: str,
    pg_timeout_seconds: int,
    clock: Clock,
    lock: _BackupLock,
) -> BackupResult:
    backup_dir.mkdir(parents=True, exist_ok=False)

    # Steps 2/3/5: snapshot txn records watermark, refs, and metadata, and runs pg_dump on same snapshot
    snapshot = _dump_and_collect(
        engine=engine,
        backup_dir=backup_dir,
        include_projection_content=include_projection_content,
        pg_dump_cmd=pg_dump_cmd,
        pg_timeout_seconds=pg_timeout_seconds,
    )
    lock.renew()

    # Step 4: copy immutable content objects and verify SHA-256 (outside txn)
    artifact_hashes = _copy_artifacts(data_root, backup_dir, snapshot["artifact_rows"])
    lock.renew()

    # DEK status list (§17.4: which are destroyed) and wrapped DEK copies (KEK excluded, §15.6)
    dek_status, dek_manifest_existed = _copy_dek_state(data_root, backup_dir)

    # Step 6: build BackupManifest (extensions, app version, algorithm identities)
    manifest = BackupManifest(
        created_at=now.isoformat(),
        app_version=app_version if app_version is not None else _resolve_app_version(),
        schema_version=snapshot["schema_version"],
        db_server_version=snapshot["db_server_version"],
        extensions=snapshot["extensions"],
        event_watermark=snapshot["watermark"],
        ledger_checkpoint=snapshot["ledger_checkpoint"],
        artifact_hashes=artifact_hashes,
        algorithm_identities=_collect_algorithm_identities(snapshot["projection_rows"], config),
        projection_versions=_collect_projection_versions(snapshot["projection_rows"]),
        tombstones=snapshot["tombstone_rows"],
        deletion_list=snapshot["deletion_list"],
        dek_status=dek_status,
        # Must flag requires_rebuild when projection content is excluded (Design Spec §17.4)
        requires_rebuild=not include_projection_content,
    )
    if not dek_manifest_existed and not dek_status:
        logger.info("manifests/deks.json absent: DEK status list is empty (normal when encryption is unused)")

    _write_restore_notes(backup_dir, manifest)

    # Step 7: checksum files and readability verification
    manifest.files = finalize_backup_files(backup_dir)
    manifest.finalize()
    manifest.write(backup_dir / MANIFEST_FILENAME)
    write_checksum_file(backup_dir, manifest)
    _check_dump_readable(backup_dir)
    verify_backup_dir(backup_dir)  # Recompute all digests to self-verify backup integrity

    dump_bytes = (backup_dir / "dump.sql").stat().st_size
    logger.info(
        "backup completed: dir=%s watermark=%s artifacts=%s",
        backup_dir,
        manifest.event_watermark,
        len(artifact_hashes),
    )
    return BackupResult(
        backup_dir=backup_dir,
        manifest=manifest,
        watermark=manifest.event_watermark,
        artifact_count=len(artifact_hashes),
        dump_bytes=dump_bytes,
    )


def _dump_and_collect(
    *,
    engine: Engine,
    backup_dir: Path,
    include_projection_content: bool,
    pg_dump_cmd: str,
    pg_timeout_seconds: int,
) -> dict[str, Any]:
    """Snapshot transaction: collect manifest metadata and run pg_dump on the same snapshot.

    Implements Design Spec §17.5 steps 2/3/5.
    """
    schemas = [*BASE_SCHEMAS]
    if include_projection_content:
        schemas.append(PROJECTION_SCHEMA)

    conn = engine.connect().execution_options(isolation_level="REPEATABLE READ")
    try:
        txn = conn.begin()
        try:
            snapshot_id = conn.execute(text("SELECT pg_export_snapshot()")).scalar()
            watermark = int(
                conn.execute(
                    text("SELECT COALESCE(MAX(event_seq), 0) FROM core.domain_events")
                ).scalar()
            )
            artifact_rows = [
                {
                    "artifact_id": str(r[0]),
                    "scope_id": str(r[1]),
                    "sha256": str(r[2]),
                    "storage_key": str(r[3]),
                    "size_bytes": int(r[4]),
                    "event_seq": int(r[5]),
                }
                for r in conn.execute(
                    text(
                        "SELECT artifact_id, scope_id, sha256, storage_key, size_bytes, event_seq"
                        " FROM core.artifacts WHERE storage_key <> 'deleted'"
                        " ORDER BY artifact_id"
                    )
                )
            ]
            tombstone_rows = [
                {
                    "tombstone_id": str(r[0]),
                    "scope_id": str(r[1]),
                    "target_type": str(r[2]),
                    "target_token": str(r[3]),
                    "deletion_type": str(r[4]),
                    "deleted_at": r[5].isoformat() if r[5] is not None else None,
                    "deletion_request_id": str(r[6]),
                    "event_seq": int(r[7]),
                }
                for r in conn.execute(
                    text(
                        "SELECT tombstone_id, scope_id, target_type, target_token, deletion_type,"
                        " deleted_at, deletion_request_id, event_seq"
                        " FROM core.tombstones ORDER BY tombstone_id"
                    )
                )
            ]
            deletion_list = _collect_deletion_list(conn)
            projection_rows = [
                {
                    "projection_name": str(r[0]),
                    "projection_version": str(r[1]),
                    "last_event_seq": int(r[2]),
                    "status": str(r[3]),
                    "algorithm_identity_json": r[4],
                }
                for r in conn.execute(
                    text(
                        "SELECT projection_name, projection_version, last_event_seq, status,"
                        " algorithm_identity_json FROM ops.projection_checkpoints"
                        " ORDER BY projection_name, projection_version"
                    )
                )
            ]
            ledger_checkpoint = conn.execute(
                text(
                    "SELECT last_committed_event_seq FROM ops.ledger_checkpoints"
                    " WHERE checkpoint_name = 'canonical'"
                )
            ).scalar()
            schema_version = conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
            if schema_version is None:
                raise InvariantViolationError("alembic_version is empty: cannot record schema version")
            required_extensions = _required_extensions(conn, schemas)
            db_server_version = str(conn.execute(text("SHOW server_version")).scalar())
            extensions = [
                {
                    "name": str(r[0]),
                    "version": str(r[1]),
                    # Whether backup payload depends on this extension (Design Spec §17.6: restore
                    # env must provide payload-required extensions; extensions used only by excluded
                    # projection payloads may be deferred under requires_rebuild)
                    "required_by_payload": str(r[0]) in required_extensions,
                }
                for r in conn.execute(
                    text("SELECT extname, extversion FROM pg_extension ORDER BY extname")
                )
            ]

            # Step 2 consistent logical dump using the same snapshot (--snapshot)
            dump_path = backup_dir / "dump.sql"
            _run_pg_dump(
                _dump_args(pg_dump_cmd, snapshot_id, schemas),
                dump_path,
                engine,
                pg_timeout_seconds,
                append=False,
            )
            # alembic_version lives in the default schema; dump separately on the same snapshot and append
            _run_pg_dump(
                _dump_table_args(pg_dump_cmd, snapshot_id, "alembic_version"),
                dump_path,
                engine,
                pg_timeout_seconds,
                append=True,
            )
            txn.commit()
        except BaseException:
            txn.rollback()
            raise
    finally:
        conn.close()

    # Step 3: write artifact reference list to disk (snapshot references are authoritative, §17.5)
    refs_path = backup_dir / "artifact_refs.json"
    fs.write_bytes_atomic(
        refs_path,
        json.dumps(
            {"watermark": watermark, "artifacts": artifact_rows}, ensure_ascii=False, indent=2
        ).encode("utf-8"),
    )
    return {
        "watermark": watermark,
        "artifact_rows": artifact_rows,
        "tombstone_rows": tombstone_rows,
        "deletion_list": deletion_list,
        "projection_rows": projection_rows,
        "ledger_checkpoint": None if ledger_checkpoint is None else int(ledger_checkpoint),
        "schema_version": str(schema_version),
        "db_server_version": db_server_version,
        "extensions": extensions,
    }


def _collect_deletion_list(conn: Any) -> list[dict[str, Any]]:
    """Export deletion list (Design Spec §17.4: ops.deletion_requests + ops.deletion_items, §6.13)."""
    requests: dict[str, dict[str, Any]] = {}
    for r in conn.execute(
        text(
            "SELECT deletion_request_id, scope_id, requested_by_actor_id, authorization_json,"
            " selector_json, deletion_policy, status, backup_policy_json, created_at,"
            " approved_at, completed_at FROM ops.deletion_requests ORDER BY deletion_request_id"
        )
    ):
        requests[str(r[0])] = {
            "deletion_request_id": str(r[0]),
            "scope_id": str(r[1]),
            "requested_by_actor_id": str(r[2]),
            "authorization_json": r[3],
            "selector_json": r[4],
            "deletion_policy": str(r[5]),
            "status": str(r[6]),
            "backup_policy_json": r[7],
            "created_at": r[8].isoformat() if r[8] is not None else None,
            "approved_at": r[9].isoformat() if r[9] is not None else None,
            "completed_at": r[10].isoformat() if r[10] is not None else None,
            "items": [],
        }
    for r in conn.execute(
        text(
            "SELECT deletion_item_id, deletion_request_id, target_type, target_token,"
            " storage_location, action, status, processed_at"
            " FROM ops.deletion_items ORDER BY deletion_item_id"
        )
    ):
        req = requests.get(str(r[1]))
        item = {
            "deletion_item_id": str(r[0]),
            "deletion_request_id": str(r[1]),
            "target_type": str(r[2]),
            "target_token": str(r[3]),
            "storage_location": None if r[4] is None else str(r[4]),
            "action": str(r[5]),
            "status": str(r[6]),
            "processed_at": r[7].isoformat() if r[7] is not None else None,
        }
        if req is not None:
            req["items"].append(item)
        else:
            # Keep orphaned items in deletion list (deletion execution must not be blocked by
            # FK constraints, §6.13)
            requests[f"orphan:{r[0]}"] = {**item, "items": []}
    return list(requests.values())


def _required_extensions(conn: Any, schemas: list[str]) -> set[str]:
    """Return extension names depended upon by selected schemas' indexes, constraints, or column types.

    These extensions must be present during restore (§17.6); extensions used only by
    excluded projection content are marked optional and prepared prior to projection
    rebuild (§17.4).
    """
    schema_list = ", ".join(f"'{s}'" for s in schemas)
    rows = conn.execute(
        text(
            "SELECT DISTINCT e.extname FROM pg_index i"
            " JOIN LATERAL unnest(i.indclass::oid[]) AS u(oc) ON true"
            " JOIN pg_class c ON c.oid = i.indrelid"
            " JOIN pg_namespace n ON n.oid = c.relnamespace"
            " JOIN pg_depend d ON d.objid = u.oc AND d.classid = 'pg_opclass'::regclass"
            "   AND d.refclassid = 'pg_extension'::regclass"
            " JOIN pg_extension e ON e.oid = d.refobjid"
            f" WHERE n.nspname IN ({schema_list})"
            " UNION"
            " SELECT DISTINCT e.extname FROM pg_attribute a"
            " JOIN pg_class c ON c.oid = a.attrelid"
            " JOIN pg_namespace n ON n.oid = c.relnamespace"
            " JOIN pg_depend d ON d.objid = a.atttypid AND d.classid = 'pg_type'::regclass"
            "   AND d.refclassid = 'pg_extension'::regclass"
            " JOIN pg_extension e ON e.oid = d.refobjid"
            f" WHERE n.nspname IN ({schema_list}) AND a.attnum > 0"
        )
    )
    return {str(r[0]) for r in rows}


def _dump_args(pg_dump_cmd: str, snapshot_id: str, schemas: list[str]) -> list[str]:
    """Schema-level consistent dump flags; excludes runtime lock state so live locks are not backed up."""
    args = [
        pg_dump_cmd,
        "--no-owner",
        "--no-privileges",
        "--snapshot",
        str(snapshot_id),
    ]
    for schema in schemas:
        args.append(f"--schema={schema}")
    for table in _EXCLUDE_TABLE_DATA:
        args.append(f"--exclude-table-data={table}")
    return args


def _dump_table_args(pg_dump_cmd: str, snapshot_id: str, table: str) -> list[str]:
    """Single-table dump flags (`alembic_version` resides in the default schema)."""
    return [
        pg_dump_cmd,
        "--no-owner",
        "--no-privileges",
        "--snapshot",
        str(snapshot_id),
        f"--table={table}",
    ]


def _run_pg_dump(
    args: list[str], out_path: Path, engine: Engine, timeout_seconds: int, *, append: bool
) -> None:
    conninfo, env = pg_conninfo(engine.url.render_as_string(hide_password=False))
    full_args = [*args, f"--dbname={conninfo}"]
    mode = "ab" if append else "wb"
    try:
        with open(out_path, mode) as out_f:
            proc = subprocess.run(
                full_args,
                stdout=out_f,
                stderr=subprocess.PIPE,
                env=env,
                timeout=timeout_seconds,
                check=False,
            )
    except FileNotFoundError as exc:
        raise CapabilityUnavailableError(
            "pg_dump not found in PATH (Design Spec §17.5: commands resolve via PATH, no hardcoded paths)",
            context={"cmd": args[0]},
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise InvariantViolationError(
            "pg_dump timed out", context={"timeout_seconds": timeout_seconds}
        ) from exc
    if proc.returncode != 0:
        stderr = proc.stderr.decode("utf-8", errors="replace")
        raise InvariantViolationError(
            "pg_dump failed", context={"returncode": proc.returncode, "stderr": stderr[-2000:]}
        )


def _copy_artifacts(
    data_root: Path, backup_dir: Path, artifact_rows: list[dict[str, Any]]
) -> list[ArtifactHashEntry]:
    """Copy immutable content objects and verify SHA-256 for each (§17.5 step 4; §3.4 streaming hash).

    Authorized deletions retain a placeholder row with `storage_key='deleted'` (§15.4/§15.5:
    minimal audit stub without content); skip placeholders instead of reporting missing files.
    """
    from agent_memory.deletion.propagation import DELETED_STORAGE_KEY

    entries: list[ArtifactHashEntry] = []
    for row in artifact_rows:
        storage_key = str(row["storage_key"])
        if storage_key == DELETED_STORAGE_KEY:
            continue
        src = data_root.joinpath("artifacts", *storage_key.split("/"))
        dst = backup_dir.joinpath("artifacts", *storage_key.split("/"))
        if not src.is_file():
            raise ResourceNotFoundError(
                "backup missing raw material: referenced Artifact object not found on disk",
                context={"storage_key": storage_key, "artifact_id": row["artifact_id"]},
            )
        digest, size = _copy_verified(src, dst, str(row["sha256"]))
        entries.append(
            ArtifactHashEntry(
                artifact_id=str(row["artifact_id"]),
                scope_id=str(row["scope_id"]),
                sha256=digest,
                storage_key=storage_key,
                size_bytes=size,
                event_seq=int(row["event_seq"]),
            )
        )
    return entries


def _copy_verified(src: Path, dst: Path, expected_sha256: str) -> tuple[str, int]:
    """Stream-copy and verify SHA-256; raises on mismatch so corrupted objects never enter backups."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    hw = fs.HashingWriter()
    with fs.closing_path(src, "rb") as fsrc, open(dst, "wb") as fdst:
        while True:
            chunk = fsrc.read(_CHUNK_BYTES)
            if not chunk:
                break
            fdst.write(hw.feed(chunk))
        fdst.flush()
        os.fsync(fdst.fileno())
    digest = hw.hexdigest()
    if digest != expected_sha256.lower():
        dst.unlink(missing_ok=True)
        raise InvariantViolationError(
            "Artifact content hash does not match reference (disk corruption/tampering)",
            context={"src": str(src), "expected": expected_sha256, "actual": digest},
        )
    return digest, hw.size


def _copy_dek_state(data_root: Path, backup_dir: Path) -> tuple[list[DekStatusEntry], bool]:
    """Copy DEK status manifest (§17.4) and wrapped DEK ciphertexts; KEK is never backed up (§15.6).

    Returns `(entries, deks_manifest_existed)`. Destroyed scopes have no wrapped DEK file
    (removed on destruction, §15.6), preventing backups from reviving shredded key material.
    """
    layout = paths.ensure_data_layout(data_root)
    deks_path = layout["manifests"] / "deks.json"
    entries: list[DekStatusEntry] = []
    existed = deks_path.is_file()
    if existed:
        fs.write_bytes_atomic(backup_dir / "deks.json", fs.read_verified(deks_path))
        doc = json.loads(fs.read_verified(deks_path).decode("utf-8"))
        if not isinstance(doc, dict) or "deks" not in doc or "proofs" not in doc:
            raise InvariantViolationError("manifests/deks.json format is incompatible")
        proofs = doc.get("proofs", {})
        for scope_id, rec in sorted(doc.get("deks", {}).items()):
            proof = proofs.get(scope_id, {})
            entries.append(
                DekStatusEntry(
                    scope_id=str(scope_id),
                    status=str(rec.get("status", "active")),
                    destroyed_at=rec.get("destroyed_at"),
                    proof_id=proof.get("proof_id"),
                )
            )
    src_deks = layout["secrets"] / "deks"
    if src_deks.is_dir():
        for wrapped in sorted(src_deks.glob("*.wrapped")):
            dst = backup_dir / "secrets" / "deks" / wrapped.name
            dst.parent.mkdir(parents=True, exist_ok=True)
            # Wrapped DEKs are immutable ciphertexts covered by payload checksums (§17.4)
            fs.write_bytes_atomic(dst, fs.read_verified(wrapped))
    return entries, existed


def _collect_algorithm_identities(
    projection_rows: list[dict[str, Any]], config: AppConfig | None
) -> list[dict[str, Any]]:
    """Collect algorithm identities and backends (§17.4).

    Combines projection checkpoints and model/embedding backends.
    """
    identities: list[dict[str, Any]] = []
    for row in projection_rows:
        identities.append(
            {
                "kind": "projection",
                "projection_name": row["projection_name"],
                "projection_version": row["projection_version"],
                "algorithm_identity": row["algorithm_identity_json"],
            }
        )
    if config is not None:
        identities.append(
            {
                "kind": "model_backend",
                "adapter": config.models.adapter,
                "model_name": config.models.model_name,
                "mode": config.models.mode,
            }
        )
        identities.append(
            {
                "kind": "embedding_backend",
                "adapter": config.models.embedding_adapter,
                "embedding_model": config.models.embedding_model,
                "model_revision": config.models.embedding_revision,
                "dimensions": config.models.embedding_dimensions,
                "normalization_version": config.models.embedding_normalization_version,
            }
        )
    return identities


def _collect_projection_versions(projection_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Collect projection version metadata (Design Spec §17.4)."""
    return [
        {
            "projection_name": row["projection_name"],
            "projection_version": row["projection_version"],
            "status": row["status"],
            "last_event_seq": row["last_event_seq"],
        }
        for row in projection_rows
    ]


def _write_restore_notes(backup_dir: Path, manifest: BackupManifest) -> None:
    """Write restore instructions (§17.4 checksums & restore notes; see deploy/backup/README.md)."""
    lines = [
        "Agent Memory Backup (Design Spec §17.4/§17.5)",
        f"Created At: {manifest.created_at}",
        f"Event Watermark: {manifest.event_watermark}",
        f"Schema: {manifest.schema_version} / PostgreSQL {manifest.db_server_version}",
        f"requires_rebuild: {manifest.requires_rebuild}",
        "",
        "Restore steps (Design Spec §17.6; run restore.run_restore for a full drill):",
        "1. Prepare an isolated compatible PostgreSQL instance with required extensions (see manifest.json);",
        "2. Restore dump.sql with psql (or pg_restore for custom-format variants);",
        "3. Copy artifacts/ objects into the target data root artifacts/ (verifying SHA-256 for each);",
        "4. Verify event watermark, version chains, tombstones/deletion list, and DEK destruction state;",
        "5. If requires_rebuild=true, rebuild and verify projections before enabling dependent capabilities;",
        "6. Run scope, replay, deletion, and retrieval samples before allowing local service reads.",
        "",
        "KEK is never included in backups (Design Spec §15.6); supply it separately via KeyProvider.",
    ]
    fs.write_bytes_atomic(backup_dir / "RESTORE.txt", ("\n".join(lines) + "\n").encode("utf-8"))


def _check_dump_readable(backup_dir: Path) -> None:
    """Readability check (§17.5 step 7): verify dump.sql is non-empty and has a valid header."""
    dump_path = backup_dir / "dump.sql"
    if not dump_path.is_file() or dump_path.stat().st_size == 0:
        raise InvariantViolationError(
            "dump.sql is missing or empty", context={"backup_dir": str(backup_dir)}
        )
    with fs.closing_path(dump_path, "rb") as f:
        head = f.read(4096)
    if b"PostgreSQL database dump" not in head:
        raise InvariantViolationError(
            "dump.sql is unreadable (missing PostgreSQL dump header)",
            context={"backup_dir": str(backup_dir)},
        )


# --------------------------------------------------------------------------- #
# Maintenance lock (Design Spec §3.5: coordinates backup/cutover/shadow cleanup;
# does not block canonical writes)
# --------------------------------------------------------------------------- #
class _BackupLock:
    """Backup maintenance lock handle (`ops.maintenance_locks`, lease + fence token, Design Spec §3.5).

    Both renewal and release track the latest fence token: if another holder preempts the
    lock, renewal fails and aborts the backup; release uses the latest token so a stale
    holder never deletes another holder's lock.
    """

    def __init__(self, engine: Engine, *, owner: str, ttl_seconds: int) -> None:
        self._engine = engine
        self._owner = owner
        self._ttl = ttl_seconds
        self._handle: LockHandle | None = None

    def acquire(self) -> None:
        with self._engine.begin() as conn:
            handle = MaintenanceLock(conn).try_acquire(
                BACKUP_LOCK_NAME, owner_id=self._owner, ttl_seconds=self._ttl
            )
        if handle is None:
            raise CapabilityUnavailableError(
                "backup maintenance lock is held (Design Spec §3.5): "
                "concurrent backups are forbidden; retry later",
                context={"lock_name": BACKUP_LOCK_NAME},
            )
        self._handle = handle

    def renew(self) -> None:
        """Renew the maintenance lock; aborts the backup if the fence token was preempted."""
        current = self._handle
        if current is None:
            raise InvariantViolationError("backup maintenance lock not acquired; cannot renew")
        with self._engine.begin() as conn:
            renewed = MaintenanceLock(conn).try_acquire(
                BACKUP_LOCK_NAME, owner_id=self._owner, ttl_seconds=self._ttl
            )
        if renewed is None or renewed.fence_token <= current.fence_token:
            raise CapabilityUnavailableError(
                "backup maintenance lock lost (fence token changed); aborting backup",
                context={"lock_name": BACKUP_LOCK_NAME},
            )
        self._handle = renewed

    def release(self) -> None:
        handle = self._handle
        if handle is None:
            return
        try:
            with self._engine.begin() as conn:
                MaintenanceLock(conn).release(handle)
            self._handle = None
        except Exception:
            logger.warning(
                "failed to release backup maintenance lock (will expire with TTL): owner=%s",
                self._owner,
            )


# --------------------------------------------------------------------------- #
# Retention policy (Design Spec §6.13 ops.retention_*; may also be invoked by ops Worker)
# --------------------------------------------------------------------------- #
def prune_backups(
    backups_root: Path,
    *,
    retention_days: int,
    clock: Clock | None = None,
    keep_min: int = 1,
) -> list[str]:
    """Prune expired backup directories older than `retention_days`, always keeping the latest `keep_min`.

    Returns the list of removed directory names. Files outside backup directories are untouched;
    corrupted backup directories are pruned by age as well.
    """
    if retention_days < 0:
        raise ValidationError("retention_days must be >= 0")
    clock = clock if clock is not None else SystemClock()
    backups_root = Path(backups_root)
    if not backups_root.is_dir():
        return []
    cutoff = clock.now() - timedelta(days=retention_days)
    candidates = sorted(
        (p for p in backups_root.iterdir() if p.is_dir() and _parse_stamp(p.name) is not None),
        key=lambda p: p.name,
    )
    keep = candidates[-keep_min:] if keep_min > 0 else []
    deleted: list[str] = []
    for path in candidates:
        if path in keep:
            continue
        stamp = _parse_stamp(path.name)
        if stamp is not None and stamp < cutoff:
            shutil.rmtree(path, ignore_errors=False)
            deleted.append(path.name)
    return deleted


def _parse_stamp(name: str) -> datetime | None:
    """Parse backup directory timestamp prefix `YYYYmmddTHHMMSSZ-<hex>`."""
    if len(name) < 16:
        return None
    try:
        return datetime.strptime(name[:15], "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
    except ValueError:
        return None
