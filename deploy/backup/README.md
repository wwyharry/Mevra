# Backup and Restore Drills (Design Spec §17.4–17.6)

This directory documents Agent Memory's backup execution, restore drills, and retention policy.
The implementation lives in `src/agent_memory/infrastructure/backup/` (`manifest.py` / `backup.py` /
`restore.py`), and consistency semantics follow **Design Spec §17.4 Backup Contents / §17.5 Backup
Consistency Procedure / §17.6 Restore Drills**.

## 1. Running a Backup

The entry point is the Python API (shared with the CLI application service, Design Spec §3.2; no
bash-only scripts):

```bash
cd <repo-root>
.venv/bin/python - <<'PY'
from agent_memory.config import load_config
from agent_memory.infrastructure.backup import run_backup
from agent_memory.infrastructure.db.session import build_engine

cfg = load_config()
engine = build_engine(cfg.database.dsn)
result = run_backup(
    engine=engine,
    data_root=cfg.resolved_data_root(),
    config=cfg,                        # Records model/embedding backend identity (§17.4)
    include_projection_content=False,  # Excludes projection bodies -> manifest sets requires_rebuild
)
print("Backup directory:", result.backup_dir)
print("Event watermark:", result.watermark, "Artifact count:", result.artifact_count)
engine.dispose()
PY
```

Procedure (Design Spec §17.5 nine-step flow, executed inside `run_backup`):

1. Acquire the backup maintenance lock (`ops.maintenance_locks`) — enforces mutual exclusion among
   maintenance tasks only, **without blocking normal canonical writes** (canonical single-writer is
   enforced via advisory locks, Design Spec §3.5); if the lock is held, fail fast with 503 and retry
   later without queuing.
2. Export a snapshot inside a `REPEATABLE READ` transaction and record the backup start watermark.
3. Export the artifact reference manifest (`artifact_refs.json`) from the same snapshot.
4. Take a consistent logical dump via `pg_dump --snapshot` (covering `core/evolution/ops/evaluation`
   and required projection metadata `ops.projection_checkpoints`; `ops.maintenance_locks` rows are
   excluded); copy immutable content objects listed in the manifest and verify each SHA-256 digest.
5. Record the maximum committed watermark, Alembic schema revision, and PostgreSQL minor version.
6. Generate `BackupManifest` (extensions, application and algorithm versions, tombstones/deletion
   manifests, and DEK state manifest).
7. Compute checksums (`SHA256SUMS.json`) and run readability checks (dump header check + full digest
   recomputation).
8. Write output to `<data-root>/backups/<timestamp>/` — **off-medium transfer and encryption are the
   operator's responsibility** (copying within the same directory is not a valid disaster backup,
   Design Spec §17.1).
9. Periodically run real restore drills in an isolated environment (see Section 2), rather than only
   checking that backup files exist.

Artifacts use write-file-before-DB-commit semantics: unreferenced files written after the database
snapshot are not part of the required backup set; the set of objects needed for recovery is defined
strictly by the snapshot's reference manifest (Design Spec §17.5 endnote).

### Backup Directory Layout

```
backups/<YYYYmmddTHHMMSSZ>-<hex>/
├── dump.sql                        # pg_dump logical dump (plain format, ops lock state excluded)
├── artifact_refs.json              # Snapshot artifact reference manifest (aligned with watermark)
├── artifacts/objects/ab/<sha256>   # Content object copies (each verified by SHA-256)
├── deks.json                       # DEK state manifest copy (manifests/deks.json; tracks destroyed DEKs)
├── secrets/deks/*.wrapped          # Wrapped DEK ciphertexts (KEK is never backed up, Design Spec §15.6)
├── RESTORE.txt                     # Restore instructions (§17.4 checksums and recovery instructions)
├── manifest.json                   # BackupManifest (JSON + self-verified SHA-256, §17.4)
└── SHA256SUMS.json                 # Checksum file: all payload files + manifest.json digest
```

## 2. Restore Drills (Design Spec §17.6)

```bash
.venv/bin/python - <<'PY'
from pathlib import Path
from agent_memory.infrastructure.backup import run_restore
from agent_memory.infrastructure.adapters.key_provider import EnvKeyProvider

report = run_restore(
    backup_dir=Path("backups/<timestamp>"),
    target_dsn="postgresql://agent_memory@127.0.0.1:5432/agent_memory_restore_test",
    restore_data_root=Path("/path/to/restore-data-root"),          # Isolated data root
    admin_dsn="postgresql://agent_memory@127.0.0.1:5432/postgres", # Creates DB and extensions
    create_database=True,
    key_provider_factory=EnvKeyProvider,  # Verifies DEK destruction state (§15.6)
    sample_query="quantum",               # Sample full-text search query
)
print(report.to_dict())
assert report.success, report.failures
PY
```

Drill steps (Design Spec §17.6): prepare isolated environment (target DB + extensions) -> restore
`dump.sql` via `psql` -> restore artifacts (verifying each SHA-256) -> verify event watermark and
version chains -> apply latest tombstones and deletion manifests, verify DEK destruction state ->
rebuild or validate projections -> run scope/replay/deletion/search sample checks.

The restore report (`RestoreReport.to_dict()`) includes at minimum: database object counts, maximum
`event_seq`, missing artifact count, applied tombstone count, projection rebuild outcome, and sample
search results.

**Restore failure conditions** (`report.success == False`):

- Missing source material (backup-referenced object missing or hash mismatch).
- Future data leakage (restored database contains records beyond the backup watermark).
- Resurrected deleted content (a tombstoned target is still referenced by live records).
- DEK destruction mismatch (a destroyed key remains usable in the restored environment, breaking
  crypto-shredding).
- Missing payload-required extension, schema revision mismatch, or broken version chain.

Projection handling: when the `projection.rebuild` interface is available, the restore flow invokes
it directly; otherwise, it validates projection metadata and sets `requires_rebuild=true` — the
corresponding retrieval capability must not be opened until rebuild and validation complete
(Design Spec §17.4). Missing extensions marked `required_by_payload=false` in the manifest (such as
`pgvector`, used only by projection bodies) are recorded in `extension_warnings` (capability
degradation notice) and should be installed by operations before projection rebuild.

Backup verification (can be run at any time):

```python
from agent_memory.infrastructure.backup import verify_backup_dir
verify_backup_dir(Path("backups/<timestamp>"))  # Raises InvariantViolationError on tampering/corruption
```

KEK custody (Design Spec §15.6): **KEKs are never included in backups**. The restore environment
must supply the KEK independently via `KeyProvider` (local keyring / environment variable / KMS).
Destroyed-scope DEK state is restored and verified via `deks.json`.

## 3. Retention Policy (Design Spec §6.13, §17.2)

- Backup retention days are configured via `RetentionConfig.backup_retention_days` (default 90 days)
  and declared in `ops.retention_policies` (`target_type='backup'`); cleanup runs are recorded in
  `ops.retention_runs` (auditable and recoverable, Design Spec §12.3).
- Directory-level pruning entry point (always retains at least the most recent backup):

```python
from agent_memory.infrastructure.backup import prune_backups
prune_backups(Path("backups"), retention_days=90, keep_min=1)
```

- Off-medium/off-site storage and encryption are managed by operations according to deployment
  policy; copying to the same directory does not constitute a valid disaster backup (§17.1).
- Tombstones and deletion manifests are retained long-term with the manifest (§17.4), and minimized
  according to the deletion policy (§6.13).

## 4. `pg_dump` / `psql` Path Differences Across Installation Modes (Design Spec §3.9)

Tool binaries are **always resolved via `PATH`, with no hardcoded platform paths** (`pg_dump` /
`psql` can be overridden via `pg_dump_cmd` / `psql_cmd` parameters if an operator needs to pass an
explicit executable path):

| Installation Mode | Tool Source | `PATH` Notes |
| --- | --- | --- |
| Container (`compose.yaml`, pgvector image) | Install PostgreSQL client tools on the host, or run the backup entry point inside the container | Verify on host with `which pg_dump` (POSIX) / `where pg_dump` (Windows) |
| Native install (macOS Homebrew, Linux distro packages, Windows official installer) | Client tools installed alongside the server | Homebrew/distro packages are usually on `PATH`; on Windows, add the installer's `bin` directory to system `PATH` |
| Portable zip (Windows portable PG) | Bundled `bin` directory inside the extracted archive | Manually add `<extract-dir>\bin` to `PATH`, or pass the full executable path |

Notes:

- Client major version should be >= server major version (`pg_dump` 19 can dump server 19 and older;
  dumping a newer server with an older client is unsupported).
- Passwords are passed via the `PGPASSWORD` environment variable rather than process arguments; in
  production, prefer `~/.pgpass` or a system credential store.
- No platform branching: command behavior is identical across all three OSes; path differences are
  handled solely through `PATH` resolution.
- Startup check (§17.3-10) verifies that the backup directory and recovery manifest are accessible;
  verify tool availability before running backups:

```bash
pg_dump --version && psql --version
```

## 5. Tests

```bash
cd <repo-root> && .venv/bin/python -m pytest tests/recovery/test_backup_restore.py -x -q
```

Coverage (marked `@pytest.mark.recovery`, live PostgreSQL): backup -> restore round-trip counts and
watermarks, tombstone non-resurrection, `BackupManifest` tamper detection, DEK destruction state
verification, and ensuring canonical writes are not blocked for extended periods during backups
(Design Spec §3.5 lock semantics).
