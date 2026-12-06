"""Shadow environment manager (Design Spec §14.1, §14.2, §14.4, §14.5).

- Defaults to S2 same-instance isolated database (`CREATEDB`); falls back to S3 schema
  isolation with a restricted conclusion ceiling when `CREATEDB` is unavailable (§14.1);
- Preserves plaintext-free manifests and evaluation results after shadow destruction (§14.5);
- Halts related evaluations and marks results unpublishable when deletion occurs (§14.5);
- Write-back boundary (§14.4): only approved candidate Operations may be committed back
  to the primary store as new canonical commands; shadow temporary ID remapping never
  alters semantic hashes.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import Engine

from agent_memory.domain.enums import ShadowMode
from agent_memory.domain.errors import (
    CapabilityUnavailableError,
    InvariantViolationError,
    ResourceNotFoundError,
)
from agent_memory.evolution.shadow.manifest import (
    SnapshotManifest,
    conclusion_ceiling_for,
)
from agent_memory.evolution.shadow.s1 import S1Cluster, S1ClusterManager

#: Prefix for S2 shadow databases (internal locator keys contain no passwords; §6.11)
SHADOW_DB_PREFIX = "agent_memory_shadow_"

#: Prefix for S3 shadow schemas
SHADOW_SCHEMA_PREFIX = "sh_"

#: Default shadow TTL (Appendix B: shadows are short-lived by default)
DEFAULT_SHADOW_TTL_SECONDS = 7 * 24 * 3600

#: Five co-located database schemas (consistent with migrations and conftest)
_SCHEMAS = ("core", "evolution", "projection", "ops", "evaluation")


@dataclass(slots=True)
class ShadowHandle:
    """Runtime handle for a shadow environment."""

    shadow_id: str
    mode: ShadowMode
    #: Password-free internal locator key (Design Spec §6.11)
    database_key: str
    engine: Engine
    #: Schema translation map for S3 mode (empty for S1/S2)
    schema_translate_map: dict[str, str] = field(default_factory=dict)
    dsn: str = ""
    #: Isolated S1 cluster handle (None when mode != s1_instance)
    s1_cluster: S1Cluster | None = None

    def new_session(self) -> Any:
        from sqlalchemy.orm import sessionmaker

        engine = self.engine.execution_options(schema_translate_map=self.schema_translate_map)
        return sessionmaker(bind=engine, expire_on_commit=False, future=True)()

    def connect(self) -> Any:
        """Open a connection with schema translation (writes shadow schemas in S3; identity in S2)."""
        return self.engine.execution_options(
            schema_translate_map=self.schema_translate_map
        ).connect()


class ShadowManager:
    """Create, import, and destroy shadows (§14.1); see `replay` for historical as-of construction."""

    def __init__(
        self,
        *,
        admin_dsn: str,
        role_dsn: str,
        shadow_ttl_seconds: int = DEFAULT_SHADOW_TTL_SECONDS,
        shadow_base_dir: Any = None,
    ) -> None:
        self._admin_dsn = admin_dsn
        self._role_dsn = role_dsn
        self._ttl = shadow_ttl_seconds
        self._s1 = S1ClusterManager(shadow_base_dir)

    # ------------------------------------------------------------------ #
    # Create (§14.1: prefer S2 database; fall back to S3 schema if no CREATEDB)
    # ------------------------------------------------------------------ #
    def create_empty_shadow(
        self, *, preferred_mode: ShadowMode | None = None
    ) -> ShadowHandle:
        """Create an empty shadow environment (schema ready, no data).

        Mode selection (§14.1): explicit S1/S2/S3 is honored strictly; when unspecified,
        prefers S2 and falls back to S3 on failure. Raises `CapabilityUnavailableError`
        rather than silently downgrading an explicit request.
        """
        shadow_id = str(uuid.uuid4())
        if preferred_mode is ShadowMode.S1_INSTANCE:
            return self._create_s1(shadow_id)
        if preferred_mode is None or preferred_mode is ShadowMode.S2_DATABASE:
            try:
                return self._create_s2(shadow_id)
            except CapabilityUnavailableError:
                if preferred_mode is ShadowMode.S2_DATABASE:
                    raise
        return self._create_s3(shadow_id)

    def _create_s1(self, shadow_id: str) -> ShadowHandle:
        """S1: local standalone PostgreSQL cluster (network-isolated; supports R0-R4; §14.1)."""
        cluster = self._s1.create(shadow_id)
        try:
            self._migrate(cluster.dsn)
            engine = create_engine(cluster.dsn, pool_pre_ping=True, future=True)
        except Exception:
            self._s1.destroy(cluster)
            raise
        return ShadowHandle(
            shadow_id=shadow_id,
            mode=ShadowMode.S1_INSTANCE,
            database_key=cluster.database_key,
            engine=engine,
            dsn=cluster.dsn,
            s1_cluster=cluster,
        )

    def _create_s2(self, shadow_id: str) -> ShadowHandle:
        """S2: isolated database in the same PostgreSQL instance + Alembic migrations (§14.1)."""
        db_name = f"{SHADOW_DB_PREFIX}{shadow_id.replace('-', '')[:16]}"
        base_dsn = self._admin_dsn.rsplit("/", 1)[0]
        admin_engine = create_engine(f"{base_dsn}/postgres", isolation_level="AUTOCOMMIT")
        try:
            with admin_engine.connect() as conn:
                try:
                    conn.execute(text(f'CREATE DATABASE "{db_name}"'))
                except Exception as exc:  # noqa: BLE001 - fall back when CREATEDB is missing
                    raise CapabilityUnavailableError(
                        "CREATEDB unavailable; falling back to S3 schema shadow (Design Spec §14.1)",
                        context={"detail": str(exc)},
                    ) from exc
        finally:
            admin_engine.dispose()
        shadow_dsn = f"{base_dsn}/{db_name}"
        self._migrate(shadow_dsn)
        engine = create_engine(shadow_dsn, pool_pre_ping=True, future=True)
        return ShadowHandle(
            shadow_id=shadow_id,
            mode=ShadowMode.S2_DATABASE,
            database_key=db_name,
            engine=engine,
            dsn=shadow_dsn,
        )

    def _create_s3(self, shadow_id: str) -> ShadowHandle:
        """S3: isolated schemas in the same database (§14.1); restricted conclusion ceiling (R0-R2).

        Uses `CREATE TABLE ... (LIKE ... INCLUDING ALL)` to mirror the primary schema
        without foreign keys (replay inserts in dependency order), avoiding partial-index
        DDL rendering differences under `metadata.create_all` with schema translation.
        """
        prefix = f"{SHADOW_SCHEMA_PREFIX}{shadow_id.replace('-', '')[:12]}_"
        translate = {schema: f"{prefix}{schema}" for schema in _SCHEMAS}
        engine = create_engine(self._role_dsn, pool_pre_ping=True, future=True)
        from agent_memory.infrastructure.db.base import Base

        with engine.connect() as conn:
            for schema in translate.values():
                conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{schema}"'))
            for table in Base.metadata.sorted_tables:
                if table.schema not in translate:
                    continue
                conn.execute(
                    text(
                        f'CREATE TABLE "{translate[table.schema]}"."{table.name}" '
                        f'(LIKE "{table.schema}"."{table.name}" INCLUDING ALL)'
                    )
                )
            conn.commit()
        return ShadowHandle(
            shadow_id=shadow_id,
            mode=ShadowMode.S3_SCHEMA,
            database_key=f"schema:{prefix}core",
            engine=engine,
            schema_translate_map=translate,
            dsn=self._role_dsn,
        )

    def _migrate(self, dsn: str) -> None:
        """Run Alembic migrations on the shadow database to match the primary schema."""
        import os

        from alembic import command
        from alembic.config import Config

        # Walk upward to locate alembic.ini at the repository root (same entry as tests/conftest)
        path = os.path.abspath(__file__)
        repo_root = os.path.dirname(path)
        while not os.path.exists(os.path.join(repo_root, "alembic.ini")):
            parent = os.path.dirname(repo_root)
            if parent == repo_root:
                raise CapabilityUnavailableError("alembic.ini not found for shadow migration")
            repo_root = parent
        cfg = Config(os.path.join(repo_root, "alembic.ini"))
        cfg.set_main_option("sqlalchemy.url", dsn)
        # env.py checks AGENT_MEMORY_TEST_DSN: point it explicitly to the shadow during migration
        # and restore afterward (migrations run serially in-process).
        import os as _os

        saved = _os.environ.get("AGENT_MEMORY_TEST_DSN")
        _os.environ["AGENT_MEMORY_TEST_DSN"] = dsn
        try:
            command.upgrade(cfg, "head")
        finally:
            if saved is None:
                _os.environ.pop("AGENT_MEMORY_TEST_DSN", None)
            else:
                _os.environ["AGENT_MEMORY_TEST_DSN"] = saved

    # ------------------------------------------------------------------ #
    # Destroy (§14.5: preserve plaintext-free manifest and eval results)
    # ------------------------------------------------------------------ #
    def destroy_shadow(self, handle: ShadowHandle) -> dict[str, Any]:
        """Destroy a shadow while retaining manifests and evaluation results (§14.5)."""
        if handle.mode is ShadowMode.S1_INSTANCE:
            handle.engine.dispose()
            if handle.s1_cluster is None:
                return {"destroyed": False, "error": "S1 cluster handle missing (may already be destroyed)"}
            return self._s1.destroy(handle.s1_cluster)
        if handle.mode is ShadowMode.S2_DATABASE:
            handle.engine.dispose()
            base_dsn = self._admin_dsn.rsplit("/", 1)[0]
            admin_engine = create_engine(f"{base_dsn}/postgres", isolation_level="AUTOCOMMIT")
            try:
                with admin_engine.connect() as conn:
                    conn.execute(
                        text(
                            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                            "WHERE datname = :name AND pid <> pg_backend_pid()"
                        ),
                        {"name": handle.database_key},
                    )
                    conn.execute(text(f'DROP DATABASE IF EXISTS "{handle.database_key}"'))
            except Exception as exc:  # noqa: BLE001
                return {"destroyed": False, "error": str(exc)}
            finally:
                admin_engine.dispose()
        else:
            handle.engine.dispose()
            engine = create_engine(self._role_dsn, future=True)
            try:
                with engine.connect() as conn:
                    for schema in handle.schema_translate_map.values():
                        conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
                    conn.commit()
            except Exception as exc:  # noqa: BLE001
                return {"destroyed": False, "error": str(exc)}
            finally:
                engine.dispose()
        return {"destroyed": True, "shadow_id": handle.shadow_id}


# --------------------------------------------------------------------------- #
# ShadowSnapshot recording (§6.11) and deletion propagation (§14.5)
# --------------------------------------------------------------------------- #
def record_shadow_snapshot(
    session: Any,
    *,
    env: Any,
    proposal_id: str,
    manifest: SnapshotManifest,
    storage_usage_bytes: int = 0,
    build_status: str = "built",
    expires_at: datetime | None = None,
) -> str:
    """Persist shadow manifest in `evolution.shadow_snapshots` (hash binds evaluation results)."""
    from agent_memory.infrastructure.db.models_evolution import ShadowSnapshot

    shadow_id = manifest.shadow_id
    now = datetime.now(UTC)
    session.add(
        ShadowSnapshot(
            shadow_id=uuid.UUID(shadow_id),
            proposal_id=uuid.UUID(proposal_id),
            manifest_json={**manifest.to_json(), "manifest_hash": manifest.manifest_hash},
            shadow_mode=manifest.shadow_mode.value,
            database_key=f"shadow:{shadow_id[:8]}",
            storage_usage_bytes=storage_usage_bytes,
            build_status=build_status,
            created_at=manifest.created_at or now,
            expires_at=expires_at or (now + timedelta(seconds=DEFAULT_SHADOW_TTL_SECONDS)),
            destroyed_at=None,
            event_seq=1,
            recorded_at=now,
        )
    )
    return shadow_id


def mark_shadow_destroyed(session: Any, shadow_id: str) -> None:
    """Record shadow destruction while keeping the plaintext-free manifest (Design Spec §14.5)."""
    from agent_memory.infrastructure.db.models_evolution import ShadowSnapshot

    row = session.get(ShadowSnapshot, uuid.UUID(shadow_id))
    if row is None:
        raise ResourceNotFoundError("shadow snapshot not found", context={"shadow_id": shadow_id})
    row.destroyed_at = datetime.now(UTC)
    row.build_status = "destroyed"
    session.add(row)


def stop_evaluations_for_deletion(
    session: Any, *, shadow_id: str | None = None, scope_id: str | None = None
) -> dict[str, Any]:
    """Halt related evaluations and mark results unpublishable upon deletion (§14.5).

    Affected evaluations get `overall_decision="unpublishable"`; retained reports contain
    only metrics and object references, never deleted plaintext.
    """
    from agent_memory.infrastructure.db.models_evolution import Evaluation, ShadowSnapshot

    stopped = 0
    stmt = select(Evaluation)
    if shadow_id is not None:
        stmt = stmt.where(Evaluation.shadow_id == uuid.UUID(shadow_id))
    for evaluation in session.execute(stmt).scalars():
        if scope_id is not None and shadow_id is None:
            shadow = (
                session.get(ShadowSnapshot, evaluation.shadow_id)
                if evaluation.shadow_id
                else None
            )
            if shadow is None:
                continue
        evaluation.overall_decision = "unpublishable"
        session.add(evaluation)
        stopped += 1
    return {"stopped_evaluations": stopped, "unpublishable": True}


# --------------------------------------------------------------------------- #
# Write-back boundary (Design Spec §14.4)
# --------------------------------------------------------------------------- #
def remap_identity_references(value: Any, id_map: dict[str, str]) -> Any:
    """Remap shadow temporary IDs to primary-store IDs (Design Spec §14.4).

    Applies only to execution-time payload copies; frozen Operation rows and
    `candidate_hash` are never recomputed, leaving semantic hashes unchanged.
    """
    if isinstance(value, dict):
        return {k: remap_identity_references(v, id_map) for k, v in value.items()}
    if isinstance(value, list):
        return [remap_identity_references(v, id_map) for v in value]
    if isinstance(value, str):
        return id_map.get(value, value)
    return value


def assert_writeback_boundary(
    *, operation_hashes: list[str], approved_operation_hashes: set[str]
) -> None:
    """Enforce write-back boundary (§14.4): only approved candidate Operations may commit to primary.

    Extra inferences generated automatically inside a shadow (outside the candidate hash)
    are always rejected.
    """
    for op_hash in operation_hashes:
        if op_hash not in approved_operation_hashes:
            raise InvariantViolationError(
                "write-back boundary: operations outside the candidate hash cannot commit "
                "to primary (Design Spec §14.4)",
                context={"operation_hash": op_hash},
            )


def build_manifest(
    *,
    shadow_id: str,
    mode: ShadowMode,
    knowledge_seq: int,
    knowledge_as_of: datetime,
    baseline_seq: int,
    candidate_hash: str,
    world_as_of: datetime | None = None,
    artifact_manifest_hash: str = "",
    snapshot_mode: str = "historical_replay",
    hindsight: bool = False,
    source_schema_version: str = "schema-v1",
    agent_identity: str = "agent-version",
) -> SnapshotManifest:
    """Construct a SnapshotManifest per Design Spec §14.2 including conclusion ceiling."""
    return SnapshotManifest(
        shadow_id=shadow_id,
        purpose="evolution_evaluation",
        shadow_mode=mode,
        source_schema_version=source_schema_version,
        snapshot_mode=snapshot_mode,
        knowledge_seq=knowledge_seq,
        knowledge_as_of=knowledge_as_of,
        world_as_of=world_as_of,
        baseline_seq=baseline_seq,
        artifact_manifest_hash=artifact_manifest_hash,
        candidate_hash=candidate_hash,
        agent_identity=agent_identity,
        created_at=datetime.now(UTC),
        hindsight=hindsight,
        conclusion_ceiling=conclusion_ceiling_for(mode),
    )


def read_shadow_column(
    handle: "ShadowHandle", table_name: str, column_name: str, schema: str = "core"
) -> list[Any]:
    """Read a shadow table column via ORM Table so schema translation applies (raw text() bypasses it)."""
    from sqlalchemy import select

    from agent_memory.infrastructure.db.base import Base

    table = Base.metadata.tables[f"{schema}.{table_name}"]
    conn = handle.connect()
    try:
        return [row[0] for row in conn.execute(select(table.c[column_name])).fetchall()]
    finally:
        conn.close()


__all__ = [
    "DEFAULT_SHADOW_TTL_SECONDS",
    "SHADOW_DB_PREFIX",
    "SHADOW_SCHEMA_PREFIX",
    "ShadowHandle",
    "ShadowManager",
    "assert_writeback_boundary",
    "build_manifest",
    "mark_shadow_destroyed",
    "read_shadow_column",
    "record_shadow_snapshot",
    "remap_identity_references",
    "stop_evaluations_for_deletion",
]
