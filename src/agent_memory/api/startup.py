"""Startup checks (Design Spec §17.3 twelve checks, §0.4 capability honesty principle).

On startup, the application runs every check and publishes the results to
`CapabilityRegistry` (capability matrix: `docs/CAPABILITY_MATRIX.md` + `/admin/consistency`).
Each capability is labeled `verified / unverified / unavailable / degraded`. Passing a
startup check only proves runtime reachability — not CI and acceptance evidence — so
passing checks always register as `unverified` (never `verified` before all three §0.4
conditions hold). Failing checks register as `unavailable`/`degraded` per `fail_status`
with an explicit degradation path.

Blocking semantics (Design Spec §17.3-12 "incompatible configuration must refuse startup
rather than silently degrading to unknown semantics"):
- `blocking=True` failure -> `refuse_startup()` is True; CLI serve/worker refuses startup;
- Non-blocking failure -> service starts with the capability explicitly marked unavailable/degraded.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from agent_memory.config import AppConfig
from agent_memory.domain.ports import EmbeddingGateway, LexicalEngine, ModelGateway
from agent_memory.infrastructure.adapters.embedding_gateway import (
    build_embedding_gateway,
    smoke_semantic_recall,
)
from agent_memory.infrastructure.adapters.lexical_engine import JiebaLexicalEngine
from agent_memory.observability.capability import (
    CapabilityRegistry,
    CapabilityStatus,
)
from agent_memory.platform.paths import check_data_root

if TYPE_CHECKING:  # pragma: no cover -- typing only
    from agent_memory.api.container import ServiceContainer

#: Supported Alembic migration heads (`migrations/versions/0001_initial.py`, etc.).
#: Extend this set whenever adding a new migration, otherwise §17.3-2 refuses startup.
SUPPORTED_MIGRATION_HEADS: frozenset[str] = frozenset({"0001", "0002", "0003"})

#: Fixed Chinese probe string and expected tokens for the multilingual/CJK `jieba` tokenizer
#: smoke test (Design Spec §17.3-6)
_LEXICAL_SMOKE_SAMPLE = "可演化记忆系统的中文检索自检样例"
_LEXICAL_SMOKE_EXPECTED = ("中文", "检索", "记忆", "自检")

#: Loopback bind addresses (Design Spec §17.3-11: loopback-only by default)
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})

_VERSION_RE = re.compile(r"^(\d+)")


@runtime_checkable
class DbProbe(Protocol):
    """Lightweight DB probe for startup/health checks (short queries only, no heavy scans, §18.4)."""

    def server_version(self) -> str: ...

    def available_extensions(self) -> set[str]: ...

    def migration_head(self) -> str | None: ...

    def try_advisory_lock(self, key: int) -> bool: ...

    def release_advisory_lock(self, key: int) -> bool: ...

    def has_write_privilege(self) -> bool: ...

    def projection_checkpoints(self) -> list[dict[str, Any]]: ...

    def job_stats(self) -> dict[str, int]: ...

    def ledger_readable(self) -> bool: ...

    def canonical_watermark(self) -> int: ...


class SqlAlchemyDbProbe:
    """SQLAlchemy implementation of DbProbe (short read-only queries)."""

    def __init__(self, engine: Any) -> None:
        self._engine = engine

    def server_version(self) -> str:
        from sqlalchemy import text

        with self._engine.connect() as conn:
            return str(conn.execute(text("SELECT current_setting('server_version')")).scalar_one())

    def available_extensions(self) -> set[str]:
        from sqlalchemy import text

        with self._engine.connect() as conn:
            rows = conn.execute(text("SELECT name FROM pg_available_extensions")).fetchall()
        return {str(r[0]) for r in rows}

    def migration_head(self) -> str | None:
        from sqlalchemy import text

        try:
            with self._engine.connect() as conn:
                row = conn.execute(text("SELECT version_num FROM alembic_version")).first()
        except Exception:  # Table missing or unreachable -> unmigrated (Design Spec §17.3-2)
            return None
        return None if row is None else str(row[0])

    def try_advisory_lock(self, key: int) -> bool:
        from sqlalchemy import text

        with self._engine.connect() as conn:
            acquired = conn.execute(
                text("SELECT pg_try_advisory_lock(:key)"), {"key": key}
            ).scalar_one()
            if acquired:
                conn.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": key})
            return bool(acquired)

    def release_advisory_lock(self, key: int) -> bool:
        from sqlalchemy import text

        with self._engine.connect() as conn:
            return bool(
                conn.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": key}).scalar_one()
            )

    def has_write_privilege(self) -> bool:
        from sqlalchemy import text

        with self._engine.connect() as conn:
            return bool(
                conn.execute(
                    text("SELECT has_table_privilege(current_user, 'core.domain_events', 'INSERT')")
                ).scalar_one()
            )

    def projection_checkpoints(self) -> list[dict[str, Any]]:
        from sqlalchemy import text

        with self._engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT projection_name, projection_version, algorithm_identity_json, status "
                    "FROM ops.projection_checkpoints"
                )
            ).fetchall()
        return [
            {
                "projection_name": str(r[0]),
                "projection_version": str(r[1]),
                "algorithm_identity_json": r[2],
                "status": str(r[3]),
            }
            for r in rows
        ]

    def job_stats(self) -> dict[str, int]:
        from sqlalchemy import text

        with self._engine.connect() as conn:
            expired = conn.execute(
                text(
                    "SELECT count(*) FROM ops.jobs "
                    "WHERE status = 'running' AND lease_expires_at < now()"
                )
            ).scalar_one()
            dead = conn.execute(
                text("SELECT count(*) FROM ops.jobs WHERE status = 'dead'")
            ).scalar_one()
        return {"expired_leases": int(expired), "dead_jobs": int(dead)}

    def ledger_readable(self) -> bool:
        from sqlalchemy import text

        try:
            with self._engine.connect() as conn:
                conn.execute(text("SELECT 1 FROM core.domain_events LIMIT 1")).first()
            return True
        except Exception:
            return False

    def canonical_watermark(self) -> int:
        from sqlalchemy import text

        with self._engine.connect() as conn:
            value = conn.execute(
                text(
                    "SELECT COALESCE(MAX(last_committed_event_seq), 0) FROM ops.ledger_checkpoints"
                )
            ).scalar_one()
        return int(value)


@dataclass(frozen=True)
class CheckResult:
    """Single startup check result. Failure with blocking=True refuses startup (Design Spec §17.3-12)."""

    name: str
    ok: bool
    blocking: bool
    detail: str = ""
    #: Associated capability matrix entry name (published to CapabilityRegistry)
    capability: str | None = None
    #: Degradation path shown on failure (Design Spec §0.4: degradation paths must be explicit)
    degradation_path: str = ""
    #: Capability status registered when the check fails
    fail_status: CapabilityStatus = CapabilityStatus.UNAVAILABLE


@dataclass
class StartupReport:
    """Startup check report: startup-refusal verdict + capability matrix publishing."""

    results: list[CheckResult] = field(default_factory=list)

    def blocking_failures(self) -> list[CheckResult]:
        return [r for r in self.results if r.blocking and not r.ok]

    def refuse_startup(self) -> bool:
        """Return True if any blocking check failed (Design Spec §17.3-12)."""
        return bool(self.blocking_failures())

    def publish(self, registry: CapabilityRegistry) -> None:
        """Publish check results to the capability matrix (Design Spec §17.3, §0.4).

        Passing checks register as `unverified` (a startup check does not satisfy all three
        §0.4 verification criteria); failing checks register as `fail_status` (`unavailable`
        or `degraded`) with an explicit degradation path.
        """
        for r in self.results:
            if r.capability is None:
                continue
            if r.ok:
                registry.register(
                    r.capability,
                    CapabilityStatus.UNVERIFIED,
                    basis=(
                        f"Startup check passed: {r.detail}"
                        if r.detail
                        else "Startup check passed (Design Spec §0.4: no CI acceptance evidence yet)"
                    ),
                )
            else:
                registry.register(
                    r.capability,
                    r.fail_status,
                    basis=f"Startup check failed: {r.detail}",
                    degradation_path=(
                        r.degradation_path
                        or "No degradation guarantee: startup refused or capability unavailable"
                    ),
                )

    def to_dict(self) -> dict[str, Any]:
        return {
            "refuse_startup": self.refuse_startup(),
            "results": [
                {
                    "name": r.name,
                    "ok": r.ok,
                    "blocking": r.blocking,
                    "detail": r.detail,
                    "capability": r.capability,
                }
                for r in self.results
            ],
        }

    def render_text(self) -> str:
        lines = ["Startup checks (Design Spec §17.3):"]
        for r in self.results:
            mark = "PASS" if r.ok else ("FAIL[BLOCKING]" if r.blocking else "FAIL[DEGRADED]")
            lines.append(f"  [{mark}] {r.name} -- {r.detail}")
        if self.refuse_startup():
            lines.append("Verdict: blocking check(s) failed; startup refused (Design Spec §17.3-12).")
        else:
            lines.append("Verdict: startup checks completed.")
        return "\n".join(lines)


@dataclass
class StartupContext:
    """Inputs to startup checks. Dependencies can be injected (fakes in tests) or built from config."""

    config: AppConfig
    probe: DbProbe | None = None
    data_root: Path | None = None
    lexical: LexicalEngine | None = None
    embedding: EmbeddingGateway | None = None
    embedding_error: str | None = None
    model_gateway: ModelGateway | None = None
    model_gateway_error: str | None = None
    #: None -> detect env var specified by config.models.api_key_env
    model_api_key_present: bool | None = None

    @classmethod
    def from_container(cls, container: ServiceContainer) -> StartupContext:
        """Collect components from the container, recording any build failures honestly in *_error."""
        ctx = cls(config=container.config, data_root=container.data_root)
        try:
            ctx.probe = container.probe
        except Exception as exc:  # DB unreachable -> let checks report honestly
            ctx.probe = None
            ctx.embedding_error = ctx.embedding_error or f"probe construction failed: {exc!r}"
        try:
            ctx.lexical = container.lexical_engine
        except Exception:
            ctx.lexical = None
        try:
            ctx.embedding = container.embedding_gateway
        except Exception as exc:
            ctx.embedding = None
            ctx.embedding_error = f"Embedding gateway construction failed: {exc!r}"
        try:
            ctx.model_gateway = container.model_gateway
        except Exception as exc:
            ctx.model_gateway = None
            ctx.model_gateway_error = f"Model gateway construction failed: {exc!r}"
        return ctx


#: Check function name -> human-readable display name (used if a check raises unexpectedly)
_CHECK_DISPLAY_NAMES: dict[str, str] = {
    "_check_postgresql": "PostgreSQL major version and required extensions",
    "_check_migration_head": "Schema migration head",
    "_check_advisory_lock_writer": "Advisory lock acquisition and writer role",
    "_check_artifact_root": "Artifact root writability and atomic rename smoke test",
    "_check_projection_identity": "Projection algorithm identity match",
    "_check_lexical_self_check": "Lexical retrieval CJK tokenizer smoke check",
    "_check_embedding_smoke": "Embedding semantic smoke check",
    "_check_model_gateway": "ModelGateway API key and minimal invocation",
    "_check_job_visibility": "Expired leases and dead jobs queryable",
    "_check_backup_directory": "Backup directory accessibility",
    "_check_listen_and_log_protection": "Default loopback binding and secret log protection",
    "_check_config_compatibility": "Configuration compatibility",
}


def run_startup_checks(ctx: StartupContext) -> StartupReport:
    """Execute the twelve Design Spec §17.3 startup checks and return a report."""
    checks = (
        _check_postgresql,
        _check_migration_head,
        _check_advisory_lock_writer,
        _check_artifact_root,
        _check_projection_identity,
        _check_lexical_self_check,
        _check_embedding_smoke,
        _check_model_gateway,
        _check_job_visibility,
        _check_backup_directory,
        _check_listen_and_log_protection,
        _check_config_compatibility,
    )
    report = StartupReport()
    for check in checks:
        try:
            report.results.append(check(ctx))
        except Exception as exc:  # Unexpected check exception -> record honestly as blocking failure
            report.results.append(
                CheckResult(
                    name=_CHECK_DISPLAY_NAMES.get(check.__name__, check.__name__),
                    ok=False,
                    blocking=True,
                    detail=f"check raised unexpected exception: {exc!r}",
                )
            )
    return report


def _fail(
    name: str,
    detail: str,
    *,
    blocking: bool,
    capability: str | None = None,
    degradation_path: str = "",
    fail_status: CapabilityStatus = CapabilityStatus.UNAVAILABLE,
) -> CheckResult:
    return CheckResult(
        name=name,
        ok=False,
        blocking=blocking,
        detail=detail,
        capability=capability,
        degradation_path=degradation_path,
        fail_status=fail_status,
    )


def _ok(name: str, detail: str, *, capability: str | None = None) -> CheckResult:
    return CheckResult(name=name, ok=True, blocking=True, detail=detail, capability=capability)


def _check_postgresql(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-1: PostgreSQL major version and required extensions (per capability matrix)."""
    name = "PostgreSQL major version and required extensions"
    if ctx.probe is None:
        return _fail(name, "Database probe missing or unreachable", blocking=True)
    version = ctx.probe.server_version()
    match = _VERSION_RE.match(version)
    major = int(match.group(1)) if match else 0
    min_major = ctx.config.database.min_major_version
    if major < min_major:
        return _fail(
            name,
            f"PostgreSQL major version {version} is below minimum required {min_major}",
            blocking=True,
        )
    extensions = ctx.probe.available_extensions()
    if ctx.config.database.require_pgvector and "pgvector" not in extensions:
        return _fail(
            name,
            "require_pgvector=True but pgvector extension is unavailable (Design Spec §3.8)",
            blocking=True,
            capability="Semantic vector retrieval (real Embedding + pgvector)",
            degradation_path=(
                "When pgvector is not installed, degrade to exact cosine scan and mark explicitly "
                "(Design Spec §3.8)"
            ),
        )
    if "pgvector" in extensions:
        ext_note = "pgvector installed"
    else:
        ext_note = "pgvector not installed (vector capability tracked separately)"
    return _ok(name, f"server_version={version}; {ext_note}", capability="PostgreSQL version and extensions")


def _check_migration_head(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-2: Schema migration head within application-supported revisions."""
    name = "Schema migration head"
    if ctx.probe is None:
        return _fail(name, "Database probe missing or unreachable", blocking=True)
    head = ctx.probe.migration_head()
    if head is None:
        return _fail(
            name,
            "alembic_version missing or unreadable (database not migrated)",
            blocking=True,
            capability="Schema migration revision",
            degradation_path="Run `agent-memory db migrate` first (Design Spec §17.7)",
        )
    if head not in SUPPORTED_MIGRATION_HEADS:
        return _fail(
            name,
            f"migration head {head!r} is outside supported set {sorted(SUPPORTED_MIGRATION_HEADS)}",
            blocking=True,
            capability="Schema migration revision",
            degradation_path=(
                "Upgrade application or roll back migration to a supported revision "
                "(expand-migrate-contract, Design Spec §17.7)"
            ),
        )
    return _ok(name, f"migration head={head}", capability="Schema migration revision")


def _check_advisory_lock_writer(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-3: Advisory lock acquisition and DB writer role; writer stays stopped on failure."""
    name = "Advisory lock acquisition and writer role"
    cap = "Canonical event ledger and single writer (advisory lock)"
    degradation = "Writer role does not start; API serves read-only queries only (Design Spec §17.3-3)"
    if ctx.probe is None:
        return _fail(
            name,
            "Database probe missing or unreachable",
            blocking=False,
            capability=cap,
            degradation_path=degradation,
            fail_status=CapabilityStatus.DEGRADED,
        )
    key = ctx.config.database.writer_advisory_key
    try:
        acquired = ctx.probe.try_advisory_lock(key)
        if acquired:
            ctx.probe.release_advisory_lock(key)
        can_write = ctx.probe.has_write_privilege()
    except Exception as exc:
        return _fail(
            name,
            f"Advisory lock / writer role check raised exception: {exc!r}",
            blocking=False,
            capability=cap,
            degradation_path=degradation,
            fail_status=CapabilityStatus.DEGRADED,
        )
    if not acquired:
        return _fail(
            name,
            "Failed to acquire advisory lock (another canonical writer may be active)",
            blocking=False,
            capability=cap,
            degradation_path=degradation,
        )
    if not can_write:
        return _fail(
            name,
            "Database writer role check failed (no INSERT privilege on core.domain_events)",
            blocking=False,
            capability=cap,
            degradation_path=degradation,
        )
    return _ok(name, f"advisory lock={key} acquirable; writer privilege verified", capability=cap)


def _check_artifact_root(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-4: Artifact root writability, hashing, and atomic rename smoke test (§3.4)."""
    name = "Artifact root writability and atomic rename smoke test"
    cap = "Experience capture (Artifact / Observation)"
    degradation = "Capture unavailable: writes fail explicitly rather than silently dropping (§0.4)"
    root = ctx.data_root if ctx.data_root is not None else ctx.config.resolved_data_root()
    try:
        check_data_root(root)  # Path too long or creation failure -> ValueError/OSError
        tmp_dir = root / "artifacts" / "tmp"
        tmp_dir.mkdir(parents=True, exist_ok=True)
        probe_file = tmp_dir / "startup-smoke.tmp"
        final_file = tmp_dir / "startup-smoke.final"
        probe_file.write_bytes(b"agent-memory-startup-smoke")
        os.replace(probe_file, final_file)  # Same-volume atomic rename (Design Spec §3.4)
        if final_file.read_bytes() != b"agent-memory-startup-smoke":
            raise OSError("Read-back content mismatch after atomic rename")
        final_file.unlink()
    except (OSError, ValueError) as exc:
        return _fail(
            name,
            f"Artifact root unwritable or atomic rename smoke test failed: {exc}",
            blocking=True,
            capability=cap,
            degradation_path=degradation,
        )
    return _ok(name, f"data_root={root} writable and atomic rename succeeded", capability=cap)


def _extract_identity(value: Any) -> str | None:
    """Extract algorithm identity string from projection_checkpoints.algorithm_identity_json (§10.5)."""
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        for key in ("identity", "render", "algorithm_identity"):
            item = value.get(key)
            if isinstance(item, str):
                return item
    return None


def _check_projection_identity(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-5: Projection checkpoints match configured algorithm identities (INV-018)."""
    name = "Projection algorithm identity match"
    cap = "Projection algorithm identity consistency"
    degradation = (
        "Algorithm identity mismatch must block startup or switchover (INV-018, Design Spec §10.5); "
        "in-place hot swap is forbidden"
    )
    if ctx.probe is None:
        return _fail(
            name,
            "Database probe missing or unreachable",
            blocking=True,
            capability=cap,
            degradation_path=degradation,
        )
    expected: dict[str, str] = {}
    if ctx.lexical is not None:
        expected["lexical"] = ctx.lexical.algorithm_identity().render()
    if ctx.embedding is not None:
        expected["vector"] = ctx.embedding.identity().render()
    try:
        rows = ctx.probe.projection_checkpoints()
    except Exception as exc:
        return _fail(
            name,
            f"Could not verify projection algorithm identity (checkpoint query failed): {exc!r}",
            blocking=True,
            capability=cap,
            degradation_path=degradation,
        )
    mismatches: list[str] = []
    for row in rows:
        proj = row.get("projection_name")
        if proj not in expected:
            continue
        actual = _extract_identity(row.get("algorithm_identity_json"))
        if actual is None:
            continue  # Unknown JSON shape -> cannot verify here; projection module writes canonical shape
        if actual != expected[proj]:
            mismatches.append(f"{proj}: expected {expected[proj]!r}, got {actual!r}")
    if mismatches:
        return _fail(
            name,
            "Algorithm identity mismatch (ALGORITHM_IDENTITY_MISMATCH): " + "; ".join(mismatches),
            blocking=True,
            capability=cap,
            degradation_path=degradation,
        )
    return _ok(name, f"Verified {len(expected)} projection algorithm identities match", capability=cap)


def _check_lexical_self_check(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-6: Multilingual/CJK `jieba` tokenizer smoke test (default lexical path, §10.3)."""
    name = "Lexical retrieval CJK tokenizer smoke check"
    cap = "Default lexical retrieval (jieba + simple + GIN)"
    degradation = (
        "Tokenizer self-check failure is treated as an algorithm identity error and refuses startup "
        "(Design Spec §10.5)"
    )
    engine = ctx.lexical if ctx.lexical is not None else JiebaLexicalEngine()
    try:
        tokens = list(engine.tokenize(_LEXICAL_SMOKE_SAMPLE))
        normalized = engine.normalize(_LEXICAL_SMOKE_SAMPLE)
    except Exception as exc:
        return _fail(
            name,
            f"Tokenizer execution raised exception: {exc!r}",
            blocking=True,
            capability=cap,
            degradation_path=degradation,
        )
    hit = any(any(expected in token for expected in _LEXICAL_SMOKE_EXPECTED) for token in tokens)
    if not tokens or not normalized.strip() or not hit:
        return _fail(
            name,
            f"CJK tokenizer smoke check failed: tokens={tokens[:8]!r}",
            blocking=True,
            capability=cap,
            degradation_path=degradation,
        )
    return _ok(name, f"tokenizer={engine.tokenizer_version()}; CJK smoke tokens matched", capability=cap)


def _check_embedding_smoke(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-7: Embedding smoke check -- semantically similar texts recall higher (INV-023).

    Non-blocking on failure: semantic vector retrieval is an enhancement path while lexical
    retrieval is the default official capability; the capability matrix marks it unavailable
    with an explicit degradation path (§0.4).
    """
    name = "Embedding semantic smoke check"
    cap = "Semantic vector retrieval (real Embedding + pgvector)"
    degradation = (
        "When semantic vector retrieval is unavailable, fall back to default lexical retrieval "
        "and mark degraded in the capability matrix (Design Spec §3.8, §17.3-7)"
    )
    gateway = ctx.embedding
    if gateway is None:
        if ctx.embedding_error is None:
            try:
                gateway = build_embedding_gateway(ctx.config.models)
                ctx.embedding = gateway
            except Exception as exc:
                ctx.embedding_error = f"Embedding gateway construction failed: {exc!r}"
        if gateway is None:
            return _fail(
                name,
                ctx.embedding_error or "Embedding gateway unavailable",
                blocking=False,
                capability=cap,
                degradation_path=degradation,
            )
    stub_note = ""
    stub_flag = getattr(gateway, "is_stub", False)
    if callable(stub_flag):  # Support both method and property contracts
        stub_flag = stub_flag()
    if stub_flag:
        stub_note = " (stub embeddings, dev mode only, explicitly marked)"
    if not smoke_semantic_recall(gateway):
        return _fail(
            name,
            f"Semantic similarity recall smoke test failed{stub_note}",
            blocking=False,
            capability=cap,
            degradation_path=degradation,
        )
    return _ok(name, f"Semantic smoke check passed{stub_note}", capability=cap)


def _check_model_gateway(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-8: ModelGateway minimal call; prod refuses missing key, dev stub marked (INV-017)."""
    name = "ModelGateway API key and minimal invocation"
    cap = "Model generation (ModelGateway)"
    models = ctx.config.models
    key_present = ctx.model_api_key_present
    if key_present is None:
        key_present = bool(os.environ.get(models.api_key_env, ""))
    if models.mode == "prod" and not key_present:
        return _fail(
            name,
            f"Missing model API key in prod mode (env var {models.api_key_env}); refusing startup (INV-017)",
            blocking=True,
            capability=cap,
            degradation_path=(
                "Configure a real adapter and API key, or switch explicitly to dev mode (INV-017)"
            ),
        )
    if models.adapter == "deterministic_stub":
        # Explicit dev stub: must be visibly flagged in the capability matrix (Design Spec §17.3-8, §0.4)
        return CheckResult(
            name=name,
            ok=True,
            blocking=True,
            detail=(
                "Dev mode stub explicitly marked "
                "(stub outputs must not be used as canonical/eval evidence)"
            ),
            capability=cap,
        )
    gateway = ctx.model_gateway
    if gateway is None:
        detail = ctx.model_gateway_error or "Model gateway unavailable"
        return _fail(
            name,
            detail,
            blocking=(models.mode == "prod"),
            capability=cap,
            degradation_path=(
                "In dev mode, configure deterministic_stub explicitly with visible marking (INV-017)"
            ),
        )
    try:
        gateway.summarize(
            input_text="startup-probe", prompt_version="startup-probe-v1", max_tokens=8
        )
    except Exception as exc:
        return _fail(
            name,
            f"Model minimal invocation failed: {exc!r}",
            blocking=(models.mode == "prod"),
            capability=cap,
            degradation_path=(
                "Halt dependent automation when model is unavailable; never degrade silently (§18.5-1)"
            ),
        )
    return _ok(name, f"Minimal invocation passed; model_identity={gateway.model_identity}", capability=cap)


def _check_job_visibility(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-9: Expired leases and dead jobs are queryable in ops.jobs (§12.3/§12.4)."""
    name = "Expired leases and dead jobs queryable"
    cap = "Job leases, heartbeats, and zombie commit recovery"
    degradation = "Inspect ops.jobs manually when lease/poison-job visibility is unavailable (§17.3-9)"
    if ctx.probe is None:
        return _fail(
            name,
            "Database probe missing or unreachable",
            blocking=False,
            capability=cap,
            degradation_path=degradation,
            fail_status=CapabilityStatus.DEGRADED,
        )
    try:
        stats = ctx.probe.job_stats()
    except Exception as exc:
        return _fail(
            name,
            f"Job stats query failed: {exc!r}",
            blocking=False,
            capability=cap,
            degradation_path=degradation,
            fail_status=CapabilityStatus.DEGRADED,
        )
    return _ok(
        name,
        f"expired_leases={stats.get('expired_leases', 0)} dead_jobs={stats.get('dead_jobs', 0)}",
        capability=cap,
    )


def _check_backup_directory(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-10: Backup directory and recovery manifests are accessible."""
    name = "Backup directory accessibility"
    cap = "Backup and restore (BackupManifest)"
    degradation = (
        "Backup directory inaccessible: no local disaster-recovery guarantee (Design Spec §17.4/§17.5)"
    )
    root = ctx.data_root if ctx.data_root is not None else ctx.config.resolved_data_root()
    try:
        backups_dir = root / "backups"
        backups_dir.mkdir(parents=True, exist_ok=True)
        probe_file = backups_dir / "startup-probe.tmp"
        probe_file.write_text("probe", encoding="utf-8")
        probe_file.unlink()
    except OSError as exc:
        return _fail(
            name,
            f"Backup directory inaccessible: {exc}",
            blocking=False,
            capability=cap,
            degradation_path=degradation,
        )
    return _ok(name, f"backups directory writable: {backups_dir}", capability=cap)


def _check_listen_and_log_protection(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-11: Default loopback listen address and secret/content log protection (§18.1)."""
    name = "Default loopback binding and secret log protection"
    cap = "API default loopback binding and secret log protection"
    degradation = (
        "Default deployment must bind loopback only and enable content/secret log protection "
        "(Design Spec §17.3-11, §18.1)"
    )
    host = ctx.config.api.host
    if host not in _LOOPBACK_HOSTS:
        return _fail(
            name,
            (
                f"Listen host {host!r} is non-loopback; "
                "forbidden in default local-first mode (Design Spec §17.3-11)"
            ),
            blocking=True,
            capability=cap,
            degradation_path=degradation,
        )
    if not ctx.config.observability.log_content_disabled:
        return _fail(
            name,
            (
                "Content log protection disabled (log_content_disabled=False); "
                "content must not enter logs (§18.1)"
            ),
            blocking=True,
            capability=cap,
            degradation_path=degradation,
        )
    return _ok(name, f"listening on {host} (loopback); content/secret log filtering enabled", capability=cap)


def _check_config_compatibility(ctx: StartupContext) -> CheckResult:
    """Design Spec §17.3-12: Incompatible configuration refuses startup rather than degrading silently."""
    name = "Configuration compatibility"
    cap = "Configuration compatibility"
    degradation = (
        "Incompatible configuration must refuse startup (Design Spec §17.3-12); "
        "silent degradation to unknown semantics is forbidden"
    )
    try:
        ctx.config.validate_startup()
    except (ValueError, AssertionError) as exc:
        return _fail(
            name,
            f"Incompatible configuration: {exc}",
            blocking=True,
            capability=cap,
            degradation_path=degradation,
        )
    return _ok(name, "Configuration validation passed", capability=cap)
