"""Database commands: create DB/role, run migrations, run capability self-checks
(Design Spec §3.9, §17.7).

Pure-Python cross-platform implementation (Design Spec §3.11 prohibition: never rely on
shell scripts as the sole installation path):

- `db init`: connect to admin database (default `postgres`) -> idempotently create role
  and database (skip if present) -> migrate Alembic to head (expand-migrate-contract,
  Design Spec §17.7) -> grant minimal DML privileges to runtime role (no DDL, Design Spec
  §6.1-4) -> run startup capability self-checks (Design Spec §17.3);
- `db migrate`: run Alembic migrations to head;
- `db status`: display current/target migration revisions and key table row counts.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, make_url

#: Schemas managed by migrations (Design Spec §6.1)
_SCHEMAS = ("core", "evolution", "projection", "ops", "evaluation")

#: Env var fallback for runtime role password (must be explicitly supplied in production)
_ENV_DB_PASSWORD = "AGENT_MEMORY_DB_PASSWORD"

#: System bootstrap Scope / Actor inserted idempotently on initial DB setup
#: (breaks the FK chicken-and-egg cycle for the first create_scope call on an empty DB)
BOOTSTRAP_SCOPE_ID = "00000000-0000-7000-8000-000000000001"
BOOTSTRAP_ACTOR_ID = "00000000-0000-7000-8000-000000000002"


def db_init(
    *,
    admin_dsn: str | None = None,
    db_name: str = "agent_memory_dev",
    role: str = "agent_memory",
    password: str | None = None,
) -> int:
    """Create DB/role, run migrations, and run capability self-checks (Design Spec §3.9)."""
    from agent_memory.api.container import ServiceContainer
    from agent_memory.api.startup import StartupContext, run_startup_checks
    from agent_memory.config import load_config

    config = load_config()
    admin_url = _admin_url(admin_dsn or config.database.dsn)
    role_password = password or os.environ.get(_ENV_DB_PASSWORD)
    if role_password is None:
        print(
            f"Error: must provide --password or env var {_ENV_DB_PASSWORD} "
            "(do not hardcode secrets in code)"
        )
        return 2

    with psycopg.connect(admin_url, autocommit=True) as conn:
        _ensure_role(conn, role, role_password)
        # Use the admin/migration role as owner (Design Spec §6.1-4: runtime role has no DDL;
        # owning the DB would bypass §15.5 privilege revocations)
        _ensure_database(conn, db_name, _current_user(conn))

    target_url = _libpq_url(make_url(admin_url).set(database=db_name))
    if _run_migrations(target_url) != 0:
        print("Error: Alembic migration failed")
        return 1

    with psycopg.connect(target_url, autocommit=True) as conn:
        _grant_runtime_privileges(conn, role)
        _ensure_bootstrap_identity(conn)

    # Capability self-check (Design Spec §17.3): must target the newly initialized database
    # and runtime role rather than load_config()'s default DSN (which may point elsewhere)
    runtime_sa_url = make_url(_normalize_dsn(admin_dsn or config.database.dsn)).set(
        database=db_name, username=role, password=role_password
    )
    config.database.dsn = runtime_sa_url.render_as_string(hide_password=False)
    container = ServiceContainer(config)
    report = run_startup_checks(StartupContext.from_container(container))
    report.publish(container.capability_registry)
    print(report.render_text())
    if report.refuse_startup():
        print(
            "Initialization finished, but startup checks reported blocking failures "
            "(Design Spec §17.3-12)."
        )
        return 1
    print(f"Initialization complete: database={db_name} role={role} migration=head")
    return 0


def db_migrate() -> int:
    """Run Alembic migrations to head (Design Spec §17.7)."""
    from agent_memory.config import load_config

    dsn = load_config().database.dsn
    return _run_migrations(_normalize_dsn(dsn))


def db_status() -> int:
    """Display migration status and key table row counts."""
    from agent_memory.config import load_config

    dsn = _normalize_dsn(load_config().database.dsn)
    ini = _find_alembic_ini()
    heads: list[str] = []
    if ini is not None:
        from alembic.script import ScriptDirectory

        script = ScriptDirectory.from_config(_load_alembic_config(ini))
        heads = list(script.get_heads())
    print(f"alembic heads: {heads or 'unknown (alembic.ini not found)'}")

    engine = create_engine(dsn, pool_pre_ping=True)
    try:
        # Separate connection per query so a single failure does not abort the transaction for others
        try:
            with engine.connect() as conn:
                row = conn.execute(text("SELECT version_num FROM alembic_version")).first()
            print(f"alembic current: {row[0] if row else 'unmigrated'}")
        except Exception:
            print("alembic current: unmigrated (alembic_version missing)")
        for table in ("core.domain_events", "ops.jobs", "core.claims"):
            try:
                with engine.connect() as conn:
                    count = conn.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()
            except Exception:
                count = "unreadable"
            print(f"{table}: {count}")
    finally:
        engine.dispose()
    return 0


# --------------------------------------------------------------------------- #
# Internal helpers
# --------------------------------------------------------------------------- #


def _normalize_dsn(dsn: str) -> str:
    """Normalize to the psycopg3 driver (Design Spec §3.1)."""
    if dsn.startswith("postgresql://"):
        return "postgresql+psycopg://" + dsn[len("postgresql://") :]
    return dsn


def _admin_url(dsn: str) -> str:
    """Admin connection URL targeting the `postgres` database (required to create DBs/roles).

    Returns a libpq-compatible `postgresql://` string (`psycopg.connect` does not accept
    SQLAlchemy's `+psycopg` driver suffix).
    """
    return _libpq_url(
        make_url(_normalize_dsn(dsn)).set(database="postgres")
    )


def _libpq_url(url: URL) -> str:
    """Convert a SQLAlchemy URL to a libpq connection string (strip +driver, percent-encode components).

    Cannot use `render_as_string` directly: SQLAlchemy renders with `safe=' +'`, encoding
    spaces as `+`, which libpq does not decode back to spaces (breaking passwords/DB names
    containing spaces).
    """
    from urllib.parse import quote

    user = quote(url.username or "", safe="")
    password = quote(url.password or "", safe="")
    auth = f"{user}:{password}@" if (user or password) else ""
    host = url.host or "localhost"
    port = f":{url.port}" if url.port else ""
    database = quote(url.database or "", safe="")
    query = ""
    if url.query:
        query = "?" + "&".join(
            f"{quote(str(k), safe='')}={quote(str(v), safe='')}" for k, v in url.query.items()
        )
    return f"postgresql://{auth}{host}{port}/{database}{query}"


def _ensure_role(conn: psycopg.Connection, role: str, password: str) -> None:
    """Idempotently create a login role; sync its password if it already exists (idempotent rotation).

    Escapes password client-side via `sql.Literal` because server-side parameter binding
    produces `PASSWORD $1`, which PostgreSQL rejects in CREATE/ALTER ROLE syntax.
    """
    existing = conn.execute(
        sql.SQL("SELECT 1 FROM pg_roles WHERE rolname = %s"), (role,)
    ).fetchone()
    if existing is not None:
        conn.execute(
            sql.SQL("ALTER ROLE {} WITH LOGIN PASSWORD {}").format(
                sql.Identifier(role), sql.Literal(password)
            )
        )
        print(f"Role already exists: {role} (password updated)")
        return
    conn.execute(
        sql.SQL("CREATE ROLE {} WITH LOGIN PASSWORD {}").format(
            sql.Identifier(role), sql.Literal(password)
        )
    )
    print(f"Created role: {role}")


def _current_user(conn: psycopg.Connection) -> str:
    row = conn.execute(sql.SQL("SELECT current_user")).fetchone()
    return str(row[0]) if row else ""


def _ensure_database(conn: psycopg.Connection, db_name: str, owner: str) -> None:
    """Idempotently create the database (skip if it already exists).

    The owner must be the migration/admin role rather than the runtime role (Design Spec §6.1-4:
    runtime accounts have no DDL by default; table owners implicitly hold all privileges, which
    would invalidate §15.5's REVOKE UPDATE/DELETE restrictions).
    """
    existing = conn.execute(
        sql.SQL("SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = %s"),
        (db_name,),
    ).fetchone()
    if existing is not None:
        current_owner = str(existing[0]) if existing else ""
        if current_owner != owner:
            print(
                f"Warning: database already exists with owner={current_owner} (expected {owner})."
                " Making the runtime role owner grants DDL privileges and bypasses §15.5 revocations;"
                f" fix via: ALTER DATABASE {db_name} OWNER TO {owner}."
            )
        else:
            print(f"Database already exists: {db_name}")
        return
    conn.execute(
        sql.SQL("CREATE DATABASE {} OWNER {}").format(
            sql.Identifier(db_name), sql.Identifier(owner)
        )
    )
    print(f"Created database: {db_name} (owner={owner})")


def _grant_runtime_privileges(conn: psycopg.Connection, role: str) -> None:
    """Grant minimal DML privileges to the runtime role (no DDL, Design Spec §6.1-4, §15.5).

    Design Spec §15.5 boundary: normal app code and the Ledger Writer have no UPDATE/DELETE
    on `core.domain_events`. Because `GRANT ... ON ALL TABLES` includes it, we explicitly
    revoke UPDATE/DELETE afterward; redaction runs exclusively through the restricted
    SECURITY DEFINER function from migration 0003 (EXECUTE only).
    """
    for schema in _SCHEMAS:
        conn.execute(
            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                sql.Identifier(schema), sql.Identifier(role)
            )
        )
        conn.execute(
            sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {} TO {}").format(
                sql.Identifier(schema), sql.Identifier(role)
            )
        )
        conn.execute(
            sql.SQL("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA {} TO {}").format(
                sql.Identifier(schema), sql.Identifier(role)
            )
        )
        conn.execute(
            sql.SQL(
                "ALTER DEFAULT PRIVILEGES IN SCHEMA {} "
                "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {}"
            ).format(sql.Identifier(schema), sql.Identifier(role))
        )
    # Readable migration watermark: startup check (§17.3-2) needs SELECT on alembic_version.
    # The version table may live in a custom schema (search_path/version_table_schema),
    # so grant on its actual schema rather than hardcoding public.
    version_schema = conn.execute(
        sql.SQL(
            "SELECT n.nspname FROM pg_class c"
            " JOIN pg_namespace n ON n.oid = c.relnamespace"
            " WHERE c.relname = 'alembic_version' AND c.relkind = 'r' LIMIT 1"
        )
    ).fetchone()
    if version_schema is not None:
        schema_name = str(version_schema[0])
        conn.execute(
            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                sql.Identifier(schema_name), sql.Identifier(role)
            )
        )
        conn.execute(
            sql.SQL("GRANT SELECT ON TABLE {}.alembic_version TO {}").format(
                sql.Identifier(schema_name), sql.Identifier(role)
            )
        )
    # Design Spec §15.5: revoke UPDATE/DELETE on core.domain_events, retaining SELECT/INSERT only
    conn.execute(
        sql.SQL("REVOKE UPDATE, DELETE ON TABLE core.domain_events FROM {}").format(
            sql.Identifier(role)
        )
    )
    conn.execute(
        sql.SQL("GRANT SELECT, INSERT ON TABLE core.domain_events TO {}").format(
            sql.Identifier(role)
        )
    )
    # Design Spec §15.5: redaction runs via restricted SECURITY DEFINER function (0003); grant EXECUTE only
    function_exists = conn.execute(
        sql.SQL(
            "SELECT to_regprocedure('core.redact_event_payload(bigint, jsonb, text)')"
            " IS NOT NULL"
        )
    ).fetchone()
    if function_exists is not None and function_exists[0]:
        conn.execute(
            sql.SQL(
                "GRANT EXECUTE ON FUNCTION core.redact_event_payload(bigint, jsonb, text)"
                " TO {}"
            ).format(sql.Identifier(role))
        )
    print(f"Granted minimal DML privileges to runtime role: {role} (domain_events: SELECT/INSERT only)")


def _run_migrations(dsn: str) -> int:
    """Run Alembic migrations to head (Design Spec §17.7).

    Passes target DSN via `-x dsn=` (priority 1 in env.py) so `AGENT_MEMORY_TEST_DSN` or
    `AGENT_MEMORY_DSN` env vars cannot redirect migrations to the wrong database.
    """
    import argparse

    from alembic import command

    ini = _find_alembic_ini()
    if ini is None:
        print("Error: alembic.ini not found (set AGENT_MEMORY_ALEMBIC_INI to specify its path)")
        return 1
    cfg = _load_alembic_config(ini)
    cfg.set_main_option("sqlalchemy.url", dsn.replace("%", "%%"))
    cfg.cmd_opts = argparse.Namespace(x=[f"dsn={dsn}"])
    command.upgrade(cfg, "head")
    print("Alembic migration complete: head")
    return 0


def _load_alembic_config(ini: Path) -> Any:
    """Load Alembic config and resolve a relative `script_location` against the ini's parent directory.

    Alembic resolves relative `script_location` paths against cwd; for bundled wheel copies
    it must be anchored to the ini directory so `migrations/` is found from any cwd.
    """
    from alembic.config import Config

    cfg = Config(str(ini))
    location = cfg.get_main_option("script_location") or ""
    if location and not Path(location).is_absolute():
        resolved = (ini.parent / location).resolve()
        if resolved.is_dir():
            cfg.set_main_option("script_location", str(resolved))
    return cfg


def _find_alembic_ini() -> Path | None:
    """Locate alembic.ini: env var -> cwd -> repo root ancestors -> bundled wheel copy."""
    env = os.environ.get("AGENT_MEMORY_ALEMBIC_INI")
    if env:
        candidate = Path(env).expanduser()
        return candidate if candidate.is_file() else None
    candidates = [Path.cwd() / "alembic.ini"]
    here = Path(__file__).resolve()
    for parent in here.parents:
        candidates.append(parent / "alembic.ini")
        if len(candidates) > 8:
            break
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    # `pip install .` scenario: migrations and config are bundled in agent_memory/_bundled/ (M0 check)
    try:
        from importlib import resources

        bundled = resources.files("agent_memory").joinpath("_bundled", "alembic.ini")
        if bundled.is_file():
            return Path(str(bundled))
    except Exception:  # noqa: BLE001 - fall through to caller error if bundled copy is missing
        pass
    return None


def _ensure_bootstrap_identity(conn: Any) -> None:
    """Idempotently seed system bootstrap Scope/Actor so an empty DB can accept create_scope via API."""
    from datetime import UTC, datetime

    now = datetime.now(UTC)
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO core.scopes (scope_id, scope_type, name, policy_json,"
            " created_event_seq, recorded_at)"
            " VALUES (%s, 'project', 'system-bootstrap', '{}'::jsonb, 1, %s)"
            " ON CONFLICT (scope_id) DO NOTHING",
            (BOOTSTRAP_SCOPE_ID, now),
        )
        cur.execute(
            "INSERT INTO core.actors (actor_id, scope_id, actor_type, display_name,"
            " external_key, created_event_seq, recorded_at)"
            " VALUES (%s, %s, 'user', 'System Bootstrap', 'system:bootstrap', 1, %s)"
            " ON CONFLICT (actor_id) DO NOTHING",
            (BOOTSTRAP_ACTOR_ID, BOOTSTRAP_SCOPE_ID, now),
        )
