"""Alembic migration environment (Design Spec §6, §17.2).

- `target_metadata` is sourced from `agent_memory.infrastructure.db.Base.metadata`.
- DSN resolution precedence (aligned with Design Spec §17.2 configuration precedence):
  1. `alembic -x dsn=<url>`
  2. Environment variable `AGENT_MEMORY_TEST_DSN`
  3. Environment variable `AGENT_MEMORY_DSN`
  4. `sqlalchemy.url` in `alembic.ini` (when explicitly set; compatible with test fixture injection)
  5. `agent_memory.config.AppConfig.database.dsn` (including `AGENT_MEMORY__DATABASE__DSN`)
- Offline mode emits SQL without connecting; online mode executes against a live connection.
"""

from __future__ import annotations

import os
import sys
from logging.config import fileConfig
from pathlib import Path

from alembic import context
from sqlalchemy import create_engine, pool

# migrations/ is not installed as a package: ensure agent_memory is importable from the source tree
_REPO_ROOT = Path(__file__).resolve().parents[1]
_SRC_ROOT = _REPO_ROOT / "src"
if str(_SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(_SRC_ROOT))

from agent_memory.infrastructure.db import Base  # noqa: E402

config = context.config

if config.config_file_name is not None and not context.is_offline_mode():
    try:
        fileConfig(config.config_file_name)
    except Exception:  # Support shim configs without logging sections (used by tests/conftest.py)
        pass

target_metadata = Base.metadata

#: Default migration DSN (dev database; overridden in tests via AGENT_MEMORY_TEST_DSN or -x dsn=)
_DEFAULT_DSN = "postgresql+psycopg://agent_memory_migrator:agent_memory_dev@127.0.0.1:5432/agent_memory_dev"


def _normalize_dsn(dsn: str) -> str:
    """Normalize DSN to use the psycopg3 driver (Design Spec §3.1: psycopg 3.x)."""
    if dsn.startswith("postgresql://"):
        return "postgresql+psycopg://" + dsn[len("postgresql://") :]
    return dsn


def _resolve_dsn() -> str:
    """Resolve the target migration DSN according to precedence rules."""
    x_args = context.get_x_argument(as_dictionary=True)
    if x_args.get("dsn"):
        return _normalize_dsn(str(x_args["dsn"]))
    env_dsn = os.environ.get("AGENT_MEMORY_TEST_DSN") or os.environ.get("AGENT_MEMORY_DSN")
    if env_dsn:
        return _normalize_dsn(env_dsn)
    ini_dsn = config.get_main_option("sqlalchemy.url", "") or ""
    if ini_dsn.strip() and "%(" not in ini_dsn:
        return _normalize_dsn(ini_dsn.strip())
    try:
        from agent_memory.config import load_config

        return _normalize_dsn(load_config().database.dsn)
    except Exception:  # Fall back to the dev DSN if config loading fails so migrations remain runnable
        return _DEFAULT_DSN


def run_migrations_offline() -> None:
    """Offline mode: emit SQL without connecting (Design Spec §6 requires offline SQL generation)."""
    context.configure(
        url=_resolve_dsn(),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
        include_schemas=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Online mode: execute migrations against a live database connection."""
    engine = create_engine(_resolve_dsn(), poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            compare_type=True,
            include_schemas=True,
        )
        with context.begin_transaction():
            context.run_migrations()
    engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
