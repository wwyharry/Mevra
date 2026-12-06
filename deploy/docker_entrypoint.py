"""Docker container entrypoint: idempotently initialize PostgreSQL and start AgentMemory API."""

from __future__ import annotations

import os
import sys
import time

import psycopg

from agent_memory.cli import commands_db, commands_serve


def _wait_for_postgres(admin_dsn: str, *, retries: int = 30, delay: float = 2.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            with psycopg.connect(admin_dsn, connect_timeout=3):
                return
        except Exception as exc:
            if attempt == retries:
                raise RuntimeError(f"PostgreSQL did not become ready: {exc}") from exc
            time.sleep(delay)


def main() -> int:
    admin_dsn = os.environ.get(
        "AGENT_MEMORY_ADMIN_DSN",
        "postgresql://agent_memory_migrator:agent_memory_dev@postgres:5432/postgres",
    )
    db_name = os.environ.get("AGENT_MEMORY_DB_NAME", "agent_memory_dev")
    role = os.environ.get("AGENT_MEMORY_DB_ROLE", "agent_memory")
    password = os.environ.get("AGENT_MEMORY_DB_PASSWORD", "agent_memory_dev")
    host = os.environ.get("AGENT_MEMORY_API__HOST", "0.0.0.0")
    port = int(os.environ.get("AGENT_MEMORY_API__PORT", "8760"))

    _wait_for_postgres(admin_dsn)
    init_rc = commands_db.db_init(
        admin_dsn=admin_dsn,
        db_name=db_name,
        role=role,
        password=password,
    )
    if init_rc != 0:
        return init_rc

    return commands_serve.serve(host=host, port=port, skip_checks=False, check_only=False)


if __name__ == "__main__":
    sys.exit(main())
