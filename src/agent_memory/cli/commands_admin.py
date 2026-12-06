"""Admin commands: capability matrix, redacted config summary, graceful shutdown
(Design Spec §17.3, §17.2, §3.6).

Shutdown protocol (Design Spec §3.6): prefer the loopback admin endpoint `POST /admin/stop`;
if unreachable, write a database control flag (`shutdown_requested` row in
`ops.maintenance_locks`), which serve/worker poll to shut down gracefully.
"""

from __future__ import annotations

import json
from pathlib import Path

import httpx
from sqlalchemy import text

from agent_memory.api.container import ServiceContainer
from agent_memory.api.startup import StartupContext, run_startup_checks
from agent_memory.config import load_config
from agent_memory.infrastructure.db.maintenance_lock import MaintenanceLock

#: Database control flag lock name (Design Spec §3.6: DB control flag triggers shutdown)
STOP_FLAG_LOCK_NAME = "shutdown_requested"

#: Control flag TTL (seconds): expires automatically so stale flags do not stop future instances
STOP_FLAG_TTL_SECONDS = 3600


def print_capability(*, output: Path | None = None, run_checks: bool = False) -> int:
    """Print capability matrix (Design Spec §17.3, §0.4). With --checks, run startup checks first."""
    config = load_config()
    container = ServiceContainer(config)
    if run_checks:
        report = run_startup_checks(StartupContext.from_container(container))
        container.startup_report = report
        report.publish(container.capability_registry)
        print(report.render_text())
        print()
    markdown = container.capability_registry.render_markdown()
    if output is not None:
        output.write_text(markdown, encoding="utf-8")
        print(f"Capability matrix written to {output}")
    else:
        print(markdown)
    return 0


def show_config() -> int:
    """Print redacted configuration summary (Design Spec §17.2: no secrets, DSN password masked)."""
    config = load_config()
    print(json.dumps(config.redacted_summary(), ensure_ascii=False, indent=2, default=str))
    return 0


def request_stop(
    *, host: str | None = None, port: int | None = None, use_db_flag: bool = False
) -> int:
    """Trigger graceful shutdown (Design Spec §3.6): loopback endpoint first, fallback to DB control flag."""
    config = load_config()
    target_host = host or config.api.host
    target_port = port or config.api.port
    if not use_db_flag:
        if stop_via_endpoint(target_host, target_port):
            print(f"Shutdown triggered via loopback endpoint: http://{target_host}:{target_port}/admin/stop")
            return 0
        print("Loopback endpoint unreachable, falling back to database control flag...")
    if stop_via_db_flag(config.database.dsn):
        print(f"Database control flag written ({STOP_FLAG_LOCK_NAME}); service will shut down gracefully")
        return 0
    print("Failed to trigger shutdown: endpoint unreachable and database control flag write failed")
    return 1


def stop_via_endpoint(host: str, port: int, *, timeout_seconds: float = 5.0) -> bool:
    """Trigger shutdown via loopback admin endpoint (Design Spec §3.6). Returns True on success."""
    url = f"http://{host}:{port}/admin/stop"
    try:
        with httpx.Client(trust_env=False, timeout=timeout_seconds) as client:
            resp = client.post(url)
    except httpx.HTTPError:
        return False
    return resp.status_code == 200


def stop_via_db_flag(dsn: str, *, owner_id: str = "cli-stop") -> bool:
    """Write database control flag (Design Spec §3.6). Polled by serve/worker via `db_stop_requested`."""
    from agent_memory.infrastructure.db.session import build_engine

    engine = build_engine(dsn)
    try:
        with engine.begin() as conn:
            handle = MaintenanceLock(conn).try_acquire(
                STOP_FLAG_LOCK_NAME,
                owner_id=owner_id,
                ttl_seconds=STOP_FLAG_TTL_SECONDS,
            )
        return handle is not None
    finally:
        engine.dispose()


def db_stop_requested(dsn: str) -> bool:
    """Check whether the database control flag is present (polled by serve/worker, Design Spec §3.6)."""
    from agent_memory.infrastructure.db.session import build_engine

    engine = build_engine(dsn)
    try:
        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT 1 FROM ops.maintenance_locks WHERE lock_name = :name"),
                {"name": STOP_FLAG_LOCK_NAME},
            ).first()
        return row is not None
    except Exception:
        return False
    finally:
        engine.dispose()
