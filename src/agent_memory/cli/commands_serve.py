"""serve command (Design Spec §17.3 startup checks, §3.6 graceful shutdown, §3.1 default asyncio loop).

- Blocking startup check failure -> refuse startup (Design Spec §17.3-12);
- uvicorn `loop="asyncio"`: avoids uvloop (Design Spec §3.1, Unix-only);
- Graceful shutdown (Design Spec §3.6): `POST /admin/stop` loopback endpoint, database
  control flag, and POSIX signals (uvicorn built-in SIGINT/SIGTERM) all converge on StopSignal.
"""

from __future__ import annotations

import socket
import threading
from pathlib import Path

from agent_memory.api.container import ServiceContainer
from agent_memory.api.main import create_app
from agent_memory.api.startup import StartupContext, run_startup_checks
from agent_memory.cli.commands_admin import db_stop_requested
from agent_memory.config import AppConfig, load_config


def serve(
    *,
    host: str | None = None,
    port: int | None = None,
    data_root: Path | None = None,
    skip_checks: bool = False,
    check_only: bool = False,
    with_worker: bool = True,
) -> int:
    """Start the API server (and optional embedded local worker). Returns process exit code."""
    config = _resolve_config(host=host, port=port, data_root=data_root)
    container = ServiceContainer(config)
    if not skip_checks:
        report = run_startup_checks(StartupContext.from_container(container))
        container.startup_report = report
        report.publish(container.capability_registry)
        print(report.render_text())
        if report.refuse_startup():
            print("Startup refused (Design Spec §17.3-12): fix blocking checks and retry.")
            return 1
    else:
        print("Warning: startup checks skipped (--skip-checks, debugging only).")
    if check_only:
        return 0

    # Eagerly acquire the single-writer advisory lock (ADR-0004) before accepting traffic or
    # launching the embedded background worker, preventing lock races in local monolith mode.
    ledger_writer = container.ledger_writer
    embedded_runtime = None
    embedded_scheduler = None
    worker_thread: threading.Thread | None = None
    if with_worker:
        from agent_memory.domain.enums import JobType
        from agent_memory.workers.bootstrap import build_worker
        from agent_memory.workers.scheduler import SCANNER_SPECS, ScannerSpec, TaskScheduler

        embedded_runtime = build_worker(
            config,
            ledger_writer=ledger_writer,
            poll_interval_seconds=0.2,
        )
        local_specs = tuple(
            ScannerSpec("projection_catch_up", JobType.PROJECTION_CATCH_UP, 1)
            if spec.name == "projection_catch_up"
            else spec
            for spec in SCANNER_SPECS
        )
        embedded_scheduler = TaskScheduler(
            queue=embedded_runtime.queue,
            engine=embedded_runtime.engine,
            owner_id=f"serve-{socket.gethostname()}",
            clock=embedded_runtime.clock,
            idgen=embedded_runtime.idgen,
            specs=local_specs,
        )
        embedded_scheduler.start()
        worker_thread = threading.Thread(
            target=embedded_runtime.runner.run_forever,
            name="embedded-worker-runner",
            daemon=True,
        )
        worker_thread.start()

    app = create_app(container, config=config)
    try:
        return _run_uvicorn(app, config, container)
    finally:
        if embedded_scheduler is not None:
            embedded_scheduler.stop()
        if embedded_runtime is not None:
            embedded_runtime.runner.request_stop()
        if worker_thread is not None:
            worker_thread.join(timeout=5.0)
        if embedded_runtime is not None:
            embedded_runtime.close()
        container.close()


def _resolve_config(
    *, host: str | None, port: int | None, data_root: Path | None
) -> AppConfig:
    config = load_config()
    if host is not None:
        config.api.host = host
    if port is not None:
        config.api.port = port
    if data_root is not None:
        config.data_root = data_root
    return config


def _run_uvicorn(app: object, config: AppConfig, container: ServiceContainer) -> int:
    import uvicorn

    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host=config.api.host,
            port=config.api.port,
            loop="asyncio",  # Design Spec §3.1: do not use uvloop
            log_level=config.observability.log_level.lower(),
        )
    )

    def _watchdog() -> None:
        """Shutdown watchdog: StopSignal (/admin/stop) or DB control flag -> graceful uvicorn exit."""
        dsn = config.database.dsn
        while not container.stop_signal.is_set():
            if db_stop_requested(dsn):
                container.stop_signal.trigger()
                break
            if container.stop_signal.wait(timeout=2.0):
                break
        server.should_exit = True

    watchdog = threading.Thread(target=_watchdog, name="serve-stop-watchdog", daemon=True)
    watchdog.start()
    server.run()  # Handles SIGINT/SIGTERM on POSIX; CTRL_C raises KeyboardInterrupt on Windows
    print("Server shut down gracefully (Design Spec §3.6).")
    return 0
