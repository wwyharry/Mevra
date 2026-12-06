"""worker command (Design Spec §12 background jobs, §3.6 graceful shutdown).

Launches WorkerRunner + Scheduler for the selected job types. Runtime contract
(`workers/registry.py`):

- Business modules expose `register_handlers(registry: HandlerRegistry) -> None`,
  registered centrally by `workers.bootstrap.build_registry` (missing modules do not
  crash and are truthfully reflected in the capability matrix);
- Runtime is assembled by `workers.bootstrap.build_worker` (WorkerRunner) and
  `workers.scheduler.TaskScheduler` (single-instance via maintenance lock); missing
  components report explicit errors instead of pretending availability (Design Spec §0.4).

Shutdown (Design Spec §3.6): StopSignal (signals/loopback endpoint) and database control
flag converge; on stop -> stop claiming new jobs -> finish short jobs to checkpoint ->
release leases (managed by runner).
"""

from __future__ import annotations

import threading
from pathlib import Path

from agent_memory.api.container import ServiceContainer
from agent_memory.api.startup import StartupContext, run_startup_checks
from agent_memory.cli.commands_admin import db_stop_requested
from agent_memory.config import load_config
from agent_memory.domain.enums import JobType
from agent_memory.domain.errors import ProtocolError
from agent_memory.workers.bootstrap import build_worker
from agent_memory.workers.scheduler import TaskScheduler


def run_worker(
    *,
    job_types: tuple[str, ...] = (),
    data_root: Path | None = None,
    skip_checks: bool = False,
) -> int:
    """Start the worker process. Returns process exit code."""
    config = load_config()
    if data_root is not None:
        config.data_root = data_root
    container = ServiceContainer(config)
    if not skip_checks:
        report = run_startup_checks(StartupContext.from_container(container))
        container.startup_report = report
        report.publish(container.capability_registry)
        print(report.render_text())
        if report.refuse_startup():
            print("Startup refused (Design Spec §17.3-12): fix blocking checks and retry.")
            return 1

    # Runtime is assembled centrally via workers.bootstrap (registry auto-registers module handlers;
    # missing HANDLER_MODULES do not crash, per the workers/registry.py contract)
    try:
        resolved_types = tuple(JobType.safe_parse(t) for t in job_types) if job_types else None
    except ProtocolError as exc:
        print(f"Unknown job type: {exc.detail}")
        return 1

    try:
        runtime = build_worker(config, job_types=resolved_types)
    except Exception as exc:
        print(f"Failed to assemble worker runtime: {exc}")
        return 1

    scheduler = TaskScheduler(
        queue=runtime.queue,
        engine=runtime.engine,
        owner_id=runtime.runner.worker_id,
        clock=runtime.clock,
        idgen=runtime.idgen,
    )

    stop_watchdog = threading.Thread(
        target=_watchdog,
        args=(container, config.database.dsn),
        name="worker-stop-watchdog",
        daemon=True,
    )
    stop_watchdog.start()
    try:
        if scheduler.start():  # Periodic tasks only trigger durable scans (Design Spec §12.6)
            print("Scheduler acquired maintenance lock and started.")
        else:
            print("Scheduler maintenance lock is held by another instance; running worker only.")
        runtime.runner.run_forever()  # Claim/execute/commit loop (Design Spec §12.2/§12.3)
    finally:
        scheduler.stop()
        container.stop_signal.trigger()
        runtime.close()
        container.close()
        print("Worker shut down gracefully (Design Spec §3.6).")
    return 0


def _watchdog(container: ServiceContainer, dsn: str) -> None:
    """Shutdown watchdog (Design Spec §3.6): DB control flag -> trigger StopSignal."""
    while not container.stop_signal.is_set():
        if db_stop_requested(dsn):
            container.stop_signal.trigger()
            break
        if container.stop_signal.wait(timeout=2.0):
            break
