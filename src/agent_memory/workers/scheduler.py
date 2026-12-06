"""Periodic task scheduler (Design Spec §12.6, §3.5, ADR-005, §12.1).

Design baseline (ADR-005): **the database job table is the source of truth**—APScheduler only
triggers durable scanners periodically, enqueuing scanner jobs with a `dedupe_key` and never
holding unique job state in memory. Any downtime gaps are caught up by database scans on restart
rather than relying on in-memory misfire settings.

Single-instance guarantee (§3.5): competes for a lock in `ops.maintenance_locks`; if acquisition
fails, this instance does not start scheduling. Each trigger renews the lock, and if preempted
the scheduler stops automatically.

Periodic scanner -> job type mapping (§12.6):
- Due VerificationPlans -> `verification_due`
- Lagging projections & stalled rebuilds -> `projection_catch_up`
- Expired shadow DBs & staging artifacts -> `shadow_destroy`
- Deletion resume & residue verification -> `delete_content` (`deletion_resume` / `verify_residues`)
- Retention sweep (deduplicated by policy_id + window) -> `retention_sweep`
- Backups & restore drills -> `backup` / `restore_verify`
- Expired job leases & timed-out attempts -> inline queue sweep (`PostgresJobQueue.sweep_expired`,
  no separate JobType)

Deduplication key per trigger: `scheduler:{name}:{window_start}` (window aligned to interval);
repeated triggers within the same window hit the active-job unique index and do not enqueue
duplicates (§6.15-8).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.engine import Engine

from agent_memory.domain.enums import JobType
from agent_memory.domain.ports import Clock, IdGenerator, JobSpec
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.idgen import IdGenerator as _IdGenerator
from agent_memory.infrastructure.db.job_queue import PostgresJobQueue
from agent_memory.infrastructure.db.maintenance_lock import LockHandle, MaintenanceLock
from agent_memory.infrastructure.db.models_ops import LedgerCheckpoint, ProjectionCheckpoint
from agent_memory.projection.checkpoint import CHECKPOINT_STATUS_SERVING

logger = logging.getLogger("agent_memory.workers.scheduler")

#: Single-instance scheduler maintenance lock name (Design Spec §3.5)
SCHEDULER_LOCK_NAME = "scheduler"


@dataclass(frozen=True, slots=True)
class ScannerSpec:
    """Periodic scanner spec: name, job type, trigger interval, and dedupe window (Design Spec §12.6)."""

    name: str
    job_type: JobType
    interval_seconds: int
    window_seconds: int = 0  # 0 means same as interval_seconds
    payload: dict[str, Any] = field(default_factory=dict)

    @property
    def dedupe_window(self) -> int:
        return self.window_seconds or self.interval_seconds


#: Design Spec §12.6 periodic scanner baseline (intervals are deployment-tunable;
#: correctness does not depend on trigger precision)
SCANNER_SPECS: tuple[ScannerSpec, ...] = (
    ScannerSpec("verification_due", JobType.VERIFICATION_DUE, 60),
    ScannerSpec("projection_catch_up", JobType.PROJECTION_CATCH_UP, 60),
    ScannerSpec("shadow_staging_expiry", JobType.SHADOW_DESTROY, 300),
    ScannerSpec("deletion_resume", JobType.DELETE_CONTENT, 120),
    ScannerSpec("verify_residues", JobType.DELETE_CONTENT, 3600),
    ScannerSpec("retention_sweep", JobType.RETENTION_SWEEP, 3600),
    ScannerSpec("backup", JobType.BACKUP, 86400),
    ScannerSpec("restore_verify", JobType.RESTORE_VERIFY, 604800),
)


class TaskScheduler:
    """Single-instance APScheduler 3.x wrapper for durable scanners with lock fencing (§3.5, §12.6)."""

    def __init__(
        self,
        *,
        queue: PostgresJobQueue,
        engine: Engine,
        owner_id: str,
        clock: Clock | None = None,
        idgen: IdGenerator | None = None,
        specs: tuple[ScannerSpec, ...] = SCANNER_SPECS,
        lock_ttl_seconds: int = 120,
        sweep_interval_seconds: int = 30,
    ) -> None:
        self._queue = queue
        self._engine = engine
        self._owner_id = owner_id
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._idgen: IdGenerator = idgen if idgen is not None else _IdGenerator(self._clock)
        self._specs = specs
        self._lock_ttl_seconds = lock_ttl_seconds
        self._sweep_interval_seconds = sweep_interval_seconds
        self._lock_handle: LockHandle | None = None
        self._scheduler: Any = None  # apscheduler.BackgroundScheduler (lazy import)

    # ------------------------------------------------------------------ #
    # Maintenance lock (Design Spec §3.5)
    # ------------------------------------------------------------------ #
    def acquire_lock(self) -> bool:
        """Compete for the single-instance scheduler lock; returns False if held by another owner."""
        with self._engine.begin() as conn:
            handle = MaintenanceLock(conn).try_acquire(
                SCHEDULER_LOCK_NAME,
                owner_id=self._owner_id,
                ttl_seconds=self._lock_ttl_seconds,
            )
        self._lock_handle = handle
        return handle is not None

    def _renew_lock(self) -> bool:
        """Renew the lock on every tick (re-entrant for the same owner); returns False if preempted."""
        with self._engine.begin() as conn:
            handle = MaintenanceLock(conn).try_acquire(
                SCHEDULER_LOCK_NAME,
                owner_id=self._owner_id,
                ttl_seconds=self._lock_ttl_seconds,
            )
        self._lock_handle = handle
        return handle is not None

    def release_lock(self) -> bool:
        if self._lock_handle is None:
            return False
        with self._engine.begin() as conn:
            ok = MaintenanceLock(conn).release(self._lock_handle)
        self._lock_handle = None
        return ok

    # ------------------------------------------------------------------ #
    # Scanner triggering (Design Spec §12.6)
    # ------------------------------------------------------------------ #
    def scanner_dedupe_key(self, spec: ScannerSpec, *, now: datetime | None = None) -> str:
        """Windowed deduplication key: `scheduler:{name}:{window_start}` (prevents duplicates per window)."""
        now = now if now is not None else self._clock.now()
        ts = int(now.timestamp())
        window = max(1, spec.dedupe_window)
        return f"scheduler:{spec.name}:{ts - ts % window}"

    def enqueue_scanner(self, spec: ScannerSpec) -> str:
        """Enqueue a scanner job with a `dedupe_key` to prevent duplicate scheduling (Design Spec §12.6).

        Special handling for `projection_catch_up`: in addition to the generic scanner job, compares
        `ops.ledger_checkpoints` against `ops.projection_checkpoints` and enqueues targeted catch-up
        jobs carrying `projection_name` + `target_seq` for each lagging projection (§12.6, §13.8-9, §7.5).
        """
        now = self._clock.now()
        ts = int(now.timestamp())
        window = max(1, spec.dedupe_window)
        window_start = ts - ts % window
        payload = {
            **spec.payload,
            "scanner": spec.name,
            "window_start": datetime.fromtimestamp(window_start, tz=UTC).isoformat(),
        }
        job_id = self._queue.enqueue(
            JobSpec(
                job_type=spec.job_type,
                job_version=1,
                payload=payload,
                scope_id=None,
                priority=200,  # Low priority for maintenance jobs (smaller = higher; §6.13)
                dedupe_key=self.scanner_dedupe_key(spec, now=now),
                available_at=now,
                max_attempts=3,
            )
        )
        if spec.job_type is JobType.PROJECTION_CATCH_UP:
            self.enqueue_lagging_projections(now=now)
        return job_id

    def lagging_projections(self) -> tuple[tuple[str, int], ...]:
        """Return lagging serving projections and their target watermark (Design Spec §12.6, §7.5).

        The target watermark is read from `ops.ledger_checkpoints` (`canonical`); returns an empty
        tuple if no checkpoint exists or sequence is 0 (fresh startup with no events yet).
        """
        with self._engine.begin() as conn:
            lead = conn.execute(
                select(LedgerCheckpoint.last_committed_event_seq).where(
                    LedgerCheckpoint.checkpoint_name == "canonical"
                )
            ).scalar_one_or_none()
            if lead is None or int(lead) <= 0:
                return ()
            rows = conn.execute(
                select(
                    ProjectionCheckpoint.projection_name,
                    func.min(ProjectionCheckpoint.last_event_seq),
                )
                .where(ProjectionCheckpoint.status == CHECKPOINT_STATUS_SERVING)
                .group_by(ProjectionCheckpoint.projection_name)
                .having(func.min(ProjectionCheckpoint.last_event_seq) < int(lead))
            ).all()
        return tuple((str(name), int(lead)) for name, _ in rows)

    def enqueue_lagging_projections(self, *, now: datetime | None = None) -> dict[str, str]:
        """Enqueue a `PROJECTION_CATCH_UP` job for each lagging projection (Design Spec §12.6, §13.8-9).

        Deduplication keys combine projection name and target watermark so only one active catch-up
        job exists per projection at a given watermark; once the watermark advances, new catch-up
        jobs can be enqueued.
        """
        now = now if now is not None else self._clock.now()
        result: dict[str, str] = {}
        for name, target_seq in self.lagging_projections():
            job_id = self._queue.enqueue(
                JobSpec(
                    job_type=JobType.PROJECTION_CATCH_UP,
                    job_version=1,
                    payload={
                        "projection_name": name,
                        "target_seq": target_seq,
                        "scanner": "projection_catch_up",
                    },
                    scope_id=None,
                    priority=200,
                    dedupe_key=f"projection_catch_up:{name}:{target_seq}",
                    available_at=now,
                    max_attempts=5,
                )
            )
            result[name] = job_id
        return result

    def trigger_scanners(self) -> dict[str, str]:
        """Trigger all configured scanners and run an inline expired-lease sweep; returns `name -> job_id`.

        Windows missed during downtime are backfilled by DB scanning upon restart (idempotent enqueue; §12.6).
        """
        result: dict[str, str] = {}
        for spec in self._specs:
            result[spec.name] = self.enqueue_scanner(spec)
        swept = self._queue.sweep_expired()
        logger.info(
            "scanner_triggered owner=%s jobs=%s swept=%s",
            self._owner_id,
            len(result),
            swept,
        )
        return result

    def _tick(self, spec: ScannerSpec) -> None:
        """APScheduler callback: renew maintenance lock -> enqueue scanner job (deduplicated per window)."""
        if not self._renew_lock():
            logger.warning("scheduler_lock_lost owner=%s", self._owner_id)
            self.stop()
            return
        try:
            self.enqueue_scanner(spec)
        except Exception:
            logger.exception("scanner_enqueue_failed scanner=%s", spec.name)

    def _tick_sweep(self) -> None:
        """Expired lease and timed-out attempt sweep (§12.6): inline queue sweep with no JobType."""
        if not self._renew_lock():
            logger.warning("scheduler_lock_lost owner=%s", self._owner_id)
            self.stop()
            return
        try:
            self._queue.sweep_expired()
        except Exception:
            logger.exception("lease_sweep_failed")

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #
    def start(self) -> bool:
        """Start the single-instance APScheduler 3.x loop; returns False if lock fails (§3.5).

        Immediately triggers all scanners once on startup to catch up on downtime gaps (§12.6).
        """
        if self._scheduler is not None:
            return True
        if not self.acquire_lock():
            logger.info("scheduler_not_started lock_held owner=%s", self._owner_id)
            return False
        from apscheduler.schedulers.background import BackgroundScheduler

        sched = BackgroundScheduler(timezone="utc")
        for spec in self._specs:
            sched.add_job(
                self._tick,
                trigger="interval",
                seconds=spec.interval_seconds,
                id=f"scanner:{spec.name}",
                args=[spec],
                max_instances=1,
                coalesce=True,
                # Correctness relies on DB scanning + dedupe, not misfire settings (§12.6)
            )
        sched.add_job(
            self._tick_sweep,
            trigger="interval",
            seconds=self._sweep_interval_seconds,
            id="scanner:lease_sweep",
            max_instances=1,
            coalesce=True,
        )
        sched.start()
        self._scheduler = sched
        self.trigger_scanners()
        logger.info("scheduler_started owner=%s", self._owner_id)
        return True

    def stop(self) -> None:
        """Stop the scheduler and release the maintenance lock; idempotent."""
        sched, self._scheduler = self._scheduler, None
        if sched is not None:
            try:
                sched.shutdown(wait=False)
            except Exception:
                logger.exception("scheduler_shutdown_failed")
        self.release_lock()

    @property
    def running(self) -> bool:
        return self._scheduler is not None
