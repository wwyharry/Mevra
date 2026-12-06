"""Worker runner (Design Spec §12.2 claim, §12.3 lease/heartbeat/fencing, §12.7 shutdown, §3.6).

Execution model (ADR-005: the database job table is the source of truth):

1. Startup recovery: recover this worker's unfinished attempts and inspect leases (§12.2);
2. Claim loop (short transaction via `PostgresJobQueue.claim`) -> execute handler **outside**
   any transaction -> commit outcome in a short fenced transaction (`complete` / `fail`, §12.3);
3. Each running job renews its lease on a dedicated heartbeat thread at `heartbeat_seconds`
   (<= 1/3 of lease duration); if heartbeating fails, result submission is aborted (§12.3);
4. The model gateway injected into each handler is wrapped with `wrap_with_txn_guard` (INV-016),
   so invoking the model gateway inside an open DB transaction raises immediately;
5. Graceful shutdown (§12.7, §3.6): stop claiming new jobs -> wait for short jobs to reach a
   checkpoint -> long jobs persist staging incrementally (via `JobContext.services`) -> release
   releasable leases -> stop heartbeats (connection pool disposal is handled by bootstrap).
   Hard kills recover via lease expiry and fencing tokens.

Concurrency model: sequential execution per runner (with a dedicated heartbeat thread); scale
throughput across multiple worker processes/threads using `FOR UPDATE SKIP LOCKED` so each job
is claimed by at most one worker.
"""

from __future__ import annotations

import enum
import logging
import signal
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from agent_memory.domain.enums import ErrorCategory, JobType
from agent_memory.domain.errors import StaleLeaseError
from agent_memory.domain.ports import Clock, JobQueue, LeaseHandle, ModelGateway
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker, wrap_with_txn_guard
from agent_memory.workers.registry import HandlerRegistry, JobContext, JobError
from agent_memory.workers.retry import classify_error, is_retryable

logger = logging.getLogger("agent_memory.workers.runner")

#: Default lease duration in seconds (matches `config.JobsConfig.lease_seconds`)
DEFAULT_LEASE_SECONDS = 60
#: Default heartbeat interval in seconds (matches config; <= 1/3 of lease, Design Spec §12.3)
DEFAULT_HEARTBEAT_SECONDS = 20.0


class RunOutcome(enum.StrEnum):
    """Outcome of a single execution attempt (for auditing and test assertions)."""

    SUCCEEDED = "succeeded"
    FAILED = "failed"
    DISCARDED_STALE = "discarded_stale"
    NO_HANDLER = "no_handler"
    MISSING_JOB = "missing_job"


@dataclass(slots=True)
class ExecutionReport:
    """Execution outcome summary for a single handler invocation."""

    job_id: str
    attempt_id: str
    outcome: RunOutcome
    result: dict[str, Any] | None = None
    error_code: str | None = None
    error_detail: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class ShutdownReport:
    """Graceful shutdown report (Design Spec §12.7)."""

    stopped_claiming: bool
    drained: int
    released: int
    still_running: list[str] = field(default_factory=list)


class WorkerRunner:
    """Durable job worker: claim -> execute outside transaction -> fenced commit (Design Spec §12)."""

    def __init__(
        self,
        *,
        queue: JobQueue,
        registry: HandlerRegistry,
        worker_id: str,
        clock: Clock | None = None,
        model_gateway: ModelGateway | None = None,
        txn_marker: ThreadTxnMarker | None = None,
        services: Mapping[str, Any] | None = None,
        job_types: Sequence[JobType] | None = None,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
        heartbeat_seconds: float = DEFAULT_HEARTBEAT_SECONDS,
        poll_interval_seconds: float = 1.0,
        claim_batch: int = 1,
        drain_timeout_seconds: float = 10.0,
    ) -> None:
        if not worker_id.strip():
            raise ValueError("worker_id must not be empty")
        self._queue = queue
        self._registry = registry
        self._worker_id = worker_id
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._marker = txn_marker if txn_marker is not None else ThreadTxnMarker()
        self._services: dict[str, Any] = dict(services or {})
        self._job_types = tuple(job_types) if job_types is not None else None
        self._lease_seconds = lease_seconds
        self._heartbeat_seconds = heartbeat_seconds
        self._poll_interval_seconds = poll_interval_seconds
        self._claim_batch = claim_batch
        self._drain_timeout_seconds = drain_timeout_seconds
        # Wrap model gateway with transaction guardrail before injecting (INV-016, Design Spec §9.1)
        self._model_gateway = (
            wrap_with_txn_guard(model_gateway, self._marker) if model_gateway is not None else None
        )
        self._stop = threading.Event()
        self._inflight: dict[str, LeaseHandle] = {}
        self._inflight_lock = threading.Lock()

    # ------------------------------------------------------------------ #
    # Properties
    # ------------------------------------------------------------------ #
    @property
    def worker_id(self) -> str:
        return self._worker_id

    @property
    def txn_marker(self) -> ThreadTxnMarker:
        """Transaction marker set by application services when opening a DB transaction (INV-016)."""
        return self._marker

    def _active_job_types(self) -> tuple[JobType, ...]:
        if self._job_types is not None:
            return self._job_types
        return tuple(self._registry.registered_types())

    # ------------------------------------------------------------------ #
    # Startup recovery (Design Spec §12.2)
    # ------------------------------------------------------------------ #
    def recover_startup(self) -> dict[str, int]:
        """Recover unfinished attempts owned by this worker and verify leases (Design Spec §12.2).

        Invokes `recover_worker` on the queue if supported; returns zero counts otherwise.
        """
        recover = getattr(self._queue, "recover_worker", None)
        if recover is None:
            return {"requeued": 0, "closed": 0}
        result = recover(self._worker_id)
        logger.info(
            "worker_startup_recovery worker=%s requeued=%s closed=%s",
            self._worker_id,
            result.get("requeued", 0),
            result.get("closed", 0),
        )
        return dict(result)

    # ------------------------------------------------------------------ #
    # Claim and execution (Design Spec §12.2, §12.3)
    # ------------------------------------------------------------------ #
    def run_once(self) -> list[ExecutionReport]:
        """Claim a batch of jobs and execute them sequentially; returns [] if none are available."""
        if self._stop.is_set():
            # Do not claim new jobs once shutdown is requested (Design Spec §12.7)
            return []
        job_types = self._active_job_types()
        if not job_types:
            return []
        lease_seconds = self._lease_seconds
        for jt in job_types:
            entry = self._registry.get(jt)
            if entry is not None:
                lease_seconds = max(lease_seconds, entry.lease_seconds)
        handles = self._queue.claim(
            worker_id=self._worker_id,
            job_types=list(job_types),
            lease_seconds=lease_seconds,
            limit=self._claim_batch,
        )
        return [self.execute_handle(h) for h in handles]

    def execute_handle(self, handle: LeaseHandle) -> ExecutionReport:
        """Execute a claimed job (handler outside transaction, short fenced commit).

        A background heartbeat thread maintains the lease; if heartbeating fails, result
        submission is aborted (§12.3) and discarded per INV-014 (zero canonical side effects
        from a stale fence).
        """
        record = self._queue.get(handle.job_id)
        if record is None:
            return ExecutionReport(handle.job_id, handle.attempt_id, RunOutcome.MISSING_JOB)
        entry = self._registry.get(record.job_type)
        if entry is None:
            return self._fail_handle(
                handle,
                error_code="CAPABILITY_UNAVAILABLE",
                error_detail={"job_type": record.job_type.value, "reason": "no handler registered"},
                category=ErrorCategory.PERMANENT,
            )

        lease_seconds = max(1, entry.lease_seconds)
        heartbeat_interval = max(0.05, min(self._heartbeat_seconds, lease_seconds / 3.0))
        ctx = JobContext(
            handle=handle,
            job_id=handle.job_id,
            job_type=record.job_type,
            job_version=record.job_version,
            payload=record.payload,
            scope_id=record.scope_id,
            correlation_id=record.correlation_id,
            attempt_no=record.attempt_count,
            queue=self._queue,
            model_gateway=self._model_gateway,
            services=dict(self._services),
        )
        stale = threading.Event()
        hb_stop = threading.Event()
        hb_thread = threading.Thread(
            target=self._heartbeat_loop,
            args=(handle, lease_seconds, heartbeat_interval, hb_stop, stale),
            name=f"hb-{handle.job_id[:8]}-{handle.attempt_id[:8]}",
            daemon=True,
        )
        hb_thread.start()
        with self._inflight_lock:
            self._inflight[handle.attempt_id] = handle
        try:
            result = entry.handler(ctx)
            if stale.is_set():
                # Stop submitting results once heartbeating fails (Design Spec §12.3)
                logger.warning(
                    "heartbeat_lost_discard job=%s attempt=%s", handle.job_id, handle.attempt_id
                )
                return ExecutionReport(
                    handle.job_id, handle.attempt_id, RunOutcome.DISCARDED_STALE, result=result
                )
            self._queue.complete(handle, result=result)
            return ExecutionReport(
                handle.job_id, handle.attempt_id, RunOutcome.SUCCEEDED, result=result
            )
        except StaleLeaseError as exc:
            logger.warning(
                "stale_lease_discard job=%s attempt=%s detail=%s",
                handle.job_id,
                handle.attempt_id,
                exc.context,
            )
            return ExecutionReport(
                handle.job_id,
                handle.attempt_id,
                RunOutcome.DISCARDED_STALE,
                error_code=exc.error_code,
                error_detail=dict(exc.context),
            )
        except JobError as exc:
            return self._fail_handle(
                handle,
                error_code="JOB_ERROR",
                error_detail={"message": str(exc), **exc.detail},
                category=exc.category,
            )
        except Exception as exc:  # Unhandled handler exceptions become failure records (Design Spec §12.4)
            category = classify_error(exc)
            detail: dict[str, Any] = {
                "exception": type(exc).__name__,
                "message": str(exc),
            }
            code = getattr(exc, "error_code", None) or "JOB_HANDLER_ERROR"
            return self._fail_handle(
                handle, error_code=str(code), error_detail=detail, category=category
            )
        finally:
            hb_stop.set()
            hb_thread.join(timeout=5.0)
            with self._inflight_lock:
                self._inflight.pop(handle.attempt_id, None)

    def _fail_handle(
        self,
        handle: LeaseHandle,
        *,
        error_code: str,
        error_detail: dict[str, Any],
        category: ErrorCategory,
    ) -> ExecutionReport:
        """Record failure in a short transaction; discard if fencing rejects it (INV-014)."""
        try:
            self._queue.fail(
                handle,
                error_code=error_code,
                error_detail=error_detail,
                retryable=is_retryable(category),
                error_category=category,
            )
        except StaleLeaseError as exc:
            logger.warning(
                "stale_lease_discard_fail job=%s attempt=%s detail=%s",
                handle.job_id,
                handle.attempt_id,
                exc.context,
            )
            return ExecutionReport(
                handle.job_id,
                handle.attempt_id,
                RunOutcome.DISCARDED_STALE,
                error_code=exc.error_code,
                error_detail=dict(exc.context),
            )
        return ExecutionReport(
            handle.job_id,
            handle.attempt_id,
            RunOutcome.FAILED,
            error_code=error_code,
            error_detail=error_detail,
        )

    def _heartbeat_loop(
        self,
        handle: LeaseHandle,
        lease_seconds: int,
        interval: float,
        stop: threading.Event,
        stale: threading.Event,
    ) -> None:
        """Heartbeat thread: renew lease every `interval` seconds; set `stale` on failure (§12.3)."""
        while not stop.wait(interval):
            try:
                ok = self._queue.heartbeat(handle, extend_seconds=lease_seconds)
            except Exception:  # Treat heartbeat errors as failure without interrupting the handler
                ok = False
            if not ok:
                stale.set()
                return

    # ------------------------------------------------------------------ #
    # Loop and graceful shutdown (Design Spec §12.7, §3.6)
    # ------------------------------------------------------------------ #
    def run_forever(self) -> None:
        """Main loop: claim -> execute -> idle sleep until `request_stop` or `shutdown`."""
        self._stop.clear()
        while not self._stop.is_set():
            reports = self.run_once()
            if not reports:
                self._stop.wait(self._poll_interval_seconds)

    def request_stop(self) -> None:
        """Signal the runner to stop claiming new jobs (thread-safe; call `shutdown` for full drain)."""
        self._stop.set()

    def shutdown(self) -> ShutdownReport:
        """Graceful shutdown protocol (Design Spec §12.7, §3.6):

        1. Stop claiming new jobs;
        2. Wait for in-flight short jobs to reach a checkpoint (complete or fail commit);
        3. Release leases for long jobs still running past the drain timeout (handlers should
           persist staging incrementally so another worker can resume; stale outputs are
           discarded by fencing per §12.3/INV-014);
        4. Stop heartbeat threads. Advisory lock release and pool disposal are handled by the
           outer layer (`ledger_writer` / `bootstrap`).
        """
        self._stop.set()
        with self._inflight_lock:
            initial = len(self._inflight)
        end = time.monotonic() + max(0.0, self._drain_timeout_seconds)
        while time.monotonic() < end:
            with self._inflight_lock:
                if not self._inflight:
                    break
            time.sleep(0.02)
        with self._inflight_lock:
            remaining = list(self._inflight.values())
        released = 0
        still_running: list[str] = []
        for handle in remaining:
            try:
                ok = self._queue.release(handle, reason="worker_shutdown")
            except StaleLeaseError:
                ok = False
            if ok:
                released += 1
            else:
                still_running.append(handle.job_id)
        return ShutdownReport(
            stopped_claiming=True,
            drained=max(0, initial - len(remaining)),
            released=released,
            still_running=still_running,
        )

    def install_signal_handlers(self) -> None:
        """Register unified signal handlers (Design Spec §3.6) for SIGINT/SIGTERM when available."""
        for name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, name, None)
            if sig is None:
                continue
            try:
                signal.signal(sig, self._on_signal)
            except (ValueError, OSError):
                # Not on the main thread or unsupported host environment: rely on external request_stop()
                logger.debug("signal_register_skipped signal=%s", name)

    def _on_signal(self, signum: int, frame: Any) -> None:
        logger.info("stop_signal worker=%s signum=%s", self._worker_id, signum)
        self.request_stop()
