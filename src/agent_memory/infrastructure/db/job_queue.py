"""PostgreSQL durable job queue (Design Spec §6.13 `ops.jobs` / `ops.job_attempts`, §12.2–§12.4, ADR-005).

The database job tables are the source of truth for jobs (ADR-005): enqueue, claim,
heartbeat, completion, and failure are all persisted; no exclusive job state is kept
solely in memory. Key protocol rules:

- Claim (Design Spec §12.2): in a short transaction, select candidates via
  `FOR UPDATE SKIP LOCKED` -> increment `attempt_count` and `fence_token` -> set
  `lease_owner` / `lease_expires_at` / `heartbeat_at` / `running` -> insert into
  `ops.job_attempts` -> commit. Actual job execution happens outside the transaction.
- Heartbeat (Design Spec §12.3): extends the lease only when `job_id + worker_id +
  fence_token` match; returns False otherwise.
- Complete / Fail (Design Spec §12.3): must match both `attempt_id` and `fence_token`.
  A stale worker updates zero rows -> raises `StaleLeaseError` (`STALE_LEASE`) and
  discards its result (INV-014: zero canonical side effects from stale fences).
- Failure (Design Spec §12.4): determines `retry_wait` (exponential backoff with
  bounded jitter, versioned parameters) or `failed` / `dead` based on `ErrorCategory`;
  reaching `max_attempts` transitions to `dead`; poison jobs terminate early.

Idempotency relies on the database partial unique index on active `dedupe_key` values
(Design Spec §6.15-8) rather than check-then-insert. All timestamps come from an
injected `Clock` (Design Spec §3.7) with no SQL `now()` comparisons, keeping tests
deterministic.
"""

from __future__ import annotations

import json
import uuid
from datetime import timedelta
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

from agent_memory.domain.enums import ErrorCategory, JobStatus, JobType
from agent_memory.domain.errors import StaleLeaseError, ValidationError
from agent_memory.domain.ports import Clock, IdGenerator, JobRecord, JobSpec, LeaseHandle
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.idgen import IdGenerator as _IdGenerator
from agent_memory.workers.retry import (
    PoisonPolicy,
    RetryAction,
    RetryPolicy,
    decide_action,
)

#: Active job statuses (Design Spec §6.15-8): matches the `uq_jobs_dedupe_key_active` predicate.
_ACTIVE_STATUSES_SQL = "('queued', 'leased', 'running', 'retry_wait')"

#: Claimable fresh statuses: queued or waiting for retry backoff (gated by `available_at`).
_FRESH_STATUSES_SQL = "('queued', 'retry_wait')"

#: Claimable leased statuses: eligible for takeover once the lease has expired (Design Spec §12.3).
_LEASED_STATUSES_SQL = "('leased', 'running')"

#: Physical column `created_event_seq` requires NOT NULL and > 0 (`ck_jobs_created_event_seq`),
#: whereas `JobSpec` allows None (system jobs without a triggering event); None defaults to 1.
#: See open items in the final report for this contract/physical schema discrepancy.
_NO_EVENT_SEQ = 1

#: Deterministic retry limit on enqueue insert (handles dedupe race conditions).
_ENQUEUE_ATTEMPTS = 3


def _json_param(value: Any) -> str:
    """Serialize JSONB parameters as JSON text + CAST to avoid psycopg driver adaptation quirks."""
    return json.dumps(value, ensure_ascii=False)


def _parse_uuid(value: str | uuid.UUID | None, *, field: str) -> uuid.UUID | None:
    if value is None:
        return None
    if isinstance(value, uuid.UUID):
        return value
    try:
        return uuid.UUID(value)
    except (ValueError, AttributeError) as exc:
        raise ValidationError(f"{field} is not a valid UUID: {value!r}") from exc


class PostgresJobQueue:
    """Durable job queue backed by `ops.jobs` / `ops.job_attempts` (`domain.ports.JobQueue`).

    All operations run in short transactions (Design Spec §7.1); no connections are held
    across calls, making this class thread-safe for concurrent heartbeat threads.
    """

    def __init__(
        self,
        engine: Engine,
        *,
        clock: Clock | None = None,
        idgen: IdGenerator | None = None,
        retry_policy: RetryPolicy | None = None,
        poison_policy: PoisonPolicy | None = None,
    ) -> None:
        self._engine = engine
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._idgen: IdGenerator = idgen if idgen is not None else _IdGenerator(self._clock)
        self._retry_policy = retry_policy if retry_policy is not None else RetryPolicy()
        self._poison_policy = poison_policy if poison_policy is not None else PoisonPolicy()

    def _new_uuid(self) -> uuid.UUID:
        """Generate a UUID from `IdGenerator`; raise a contract validation error on invalid output."""
        try:
            return uuid.UUID(self._idgen.new_id())
        except (ValueError, AttributeError) as exc:
            raise ValidationError("IdGenerator did not return a valid UUID") from exc

    # ------------------------------------------------------------------ #
    # Enqueue
    # ------------------------------------------------------------------ #
    def enqueue(self, spec: JobSpec) -> str:
        """Enqueue a job and return its `job_id` (Design Spec §6.13, §7.4).

        Active deduplication on `dedupe_key` relies on the partial unique index
        `uq_jobs_dedupe_key_active`: on conflict, no error is raised and the existing
        active job's `job_id` is returned (insert-first, unique constraint resolves races).
        """
        if spec.job_version < 1:
            raise ValidationError("job_version must be >= 1 (Design Spec §6.13)")
        if spec.max_attempts < 1:
            raise ValidationError("max_attempts must be >= 1 (Design Spec §6.13)")
        now = self._clock.now()
        job_id = self._new_uuid()
        correlation_id = _parse_uuid(spec.correlation_id, field="correlation_id")
        created_event_seq = (
            spec.created_event_seq if spec.created_event_seq is not None else _NO_EVENT_SEQ
        )
        if created_event_seq < 1:
            raise ValidationError("created_event_seq must be positive (Design Spec §6.15-2)")
        params: dict[str, Any] = {
            "job_id": job_id,
            "scope_id": _parse_uuid(spec.scope_id, field="scope_id"),
            "job_type": spec.job_type.value,
            "job_version": spec.job_version,
            "payload_json": _json_param(spec.payload),
            "status": JobStatus.QUEUED.value,
            "priority": spec.priority,
            "dedupe_key": spec.dedupe_key,
            "available_at": spec.available_at if spec.available_at is not None else now,
            "fence_token": 0,
            "max_attempts": spec.max_attempts,
            "attempt_count": 0,
            "correlation_id": correlation_id,
            "created_event_seq": created_event_seq,
            "created_at": now,
            "updated_at": now,
        }
        insert_sql = f"""
            INSERT INTO ops.jobs (
                job_id, scope_id, job_type, job_version, payload_json, status, priority,
                dedupe_key, available_at, lease_owner, lease_expires_at, heartbeat_at,
                fence_token, max_attempts, attempt_count, last_error_code,
                correlation_id, created_event_seq, created_at, updated_at
            ) VALUES (
                :job_id, :scope_id, :job_type, :job_version,
                CAST(:payload_json AS jsonb), :status, :priority,
                :dedupe_key, :available_at, NULL, NULL, NULL,
                :fence_token, :max_attempts, :attempt_count, NULL,
                :correlation_id, :created_event_seq, :created_at, :updated_at
            )
            ON CONFLICT (dedupe_key) WHERE status IN {_ACTIVE_STATUSES_SQL}
            DO NOTHING
            RETURNING job_id
        """
        for _ in range(_ENQUEUE_ATTEMPTS):
            with self._engine.begin() as conn:
                row = conn.execute(text(insert_sql), params).first()
                if row is not None:
                    return str(row[0])
                if spec.dedupe_key is None:
                    # Without a dedupe_key, the unique constraint cannot conflict (theoretically unreachable).
                    raise ValidationError("Unexpected unique conflict when inserting without dedupe_key")
                existing = conn.execute(
                    text(
                        f"""
                        SELECT job_id FROM ops.jobs
                        WHERE dedupe_key = :dedupe_key AND status IN {_ACTIVE_STATUSES_SQL}
                        ORDER BY created_at
                        LIMIT 1
                        """
                    ),
                    {"dedupe_key": spec.dedupe_key},
                ).first()
                if existing is not None:
                    return str(existing[0])
                # Race condition: the conflicting row just transitioned from active to terminal; retry insert.
        raise ValidationError(
            f"Enqueue failed after repeated dedupe race conflicts for dedupe_key={spec.dedupe_key!r}"
        )

    # ------------------------------------------------------------------ #
    # Claim (Design Spec §12.2)
    # ------------------------------------------------------------------ #
    def claim(
        self,
        *,
        worker_id: str,
        job_types: list[JobType] | tuple[JobType, ...],
        lease_seconds: int,
        limit: int = 1,
    ) -> tuple[LeaseHandle, ...]:
        """Claim a batch of jobs (Design Spec §12.2).

        Single short transaction: lock candidates with `FOR UPDATE SKIP LOCKED` ->
        increment `attempt_count` and `fence_token` -> assign lease and `running`
        status -> insert `JobAttempt` -> commit.
        Any prior unfinished attempt for the job is simultaneously closed as
        `superseded` (zombie reclamation so stale workers are doubly rejected,
        Design Spec §12.3).
        """
        if limit < 1 or not job_types:
            return ()
        if lease_seconds < 1:
            raise ValidationError("lease_seconds must be >= 1 (Design Spec §12.3)")
        now = self._clock.now()
        lease_expires_at = now + timedelta(seconds=lease_seconds)
        type_placeholders = ", ".join(f":t{i}" for i in range(len(job_types)))
        params: dict[str, Any] = {
            "now": now,
            "limit": limit,
            "worker_id": worker_id,
            "lease_expires_at": lease_expires_at,
        }
        for i, t in enumerate(job_types):
            params[f"t{i}"] = t.value
        select_sql = f"""
            SELECT job_id FROM ops.jobs
            WHERE job_type IN ({type_placeholders})
              AND (
                    (status IN {_FRESH_STATUSES_SQL} AND available_at <= :now)
                 OR (status IN {_LEASED_STATUSES_SQL}
                     AND lease_expires_at IS NOT NULL AND lease_expires_at < :now)
              )
            ORDER BY priority ASC, created_at ASC
            FOR UPDATE SKIP LOCKED
            LIMIT :limit
        """
        handles: list[LeaseHandle] = []
        with self._engine.begin() as conn:
            rows = conn.execute(text(select_sql), params).fetchall()
            for (job_id,) in rows:
                # Close any prior unfinished attempt (Design Spec §12.2/§12.3: invalidate
                # stale attempts when an expired lease is claimed by another worker).
                conn.execute(
                    text(
                        """
                        UPDATE ops.job_attempts
                        SET status = 'superseded', finished_at = :now
                        WHERE job_id = :job_id AND finished_at IS NULL
                        """
                    ),
                    {"job_id": job_id, "now": now},
                )
                upd = conn.execute(
                    text(
                        """
                        UPDATE ops.jobs
                        SET attempt_count = attempt_count + 1,
                            fence_token = fence_token + 1,
                            status = 'running',
                            lease_owner = :worker_id,
                            lease_expires_at = :lease_expires_at,
                            heartbeat_at = :now,
                            updated_at = :now
                        WHERE job_id = :job_id
                        RETURNING attempt_count, fence_token
                        """
                    ),
                    {
                        "job_id": job_id,
                        "worker_id": worker_id,
                        "lease_expires_at": lease_expires_at,
                        "now": now,
                    },
                ).first()
                if upd is None:  # Row locked by FOR UPDATE; theoretically unreachable.
                    continue
                attempt_no, fence_token = int(upd[0]), int(upd[1])
                attempt_id = self._new_uuid()
                conn.execute(
                    text(
                        """
                        INSERT INTO ops.job_attempts (
                            attempt_id, job_id, attempt_no, fence_token, worker_id,
                            started_at, heartbeat_at, finished_at, status,
                            error_code, error_detail_json, metrics_json
                        ) VALUES (
                            :attempt_id, :job_id, :attempt_no, :fence_token, :worker_id,
                            :now, :now, NULL, 'running', NULL, NULL, CAST(:metrics AS jsonb)
                        )
                        """
                    ),
                    {
                        "attempt_id": attempt_id,
                        "job_id": job_id,
                        "attempt_no": attempt_no,
                        "fence_token": fence_token,
                        "worker_id": worker_id,
                        "now": now,
                        "metrics": _json_param({}),
                    },
                )
                handles.append(
                    LeaseHandle(
                        job_id=str(job_id),
                        attempt_id=str(attempt_id),
                        fence_token=fence_token,
                        worker_id=worker_id,
                    )
                )
        return tuple(handles)

    # ------------------------------------------------------------------ #
    # Heartbeat (Design Spec §12.3)
    # ------------------------------------------------------------------ #
    def heartbeat(self, handle: LeaseHandle, *, extend_seconds: int) -> bool:
        """Extend the lease only if `job_id + worker_id + fence_token` match; else return False.

        On failure, the worker must stop attempting to commit results for this attempt
        (Design Spec §12.3).
        """
        if extend_seconds < 1:
            raise ValidationError("extend_seconds must be >= 1 (Design Spec §12.3)")
        now = self._clock.now()
        lease_expires_at = now + timedelta(seconds=extend_seconds)
        job_id = _parse_uuid(handle.job_id, field="job_id")
        attempt_id = _parse_uuid(handle.attempt_id, field="attempt_id")
        with self._engine.begin() as conn:
            res = conn.execute(
                text(
                    """
                    UPDATE ops.jobs
                    SET heartbeat_at = :now,
                        lease_expires_at = :lease_expires_at,
                        updated_at = :now
                    WHERE job_id = :job_id
                      AND lease_owner = :worker_id
                      AND fence_token = :fence_token
                      AND status IN ('leased', 'running')
                    """
                ),
                {
                    "job_id": job_id,
                    "worker_id": handle.worker_id,
                    "fence_token": handle.fence_token,
                    "lease_expires_at": lease_expires_at,
                    "now": now,
                },
            )
            if res.rowcount != 1:
                return False
            conn.execute(
                text(
                    """
                    UPDATE ops.job_attempts
                    SET heartbeat_at = :now
                    WHERE attempt_id = :attempt_id
                      AND job_id = :job_id
                      AND fence_token = :fence_token
                      AND worker_id = :worker_id
                      AND finished_at IS NULL
                    """
                ),
                {
                    "attempt_id": attempt_id,
                    "job_id": job_id,
                    "fence_token": handle.fence_token,
                    "worker_id": handle.worker_id,
                    "now": now,
                },
            )
        return True

    # ------------------------------------------------------------------ #
    # Complete (Design Spec §12.3)
    # ------------------------------------------------------------------ #
    def complete(self, handle: LeaseHandle, *, result: dict[str, Any] | None = None) -> bool:
        """Commit job completion; must match both `attempt_id` and `fence_token` (Design Spec §12.3).

        A stale worker (mismatched fence, reassigned lease, or closed attempt) updates
        zero rows, raises `StaleLeaseError` (`STALE_LEASE`), and discards its result
        (INV-014). The result summary is stored under `ops.job_attempts.metrics_json.result`
        (there is no standalone result column on the table).
        """
        now = self._clock.now()
        job_id = _parse_uuid(handle.job_id, field="job_id")
        attempt_id = _parse_uuid(handle.attempt_id, field="attempt_id")
        with self._engine.begin() as conn:
            res_job = conn.execute(
                text(
                    """
                    UPDATE ops.jobs
                    SET status = 'succeeded',
                        lease_owner = NULL,
                        lease_expires_at = NULL,
                        heartbeat_at = NULL,
                        last_error_code = NULL,
                        updated_at = :now
                    WHERE job_id = :job_id
                      AND fence_token = :fence_token
                      AND lease_owner = :worker_id
                      AND status IN ('leased', 'running')
                    """
                ),
                {
                    "job_id": job_id,
                    "fence_token": handle.fence_token,
                    "worker_id": handle.worker_id,
                    "now": now,
                },
            )
            res_att = conn.execute(
                text(
                    """
                    UPDATE ops.job_attempts
                    SET status = 'succeeded',
                        finished_at = :now,
                        metrics_json = CAST(:metrics AS jsonb)
                    WHERE attempt_id = :attempt_id
                      AND job_id = :job_id
                      AND fence_token = :fence_token
                      AND worker_id = :worker_id
                      AND finished_at IS NULL
                    """
                ),
                {
                    "attempt_id": attempt_id,
                    "job_id": job_id,
                    "fence_token": handle.fence_token,
                    "worker_id": handle.worker_id,
                    "now": now,
                    "metrics": _json_param({"result": result} if result is not None else {}),
                },
            )
            if res_job.rowcount != 1 or res_att.rowcount != 1:
                raise StaleLeaseError(
                    "Completion rejected by fence: attempt_id and fence_token mismatch "
                    "(Design Spec §12.3, INV-014)",
                    context={
                        "job_id": handle.job_id,
                        "attempt_id": handle.attempt_id,
                        "fence_token": handle.fence_token,
                        "worker_id": handle.worker_id,
                    },
                )
        return True

    # ------------------------------------------------------------------ #
    # Fail (Design Spec §12.4)
    # ------------------------------------------------------------------ #
    def fail(
        self,
        handle: LeaseHandle,
        *,
        error_code: str,
        error_detail: dict[str, Any],
        retryable: bool,
        backoff_seconds: int | float | None = None,
        error_category: ErrorCategory | None = None,
    ) -> bool:
        """Record a failure and determine the next job state (Design Spec §12.4).

        - Category governs transition: transient / resource -> `retry_wait` (exponential
          backoff with bounded jitter); conflict / permanent / security -> `failed`;
          reaching `max_attempts` or poison detection -> `dead`.
        - When `error_category` is omitted, it is inferred from `retryable`
          (True -> TRANSIENT, False -> PERMANENT).
        - When `backoff_seconds` is omitted, it is computed via `RetryPolicy` (policy
          versions are persisted alongside the error details).
        - Fencing matches `complete`: any mismatch raises `StaleLeaseError`
          (Design Spec §12.3).
        """
        now = self._clock.now()
        job_id = _parse_uuid(handle.job_id, field="job_id")
        attempt_id = _parse_uuid(handle.attempt_id, field="attempt_id")
        category = error_category or (
            ErrorCategory.TRANSIENT if retryable else ErrorCategory.PERMANENT
        )
        with self._engine.begin() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT attempt_count, max_attempts
                    FROM ops.jobs
                    WHERE job_id = :job_id
                      AND fence_token = :fence_token
                      AND lease_owner = :worker_id
                      AND status IN ('leased', 'running')
                    FOR UPDATE
                    """
                ),
                {
                    "job_id": job_id,
                    "fence_token": handle.fence_token,
                    "worker_id": handle.worker_id,
                },
            ).first()
            if row is None:
                raise StaleLeaseError(
                    "Failure submission rejected by fence: fence_token or lease mismatch "
                    "(Design Spec §12.3, INV-014)",
                    context={
                        "job_id": handle.job_id,
                        "attempt_id": handle.attempt_id,
                        "fence_token": handle.fence_token,
                        "worker_id": handle.worker_id,
                    },
                )
            attempt_count, max_attempts = int(row[0]), int(row[1])
            action = decide_action(
                category,
                attempt_count=attempt_count,
                max_attempts=max_attempts,
                retryable=retryable,
            )
            # Poison detection (Design Spec §12.4): repeated occurrences of the same error code
            # transition early to `dead` so other jobs are not starved.
            prior_codes = [
                r[0]
                for r in conn.execute(
                    text(
                        """
                        SELECT error_code FROM ops.job_attempts
                        WHERE job_id = :job_id AND error_code IS NOT NULL
                        ORDER BY attempt_no
                        """
                    ),
                    {"job_id": job_id},
                ).fetchall()
            ]
            poisoned = self._poison_policy.is_poisoned(
                attempt_count=attempt_count,
                max_attempts=max_attempts,
                error_code=error_code,
                prior_error_codes=prior_codes,
            )
            if poisoned:
                action = RetryAction.DEAD

            delay = 0.0
            if action is RetryAction.RETRY_WAIT:
                delay = (
                    float(backoff_seconds)
                    if backoff_seconds is not None
                    else self._retry_policy.backoff_seconds(attempt_count, job_key=handle.job_id)
                )
            available_at = (
                now + timedelta(seconds=delay) if action is RetryAction.RETRY_WAIT else now
            )
            conn.execute(
                text(
                    """
                    UPDATE ops.jobs
                    SET status = :status,
                        lease_owner = NULL,
                        lease_expires_at = NULL,
                        heartbeat_at = NULL,
                        last_error_code = :error_code,
                        available_at = :available_at,
                        updated_at = :now
                    WHERE job_id = :job_id
                      AND fence_token = :fence_token
                      AND lease_owner = :worker_id
                    """
                ),
                {
                    "job_id": job_id,
                    "fence_token": handle.fence_token,
                    "worker_id": handle.worker_id,
                    "status": action.value,
                    "error_code": error_code,
                    "available_at": available_at,
                    "now": now,
                },
            )
            detail = {
                **error_detail,
                "category": category.value,
                "retry_action": action.value,
                "backoff_seconds": delay,
                "retry_policy_version": self._retry_policy.policy_version,
                "poison_policy_version": self._poison_policy.policy_version,
                "poisoned": poisoned,
            }
            res_att = conn.execute(
                text(
                    """
                    UPDATE ops.job_attempts
                    SET status = 'failed',
                        finished_at = :now,
                        error_code = :error_code,
                        error_detail_json = CAST(:detail AS jsonb)
                    WHERE attempt_id = :attempt_id
                      AND job_id = :job_id
                      AND fence_token = :fence_token
                      AND worker_id = :worker_id
                      AND finished_at IS NULL
                    """
                ),
                {
                    "attempt_id": attempt_id,
                    "job_id": job_id,
                    "fence_token": handle.fence_token,
                    "worker_id": handle.worker_id,
                    "now": now,
                    "error_code": error_code,
                    "detail": _json_param(detail),
                },
            )
            if res_att.rowcount != 1:
                raise StaleLeaseError(
                    "Failure submission rejected by fence: attempt is no longer open "
                    "(Design Spec §12.3, INV-014)",
                    context={
                        "job_id": handle.job_id,
                        "attempt_id": handle.attempt_id,
                        "fence_token": handle.fence_token,
                    },
                )
        return True

    # ------------------------------------------------------------------ #
    # Query
    # ------------------------------------------------------------------ #
    def get(self, job_id: str) -> JobRecord | None:
        """Read the current state of a job (`domain.ports.JobRecord`)."""
        jid = _parse_uuid(job_id, field="job_id")
        with self._engine.begin() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT job_id, job_type, job_version, payload_json, status,
                           scope_id, priority, fence_token, attempt_count, max_attempts,
                           lease_owner, lease_expires_at, correlation_id
                    FROM ops.jobs WHERE job_id = :job_id
                    """
                ),
                {"job_id": jid},
            ).first()
        if row is None:
            return None
        correlation_id = str(row[12]) if row[12] is not None else None
        return JobRecord(
            job_id=str(row[0]),
            job_type=JobType.safe_parse(row[1]),
            job_version=int(row[2]),
            payload=dict(row[3]) if row[3] is not None else {},
            status=JobStatus.safe_parse(row[4]),
            scope_id=str(row[5]) if row[5] is not None else None,
            priority=int(row[6]),
            fence_token=int(row[7]),
            attempt_count=int(row[8]),
            max_attempts=int(row[9]),
            lease_owner=row[10],
            lease_expires_at=row[11],
            correlation_id=correlation_id,
        )

    # ------------------------------------------------------------------ #
    # Recovery and Sweeping (Design Spec §12.2, §12.6, §12.7)
    # ------------------------------------------------------------------ #
    def recover_worker(self, worker_id: str) -> dict[str, int]:
        """Recover unfinished attempts belonging to this worker and verify leases (Design Spec §12.2).

        - Lease still owned by this worker with a matching fence: requeue into
          `retry_wait` (immediately claimable) and close the attempt as `interrupted`
          (process exit must not be treated as success or permanent failure,
          Design Spec §12.7).
        - Lease reassigned or job already terminal: close this attempt as `lost`
          (zombie attempt cleanup).
        """
        now = self._clock.now()
        requeued = 0
        closed = 0
        with self._engine.begin() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT a.attempt_id, a.job_id, a.fence_token,
                           j.fence_token AS job_fence, j.lease_owner, j.status
                    FROM ops.job_attempts a
                    JOIN ops.jobs j ON j.job_id = a.job_id
                    WHERE a.worker_id = :worker_id AND a.finished_at IS NULL
                    """
                ),
                {"worker_id": worker_id},
            ).fetchall()
            for attempt_id, job_id, attempt_fence, job_fence, lease_owner, status in rows:
                mine = (
                    lease_owner == worker_id
                    and int(job_fence) == int(attempt_fence)
                    and status in ("leased", "running")
                )
                if mine:
                    conn.execute(
                        text(
                            """
                            UPDATE ops.jobs
                            SET status = 'retry_wait',
                                lease_owner = NULL,
                                lease_expires_at = NULL,
                                heartbeat_at = NULL,
                                available_at = :now,
                                updated_at = :now
                            WHERE job_id = :job_id AND fence_token = :fence_token
                            """
                        ),
                        {"job_id": job_id, "now": now, "fence_token": int(attempt_fence)},
                    )
                    requeued += 1
                    new_status = "interrupted"
                else:
                    new_status = "lost"
                conn.execute(
                    text(
                        """
                        UPDATE ops.job_attempts
                        SET status = :status, finished_at = :now
                        WHERE attempt_id = :attempt_id AND finished_at IS NULL
                        """
                    ),
                    {"attempt_id": attempt_id, "status": new_status, "now": now},
                )
                closed += 1
        return {"requeued": requeued, "closed": closed}

    def release(self, handle: LeaseHandle, *, reason: str = "released") -> bool:
        """Release a releasable lease during graceful shutdown (Design Spec §12.7, §3.6).

        Releases only on fence match: moves the job back to `retry_wait` for immediate
        re-claim and marks the attempt `interrupted`. Returns False on fence mismatch
        (lease already reassigned; nothing to release).
        """
        now = self._clock.now()
        job_id = _parse_uuid(handle.job_id, field="job_id")
        attempt_id = _parse_uuid(handle.attempt_id, field="attempt_id")
        with self._engine.begin() as conn:
            res_job = conn.execute(
                text(
                    """
                    UPDATE ops.jobs
                    SET status = 'retry_wait',
                        lease_owner = NULL,
                        lease_expires_at = NULL,
                        heartbeat_at = NULL,
                        available_at = :now,
                        last_error_code = :reason,
                        updated_at = :now
                    WHERE job_id = :job_id
                      AND fence_token = :fence_token
                      AND lease_owner = :worker_id
                      AND status IN ('leased', 'running')
                    """
                ),
                {
                    "job_id": job_id,
                    "fence_token": handle.fence_token,
                    "worker_id": handle.worker_id,
                    "now": now,
                    "reason": reason,
                },
            )
            if res_job.rowcount != 1:
                return False
            conn.execute(
                text(
                    """
                    UPDATE ops.job_attempts
                    SET status = 'interrupted', finished_at = :now
                    WHERE attempt_id = :attempt_id
                      AND job_id = :job_id
                      AND fence_token = :fence_token
                      AND worker_id = :worker_id
                      AND finished_at IS NULL
                    """
                ),
                {
                    "attempt_id": attempt_id,
                    "job_id": job_id,
                    "fence_token": handle.fence_token,
                    "worker_id": handle.worker_id,
                    "now": now,
                },
            )
        return True

    def sweep_expired(self, *, backoff_seconds: float = 0.0) -> dict[str, int]:
        """Periodic sweeper for expired leases and timed-out attempts (Design Spec §12.6).

        - Resets expired `leased` / `running` jobs to `retry_wait` (clearing lease
          fields so they are immediately claimable) so the queue view does not stay
          stuck in zombie `running` state even when no worker is claiming.
        - Closes corresponding unfinished attempts as `timed_out` (preserving error
          history without wiping prior records).
        """
        now = self._clock.now()
        available_at = now + timedelta(seconds=backoff_seconds)
        with self._engine.begin() as conn:
            reset_rows = conn.execute(
                text(
                    """
                    UPDATE ops.jobs
                    SET status = 'retry_wait',
                        lease_owner = NULL,
                        lease_expires_at = NULL,
                        heartbeat_at = NULL,
                        available_at = :available_at,
                        updated_at = :now
                    WHERE status IN ('leased', 'running')
                      AND lease_expires_at IS NOT NULL
                      AND lease_expires_at < :now
                    RETURNING job_id
                    """
                ),
                {"now": now, "available_at": available_at},
            ).fetchall()
            reset_ids = [r[0] for r in reset_rows]
            closed = 0
            if reset_ids:
                res = conn.execute(
                    text(
                        """
                        UPDATE ops.job_attempts
                        SET status = 'timed_out', finished_at = :now
                        WHERE finished_at IS NULL AND job_id = ANY(CAST(:ids AS uuid[]))
                        """
                    ),
                    {"now": now, "ids": [str(j) for j in reset_ids]},
                )
                closed = res.rowcount
        return {"jobs_reset": len(reset_ids), "attempts_closed": closed}
