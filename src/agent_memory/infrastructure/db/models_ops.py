"""`ops` schema physical tables (Design Spec §6.13): operational control tables.

Covers jobs, idempotency, checkpoints, deletion execution, maintenance locks, and retention.

Shared conventions (Design Spec §6.1, §6.2, §6.13):
- `ops` is the operational authority: operational tables may include `updated_at`
  (their updates are not part of domain history, Design Spec §6.2).
- `scope_id` and `actor_id` are logical references only with no foreign keys to `core`,
  ensuring deletion execution and retention cleanup are never blocked by FK constraints
  (Design Spec §6.13, §12.3).
- `jobs` and `job_attempts` are hot tables with `fillfactor=90` (Design Spec §6.13, §16.5).
- Active jobs enforce a partial unique constraint on `dedupe_key` (Design Spec §6.15-8),
  and attempts enforce uniqueness per `(job_id, fence_token)`.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Sequence,
    Text,
    Uuid,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from agent_memory.domain.enums import JobStatus, JobType, RetentionTarget
from agent_memory.infrastructure.db.base import SHA256, Base, enum_check, values_check

OPS = "ops"

#: Global ledger event sequence (Design Spec §5.1, §6.7): BIGINT; gaps from rollbacks are allowed.
LEDGER_EVENT_SEQ = Sequence("ledger_event_seq", schema=OPS)

#: Active job statuses (Design Spec §6.15-8): predicate for the partial unique index on `dedupe_key`.
_ACTIVE_JOB_STATUSES = ("queued", "leased", "running", "retry_wait")


class IdempotencyRecord(Base):
    """`ops.idempotency_records`: idempotency records (Design Spec §6.13, §7.4).

    Initial record insertion occurs in the same transaction as the commit.
    """

    __tablename__ = "idempotency_records"

    # Composite primary key: (scope_id, actor_id, operation, idempotency_key) (Design Spec §6.13)
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    actor_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    operation: Mapped[str] = mapped_column(Text, primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(Text, primary_key=True)
    request_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    state: Mapped[str] = mapped_column(Text, nullable=False)
    resource_ids_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    result_json: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=True)
    job_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = ({"schema": OPS},)


class Job(Base):
    """`ops.jobs`: durable job queue (Design Spec §6.13, §12.2). `fence_token` increments on every claim."""

    __tablename__ = "jobs"

    job_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    # Nullable for system jobs, required for business jobs (Design Spec §6.13); logical reference, no FK.
    scope_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    job_type: Mapped[str] = mapped_column(Text, nullable=False)
    job_version: Mapped[int] = mapped_column(Integer, nullable=False)
    payload_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    # Smaller values mean higher priority (Design Spec §6.13); range unspecified, no CHECK constraint.
    priority: Mapped[int] = mapped_column(Integer, nullable=False)
    dedupe_key: Mapped[str | None] = mapped_column(Text, nullable=True)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    lease_owner: Mapped[str | None] = mapped_column(Text, nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    fence_token: Mapped[int] = mapped_column(BigInteger, nullable=False)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False)
    last_error_code: Mapped[str | None] = mapped_column(Text, nullable=True)
    correlation_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    created_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_jobs_job_type", "job_type", JobType),
        enum_check("ck_jobs_status", "status", JobStatus),
        values_check("ck_jobs_job_version", "job_version >= 1"),
        values_check("ck_jobs_fence_token", "fence_token >= 0"),
        values_check("ck_jobs_max_attempts", "max_attempts >= 1"),
        values_check("ck_jobs_attempt_count", "attempt_count >= 0"),
        values_check("ck_jobs_created_event_seq", "created_event_seq > 0"),
        # Partial unique index on dedupe_key for active jobs (Design Spec §6.15-8); NULLs do not deduplicate.
        Index(
            "uq_jobs_dedupe_key_active",
            "dedupe_key",
            unique=True,
            postgresql_where=Text("status IN ('queued', 'leased', 'running', 'retry_wait')"),
        ),
        Index("ix_jobs_status_available_at_priority_created_at",
              "status", "available_at", "priority", "created_at"),
        Index("ix_jobs_lease_expires_at", "lease_expires_at"),
        Index("ix_jobs_job_type_status", "job_type", "status"),
        # Hot table with fillfactor=90 (Design Spec §6.13, §16.5)
        {"schema": OPS, "postgresql_with": {"fillfactor": 90}},
    )


class JobAttempt(Base):
    """`ops.job_attempts`: job execution attempts (Design Spec §6.13).

    Completion must match both `attempt_id` and `fence_token`.
    """

    __tablename__ = "job_attempts"

    attempt_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    job_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("ops.jobs.job_id", name="fk_job_attempts_job_id"), nullable=False
    )
    attempt_no: Mapped[int] = mapped_column(Integer, nullable=False)
    fence_token: Mapped[int] = mapped_column(BigInteger, nullable=False)
    worker_id: Mapped[str] = mapped_column(Text, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Spec ambiguity (Design Spec §6.13): attempt status values are not enumerated; kept as open TEXT
    # (job-level status is constrained by JobStatus CHECK).
    status: Mapped[str] = mapped_column(Text, nullable=False)
    error_code: Mapped[str | None] = mapped_column(Text, nullable=True)
    error_detail_json: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
    metrics_json: Mapped[Any] = mapped_column(JSONB, nullable=False)

    __table_args__ = (
        values_check("ck_job_attempts_attempt_no", "attempt_no >= 1"),
        values_check("ck_job_attempts_fence_token", "fence_token >= 0"),
        Index("uq_job_attempts_job_id_attempt_no", "job_id", "attempt_no", unique=True),
        Index("uq_job_attempts_job_id_fence_token", "job_id", "fence_token", unique=True),
        {"schema": OPS, "postgresql_with": {"fillfactor": 90}},
    )


class LedgerCheckpoint(Base):
    """`ops.ledger_checkpoints`: single-row ledger checkpoint (Design Spec §6.13, §7.3).

    `checkpoint_name` is fixed to `'canonical'`.
    """

    __tablename__ = "ledger_checkpoints"

    checkpoint_name: Mapped[str] = mapped_column(Text, primary_key=True)
    last_committed_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check(
            "ck_ledger_checkpoints_checkpoint_name", "checkpoint_name = 'canonical'"
        ),
        values_check("ck_ledger_checkpoints_last_committed_event_seq", "last_committed_event_seq >= 0"),
        {"schema": OPS},
    )


class ProjectionCheckpoint(Base):
    """`ops.projection_checkpoints`: projection watermarks and cutover state (Design Spec §6.13, §9.3)."""

    __tablename__ = "projection_checkpoints"

    projection_name: Mapped[str] = mapped_column(Text, primary_key=True)
    projection_version: Mapped[str] = mapped_column(Text, primary_key=True)
    last_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    # Spec ambiguity (Design Spec §6.13): no event has been processed at build start; nullable.
    last_event_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    build_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    source_schema_version: Mapped[str] = mapped_column(Text, nullable=False)
    algorithm_identity_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    validation_json: Mapped[Any] = mapped_column(JSONB, nullable=False)

    __table_args__ = (
        values_check("ck_projection_checkpoints_last_event_seq", "last_event_seq >= 0"),
        {"schema": OPS},
    )


class DeletionRequest(Base):
    """`ops.deletion_requests`: authorized deletion requests (Design Spec §6.13, §12.3)."""

    __tablename__ = "deletion_requests"

    deletion_request_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    # Audit records must remain after deleting target scopes/actors, so no foreign keys are created.
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    requested_by_actor_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    authorization_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    selector_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    deletion_policy: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    backup_policy_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    approved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Spec ambiguity (Design Spec §6.13): cleanup report is written upon completion; nullable.
    report_json: Mapped[Any | None] = mapped_column(JSONB, nullable=True)

    __table_args__ = ({"schema": OPS},)


class DeletionItem(Base):
    """`ops.deletion_items`: deletion execution items (Design Spec §6.13).

    Cleanup reports must never copy deleted content.
    """

    __tablename__ = "deletion_items"

    deletion_item_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    deletion_request_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "ops.deletion_requests.deletion_request_id",
            name="fk_deletion_items_deletion_request_id",
        ),
        nullable=False,
    )
    target_type: Mapped[str] = mapped_column(Text, nullable=False)
    target_token: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.13): in-database objects have no external storage location; nullable.
    storage_location: Mapped[str | None] = mapped_column(Text, nullable=True)
    action: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    error_json: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = ({"schema": OPS},)


class MaintenanceLock(Base):
    """`ops.maintenance_locks`: maintenance mutual-exclusion locks (Design Spec §6.13, §3.5).

    Does not replace PostgreSQL transaction locks.
    """

    __tablename__ = "maintenance_locks"

    lock_name: Mapped[str] = mapped_column(Text, primary_key=True)
    owner_id: Mapped[str] = mapped_column(Text, nullable=False)
    fence_token: Mapped[int] = mapped_column(BigInteger, nullable=False)
    acquired_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        values_check("ck_maintenance_locks_fence_token", "fence_token >= 0"),
        {"schema": OPS},
    )


class RetentionPolicy(Base):
    """`ops.retention_policies`: retention policies (Design Spec §6.13, §12.3).

    A NULL `scope_id` represents the global default policy.
    """

    __tablename__ = "retention_policies"

    policy_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    target_type: Mapped[str] = mapped_column(Text, nullable=False)
    retention_days: Mapped[int] = mapped_column(Integer, nullable=False)
    audit_exempt_rule_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    policy_version: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_retention_policies_target_type", "target_type", RetentionTarget),
        values_check("ck_retention_policies_retention_days", "retention_days >= 0"),
        values_check("ck_retention_policies_policy_version", "policy_version >= 1"),
        {"schema": OPS},
    )


class RetentionRun(Base):
    """`ops.retention_runs`: retention cleanup execution records (Design Spec §6.13).

    Cleanup runs must be auditable and recoverable.
    """

    __tablename__ = "retention_runs"

    run_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    policy_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("ops.retention_policies.policy_id", name="fk_retention_runs_policy_id"),
        nullable=False,
    )
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    scanned_count: Mapped[int] = mapped_column(Integer, nullable=False)
    deleted_count: Mapped[int] = mapped_column(Integer, nullable=False)
    exempt_count: Mapped[int] = mapped_column(Integer, nullable=False)
    failed_items_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)

    __table_args__ = (
        values_check("ck_retention_runs_scanned_count", "scanned_count >= 0"),
        values_check("ck_retention_runs_deleted_count", "deleted_count >= 0"),
        values_check("ck_retention_runs_exempt_count", "exempt_count >= 0"),
        {"schema": OPS},
    )
