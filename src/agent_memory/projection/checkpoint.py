"""Projection checkpoints and read watermarks (Design Spec §6.13 ops.projection_checkpoints, §7.5 read
consistency).

Responsibilities:
- Manage `ops.projection_checkpoints`: last_event_seq, status (building/serving, etc.),
  algorithm_identity_json, validation_json (including index-existence checks, §6.15-14);
- Monotonic checkpoints: advance only increases (INV-007: zero checkpoint regressions),
  and duplicate deliveries are skipped idempotently;
- Read-your-writes wait (§7.5): wait for projection to catch up to event_seq; on timeout
  raise `PROJECTION_NOT_READY` (default wait <= 2s; caller must fall back to canonical
  reads or return explicit 503);
- Common watermark resolution (§7.5 consistent_snapshot): take the common supported value
  (min) across checkpoints of all projections required by a query.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.domain.errors import InvariantViolationError, ProjectionNotReadyError
from agent_memory.infrastructure.db.models_ops import ProjectionCheckpoint

#: Projection version statuses (Design Spec §6.13: building/serving, etc.;
#: prior version during observation window is marked observing)
CHECKPOINT_STATUS_BUILDING = "building"
CHECKPOINT_STATUS_SERVING = "serving"
CHECKPOINT_STATUS_OBSERVING = "observing"
CHECKPOINT_STATUS_DROPPED = "dropped"

#: Default read-your-writes wait ceiling (Design Spec §17.x: <= 2s; on timeout fall back or 503)
DEFAULT_WAIT_TIMEOUT_SECONDS = 2.0

#: Polling interval while waiting
DEFAULT_POLL_INTERVAL_SECONDS = 0.02


@dataclass(frozen=True, slots=True)
class CheckpointView:
    """Read-only view of a projection checkpoint."""

    projection_name: str
    projection_version: str
    last_event_seq: int
    last_event_id: uuid.UUID | None
    status: str
    build_id: uuid.UUID
    source_schema_version: str
    algorithm_identity: Mapping[str, Any]
    validation: Mapping[str, Any]
    updated_at: datetime


def _view(row: ProjectionCheckpoint) -> CheckpointView:
    return CheckpointView(
        projection_name=row.projection_name,
        projection_version=row.projection_version,
        last_event_seq=int(row.last_event_seq),
        last_event_id=row.last_event_id,
        status=str(row.status),
        build_id=row.build_id,
        source_schema_version=str(row.source_schema_version),
        algorithm_identity=dict(row.algorithm_identity_json or {}),
        validation=dict(row.validation_json or {}),
        updated_at=row.updated_at,
    )


class ProjectionCheckpointStore:
    """Control plane for ops.projection_checkpoints (Design Spec §6.13, §9.1, §9.3)."""

    # ------------------------------------------------------------------ #
    # Creation and lookup
    # ------------------------------------------------------------------ #
    def ensure(
        self,
        session: Session,
        projection_name: str,
        projection_version: str,
        *,
        algorithm_identity: Mapping[str, Any],
        source_schema_version: str,
        build_id: uuid.UUID,
        status: str = CHECKPOINT_STATUS_BUILDING,
        last_event_seq: int = 0,
    ) -> CheckpointView:
        """Idempotently create a projection checkpoint; if it exists, return as-is without overwriting."""
        now = datetime.now(timezone.utc)
        stmt = (
            pg_insert(ProjectionCheckpoint)
            .values(
                projection_name=projection_name,
                projection_version=projection_version,
                last_event_seq=last_event_seq,
                last_event_id=None,
                status=status,
                build_id=build_id,
                source_schema_version=source_schema_version,
                algorithm_identity_json=dict(algorithm_identity),
                started_at=now,
                updated_at=now,
                completed_at=None,
                validation_json={},
            )
            .on_conflict_do_nothing(index_elements=["projection_name", "projection_version"])
        )
        session.execute(stmt)
        row = self.get(session, projection_name, projection_version)
        if row is None:
            raise InvariantViolationError(
                "projection checkpoint ensure failed",
                context={
                    "projection_name": projection_name,
                    "projection_version": projection_version,
                },
            )
        return row

    def get(
        self,
        session: Session,
        projection_name: str,
        projection_version: str,
        *,
        for_update: bool = False,
    ) -> CheckpointView | None:
        stmt = select(ProjectionCheckpoint).where(
            ProjectionCheckpoint.projection_name == projection_name,
            ProjectionCheckpoint.projection_version == projection_version,
        )
        if for_update:
            stmt = stmt.with_for_update()
        row = session.execute(stmt).scalar_one_or_none()
        return None if row is None else _view(row)

    def list_versions(self, session: Session, projection_name: str) -> tuple[CheckpointView, ...]:
        """List all versions of a projection (ordered by version name, including non-serving during
        blue-green).
        """
        rows = (
            session.execute(
                select(ProjectionCheckpoint)
                .where(ProjectionCheckpoint.projection_name == projection_name)
                .order_by(ProjectionCheckpoint.projection_version)
            )
            .scalars()
            .all()
        )
        return tuple(_view(row) for row in rows)

    def serving_version(self, session: Session, projection_name: str) -> str | None:
        """Return the current serving version name, or None if none is serving."""
        row = session.execute(
            select(ProjectionCheckpoint.projection_version)
            .where(
                ProjectionCheckpoint.projection_name == projection_name,
                ProjectionCheckpoint.status == CHECKPOINT_STATUS_SERVING,
            )
            .order_by(ProjectionCheckpoint.projection_version)
            .limit(1)
        ).scalar_one_or_none()
        return row

    # ------------------------------------------------------------------ #
    # Watermark advancement (monotonic, INV-007)
    # ------------------------------------------------------------------ #
    def advance(
        self,
        session: Session,
        projection_name: str,
        projection_version: str,
        *,
        last_event_seq: int,
        last_event_id: uuid.UUID | None = None,
    ) -> None:
        """Advance watermark to last_event_seq; strictly non-decreasing, raising on regression (INV-007).

        Must share a transaction with the projection writes (Design Spec §9.1);
        repeating the same value is idempotent.
        """
        stmt = (
            select(ProjectionCheckpoint)
            .where(
                ProjectionCheckpoint.projection_name == projection_name,
                ProjectionCheckpoint.projection_version == projection_version,
            )
            .with_for_update()
        )
        row = session.execute(stmt).scalar_one_or_none()
        if row is None:
            raise InvariantViolationError(
                "projection checkpoint missing on advance",
                context={
                    "projection_name": projection_name,
                    "projection_version": projection_version,
                },
            )
        current = int(row.last_event_seq)
        if last_event_seq < current:
            raise InvariantViolationError(
                "projection checkpoint regression forbidden (INV-007)",
                context={
                    "projection_name": projection_name,
                    "projection_version": projection_version,
                    "current": current,
                    "attempted": last_event_seq,
                },
            )
        if last_event_seq == current:
            return
        row.last_event_seq = last_event_seq
        row.last_event_id = last_event_id
        row.updated_at = datetime.now(timezone.utc)

    # ------------------------------------------------------------------ #
    # Status and validation
    # ------------------------------------------------------------------ #
    def set_status(
        self,
        session: Session,
        projection_name: str,
        projection_version: str,
        status: str,
        *,
        validation: Mapping[str, Any] | None = None,
        completed: bool = False,
    ) -> None:
        """Update projection version status; completed=True stamps completed_at (Design Spec §9.3)."""
        stmt = (
            select(ProjectionCheckpoint)
            .where(
                ProjectionCheckpoint.projection_name == projection_name,
                ProjectionCheckpoint.projection_version == projection_version,
            )
            .with_for_update()
        )
        row = session.execute(stmt).scalar_one_or_none()
        if row is None:
            raise InvariantViolationError(
                "projection checkpoint missing on status change",
                context={
                    "projection_name": projection_name,
                    "projection_version": projection_version,
                },
            )
        row.status = status
        row.updated_at = datetime.now(timezone.utc)
        if validation is not None:
            row.validation_json = dict(validation)
        if completed:
            row.completed_at = datetime.now(timezone.utc)

    def record_validation(
        self,
        session: Session,
        projection_name: str,
        projection_version: str,
        validation: Mapping[str, Any],
    ) -> None:
        """Write validation_json (including index-existence verification results, Design Spec §6.15-14)."""
        self.set_status(
            session,
            projection_name,
            projection_version,
            status=(
                self.get(session, projection_name, projection_version)
                or CheckpointView(
                    projection_name=projection_name,
                    projection_version=projection_version,
                    last_event_seq=0,
                    last_event_id=None,
                    status=CHECKPOINT_STATUS_BUILDING,
                    build_id=uuid.uuid4(),
                    source_schema_version="",
                    algorithm_identity={},
                    validation={},
                    updated_at=datetime.now(timezone.utc),
                )
            ).status,
            validation=validation,
        )

    # ------------------------------------------------------------------ #
    # Read consistency (Design Spec §7.5)
    # ------------------------------------------------------------------ #
    def read_your_writes_wait(
        self,
        session_factory: sessionmaker[Session],
        projection_name: str,
        projection_version: str,
        event_seq: int,
        *,
        timeout: float = DEFAULT_WAIT_TIMEOUT_SECONDS,
        poll_interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        """Wait for a projection to catch up to the written event_seq (Design Spec §7.5 read-your-writes).

        Raises `ProjectionNotReadyError` (PROJECTION_NOT_READY, 503) on timeout;
        callers should fall back to canonical reads or explicitly accept a stale read.
        """
        deadline = monotonic() + timeout
        while True:
            session = session_factory()
            try:
                view = self.get(session, projection_name, projection_version)
                watermark = view.last_event_seq if view is not None else 0
            finally:
                session.close()
            if watermark >= event_seq:
                return
            if monotonic() >= deadline:
                raise ProjectionNotReadyError(
                    "projection did not catch up within read-your-writes window (Design Spec §7.5)",
                    context={
                        "projection_name": projection_name,
                        "projection_version": projection_version,
                        "target_seq": event_seq,
                        "watermark": watermark,
                        "timeout_seconds": timeout,
                    },
                )
            sleep(poll_interval)

    def common_watermark(
        self,
        session: Session,
        requirements: Mapping[str, str | None],
    ) -> int:
        """Common watermark for consistent_snapshot (Design Spec §7.5): min across required checkpoints.

        `requirements`: mapping of projection name -> version name (None selects the current serving version).
        Raises `ProjectionNotReadyError` if any required projection is missing; never fakes a consistent
        snapshot.
        """
        if not requirements:
            raise InvariantViolationError("consistent_snapshot needs at least one projection")
        watermarks: list[int] = []
        for name, version in sorted(requirements.items()):
            resolved = version if version is not None else self.serving_version(session, name)
            if resolved is None:
                raise ProjectionNotReadyError(
                    "projection has no serving version for consistent_snapshot (Design Spec §7.5)",
                    context={"projection_name": name},
                )
            view = self.get(session, name, resolved)
            if view is None:
                raise ProjectionNotReadyError(
                    "projection checkpoint missing for consistent_snapshot (Design Spec §7.5)",
                    context={"projection_name": name, "projection_version": resolved},
                )
            watermarks.append(view.last_event_seq)
        return min(watermarks)


__all__ = [
    "CHECKPOINT_STATUS_BUILDING",
    "CHECKPOINT_STATUS_DROPPED",
    "CHECKPOINT_STATUS_OBSERVING",
    "CHECKPOINT_STATUS_SERVING",
    "DEFAULT_POLL_INTERVAL_SECONDS",
    "DEFAULT_WAIT_TIMEOUT_SECONDS",
    "CheckpointView",
    "ProjectionCheckpointStore",
]
