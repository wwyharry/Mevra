"""AdminService: implementation of dto.AdminServiceProto (Design Spec §18.4, §17.3, §0.4).

- `capability_matrix`: capability matrix (observability.capability, §0.4 honesty principle);
- `consistency`: canonical watermark, projection watermarks, degradations, and recent failures
  (§18.4) -- lightweight count/watermark/status queries only; no heavy full-table scans and no
  leakage of body text or connection credentials;
- `worker_status`: claimed jobs, heartbeats, expired leases, and dead jobs (§18.4).

`build_admin_service(container)` is the api.container service resolution factory (where container
is agent_memory.api.container.ServiceContainer), wired via application/services/__init__.py.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.infrastructure.db.models_ops import Job
from agent_memory.observability.capability import CapabilityRegistry

if TYPE_CHECKING:  # pragma: no cover -- typing only
    from agent_memory.api.container import ServiceContainer
    from agent_memory.domain.ports import Clock

#: Upper bound on worker_status detail lists (lightweight query, §18.4)
_DETAIL_LIMIT = 10

#: Active job statuses (used for claim/heartbeat checks)
_ACTIVE_JOB_STATUSES = ("queued", "leased", "running", "retry_wait")


class _ProbeProto(Protocol):
    """Lightweight probe protocol required by AdminService (subset of api.startup.DbProbe)."""

    def canonical_watermark(self) -> int: ...

    def projection_checkpoints(self) -> list[dict[str, Any]]: ...

    def job_stats(self) -> dict[str, int]: ...


class AdminService:
    """Admin consistency view service (§18.4: consistency / worker / capability_matrix)."""

    def __init__(
        self,
        *,
        probe: _ProbeProto,
        session_factory: sessionmaker[Session],
        capability_registry: CapabilityRegistry,
        clock: Clock | None = None,
    ) -> None:
        self._probe = probe
        self._session_factory = session_factory
        self._capabilities = capability_registry
        self._clock = clock

    # ------------------------------------------------------------------ #
    # dto.AdminServiceProto
    # ------------------------------------------------------------------ #
    def capability_matrix(self) -> dict[str, Any]:
        """Capability matrix (§17.3/§0.4): shares the same source as docs/CAPABILITY_MATRIX.md."""
        return dict(self._capabilities.to_dict())

    def consistency(self) -> dict[str, Any]:
        """Consistency view (§18.4): canonical watermark, projections, degradations, failures."""
        canonical = 0
        projections: list[dict[str, Any]] = []
        try:
            canonical = int(self._probe.canonical_watermark())
            for row in self._probe.projection_checkpoints():
                projections.append(
                    {
                        "name": str(row.get("projection_name", "")),
                        "version": str(row.get("projection_version", "")),
                        "watermark": int(row.get("last_event_seq", 0) or 0),
                        "status": str(row.get("status", "")),
                        "healthy": str(row.get("status", "")) != "failed",
                    }
                )
        except Exception as exc:  # noqa: BLE001 -- surface watermark query failure honestly (§0.4)
            projections.append({"error": f"{type(exc).__name__}"})
        degradations = sorted(
            item.name
            for item in self._capabilities.all()
            if str(item.status) in ("degraded", "unavailable")
        )
        recent_failures = self._recent_failures()
        return {
            "check": "consistency",
            "canonical_watermark": canonical,
            "projections": projections,
            "degradations": degradations,
            "recent_failures": recent_failures,
            "generated_at": self._now().isoformat(),
        }

    def worker_status(self) -> dict[str, Any]:
        """Worker view (§18.4): claimed jobs, heartbeats, expired leases, and dead jobs."""
        now = self._now()
        stats: dict[str, int] = {}
        try:
            stats = dict(self._probe.job_stats())
        except Exception as exc:  # noqa: BLE001
            return {
                "check": "worker",
                "status": "failed",
                "detail": f"job status query failed: {type(exc).__name__}",
            }
        with self._session_factory() as session:
            leased = self._job_rows(
                session, Job.status.in_(("leased", "running")), now, expired=False
            )
            expired = self._job_rows(
                session,
                Job.status.in_(("leased", "running")),
                now,
                expired=True,
            )
            dead = self._job_rows(session, Job.status == "dead", now, expired=False)
        return {
            "check": "worker",
            "queued": int(stats.get("queued", 0) or 0),
            "running": int(stats.get("running", 0) or 0),
            "heartbeats_active": int(stats.get("heartbeats_active", 0) or 0),
            "expired_leases": int(stats.get("expired_leases", 0) or 0),
            "dead_jobs": int(stats.get("dead_jobs", 0) or 0),
            "claimed": leased,
            "expired": expired,
            "dead": dead,
            "generated_at": now.isoformat(),
        }

    # ------------------------------------------------------------------ #
    # Internal: lightweight queries (§18.4 forbids heavy full scans)
    # ------------------------------------------------------------------ #
    def _job_rows(
        self, session: Session, cond: Any, now: datetime, *, expired: bool
    ) -> list[dict[str, Any]]:
        stmt = select(Job).where(cond)
        if expired:
            stmt = stmt.where(Job.lease_expires_at.is_not(None), Job.lease_expires_at < now)
        rows = session.execute(stmt.order_by(Job.updated_at.desc()).limit(_DETAIL_LIMIT)).scalars()
        return [
            {
                "job_id": str(row.job_id),
                "job_type": row.job_type,
                "status": row.status,
                "lease_owner": row.lease_owner,
                "heartbeat_at": row.heartbeat_at.isoformat() if row.heartbeat_at else None,
                "lease_expires_at": (
                    row.lease_expires_at.isoformat() if row.lease_expires_at else None
                ),
                "attempt_count": int(row.attempt_count),
                "max_attempts": int(row.max_attempts),
                "last_error_code": row.last_error_code,
            }
            for row in rows
        ]

    def _recent_failures(self) -> list[dict[str, Any]]:
        """Recent failures (§18.4): failed/dead jobs and failed projection checkpoints (bounded)."""
        failures: list[dict[str, Any]] = []
        with self._session_factory() as session:
            rows = session.execute(
                select(Job)
                .where(Job.status.in_(("failed", "dead")))
                .order_by(Job.updated_at.desc())
                .limit(_DETAIL_LIMIT)
            ).scalars()
            for row in rows:
                failures.append(
                    {
                        "kind": "job",
                        "job_id": str(row.job_id),
                        "job_type": row.job_type,
                        "status": row.status,
                        "last_error_code": row.last_error_code,
                    }
                )
        try:
            for row in self._probe.projection_checkpoints():
                if str(row.get("status", "")) == "failed":
                    failures.append(
                        {
                            "kind": "projection",
                            "name": str(row.get("projection_name", "")),
                            "version": str(row.get("projection_version", "")),
                        }
                    )
        except Exception:  # noqa: BLE001 -- probe failure must not block job failure reporting
            pass
        return failures

    def _now(self) -> datetime:
        if self._clock is not None:
            return self._clock.now()
        return datetime.now(UTC)


def build_admin_service(container: ServiceContainer) -> AdminService:
    """api.container service resolution factory: wire probe and capability registry from container."""
    return AdminService(
        probe=container.probe,
        session_factory=container.session_factory,
        capability_registry=container.capability_registry,
        clock=container.clock,
    )


__all__ = [
    "AdminService",
    "build_admin_service",
]
