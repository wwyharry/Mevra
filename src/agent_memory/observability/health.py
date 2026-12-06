"""Health check snapshot models and pure aggregation functions (Design Spec §18.4).

Covers four check categories: `live`, `ready`, `consistency`, and `worker`. This module
defines only immutable snapshot dataclasses and pure report builders—callers collect
component snapshots and pass them in to produce report dicts:

- Performs no heavy full-database scans (collection stays in thin query callers);
- Never leaks raw content or connection credentials (snapshot `detail` is status text only).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, UTC


def _now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


@dataclass(frozen=True)
class ComponentSnapshot:
    """Single-component status snapshot (Design Spec §18.4).

    `detail` must contain status text only—never raw content or credentials.
    """

    name: str
    ok: bool
    detail: str = ""
    degraded: bool = False

    def to_dict(self) -> dict[str, object]:
        status = "ok"
        if not self.ok:
            status = "failed"
        elif self.degraded:
            status = "degraded"
        return {"name": self.name, "status": status, "detail": self.detail}


def _aggregate_status(snapshots: Sequence[ComponentSnapshot]) -> str:
    """Aggregate component snapshots into an overall status: `failed > degraded > ok`."""
    if any(not s.ok for s in snapshots):
        return "failed"
    if any(s.degraded for s in snapshots):
        return "degraded"
    return "ok"


@dataclass(frozen=True)
class LiveSnapshot:
    """Input for `live` check (Design Spec §18.4): process and core liveness, not data consistency."""

    components: tuple[ComponentSnapshot, ...] = ()


def build_live_report(snapshot: LiveSnapshot) -> dict[str, object]:
    """Build the `live` report covering event loop and baseline runtime dependencies."""
    status = _aggregate_status(snapshot.components)
    return {
        "check": "live",
        "status": status,
        "checked_at": _now_iso(),
        "components": [c.to_dict() for c in snapshot.components],
    }


@dataclass(frozen=True)
class ReadySnapshot:
    """Input for the `ready` check (Design Spec §18.4): boolean readiness flags for the data plane."""

    database_connectable: bool = False
    schema_compatible: bool = False
    ledger_readable: bool = False
    projections_serviceable: bool = False
    lock_self_check: bool = False
    model_self_check: bool = False
    details: Mapping[str, str] = field(default_factory=dict)

    def checks(self) -> list[tuple[str, bool]]:
        """List of readiness predicates as `(name, ok)` pairs."""
        return [
            ("database_connectable", self.database_connectable),
            ("schema_compatible", self.schema_compatible),
            ("ledger_readable", self.ledger_readable),
            ("projections_serviceable", self.projections_serviceable),
            ("lock_self_check", self.lock_self_check),
            ("model_self_check", self.model_self_check),
        ]


def build_ready_report(snapshot: ReadySnapshot) -> dict[str, object]:
    """Build the `ready` report.

    Covers DB connectivity, schema compatibility, ledger readability, projections, locks, and models.
    """
    checks = snapshot.checks()
    all_ok = all(ok for _, ok in checks)
    return {
        "check": "ready",
        "status": "ready" if all_ok else "not_ready",
        "checked_at": _now_iso(),
        "checks": [{"name": name, "ok": ok} for name, ok in checks],
        "details": dict(snapshot.details),
    }


@dataclass(frozen=True)
class ProjectionWatermark:
    """Single projection watermark snapshot (used by the `consistency` check)."""

    name: str
    version: str
    watermark: int
    healthy: bool = True

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "version": self.version,
            "watermark": self.watermark,
            "healthy": self.healthy,
        }


@dataclass(frozen=True)
class ConsistencySnapshot:
    """Input for `consistency` check (Design Spec §18.4).

    Captures canonical watermark, projection watermarks, degradations, and recent failures.
    """

    canonical_watermark: int = 0
    projections: tuple[ProjectionWatermark, ...] = ()
    degradations: tuple[str, ...] = ()
    recent_failures: tuple[str, ...] = ()


def build_consistency_report(snapshot: ConsistencySnapshot) -> dict[str, object]:
    """Build `consistency` report: surfaces watermark lag, degradations, and failures without scans."""
    projections = [p.to_dict() for p in snapshot.projections]
    lags = {
        p.name: snapshot.canonical_watermark - p.watermark for p in snapshot.projections
    }
    unready = [p.name for p in snapshot.projections if not p.healthy]
    status = "ok"
    if unready or snapshot.recent_failures:
        status = "failed"
    elif snapshot.degradations or any(lag > 0 for lag in lags.values()):
        status = "degraded"
    return {
        "check": "consistency",
        "status": status,
        "checked_at": _now_iso(),
        "canonical_watermark": snapshot.canonical_watermark,
        "projections": projections,
        "lag_events": lags,
        "degradations": list(snapshot.degradations),
        "recent_failures": list(snapshot.recent_failures),
    }


@dataclass(frozen=True)
class WorkerSnapshot:
    """Input for `worker` check (Design Spec §18.4): claims, heartbeats, expired leases, dead jobs."""

    queued: int = 0
    running: int = 0
    heartbeats_active: int = 0
    expired_leases: int = 0
    dead_jobs: int = 0


def build_worker_report(snapshot: WorkerSnapshot) -> dict[str, object]:
    """Build `worker` report covering queue depth, heartbeats, expired leases, and dead jobs."""
    status = "ok"
    if snapshot.dead_jobs > 0:
        status = "failed"
    elif snapshot.expired_leases > 0:
        status = "degraded"
    return {
        "check": "worker",
        "status": status,
        "checked_at": _now_iso(),
        "queued": snapshot.queued,
        "running": snapshot.running,
        "heartbeats_active": snapshot.heartbeats_active,
        "expired_leases": snapshot.expired_leases,
        "dead_jobs": snapshot.dead_jobs,
    }


def build_health_report(
    live: LiveSnapshot,
    ready: ReadySnapshot,
    consistency: ConsistencySnapshot,
    worker: WorkerSnapshot,
) -> dict[str, object]:
    """Aggregate all four checks (`live`, `ready`, `consistency`, `worker`) into one health report.

    Overall status takes the worst severity: `failed > not_ready > degraded > ok`.
    """
    reports = {
        "live": build_live_report(live),
        "ready": build_ready_report(ready),
        "consistency": build_consistency_report(consistency),
        "worker": build_worker_report(worker),
    }
    order = ["failed", "not_ready", "degraded", "ok"]
    statuses = [str(r["status"]) for r in reports.values()]
    overall = next(s for s in order if s in statuses) if statuses else "ok"
    return {
        "check": "health",
        "status": overall,
        "checked_at": _now_iso(),
        "reports": reports,
    }
