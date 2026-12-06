"""Admin and health-check routes (Design Spec §18.4 health checks, §17.3 capability matrix, §3.6 shutdown).

- `/health/live|ready|consistency|worker` aggregate via `observability.health`;
- `/admin/capability-matrix` reads the container's capability registry directly (§0.4 honesty principle);
- `/admin/consistency` delegates to AdminService (503 CAPABILITY_UNAVAILABLE if missing);
- `/admin/stop` accepts loopback requests only and triggers graceful shutdown (Design Spec §3.6).

Health checks never perform heavy full-database scans and never leak content or connection
credentials (Design Spec §18.4): only short count/watermark queries and status booleans.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from agent_memory.api.routes import get_container, require_service
from agent_memory.api.startup import SUPPORTED_MIGRATION_HEADS
from agent_memory.domain.errors import ScopeForbiddenError
from agent_memory.observability.health import (
    ComponentSnapshot,
    ConsistencySnapshot,
    LiveSnapshot,
    ProjectionWatermark,
    ReadySnapshot,
    WorkerSnapshot,
    build_consistency_report,
    build_live_report,
    build_ready_report,
    build_worker_report,
)

#: Loopback addresses allowed to trigger shutdown (Design Spec §3.6/§17.3-11)
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})

router = APIRouter(tags=["admin"])


# --------------------------------------------------------------------------- #
# Health checks (Design Spec §18.4)
# --------------------------------------------------------------------------- #


@router.get("/health/live")
def health_live() -> dict[str, object]:
    """Liveness: event loop and basic process dependencies are running (not data consistency, §18.4)."""
    snapshot = LiveSnapshot(
        components=(ComponentSnapshot(name="event_loop", ok=True, detail="asyncio running"),)
    )
    return build_live_report(snapshot)


def _ready_snapshot(request: Request) -> ReadySnapshot:
    container = get_container(request)
    details: dict[str, str] = {}
    database_ok = schema_ok = ledger_ok = projections_ok = False
    try:
        container.probe.server_version()
        database_ok = True
    except Exception as exc:
        details["database"] = f"unreachable: {type(exc).__name__}"
    try:
        head = container.probe.migration_head()
        schema_ok = head is not None and head in SUPPORTED_MIGRATION_HEADS
        details["migration_head"] = str(head)
    except Exception as exc:
        details["migration_head"] = f"unreadable: {type(exc).__name__}"
    try:
        ledger_ok = container.probe.ledger_readable()
    except Exception as exc:
        details["ledger"] = f"unreadable: {type(exc).__name__}"
    try:
        rows = container.probe.projection_checkpoints()
        projections_ok = not any(str(r.get("status", "")) == "failed" for r in rows)
        details["projections"] = f"checkpoints={len(rows)}"
    except Exception as exc:
        details["projections"] = f"unreadable: {type(exc).__name__}"
    # Lock and model self-checks come from startup report (Design Spec §18.4: required for readiness)
    lock_ok = model_ok = False
    report = container.startup_report
    if report is not None:
        for r in report.results:
            if r.name == "Advisory lock acquisition and writer role":
                lock_ok = r.ok
            elif r.name == "ModelGateway API key and minimal invocation":
                model_ok = r.ok
        details["startup"] = "startup checks executed"
    else:
        details["startup"] = "startup checks not run (lock/model self-checks treated as failed)"
    return ReadySnapshot(
        database_connectable=database_ok,
        schema_compatible=schema_ok,
        ledger_readable=ledger_ok,
        projections_serviceable=projections_ok,
        lock_self_check=lock_ok,
        model_self_check=model_ok,
        details=details,
    )


@router.get("/health/ready")
def health_ready(request: Request) -> dict[str, object]:
    """Readiness: database, schema, ledger, projections, lock, and model self-checks (Design Spec §18.4)."""
    return build_ready_report(_ready_snapshot(request))


@router.get("/health/consistency")
def health_consistency(request: Request) -> dict[str, object]:
    """Consistency: canonical watermark, projection watermarks, degradations, and recent failures (§18.4)."""
    container = get_container(request)
    canonical = 0
    projections: list[ProjectionWatermark] = []
    try:
        canonical = container.probe.canonical_watermark()
        for row in container.probe.projection_checkpoints():
            projections.append(
                ProjectionWatermark(
                    name=str(row.get("projection_name", "")),
                    version=str(row.get("projection_version", "")),
                    watermark=int(row.get("last_event_seq", 0) or 0),
                    healthy=str(row.get("status", "")) != "failed",
                )
            )
    except Exception:
        pass  # Watermark query failed -> report 0 and let status fields reflect actual state
    degradations = tuple(
        item.name
        for item in container.capability_registry.all()
        if str(item.status) in ("degraded", "unavailable")
    )
    snapshot = ConsistencySnapshot(
        canonical_watermark=canonical,
        projections=tuple(projections),
        degradations=degradations,
        recent_failures=(),
    )
    return build_consistency_report(snapshot)


@router.get("/health/worker")
def health_worker(request: Request) -> dict[str, object]:
    """Worker health: queued/running counts, active heartbeats, expired leases, and dead jobs (§18.4)."""
    container = get_container(request)
    try:
        stats = container.probe.job_stats()
        snapshot = WorkerSnapshot(
            queued=int(stats.get("queued", 0) or 0),
            running=int(stats.get("running", 0) or 0),
            heartbeats_active=int(stats.get("heartbeats_active", 0) or 0),
            expired_leases=int(stats.get("expired_leases", 0) or 0),
            dead_jobs=int(stats.get("dead_jobs", 0) or 0),
        )
        return build_worker_report(snapshot)
    except Exception as exc:
        return {
            "check": "worker",
            "status": "failed",
            "detail": f"job stats query failed: {type(exc).__name__}",
        }


# --------------------------------------------------------------------------- #
# Admin views (Design Spec §17.3, §18.4)
# --------------------------------------------------------------------------- #


@router.get("/admin/capability-matrix")
def capability_matrix(request: Request) -> dict[str, Any]:
    """Capability matrix (Design Spec §17.3/§0.4): shares the same source as docs/CAPABILITY_MATRIX.md.

    Resolves all DTO services first so service-level capability annotations match actual
    route degradation behavior (§0.4).
    """
    container = get_container(request)
    container.build_services()
    matrix: dict[str, Any] = container.capability_registry.to_dict()
    if container.startup_report is not None:
        matrix["startup"] = container.startup_report.to_dict()
    return matrix


@router.get("/admin/consistency")
def admin_consistency(request: Request) -> Any:
    """Consistency view (Design Spec §18.4): returns 503 CAPABILITY_UNAVAILABLE if AdminService is missing."""
    service = require_service(request, "admin", "Admin Consistency View Service")
    return service.consistency()


@router.post("/admin/stop")
def admin_stop(request: Request) -> JSONResponse:
    """Trigger graceful shutdown (Design Spec §3.6): loopback clients only."""
    client_host = request.client.host if request.client is not None else None
    if client_host not in _LOOPBACK_HOSTS:
        raise ScopeForbiddenError(
            "Shutdown endpoint is restricted to loopback addresses",
            context={"client_host": client_host},
        )
    container = get_container(request)
    container.stop_signal.trigger()
    return JSONResponse(status_code=200, content={"status": "stopping"})
