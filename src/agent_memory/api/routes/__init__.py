"""FastAPI router package (Design Spec §5.6 command/query semantics, §18.4 health checks).

Routers perform transport orchestration only: validate request DTO -> invoke DTO protocol
service -> return CommandOutcome / AsyncCommandOutcome / query result. Missing services
uniformly raise 503 `CAPABILITY_UNAVAILABLE` (Design Spec §5.6) and are reflected in the
capability matrix by the container.
"""

from __future__ import annotations

from typing import Any

from fastapi import Request

from agent_memory.api.container import ServiceContainer
from agent_memory.domain.errors import CapabilityUnavailableError


def get_container(request: Request) -> ServiceContainer:
    """Retrieve the dependency container from FastAPI application state."""
    container: ServiceContainer = request.app.state.container
    return container


def require_service(request: Request, service_key: str, capability_label: str) -> Any:
    """Resolve a DTO protocol service; raise 503 CAPABILITY_UNAVAILABLE if missing (Design Spec §5.6)."""
    service = get_container(request).service(service_key)
    if service is None:
        raise CapabilityUnavailableError(
            f"{capability_label} is unavailable (implementation missing or failed to load); "
            "fall back to verified capabilities (Design Spec §5.6)",
            context={"capability": capability_label, "service": service_key},
        )
    return service
