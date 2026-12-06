"""Memory service container factories (api/container `_SERVICE_SPECS` contract).

Shares `_env_from_container` with evolution services to assemble AppEnv; deferred imports avoid
package initialization cycles.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover - typing only
    from agent_memory.api.container import ServiceContainer


def build_memory_command_service(container: ServiceContainer) -> Any:
    from agent_memory.application.services.evolution_commands import _env_from_container
    from agent_memory.application.services.memory_commands import MemoryCommandService

    return MemoryCommandService(_env_from_container(container))


def build_memory_query_service(container: ServiceContainer) -> Any:
    from agent_memory.application.services.memory_queries import MemoryQueryService

    return MemoryQueryService(container.session_factory)


__all__ = ["build_memory_command_service", "build_memory_query_service"]
