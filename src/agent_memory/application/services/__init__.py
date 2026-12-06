"""Application services package (Design Spec §4.3, §21.2): service layer between api/cli and application.

Container contract (api/container._SERVICE_SPECS): this package exports service class X and
factory build_x_service(container). Factories assemble dependencies from ServiceContainer; when a
component is missing, factory failure degrades the capability matrix honestly (§0.4).

Exports are lazy (PEP 562) to prevent `retrieval.plan -> application.dto` from triggering an
import cycle `services -> retrieval_queries -> retrieval.*` during package init (ROADMAP F-01).
"""

from __future__ import annotations

from typing import Any

#: Name -> (module, attribute)
_LAZY: dict[str, tuple[str, str]] = {
    "MemoryCommandService": (
        "agent_memory.application.services.memory_commands",
        "MemoryCommandService",
    ),
    "MemoryQueryService": (
        "agent_memory.application.services.memory_queries",
        "MemoryQueryService",
    ),
    "RetrievalQueryService": (
        "agent_memory.application.services.retrieval_queries",
        "RetrievalQueryService",
    ),
    "build_retrieval_query_service": (
        "agent_memory.application.services.retrieval_queries",
        "build_retrieval_query_service",
    ),
    "JudgmentCommandService": (
        "agent_memory.application.services.judgment_commands",
        "JudgmentCommandService",
    ),
    "build_judgment_command_service": (
        "agent_memory.application.services.judgment_commands",
        "build_judgment_command_service",
    ),
    "EvolutionCommandService": (
        "agent_memory.application.services.evolution_commands",
        "EvolutionCommandService",
    ),
    "build_evolution_command_service": (
        "agent_memory.application.services.evolution_commands",
        "build_evolution_command_service",
    ),
    "DeletionCommandService": (
        "agent_memory.application.services.deletion_commands",
        "DeletionCommandService",
    ),
    "build_deletion_command_service": (
        "agent_memory.application.services.deletion_commands",
        "build_deletion_command_service",
    ),
    "AdminService": ("agent_memory.application.services.admin", "AdminService"),
    "build_admin_service": ("agent_memory.application.services.admin", "build_admin_service"),
    "build_memory_command_service": (
        "agent_memory.application.services._memory_factories",
        "build_memory_command_service",
    ),
    "build_memory_query_service": (
        "agent_memory.application.services._memory_factories",
        "build_memory_query_service",
    ),
}


def __getattr__(name: str) -> Any:
    target = _LAZY.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    import importlib

    module = importlib.import_module(target[0])
    value = getattr(module, target[1])
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted([*globals().keys(), *_LAZY.keys()])


__all__ = sorted(_LAZY)
