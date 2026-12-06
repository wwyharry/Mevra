"""Application layer: use-case orchestration, transactions, and command/query services (Design Spec §4.3).

Allowed dependency direction: api/cli -> application -> domain. The application
layer must not write raw SQL bypassing domain rules or perform long-running model
calls. Synchronous canonical commands must complete within the API request:
identity and scope validation, request schema validation, idempotency check,
short-transaction canonical commit, and returning the commit watermark (Design Spec §2.3).

Exports are lazy (PEP 562): package initialization avoids deep imports of
services/handlers, preventing the import cycle `retrieval.plan -> application.dto`
triggering `application.services -> retrieval.*` (ROADMAP F-01). Both
`from agent_memory.application import X` and `getattr` remain supported.
"""

from __future__ import annotations

from typing import Any

#: Protocols depend only on dto (acyclic), safe to import eagerly
from agent_memory.application.dto import (
    AdminServiceProto,
    DeletionCommandServiceProto,
    EvolutionCommandServiceProto,
    JudgmentCommandServiceProto,
    MemoryCommandServiceProto,
    MemoryQueryServiceProto,
    RetrievalQueryServiceProto,
)

#: Name -> (module, attribute); imported on first access
_LAZY: dict[str, tuple[str, str]] = {
    "AppEnv": ("agent_memory.application.commands", "AppEnv"),
    "CommandContext": ("agent_memory.application.commands", "CommandContext"),
    "SqlLedgerWriter": ("agent_memory.application.ledger", "SqlLedgerWriter"),
    "SQLAlchemyUnitOfWork": ("agent_memory.application.uow", "SQLAlchemyUnitOfWork"),
    "UnitOfWorkFactory": ("agent_memory.application.uow", "UnitOfWorkFactory"),
    "SubjectKeyResult": ("agent_memory.application.subject_key", "SubjectKeyResult"),
    "SubjectKeyService": ("agent_memory.application.subject_key", "SubjectKeyService"),
    "register_handlers": ("agent_memory.application.handlers", "register_handlers"),
    "MemoryCommandService": (
        "agent_memory.application.services.memory_commands",
        "MemoryCommandService",
    ),
    "MemoryQueryService": (
        "agent_memory.application.services.memory_queries",
        "MemoryQueryService",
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


__all__ = [
    "AdminServiceProto",
    "AppEnv",
    "CommandContext",
    "DeletionCommandServiceProto",
    "EvolutionCommandServiceProto",
    "JudgmentCommandServiceProto",
    "MemoryCommandService",
    "MemoryCommandServiceProto",
    "MemoryQueryService",
    "MemoryQueryServiceProto",
    "RetrievalQueryServiceProto",
    "SQLAlchemyUnitOfWork",
    "SqlLedgerWriter",
    "SubjectKeyResult",
    "SubjectKeyService",
    "UnitOfWorkFactory",
    "register_handlers",
]
