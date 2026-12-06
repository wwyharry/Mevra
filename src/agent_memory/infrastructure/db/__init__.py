"""Database infrastructure package (Design Spec §6).

Importing this package registers all ORM tables on `Base.metadata` for use by
Alembic `target_metadata`.
Module boundary (Design Spec §4.3): `infrastructure` depends on `domain`;
this package does not depend on `application`.
"""

from __future__ import annotations

from agent_memory.infrastructure.db import (
    models_core,
    models_evaluation,
    models_evolution,
    models_ops,
    models_projection,
)
from agent_memory.infrastructure.db.base import Base

__all__ = [
    "Base",
    "models_core",
    "models_evaluation",
    "models_evolution",
    "models_ops",
    "models_projection",
]
