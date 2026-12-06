"""MemoryQueryService: composite export of dto.MemoryQueryServiceProto (Design Spec §4.3, §5.2).

The implementation lives in `application.queries.memory` (canonical core read-only queries); this
module re-exports it at the service layer.
"""

from __future__ import annotations

from agent_memory.application.queries.memory import MemoryQueryService

__all__ = ["MemoryQueryService"]
