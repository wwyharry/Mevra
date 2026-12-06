"""Projection subsystem (Design Spec §9: projection consumption, rebuild, and read watermarks).

Module layout:
- `base`: Projector abstraction and three-phase batch runner (§9.1);
- `checkpoint`: projection watermarks, read-your-writes, and common watermarks (§6.13, §7.5);
- `current_belief` / `lexical` / `embeddings` / `graph` / `summaries`: five projector types;
- `rebuild`: blue-green rebuild (§9.3);
- `degradation`: projection degradation matrix (§9.4);
- `handlers`: PROJECTION_CATCH_UP / EMBEDDING_PREPARE / INDEX_MAINTENANCE (§12.1).
"""

from __future__ import annotations

from agent_memory.projection.base import (
    ApplyResult,
    BaseProjector,
    BatchRunResult,
    CheckResult,
    DeletionRef,
    EventRecord,
    PreparedBatch,
    PreparedItem,
    ProjectionIdentity,
    Projector,
    ProjectorBatchRunner,
    ValidationReport,
)
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_BUILDING,
    CHECKPOINT_STATUS_OBSERVING,
    CHECKPOINT_STATUS_SERVING,
    CheckpointView,
    ProjectionCheckpointStore,
)
from agent_memory.projection.current_belief import CurrentBeliefProjector
from agent_memory.projection.degradation import (
    DEGRADATION_TABLE,
    DegradationRecord,
    DegradedCapabilities,
)
from agent_memory.projection.embeddings import EmbeddingProjector
from agent_memory.projection.graph import GraphEdgeProjector
from agent_memory.projection.handlers import ProjectionServices, register_handlers
from agent_memory.projection.lexical import RecallSelfTest, SearchDocumentProjector
from agent_memory.projection.rebuild import BlueGreenRebuilder, RebuildReport
from agent_memory.projection.summaries import SummaryProjector

__all__ = [
    "CHECKPOINT_STATUS_BUILDING",
    "CHECKPOINT_STATUS_OBSERVING",
    "CHECKPOINT_STATUS_SERVING",
    "DEGRADATION_TABLE",
    "ApplyResult",
    "BaseProjector",
    "BatchRunResult",
    "BlueGreenRebuilder",
    "CheckResult",
    "CheckpointView",
    "CurrentBeliefProjector",
    "DegradationRecord",
    "DegradedCapabilities",
    "DeletionRef",
    "EmbeddingProjector",
    "EventRecord",
    "GraphEdgeProjector",
    "PreparedBatch",
    "PreparedItem",
    "ProjectionCheckpointStore",
    "ProjectionIdentity",
    "ProjectionServices",
    "Projector",
    "ProjectorBatchRunner",
    "RebuildReport",
    "RecallSelfTest",
    "SearchDocumentProjector",
    "SummaryProjector",
    "ValidationReport",
    "register_handlers",
]
