"""Observability: logging, metrics, health checks, and capability matrix (Design Spec §18, §0.4, §17.3).

- `logging`: structured logging (JSON lines / kv), correlation propagation, content redaction;
- `metrics`: six core metric groups and Counter/Gauge/Histogram registry (Design Spec §18.3);
- `health`: snapshot models and pure aggregators for live/ready/consistency/worker checks (Design Spec §18.4);
- `capability`: capability registry and matrix renderer enforcing capability honesty (Design Spec §0.4).
"""

from agent_memory.observability.capability import (
    Capability,
    CapabilityEvidence,
    CapabilityHonestyError,
    CapabilityRegistry,
    CapabilityStatus,
    default_capabilities,
    registry_from_capabilities,
)
from agent_memory.observability.health import (
    ComponentSnapshot,
    ConsistencySnapshot,
    LiveSnapshot,
    ProjectionWatermark,
    ReadySnapshot,
    WorkerSnapshot,
    build_consistency_report,
    build_health_report,
    build_live_report,
    build_ready_report,
    build_worker_report,
)
from agent_memory.observability.logging import (
    LogConfig,
    StructuredLogger,
    bind_correlation,
    configure_logging,
    current_causation_id,
    current_correlation_id,
    filter_fields,
    get_logger,
)
from agent_memory.observability.metrics import (
    CORE_METRICS,
    Counter,
    Gauge,
    Histogram,
    MetricsRegistry,
)

__all__ = [
    "CORE_METRICS",
    "Capability",
    "CapabilityEvidence",
    "CapabilityHonestyError",
    "CapabilityRegistry",
    "CapabilityStatus",
    "ComponentSnapshot",
    "ConsistencySnapshot",
    "Counter",
    "Gauge",
    "Histogram",
    "LiveSnapshot",
    "LogConfig",
    "MetricsRegistry",
    "ProjectionWatermark",
    "ReadySnapshot",
    "StructuredLogger",
    "WorkerSnapshot",
    "bind_correlation",
    "build_consistency_report",
    "build_health_report",
    "build_live_report",
    "build_ready_report",
    "build_worker_report",
    "configure_logging",
    "current_causation_id",
    "current_correlation_id",
    "default_capabilities",
    "filter_fields",
    "get_logger",
    "registry_from_capabilities",
]
