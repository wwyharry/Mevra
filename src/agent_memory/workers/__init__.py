"""Workers: leases, heartbeats, fencing, retries, and job execution (Design Spec §4.3, §12).

Workers execute durable jobs, recover stale leases, and record attempts; no unique job state
may live solely in memory (ADR-005: the database job table is the source of truth).

Submodules:
- `registry`: `HandlerRegistry` / `JobContext` / `JobError` collaboration contract (read-only contract);
- `retry`: error category mapping, exponential backoff with bounded jitter, and poison-job detection (§12.4);
- `runner`: `WorkerRunner`—claim, out-of-txn run, heartbeats, fenced commit, shutdown (§12.2/§12.3/§12.7);
- `bootstrap`: handler registration and runtime assembly (§12, §0.4 capability honesty);
- `scheduler`: single-instance APScheduler triggering durable periodic scanners (§12.6, §3.5).
"""

from agent_memory.workers.registry import (
    HandlerEntry,
    HandlerRegistry,
    JobContext,
    JobError,
)
from agent_memory.workers.retry import (
    PoisonPolicy,
    RetryAction,
    RetryPolicy,
    classify_error,
    decide_action,
    is_retryable,
)
from agent_memory.workers.runner import (
    ExecutionReport,
    RunOutcome,
    ShutdownReport,
    WorkerRunner,
)

__all__ = [
    "ExecutionReport",
    "HandlerEntry",
    "HandlerRegistry",
    "JobContext",
    "JobError",
    "PoisonPolicy",
    "RetryAction",
    "RetryPolicy",
    "RunOutcome",
    "ShutdownReport",
    "WorkerRunner",
    "classify_error",
    "decide_action",
    "is_retryable",
]
