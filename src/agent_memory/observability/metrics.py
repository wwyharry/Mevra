"""Metrics registry (Design Spec §18.3 Core Metrics).

Lists all six core metric groups as constants (canonical & jobs, projection, retrieval,
judgment & belief, evolution, security & deletion) alongside dependency-free Counter,
Gauge, and Histogram primitives for instrumentation. Retrieval scores and belief states
are kept on separate dashboards (Design Spec §18.3): metric groups define dashboard boundaries.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

#: Canonical writes & jobs (Design Spec §18.3 Group 1)
CANONICAL_JOB_METRICS: tuple[str, ...] = (
    "canonical_commit_total",
    "canonical_commit_duration_seconds",
    "lock_wait_duration_seconds",
    "idempotency_hit_total",
    "baseline_conflict_total",
    "job_queue_wait_seconds",
    "lease_expired_total",
    "fence_rejected_total",
    "retry_total",
    "poison_job_total",
    "recovery_total",
)

#: Projections (Design Spec §18.3 Group 2)
PROJECTION_METRICS: tuple[str, ...] = (
    "projection_lag_events",
    "projection_lag_seconds",
    "projection_batch_duration_seconds",
    "rebuild_duration_seconds",
    "rebuild_mismatch_total",
    "projection_switch_total",
    "projection_degraded_total",
    "projection_cache_invalidation_total",
)

#: Retrieval (Design Spec §18.3 Group 3)
RETRIEVAL_METRICS: tuple[str, ...] = (
    "retrieval_candidates_total",
    "retrieval_canonical_filter_drop_total",
    "retrieval_key_evidence_recall_total",
    "retrieval_counter_evidence_recall_total",
    "retrieval_provenance_located_total",
    "retrieval_conflict_displayed_total",
    "retrieval_omission_total",
    "retrieval_tokens_total",
    "retrieval_latency_seconds",
)

#: Judgment & belief (Design Spec §18.3 Group 4)
JUDGMENT_BELIEF_METRICS: tuple[str, ...] = (
    "judgment_plan_coverage_ratio",
    "judgment_settlement_due_total",
    "judgment_outcome_expired_total",
    "judgment_outcome_unverifiable_total",
    "judgment_brier_score",
    "judgment_calibration_bucket_total",
    "judgment_direct_attribution_accuracy_ratio",
    "judgment_error_cascade_total",
    "belief_revision_reversal_total",
    "belief_duplicate_settlement_total",
    "judgment_verifiable_registered_ratio",
)

#: Evolution (Design Spec §18.3 Group 5)
EVOLUTION_METRICS: tuple[str, ...] = (
    "evolution_proposal_total",
    "evolution_proposal_accepted_total",
    "evolution_evaluation_cost_total",
    "evolution_holdout_regression_total",
    "evolution_oscillation_total",
    "evolution_reversal_total",
    "evolution_human_rejection_total",
    "evolution_auto_pause_total",
    "evolution_canary_release_total",
)

#: Security & deletion (Design Spec §18.3 Group 6)
SECURITY_DELETION_METRICS: tuple[str, ...] = (
    "security_cross_scope_blocked_total",
    "security_persistent_injection_success_total",
    "security_isolation_propagation_total",
    "deletion_online_residue_total",
    "deletion_shadow_cleanup_total",
    "deletion_tombstone_applied_after_restore_total",
    "stub_artifact_total",
)

#: Six core metric groups (`group_name -> metric_names`; Design Spec §18.3)
CORE_METRICS: dict[str, tuple[str, ...]] = {
    "canonical_and_jobs": CANONICAL_JOB_METRICS,
    "projection": PROJECTION_METRICS,
    "retrieval": RETRIEVAL_METRICS,
    "judgment_and_belief": JUDGMENT_BELIEF_METRICS,
    "evolution": EVOLUTION_METRICS,
    "security_and_deletion": SECURITY_DELETION_METRICS,
}

#: Default histogram buckets (latency in seconds; overridable by callers)
DEFAULT_BUCKETS: tuple[float, ...] = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
)

_LabelKey = tuple[tuple[str, str], ...]


def _label_key(labels: Mapping[str, str] | None) -> _LabelKey:
    if not labels:
        return ()
    return tuple(sorted((str(k), str(v)) for k, v in labels.items()))


@dataclass
class Counter:
    """Monotonic counter. `inc` accepts non-negative increments only."""

    name: str
    help: str = ""
    _values: dict[_LabelKey, float] = field(default_factory=dict)

    def inc(self, amount: float = 1.0, *, labels: Mapping[str, str] | None = None) -> None:
        if amount < 0:
            raise ValueError("Counter increment must be non-negative")
        key = _label_key(labels)
        self._values[key] = self._values.get(key, 0.0) + amount

    def value(self, *, labels: Mapping[str, str] | None = None) -> float:
        return self._values.get(_label_key(labels), 0.0)

    def snapshot(self) -> dict[str, Any]:
        return {
            "type": "counter",
            "name": self.name,
            "help": self.help,
            "series": [
                {"labels": dict(key), "value": value}
                for key, value in sorted(self._values.items())
            ],
        }


@dataclass
class Gauge:
    """Instantaneous gauge that may increase or decrease."""

    name: str
    help: str = ""
    _values: dict[_LabelKey, float] = field(default_factory=dict)

    def set(self, value: float, *, labels: Mapping[str, str] | None = None) -> None:
        self._values[_label_key(labels)] = float(value)

    def inc(self, amount: float = 1.0, *, labels: Mapping[str, str] | None = None) -> None:
        key = _label_key(labels)
        self._values[key] = self._values.get(key, 0.0) + amount

    def dec(self, amount: float = 1.0, *, labels: Mapping[str, str] | None = None) -> None:
        self.inc(-amount, labels=labels)

    def value(self, *, labels: Mapping[str, str] | None = None) -> float:
        return self._values.get(_label_key(labels), 0.0)

    def snapshot(self) -> dict[str, Any]:
        return {
            "type": "gauge",
            "name": self.name,
            "help": self.help,
            "series": [
                {"labels": dict(key), "value": value}
                for key, value in sorted(self._values.items())
            ],
        }


@dataclass
class Histogram:
    """Bucketed histogram tracking cumulative bucket counts along with total count and sum."""

    name: str
    help: str = ""
    buckets: tuple[float, ...] = DEFAULT_BUCKETS
    _counts: dict[_LabelKey, list[int]] = field(default_factory=dict)
    _sums: dict[_LabelKey, float] = field(default_factory=dict)
    _totals: dict[_LabelKey, int] = field(default_factory=dict)

    def observe(self, value: float, *, labels: Mapping[str, str] | None = None) -> None:
        key = _label_key(labels)
        if key not in self._counts:
            self._counts[key] = [0] * len(self.buckets)
        for i, bound in enumerate(self.buckets):
            if value <= bound:
                self._counts[key][i] += 1
        self._sums[key] = self._sums.get(key, 0.0) + value
        self._totals[key] = self._totals.get(key, 0) + 1

    def count(self, *, labels: Mapping[str, str] | None = None) -> int:
        return self._totals.get(_label_key(labels), 0)

    def sum(self, *, labels: Mapping[str, str] | None = None) -> float:
        return self._sums.get(_label_key(labels), 0.0)

    def snapshot(self) -> dict[str, Any]:
        series = []
        for key in sorted(self._counts):
            series.append(
                {
                    "labels": dict(key),
                    "buckets": dict(zip(self.buckets, self._counts[key], strict=True)),
                    "count": self._totals.get(key, 0),
                    "sum": self._sums.get(key, 0.0),
                }
            )
        return {
            "type": "histogram",
            "name": self.name,
            "help": self.help,
            "buckets": list(self.buckets),
            "series": series,
        }


_Metric = Counter | Gauge | Histogram


class MetricsRegistry:
    """Metrics registry: idempotently registers and retrieves Counter, Gauge, and Histogram by name."""

    def __init__(self) -> None:
        self._metrics: dict[str, _Metric] = {}

    def counter(self, name: str, *, help: str = "") -> Counter:
        existing = self._metrics.get(name)
        if existing is None:
            existing = Counter(name=name, help=help)
            self._metrics[name] = existing
        if not isinstance(existing, Counter):
            raise TypeError(f"Metric {name!r} is already registered as {type(existing).__name__}")
        return existing

    def gauge(self, name: str, *, help: str = "") -> Gauge:
        existing = self._metrics.get(name)
        if existing is None:
            existing = Gauge(name=name, help=help)
            self._metrics[name] = existing
        if not isinstance(existing, Gauge):
            raise TypeError(f"Metric {name!r} is already registered as {type(existing).__name__}")
        return existing

    def histogram(
        self,
        name: str,
        *,
        help: str = "",
        buckets: Iterable[float] = DEFAULT_BUCKETS,
    ) -> Histogram:
        existing = self._metrics.get(name)
        if existing is None:
            existing = Histogram(name=name, help=help, buckets=tuple(buckets))
            self._metrics[name] = existing
        if not isinstance(existing, Histogram):
            raise TypeError(f"Metric {name!r} is already registered as {type(existing).__name__}")
        return existing

    def get(self, name: str) -> _Metric | None:
        return self._metrics.get(name)

    def snapshot(self) -> dict[str, Any]:
        """Export all metrics (`name -> snapshot dict`) for `/metrics` endpoint serialization."""
        return {name: m.snapshot() for name, m in sorted(self._metrics.items())}

    def reset(self) -> None:
        """Clear all registered metrics (for tests and shadow rebuilds)."""
        self._metrics.clear()
