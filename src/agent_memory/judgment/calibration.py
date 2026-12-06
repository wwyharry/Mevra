"""Calibration context mechanism (Design Spec §8.5 endnote, §19.6): confidence rules and Brier calibration.

- `calibration_contexts` groups by judgment type / topic / term class, storing sample counts,
  mapping version, minimum sample threshold, and recalibration interval (configurable and
  versioned; §8.5 endnote);
- Confidence activation rules: output a calibrated probability (with versioned numeric mapping)
  only once eligible hit/miss samples meet `min_samples` and both Brier score
  (`BS = (1/N) sum((p_i - o_i)^2)`, §19.6) and calibration curve validate the mapping;
  insufficient samples, distribution drift, invalid mapping, or expired recalibration window
  always fall back to NULL;
- Incomplete diagnostic samples (`audit_complete=false`) and retrospective plans
  (`is_retrospective`) are excluded from full calibration reports (§6.8, §11.2);
  unverifiable/inconclusive outcomes must never be silently dropped from the coverage
  denominator (§19.6);
- v1 defaults to `confidence=NULL` and relies on epistemic status (§8.5); `BeliefRevision.confidence`
  may only be populated via `resolve_confidence` within an active calibration context.

This module also defines the two ORM models introduced in migration 0002
(`core.calibration_contexts` and `core.calibration_samples`).
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import BigInteger, Boolean, DateTime, Integer, Numeric, Text, Uuid, func, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, Session, mapped_column

from agent_memory.domain.enums import OutcomeStatus
from agent_memory.domain.errors import ValidationError
from agent_memory.infrastructure.db.base import Base, enum_check, values_check
from agent_memory.infrastructure.db.models_core import CORE, JudgmentSnapshot, VerificationPlan

#: Calibration context states: only `active` emits calibrated probabilities;
#: all others fall back to NULL (Design Spec §8.5 endnote)
CALIBRATION_INSUFFICIENT = "insufficient_samples"
CALIBRATION_ACTIVE = "active"
CALIBRATION_INVALID_MAPPING = "invalid_mapping"
CALIBRATION_DRIFTED = "drifted"
CALIBRATION_STALE = "stale"

#: v1 numeric mapping (identity mapping, versioned; upgrades preserve legacy lineage)
MAPPING_VERSION_V1 = "cal-map-v1"


@dataclass(frozen=True, slots=True)
class CalibrationPolicy:
    """Calibration policy (Design Spec §8.5 endnote: configurable and versioned thresholds)."""

    min_samples: int = 20
    recalibration_seconds: int = 30 * 24 * 3600
    #: Mapping validity threshold: Brier score must not exceed this upper bound (Design Spec §19.6)
    max_brier: float = 0.25
    #: Maximum allowed calibration-curve bin deviation (|avg_predicted - observed_rate|)
    curve_tolerance: float = 0.15
    #: Distribution drift threshold: difference between recent window and historical hit rate
    drift_threshold: float = 0.2
    drift_window: int = 10
    curve_bins: int = 5
    mapping_version: str = MAPPING_VERSION_V1
    policy_version: str = "calibration-policy-v1"

    def to_json(self) -> dict[str, Any]:
        return {
            "min_samples": self.min_samples,
            "recalibration_seconds": self.recalibration_seconds,
            "max_brier": self.max_brier,
            "curve_tolerance": self.curve_tolerance,
            "drift_threshold": self.drift_threshold,
            "drift_window": self.drift_window,
            "curve_bins": self.curve_bins,
            "mapping_version": self.mapping_version,
            "policy_version": self.policy_version,
        }


#: Default policy (overridable via dependency injection at service assembly)
DEFAULT_POLICY = CalibrationPolicy()


@dataclass(frozen=True, slots=True)
class MappingDecision:
    """Mapping activation decision (Design Spec §8.5 endnote confidence activation rules)."""

    state: str
    enabled: bool
    brier: float | None
    curve: tuple[dict[str, Any], ...]
    mapping_version: str | None
    reason: str


@dataclass(frozen=True, slots=True)
class CalibrationSampleView:
    """`(p_i, o_i)` sample view (pure-function input; DB rows convert via `sample_view`)."""

    probability: float
    outcome_status: OutcomeStatus
    recorded_at: datetime
    is_eligible: bool = True
    is_retrospective: bool = False


# --------------------------------------------------------------------------- #
# ORM models (migrations/versions/0002_calibration.py)
# --------------------------------------------------------------------------- #
class CalibrationContext(Base):
    """`core.calibration_contexts`: calibration context table (Design Spec §8.5 endnote)."""

    __tablename__ = "calibration_contexts"

    calibration_context_id: Mapped[Any] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[Any] = mapped_column(Uuid, nullable=False)
    judgment_type: Mapped[str] = mapped_column(Text, nullable=False)
    topic_key: Mapped[str] = mapped_column(Text, nullable=False)
    term_class: Mapped[str] = mapped_column(Text, nullable=False)
    group_key: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    policy_version: Mapped[str] = mapped_column(Text, nullable=False)
    min_samples: Mapped[int] = mapped_column(Integer, nullable=False)
    recalibration_seconds: Mapped[int] = mapped_column(BigInteger, nullable=False)
    mapping_version: Mapped[str | None] = mapped_column(Text, nullable=True)
    mapping_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    brier_score: Mapped[Decimal | None] = mapped_column(Numeric(8, 6), nullable=True)
    sample_count: Mapped[int] = mapped_column(Integer, nullable=False)
    hit_count: Mapped[int] = mapped_column(Integer, nullable=False)
    miss_count: Mapped[int] = mapped_column(Integer, nullable=False)
    partial_count: Mapped[int] = mapped_column(Integer, nullable=False)
    inconclusive_count: Mapped[int] = mapped_column(Integer, nullable=False)
    unverifiable_count: Mapped[int] = mapped_column(Integer, nullable=False)
    excluded_count: Mapped[int] = mapped_column(Integer, nullable=False)
    calibration_state: Mapped[str] = mapped_column(Text, nullable=False)
    last_calibrated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    recalibrate_after: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_calibration_contexts_min_samples", "min_samples > 0"),
        values_check(
            "ck_calibration_contexts_recalibration_seconds", "recalibration_seconds > 0"
        ),
        values_check("ck_calibration_contexts_sample_count", "sample_count >= 0"),
        values_check(
            "ck_calibration_contexts_counts_nonneg",
            "hit_count >= 0 AND miss_count >= 0 AND partial_count >= 0"
            " AND inconclusive_count >= 0 AND unverifiable_count >= 0 AND excluded_count >= 0",
        ),
        values_check(
            "ck_calibration_contexts_brier_score",
            "brier_score IS NULL OR (brier_score >= 0 AND brier_score <= 1)",
        ),
        values_check(
            "ck_calibration_contexts_calibration_state",
            "calibration_state IN ('insufficient_samples', 'active', 'invalid_mapping',"
            " 'drifted', 'stale')",
        ),
        values_check(
            "ck_calibration_contexts_active_mapping_version",
            "calibration_state <> 'active' OR mapping_version IS NOT NULL",
        ),
        {"schema": CORE},
    )


class CalibrationSample(Base):
    """`core.calibration_samples`: calibration samples `(p_i, o_i)` (Design Spec §19.6 Brier/curve)."""

    __tablename__ = "calibration_samples"

    calibration_sample_id: Mapped[Any] = mapped_column(Uuid, primary_key=True)
    calibration_context_id: Mapped[Any] = mapped_column(Uuid, nullable=False)
    scope_id: Mapped[Any] = mapped_column(Uuid, nullable=False)
    judgment_id: Mapped[Any] = mapped_column(Uuid, nullable=False)
    plan_id: Mapped[Any] = mapped_column(Uuid, nullable=False)
    outcome_id: Mapped[Any] = mapped_column(Uuid, nullable=False, unique=True)
    probability: Mapped[Decimal] = mapped_column(Numeric(6, 5), nullable=False)
    observed_value: Mapped[Decimal | None] = mapped_column(Numeric(2, 1), nullable=True)
    outcome_status: Mapped[str] = mapped_column(Text, nullable=False)
    is_eligible: Mapped[bool] = mapped_column(Boolean, nullable=False)
    is_retrospective: Mapped[bool] = mapped_column(Boolean, nullable=False)
    superseded_by_sample_id: Mapped[Any] = mapped_column(Uuid, nullable=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_calibration_samples_probability", "probability >= 0 AND probability <= 1"),
        values_check(
            "ck_calibration_samples_observed_value",
            "observed_value IS NULL OR observed_value IN (0, 1)",
        ),
        enum_check("ck_calibration_samples_outcome_status", "outcome_status", OutcomeStatus),
        {"schema": CORE},
    )


# --------------------------------------------------------------------------- #
# Pure functions (Design Spec §19.6: Brier score & calibration curve; DB-free)
# --------------------------------------------------------------------------- #
def brier_score(samples: Sequence[tuple[float, float]]) -> float:
    """Brier score (Design Spec §19.6): `BS = (1/N) sum((p_i - o_i)^2)` with `o_i in {0, 1}`."""
    if not samples:
        raise ValidationError("brier_score requires at least one sample")
    total = 0.0
    for probability, outcome in samples:
        if outcome not in (0.0, 1.0):
            raise ValidationError(
                "brier_score requires binary outcomes (hit=1, miss=0)",
                context={"outcome": outcome},
            )
        total += (float(probability) - float(outcome)) ** 2
    return total / len(samples)


def calibration_curve(
    samples: Sequence[tuple[float, float]], *, n_bins: int = 5
) -> tuple[dict[str, Any], ...]:
    """Calibration curve (Design Spec §19.6): bin predictions and report mean vs observed rate."""
    if n_bins < 1:
        raise ValidationError("n_bins must be >= 1")
    bins: list[dict[str, Any]] = [
        {
            "lower": index / n_bins,
            "upper": (index + 1) / n_bins,
            "count": 0,
            "sum_predicted": 0.0,
            "sum_outcome": 0.0,
        }
        for index in range(n_bins)
    ]
    for probability, outcome in samples:
        p = min(max(float(probability), 0.0), 1.0)
        index = min(int(p * n_bins), n_bins - 1)
        bins[index]["count"] += 1
        bins[index]["sum_predicted"] += p
        bins[index]["sum_outcome"] += float(outcome)
    result: list[dict[str, Any]] = []
    for entry in bins:
        count = entry["count"]
        result.append(
            {
                "lower": entry["lower"],
                "upper": entry["upper"],
                "count": count,
                "avg_predicted": (entry["sum_predicted"] / count) if count else None,
                "observed_rate": (entry["sum_outcome"] / count) if count else None,
            }
        )
    return tuple(result)


def detect_drift(
    samples: Sequence[CalibrationSampleView], policy: CalibrationPolicy
) -> bool:
    """Distribution drift detection (Design Spec §8.5 endnote).

    Flags drift when recent vs historical hit-rate delta exceeds `policy.drift_threshold`.
    """
    binary = [
        s
        for s in samples
        if s.is_eligible and s.outcome_status in (OutcomeStatus.HIT, OutcomeStatus.MISS)
    ]
    window = policy.drift_window
    if len(binary) < window * 2:
        return False
    recent = binary[-window:]
    earlier = binary[:-window]

    def _rate(items: Sequence[CalibrationSampleView]) -> float:
        return sum(1.0 for s in items if s.outcome_status is OutcomeStatus.HIT) / len(items)

    return abs(_rate(recent) - _rate(earlier)) > policy.drift_threshold


def evaluate_mapping(
    samples: Sequence[CalibrationSampleView],
    policy: CalibrationPolicy = DEFAULT_POLICY,
) -> MappingDecision:
    """Confidence activation rules (Design Spec §8.5 endnote): sample size + Brier + curve + drift.

    Eligible samples require `audit_complete=True`, non-retrospective plans, and binary hit/miss
    outcomes (§6.8, §11.2); partial/inconclusive/unverifiable outcomes remain in coverage
    statistics but are excluded from numeric mapping (§19.6 distribution report).
    """
    eligible_binary = [
        s
        for s in samples
        if s.is_eligible
        and not s.is_retrospective
        and s.outcome_status in (OutcomeStatus.HIT, OutcomeStatus.MISS)
    ]
    if len(eligible_binary) < policy.min_samples:
        return MappingDecision(
            state=CALIBRATION_INSUFFICIENT,
            enabled=False,
            brier=None,
            curve=(),
            mapping_version=None,
            reason=(
                f"eligible hit/miss samples {len(eligible_binary)}"
                f" < min_samples {policy.min_samples}"
            ),
        )
    pairs = [
        (s.probability, 1.0 if s.outcome_status is OutcomeStatus.HIT else 0.0)
        for s in eligible_binary
    ]
    brier = brier_score(pairs)
    curve = calibration_curve(pairs, n_bins=policy.curve_bins)
    if brier > policy.max_brier:
        return MappingDecision(
            state=CALIBRATION_INVALID_MAPPING,
            enabled=False,
            brier=brier,
            curve=curve,
            mapping_version=None,
            reason=f"brier {brier:.4f} > max_brier {policy.max_brier}",
        )
    deviation = max(
        (
            abs((bin_["avg_predicted"] or 0.0) - (bin_["observed_rate"] or 0.0))
            for bin_ in curve
            if bin_["count"] > 0
        ),
        default=0.0,
    )
    if deviation > policy.curve_tolerance:
        return MappingDecision(
            state=CALIBRATION_INVALID_MAPPING,
            enabled=False,
            brier=brier,
            curve=curve,
            mapping_version=None,
            reason=(
                f"calibration curve deviation {deviation:.4f}"
                f" > tolerance {policy.curve_tolerance}"
            ),
        )
    if detect_drift(eligible_binary, policy):
        return MappingDecision(
            state=CALIBRATION_DRIFTED,
            enabled=False,
            brier=brier,
            curve=curve,
            mapping_version=None,
            reason="distribution drift detected between recent and historical samples",
        )
    return MappingDecision(
        state=CALIBRATION_ACTIVE,
        enabled=True,
        brier=brier,
        curve=curve,
        mapping_version=policy.mapping_version,
        reason="mapping validated by brier score and calibration curve",
    )


def apply_mapping(mapping_version: str, raw_probability: float) -> float:
    """Versioned numeric mapping: `cal-map-v1` is identity; unknown versions fail (Design Spec §5.4)."""
    if mapping_version == MAPPING_VERSION_V1:
        value = float(raw_probability)
        if not 0.0 <= value <= 1.0:
            raise ValidationError(
                "probability must be within [0, 1]", context={"p": raw_probability}
            )
        return value
    raise ValidationError(
        "unknown calibration mapping version",
        context={"mapping_version": mapping_version},
    )


def resolve_confidence(
    context: CalibrationContext,
    raw_probability: float,
    *,
    now: datetime,
) -> Decimal | None:
    """Confidence activation gate (Design Spec §8.5 endnote): emit only when active, else NULL."""
    if context.calibration_state != CALIBRATION_ACTIVE or context.mapping_version is None:
        return None
    if context.recalibrate_after is not None and now > context.recalibrate_after:
        return None  # Past recalibration window: fall back to NULL (Design Spec §8.5 endnote)
    calibrated = apply_mapping(context.mapping_version, float(raw_probability))
    return Decimal(str(round(calibrated, 5)))


# --------------------------------------------------------------------------- #
# DB layer: contexts, samples, and reports
# --------------------------------------------------------------------------- #
def context_group_key(scope_id: str, judgment_type: str, topic_key: str, term_class: str) -> str:
    """Group key (Design Spec §8.5 endnote: grouped by judgment type / topic / term class)."""
    return f"{scope_id}|{judgment_type}|{topic_key}|{term_class}"


def grouping_of(judgment: JudgmentSnapshot) -> tuple[str, str]:
    """Extract `(topic, term)` group keys from a judgment snapshot; defaults to `general`/`unspecified`."""
    statement = dict(judgment.statement_json or {})
    topic = str(statement.get("topic") or "general")
    term = str(statement.get("term") or "unspecified")
    return topic, term


def get_or_create_context(
    session: Session,
    *,
    scope_id: str,
    judgment_type: str,
    topic_key: str,
    term_class: str,
    policy: CalibrationPolicy,
    new_id: Callable[[], str],
    now: datetime,
) -> CalibrationContext:
    """Fetch or create a calibration context (unique per group key; Design Spec §8.5 endnote)."""
    key = context_group_key(scope_id, judgment_type, topic_key, term_class)
    existing = session.execute(
        select(CalibrationContext).where(CalibrationContext.group_key == key)
    ).scalar_one_or_none()
    if existing is not None:
        return existing
    from agent_memory.application.commands import as_uuid

    context = CalibrationContext(
        calibration_context_id=as_uuid(new_id()),
        scope_id=as_uuid(scope_id),
        judgment_type=judgment_type,
        topic_key=topic_key,
        term_class=term_class,
        group_key=key,
        policy_version=policy.policy_version,
        min_samples=policy.min_samples,
        recalibration_seconds=policy.recalibration_seconds,
        mapping_version=None,
        mapping_json=policy.to_json(),
        brier_score=None,
        sample_count=0,
        hit_count=0,
        miss_count=0,
        partial_count=0,
        inconclusive_count=0,
        unverifiable_count=0,
        excluded_count=0,
        calibration_state=CALIBRATION_INSUFFICIENT,
        last_calibrated_at=None,
        recalibrate_after=None,
        recorded_at=now,
        updated_at=now,
    )
    session.add(context)
    session.flush()
    return context


def sample_view(sample: CalibrationSample) -> CalibrationSampleView:
    """Convert a DB sample row to a pure-function `CalibrationSampleView`."""
    return CalibrationSampleView(
        probability=float(sample.probability),
        outcome_status=OutcomeStatus.safe_parse(sample.outcome_status),
        recorded_at=sample.recorded_at,
        is_eligible=bool(sample.is_eligible),
        is_retrospective=bool(sample.is_retrospective),
    )


def record_outcome_sample(
    session: Session,
    *,
    context: CalibrationContext,
    judgment: JudgmentSnapshot,
    plan: VerificationPlan,
    outcome_status: OutcomeStatus,
    outcome_id: str,
    probability: float,
    new_id: Callable[[], str],
    now: datetime,
    supersedes_outcome_id: str | None = None,
    policy: CalibrationPolicy = DEFAULT_POLICY,
) -> CalibrationSample:
    """Record a calibration sample and update context counters (Design Spec §11.7 replayable).

    - Eligible samples: `audit_complete` judgment + non-retrospective plan (§6.8, §11.2);
    - Ineligible samples increment `excluded_count` only (incomplete diagnostic samples never
      enter full calibration reports);
    - Outcome corrections mark the superseded sample (preserving replayability) and adjust
      counters to match the current effective outcome view.
    """
    from agent_memory.application.commands import as_uuid

    eligible = bool(judgment.audit_complete) and not bool(plan.is_retrospective)
    observed: Decimal | None = None
    if outcome_status is OutcomeStatus.HIT:
        observed = Decimal("1")
    elif outcome_status is OutcomeStatus.MISS:
        observed = Decimal("0")

    if supersedes_outcome_id is not None:
        old = session.execute(
            select(CalibrationSample).where(
                CalibrationSample.outcome_id == as_uuid(supersedes_outcome_id)
            )
        ).scalar_one_or_none()
        if old is not None:
            _decrement_counter(
                context, OutcomeStatus.safe_parse(old.outcome_status), bool(old.is_eligible)
            )
            session.flush()

    sample = CalibrationSample(
        calibration_sample_id=as_uuid(new_id()),
        calibration_context_id=context.calibration_context_id,
        scope_id=as_uuid(str(judgment.scope_id)),
        judgment_id=judgment.judgment_id,
        plan_id=plan.plan_id,
        outcome_id=as_uuid(outcome_id),
        probability=Decimal(str(round(float(probability), 5))),
        observed_value=observed,
        outcome_status=outcome_status.value,
        is_eligible=eligible,
        is_retrospective=bool(plan.is_retrospective),
        superseded_by_sample_id=None,
        recorded_at=now,
    )
    session.add(sample)
    if supersedes_outcome_id is not None:
        old = session.execute(
            select(CalibrationSample).where(
                CalibrationSample.outcome_id == as_uuid(supersedes_outcome_id)
            )
        ).scalar_one_or_none()
        if old is not None:
            session.flush()
            old.superseded_by_sample_id = sample.calibration_sample_id

    _increment_counter(context, outcome_status, eligible)
    session.flush()
    reevaluate_context(session, context, policy=policy, now=now)
    return sample


def _increment_counter(context: CalibrationContext, status: OutcomeStatus, eligible: bool) -> None:
    if not eligible:
        context.excluded_count += 1
        return
    if status is OutcomeStatus.HIT:
        context.hit_count += 1
    elif status is OutcomeStatus.MISS:
        context.miss_count += 1
    elif status is OutcomeStatus.PARTIAL:
        context.partial_count += 1
    elif status is OutcomeStatus.INCONCLUSIVE:
        context.inconclusive_count += 1
    else:
        context.unverifiable_count += 1
    if status in (OutcomeStatus.HIT, OutcomeStatus.MISS):
        context.sample_count += 1


def _decrement_counter(context: CalibrationContext, status: OutcomeStatus, eligible: bool) -> None:
    """Roll back context counters when a correction supersedes a prior sample (Design Spec §11.7)."""
    if not eligible:
        context.excluded_count = max(context.excluded_count - 1, 0)
        return
    if status is OutcomeStatus.HIT:
        context.hit_count = max(context.hit_count - 1, 0)
    elif status is OutcomeStatus.MISS:
        context.miss_count = max(context.miss_count - 1, 0)
    elif status is OutcomeStatus.PARTIAL:
        context.partial_count = max(context.partial_count - 1, 0)
    elif status is OutcomeStatus.INCONCLUSIVE:
        context.inconclusive_count = max(context.inconclusive_count - 1, 0)
    else:
        context.unverifiable_count = max(context.unverifiable_count - 1, 0)
    if status in (OutcomeStatus.HIT, OutcomeStatus.MISS):
        context.sample_count = max(context.sample_count - 1, 0)


def reevaluate_context(
    session: Session,
    context: CalibrationContext,
    *,
    policy: CalibrationPolicy = DEFAULT_POLICY,
    now: datetime,
) -> MappingDecision:
    """Re-evaluate mapping validity from active samples and update state (Design Spec §8.5 endnote)."""
    samples = [
        sample_view(row)
        for row in session.execute(
            select(CalibrationSample)
            .where(
                CalibrationSample.calibration_context_id == context.calibration_context_id,
                CalibrationSample.superseded_by_sample_id.is_(None),
            )
            .order_by(CalibrationSample.recorded_at, CalibrationSample.calibration_sample_id)
        )
        .scalars()
        .all()
    ]
    decision = evaluate_mapping(samples, policy)
    context.calibration_state = decision.state
    context.brier_score = (
        Decimal(str(round(decision.brier, 6))) if decision.brier is not None else None
    )
    if decision.enabled:
        context.mapping_version = decision.mapping_version
        context.mapping_json = {
            **policy.to_json(),
            "curve": [dict(bin_) for bin_ in decision.curve],
            "brier": decision.brier,
            "reason": decision.reason,
        }
        context.last_calibrated_at = now
        context.recalibrate_after = now + timedelta(seconds=policy.recalibration_seconds)
    else:
        context.mapping_version = None
        context.mapping_json = {
            **policy.to_json(),
            "reason": decision.reason,
            "curve": [dict(bin_) for bin_ in decision.curve],
        }
    context.updated_at = now
    session.flush()
    return decision


def coverage_report(
    session: Session,
    *,
    scope_id: str | None = None,
    policy: CalibrationPolicy = DEFAULT_POLICY,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Calibration and coverage report (Design Spec §19.6).

    Reports sample count, coverage, outcome distribution, and expired/unverifiable ratios.

    - Unverifiable/inconclusive outcomes stay in the coverage denominator (§19.6);
    - Full calibration metrics include only `audit_complete` judgments from non-retrospective
      plans (§6.8, §11.2), while excluded samples are surfaced under `excluded_samples` rather
      than silently dropped.
    """
    from agent_memory.application.commands import as_uuid

    from agent_memory.judgment.snapshot import verifiable_judgment_ratio

    scope_filter = as_uuid(scope_id) if scope_id else None

    def _scoped(stmt: Any, column: Any) -> Any:
        return stmt.where(column == scope_filter) if scope_filter is not None else stmt

    plans_total = int(
        session.execute(
            _scoped(select(func.count(VerificationPlan.plan_id)), VerificationPlan.scope_id)
        ).scalar_one()
    )
    plans_retrospective = int(
        session.execute(
            _scoped(
                select(func.count(VerificationPlan.plan_id)).where(
                    VerificationPlan.is_retrospective.is_(True)
                ),
                VerificationPlan.scope_id,
            )
        ).scalar_one()
    )
    plans_expired = int(
        session.execute(
            _scoped(
                select(func.count(VerificationPlan.plan_id)).where(
                    VerificationPlan.plan_status == "expired"
                ),
                VerificationPlan.scope_id,
            )
        ).scalar_one()
    )
    from agent_memory.infrastructure.db.models_core import OutcomeEvent

    outcome_rows = session.execute(
        _scoped(
            select(OutcomeEvent.outcome_status, func.count(OutcomeEvent.outcome_id)),
            OutcomeEvent.scope_id,
        ).group_by(OutcomeEvent.outcome_status)
    ).all()
    distribution = {status.value: 0 for status in OutcomeStatus}
    outcomes_total = 0
    for status_value, count in outcome_rows:
        distribution[str(status_value)] = int(count)
        outcomes_total += int(count)
    plans_with_outcome = int(
        session.execute(
            _scoped(
                select(func.count(func.distinct(OutcomeEvent.plan_id))),
                OutcomeEvent.scope_id,
            )
        ).scalar_one()
    )
    context_stmt = select(CalibrationContext)
    if scope_filter is not None:
        context_stmt = context_stmt.where(CalibrationContext.scope_id == scope_filter)
    contexts = session.execute(context_stmt).scalars().all()
    curves: dict[str, Any] = {}
    eligible_samples: list[CalibrationSampleView] = []
    excluded_total = 0
    for ctx_row in contexts:
        samples = [
            sample_view(row)
            for row in session.execute(
                select(CalibrationSample)
                .where(
                    CalibrationSample.calibration_context_id == ctx_row.calibration_context_id,
                    CalibrationSample.superseded_by_sample_id.is_(None),
                )
                .order_by(CalibrationSample.recorded_at, CalibrationSample.calibration_sample_id)
            )
            .scalars()
            .all()
        ]
        excluded_total += sum(1 for s in samples if not s.is_eligible or s.is_retrospective)
        eligible_samples.extend(
            s for s in samples if s.is_eligible and not s.is_retrospective
        )
        curves[ctx_row.group_key] = {
            "state": ctx_row.calibration_state,
            "brier_score": float(ctx_row.brier_score) if ctx_row.brier_score is not None else None,
            "curve": [
                dict(bin_)
                for bin_ in calibration_curve(
                    [
                        (s.probability, 1.0 if s.outcome_status is OutcomeStatus.HIT else 0.0)
                        for s in samples
                        if s.is_eligible
                        and not s.is_retrospective
                        and s.outcome_status in (OutcomeStatus.HIT, OutcomeStatus.MISS)
                    ],
                    n_bins=policy.curve_bins,
                )
            ],
        }
    binary_pairs = [
        (s.probability, 1.0 if s.outcome_status is OutcomeStatus.HIT else 0.0)
        for s in eligible_samples
        if s.outcome_status in (OutcomeStatus.HIT, OutcomeStatus.MISS)
    ]
    return {
        "judgments": verifiable_judgment_ratio(session, scope_id=scope_id),
        "plans": {
            "total": plans_total,
            "retrospective": plans_retrospective,
            "expired": plans_expired,
            "with_outcome": plans_with_outcome,
            # Judgment coverage: plans with outcomes / total plans;
            # keep unverifiable in denominator (Design Spec §19.6)
            "coverage": (plans_with_outcome / plans_total) if plans_total else None,
            "expired_ratio": (plans_expired / plans_total) if plans_total else None,
        },
        "outcomes": {
            "total": outcomes_total,
            "distribution": distribution,
            # Keep unverifiable/inconclusive in the coverage denominator (Design Spec §19.6)
            "unverifiable_ratio": (
                (distribution["unverifiable"] + distribution["inconclusive"]) / outcomes_total
                if outcomes_total
                else None
            ),
        },
        "calibration": {
            "eligible_samples": len(binary_pairs),
            "excluded_samples": excluded_total,
            "brier_score": brier_score(binary_pairs) if binary_pairs else None,
            "curves_by_group": curves,
            "policy": policy.to_json(),
        },
    }


__all__ = [
    "CALIBRATION_ACTIVE",
    "CALIBRATION_DRIFTED",
    "CALIBRATION_INSUFFICIENT",
    "CALIBRATION_INVALID_MAPPING",
    "CALIBRATION_STALE",
    "DEFAULT_POLICY",
    "MAPPING_VERSION_V1",
    "CalibrationContext",
    "CalibrationPolicy",
    "CalibrationSample",
    "CalibrationSampleView",
    "MappingDecision",
    "apply_mapping",
    "brier_score",
    "calibration_curve",
    "context_group_key",
    "coverage_report",
    "detect_drift",
    "evaluate_mapping",
    "get_or_create_context",
    "grouping_of",
    "record_outcome_sample",
    "reevaluate_context",
    "resolve_confidence",
    "sample_view",
]
