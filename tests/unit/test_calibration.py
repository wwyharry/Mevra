"""校准机制单元测试（文档 8.5 尾注、19.6）：不依赖数据库。

覆盖：Brier score 公式（19.6）、校准曲线、confidence 启用规则（最小样本量 /
Brier / 曲线 / 漂移回退 NULL）、数值映射版本化、最小样本量与重校准周期可配置。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from agent_memory.domain.enums import OutcomeStatus
from agent_memory.domain.errors import ValidationError
from agent_memory.judgment.calibration import (
    CALIBRATION_ACTIVE,
    CALIBRATION_DRIFTED,
    CALIBRATION_INSUFFICIENT,
    CALIBRATION_INVALID_MAPPING,
    MAPPING_VERSION_V1,
    CalibrationContext,
    CalibrationPolicy,
    CalibrationSampleView,
    apply_mapping,
    brier_score,
    calibration_curve,
    detect_drift,
    evaluate_mapping,
    resolve_confidence,
)


def _sample(
    p: float,
    status: OutcomeStatus,
    *,
    eligible: bool = True,
    retrospective: bool = False,
    at: datetime | None = None,
) -> CalibrationSampleView:
    return CalibrationSampleView(
        probability=p,
        outcome_status=status,
        recorded_at=at or datetime.now(UTC),
        is_eligible=eligible,
        is_retrospective=retrospective,
    )


def _context(
    *,
    state: str = CALIBRATION_ACTIVE,
    mapping_version: str | None = MAPPING_VERSION_V1,
    recalibrate_after: datetime | None = None,
) -> CalibrationContext:
    now = datetime.now(UTC)
    return CalibrationContext(
        calibration_context_id=uuid.uuid4(),
        scope_id=uuid.uuid4(),
        judgment_type="prediction",
        topic_key="general",
        term_class="unspecified",
        group_key="g",
        policy_version="calibration-policy-v1",
        min_samples=2,
        recalibration_seconds=3600,
        mapping_version=mapping_version,
        mapping_json={},
        brier_score=None,
        sample_count=0,
        hit_count=0,
        miss_count=0,
        partial_count=0,
        inconclusive_count=0,
        unverifiable_count=0,
        excluded_count=0,
        calibration_state=state,
        last_calibrated_at=now,
        recalibrate_after=recalibrate_after,
        recorded_at=now,
        updated_at=now,
    )


# --------------------------------------------------------------------------- #
# Brier score 与校准曲线（19.6）
# --------------------------------------------------------------------------- #
def test_brier_score_formula_19_6():
    """BS = (1/N) Σ(p_i - o_i)^2（19.6）。"""
    samples = [(0.9, 1.0), (0.8, 1.0), (0.2, 0.0), (0.1, 0.0)]
    # ((0.01 + 0.04 + 0.04 + 0.01) / 4)
    assert brier_score(samples) == pytest.approx(0.025)
    assert brier_score([(1.0, 1.0)]) == pytest.approx(0.0)
    assert brier_score([(1.0, 0.0)]) == pytest.approx(1.0)


def test_brier_score_rejects_empty_and_non_binary():
    with pytest.raises(ValidationError):
        brier_score([])
    with pytest.raises(ValidationError):
        brier_score([(0.5, 0.5)])


def test_calibration_curve_bins():
    samples = [(0.1, 0.0), (0.15, 0.0), (0.85, 1.0), (0.9, 1.0)]
    curve = calibration_curve(samples, n_bins=5)
    assert len(curve) == 5
    low = curve[0]
    high = curve[4]
    assert low["count"] == 2 and low["observed_rate"] == pytest.approx(0.0)
    assert high["count"] == 2 and high["observed_rate"] == pytest.approx(1.0)
    assert curve[2]["count"] == 0 and curve[2]["avg_predicted"] is None


# --------------------------------------------------------------------------- #
# confidence 启用规则（8.5 尾注）
# --------------------------------------------------------------------------- #
def test_min_samples_gate_defaults_to_null():
    """样本不足 → 回退 NULL（8.5 尾注）；partial/inconclusive 不计 hit/miss 样本量。"""
    policy = CalibrationPolicy(min_samples=4)
    samples = [
        _sample(0.9, OutcomeStatus.HIT),
        _sample(0.8, OutcomeStatus.MISS),
        _sample(0.5, OutcomeStatus.PARTIAL),
        _sample(0.5, OutcomeStatus.INCONCLUSIVE),
        _sample(0.5, OutcomeStatus.UNVERIFIABLE),
    ]
    decision = evaluate_mapping(samples, policy)
    assert decision.state == CALIBRATION_INSUFFICIENT
    assert decision.enabled is False
    assert decision.mapping_version is None


def test_mapping_enabled_when_brier_and_curve_valid():
    policy = CalibrationPolicy(min_samples=4, max_brier=0.25, curve_tolerance=0.2)
    samples = [
        _sample(0.9, OutcomeStatus.HIT),
        _sample(0.85, OutcomeStatus.HIT),
        _sample(0.1, OutcomeStatus.MISS),
        _sample(0.15, OutcomeStatus.MISS),
    ]
    decision = evaluate_mapping(samples, policy)
    assert decision.state == CALIBRATION_ACTIVE
    assert decision.enabled is True
    assert decision.mapping_version == policy.mapping_version
    assert decision.brier is not None and decision.brier < 0.25


def test_invalid_mapping_on_bad_brier():
    """映射无效（Brier 超限）→ 不输出校准概率（8.5 尾注）。"""
    policy = CalibrationPolicy(min_samples=2, max_brier=0.05)
    samples = [
        _sample(0.9, OutcomeStatus.MISS),
        _sample(0.9, OutcomeStatus.MISS),
    ]
    decision = evaluate_mapping(samples, policy)
    assert decision.state == CALIBRATION_INVALID_MAPPING
    assert decision.enabled is False


def test_invalid_mapping_on_curve_mismatch():
    """校准曲线偏离 → 映射无效（8.5 尾注：Brier 与校准曲线共同验证）。"""
    policy = CalibrationPolicy(min_samples=4, max_brier=0.9, curve_tolerance=0.05)
    samples = [
        _sample(0.9, OutcomeStatus.MISS),
        _sample(0.9, OutcomeStatus.MISS),
        _sample(0.9, OutcomeStatus.HIT),
        _sample(0.9, OutcomeStatus.HIT),
    ]
    decision = evaluate_mapping(samples, policy)
    assert decision.state == CALIBRATION_INVALID_MAPPING


def test_distribution_drift_falls_back_to_null():
    """分布漂移 → 回退 NULL（8.5 尾注）。"""
    policy = CalibrationPolicy(
        min_samples=4, drift_window=2, drift_threshold=0.2, max_brier=0.9, curve_tolerance=0.9
    )
    samples = [
        _sample(0.5, OutcomeStatus.MISS),
        _sample(0.5, OutcomeStatus.MISS),
        _sample(0.5, OutcomeStatus.HIT),
        _sample(0.5, OutcomeStatus.HIT),
    ]
    assert detect_drift(samples, policy) is True
    decision = evaluate_mapping(samples, policy)
    assert decision.state == CALIBRATION_DRIFTED
    assert decision.enabled is False


def test_eligibility_gates_mapping():
    """audit_complete=false / 补录计划样本不进映射（6.8、11.2）。"""
    policy = CalibrationPolicy(min_samples=2)
    samples = [
        _sample(0.9, OutcomeStatus.HIT, eligible=False),
        _sample(0.9, OutcomeStatus.HIT, retrospective=True),
        _sample(0.9, OutcomeStatus.HIT),
        _sample(0.1, OutcomeStatus.MISS),
    ]
    decision = evaluate_mapping(samples, policy)
    assert decision.enabled is True  # 仅 2 条合格样本恰好满足 min_samples
    too_few = evaluate_mapping(samples[:2], policy)
    assert too_few.state == CALIBRATION_INSUFFICIENT


# --------------------------------------------------------------------------- #
# 数值映射版本化与 confidence 输出
# --------------------------------------------------------------------------- #
def test_apply_mapping_versioned():
    assert apply_mapping(MAPPING_VERSION_V1, 0.42) == pytest.approx(0.42)
    with pytest.raises(ValidationError):
        apply_mapping("cal-map-v999", 0.5)
    with pytest.raises(ValidationError):
        apply_mapping(MAPPING_VERSION_V1, 1.5)


def test_confidence_default_null_and_only_in_valid_context():
    """默认 NULL；仅校准上下文内启用（8.5 尾注）。"""
    now = datetime.now(UTC)
    # 非 active：NULL
    assert resolve_confidence(_context(state=CALIBRATION_INSUFFICIENT), 0.7, now=now) is None
    assert (
        resolve_confidence(_context(state=CALIBRATION_DRIFTED), 0.7, now=now) is None
    )
    # active 但映射版本缺失：NULL
    assert resolve_confidence(_context(mapping_version=None), 0.7, now=now) is None
    # active 且新鲜：输出校准概率（cal-map-v1 恒等映射）
    fresh = _context(recalibrate_after=now + timedelta(hours=1))
    calibrated = resolve_confidence(fresh, 0.7, now=now)
    assert calibrated is not None
    assert float(calibrated) == pytest.approx(0.7)
    # 超过重校准周期：回退 NULL
    stale = _context(recalibrate_after=now - timedelta(hours=1))
    assert resolve_confidence(stale, 0.7, now=now) is None


# --------------------------------------------------------------------------- #
# 可配置与版本化（8.5 尾注）
# --------------------------------------------------------------------------- #
def test_policy_configurable_and_versioned():
    default = CalibrationPolicy()
    tuned = CalibrationPolicy(min_samples=50, recalibration_seconds=86_400)
    assert default.min_samples == 20
    assert tuned.min_samples == 50
    assert tuned.recalibration_seconds == 86_400
    assert default.policy_version == tuned.policy_version  # 版本标识显式管理
    dumped = tuned.to_json()
    assert dumped["min_samples"] == 50
    assert dumped["recalibration_seconds"] == 86_400
    assert dumped["mapping_version"] == MAPPING_VERSION_V1
    assert dumped["policy_version"] == "calibration-policy-v1"
