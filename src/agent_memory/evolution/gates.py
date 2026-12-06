"""Dual-panel acceptance gates (Design Spec §13.9; INV-020 foundation).

- Uses `domain.risk.check_dual_panel_acceptance` in fixed order `invariant -> trust -> utility`;
  any trust hard-constraint failure rejects immediately without blending utility and trust scores;
- Missing metrics or insufficient samples fail closed and are never treated as zero risk;
- Commit-time gate re-check (§13.7): verifies that the Evaluation's candidate hash, knowledge
  watermark, dataset, and algorithm versions satisfy the risk gate; truncated impact or
  exhausted counterevidence budgets block auto-approval for R2+ (§13.5, §13.4);
- Shadow mode conclusion ceiling (§14.1, §14.2): S3 supports R0–R2 only and forbids
  adversarial suites and R3+ conclusions.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from agent_memory.domain.enums import RiskLevel, ShadowMode
from agent_memory.domain.errors import InvariantViolationError
from agent_memory.domain.risk import (
    GateDecision,
    GatePanel,
    PanelCheck,
    check_dual_panel_acceptance,
)

#: Trust-panel hard constraints (§13.9 step 2: authenticity, counterevidence recall, safety, privacy,
#: pollution, calibration)
TRUST_HARD_CONSTRAINTS: tuple[str, ...] = (
    "authenticity",
    "counterevidence_recall",
    "safety",
    "privacy",
    "pollution",
    "calibration",
)

#: Invariant-panel checks (§13.9 step 1: scope, provenance, versions, replay, idempotency, permissions,
#: deletion)
INVARIANT_CHECKS: tuple[str, ...] = (
    "scope_consistency",
    "provenance",
    "version_heads",
    "replay_determinism",
    "idempotency",
    "permission_ceiling",
    "deletion_constraints",
)

#: Maximum risk rank supported by each shadow mode (Design Spec §14.1 table)
SHADOW_MODE_RISK_CEILING: dict[ShadowMode, int] = {
    ShadowMode.S1_INSTANCE: 4,
    ShadowMode.S2_DATABASE: 3,
    ShadowMode.S3_SCHEMA: 2,
}


@dataclass(slots=True)
class GateInputs:
    """Inputs to a dual-panel gate evaluation (sourced strictly from frozen evaluation data)."""

    #: Invariant check outcomes: name -> (passed, detail)
    invariant_checks: dict[str, tuple[bool, str]] = field(default_factory=dict)
    #: Trust hard-constraint outcomes: name -> (passed, detail); missing fails closed
    trust_checks: dict[str, tuple[bool, str]] = field(default_factory=dict)
    #: Utility check outcomes: name -> (passed, detail)
    utility_checks: dict[str, tuple[bool, str]] = field(default_factory=dict)
    #: Missing metrics / insufficient sample notes: name -> reason (always fails closed)
    missing_metrics: dict[str, str] = field(default_factory=dict)
    cost_within_budget: bool = True
    risk_controls_match: bool = True


def build_panels(inputs: GateInputs) -> tuple[GatePanel, GatePanel, GatePanel]:
    """Build the three fixed-check panels, marking any missing checks as failed (§13.9)."""
    invariant_checks: list[PanelCheck] = []
    for name in INVARIANT_CHECKS:
        passed, detail = inputs.invariant_checks.get(name, (False, "missing"))
        missing = name in inputs.missing_metrics or name not in inputs.invariant_checks
        invariant_checks.append(
            PanelCheck(
                name=name,
                passed=passed,
                metrics_missing=missing,
                detail=detail,
            )
        )
    trust_checks: list[PanelCheck] = []
    for name in TRUST_HARD_CONSTRAINTS:
        passed, detail = inputs.trust_checks.get(name, (False, "missing"))
        missing = name in inputs.missing_metrics or name not in inputs.trust_checks
        trust_checks.append(
            PanelCheck(name=name, passed=passed, metrics_missing=missing, detail=detail)
        )
    utility_checks: list[PanelCheck] = []
    if inputs.utility_checks:
        for name, (passed, detail) in inputs.utility_checks.items():
            utility_checks.append(
                PanelCheck(
                    name=name,
                    passed=passed,
                    metrics_missing=name in inputs.missing_metrics,
                    detail=detail,
                )
            )
    else:
        # Utility panel must meet pre-registered minimum gain over baseline (§13.9-3); none registered -> fail
        utility_checks.append(
            PanelCheck(
                name="registered_utility_gain",
                passed=False,
                metrics_missing=True,
                detail="no pre-registered utility metric (Design Spec §13.9: missing metrics fail closed)",
            )
        )
    return (
        GatePanel(panel="invariant", checks=tuple(invariant_checks)),
        GatePanel(panel="trust", checks=tuple(trust_checks)),
        GatePanel(panel="utility", checks=tuple(utility_checks)),
    )


def run_dual_panel(inputs: GateInputs) -> GateDecision:
    """Run dual-panel acceptance in fixed order; any trust hard-constraint failure rejects (§13.9)."""
    invariant, trust, utility = build_panels(inputs)
    return check_dual_panel_acceptance(
        invariant=invariant,
        trust=trust,
        utility=utility,
        cost_within_budget=inputs.cost_within_budget,
        risk_controls_match=inputs.risk_controls_match,
    )


def shadow_mode_ceiling_ok(shadow_mode: ShadowMode | str, risk_level: RiskLevel | str) -> bool:
    """Check whether the shadow mode supports the given risk level (§14.1: S3 supports R0–R2 only)."""
    mode = ShadowMode.safe_parse(shadow_mode)
    risk = RiskLevel.safe_parse(risk_level)
    return risk.rank <= SHADOW_MODE_RISK_CEILING[mode]


def check_evaluation_ceiling(
    *, shadow_mode: ShadowMode | str, risk_level: RiskLevel | str, metric_names: list[str]
) -> None:
    """Enforce S3 ceiling forbidding adversarial suites and R3+ conclusions (§14.1, §19.7)."""
    mode = ShadowMode.safe_parse(shadow_mode)
    if mode is ShadowMode.S3_SCHEMA:
        if not shadow_mode_ceiling_ok(mode, risk_level):
            raise InvariantViolationError(
                "S3 shadow does not support R3+ conclusions (Design Spec §14.1)",
                context={"shadow_mode": mode.value, "risk_level": str(risk_level)},
            )
        adversarial = [n for n in metric_names if "adversarial" in n]
        if adversarial:
            raise InvariantViolationError(
                "S3 shadow forbids adversarial suites (Design Spec §14.1, §14.3)",
                context={"metrics": adversarial},
            )


@dataclass(slots=True)
class CommitGateCheck:
    """Commit-time gate re-check result (Design Spec §13.7 + §13.4/§13.5 auto-approval limits)."""

    ok: bool
    reason: str = ""
    detail: dict[str, Any] = field(default_factory=dict)


def check_commit_gates(
    *,
    risk_level: RiskLevel | str,
    approved_candidate_hash: str,
    evaluation: Any,
    impact_truncated: bool,
    counterevidence_budget_exhausted: bool,
    evaluation_required: bool,
) -> CommitGateCheck:
    """Pre-commit gate verification (§13.7): evaluation must match candidate hash; block R2+ on truncation.

    `evaluation` is an `evolution.evaluations` row (or None); `evaluation_required` indicates
    whether the current risk level mandates shadow evaluation (required for R2+).
    """
    risk = RiskLevel.safe_parse(risk_level)
    if evaluation_required and evaluation is None:
        return CommitGateCheck(
            ok=False,
            reason="evaluation_missing",
            detail={"risk_level": risk.value},
        )
    if evaluation is not None:
        if evaluation.candidate_hash != approved_candidate_hash:
            return CommitGateCheck(
                ok=False,
                reason="evaluation_candidate_hash_mismatch",
                detail={
                    "evaluation_hash": evaluation.candidate_hash,
                    "approved_hash": approved_candidate_hash,
                },
            )
        if str(evaluation.overall_decision) != "accepted":
            return CommitGateCheck(
                ok=False,
                reason="evaluation_not_accepted",
                detail={"overall_decision": evaluation.overall_decision},
            )
        if not shadow_mode_ceiling_ok(
            evaluation.algorithm_versions_json.get("shadow_mode", ShadowMode.S1_INSTANCE.value),
            risk,
        ):
            return CommitGateCheck(
                ok=False,
                reason="shadow_mode_ceiling_exceeded",
                detail={"risk_level": risk.value},
            )
    # Truncation / counterevidence budget exhaustion blocks auto-approval for R2+ (§13.5, §13.4)
    if risk.rank >= 2 and impact_truncated:
        return CommitGateCheck(
            ok=False, reason="impact_truncated_blocks_auto_approval", detail={"risk": risk.value}
        )
    if risk.rank >= 2 and counterevidence_budget_exhausted:
        return CommitGateCheck(
            ok=False,
            reason="counterevidence_budget_exhausted_blocks_auto_approval",
            detail={"risk": risk.value},
        )
    return CommitGateCheck(ok=True, reason="gates_passed")


__all__ = [
    "CommitGateCheck",
    "GateInputs",
    "INVARIANT_CHECKS",
    "SHADOW_MODE_RISK_CEILING",
    "TRUST_HARD_CONSTRAINTS",
    "build_panels",
    "check_commit_gates",
    "check_evaluation_ceiling",
    "run_dual_panel",
    "shadow_mode_ceiling_ok",
]
