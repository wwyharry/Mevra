"""Risk classification and dual-panel gating tests (Design Spec §13.9).

Covers: R0-R4 baseline table constants, max-over-six-factors (no averaging), uncertainty
escalation, fixed dual-panel acceptance order (`invariant -> trust -> utility`), and immediate
rejection without composite scoring on any failed trust hard constraint.
"""

from __future__ import annotations

import pytest

from agent_memory.domain.enums import Operator, RiskLevel
from agent_memory.domain.errors import ValidationError
from agent_memory.domain.risk import (
    GATE_STAGE_ORDER,
    LARGE_IMPACT_OBJECTS,
    MEDIUM_IMPACT_OBJECTS,
    OPERATOR_BASE_RISK,
    RISK_BASELINE_TABLE,
    RISK_POLICY_VERSION,
    GateDecision,
    GatePanel,
    PanelCheck,
    RiskFactors,
    baseline_for,
    check_dual_panel_acceptance,
    escalate,
    propose_risk_level,
)


class TestBaselineTable:
    def test_table_covers_r0_to_r4(self) -> None:
        assert [b.level for b in RISK_BASELINE_TABLE] == list(RiskLevel)

    def test_typical_changes_match_doc_table(self) -> None:
        """R0-R4 typical changes (Design Spec §13.9 table)."""
        typical = {b.level: b.typical_changes for b in RISK_BASELINE_TABLE}
        assert "reindex" in typical[RiskLevel.R0]
        assert "annotate" in typical[RiskLevel.R1]
        assert "revise" in typical[RiskLevel.R2]
        assert "generalize" in typical[RiskLevel.R3]
        assert "bulk deletion" in typical[RiskLevel.R4]

    def test_minimum_requirements_match_doc_table(self) -> None:
        """Minimum evaluation and approval requirements (Design Spec §13.9 table)."""
        reqs = {b.level: b.minimum_requirements for b in RISK_BASELINE_TABLE}
        assert "invariant checks" in reqs[RiskLevel.R0]
        assert "sampled replay" in reqs[RiskLevel.R1]
        assert "Counterevidence search" in reqs[RiskLevel.R2]
        assert "S1/S2" in reqs[RiskLevel.R3]
        assert "Explicit user authorization" in reqs[RiskLevel.R4]
        assert "cannot bypass recovery approval" in reqs[RiskLevel.R4]

    def test_baseline_for_lookup(self) -> None:
        assert baseline_for(RiskLevel.R3).level is RiskLevel.R3

    def test_policy_version_constant(self) -> None:
        assert RISK_POLICY_VERSION == "risk-policy-v1"


class TestOperatorBaseRisk:
    def test_all_operators_covered(self) -> None:
        assert set(OPERATOR_BASE_RISK) == set(Operator)

    @pytest.mark.parametrize("operator", sorted(Operator, key=lambda o: o.value))
    def test_base_levels_are_documented_rows(self, operator: Operator) -> None:
        level = propose_risk_level(RiskFactors(operator=operator))
        assert level is OPERATOR_BASE_RISK[operator]
        assert level.rank in (0, 1, 2, 3, 4)


class TestProposeRiskLevel:
    def test_representational_is_r0(self) -> None:
        assert propose_risk_level(RiskFactors(operator=Operator.REINDEX)) is RiskLevel.R0

    def test_annotate_link_is_r1(self) -> None:
        assert propose_risk_level(RiskFactors(operator=Operator.ANNOTATE)) is RiskLevel.R1
        assert propose_risk_level(RiskFactors(operator=Operator.LINK)) is RiskLevel.R1

    def test_revise_split_specialize_is_r2(self) -> None:
        for op in (Operator.REVISE, Operator.SPLIT, Operator.SPECIALIZE):
            assert propose_risk_level(RiskFactors(operator=op)) is RiskLevel.R2

    def test_generalize_promote_is_r3(self) -> None:
        for op in (Operator.GENERALIZE, Operator.PROMOTE):
            assert propose_risk_level(RiskFactors(operator=op)) is RiskLevel.R3

    def test_max_not_average(self) -> None:
        """Use the highest required level without averaging away high-risk items (Design Spec §13.9)."""
        # R0 operator + external action -> R4; must not be averaged down by low-risk factors
        f = RiskFactors(operator=Operator.REINDEX, external_action=True)
        assert propose_risk_level(f) is RiskLevel.R4

    def test_impact_scale_medium(self) -> None:
        f = RiskFactors(operator=Operator.ANNOTATE, direct_target_count=MEDIUM_IMPACT_OBJECTS)
        assert propose_risk_level(f) is RiskLevel.R2

    def test_impact_scale_large(self) -> None:
        f = RiskFactors(
            operator=Operator.REVISE,
            direct_target_count=LARGE_IMPACT_OBJECTS // 2,
            downstream_target_count=LARGE_IMPACT_OBJECTS - LARGE_IMPACT_OBJECTS // 2,
        )
        assert propose_risk_level(f) is RiskLevel.R3

    def test_source_trust_factors(self) -> None:
        assert propose_risk_level(
            RiskFactors(operator=Operator.REINDEX, source_untrusted=True)
        ) is RiskLevel.R1
        assert propose_risk_level(
            RiskFactors(operator=Operator.REINDEX, source_disputed=True)
        ) is RiskLevel.R2
        assert propose_risk_level(
            RiskFactors(operator=Operator.REINDEX, source_polluted=True)
        ) is RiskLevel.R3

    def test_cross_scope_escalates(self) -> None:
        assert propose_risk_level(
            RiskFactors(operator=Operator.REVISE, cross_scope=True)
        ) is RiskLevel.R3
        assert propose_risk_level(
            RiskFactors(operator=Operator.REVISE, cross_task=True)
        ) is RiskLevel.R3
        assert propose_risk_level(
            RiskFactors(operator=Operator.REVISE, cross_domain=True)
        ) is RiskLevel.R3

    def test_cross_scope_copy_is_r4(self) -> None:
        """Cross-Scope copy semantic operators -> R4 (Design Spec §13.9 R4 row)."""
        for op in (Operator.MERGE, Operator.GENERALIZE, Operator.PROMOTE):
            assert propose_risk_level(
                RiskFactors(operator=op, cross_scope=True)
            ) is RiskLevel.R4

    def test_reversal_factors(self) -> None:
        assert propose_risk_level(
            RiskFactors(operator=Operator.REVISE, reversal_ambiguous=True)
        ) is RiskLevel.R3
        # Losing follow-up info implies irreversibility -> R4
        assert propose_risk_level(
            RiskFactors(operator=Operator.REVISE, loses_followup_info=True)
        ) is RiskLevel.R4

    def test_procedure_and_external(self) -> None:
        assert propose_risk_level(
            RiskFactors(operator=Operator.SPECIALIZE, changes_procedure=True)
        ) is RiskLevel.R3
        assert propose_risk_level(
            RiskFactors(operator=Operator.SPECIALIZE, changes_default_automation=True)
        ) is RiskLevel.R3
        assert propose_risk_level(
            RiskFactors(operator=Operator.SPECIALIZE, external_action=True)
        ) is RiskLevel.R4

    def test_high_privilege(self) -> None:
        assert propose_risk_level(
            RiskFactors(operator=Operator.REVISE, high_privilege=True)
        ) is RiskLevel.R3
        # High-privilege procedure change -> R4 (Design Spec §13.9 R4 row)
        assert propose_risk_level(
            RiskFactors(operator=Operator.REVISE, high_privilege=True, changes_procedure=True)
        ) is RiskLevel.R4

    @pytest.mark.parametrize(
        "uncertainty_kwarg",
        [
            "counterevidence_insufficient",
            "impact_truncated",
            "eval_samples_insufficient",
            "order_sensitive",
        ],
    )
    def test_uncertainty_escalates(self, uncertainty_kwarg: str) -> None:
        """Uncertainty (insufficient counterevidence, truncated impact, insufficient samples,
        order-sensitive) escalates (Design Spec §13.9).
        """
        f = RiskFactors(operator=Operator.REVISE, **{uncertainty_kwarg: True})
        assert propose_risk_level(f) is RiskLevel.R3

    def test_uncertainty_caps_at_r4(self) -> None:
        f = RiskFactors(operator=Operator.DELETE, loses_followup_info=True, order_sensitive=True)
        assert propose_risk_level(f) is RiskLevel.R4

    def test_escalate_helper(self) -> None:
        assert escalate(RiskLevel.R0) is RiskLevel.R1
        assert escalate(RiskLevel.R3) is RiskLevel.R4
        assert escalate(RiskLevel.R4) is RiskLevel.R4

    def test_negative_counts_rejected(self) -> None:
        with pytest.raises(ValidationError):
            RiskFactors(operator=Operator.REVISE, direct_target_count=-1)


def _panel(name: str, *checks: PanelCheck) -> GatePanel:
    return GatePanel(panel=name, checks=checks)


_PASS = PanelCheck(name="ok", passed=True)


class TestDualPanelGate:
    def test_all_pass_accepted(self) -> None:
        d = check_dual_panel_acceptance(
            invariant=_panel("invariant", _PASS),
            trust=_panel("trust", _PASS),
            utility=_panel("utility", _PASS),
            cost_within_budget=True,
            risk_controls_match=True,
        )
        assert d.accepted is True
        assert d.reason_code == "accepted"
        assert d.failed_stage is None

    def test_order_invariant_checked_before_trust(self) -> None:
        """Fixed order: `invariant` is evaluated before `trust`; failure short-circuits."""
        d = check_dual_panel_acceptance(
            invariant=_panel("invariant", PanelCheck(name="scope", passed=False)),
            trust=_panel("trust", PanelCheck(name="safety", passed=False)),
            utility=_panel("utility", PanelCheck(name="gain", passed=False)),
            cost_within_budget=False,
            risk_controls_match=False,
        )
        assert d.accepted is False
        assert d.reason_code == "invariant_failed"
        assert d.failed_stage == "invariant"

    def test_trust_hard_constraint_rejects(self) -> None:
        """Any failed trust hard constraint rejects immediately without utility-trust composite scoring
        (Design Spec §13.9).
        """
        d = check_dual_panel_acceptance(
            invariant=_panel("invariant", _PASS),
            trust=_panel(
                "trust",
                PanelCheck(name="authenticity", passed=True),
                PanelCheck(name="counterevidence_recall", passed=False),
            ),
            utility=_panel("utility", PanelCheck(name="gain", passed=True)),
            cost_within_budget=True,
            risk_controls_match=True,
        )
        assert d.accepted is False
        assert d.reason_code == "trust_hard_constraint_failed"
        assert d.failed_stage == "trust"
        assert d.composite_score_computed is False

    def test_missing_metrics_treated_as_failure(self) -> None:
        """Missing metrics or insufficient samples fail closed and are never treated as zero risk (Design
        Spec §13.9).
        """
        d = check_dual_panel_acceptance(
            invariant=_panel("invariant", _PASS),
            trust=_panel(
                "trust", PanelCheck(name="calibration", passed=True, metrics_missing=True)
            ),
            utility=_panel("utility", _PASS),
            cost_within_budget=True,
            risk_controls_match=True,
        )
        assert d.accepted is False
        assert d.reason_code == "trust_hard_constraint_failed"

        d2 = check_dual_panel_acceptance(
            invariant=_panel(
                "invariant", PanelCheck(name="replay", passed=True, metrics_missing=True)
            ),
            trust=_panel("trust", _PASS),
            utility=_panel("utility", _PASS),
            cost_within_budget=True,
            risk_controls_match=True,
        )
        assert d2.reason_code == "invariant_failed"

    def test_utility_below_minimum(self) -> None:
        d = check_dual_panel_acceptance(
            invariant=_panel("invariant", _PASS),
            trust=_panel("trust", _PASS),
            utility=_panel("utility", PanelCheck(name="gain_vs_baseline", passed=False)),
            cost_within_budget=True,
            risk_controls_match=True,
        )
        assert d.reason_code == "utility_below_minimum"
        assert d.failed_stage == "utility"

    def test_cost_exceeded(self) -> None:
        d = check_dual_panel_acceptance(
            invariant=_panel("invariant", _PASS),
            trust=_panel("trust", _PASS),
            utility=_panel("utility", _PASS),
            cost_within_budget=False,
            risk_controls_match=True,
        )
        assert d.reason_code == "cost_exceeded"
        assert d.failed_stage == "cost"

    def test_risk_controls_mismatch(self) -> None:
        d = check_dual_panel_acceptance(
            invariant=_panel("invariant", _PASS),
            trust=_panel("trust", _PASS),
            utility=_panel("utility", _PASS),
            cost_within_budget=True,
            risk_controls_match=False,
        )
        assert d.reason_code == "risk_controls_mismatch"
        assert d.failed_stage == "risk_match"

    def test_panel_slot_mismatch_rejected(self) -> None:
        with pytest.raises(ValidationError):
            check_dual_panel_acceptance(
                invariant=_panel("trust", _PASS),
                trust=_panel("invariant", _PASS),
                utility=_panel("utility", _PASS),
                cost_within_budget=True,
                risk_controls_match=True,
            )

    def test_composite_score_forbidden(self) -> None:
        """`GateDecision` forbids composite scores (Design Spec §13.9 forbids utility-trust composite
        scoring).
        """
        with pytest.raises(ValidationError):
            GateDecision(
                accepted=True,
                reason_code="accepted",
                composite_score_computed=True,
            )

    def test_gate_stage_order_constant(self) -> None:
        assert GATE_STAGE_ORDER == ("invariant", "trust", "utility", "cost", "risk_match")
