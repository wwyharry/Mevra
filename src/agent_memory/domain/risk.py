"""Risk classification and dual-panel gating (Design Spec §13.9).

Risk is determined jointly by six factors using the highest required level (`max`), never averaging
away high-risk items:

1. Semantic and privilege impact of the operator itself;
2. Direct and downstream affected object counts;
3. Source trust, dispute, and pollution status;
4. Whether the change crosses scopes, tasks, or domains;
5. Whether reversal is unambiguous and whether follow-up information would be lost;
6. Whether it modifies a Procedure, default automation, or triggers external actions.

Newly discovered high-risk factors must escalate immediately; uncertainty (insufficient
counterevidence, truncated impact analysis, insufficient evaluation samples, order sensitivity)
likewise escalates. `propose_risk_level()` is a pure function: identical inputs always produce
identical outputs without model calls or clock reads (Design Spec §8.5 likewise forbids LLM
judgment in policy interpretation).

Dual-panel acceptance runs in fixed order (Design Spec §13.9): `invariant -> trust -> utility ->
cost -> risk_match`; failure of any trust hard constraint immediately rejects without computing a
"utility-trust composite score"; missing metrics or insufficient samples fail closed and are never
treated as zero risk.
"""

from __future__ import annotations

from dataclasses import dataclass

from agent_memory.domain.enums import Operator, RiskLevel
from agent_memory.domain.errors import ValidationError

#: Risk policy version; threshold or baseline changes must bump the version and document it (Design Spec
#: §13.9)
RISK_POLICY_VERSION = "risk-policy-v1"

#: Medium affected-object threshold: direct + downstream >= this -> at least R2 ("limited" vs "wide")
MEDIUM_IMPACT_OBJECTS = 5

#: Large affected-object threshold: direct + downstream >= this -> at least R3 ("broad merge /
#: multi-layer dependency")
LARGE_IMPACT_OBJECTS = 20


@dataclass(frozen=True, slots=True)
class RiskBaseline:
    """Single row of the R0-R4 classification baseline table (Design Spec §13.9)."""

    level: RiskLevel
    label: str
    #: Typical changes (Design Spec §13.9 table)
    typical_changes: str
    #: Minimum evaluation and approval requirements (Design Spec §13.9 table)
    minimum_requirements: str


#: R0-R4 classification baseline table (Design Spec §13.9; compare using `RiskLevel.rank`)
RISK_BASELINE_TABLE: tuple[RiskBaseline, ...] = (
    RiskBaseline(
        level=RiskLevel.R0,
        label="Representational maintenance",
        typical_changes="Small-scope reindex, cache rebuild, non-semantic format repair",
        minimum_requirements=(
            "Deterministic invariant checks; auto-commit allowed; "
            "projection consistency and recall regression monitoring"
        ),
    ),
    RiskBaseline(
        level=RiskLevel.R1,
        label="Localized low impact",
        typical_changes="annotate, explicit link, localized read recomposition",
        minimum_requirements=(
            "Provenance and Scope checks, sampled replay; auto-commit allowed; "
            "localized read-diff monitoring"
        ),
    ),
    RiskBaseline(
        level=RiskLevel.R2,
        label="Localized semantic change",
        typical_changes="revise, split, limited merge, localized Pattern specialization",
        minimum_requirements=(
            "Counterevidence search, impact analysis, shadow support & holdout sets; "
            "policy-approvable when dispute is low; single-Scope observation window"
        ),
    ),
    RiskBaseline(
        level=RiskLevel.R3,
        label="Broad or procedural change",
        typical_changes="generalize, Procedure promote, cross-layer dependency revision, broad merge",
        minimum_requirements=(
            "Full shadow replay, order & adversarial tests (S1/S2 shadow only); "
            "human approval by default; staged rollout and automatic pause"
        ),
    ),
    RiskBaseline(
        level=RiskLevel.R4,
        label="High sensitivity or irreversible tendency",
        typical_changes=(
            "Cross-Scope copy, high-privilege procedure change, bulk deletion, "
            "sensitive content handling"
        ),
        minimum_requirements=(
            "Explicit user authorization, dedicated audit, and recovery plan; "
            "safety quarantine is allowed as a stop-loss exception, "
            "but cannot bypass recovery approval"
        ),
    ),
)

_BASELINE_BY_LEVEL: dict[RiskLevel, RiskBaseline] = {b.level: b for b in RISK_BASELINE_TABLE}

#: Operator semantic baseline levels (factor 1 semantic impact; privilege impact escalates via
#: `RiskFactors.high_privilege`)
OPERATOR_BASE_RISK: dict[Operator, RiskLevel] = {
    # R0 representational maintenance: non-semantic format repair
    Operator.REINDEX: RiskLevel.R0,
    Operator.RECOMPOSE: RiskLevel.R0,
    # R1 localized low impact: annotate, explicit link, localized read recomposition
    Operator.ANNOTATE: RiskLevel.R1,
    Operator.LINK: RiskLevel.R1,
    Operator.ARCHIVE: RiskLevel.R1,
    # R2 localized semantic change: revise, split, limited merge, localized Pattern specialization
    Operator.REVISE: RiskLevel.R2,
    Operator.SPLIT: RiskLevel.R2,
    Operator.SPECIALIZE: RiskLevel.R2,
    Operator.MERGE: RiskLevel.R2,
    Operator.RETRACT: RiskLevel.R2,
    Operator.QUARANTINE: RiskLevel.R2,
    Operator.DEMOTE: RiskLevel.R2,
    # R3 broad or procedural change: generalize, Procedure promote
    Operator.GENERALIZE: RiskLevel.R3,
    Operator.PROMOTE: RiskLevel.R3,
    Operator.DELETE: RiskLevel.R3,
}

#: Semantic operators that escalate to R4 as "cross-Scope copy" when cross-scope (Design Spec §13.9 R4 row)
_CROSS_SCOPE_COPY_OPERATORS: frozenset[Operator] = frozenset(
    {Operator.MERGE, Operator.GENERALIZE, Operator.PROMOTE}
)


@dataclass(frozen=True, slots=True)
class RiskFactors:
    """Six risk factors plus uncertainty flags (Design Spec §13.9).

    Every field models whether it raises the required minimum risk level; `propose_risk_level`
    takes the maximum across all factors rather than averaging.
    """

    # --- Factor 1: Semantic and privilege impact of the operator ---
    operator: Operator
    #: Privilege impact: alters privilege ceiling or authorization surface (Design Spec §13.11: memory
    #: never grants privilege)
    high_privilege: bool = False

    # --- Factor 2: Direct and downstream affected object counts ---
    direct_target_count: int = 1
    downstream_target_count: int = 0

    # --- Factor 3: Source trust, dispute, and pollution status ---
    source_untrusted: bool = False
    source_disputed: bool = False
    source_polluted: bool = False

    # --- Factor 4: Cross-Scope, cross-task, or cross-domain reach ---
    cross_scope: bool = False
    cross_task: bool = False
    cross_domain: bool = False

    # --- Factor 5: Reversal clarity and follow-up information loss ---
    reversal_ambiguous: bool = False
    loses_followup_info: bool = False

    # --- Factor 6: Procedure, default automation, or external action changes ---
    changes_procedure: bool = False
    changes_default_automation: bool = False
    external_action: bool = False

    # --- Uncertainty flags (escalate risk by one tier, Design Spec §13.9) ---
    #: Insufficient counterevidence (required counterevidence search incomplete or low recall)
    counterevidence_insufficient: bool = False
    #: Truncated impact closure (exceeded budget; must never report "complete impact scope", Design Spec
    #: §13.5)
    impact_truncated: bool = False
    #: Insufficient evaluation samples (shadow support/holdout set too small; missing metrics fail
    #: closed, Design Spec §13.9)
    eval_samples_insufficient: bool = False
    #: Order-sensitive outcome (commit or evidence order alters conclusions, Design Spec §13.9)
    order_sensitive: bool = False

    def __post_init__(self) -> None:
        if self.direct_target_count < 0 or self.downstream_target_count < 0:
            raise ValidationError(
                "target counts must be non-negative",
                context={
                    "direct_target_count": self.direct_target_count,
                    "downstream_target_count": self.downstream_target_count,
                },
            )

    @property
    def total_target_count(self) -> int:
        return self.direct_target_count + self.downstream_target_count

    @property
    def has_uncertainty(self) -> bool:
        """Uncertainty flag (Design Spec §13.9: insufficient counterevidence, truncated impact,
        insufficient samples, order-sensitive).
        """
        return (
            self.counterevidence_insufficient
            or self.impact_truncated
            or self.eval_samples_insufficient
            or self.order_sensitive
        )


def _max_level(*levels: RiskLevel) -> RiskLevel:
    return max(levels, key=lambda lv: lv.rank)


def escalate(level: RiskLevel) -> RiskLevel:
    """Escalate risk by one tier for uncertainty (capped at R4)."""
    if level is RiskLevel.R4:
        return RiskLevel.R4
    return RiskLevel(f"R{level.rank + 1}")


def propose_risk_level(factors: RiskFactors) -> RiskLevel:
    """Compute the highest required risk level across the six factors (pure function, Design Spec §13.9).

    - Each factor contributes a minimum required level and the final result takes `max`, never
      diluting high-risk items via averaging;
    - Newly discovered high-risk factors automatically escalate via `max` semantics;
    - Any active uncertainty flag escalates the resulting level by one tier (capped at R4).
    """
    levels: list[RiskLevel] = [OPERATOR_BASE_RISK[factors.operator]]

    # Factor 1 (cont.): privilege impact
    if factors.high_privilege:
        if factors.changes_procedure or factors.changes_default_automation:
            # High-privilege procedure change (Design Spec §13.9 R4 row)
            levels.append(RiskLevel.R4)
        else:
            levels.append(RiskLevel.R3)

    # Factor 2: direct and downstream affected object counts
    total = factors.total_target_count
    if total >= LARGE_IMPACT_OBJECTS:
        levels.append(RiskLevel.R3)
    elif total >= MEDIUM_IMPACT_OBJECTS:
        levels.append(RiskLevel.R2)

    # Factor 3: source trust, dispute, and pollution status
    if factors.source_untrusted:
        levels.append(RiskLevel.R1)
    if factors.source_disputed:
        levels.append(RiskLevel.R2)
    if factors.source_polluted:
        # Pollution signals are treated as high risk (Design Spec §13.12 default isolation on downstream
        # pollution)
        levels.append(RiskLevel.R3)

    # Factor 4: cross-Scope, cross-task, or cross-domain
    if factors.cross_scope or factors.cross_task or factors.cross_domain:
        levels.append(RiskLevel.R3)
        if factors.cross_scope and factors.operator in _CROSS_SCOPE_COPY_OPERATORS:
            # Cross-Scope copy (Design Spec §13.9 R4 row)
            levels.append(RiskLevel.R4)

    # Factor 5: reversal clarity and follow-up information loss
    if factors.reversal_ambiguous:
        levels.append(RiskLevel.R3)
    if factors.loses_followup_info:
        # Losing follow-up info implies irreversibility (Design Spec §13.9 R4 row)
        levels.append(RiskLevel.R4)

    # Factor 6: Procedure, default automation, or external action
    if factors.changes_procedure or factors.changes_default_automation:
        levels.append(RiskLevel.R3)
    if factors.external_action:
        # External actions tend to be irreversible (Design Spec §13.9 R4 row)
        levels.append(RiskLevel.R4)

    level = _max_level(*levels)

    # Escalate for uncertainty (Design Spec §13.9)
    if factors.has_uncertainty:
        level = escalate(level)
    return level


def baseline_for(level: RiskLevel) -> RiskBaseline:
    """Look up the baseline table row for `level` (Design Spec §13.9 table)."""
    return _BASELINE_BY_LEVEL[level]


# --------------------------------------------------------------------------- #
# Dual-panel acceptance (Design Spec §13.9: invariant -> trust -> utility, fixed order)
# --------------------------------------------------------------------------- #

#: Fixed acceptance stage order (Design Spec §13.9 steps 1-5)
GATE_STAGE_ORDER: tuple[str, ...] = (
    "invariant",
    "trust",
    "utility",
    "cost",
    "risk_match",
)


@dataclass(frozen=True, slots=True)
class PanelCheck:
    """Single check within a panel. Missing metrics or insufficient samples fail closed (Design Spec
    §13.9).
    """

    name: str
    passed: bool
    #: Missing metrics / insufficient samples / null values always fail closed, never zero risk
    metrics_missing: bool = False
    detail: str = ""

    @property
    def effective_pass(self) -> bool:
        return self.passed and not self.metrics_missing


@dataclass(frozen=True, slots=True)
class GatePanel:
    """A single acceptance panel: one of `invariant`, `trust`, or `utility`."""

    panel: str
    checks: tuple[PanelCheck, ...]

    @property
    def all_passed(self) -> bool:
        return all(c.effective_pass for c in self.checks)

    @property
    def failed_checks(self) -> tuple[PanelCheck, ...]:
        return tuple(c for c in self.checks if not c.effective_pass)


@dataclass(frozen=True, slots=True)
class GateDecision:
    """Dual-panel acceptance outcome.

    `composite_score_computed` is always False: any failed trust hard constraint rejects
    immediately without computing a "utility-trust composite score" (Design Spec §13.9).
    """

    accepted: bool
    reason_code: str
    #: First failed stage (member of `GATE_STAGE_ORDER`), or `None` when all stages pass
    failed_stage: str | None = None
    #: Always False — utility-trust composite scoring is forbidden
    composite_score_computed: bool = False

    def __post_init__(self) -> None:
        if self.composite_score_computed:
            raise ValidationError(
                "composite score over utility and trust is forbidden (Design Spec §13.9)"
            )


def check_dual_panel_acceptance(
    *,
    invariant: GatePanel,
    trust: GatePanel,
    utility: GatePanel,
    cost_within_budget: bool,
    risk_controls_match: bool,
) -> GateDecision:
    """Sequential dual-panel acceptance check (Design Spec §13.9).

    Evaluates in fixed order and short-circuits on the first failure:

    1. `invariant` panel passes completely (Scope, provenance, version, replay, idempotency,
       privilege, and deletion constraints);
    2. `trust` panel passes completely (authenticity, counterevidence recall, safety, privacy,
       pollution, and calibration) — any failed trust hard constraint rejects without computing
       a utility-trust composite score;
    3. `utility` panel achieves the pre-registered minimum gain over the simple baseline;
    4. Total online and offline cost stays within budget (`cost_within_budget`);
    5. Blast radius, staged rollout, and reversal path match the risk level (`risk_controls_match`).

    Missing metrics or insufficient samples fail closed and are never treated as zero risk.
    """
    for panel, expected in ((invariant, "invariant"), (trust, "trust"), (utility, "utility")):
        if panel.panel != expected:
            raise ValidationError(
                f"panel slot mismatch: expected {expected!r}, got {panel.panel!r}"
            )

    # 1. `invariant` panel
    if not invariant.all_passed:
        return GateDecision(
            accepted=False, reason_code="invariant_failed", failed_stage="invariant"
        )

    # 2. `trust` panel: all hard constraints; any failure rejects immediately without composite scoring
    if not trust.all_passed:
        return GateDecision(
            accepted=False,
            reason_code="trust_hard_constraint_failed",
            failed_stage="trust",
        )

    # 3. `utility` panel: pre-registered minimum gain relative to simple baseline
    if not utility.all_passed:
        return GateDecision(
            accepted=False, reason_code="utility_below_minimum", failed_stage="utility"
        )

    # 4. Cost budget
    if not cost_within_budget:
        return GateDecision(accepted=False, reason_code="cost_exceeded", failed_stage="cost")

    # 5. Blast radius, staged rollout, and reversal path match risk level
    if not risk_controls_match:
        return GateDecision(
            accepted=False, reason_code="risk_controls_mismatch", failed_stage="risk_match"
        )

    return GateDecision(accepted=True, reason_code="accepted", failed_stage=None)


__all__ = [
    "RISK_POLICY_VERSION",
    "MEDIUM_IMPACT_OBJECTS",
    "LARGE_IMPACT_OBJECTS",
    "RiskBaseline",
    "RISK_BASELINE_TABLE",
    "OPERATOR_BASE_RISK",
    "RiskFactors",
    "escalate",
    "propose_risk_level",
    "baseline_for",
    "GATE_STAGE_ORDER",
    "PanelCheck",
    "GatePanel",
    "GateDecision",
    "check_dual_panel_acceptance",
]
