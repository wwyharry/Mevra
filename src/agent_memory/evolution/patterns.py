"""Specialized gates for Patterns (Design Spec §13.11, §6.9; INV-021 foundation).

- Four required Pattern/PatternVersion coverage elements: `observation_coverage`,
  `claimed_coverage`, `unknown_regions`, and `exceptions`. Claimed coverage must not
  silently default to observed coverage; any extrapolation must be explicitly flagged
  (§13.11) to avoid inflating coverage;
- Counterexample handling order (§13.11): confirm directness -> exclude tool/execution
  failure -> narrow coverage with new conditions -> specialize sub-patterns -> retract
  only when the core commonality no longer holds. This preserves valid empirical knowledge
  and prevents oscillation between over-generalization and full deletion;
- Counterexamples trigger specialization first; retraction applies only when the core
  abstraction is invalidated (§13.3).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from agent_memory.domain.enums import Operator
from agent_memory.domain.errors import InvariantViolationError, ValidationError

#: Four mandatory Pattern coverage keys (Design Spec §13.11)
COVERAGE_ELEMENTS: tuple[str, ...] = (
    "observation_coverage",
    "claimed_coverage",
    "unknown_regions",
    "exceptions",
)


@dataclass(slots=True)
class PatternAcceptanceCheck:
    """Itemized Pattern acceptance gate result (Design Spec §13.11)."""

    accepted: bool
    failures: list[str] = field(default_factory=list)
    extrapolation_marked: bool = False
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class CounterexamplePlan:
    """Ordered counterexample handling plan (§13.11 four steps + retraction condition)."""

    steps: list[dict[str, Any]] = field(default_factory=list)
    recommended_operator: Operator | None = None
    core_still_valid: bool = True
    directness_confirmed: bool = False
    execution_failure_excluded: bool = False

    @property
    def order(self) -> list[str]:
        return [step["step"] for step in self.steps]


def check_pattern_acceptance(
    payload: dict[str, Any],
    *,
    counterevidence_search_done: bool = False,
    holdout_passed: bool = False,
    min_independent_groups: int = 2,
) -> PatternAcceptanceCheck:
    """Evaluate Pattern acceptance gate (§13.11); all checks must pass for `accepted=True`.

    - Non-repetitive support: independent source groups or episodes must reach the
      configured floor (sample size is a Scope policy; §13.11 avoids hardcoding a global
      "at least N experiences" constant);
    - Failure trajectories included, independent counterevidence search done, and unseen
      holdout passed;
    - All four coverage elements present; claimed coverage beyond observed must be flagged
      as extrapolated (never inflate coverage).
    """
    failures: list[str] = []
    for key in COVERAGE_ELEMENTS:
        if key not in payload:
            failures.append(f"missing_coverage_element:{key}")
    supports = list(payload.get("supports") or [])
    groups = {str(s.get("source_group_id")) for s in supports if s.get("source_group_id")}
    episodes = {str(s.get("episode_id")) for s in supports if s.get("episode_id")}
    if not supports:
        failures.append("no_support")
    elif max(len(groups), len(episodes)) < min_independent_groups:
        # Non-repetitive support (§13.11): repeating a single trajectory is not independent evidence
        failures.append("simple_repetition_suspect")
    if "failure_trajectories" not in payload:
        failures.append("failure_trajectories_not_included")
    if not counterevidence_search_done:
        failures.append("independent_counterevidence_search_missing")
    if not holdout_passed:
        failures.append("unseen_holdout_not_passed")

    extrapolation_marked = False
    claimed = dict(payload.get("claimed_coverage") or {})
    observed = dict(payload.get("observation_coverage") or {})
    if claimed and observed:
        claimed_items = {str(x) for x in claimed.get("items", []) or []}
        observed_items = {str(x) for x in observed.get("items", []) or []}
        outside = claimed_items - observed_items
        if outside and not claimed.get("extrapolated"):
            # Claimed coverage must not default to observed (§13.11): extrapolation must be explicit
            failures.append("claimed_coverage_exceeds_observed_without_extrapolation_flag")
        extrapolation_marked = bool(claimed.get("extrapolated")) and bool(outside)
    return PatternAcceptanceCheck(
        accepted=not failures,
        failures=failures,
        extrapolation_marked=extrapolation_marked,
        detail={
            "support_count": len(supports),
            "independent_groups": sorted(groups),
            "episodes": sorted(episodes),
        },
    )


def check_specialize_preconditions(
    *,
    old_claimed_coverage: dict[str, Any],
    new_claimed_coverage: dict[str, Any],
    counterexample: dict[str, Any] | None,
    preserved_observations: list[str],
) -> PatternAcceptanceCheck:
    """Check `specialize` preconditions (§13.3): counterexample within claimed coverage; valid experience
    preserved.
    """
    failures: list[str] = []
    old_items = {str(x) for x in old_claimed_coverage.get("items", []) or []}
    new_items = {str(x) for x in new_claimed_coverage.get("items", []) or []}
    if counterexample is not None:
        ce = str(counterexample.get("coverage_item", ""))
        if ce and ce not in old_items:
            failures.append("counterexample_outside_claimed_coverage")
    if not new_items < old_items and new_items != old_items:
        # Narrowing coverage: new claimed coverage must be a subset of old coverage (§13.3)
        failures.append("claimed_coverage_not_narrowed")
    if not preserved_observations:
        failures.append("valid_experiences_not_preserved")
    kept = {str(x) for x in preserved_observations}
    if kept - old_items:
        failures.append("preserved_observations_outside_original_coverage")
    return PatternAcceptanceCheck(accepted=not failures, failures=failures)


def plan_counterexample_handling(
    counterexample: dict[str, Any],
    *,
    core_valid: bool = True,
) -> CounterexamplePlan:
    """Build ordered counterexample handling plan (§13.11): directness -> exec failure -> narrow ->
    specialize -> retract.

    Returns the step-by-step plan; `recommended_operator` prefers `SPECIALIZE` and falls
    back to `RETRACT` only if the core abstraction is no longer valid.
    """
    plan = CounterexamplePlan(core_still_valid=core_valid)

    # 1. Confirm directness (direct, trusted source, and within claimed coverage)
    directness = str(counterexample.get("directness", "unresolved"))
    trusted = bool(counterexample.get("source_trusted", False))
    in_coverage = bool(counterexample.get("within_claimed_coverage", False))
    plan.directness_confirmed = directness == "direct" and trusted and in_coverage
    plan.steps.append(
        {
            "step": "confirm_directness",
            "confirmed": plan.directness_confirmed,
            "detail": {
                "directness": directness,
                "source_trusted": trusted,
                "within_claimed_coverage": in_coverage,
            },
        }
    )
    if not plan.directness_confirmed:
        plan.steps.append(
            {
                "step": "record_undecidable",
                "detail": (
                    "insufficient directness: not treated as a counterexample; "
                    "recorded as undecidable (Design Spec §13.4-7)"
                ),
            }
        )
        plan.recommended_operator = None
        return plan

    # 2. Exclude tool or execution failures
    execution_failure = bool(counterexample.get("execution_failure", False))
    plan.execution_failure_excluded = execution_failure
    plan.steps.append(
        {
            "step": "exclude_execution_failure",
            "excluded": execution_failure,
            "detail": counterexample.get("failure_detail"),
        }
    )
    if execution_failure:
        plan.steps.append(
            {
                "step": "record_execution_failure",
                "detail": "execution failure: do not narrow abstract coverage",
            }
        )
        plan.recommended_operator = None
        return plan

    # 3. Add conditions to narrow coverage (counterexamples trigger specialization first; §13.3)
    plan.steps.append(
        {
            "step": "shrink_coverage",
            "detail": (
                "add conditions to narrow claimed coverage while preserving valid "
                "experiences within observed coverage"
            ),
        }
    )
    # 4. Spawn specialized sub-patterns when multiple exception clusters exist
    clusters = int(counterexample.get("exception_clusters", 1))
    if clusters > 1:
        plan.steps.append(
            {
                "step": "spawn_specialized_sub_patterns",
                "detail": f"{clusters} exception clusters: form specialized sub-patterns",
            }
        )
    else:
        plan.steps.append(
            {"step": "append_condition_to_pattern", "detail": "isolated exception: add qualifier"}
        )

    # 5. Retract only when the core commonality no longer holds
    if core_valid:
        plan.recommended_operator = Operator.SPECIALIZE
        plan.steps.append(
            {
                "step": "keep_core",
                "detail": "core commonality still holds: do not retract (Design Spec §13.11)",
                "operator": Operator.SPECIALIZE.value,
            }
        )
    else:
        plan.recommended_operator = Operator.RETRACT
        plan.steps.append(
            {
                "step": "retract_core",
                "detail": "core commonality invalidated: retract (Design Spec §13.11 step 5)",
                "operator": Operator.RETRACT.value,
            }
        )
    return plan


def validate_pattern_payload(payload: dict[str, Any]) -> None:
    """Validate structural invariants of generalize/specialize payloads (checked at proposal and commit)."""
    for key in COVERAGE_ELEMENTS:
        if key not in payload:
            raise ValidationError(
                "all four Pattern coverage elements are required (Design Spec §13.11)",
                context={"missing": key},
            )
    claimed = dict(payload.get("claimed_coverage") or {})
    observed = dict(payload.get("observation_coverage") or {})
    claimed_items = {str(x) for x in claimed.get("items", []) or []}
    observed_items = {str(x) for x in observed.get("items", []) or []}
    if claimed_items - observed_items and not claimed.get("extrapolated"):
        raise InvariantViolationError(
            "claimed coverage exceeding observed coverage must be flagged as extrapolated "
            "(Design Spec §13.11)",
            context={"outside": sorted(claimed_items - observed_items)},
        )


__all__ = [
    "COVERAGE_ELEMENTS",
    "CounterexamplePlan",
    "PatternAcceptanceCheck",
    "check_pattern_acceptance",
    "check_specialize_preconditions",
    "plan_counterexample_handling",
    "validate_pattern_payload",
]
