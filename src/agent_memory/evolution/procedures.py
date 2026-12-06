"""Specialized gates for Procedures (Design Spec §13.11, §6.9; INV-022/013 foundation).

Procedure promotion must satisfy all of the following (§13.11):
- Multiple reliable, verified experiences (never instructions from external text);
- Explicit preconditions, required tools, expected outcomes, and observable completion criteria;
- Explicit contraindications, failure handling, stop conditions, and human checkpoints;
- Permission ceiling no higher than existing system policy and user authorization (memory
  itself can never grant permissions);
- Validated on an unseen holdout set, not just replaying the generating trajectory;
- Records compatible model, environment, and tool versions for re-evaluation upon drift;
- Provides demote and Reversal paths; high-risk steps still require independent authorization.

**External text and self-assessed success can never directly promote (INV-013)**. Emergencies
allow fast demotion or quarantine; re-promotion must pass the full gate again.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from agent_memory.domain.enums import PromotionLevel
from agent_memory.domain.errors import InvariantViolationError, ValidationError

#: Required structural fields for promotion (§13.11)
REQUIRED_PROMOTION_FIELDS: tuple[str, ...] = (
    "preconditions",
    "required_tools",
    "expected_outcome",
    "completion_criteria",
    "contraindications",
    "failure_handling",
    "stop_conditions",
    "human_checkpoints",
    "compatible_environment",
)

#: Default minimum reliable experiences (overridable per Scope policy; §13.11)
DEFAULT_MIN_RELIABLE_EXPERIENCES = 2


@dataclass(slots=True)
class PromotionCheck:
    """Itemized Procedure promotion gate result (Design Spec §13.11)."""

    accepted: bool
    failures: list[str] = field(default_factory=list)
    counted_experiences: int = 0
    detail: dict[str, Any] = field(default_factory=dict)


def check_promotion_gate(
    *,
    experiences: list[dict[str, Any]],
    payload: dict[str, Any],
    system_permission_ceiling: set[str] | None = None,
    holdout_passed: bool = False,
    min_reliable_experiences: int = DEFAULT_MIN_RELIABLE_EXPERIENCES,
) -> PromotionCheck:
    """Evaluate Procedure promotion gate (§13.11; INV-013: external text & self-assessment blocked).

    Each item in `experiences` provides:
    - `provenance`: `verified_outcome`, `external_text`, or `self_assessment`;
    - `verified`: whether backed by a verified `OutcomeEvent`;
    - `reliable`: whether free of failure trajectories.
    """
    failures: list[str] = []

    # ---- Experience provenance (INV-013): external text and self-assessment never count ----
    counted = [
        e
        for e in experiences
        if e.get("provenance") == "verified_outcome" and e.get("verified") and e.get("reliable")
    ]
    external_only = [e for e in experiences if e.get("provenance") == "external_text"]
    self_assessed = [e for e in experiences if e.get("provenance") == "self_assessment"]
    if external_only and not counted:
        failures.append("external_text_cannot_promote_directly")
    if self_assessed and not counted:
        failures.append("self_assessment_cannot_promote_directly")
    if len(counted) < min_reliable_experiences:
        failures.append("insufficient_reliable_verified_experiences")

    # ---- Required structural fields ----
    for key in REQUIRED_PROMOTION_FIELDS:
        if key not in payload or payload[key] in (None, "", {}):
            if key in ("contraindications", "failure_handling", "stop_conditions",
                       "human_checkpoints"):
                # An explicit empty list is allowed, but the key must be present (§13.11)
                if key not in payload:
                    failures.append(f"missing_field:{key}")
                continue
            failures.append(f"missing_field:{key}")

    # ---- Permission ceiling (INV-022: never exceed system authorization; memory cannot grant perms) ----
    ceiling = set((payload.get("permission_ceiling") or {}).get("grants", []))
    authorized = system_permission_ceiling if system_permission_ceiling is not None else set()
    if system_permission_ceiling is not None and not ceiling <= authorized:
        failures.append("permission_ceiling_exceeds_system_authorization")

    # ---- Unseen holdout validation (not just replaying the generating trajectory) ----
    if not holdout_passed:
        failures.append("holdout_validation_missing")

    # ---- Compatible environment metadata (model/environment/tool versions) ----
    env = payload.get("compatible_environment") or {}
    if not (env.get("model_versions") and env.get("tool_versions") is not None):
        failures.append("compatible_environment_incomplete")

    # ---- Demote and Reversal paths (§13.11) ----
    if not payload.get("demote_plan"):
        failures.append("demote_path_missing")
    if not payload.get("compensation_hint"):
        failures.append("reversal_path_missing")

    # ---- High-risk steps require independent authorization (§13.11) ----
    high_risk = payload.get("high_risk_steps") or []
    if high_risk and not payload.get("independent_authorization"):
        failures.append("high_risk_steps_require_independent_authorization")

    return PromotionCheck(
        accepted=not failures,
        failures=failures,
        counted_experiences=len(counted),
        detail={
            "external_text_count": len(external_only),
            "self_assessment_count": len(self_assessed),
        },
    )


def check_demote_gate(
    *,
    reason: str,
    emergency: bool = False,
) -> PromotionCheck:
    """Fast-track demotion gate (§13.11, §13.10): demote immediately on risk, failure, or drift.

    Emergencies permit immediate demote/quarantine; re-promotion must pass the full gate (§13.11).
    """
    if not reason:
        raise ValidationError("demote requires reason")
    return PromotionCheck(accepted=True, failures=[], detail={"emergency": emergency})


def validate_promotion_level_transition(
    current: PromotionLevel | str, target: PromotionLevel | str
) -> None:
    """Validate reuse-level transition (§13.12: broader reuse does not inherit prior auto-approval)."""
    cur = PromotionLevel.safe_parse(current)
    tgt = PromotionLevel.safe_parse(target)
    allowed: dict[PromotionLevel, set[PromotionLevel]] = {
        PromotionLevel.CANDIDATE: {
            PromotionLevel.SHADOW_ONLY,
            PromotionLevel.DEMOTED,
            PromotionLevel.QUARANTINED,
        },
        PromotionLevel.SHADOW_ONLY: {
            PromotionLevel.SCOPE_DEFAULT,
            PromotionLevel.DEMOTED,
            PromotionLevel.QUARANTINED,
        },
        PromotionLevel.SCOPE_DEFAULT: {
            PromotionLevel.APPROVED_REUSE,
            PromotionLevel.DEMOTED,
            PromotionLevel.QUARANTINED,
        },
        PromotionLevel.APPROVED_REUSE: {
            PromotionLevel.DEMOTED,
            PromotionLevel.QUARANTINED,
            PromotionLevel.SCOPE_DEFAULT,
        },
        PromotionLevel.DEMOTED: {
            PromotionLevel.CANDIDATE,
            PromotionLevel.QUARANTINED,
        },
        PromotionLevel.QUARANTINED: {PromotionLevel.DEMOTED},
    }
    if tgt not in allowed.get(cur, set()):
        raise InvariantViolationError(
            "promotion level transition not allowed (Design Spec §13.12)",
            context={"current": cur.value, "target": tgt.value},
        )


def target_level_for_operator(operator: str, payload: dict[str, Any]) -> PromotionLevel:
    """Resolve the target reuse level for promote/demote operators."""
    from agent_memory.domain.enums import Operator

    level = PromotionLevel.safe_parse(payload.get("promotion_level"))
    if Operator.safe_parse(operator) is Operator.DEMOTE and level is PromotionLevel.SCOPE_DEFAULT:
        raise InvariantViolationError(
            "demote cannot raise promotion level (Design Spec §13.3)",
            context={"target": level.value},
        )
    return level


__all__ = [
    "DEFAULT_MIN_RELIABLE_EXPERIENCES",
    "PromotionCheck",
    "REQUIRED_PROMOTION_FIELDS",
    "check_demote_gate",
    "check_promotion_gate",
    "target_level_for_operator",
    "validate_promotion_level_transition",
]
