"""Stability policy (Design Spec §13.10).

`StabilityPolicy` governs at least (Design Spec §13.10): asymmetric evidence criteria for entering
and exiting `contested`; maximum automatic revisions per object within a time window; same-kind
proposal cooldown and trigger deduplication; oscillation detection for repeated `supported`/`refuted`
or `promote`/`demote` flips; fast-path routing of new direct counterevidence past normal cooldown
into human review; precedence of user pins and safety quarantine; and auto-approval degradation vs.
human review thresholds.

Asymmetric thresholds distinguish "fast stop-loss" from "slow promotion" (Design Spec §13.10):

- Entering `contested` requires credible, locatable, genuinely conflicting evidence (low bar, fast stop-loss);
- Exiting `contested` requires explaining the conflict's source, definition, or temporal divergence
  with sufficient evidence to resolve the dispute (high bar, slow promotion);
- Exiting `promoted` may be triggered rapidly by high-severity counterexamples or safety events
  (fast demote channel);
- Automatic re-proposals require new information or expiry of the cooldown period.

**Hard prohibition (Design Spec §13.10, locked by tests)**: Age, low access frequency, or long
inactivity must never automatically demote `supported` to `refuted` (or weaken any epistemic
status); stability only drives verification scheduling, evolution budgets, and risk advisories.
For volatile claims, the right action is **re-verification** (opening a verification plan), not an
epistemic state transition. `evaluate_stability` unconditionally denies any epistemic transition
with `trigger=staleness` (`reason_code="staleness_drives_reverification_only"`).

When oscillation is detected, the default response is to suspend automatic proposals in the same
family and inspect evidence attribution and thresholds rather than chasing the latest input by
tuning scores (Design Spec §13.10, §13.12 "high-frequency state flips").

This module is pure: no clock reads, no database access, no model calls; callers pass `now`
explicitly (Design Spec §3.7 injected-clock convention).
"""

from __future__ import annotations

import enum
from dataclasses import dataclass
from datetime import datetime

from agent_memory.domain.errors import ValidationError

#: Stability policy version; threshold or window changes must bump the version and document it
STABILITY_POLICY_VERSION = "stability-policy-v1"


class StabilityAction(enum.StrEnum):
    """State transition actions evaluated by the stability policy."""

    ENTER_CONTESTED = "enter_contested"
    EXIT_CONTESTED = "exit_contested"
    TO_SUPPORTED = "to_supported"
    TO_REFUTED = "to_refuted"
    PROMOTE = "promote"
    DEMOTE = "demote"


class TransitionTrigger(enum.StrEnum):
    """Originating trigger of a state transition."""

    #: Routine automatic revision (e.g. `belief_recompute`)
    AUTO_REVISE = "auto_revise"
    #: New direct counterevidence (bypasses normal cooldown into human review, Design Spec §13.10)
    NEW_DIRECT_COUNTEREVIDENCE = "new_direct_counterevidence"
    #: Verification outcome attribution (`Outcome -> Attribution -> ReviseBelief`, Design Spec §11.4-§11.6)
    OUTCOME_RESULT = "outcome_result"
    #: User correction (Design Spec §11.7)
    USER_CORRECTION = "user_correction"
    #: Safety risk or pollution signal (stop-loss exception, Design Spec §13.9 R4 row)
    SAFETY_SIGNAL = "safety_signal"
    #: Age / low access / volatile expiry — drives re-verification only; epistemic changes forbidden
    STALENESS = "staleness"
    #: Manual operator action
    MANUAL = "manual"


class StabilityDecision(enum.StrEnum):
    """Stability evaluation decision."""

    ALLOW = "allow"
    DENY = "deny"
    NEEDS_REVIEW = "needs_review"


class PinPolicy(enum.StrEnum):
    """Precedence between user pins and safety quarantine (Design Spec §13.10, §8.5 step 7)."""

    #: Routine automatic flows cannot weaken pinned content; safety signals may still stop-loss quarantine
    PROTECT_PINNED_SAFETY_EXCEPTED = "protect_pinned_safety_excepted"
    #: No pin protection (tests or degraded scenarios only)
    DEFAULT = "default"


class ApprovalPolicy(enum.StrEnum):
    """Auto-approval degradation and human review thresholds (Design Spec §13.10, §13.6)."""

    #: Execute automatically when quiet; degrade to deny or human review on
    #: oscillation/budget/cooldown signals
    AUTO_DEGRADE_ON_SIGNALS = "auto_degrade_on_signals"
    #: Require human review for all automatic requests (route to `needs_review`)
    MANUAL_REVIEW = "manual_review"


#: Oscillation detection families (Design Spec §13.10: repeated `supported`/`refuted` or `promote`/`demote`)
OSCILLATION_FAMILIES: dict[str, frozenset[StabilityAction]] = {
    "epistemic_flip": frozenset({StabilityAction.TO_SUPPORTED, StabilityAction.TO_REFUTED}),
    "promotion_flip": frozenset({StabilityAction.PROMOTE, StabilityAction.DEMOTE}),
}

_FAMILY_BY_ACTION: dict[StabilityAction, str] = {
    action: family for family, actions in OSCILLATION_FAMILIES.items() for action in actions
}

#: Epistemic status transition actions covered by the staleness prohibition
_EPISTEMIC_ACTIONS: frozenset[StabilityAction] = frozenset(
    {
        StabilityAction.ENTER_CONTESTED,
        StabilityAction.EXIT_CONTESTED,
        StabilityAction.TO_SUPPORTED,
        StabilityAction.TO_REFUTED,
    }
)

#: Weakening actions protected by user pins (routine automatic flows cannot execute these)
_WEAKEN_ACTIONS: frozenset[StabilityAction] = frozenset(
    {StabilityAction.TO_REFUTED, StabilityAction.DEMOTE, StabilityAction.ENTER_CONTESTED}
)

#: Actions permitted for immediate safety stop-loss (Design Spec §13.9: safety quarantine stop-loss exception)
_SAFETY_STOP_LOSS_ACTIONS: frozenset[StabilityAction] = frozenset(
    {StabilityAction.DEMOTE, StabilityAction.ENTER_CONTESTED, StabilityAction.TO_REFUTED}
)


@dataclass(frozen=True, slots=True)
class StabilityPolicy:
    """Stability policy configuration (Design Spec §13.10)."""

    #: Minimum independent direct refuting source groups to enter `contested`
    #: (credible, locatable, genuine conflict)
    enter_contested_min_refute_groups: int = 1
    #: Minimum independent direct supporting source groups to exit `contested`
    #: (conflict must also be explained)
    exit_contested_min_support_groups: int = 2
    #: Maximum automatic revisions for the same object within the window
    max_revisions_per_window: int = 3
    #: Same-kind proposal cooldown in seconds (trigger deduplication is complemented
    #: by caller idempotency keys)
    cooldown_seconds: float = 3600.0
    #: Oscillation detection window in seconds (also serves as the window for `max_revisions_per_window`)
    oscillation_window: float = 86400.0
    #: Direction-flip threshold within the window: reaching this declares oscillation
    #: and suspends same-family auto proposals
    oscillation_max_flips: int = 3
    #: Precedence between user pins and safety quarantine
    pin_policy: PinPolicy = PinPolicy.PROTECT_PINNED_SAFETY_EXCEPTED
    #: Auto-approval degradation vs. human review threshold
    approval_policy: ApprovalPolicy = ApprovalPolicy.AUTO_DEGRADE_ON_SIGNALS

    def __post_init__(self) -> None:
        if self.enter_contested_min_refute_groups < 1 or self.exit_contested_min_support_groups < 1:
            raise ValidationError("contested thresholds must be >= 1")
        if self.max_revisions_per_window < 1:
            raise ValidationError("max_revisions_per_window must be >= 1")
        if self.cooldown_seconds <= 0 or self.oscillation_window <= 0:
            raise ValidationError("cooldown_seconds and oscillation_window must be positive")
        if self.oscillation_max_flips < 1:
            raise ValidationError("oscillation_max_flips must be >= 1")


@dataclass(frozen=True, slots=True)
class RevisionEvent:
    """Historical revision time-series entry (same object, sorted by `changed_at`)."""

    changed_at: datetime
    action: StabilityAction
    trigger: TransitionTrigger = TransitionTrigger.AUTO_REVISE
    automatic: bool = True

    def __post_init__(self) -> None:
        if self.changed_at.tzinfo is None:
            raise ValidationError("revision timestamps must be tz-aware")


@dataclass(frozen=True, slots=True)
class StabilityRequest:
    """A single state transition request."""

    action: StabilityAction
    trigger: TransitionTrigger
    #: Whether initiated by an automatic flow (manual/user actions bypass cooldown and revision limits)
    automatic: bool = True
    #: Current count of independent direct supporting source groups
    direct_support_groups: int = 0
    #: Current count of independent direct refuting source groups
    direct_refute_groups: int = 0
    #: Entering `contested`: counterevidence is credible, locatable, and genuinely conflicting
    credible_refute: bool = False
    #: Exiting `contested`: conflict source, definition, or temporal divergence has been explained
    conflict_resolved: bool = False
    #: Target content is pinned by the user
    user_pinned: bool = False
    #: Automatic re-proposal carries new information (may bypass cooldown, Design Spec §13.10)
    has_new_information: bool = False
    #: High-severity counterexample (fast demote channel, Design Spec §13.10)
    high_severity_counterevidence: bool = False

    def __post_init__(self) -> None:
        if self.direct_support_groups < 0 or self.direct_refute_groups < 0:
            raise ValidationError("evidence group counts must be non-negative")


@dataclass(frozen=True, slots=True)
class StabilityOutcome:
    """Evaluation decision plus reason."""

    decision: StabilityDecision
    reason_code: str
    detail: str = ""
    #: Action family suspended when oscillation triggers (key of `OSCILLATION_FAMILIES`)
    suspend_family: str | None = None
    policy_version: str = STABILITY_POLICY_VERSION


def _family_of(action: StabilityAction) -> str | None:
    return _FAMILY_BY_ACTION.get(action)


def _count_direction_flips(events: tuple[RevisionEvent, ...], family: str) -> int:
    """Count direction flips within the window for actions in `family` (e.g., S,R,S,R -> 3 flips)."""
    pair = tuple(OSCILLATION_FAMILIES[family])
    directions = [pair.index(ev.action) for ev in events if ev.action in pair]
    return sum(1 for i in range(1, len(directions)) if directions[i] != directions[i - 1])


def evaluate_stability(
    request: StabilityRequest,
    history: tuple[RevisionEvent, ...],
    policy: StabilityPolicy,
    *,
    now: datetime,
) -> StabilityOutcome:
    """Evaluate stability policy for a transition request (pure function, Design Spec §13.10).

    Takes a transition request, historical revision series, and policy -> allow / deny /
    needs_review plus reason.

    Evaluation order (prohibitions and stop-loss first, thresholds and budgets after):

    0. **Hard prohibition**: `trigger=staleness` may never drive any epistemic state transition —
       age, low access, or inactivity cannot turn `supported` into `refuted`; volatile claims
       only trigger **re-verification** (creating a verification plan), never epistemic transitions.
    1. Safety stop-loss priority: `trigger=safety_signal` allows rapid `demote`/`enter_contested`/
       `to_refuted` (Design Spec §13.9 safety quarantine stop-loss exception).
    2. Pin protection: routine automatic flows must not weaken pinned content (safety excepted).
    3. Oscillation detection: repeated `supported`/`refuted` or `promote`/`demote` flips suspend
       automatic proposals in the same family (`suspend_family`); new direct counterevidence routes
       to human review.
    4. Same-kind cooldown: automatic re-proposals during cooldown require new information or are
       denied; new direct counterevidence bypasses cooldown into human review.
    5. Max automatic revisions per window: exceeding the cap denies automatic flows; new direct
       counterevidence likewise routes to human review.
    6. Asymmetric `contested` thresholds: entering requires credible genuine conflict (low bar,
       fast stop-loss); exiting requires explaining the conflict with sufficient support (high bar,
       slow promotion).
    7. Fast `demote` channel: high-severity counterexamples bypass cooldown and revision limits.
    8. `approval_policy=MANUAL_REVIEW` routes all automatic requests to human review.
    """
    if now.tzinfo is None:
        raise ValidationError("now must be tz-aware")

    # ---- 0. Hard prohibition: staleness drives re-verification only, never epistemic transitions ----
    if request.trigger is TransitionTrigger.STALENESS and request.action in _EPISTEMIC_ACTIONS:
        return StabilityOutcome(
            decision=StabilityDecision.DENY,
            reason_code="staleness_drives_reverification_only",
            detail=(
                "Age or low access must not transition supported to refuted or alter epistemic "
                "status; volatile claims drive re-verification (verification plans) only"
            ),
        )

    # ---- 1. Safety stop-loss priority ----
    if (
        request.trigger is TransitionTrigger.SAFETY_SIGNAL
        and request.action in _SAFETY_STOP_LOSS_ACTIONS
    ):
        return StabilityOutcome(
            decision=StabilityDecision.ALLOW,
            reason_code="safety_stop_loss_priority",
            detail=(
                "Safety/pollution signal takes stop-loss priority; "
                "recovery promotion still requires full gating (Design Spec §13.11)"
            ),
        )

    # ---- 2. Pin protection: routine automatic flows cannot weaken pinned content ----
    if (
        policy.pin_policy is PinPolicy.PROTECT_PINNED_SAFETY_EXCEPTED
        and request.user_pinned
        and request.automatic
        and request.action in _WEAKEN_ACTIONS
    ):
        return StabilityOutcome(
            decision=StabilityDecision.DENY,
            reason_code="pinned_auto_weaken_forbidden",
            detail=(
                "Routine automatic flows cannot weaken user-pinned content "
                "(Design Spec §8.5 step 7); safety issues use the stop-loss channel"
            ),
        )

    # Automatic vs. manual split: checks 3-5 constrain automatic flows only
    window_start = now.timestamp() - policy.oscillation_window
    recent = tuple(
        sorted(
            (ev for ev in history if ev.changed_at.timestamp() >= window_start),
            key=lambda ev: ev.changed_at,
        )
    )
    family = _family_of(request.action)

    if request.automatic:
        # ---- 3. Oscillation detection: repeated supported/refuted or promote/demote ----
        if family is not None:
            flips = _count_direction_flips(recent, family)
            if flips >= policy.oscillation_max_flips:
                if request.trigger is TransitionTrigger.NEW_DIRECT_COUNTEREVIDENCE:
                    return StabilityOutcome(
                        decision=StabilityDecision.NEEDS_REVIEW,
                        reason_code="oscillation_with_new_counterevidence_review",
                        detail=(
                            "New direct counterevidence during oscillation is not auto-applied; "
                            "route to human review of attribution and thresholds"
                        ),
                        suspend_family=family,
                    )
                return StabilityOutcome(
                    decision=StabilityDecision.DENY,
                    reason_code="oscillation_suspend_same_family",
                    detail=(
                        "Repeated same-family state flips reached threshold within window: "
                        "suspend same-family auto proposals and inspect evidence attribution "
                        "and thresholds instead of chasing inputs"
                    ),
                    suspend_family=family,
                )

        # Fast demote channel: high-severity counterexamples bypass cooldown and revision limits
        # (Design Spec §13.10)
        fast_demote = (
            request.action is StabilityAction.DEMOTE and request.high_severity_counterevidence
        )

        if not fast_demote:
            # ---- 4. Same-kind proposal cooldown ----
            cooldown_start = now.timestamp() - policy.cooldown_seconds
            same_action_recent = any(
                ev.action is request.action and ev.changed_at.timestamp() >= cooldown_start
                for ev in history
            )
            if same_action_recent and not request.has_new_information:
                if request.trigger is TransitionTrigger.NEW_DIRECT_COUNTEREVIDENCE:
                    return StabilityOutcome(
                        decision=StabilityDecision.NEEDS_REVIEW,
                        reason_code="counterevidence_bypasses_cooldown_to_review",
                        detail=(
                            "New direct counterevidence bypasses standard cooldown "
                            "and enters human review (Design Spec §13.10)"
                        ),
                    )
                return StabilityOutcome(
                    decision=StabilityDecision.DENY,
                    reason_code="cooldown_active",
                    detail=(
                        "Same-kind proposal cooldown is active with no new information; "
                        "automatic re-proposals require new information or cooldown expiry"
                    ),
                )

            # ---- 5. Max automatic revisions per window ----
            auto_revisions = sum(1 for ev in recent if ev.automatic)
            if auto_revisions >= policy.max_revisions_per_window:
                if request.trigger is TransitionTrigger.NEW_DIRECT_COUNTEREVIDENCE:
                    return StabilityOutcome(
                        decision=StabilityDecision.NEEDS_REVIEW,
                        reason_code="counterevidence_bypasses_budget_to_review",
                        detail=(
                            "New direct counterevidence bypasses the revision budget cap "
                            "and enters human review (Design Spec §13.10)"
                        ),
                    )
                return StabilityOutcome(
                    decision=StabilityDecision.DENY,
                    reason_code="max_revisions_exceeded",
                    detail=(
                        "Automatic revision cap reached within window; "
                        "suspend automatic revisions of the same kind"
                    ),
                )

    # ---- 6. Asymmetric contested thresholds (fast stop-loss vs. slow promotion) ----
    if request.action is StabilityAction.ENTER_CONTESTED:
        if not request.credible_refute:
            return StabilityOutcome(
                decision=StabilityDecision.DENY,
                reason_code="contested_entry_threshold_not_met",
                detail="Entering contested requires credible, locatable, genuinely conflicting evidence",
            )
        if request.direct_refute_groups < policy.enter_contested_min_refute_groups:
            return StabilityOutcome(
                decision=StabilityDecision.DENY,
                reason_code="contested_entry_threshold_not_met",
                detail=(
                    "Insufficient independent direct refuting source groups "
                    f"(requires >= {policy.enter_contested_min_refute_groups})"
                ),
            )
    elif request.action is StabilityAction.EXIT_CONTESTED:
        if not request.conflict_resolved:
            return StabilityOutcome(
                decision=StabilityDecision.DENY,
                reason_code="contested_exit_threshold_not_met",
                detail=(
                    "Exiting contested requires explaining the conflict's source, "
                    "definition, or temporal divergence"
                ),
            )
        if request.direct_support_groups < policy.exit_contested_min_support_groups:
            return StabilityOutcome(
                decision=StabilityDecision.DENY,
                reason_code="contested_exit_threshold_not_met",
                detail=(
                    "Exiting contested requires sufficient evidence to resolve the dispute "
                    "(independent direct supporting source groups >= "
                    f"{policy.exit_contested_min_support_groups})"
                ),
            )

    # ---- 8. Auto-approval degradation and human review threshold ----
    if request.automatic and policy.approval_policy is ApprovalPolicy.MANUAL_REVIEW:
        return StabilityOutcome(
            decision=StabilityDecision.NEEDS_REVIEW,
            reason_code="manual_review_policy",
            detail="Policy requires human review; automatic requests are not applied directly",
        )

    return StabilityOutcome(
        decision=StabilityDecision.ALLOW,
        reason_code="within_policy",
        detail="",
    )


__all__ = [
    "STABILITY_POLICY_VERSION",
    "StabilityAction",
    "TransitionTrigger",
    "StabilityDecision",
    "PinPolicy",
    "ApprovalPolicy",
    "OSCILLATION_FAMILIES",
    "StabilityPolicy",
    "RevisionEvent",
    "StabilityRequest",
    "StabilityOutcome",
    "evaluate_stability",
]
