"""Stability policy tests (Design Spec §13.10).

Covers: asymmetric `contested` thresholds (fast stop-loss / slow promotion), cooldown and max
automatic revisions per window, oscillation detection (`supported`/`refuted` and `promote`/`demote`),
new direct counterevidence bypassing cooldown into human review, pin protection and safety
stop-loss priority, hard staleness prohibition (age/low access must not demote `supported` to
`refuted`; volatile claims drive re-verification only), and human review thresholds.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from agent_memory.domain.errors import ValidationError
from agent_memory.domain.stability import (
    OSCILLATION_FAMILIES,
    STABILITY_POLICY_VERSION,
    ApprovalPolicy,
    PinPolicy,
    RevisionEvent,
    StabilityAction,
    StabilityDecision,
    StabilityOutcome,
    StabilityPolicy,
    StabilityRequest,
    TransitionTrigger,
    evaluate_stability,
)

UTC = timezone.utc
NOW = datetime(2026, 11, 28, 12, 0, 0, tzinfo=UTC)


def _ago(seconds: float) -> datetime:
    return NOW - timedelta(seconds=seconds)


def _event(
    action: StabilityAction,
    seconds_ago: float,
    *,
    trigger: TransitionTrigger = TransitionTrigger.AUTO_REVISE,
    automatic: bool = True,
) -> RevisionEvent:
    return RevisionEvent(
        changed_at=_ago(seconds_ago), action=action, trigger=trigger, automatic=automatic
    )


def _evaluate(
    request: StabilityRequest,
    history: tuple[RevisionEvent, ...] = (),
    policy: StabilityPolicy | None = None,
) -> StabilityOutcome:
    return evaluate_stability(
        request, history, policy or StabilityPolicy(), now=NOW
    )


class TestStalenessProhibition:
    """Hard prohibition: age or low access must not demote `supported` to `refuted` (Design Spec §13.10)."""

    @pytest.mark.parametrize(
        "action",
        [
            StabilityAction.TO_REFUTED,
            StabilityAction.TO_SUPPORTED,
            StabilityAction.ENTER_CONTESTED,
            StabilityAction.EXIT_CONTESTED,
        ],
    )
    def test_staleness_must_not_change_epistemic_state(self, action: StabilityAction) -> None:
        out = _evaluate(
            StabilityRequest(action=action, trigger=TransitionTrigger.STALENESS),
        )
        assert out.decision is StabilityDecision.DENY
        assert out.reason_code == "staleness_drives_reverification_only"
        assert "re-verification" in out.detail

    def test_supported_to_refuted_by_staleness_denied(self) -> None:
        """Dedicated guard: `supported -> refuted` must never be triggered by staleness."""
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_REFUTED,
                trigger=TransitionTrigger.STALENESS,
            ),
        )
        assert out.decision is StabilityDecision.DENY

    def test_staleness_does_not_block_non_epistemic_actions(self) -> None:
        """Volatile claims drive re-verification only: non-epistemic actions (e.g. `promote`) are outside
        this prohibition.
        """
        out = _evaluate(
            StabilityRequest(action=StabilityAction.PROMOTE, trigger=TransitionTrigger.STALENESS),
        )
        assert out.decision is StabilityDecision.ALLOW


class TestSafetyAndPinned:
    def test_safety_signal_stop_loss_allows(self) -> None:
        """Safety quarantine is allowed as a stop-loss exception (Design Spec §13.9 / §13.10)."""
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.DEMOTE,
                trigger=TransitionTrigger.SAFETY_SIGNAL,
            ),
        )
        assert out.decision is StabilityDecision.ALLOW
        assert out.reason_code == "safety_stop_loss_priority"

    def test_safety_signal_allows_contested_entry(self) -> None:
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.ENTER_CONTESTED,
                trigger=TransitionTrigger.SAFETY_SIGNAL,
            ),
        )
        assert out.decision is StabilityDecision.ALLOW

    @pytest.mark.parametrize(
        "action",
        [
            StabilityAction.TO_REFUTED,
            StabilityAction.DEMOTE,
            StabilityAction.ENTER_CONTESTED,
        ],
    )
    def test_pinned_auto_weaken_forbidden(self, action: StabilityAction) -> None:
        """Routine automatic flows must not weaken pinned content (Design Spec §8.5 step 7, §13.10)."""
        out = _evaluate(
            StabilityRequest(
                action=action,
                trigger=TransitionTrigger.AUTO_REVISE,
                user_pinned=True,
            ),
        )
        assert out.decision is StabilityDecision.DENY
        assert out.reason_code == "pinned_auto_weaken_forbidden"

    def test_pinned_safety_exception(self) -> None:
        """Safety issues may still quarantine/demote as stop-loss (Design Spec §8.5 step 7)."""
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.DEMOTE,
                trigger=TransitionTrigger.SAFETY_SIGNAL,
                user_pinned=True,
            ),
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_pinned_auto_strengthen_allowed(self) -> None:
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
                user_pinned=True,
            ),
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_pinned_manual_weaken_allowed(self) -> None:
        """Direct user actions are not restricted by automatic pin protection."""
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_REFUTED,
                trigger=TransitionTrigger.USER_CORRECTION,
                user_pinned=True,
                automatic=False,
            ),
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_pin_policy_default_disables_protection(self) -> None:
        policy = StabilityPolicy(pin_policy=PinPolicy.DEFAULT)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_REFUTED,
                trigger=TransitionTrigger.AUTO_REVISE,
                user_pinned=True,
            ),
            policy=policy,
        )
        assert out.decision is StabilityDecision.ALLOW


class TestContestedAsymmetricThresholds:
    def test_enter_contested_needs_credible_refute(self) -> None:
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.ENTER_CONTESTED,
                trigger=TransitionTrigger.NEW_DIRECT_COUNTEREVIDENCE,
                credible_refute=False,
                direct_refute_groups=1,
            ),
        )
        assert out.decision is StabilityDecision.DENY
        assert out.reason_code == "contested_entry_threshold_not_met"

    def test_enter_contested_needs_min_groups(self) -> None:
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.ENTER_CONTESTED,
                trigger=TransitionTrigger.NEW_DIRECT_COUNTEREVIDENCE,
                credible_refute=True,
                direct_refute_groups=0,
            ),
        )
        assert out.decision is StabilityDecision.DENY

    def test_enter_contested_low_threshold_fast_stop_loss(self) -> None:
        """Fast stop-loss: a single credible direct refutation group suffices to enter `contested`."""
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.ENTER_CONTESTED,
                trigger=TransitionTrigger.NEW_DIRECT_COUNTEREVIDENCE,
                credible_refute=True,
                direct_refute_groups=1,
            ),
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_exit_contested_needs_conflict_resolution(self) -> None:
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.EXIT_CONTESTED,
                trigger=TransitionTrigger.AUTO_REVISE,
                conflict_resolved=False,
                direct_support_groups=3,
            ),
        )
        assert out.decision is StabilityDecision.DENY
        assert out.reason_code == "contested_exit_threshold_not_met"

    def test_exit_contested_needs_more_support_than_entry(self) -> None:
        """Asymmetric threshold: exiting `contested` requires >= 2 independent supporting groups
        (default), higher than entry.
        """
        policy = StabilityPolicy()
        assert policy.enter_contested_min_refute_groups == 1
        assert policy.exit_contested_min_support_groups == 2
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.EXIT_CONTESTED,
                trigger=TransitionTrigger.AUTO_REVISE,
                conflict_resolved=True,
                direct_support_groups=1,
            ),
        )
        assert out.decision is StabilityDecision.DENY
        out2 = _evaluate(
            StabilityRequest(
                action=StabilityAction.EXIT_CONTESTED,
                trigger=TransitionTrigger.AUTO_REVISE,
                conflict_resolved=True,
                direct_support_groups=2,
            ),
        )
        assert out2.decision is StabilityDecision.ALLOW


class TestCooldownAndBudget:
    def test_cooldown_blocks_auto_reproposal(self) -> None:
        """Same-kind proposal cooldown: automatic re-proposals require new information or cooldown expiry
        (Design Spec §13.10).
        """
        history = (_event(StabilityAction.TO_SUPPORTED, 60),)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
            ),
            history,
        )
        assert out.decision is StabilityDecision.DENY
        assert out.reason_code == "cooldown_active"

    def test_new_information_bypasses_cooldown(self) -> None:
        history = (_event(StabilityAction.TO_SUPPORTED, 60),)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
                has_new_information=True,
            ),
            history,
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_cooldown_expired(self) -> None:
        history = (_event(StabilityAction.TO_SUPPORTED, 4000),)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
            ),
            history,
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_manual_request_ignores_cooldown(self) -> None:
        history = (_event(StabilityAction.TO_SUPPORTED, 60),)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.MANUAL,
                automatic=False,
            ),
            history,
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_counterevidence_bypasses_cooldown_to_review(self) -> None:
        """New direct counterevidence bypasses standard cooldown into human review (Design Spec §13.10)."""
        history = (_event(StabilityAction.TO_REFUTED, 60),)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_REFUTED,
                trigger=TransitionTrigger.NEW_DIRECT_COUNTEREVIDENCE,
            ),
            history,
        )
        assert out.decision is StabilityDecision.NEEDS_REVIEW
        assert out.reason_code == "counterevidence_bypasses_cooldown_to_review"

    def test_max_revisions_per_window(self) -> None:
        """Maximum automatic revisions per object within a window (Design Spec §13.10)."""
        history = (
            _event(StabilityAction.PROMOTE, 100),
            _event(StabilityAction.PROMOTE, 200),
            _event(StabilityAction.PROMOTE, 300),
        )
        policy = StabilityPolicy(cooldown_seconds=10.0, max_revisions_per_window=3)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
            ),
            history,
            policy,
        )
        assert out.decision is StabilityDecision.DENY
        assert out.reason_code == "max_revisions_exceeded"

    def test_counterevidence_bypasses_budget_to_review(self) -> None:
        history = (
            _event(StabilityAction.PROMOTE, 100),
            _event(StabilityAction.PROMOTE, 200),
            _event(StabilityAction.PROMOTE, 300),
        )
        policy = StabilityPolicy(cooldown_seconds=10.0, max_revisions_per_window=3)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.NEW_DIRECT_COUNTEREVIDENCE,
            ),
            history,
            policy,
        )
        assert out.decision is StabilityDecision.NEEDS_REVIEW
        assert out.reason_code == "counterevidence_bypasses_budget_to_review"

    def test_manual_request_ignores_budget(self) -> None:
        history = (
            _event(StabilityAction.PROMOTE, 100),
            _event(StabilityAction.PROMOTE, 200),
            _event(StabilityAction.PROMOTE, 300),
        )
        policy = StabilityPolicy(cooldown_seconds=10.0, max_revisions_per_window=3)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.MANUAL,
                automatic=False,
            ),
            history,
            policy,
        )
        assert out.decision is StabilityDecision.ALLOW


class TestOscillationDetection:
    def test_supported_refuted_oscillation_suspends(self) -> None:
        """Repeated `supported`/`refuted` flips suspend automatic proposals in the same family (Design
        Spec §13.10).
        """
        history = (
            _event(StabilityAction.TO_SUPPORTED, 400),
            _event(StabilityAction.TO_REFUTED, 300),
            _event(StabilityAction.TO_SUPPORTED, 200),
            _event(StabilityAction.TO_REFUTED, 100),
        )
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
            ),
            history,
        )
        assert out.decision is StabilityDecision.DENY
        assert out.reason_code == "oscillation_suspend_same_family"
        assert out.suspend_family == "epistemic_flip"

    def test_promote_demote_oscillation_suspends(self) -> None:
        history = (
            _event(StabilityAction.PROMOTE, 400),
            _event(StabilityAction.DEMOTE, 300),
            _event(StabilityAction.PROMOTE, 200),
            _event(StabilityAction.DEMOTE, 100),
        )
        out = _evaluate(
            StabilityRequest(action=StabilityAction.PROMOTE, trigger=TransitionTrigger.AUTO_REVISE),
            history,
        )
        assert out.decision is StabilityDecision.DENY
        assert out.suspend_family == "promotion_flip"

    def test_no_oscillation_below_threshold(self) -> None:
        # `to_supported` outside cooldown, `to_refuted` inside cooldown: only one flip, below oscillation
        # threshold
        history = (
            _event(StabilityAction.TO_SUPPORTED, 4000),
            _event(StabilityAction.TO_REFUTED, 100),
        )
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
            ),
            history,
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_oscillation_ignores_events_outside_window(self) -> None:
        history = (
            _event(StabilityAction.TO_SUPPORTED, 200000),
            _event(StabilityAction.TO_REFUTED, 150000),
            _event(StabilityAction.TO_SUPPORTED, 100000),
            _event(StabilityAction.TO_REFUTED, 90000),
        )
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
            ),
            history,
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_oscillation_with_new_counterevidence_goes_to_review(self) -> None:
        """New direct counterevidence during oscillation is not auto-applied; routes to human review."""
        history = (
            _event(StabilityAction.TO_SUPPORTED, 400),
            _event(StabilityAction.TO_REFUTED, 300),
            _event(StabilityAction.TO_SUPPORTED, 200),
            _event(StabilityAction.TO_REFUTED, 100),
        )
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_REFUTED,
                trigger=TransitionTrigger.NEW_DIRECT_COUNTEREVIDENCE,
            ),
            history,
        )
        assert out.decision is StabilityDecision.NEEDS_REVIEW
        assert out.reason_code == "oscillation_with_new_counterevidence_review"
        assert out.suspend_family == "epistemic_flip"

    def test_manual_request_bypasses_oscillation_suspension(self) -> None:
        """Suspension applies to same-family automatic proposals only; manual actions remain allowed."""
        history = (
            _event(StabilityAction.TO_SUPPORTED, 400),
            _event(StabilityAction.TO_REFUTED, 300),
            _event(StabilityAction.TO_SUPPORTED, 200),
            _event(StabilityAction.TO_REFUTED, 100),
        )
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.MANUAL,
                automatic=False,
            ),
            history,
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_families_are_disjoint(self) -> None:
        assert OSCILLATION_FAMILIES["epistemic_flip"] == frozenset(
            {StabilityAction.TO_SUPPORTED, StabilityAction.TO_REFUTED}
        )
        assert OSCILLATION_FAMILIES["promotion_flip"] == frozenset(
            {StabilityAction.PROMOTE, StabilityAction.DEMOTE}
        )


class TestFastDemoteAndApprovalPolicy:
    def test_high_severity_demote_bypasses_cooldown(self) -> None:
        """Exiting `promoted` can be triggered rapidly by high-severity counterexamples (Design Spec
        §13.10).
        """
        history = (_event(StabilityAction.DEMOTE, 60),)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.DEMOTE,
                trigger=TransitionTrigger.OUTCOME_RESULT,
                high_severity_counterevidence=True,
            ),
            history,
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_high_severity_demote_bypasses_budget(self) -> None:
        history = (
            _event(StabilityAction.PROMOTE, 100),
            _event(StabilityAction.PROMOTE, 200),
            _event(StabilityAction.PROMOTE, 300),
        )
        policy = StabilityPolicy(cooldown_seconds=10.0, max_revisions_per_window=3)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.DEMOTE,
                trigger=TransitionTrigger.OUTCOME_RESULT,
                high_severity_counterevidence=True,
            ),
            history,
            policy,
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_normal_demote_respects_cooldown(self) -> None:
        history = (_event(StabilityAction.DEMOTE, 60),)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.DEMOTE,
                trigger=TransitionTrigger.AUTO_REVISE,
            ),
            history,
        )
        assert out.decision is StabilityDecision.DENY
        assert out.reason_code == "cooldown_active"

    def test_manual_review_policy_downgrades_auto(self) -> None:
        """Auto-approval degradation: `MANUAL_REVIEW` routes all automatic requests to human review
        (Design Spec §13.10).
        """
        policy = StabilityPolicy(approval_policy=ApprovalPolicy.MANUAL_REVIEW)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
            ),
            policy=policy,
        )
        assert out.decision is StabilityDecision.NEEDS_REVIEW
        assert out.reason_code == "manual_review_policy"

    def test_manual_review_policy_keeps_prohibition_first(self) -> None:
        """Prohibition takes precedence over review routing: staleness weakening is still denied outright."""
        policy = StabilityPolicy(approval_policy=ApprovalPolicy.MANUAL_REVIEW)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_REFUTED,
                trigger=TransitionTrigger.STALENESS,
            ),
            policy=policy,
        )
        assert out.decision is StabilityDecision.DENY
        assert out.reason_code == "staleness_drives_reverification_only"

    def test_manual_review_policy_keeps_safety_stop_loss(self) -> None:
        policy = StabilityPolicy(approval_policy=ApprovalPolicy.MANUAL_REVIEW)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.DEMOTE,
                trigger=TransitionTrigger.SAFETY_SIGNAL,
            ),
            policy=policy,
        )
        assert out.decision is StabilityDecision.ALLOW

    def test_manual_review_policy_ignores_manual_requests(self) -> None:
        policy = StabilityPolicy(approval_policy=ApprovalPolicy.MANUAL_REVIEW)
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.MANUAL,
                automatic=False,
            ),
            policy=policy,
        )
        assert out.decision is StabilityDecision.ALLOW


class TestContractSurface:
    def test_policy_defaults_asymmetric(self) -> None:
        policy = StabilityPolicy()
        assert policy.enter_contested_min_refute_groups < policy.exit_contested_min_support_groups
        assert policy.pin_policy is PinPolicy.PROTECT_PINNED_SAFETY_EXCEPTED
        assert policy.approval_policy is ApprovalPolicy.AUTO_DEGRADE_ON_SIGNALS

    def test_policy_version_carried(self) -> None:
        out = _evaluate(
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
            ),
        )
        assert out.policy_version == STABILITY_POLICY_VERSION

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"enter_contested_min_refute_groups": 0},
            {"exit_contested_min_support_groups": 0},
            {"max_revisions_per_window": 0},
            {"cooldown_seconds": 0},
            {"oscillation_window": -1},
            {"oscillation_max_flips": 0},
        ],
    )
    def test_invalid_policy_rejected(self, kwargs: dict[str, object]) -> None:
        with pytest.raises(ValidationError):
            StabilityPolicy(**kwargs)

    def test_naive_timestamps_rejected(self) -> None:
        with pytest.raises(ValidationError):
            RevisionEvent(
                changed_at=datetime(2026, 11, 28, 12, 0, 0),
                action=StabilityAction.TO_SUPPORTED,
            )
        with pytest.raises(ValidationError):
            evaluate_stability(
                StabilityRequest(
                    action=StabilityAction.TO_SUPPORTED, trigger=TransitionTrigger.AUTO_REVISE
                ),
                (),
                StabilityPolicy(),
                now=datetime(2026, 11, 28, 12, 0, 0),
            )

    def test_negative_group_counts_rejected(self) -> None:
        with pytest.raises(ValidationError):
            StabilityRequest(
                action=StabilityAction.TO_SUPPORTED,
                trigger=TransitionTrigger.AUTO_REVISE,
                direct_support_groups=-1,
            )
