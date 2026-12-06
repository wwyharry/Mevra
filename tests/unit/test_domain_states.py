"""状态机测试（文档 13.6 提案状态机、11.2 核验计划状态机）。

覆盖：proposal 全迁移表合法/非法用例、committing→reversed 仅 reversal、
plan 状态机全迁移表与终态语义。
"""

from __future__ import annotations

import itertools

import pytest

from agent_memory.domain.enums import CommitKind, PlanStatus, ProposalStatus
from agent_memory.domain.errors import InvalidStateTransitionError
from agent_memory.domain.evolution_states import (
    PROPOSAL_TRANSITIONS,
    check_commit_transition,
    check_transition,
    is_terminal,
)
from agent_memory.domain.verification_states import (
    PLAN_TRANSITIONS,
    check_plan_transition,
)


class TestProposalTransitionTable:
    def test_table_covers_all_states(self) -> None:
        """迁移表覆盖全部 ProposalStatus（13.6 表格）。"""
        assert set(PROPOSAL_TRANSITIONS) == set(ProposalStatus)

    @pytest.mark.parametrize(
        ("current", "target"),
        sorted(
            (c, t)
            for c, t in itertools.product(ProposalStatus, ProposalStatus)
            if t in PROPOSAL_TRANSITIONS[c]
        ),
    )
    def test_legal_transitions(self, current: ProposalStatus, target: ProposalStatus) -> None:
        check_transition(current, target)  # 不得抛错

    @pytest.mark.parametrize(
        ("current", "target"),
        sorted(
            (c, t)
            for c, t in itertools.product(ProposalStatus, ProposalStatus)
            if t not in PROPOSAL_TRANSITIONS[c]
        ),
    )
    def test_illegal_transitions_raise(
        self, current: ProposalStatus, target: ProposalStatus
    ) -> None:
        with pytest.raises(InvalidStateTransitionError) as excinfo:
            check_transition(current, target)
        assert excinfo.value.context == {"current": current.value, "target": target.value}

    def test_spot_legal_cases(self) -> None:
        """典型合法路径（13.6 表）。"""
        check_transition(ProposalStatus.DRAFT, ProposalStatus.PROPOSED)
        check_transition(ProposalStatus.PROPOSED, ProposalStatus.VALIDATING)
        check_transition(ProposalStatus.VALIDATING, ProposalStatus.EVALUATION_PENDING)
        check_transition(ProposalStatus.EVALUATION_PENDING, ProposalStatus.EVALUATING)
        check_transition(ProposalStatus.EVALUATING, ProposalStatus.APPROVAL_PENDING)
        check_transition(ProposalStatus.APPROVAL_PENDING, ProposalStatus.APPROVED)
        check_transition(ProposalStatus.APPROVED, ProposalStatus.COMMITTING)
        check_transition(ProposalStatus.COMMITTING, ProposalStatus.ACTIVE)
        check_transition(ProposalStatus.ACTIVE, ProposalStatus.REVERSAL_PENDING)
        check_transition(ProposalStatus.REVERSAL_PENDING, ProposalStatus.COMMITTING)

    def test_spot_illegal_cases(self) -> None:
        """典型非法迁移：不能仅靠控制台按钮隐藏非法迁移（13.6）。"""
        for current, target in (
            (ProposalStatus.DRAFT, ProposalStatus.ACTIVE),
            (ProposalStatus.PROPOSED, ProposalStatus.APPROVED),
            (ProposalStatus.APPROVED, ProposalStatus.ACTIVE),
            (ProposalStatus.ACTIVE, ProposalStatus.APPROVED),
            (ProposalStatus.REJECTED, ProposalStatus.PROPOSED),
            (ProposalStatus.CANCELLED, ProposalStatus.DRAFT),
            (ProposalStatus.REVERSED, ProposalStatus.ACTIVE),
        ):
            with pytest.raises(InvalidStateTransitionError):
                check_transition(current, target)

    def test_failed_can_revalidate_but_rejected_cannot(self) -> None:
        """failed 可回 validating 或新提案；rejected 不原地重启（13.6 表）。"""
        check_transition(ProposalStatus.FAILED, ProposalStatus.VALIDATING)
        assert PROPOSAL_TRANSITIONS[ProposalStatus.REJECTED] == frozenset()
        assert PROPOSAL_TRANSITIONS[ProposalStatus.CANCELLED] == frozenset()
        assert PROPOSAL_TRANSITIONS[ProposalStatus.REVERSED] == frozenset()

    def test_terminal_states(self) -> None:
        assert is_terminal(ProposalStatus.REJECTED)
        assert is_terminal(ProposalStatus.CANCELLED)
        assert is_terminal(ProposalStatus.REVERSED)
        assert not is_terminal(ProposalStatus.ACTIVE)
        assert not is_terminal(ProposalStatus.COMMITTING)


class TestCommitTransition:
    def test_committing_to_reversed_only_reversal(self) -> None:
        """committing → reversed 只允许 commit_kind=reversal（13.6）。"""
        check_commit_transition(
            ProposalStatus.COMMITTING, ProposalStatus.REVERSED, CommitKind.REVERSAL
        )
        for kind in (CommitKind.NORMAL, CommitKind.EVOLUTION, CommitKind.DELETION):
            with pytest.raises(InvalidStateTransitionError):
                check_commit_transition(
                    ProposalStatus.COMMITTING, ProposalStatus.REVERSED, kind
                )

    def test_committing_to_active_excludes_reversal(self) -> None:
        """committing → active 只允许正常候选提交（13.6）。"""
        for kind in (CommitKind.NORMAL, CommitKind.EVOLUTION, CommitKind.DELETION):
            check_commit_transition(
                ProposalStatus.COMMITTING, ProposalStatus.ACTIVE, kind
            )
        with pytest.raises(InvalidStateTransitionError):
            check_commit_transition(
                ProposalStatus.COMMITTING, ProposalStatus.ACTIVE, CommitKind.REVERSAL
            )

    def test_committing_to_validating_baseline_conflict(self) -> None:
        """committing → validating 表示提交前基线冲突（13.6/13.7）。"""
        check_commit_transition(
            ProposalStatus.COMMITTING, ProposalStatus.VALIDATING, CommitKind.NORMAL
        )

    def test_kind_ignored_outside_committing(self) -> None:
        check_commit_transition(
            ProposalStatus.APPROVED, ProposalStatus.COMMITTING, CommitKind.REVERSAL
        )

    def test_illegal_transition_still_raises_before_kind_check(self) -> None:
        with pytest.raises(InvalidStateTransitionError):
            check_commit_transition(
                ProposalStatus.DRAFT, ProposalStatus.REVERSED, CommitKind.REVERSAL
            )


class TestPlanStateMachine:
    def test_table_covers_all_states(self) -> None:
        """迁移表覆盖全部 PlanStatus（11.2 状态图）。"""
        assert set(PLAN_TRANSITIONS) == set(PlanStatus)

    def test_legal_transitions(self) -> None:
        check_plan_transition(PlanStatus.SCHEDULED, PlanStatus.DUE)
        check_plan_transition(PlanStatus.SCHEDULED, PlanStatus.CANCELLED)
        check_plan_transition(PlanStatus.DUE, PlanStatus.SETTLING)
        check_plan_transition(PlanStatus.DUE, PlanStatus.EXPIRED)
        check_plan_transition(PlanStatus.DUE, PlanStatus.CANCELLED)
        check_plan_transition(PlanStatus.SETTLING, PlanStatus.SETTLED)
        check_plan_transition(PlanStatus.SETTLING, PlanStatus.EXPIRED)
        check_plan_transition(PlanStatus.SETTLING, PlanStatus.CANCELLED)

    @pytest.mark.parametrize(
        ("current", "target"),
        sorted(
            (c, t)
            for c, t in itertools.product(PlanStatus, PlanStatus)
            if t not in PLAN_TRANSITIONS[c]
        ),
    )
    def test_illegal_transitions_raise(self, current: PlanStatus, target: PlanStatus) -> None:
        with pytest.raises(InvalidStateTransitionError):
            check_plan_transition(current, target)

    def test_settled_blocks_further_transitions(self) -> None:
        """settled 是计划当前状态，不阻止追加纠正 Outcome，但状态不再迁移（11.2）。"""
        assert PLAN_TRANSITIONS[PlanStatus.SETTLED] == frozenset()
        with pytest.raises(InvalidStateTransitionError):
            check_plan_transition(PlanStatus.SETTLED, PlanStatus.DUE)

    def test_expired_and_cancelled_are_terminal(self) -> None:
        """expired 不等于 miss，但对状态机是终态（11.2）。"""
        assert PLAN_TRANSITIONS[PlanStatus.EXPIRED] == frozenset()
        assert PLAN_TRANSITIONS[PlanStatus.CANCELLED] == frozenset()

    def test_scheduled_cannot_settle_directly(self) -> None:
        with pytest.raises(InvalidStateTransitionError):
            check_plan_transition(PlanStatus.SCHEDULED, PlanStatus.SETTLED)
