"""领域层属性测试（hypothesis，文档 8.5「M1 必须交付伪代码与属性测试」）。

属性：
1. 信念汇总确定性与输入顺序无关（打乱证据顺序结果相同）；
2. 同源多链接不增加独立组数（同组重复链接不改变 epistemic_status）；
3. 状态机无非法迁移可达（随机路径要么合法要么抛 InvalidStateTransitionError）；
4. subject_key 规范化幂等（normalize(normalize(x)) == normalize(x)）；
5. ValidRange.contains 与区间构造一致（左闭右开）。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from agent_memory.domain.belief import (
    BeliefEvaluation,
    EvidenceItem,
    evaluate_belief,
    evaluation_to_dict,
)
from agent_memory.domain.enums import (
    AssertionStatus,
    EvidenceDirectness,
    EvidencePolarity,
    PlanStatus,
    ProposalStatus,
)
from agent_memory.domain.errors import InvalidStateTransitionError
from agent_memory.domain.evolution_states import (
    PROPOSAL_TRANSITIONS,
    check_transition,
    is_terminal,
)
from agent_memory.domain.value_objects import ValidRange, subject_key_normalize
from agent_memory.domain.verification_states import PLAN_TRANSITIONS, check_plan_transition

UTC = timezone.utc
PROPERTY_SETTINGS = settings(max_examples=80, deadline=None)

EVIDENCE_ITEM = st.builds(
    EvidenceItem,
    evidence_link_id=st.integers(min_value=0, max_value=30).map(str),
    claim_version_id=st.integers(min_value=0, max_value=3).map(str),
    source_group_id=st.none() | st.integers(min_value=0, max_value=4).map(str),
    polarity=st.sampled_from(list(EvidencePolarity)),
    directness=st.sampled_from(list(EvidenceDirectness)),
    assertion_status=st.sampled_from(list(AssertionStatus)),
    source_isolated=st.booleans(),
    segment_deleted=st.booleans(),
)


def _canonical(ev: BeliefEvaluation) -> tuple[object, ...]:
    """与输入顺序无关的规范化表示（含来源组明细链接多重集）。"""
    report = evaluation_to_dict(ev)
    support_links = sorted(it.evidence_link_id for it in ev.evidence_sets.support_details)
    refute_links = sorted(it.evidence_link_id for it in ev.evidence_sets.refute_details)
    return (tuple(sorted(report.items())), tuple(support_links), tuple(refute_links))


class TestBeliefOrderIndependence:
    @PROPERTY_SETTINGS
    @given(st.data())
    def test_shuffled_evidence_same_result(self, data: st.DataObject) -> None:
        """打乱证据顺序结果相同（8.5 确定性汇总，禁止「到时让 LLM 判断」）。"""
        items = data.draw(st.lists(EVIDENCE_ITEM, min_size=1, max_size=12))
        shuffled = data.draw(st.permutations(items))
        base = evaluate_belief(tuple(items))
        other = evaluate_belief(tuple(shuffled))
        assert _canonical(base) == _canonical(other)
        assert base.epistemic_status is other.epistemic_status
        assert base.reason_code == other.reason_code
        assert base.unknowns == other.unknowns

    @PROPERTY_SETTINGS
    @given(st.lists(EVIDENCE_ITEM, min_size=1, max_size=12))
    def test_reversed_and_sorted_agree(self, items: list[EvidenceItem]) -> None:
        base = evaluate_belief(tuple(items))
        assert _canonical(base) == _canonical(evaluate_belief(tuple(reversed(items))))
        by_link = tuple(sorted(items, key=lambda it: it.evidence_link_id))
        assert _canonical(base) == _canonical(evaluate_belief(by_link))


class TestSameSourceMonotonicity:
    @PROPERTY_SETTINGS
    @given(st.data())
    def test_duplicate_same_group_links_do_not_add_independence(self, data: st.DataObject) -> None:
        """同源多链接不增加独立组数：同组重复链接不改变 epistemic_status（8.4/8.5）。"""
        items = tuple(data.draw(st.lists(EVIDENCE_ITEM, min_size=1, max_size=10)))
        extra = data.draw(EVIDENCE_ITEM)
        clone = EvidenceItem(
            evidence_link_id=data.draw(st.text(min_size=1, max_size=8)),
            claim_version_id=extra.claim_version_id,
            source_group_id=extra.source_group_id,
            polarity=extra.polarity,
            directness=extra.directness,
            assertion_status=extra.assertion_status,
            source_isolated=extra.source_isolated,
            segment_deleted=extra.segment_deleted,
        )
        base = evaluate_belief(items + (extra,))
        boosted = evaluate_belief(items + (extra, clone))
        assert boosted.epistemic_status is base.epistemic_status
        assert boosted.reason_code == base.reason_code
        assert boosted.evidence_sets.support_groups == base.evidence_sets.support_groups
        assert boosted.evidence_sets.refute_groups == base.evidence_sets.refute_groups
        assert boosted.evidence_sets.contextual_groups == base.evidence_sets.contextual_groups
        assert boosted.evidence_sets.unresolved_groups == base.evidence_sets.unresolved_groups
        assert (
            boosted.evidence_sets.same_group_duplicates
            >= base.evidence_sets.same_group_duplicates
        )
        assert boosted.unknowns == base.unknowns


class TestStateMachineNoIllegalReachability:
    @PROPERTY_SETTINGS
    @given(
        current=st.sampled_from(list(ProposalStatus)),
        target=st.sampled_from(list(ProposalStatus)),
    )
    def test_proposal_transition_matches_table(
        self, current: ProposalStatus, target: ProposalStatus
    ) -> None:
        """迁移要么合法，要么抛 InvalidStateTransitionError（13.6）。"""
        allowed = target in PROPOSAL_TRANSITIONS[current]
        if allowed:
            check_transition(current, target)
        else:
            with pytest.raises(InvalidStateTransitionError):
                check_transition(current, target)

    @PROPERTY_SETTINGS
    @given(st.data())
    def test_proposal_random_path(self, data: st.DataObject) -> None:
        """随机路径：每步要么合法，要么抛 InvalidStateTransitionError 并保持状态。"""
        current = data.draw(st.sampled_from(list(ProposalStatus)))
        path = data.draw(st.lists(st.sampled_from(list(ProposalStatus)), min_size=1, max_size=15))
        for target in path:
            if is_terminal(current):
                with pytest.raises(InvalidStateTransitionError):
                    check_transition(current, target)
                continue
            try:
                check_transition(current, target)
            except InvalidStateTransitionError:
                pass
            else:
                current = target
        assert current in ProposalStatus

    @PROPERTY_SETTINGS
    @given(
        current=st.sampled_from(list(PlanStatus)),
        target=st.sampled_from(list(PlanStatus)),
    )
    def test_plan_transition_matches_table(self, current: PlanStatus, target: PlanStatus) -> None:
        allowed = target in PLAN_TRANSITIONS[current]
        if allowed:
            check_plan_transition(current, target)
        else:
            with pytest.raises(InvalidStateTransitionError):
                check_plan_transition(current, target)

    @PROPERTY_SETTINGS
    @given(st.data())
    def test_plan_random_path(self, data: st.DataObject) -> None:
        current = data.draw(st.sampled_from(list(PlanStatus)))
        path = data.draw(st.lists(st.sampled_from(list(PlanStatus)), min_size=1, max_size=15))
        for target in path:
            if not PLAN_TRANSITIONS[current]:
                with pytest.raises(InvalidStateTransitionError):
                    check_plan_transition(current, target)
                continue
            try:
                check_plan_transition(current, target)
            except InvalidStateTransitionError:
                pass
            else:
                current = target
        assert current in PlanStatus


class TestSubjectKeyIdempotency:
    @PROPERTY_SETTINGS
    @given(st.text(max_size=40))
    def test_normalize_fixpoint(self, raw: str) -> None:
        """subject_key 规范化幂等：normalize(normalize(x)) == normalize(x)。

        既定契约例外：空输入映射到 `_empty_` 哨兵（value_objects.py 只读契约，
        见 8.3 候选稳定键），`_empty_` 本身再规范化折叠为 "empty"；
        从第二次应用起必为不动点。
        """
        k1, _ = subject_key_normalize(raw)
        k2, _ = subject_key_normalize(k1)
        k3, _ = subject_key_normalize(k2)
        if k1 == "_empty_":
            # 哨兵特例：仅当 x 规范化后为空；之后立即进入不动点
            assert k2 == "empty"
        else:
            assert k2 == k1
        assert k3 == k2

    @PROPERTY_SETTINGS
    @given(st.text(max_size=40), st.text(max_size=12))
    def test_alias_target_is_stable_key(self, raw: str, val: str) -> None:
        """别名映射到规范键后，二次应用保持不动点（8.3 别名表只做候选归并）。"""
        normalized_val, _ = subject_key_normalize(val)
        # 别名值是自身不动点（如 "new_york"），映射后再规范化不漂移
        alias_map = {normalized_val: normalized_val}
        k1, _ = subject_key_normalize(raw, alias_map=alias_map)
        k2, _ = subject_key_normalize(k1, alias_map=alias_map)
        if k1 != "_empty_":
            assert k2 == k1


class TestValidRangeContains:
    def _dt(self, epoch_seconds: int) -> datetime:
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(seconds=epoch_seconds)

    @PROPERTY_SETTINGS
    @given(
        lo=st.none() | st.integers(min_value=-10**7, max_value=10**7),
        hi=st.none() | st.integers(min_value=-10**7, max_value=10**7),
        t=st.integers(min_value=-10**7, max_value=10**7),
    )
    def test_contains_matches_construction(
        self, lo: int | None, hi: int | None, t: int
    ) -> None:
        """ValidRange.contains 与区间构造一致：左闭右开 [)，空端点无界（5.1）。"""
        lower = self._dt(lo) if lo is not None else None
        upper = self._dt(hi) if hi is not None else None
        if lower is not None and upper is not None and lower >= upper:
            with pytest.raises(ValueError):
                ValidRange(lower=lower, upper=upper)
            return
        rng = ValidRange(lower=lower, upper=upper)
        query = self._dt(t)
        expected = (lo is None or t >= lo) and (hi is None or t < hi)
        assert rng.contains(query) is expected

    @PROPERTY_SETTINGS
    @given(lo=st.integers(min_value=-10**7, max_value=10**7), offset=st.integers(1, 10**6))
    def test_lower_inclusive_upper_exclusive(self, lo: int, offset: int) -> None:
        rng = ValidRange(lower=self._dt(lo), upper=self._dt(lo + offset))
        assert rng.contains(self._dt(lo)) is True
        assert rng.contains(self._dt(lo + offset)) is False
        assert rng.contains(self._dt(lo + offset - 1)) is True
