"""信念汇总确定性算法测试（文档 8.5 规则表全行覆盖）。

覆盖：supported / contested / refuted / needs_review / quarantined / stale、
同源去重、self_assessment 不计独立、唯一依据被隔离、身份未决、反证截断、
pinned 报告、确定性（同输入同输出）、diff_evaluations。
"""

from __future__ import annotations

from agent_memory.domain.belief import (
    RULE_TABLE_VERSION,
    BeliefEvaluation,
    BeliefDiff,
    EvidenceItem,
    diff_evaluations,
    evaluate_belief,
    evaluation_to_dict,
)
from agent_memory.domain.enums import (
    AssertionStatus,
    AvailabilityStatus,
    EpistemicStatus,
    EvidenceDirectness,
    EvidencePolarity,
    VerificationStatus,
)


def _item(
    link: str,
    group: str | None,
    polarity: EvidencePolarity = EvidencePolarity.SUPPORTS,
    directness: EvidenceDirectness = EvidenceDirectness.DIRECT,
    *,
    assertion_status: AssertionStatus = AssertionStatus.ACTIVE,
    source_isolated: bool = False,
    segment_deleted: bool = False,
) -> EvidenceItem:
    return EvidenceItem(
        evidence_link_id=link,
        claim_version_id="cv-1",
        source_group_id=group,
        polarity=polarity,
        directness=directness,
        assertion_status=assertion_status,
        source_isolated=source_isolated,
        segment_deleted=segment_deleted,
    )


class TestRuleTableSupported:
    def test_single_independent_direct_support(self) -> None:
        """进入 supported：≥1 独立来源组直接支持且无未解决直接反驳（8.5 表）。"""
        ev = evaluate_belief((_item("L1", "g1"),))
        assert ev.epistemic_status is EpistemicStatus.SUPPORTED
        assert ev.reason_code == "independent_direct_support_no_unresolved_refute"
        assert ev.availability_status is AvailabilityStatus.ACTIVE
        assert ev.rule_table_version == RULE_TABLE_VERSION

    def test_multiple_independent_groups(self) -> None:
        ev = evaluate_belief((_item("L1", "g1"), _item("L2", "g2")))
        assert ev.evidence_sets.support_groups == frozenset({"g1", "g2"})

    def test_multi_model_relay_not_independent(self) -> None:
        """多模型转述不计独立：同 source_group 多链接只算一个独立组（8.5 表）。"""
        ev = evaluate_belief((_item("L1", "g1"), _item("L2", "g1"), _item("L3", "g1")))
        assert ev.evidence_sets.support_groups == frozenset({"g1"})
        assert ev.evidence_sets.same_group_duplicates >= 2
        assert ev.epistemic_status is EpistemicStatus.SUPPORTED

    def test_missing_source_group_deduped(self) -> None:
        """无来源组证据统一按 UNKNOWN_SOURCE_GROUP 归并，不计独立（8.4）。"""
        ev = evaluate_belief((_item("L1", None), _item("L2", None)))
        assert len(ev.evidence_sets.support_groups) == 1


class TestRuleTableContested:
    def test_direct_support_and_refute(self) -> None:
        """进入 contested：直接反驳与直接支持同时存在且未解决，按证据不按数量（8.5 表）。"""
        ev = evaluate_belief(
            (_item("L1", "g1"), _item("L2", "g2", EvidencePolarity.REFUTES)),
        )
        assert ev.epistemic_status is EpistemicStatus.CONTESTED
        assert ev.reason_code == "direct_support_and_refute_unresolved"

    def test_contested_by_evidence_not_count(self) -> None:
        """按证据不按数量：1 组支持 + 1 组反驳即 contested，3 组支持也不稀释。"""
        ev = evaluate_belief(
            (
                _item("L1", "g1"),
                _item("L2", "g2"),
                _item("L3", "g3"),
                _item("L4", "g4", EvidencePolarity.REFUTES),
            ),
        )
        assert ev.epistemic_status is EpistemicStatus.CONTESTED


class TestRuleTableRefuted:
    def test_direct_refute_stands(self) -> None:
        """进入 refuted：直接可信反驳成立且支持集合被解释或撤回（8.5 表）。"""
        ev = evaluate_belief((_item("L1", "g1", EvidencePolarity.REFUTES),))
        assert ev.epistemic_status is EpistemicStatus.REFUTED
        assert ev.reason_code == "direct_refute_stands"

    def test_withdrawn_support_refute_stands(self) -> None:
        """支持断言已撤回 → 支持集合被撤回，反驳成立。"""
        ev = evaluate_belief(
            (
                _item(
                    "L1",
                    "g1",
                    assertion_status=AssertionStatus.WITHDRAWN,
                ),
                _item("L2", "g2", EvidencePolarity.REFUTES),
            ),
        )
        assert ev.epistemic_status is EpistemicStatus.REFUTED

    def test_unverifiable_is_not_refuted(self) -> None:
        """无法核验不算 refuted：只有未决/语境证据 → unknown（8.5 表）。"""
        ev = evaluate_belief((_item("L1", "g1", directness=EvidenceDirectness.UNRESOLVED),))
        assert ev.epistemic_status is EpistemicStatus.UNKNOWN
        assert ev.reason_code == "only_unresolved_or_contextual_evidence"

    def test_indirect_refute_is_contextual_not_refuted(self) -> None:
        """间接反驳只入语境集合，不构成 refuted。"""
        ev = evaluate_belief(
            (_item("L1", "g1", EvidencePolarity.REFUTES, EvidenceDirectness.INDIRECT),),
        )
        assert ev.epistemic_status is EpistemicStatus.UNKNOWN
        assert ev.evidence_sets.refute_groups == frozenset()

    def test_no_evidence(self) -> None:
        ev = evaluate_belief(())
        assert ev.epistemic_status is EpistemicStatus.UNKNOWN
        assert ev.reason_code == "no_evidence"


class TestSelfAssessment:
    def test_self_assessment_not_independent(self) -> None:
        """self_assessment 不得作为独立外部核验（8.4/8.5）：只入语境集合。"""
        ev = evaluate_belief(
            (
                _item("L1", "g1", directness=EvidenceDirectness.SELF_ASSESSMENT),
                _item("L2", "g2", directness=EvidenceDirectness.SELF_ASSESSMENT),
            ),
        )
        assert ev.evidence_sets.support_groups == frozenset()
        assert ev.evidence_sets.contextual_groups == frozenset({"g1", "g2"})
        assert ev.epistemic_status is EpistemicStatus.UNKNOWN

    def test_self_assessment_plus_real_support(self) -> None:
        ev = evaluate_belief(
            (
                _item("L1", "g1", directness=EvidenceDirectness.SELF_ASSESSMENT),
                _item("L2", "g2"),
            ),
        )
        assert ev.evidence_sets.support_groups == frozenset({"g2"})
        assert ev.epistemic_status is EpistemicStatus.SUPPORTED


class TestSoleBasisIsolated:
    def test_sole_support_isolated_needs_review(self) -> None:
        """唯一依据被隔离但仍有其他线索 → needs_review（8.5 表）。"""
        ev = evaluate_belief(
            (
                _item("L1", "g1", source_isolated=True),
                _item("L2", "g2", directness=EvidenceDirectness.INDIRECT),
            ),
        )
        assert ev.requires_review is True
        assert ev.availability_status is AvailabilityStatus.NEEDS_REVIEW
        assert "sole_support_isolated" in ev.unknowns

    def test_sole_support_isolated_no_refute_not_refuted(self) -> None:
        """支持全部来自被隔离来源且存在反驳：不能判定 refuted（无法核验不算 refuted）。"""
        ev = evaluate_belief(
            (
                _item("L1", "g1", source_isolated=True),
                _item("L2", "g2", EvidencePolarity.REFUTES),
            ),
        )
        assert ev.epistemic_status is EpistemicStatus.UNKNOWN
        assert ev.reason_code == "sole_support_isolated_cannot_refute"
        assert ev.requires_review is True

    def test_isolated_group_excluded_from_independence(self) -> None:
        """隔离组被排除后仍有独立支持 → 正常 supported，隔离组不计独立。"""
        ev = evaluate_belief(
            (
                _item("L1", "g1", source_isolated=True),
                _item("L2", "g2"),
            ),
        )
        assert ev.epistemic_status is EpistemicStatus.SUPPORTED
        assert ev.evidence_sets.support_groups == frozenset({"g1", "g2"})

    def test_deleted_segment_not_live(self) -> None:
        """片段被授权删除的链接不是有效证据（8.4）。"""
        ev = evaluate_belief((_item("L1", "g1", segment_deleted=True),))
        assert ev.evidence_sets.support_groups == frozenset()
        assert ev.epistemic_status is EpistemicStatus.UNKNOWN


class TestUnknownsAndFlags:
    def test_identity_unresolved(self) -> None:
        """身份未决 → needs_review（8.5 表）。"""
        ev = evaluate_belief((_item("L1", "g1"),), identity_unresolved=True)
        assert "identity_unresolved" in ev.unknowns
        assert ev.requires_review is True
        assert ev.availability_status is AvailabilityStatus.NEEDS_REVIEW

    def test_counterevidence_search_truncated(self) -> None:
        """反证搜索截断 → needs_review（8.5 表）。"""
        ev = evaluate_belief((_item("L1", "g1"),), counterevidence_search_truncated=True)
        assert "counterevidence_search_truncated" in ev.unknowns
        assert ev.requires_review is True


class TestQuarantinedAndStale:
    def test_safety_signal_quarantines(self) -> None:
        """安全风险或污染信号 → 可先止损 quarantined（8.5 表）。"""
        ev = evaluate_belief((_item("L1", "g1"),), safety_signal=True)
        assert ev.availability_status is AvailabilityStatus.QUARANTINED
        assert ev.quarantined_by_safety is True
        assert ev.reason_code == "safety_quarantine"
        assert ev.requires_review is True

    def test_volatile_stale_only_affects_verification(self) -> None:
        """stale 只影响核验调度，不改认识状态（8.5 表）：supported 仍是 supported。"""
        ev = evaluate_belief((_item("L1", "g1"),), volatile_stale=True)
        assert ev.epistemic_status is EpistemicStatus.SUPPORTED
        assert ev.verification_status is VerificationStatus.STALE

    def test_verification_status_hint_preserved(self) -> None:
        ev = evaluate_belief(
            (_item("L1", "g1"),),
            verification_status_hint=VerificationStatus.PARTIALLY_VERIFIED,
        )
        assert ev.verification_status is VerificationStatus.PARTIALLY_VERIFIED


class TestPinnedReport:
    def test_pinned_does_not_weaken_in_aggregation(self) -> None:
        """普通自动流程不得弱化 pinned 内容（8.5 步骤 7）：汇总层不因 pinned 改状态。"""
        base = evaluate_belief((_item("L1", "g1"),))
        pinned = evaluate_belief((_item("L1", "g1"),), user_pinned=True)
        assert pinned == base
        assert pinned.epistemic_status is EpistemicStatus.SUPPORTED

    def test_report_fields_present(self) -> None:
        ev = evaluate_belief((_item("L1", "g1"),), user_pinned=True)
        assert ev.rationale_groups == {"g1": "direct_support"}
        report = evaluation_to_dict(ev)
        assert report["support_groups"] == ["g1"]
        assert report["rule_table_version"] == RULE_TABLE_VERSION


class TestDeterminismAndDiff:
    def test_same_input_same_output(self) -> None:
        """确定性：同输入同输出（8.5 禁止「到时让 LLM 判断」）。"""
        items = (
            _item("L1", "g1"),
            _item("L2", "g1"),
            _item("L3", "g2", EvidencePolarity.REFUTES),
            _item("L4", "g3", directness=EvidenceDirectness.SELF_ASSESSMENT),
        )
        assert evaluate_belief(items) == evaluate_belief(items)

    def test_diff_created(self) -> None:
        after = evaluate_belief((_item("L1", "g1"),))
        d = diff_evaluations(None, after)
        assert d.changed is True
        assert d.field_changes == ("created",)
        assert d.before is None

    def test_diff_field_changes(self) -> None:
        before = evaluate_belief((_item("L1", "g1"),))
        after = evaluate_belief((_item("L1", "g1", EvidencePolarity.REFUTES),))
        d = diff_evaluations(before, after)
        assert d.changed is True
        assert "epistemic_status" in d.field_changes
        assert "reason_code" in d.field_changes
        assert isinstance(d, BeliefDiff)

    def test_diff_no_change(self) -> None:
        ev = evaluate_belief((_item("L1", "g1"),))
        d = diff_evaluations(ev, ev)
        assert d.changed is False
        assert d.field_changes == ()

    def test_evaluation_is_frozen_dataclass(self) -> None:
        ev: BeliefEvaluation = evaluate_belief(())
        try:
            ev.reason_code = "mutated"  # type: ignore[misc]
        except AttributeError:
            pass
        else:
            raise AssertionError("BeliefEvaluation must be immutable")
