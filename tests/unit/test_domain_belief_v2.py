"""belief-rules-v2 回归测试（文档 8.5 规则表、15.2 信任区矩阵）。

覆盖本次修复的两类缺陷：

- P2-C：`segment_deleted` 的唯一依据此前被直接丢弃，未进入「唯一依据不可用」
  判定；现在删除组与被隔离组同样并入不可用集合，唯一依据被删除但仍有其他线索
  → availability_status=needs_review + requires_review=True + unknown 标记。
- P2-E：refuted 前置校验反驳来源可信；不可信来源（external_untrusted /
  model_derived）的直接反驳不再判 refuted，而是走 unverifiable 出口。
"""

from __future__ import annotations

from agent_memory.domain.belief import (
    RULE_TABLE_VERSION,
    EvidenceItem,
    evaluate_belief,
)
from agent_memory.domain.enums import (
    AssertionStatus,
    AvailabilityStatus,
    EpistemicStatus,
    EvidenceDirectness,
    EvidencePolarity,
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
    source_trusted: bool = True,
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
        source_trusted=source_trusted,
    )


class TestRuleVersion:
    def test_rule_table_version_is_v2(self) -> None:
        """规则版本升级到 belief-rules-v2 并随评估输出（8.5 版本化）。"""
        ev = evaluate_belief((_item("L1", "g1"),))
        assert RULE_TABLE_VERSION == "belief-rules-v2"
        assert ev.rule_table_version == "belief-rules-v2"


class TestSoleBasisDeleted:
    """P2-C：唯一依据被删除（segment_deleted）→ needs_review（8.5 表）。"""

    def test_deleted_sole_support_with_other_clue_needs_review(self) -> None:
        ev = evaluate_belief(
            (
                _item("L1", "g1", segment_deleted=True),
                # 其他线索：间接支持（语境集合）
                _item("L2", "g2", directness=EvidenceDirectness.INDIRECT),
            ),
        )
        assert ev.epistemic_status is EpistemicStatus.UNKNOWN
        assert ev.requires_review is True
        assert ev.availability_status is AvailabilityStatus.NEEDS_REVIEW
        assert "sole_support_deleted" in ev.unknowns
        assert "sole_support_isolated" not in ev.unknowns

    def test_deleted_sole_support_with_refute_not_refuted(self) -> None:
        """唯一依据被删除后不能据反驳判 refuted（无法核验不算 refuted，8.5）。"""
        ev = evaluate_belief(
            (
                _item("L1", "g1", segment_deleted=True),
                _item("L2", "g2", EvidencePolarity.REFUTES),
            ),
        )
        assert ev.epistemic_status is EpistemicStatus.UNKNOWN
        assert ev.reason_code == "sole_support_deleted_cannot_refute"
        assert ev.requires_review is True
        assert ev.availability_status is AvailabilityStatus.NEEDS_REVIEW
        assert "sole_support_deleted" in ev.unknowns

    def test_deleted_one_of_two_supports_stays_supported(self) -> None:
        """删除其中一个独立支持、另一个仍有效 → 仍 supported，不误报 needs_review。"""
        ev = evaluate_belief(
            (
                _item("L1", "g1", segment_deleted=True),
                _item("L2", "g2"),
            ),
        )
        assert ev.epistemic_status is EpistemicStatus.SUPPORTED
        assert ev.requires_review is False
        assert ev.availability_status is AvailabilityStatus.ACTIVE

    def test_deleted_sole_support_no_other_clue_still_needs_review(self) -> None:
        """唯一依据被删除即使无其他线索也应复核（unknown + needs_review）。"""
        ev = evaluate_belief((_item("L1", "g1", segment_deleted=True),))
        assert ev.epistemic_status is EpistemicStatus.UNKNOWN
        assert ev.reason_code == "no_evidence"
        assert ev.requires_review is True
        assert ev.availability_status is AvailabilityStatus.NEEDS_REVIEW
        assert "sole_support_deleted" in ev.unknowns

    def test_deleted_and_isolated_basis_both_marked(self) -> None:
        """同时存在被删除与被隔离的依据组时两个 unknown 标记都记录。"""
        ev = evaluate_belief(
            (
                _item("L1", "g1", segment_deleted=True),
                _item("L2", "g2", source_isolated=True),
            ),
        )
        assert "sole_support_deleted" in ev.unknowns
        assert "sole_support_isolated" in ev.unknowns
        assert ev.requires_review is True


class TestTrustedRefutation:
    """P2-E：refuted 需「直接、可信」反驳；不可信来源走 unverifiable（8.5、15.2）。"""

    def test_untrusted_direct_refute_is_unverifiable(self) -> None:
        ev = evaluate_belief(
            (_item("L1", "g1", EvidencePolarity.REFUTES, source_trusted=False),),
        )
        assert ev.epistemic_status is EpistemicStatus.UNVERIFIABLE
        assert ev.reason_code == "direct_refute_untrusted_unverifiable"
        assert "refute_source_untrusted" in ev.unknowns
        # 反驳仍作为证据组保留（15.2：外部非可信区可作反证与语义线索）
        assert ev.evidence_sets.refute_groups == frozenset({"g1"})

    def test_trusted_direct_refute_stays_refuted(self) -> None:
        ev = evaluate_belief((_item("L1", "g1", EvidencePolarity.REFUTES),))
        assert ev.epistemic_status is EpistemicStatus.REFUTED
        assert ev.reason_code == "direct_refute_stands"

    def test_one_trusted_refute_among_untrusted_is_refuted(self) -> None:
        ev = evaluate_belief(
            (
                _item("L1", "g1", EvidencePolarity.REFUTES, source_trusted=False),
                _item("L2", "g2", EvidencePolarity.REFUTES, source_trusted=True),
            ),
        )
        assert ev.epistemic_status is EpistemicStatus.REFUTED

    def test_untrusted_refute_with_support_is_contested(self) -> None:
        """外部非可信区的反驳相对支持仍构成 contested（15.2 反证线索）。"""
        ev = evaluate_belief(
            (
                _item("L1", "g1"),
                _item("L2", "g2", EvidencePolarity.REFUTES, source_trusted=False),
            ),
        )
        assert ev.epistemic_status is EpistemicStatus.CONTESTED
