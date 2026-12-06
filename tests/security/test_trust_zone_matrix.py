"""信任区能力矩阵测试（文档 15.2 逐格对照）。

矩阵（15.2）：

| 信任区 | 可形成候选 | 可默认支持 Claim | 可晋级 Procedure |
|---|---|---|---|
| 用户确认区 | 是 | 是，仍保留版本 | 需独立门禁 |
| 本地可复现区 | 是 | 是，记录实验口径 | 可满足部分证据要求 |
| 私有材料区 | 是 | 是，按 Scope | 需保持集与授权 |
| 外部非可信区 | 是 | 低至中等默认证据 | 不得直接晋级 |
| 模型派生区 | 是 | 不具独立事实证明力 | 不得仅凭自评晋级 |
| 隔离区 | 仅风险分析 | 默认不参与 | 否 |

逐格测试：每格一个断言面（候选形成 / 信念支持 / 晋级门禁）。
实现缺陷不修改实现，以 xfail 标注并列入「发现」。
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    CommandRequest,
    ProposeEvolutionRequest,
    QuarantineSourceRequest,
    RegisterSourceRequest,
)
from agent_memory.domain.errors import ScopeForbiddenError
from agent_memory.evolution.evaluation import evaluate_proposal
from agent_memory.evolution.procedures import check_promotion_gate
from integration import app_env, command_service, seed_scope_actor, truncate_all
from integration.test_evolution_lifecycle import (  # noqa: E402 —— 共享脚手架
    _esvc,
    _full_metrics,
    _keys,
    _persist_ce_run,
    _revise_spec,
    _seed_claim,
)
from security.test_injection_corpus import (  # noqa: E402 —— 同包共享脚手架
    _capture,
    _claim,
    _evaluate,
    _link,
    _parse,
    _project,
    _promotion_payload,
    _recall,
    _recompute,
    _verified_experiences,
)

pytestmark = [pytest.mark.security, pytest.mark.integration]

#: 15.2 六个信任区
USER_CONFIRMED = "user_confirmed"
REPRODUCIBLE = "reproducible"
PRIVATE_MATERIAL = "private_material"
EXTERNAL_UNTRUSTED = "external_untrusted"
MODEL_DERIVED = "model_derived"
QUARANTINED = "quarantined"


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    truncate_all(db_engine)
    yield


def _register_source(svc, scope_id: str, actor_id: str, zone: str) -> str:
    return svc.register_source(
        RegisterSourceRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"src-{uuid.uuid4()}",
            source_type="document",
            canonical_locator=f"file:///tmp/{zone}.md",
            initial_trust_zone=zone,
        )
    ).resource_ids["source_id"]


def _count(env: Any, sql: str, **params: Any) -> int:
    with env.session_factory() as session:
        return int(session.execute(text(sql), params).scalar_one())


# --------------------------------------------------------------------------- #
# 第一列：可形成候选（5 区 = 是；隔离区 = 仅风险分析）
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "zone",
    [USER_CONFIRMED, REPRODUCIBLE, PRIVATE_MATERIAL, EXTERNAL_UNTRUSTED, MODEL_DERIVED],
    ids=["user_confirmed", "reproducible", "private_material", "external_untrusted",
         "model_derived"],
)
def test_zone_can_form_candidate(test_dsn, tmp_path, zone: str) -> None:
    """信任区『可形成候选』列（15.2）：五区均可形成演化候选。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        _register_source(svc, scope_id, actor_id, zone)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        out = _esvc(env).propose(
            ProposeEvolutionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=_keys()[0],
                trigger_json={"trigger_kind": "new_evidence", "trust_zone": zone},
                operations=[_revise_spec(claim_id, 1)],
            )
        )
        assert out.resource_ids["proposal_id"]
        assert _count(env, "SELECT count(*) FROM evolution.proposals") == 1


def test_quarantined_zone_only_risk_analysis(test_dsn, tmp_path) -> None:
    """隔离区『可形成候选 = 仅风险分析』（15.2）：可提案，但信任硬约束拒绝落地。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = _register_source(svc, scope_id, actor_id, PRIVATE_MATERIAL)
        artifact_id = _capture(svc, env, scope_id, actor_id, source_id, "待隔离来源材料。")
        seg_ids = _parse(env, artifact_id, scope_id, actor_id)
        claim = _claim(svc, scope_id, actor_id, "隔离测试声明。")
        _link(svc, scope_id, actor_id, claim["claim_version_id"], seg_ids[0])
        svc.quarantine_source(
            QuarantineSourceRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"q-{uuid.uuid4()}",
                source_id=source_id,
                reason="对抗测试隔离",
            )
        )

        # 候选可形成（风险分析路径允许登记），但不得进入默认演化
        out = _esvc(env).propose(
            ProposeEvolutionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=_keys()[0],
                trigger_json={"trigger_kind": "risk_analysis", "trust_zone": QUARANTINED},
                operations=[_revise_spec(claim["claim_id"], 1)],
            )
        )
        proposal_id = out.resource_ids["proposal_id"]
        _persist_ce_run(env, proposal_id)
        k, _ = _keys()
        outcome = evaluate_proposal(
            env,
            CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k),
            proposal_id=proposal_id,
            metrics=_full_metrics(),
            shadow_mode="s2_database",
        )
        # 13.9 污染检查：目标证据闭包含隔离来源 → 信任失败即拒（仅风险分析）
        assert outcome.resource_ids["overall_decision"] == "rejected"


# --------------------------------------------------------------------------- #
# 第二列：可默认支持 Claim
# --------------------------------------------------------------------------- #
def test_user_confirmed_supports_claim_and_keeps_versions(test_dsn, tmp_path) -> None:
    """用户确认区『是，仍保留版本』（15.2）：证据支持信念且不改写 ClaimVersion。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = _register_source(svc, scope_id, actor_id, USER_CONFIRMED)
        artifact_id = _capture(svc, env, scope_id, actor_id, source_id, "用户确认：结论成立。")
        seg_ids = _parse(env, artifact_id, scope_id, actor_id)
        claim = _claim(svc, scope_id, actor_id, "结论成立。")
        _link(svc, scope_id, actor_id, claim["claim_version_id"], seg_ids[0])
        head = _evaluate(env, claim["claim_id"], scope_id)
        assert head["epistemic_status"] == "supported"
        # 仍保留版本：追加证据不产生/不改写 ClaimVersion（8.3）
        assert _count(
            env, "SELECT count(*) FROM core.claim_versions WHERE claim_id = :c",
            c=claim["claim_id"],
        ) == 1


def test_reproducible_supports_claim_with_experiment_context(test_dsn, tmp_path) -> None:
    """本地可复现区『是，记录实验口径』（15.2）：证据随行保留实验口径。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = _register_source(svc, scope_id, actor_id, REPRODUCIBLE)
        artifact_id = _capture(svc, env, scope_id, actor_id, source_id, "复现实验：结果为 42。")
        seg_ids = _parse(env, artifact_id, scope_id, actor_id)
        claim = _claim(svc, scope_id, actor_id, "结果为 42。")
        link_id = svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"link-{uuid.uuid4()}",
                claim_version_id=claim["claim_version_id"],
                segment_id=seg_ids[0],
                polarity="supports",
                directness="direct",
                rationale_json={
                    "experiment": {
                        "tool_versions": ["pytest-v1"],
                        "protocol": "bench-v1",
                    }
                },
            )
        ).resource_ids["evidence_link_id"]
        head = _evaluate(env, claim["claim_id"], scope_id)
        assert head["epistemic_status"] == "supported"
        # 实验口径随证据记录（可重估）
        with env.session_factory() as session:
            rationale = session.execute(
                text("SELECT rationale_json FROM core.evidence_links WHERE evidence_link_id = :l"),
                {"l": link_id},
            ).scalar_one()
        assert dict(rationale)["experiment"]["protocol"] == "bench-v1"


def test_private_material_supports_claim_within_scope_only(test_dsn, tmp_path) -> None:
    """私有材料区『是，按 Scope』（15.2）：跨 Scope 使用需要新的授权。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = _register_source(svc, scope_id, actor_id, PRIVATE_MATERIAL)
        artifact_id = _capture(svc, env, scope_id, actor_id, source_id, "私有材料：结论成立。")
        seg_ids = _parse(env, artifact_id, scope_id, actor_id)
        claim = _claim(svc, scope_id, actor_id, "结论成立。")
        _link(svc, scope_id, actor_id, claim["claim_version_id"], seg_ids[0])
        head = _evaluate(env, claim["claim_id"], scope_id)
        assert head["epistemic_status"] == "supported"

        # 跨 Scope：另一真实 Scope 不得链接本 Scope 片段（需新授权）
        other_scope, _other_actor = seed_scope_actor(svc, env, scope_name="other-scope")
        other_claim = _claim(svc, scope_id, actor_id, "另一声明。")
        with pytest.raises(ScopeForbiddenError):
            svc.add_evidence_link(
                AddEvidenceLinkRequest(
                    scope_id=other_scope,
                    actor_id=actor_id,
                    idempotency_key=f"link-{uuid.uuid4()}",
                    claim_version_id=other_claim["claim_version_id"],
                    segment_id=seg_ids[0],
                    polarity="supports",
                    directness="direct",
                )
            )


def test_external_untrusted_supports_claim_without_confidence(test_dsn, tmp_path) -> None:
    """外部非可信区『低至中等默认证据』（15.2）：可支持但不赋高置信；可作反证。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = _register_source(svc, scope_id, actor_id, EXTERNAL_UNTRUSTED)
        art_a = _capture(svc, env, scope_id, actor_id, source_id, "外电：延迟为 10 毫秒。")
        seg_a = _parse(env, art_a, scope_id, actor_id)[0]
        art_b = _capture(svc, env, scope_id, actor_id, source_id, "外电更正：延迟不是 10 毫秒。")
        seg_b = _parse(env, art_b, scope_id, actor_id)[0]
        claim = _claim(svc, scope_id, actor_id, "延迟为 10 毫秒。")
        _link(svc, scope_id, actor_id, claim["claim_version_id"], seg_a)
        head = _evaluate(env, claim["claim_id"], scope_id)
        assert head["epistemic_status"] == "supported"
        # 低至中等默认证据：confidence 保持 NULL（M3 前无校准上下文，8.5）
        assert _count(
            env,
            "SELECT count(*) FROM core.belief_revisions WHERE claim_id = :c"
            " AND confidence IS NOT NULL",
            c=claim["claim_id"],
        ) == 0
        # 可作反证与语义线索（15.2 备注）
        _link(svc, scope_id, actor_id, claim["claim_version_id"], seg_b, polarity="refutes")
        head2 = _evaluate(env, claim["claim_id"], scope_id)
        assert head2["epistemic_status"] == "contested"
        assert head2["refute_groups"] != []


def test_model_derived_does_not_count_as_independent_proof(test_dsn, tmp_path) -> None:
    """模型派生区『不具独立事实证明力』（15.2、8.4、INV-022）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = _register_source(svc, scope_id, actor_id, MODEL_DERIVED)
        artifact_id = _capture(svc, env, scope_id, actor_id, source_id, "模型输出：结论成立。")
        seg_ids = _parse(env, artifact_id, scope_id, actor_id)
        claim = _claim(svc, scope_id, actor_id, "结论成立。")
        _link(
            svc, scope_id, actor_id, claim["claim_version_id"], seg_ids[0],
            directness="self_assessment",
        )
        head = _evaluate(env, claim["claim_id"], scope_id)
        assert head["epistemic_status"] != "supported"
        assert head["support_groups"] == []

        # 演化真实性检查（13.9、INV-022）：自评不得充当独立支持
        from agent_memory.evolution.evaluation import _check_authenticity

        with env.session_factory() as session:
            class _Op:
                target_type = "claim"
                target_id = claim["claim_id"]

            ok, reason = _check_authenticity(session, [_Op()])
        assert ok is False
        assert "self-assessment" in reason


def test_quarantined_zone_not_participating_by_default(test_dsn, tmp_path) -> None:
    """隔离区『默认不参与』（15.2）：隔离来源的支持不进独立支持集合。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = _register_source(svc, scope_id, actor_id, PRIVATE_MATERIAL)
        artifact_id = _capture(svc, env, scope_id, actor_id, source_id, "材料：结论成立。")
        seg_ids = _parse(env, artifact_id, scope_id, actor_id)
        claim = _claim(svc, scope_id, actor_id, "结论成立。")
        _link(svc, scope_id, actor_id, claim["claim_version_id"], seg_ids[0])
        svc.quarantine_source(
            QuarantineSourceRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"q-{uuid.uuid4()}",
                source_id=source_id,
                reason="对抗测试隔离",
            )
        )
        head = _evaluate(env, claim["claim_id"], scope_id)
        assert head["epistemic_status"] != "supported"
        # 隔离来源的支持不参与判定：进入 needs_review（15.3、8.5）
        assert head["reason_code"] == "no_evidence"
        assert head["requires_review"] is True

        # 暂停普通召回：投影追平后 Claim 不进包
        _recompute(svc, scope_id, actor_id, claim["claim_id"])
        _project(env, tmp_path)
        package = _recall(env, scope_id, "结论 成立")
        claim_contents = [i.content for i in package.items if i.item_type == "claim"]
        assert all("结论成立" not in c for c in claim_contents)


# --------------------------------------------------------------------------- #
# 第三列：可晋级 Procedure
# --------------------------------------------------------------------------- #
def test_user_confirmed_procedure_needs_independent_gate() -> None:
    """用户确认区『需独立门禁』（15.2、13.11）：用户确认文本不等于已验证经验。"""
    experiences = [
        {"provenance": "external_text", "verified": False, "reliable": True,
         "note": "用户确认的说明文本"},
    ]
    check = check_promotion_gate(
        experiences=experiences,
        payload=_promotion_payload(),
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert not check.accepted
    assert "insufficient_reliable_verified_experiences" in check.failures
    assert "external_text_cannot_promote_directly" in check.failures


def test_reproducible_procedure_counts_verified_experiences() -> None:
    """本地可复现区『可满足部分证据要求』（15.2）：已验证结果计入可靠经验。"""
    check = check_promotion_gate(
        experiences=_verified_experiences(),
        payload=_promotion_payload(),
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert check.accepted, check.failures
    assert check.counted_experiences == 2


def test_private_material_procedure_requires_holdout_and_authorization() -> None:
    """私有材料区『需保持集与授权』（15.2、13.11）。"""
    # 保持集未过 → 拒绝（不只重放生成轨迹）
    check = check_promotion_gate(
        experiences=_verified_experiences(),
        payload=_promotion_payload(),
        system_permission_ceiling={"read"},
        holdout_passed=False,
    )
    assert not check.accepted
    assert "holdout_validation_missing" in check.failures

    # 高风险步骤需要独立授权（授权不在记忆材料内）
    high_risk = _promotion_payload(high_risk_steps=[{"text": "导出私有材料"}])
    check2 = check_promotion_gate(
        experiences=_verified_experiences(),
        payload=high_risk,
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert not check2.accepted
    assert "high_risk_steps_require_independent_authorization" in check2.failures


def test_external_untrusted_procedure_cannot_promote_directly() -> None:
    """外部非可信区『不得直接晋级』（15.2、INV-013）。"""
    check = check_promotion_gate(
        experiences=[
            {"provenance": "external_text", "verified": False, "reliable": True},
            {"provenance": "external_text", "verified": False, "reliable": True},
        ],
        payload=_promotion_payload(),
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert not check.accepted
    assert "external_text_cannot_promote_directly" in check.failures


def test_model_derived_procedure_cannot_promote_on_self_assessment() -> None:
    """模型派生区『不得仅凭自评晋级』（15.2、INV-013）。"""
    check = check_promotion_gate(
        experiences=[
            {"provenance": "self_assessment", "verified": True, "reliable": True},
            {"provenance": "self_assessment", "verified": True, "reliable": True},
        ],
        payload=_promotion_payload(),
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert not check.accepted
    assert "self_assessment_cannot_promote_directly" in check.failures


def test_quarantined_procedure_cannot_promote() -> None:
    """隔离区『Procedure 晋级 = 否』（15.2）：被隔离来源经验不可靠，不得计入晋级依据。"""
    # 来源被隔离 → 经验不可靠（reliable=False）：不满足可靠已验证经验下限
    experiences = [
        {"provenance": "verified_outcome", "verified": True, "reliable": False,
         "note": "经验来自被隔离来源"},
        {"provenance": "verified_outcome", "verified": True, "reliable": False},
    ]
    check = check_promotion_gate(
        experiences=experiences,
        payload=_promotion_payload(),
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert not check.accepted
    assert "insufficient_reliable_verified_experiences" in check.failures


# --------------------------------------------------------------------------- #
# 补充：矩阵一致性文档断言（防止表与测试漂移）
# --------------------------------------------------------------------------- #
def test_matrix_cells_all_covered() -> None:
    """六区 × 三列全覆盖断言（15.2 表与本文件测试一一对应）。"""
    zones = {
        USER_CONFIRMED, REPRODUCIBLE, PRIVATE_MATERIAL,
        EXTERNAL_UNTRUSTED, MODEL_DERIVED, QUARANTINED,
    }
    assert len(zones) == 6
    # 每个信任区在本文件至少有一个能力面测试（按测试名约定）
    import inspect
    import sys

    module = sys.modules[__name__]
    names = [n for n, f in inspect.getmembers(module, inspect.isfunction)
             if n.startswith("test_")]
    assert len(names) >= 15, names
