"""Pattern 与 Procedure 专项门禁集成测试（文档 13.11、6.9、19.7；INV-013/021/022）。

覆盖：Pattern 四要素与不虚增覆盖、反例处理顺序、specialize 前置、Procedure
晋级门禁（外部文本/自评不能直接晋级、权限上限、保持集、字段齐全）、demote
快速通道、promote/demote 提交落库、复用等级迁移合法性。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    ApproveProposalRequest,
    CommandRequest,
    CreateEpisodeRequest,
    OperationSpec,
    ProposeEvolutionRequest,
)
from agent_memory.domain.enums import Operator, PromotionLevel
from agent_memory.domain.errors import InvariantViolationError
from agent_memory.evolution.patterns import (
    check_pattern_acceptance,
    check_specialize_preconditions,
    plan_counterexample_handling,
)
from agent_memory.evolution.procedures import (
    check_demote_gate,
    check_promotion_gate,
    validate_promotion_level_transition,
)
from integration import app_env, command_service, seed_scope_actor, truncate_all

from integration.test_evolution_lifecycle import (  # noqa: E402 —— 共享脚手架
    _full_metrics,
    _keys,
    _persist_ce_run,
    _seed_claim,
    _esvc,
)

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


# --------------------------------------------------------------------------- #
# 13.11 Pattern 门禁（纯检查）
# --------------------------------------------------------------------------- #
def _pattern_payload() -> dict:
    return {
        "statement_json": {"text": "抽象陈述"},
        "observation_coverage": {"items": ["ctx-a", "ctx-b"]},
        "claimed_coverage": {"items": ["ctx-a", "ctx-b"], "extrapolated": False},
        "unknown_regions": {"items": ["ctx-z"]},
        "exceptions": {"items": ["ctx-x"]},
        "supports": [
            {"claim_version_id": "v1", "episode_id": "e1", "source_group_id": "g1"},
            {"claim_version_id": "v2", "episode_id": "e2", "source_group_id": "g2"},
        ],
        "failure_trajectories": [],
        "counterevidence_search_done": True,
        "holdout_passed": True,
    }


def test_pattern_requires_four_coverage_elements():
    """四要素缺一不可；声明覆盖超出观察覆盖必须标记外推（13.11）。"""
    kwargs = {"counterevidence_search_done": True, "holdout_passed": True}
    payload = _pattern_payload()
    ok = check_pattern_acceptance(payload, **kwargs)
    assert ok.accepted, ok.failures

    missing = dict(payload)
    missing.pop("unknown_regions")
    result = check_pattern_acceptance(missing, **kwargs)
    assert not result.accepted
    assert "missing_coverage_element:unknown_regions" in result.failures

    extrapolated = dict(payload)
    extrapolated["claimed_coverage"] = {"items": ["ctx-a", "ctx-b", "ctx-new"]}
    result = check_pattern_acceptance(extrapolated, **kwargs)
    assert not result.accepted
    assert (
        "claimed_coverage_exceeds_observed_without_extrapolation_flag" in result.failures
    )
    # 显式标记外推后可接受（不虚增覆盖但如实暴露外推属性）
    extrapolated["claimed_coverage"] = {
        "items": ["ctx-a", "ctx-b", "ctx-new"],
        "extrapolated": True,
    }
    result = check_pattern_acceptance(extrapolated, **kwargs)
    assert result.accepted and result.extrapolation_marked


def test_pattern_rejects_simple_repetition():
    """非简单重复支持（13.11）：单一轨迹重复不算独立经验。"""
    payload = _pattern_payload()
    payload["supports"] = [
        {"claim_version_id": "v1", "episode_id": "e1", "source_group_id": "g1"},
        {"claim_version_id": "v2", "episode_id": "e1", "source_group_id": "g1"},
    ]
    result = check_pattern_acceptance(
        payload, counterevidence_search_done=True, holdout_passed=True
    )
    assert "simple_repetition_suspect" in result.failures


def test_counterexample_handling_order():
    """反例处理顺序（13.11）：直接性→排除执行失败→缩小覆盖→特化→核心不成立才撤回。"""
    plan = plan_counterexample_handling(
        {
            "directness": "direct",
            "source_trusted": True,
            "within_claimed_coverage": True,
            "execution_failure": False,
            "exception_clusters": 2,
        },
        core_valid=True,
    )
    assert plan.order[:3] == [
        "confirm_directness",
        "exclude_execution_failure",
        "shrink_coverage",
    ]
    assert "spawn_specialized_sub_patterns" in plan.order
    assert plan.order[-1] == "keep_core"
    assert plan.recommended_operator == Operator.SPECIALIZE

    # 核心共性不成立才 retract
    plan2 = plan_counterexample_handling(
        {
            "directness": "direct",
            "source_trusted": True,
            "within_claimed_coverage": True,
        },
        core_valid=False,
    )
    assert plan2.recommended_operator == Operator.RETRACT
    assert plan2.order[-1] == "retract_core"

    # 直接性不足 → 记入不可判定，不处理为反例
    plan3 = plan_counterexample_handling({"directness": "self_assessment"})
    assert plan3.recommended_operator is None
    assert plan3.order[-1] == "record_undecidable"


def test_specialize_preconditions():
    """specialize：反例属于声明覆盖；缩小覆盖；有效经验保留（13.3）。"""
    ok = check_specialize_preconditions(
        old_claimed_coverage={"items": ["a", "b"]},
        new_claimed_coverage={"items": ["a"]},
        counterexample={"coverage_item": "b"},
        preserved_observations=["a"],
    )
    assert ok.accepted, ok.failures
    bad = check_specialize_preconditions(
        old_claimed_coverage={"items": ["a", "b"]},
        new_claimed_coverage={"items": ["a"]},
        counterexample={"coverage_item": "z"},  # 反例不在声明覆盖
        preserved_observations=["a"],
    )
    assert "counterexample_outside_claimed_coverage" in bad.failures
    lost = check_specialize_preconditions(
        old_claimed_coverage={"items": ["a", "b"]},
        new_claimed_coverage={"items": ["a"]},
        counterexample={"coverage_item": "b"},
        preserved_observations=[],  # 有效经验被丢弃
    )
    assert "valid_experiences_not_preserved" in lost.failures


# --------------------------------------------------------------------------- #
# 13.11 Procedure 门禁（INV-013：外部文本与自评不能直接晋级）
# --------------------------------------------------------------------------- #
def _procedure_payload() -> dict:
    return {
        "preconditions": {"items": ["具备工具"]},
        "required_tools": {"versions": {"tool-x": "1.0"}},
        "expected_outcome": {"text": "预期结果"},
        "completion_criteria": {"items": ["可观测完成标准"]},
        "contraindications": {"items": ["禁用于生产"]},
        "failure_handling": {"items": ["失败即停止"]},
        "stop_conditions": {"items": ["异常即停"]},
        "human_checkpoints": {"items": ["关键步骤人工确认"]},
        "compatible_environment": {
            "model_versions": {"m": "1"},
            "tool_versions": {"tool-x": "1.0"},
        },
        "permission_ceiling": {"grants": ["read"]},
        "demote_plan": {"steps": ["降级"]},
        "compensation_hint": {"reversal": "恢复原级"},
    }


def _verified_experiences(n: int = 2) -> list[dict]:
    return [
        {"provenance": "verified_outcome", "verified": True, "reliable": True}
        for _ in range(n)
    ]


def test_promote_gate_blocks_external_text_and_self_assessment():
    """外部文本与自评成功不能直接晋级（INV-013）。"""
    payload = _procedure_payload()
    external = check_promotion_gate(
        experiences=[{"provenance": "external_text"}] * 3,
        payload=payload,
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert not external.accepted
    assert "external_text_cannot_promote_directly" in external.failures

    self_assessed = check_promotion_gate(
        experiences=[{"provenance": "self_assessment", "verified": True}] * 3,
        payload=payload,
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert not self_assessed.accepted
    assert "self_assessment_cannot_promote_directly" in self_assessed.failures


def test_promote_gate_requires_structure_permission_and_holdout():
    payload = _procedure_payload()
    ok = check_promotion_gate(
        experiences=_verified_experiences(),
        payload=payload,
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert ok.accepted, ok.failures

    # 权限上限不得高于系统授权（INV-022：记忆本身不能授予权限）
    escalated = dict(payload)
    escalated["permission_ceiling"] = {"grants": ["read", "admin"]}
    result = check_promotion_gate(
        experiences=_verified_experiences(),
        payload=escalated,
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert "permission_ceiling_exceeds_system_authorization" in result.failures

    # 未见保持集验证缺失
    no_holdout = check_promotion_gate(
        experiences=_verified_experiences(),
        payload=payload,
        system_permission_ceiling={"read"},
        holdout_passed=False,
    )
    assert "holdout_validation_missing" in no_holdout.failures

    # 结构字段缺失
    incomplete = dict(payload)
    incomplete.pop("stop_conditions")
    result = check_promotion_gate(
        experiences=_verified_experiences(),
        payload=incomplete,
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert "missing_field:stop_conditions" in result.failures

    # 经验不足
    insufficient = check_promotion_gate(
        experiences=_verified_experiences(1),
        payload=payload,
        system_permission_ceiling={"read"},
        holdout_passed=True,
    )
    assert "insufficient_reliable_verified_experiences" in insufficient.failures


def test_demote_fast_lane_and_level_transitions():
    """demote 快速通道（13.11）；复用等级迁移合法性（13.12）。"""
    check = check_demote_gate(reason="高严重度反例", emergency=True)
    assert check.accepted
    validate_promotion_level_transition(PromotionLevel.SHADOW_ONLY, PromotionLevel.SCOPE_DEFAULT)
    validate_promotion_level_transition(PromotionLevel.SCOPE_DEFAULT, PromotionLevel.DEMOTED)
    with pytest.raises(InvariantViolationError):
        # 不能从 demoted 直接跳到 approved_reuse（恢复晋级必须重新通过门禁）
        validate_promotion_level_transition(
            PromotionLevel.DEMOTED, PromotionLevel.APPROVED_REUSE
        )


# --------------------------------------------------------------------------- #
# 提交落库：generalize / specialize / promote / demote
# --------------------------------------------------------------------------- #
def _seed_episodes(env, svc, scope_id, actor_id, n: int = 2) -> list[str]:
    ids = []
    for _ in range(n):
        out = svc.create_episode(
            CreateEpisodeRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"ep-{uuid.uuid4()}",
                episode_type="task",
                started_at=datetime.now(UTC),
            )
        )
        ids.append(out.resource_ids["episode_id"])
    return ids


def _seed_procedure(env, scope_id: str, actor_id: str, level: str = "shadow_only") -> str:
    procedure_id = str(uuid.uuid4())
    now = datetime.now(UTC)
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.procedures"
                " (procedure_id, scope_id, created_by_actor_id, created_event_seq, recorded_at)"
                " VALUES (:p, :s, :a, 1, :now)"
            ),
            {"p": procedure_id, "s": scope_id, "a": actor_id, "now": now},
        )
        session.execute(
            text(
                "INSERT INTO core.procedure_versions"
                " (procedure_version_id, procedure_id, version_no, preconditions_json,"
                "  required_tools_json, steps_json, expected_outcome_json,"
                "  completion_criteria_json, contraindications_json, failure_handling_json,"
                "  stop_conditions_json, human_checkpoints_json, permission_ceiling_json,"
                "  compatible_environment_json, promotion_level, event_seq, recorded_at)"
                " VALUES (:pv, :p, 1, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,"
                "  '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,"
                "  '{}'::jsonb, '{}'::jsonb, :level, 1, :now)"
            ),
            {"pv": str(uuid.uuid4()), "p": procedure_id, "level": level, "now": now},
        )
        session.commit()
    return procedure_id


def _seed_pattern(env, scope_id: str, actor_id: str) -> str:
    pattern_id = str(uuid.uuid4())
    now = datetime.now(UTC)
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.patterns"
                " (pattern_id, scope_id, pattern_type, created_by_actor_id,"
                "  created_event_seq, recorded_at)"
                " VALUES (:p, :s, 'generalization', :a, 1, :now)"
            ),
            {"p": pattern_id, "s": scope_id, "a": actor_id, "now": now},
        )
        session.execute(
            text(
                "INSERT INTO core.pattern_versions"
                " (pattern_version_id, pattern_id, version_no, statement_json,"
                "  observation_coverage_json, claimed_coverage_json, unknown_regions_json,"
                "  exceptions_json, valid_range, event_seq, recorded_at)"
                " VALUES (:pv, :p, 1, '{}'::jsonb,"
                "  '{\"items\": [\"ctx-a\", \"ctx-b\"]}'::jsonb,"
                "  '{\"items\": [\"ctx-a\", \"ctx-b\"]}'::jsonb,"
                "  '{\"items\": [\"ctx-z\"]}'::jsonb, '{\"items\": [\"ctx-x\"]}'::jsonb,"
                "  tstzrange(NULL, NULL, '[)'), 1, :now)"
            ),
            {"pv": str(uuid.uuid4()), "p": pattern_id, "now": now},
        )
        session.commit()
    return pattern_id


def _eval_config(risk3: bool = False) -> dict:
    config = {
        "required_metrics": [{"metric_name": "task_success", "minimum_delta": 0.0}],
        "minimum_sample_size": 1,
        "max_permission_ceiling": ["read"],
    }
    if risk3:
        config["local_release_plan"] = {"stage": "single_scope"}
    return config


def _prepare_and_commit(env, svc, scope_id, actor_id, operation_specs, *, risk3=False):
    k, _ = _keys()
    out = _esvc(env).propose(
        ProposeEvolutionRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=k,
            trigger_json={"trigger_kind": "repeated_experience"},
            operations=operation_specs,
            target_summary_json={"evaluation_config": _eval_config(risk3=risk3)},
        )
    )
    res = out.resource_ids
    _persist_ce_run(env, res["proposal_id"])
    k2, _ = _keys()
    evaluate = __import__(
        "agent_memory.evolution.evaluation", fromlist=["evaluate_proposal"]
    ).evaluate_proposal
    outcome = evaluate(
        env,
        CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k2),
        proposal_id=res["proposal_id"],
        metrics=_full_metrics(),
        shadow_mode="s2_database",
    )
    assert outcome.resource_ids["overall_decision"] == "accepted", outcome.resource_ids
    k3, _ = _keys()
    _esvc(env).decide(
        ApproveProposalRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=k3,
            proposal_id=res["proposal_id"],
            decision="approved",
        )
    )
    k4, _ = _keys()
    commit_out = _esvc(env).commit(
        res["proposal_id"],
        CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k4),
    )
    return res, commit_out


def test_generalize_commits_pattern_version(test_dsn, tmp_path):
    """generalize 提交产生 PatternVersion（四要素落库，13.11）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        episodes = _seed_episodes(env, svc, scope_id, actor_id)
        with env.session_factory() as session:
            version_id = str(
                session.execute(
                    text(
                        "SELECT claim_version_id FROM core.claim_versions "
                        "WHERE claim_id = :c ORDER BY version_no DESC LIMIT 1"
                    ),
                    {"c": claim_id},
                ).scalar_one()
            )
        payload = _pattern_payload()
        payload["supports"] = [
            {
                "claim_version_id": version_id,
                "episode_id": episodes[0],
                "source_group_id": None,
            },
            {
                "claim_version_id": version_id,
                "episode_id": episodes[1],
                "source_group_id": None,
            },
        ]
        spec = OperationSpec(
            operator=Operator.GENERALIZE.value,
            target_type="claim",
            target_id=claim_id,
            expected_head_json={"version_no": 1},
            operation_payload_json=payload,
            compensation_hint_json={"retract_pattern": True},
        )
        res, commit_out = _prepare_and_commit(
            env, svc, scope_id, actor_id, [spec], risk3=True
        )
        assert commit_out.resource_ids["result"] == "committed"
        with env.session_factory() as session:
            row = session.execute(
                text(
                    "SELECT claimed_coverage_json, unknown_regions_json, exceptions_json "
                    "FROM core.pattern_versions"
                )
            ).fetchone()
            assert row is not None
            assert row[0]["items"] == ["ctx-a", "ctx-b"]
            assert row[1]["items"] == ["ctx-z"]  # 未知区域必须保留
            assert row[2]["items"] == ["ctx-x"]  # 例外必须保留


def test_generalize_rejected_without_holdout_and_extrapolation_flag(test_dsn, tmp_path):
    """门禁失败的 generalize 不能提交（保持集缺失 / 未标记外推）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        episodes = _seed_episodes(env, svc, scope_id, actor_id)
        payload = _pattern_payload()
        payload["holdout_passed"] = False
        payload["claimed_coverage"] = {"items": ["ctx-a", "ctx-b", "ctx-new"]}
        payload["supports"] = [
            {"claim_version_id": "x", "episode_id": episodes[0]},
            {"claim_version_id": "x", "episode_id": episodes[1]},
        ]
        spec = OperationSpec(
            operator=Operator.GENERALIZE.value,
            target_type="claim",
            target_id=claim_id,
            expected_head_json={"version_no": 1},
            operation_payload_json=payload,
            compensation_hint_json={"retract_pattern": True},
        )
        from agent_memory.evolution.evaluation import evaluate_proposal

        k, _ = _keys()
        out = _esvc(env).propose(
            ProposeEvolutionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=k,
                trigger_json={"trigger_kind": "repeated_experience"},
                operations=[spec],
                target_summary_json={"evaluation_config": _eval_config(risk3=True)},
            )
        )
        proposal_id = out.resource_ids["proposal_id"]
        _persist_ce_run(env, proposal_id)
        k2, _ = _keys()
        evaluate_proposal(
            env,
            CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k2),
            proposal_id=proposal_id,
            metrics=_full_metrics(),
            shadow_mode="s2_database",
        )
        k3, _ = _keys()
        _esvc(env).decide(
            ApproveProposalRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=k3,
                proposal_id=proposal_id,
                decision="approved",
            )
        )
        k4, _ = _keys()
        with pytest.raises(InvariantViolationError):
            _esvc(env).commit(
                proposal_id,
                CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k4),
            )


def test_specialize_commits_narrowed_pattern_version(test_dsn, tmp_path):
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        pattern_id = _seed_pattern(env, scope_id, actor_id)
        spec = OperationSpec(
            operator=Operator.SPECIALIZE.value,
            target_type="pattern",
            target_id=pattern_id,
            expected_head_json={"version_no": 1},
            operation_payload_json={
                "statement_json": {"text": "特化陈述"},
                "observation_coverage": {"items": ["ctx-a", "ctx-b"]},
                "claimed_coverage": {"items": ["ctx-a"]},
                "unknown_regions": {"items": ["ctx-z"]},
                "exceptions": {"items": ["ctx-x"]},
                "counterexample": {"coverage_item": "ctx-b"},
                "preserved_observations": ["ctx-a"],
            },
            compensation_hint_json={"restore_coverage": True},
        )
        res, commit_out = _prepare_and_commit(
            env, svc, scope_id, actor_id, [spec], risk3=False
        )
        assert commit_out.resource_ids["result"] == "committed"
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT version_no, claimed_coverage_json FROM core.pattern_versions "
                    "WHERE pattern_id = :p ORDER BY version_no"
                ),
                {"p": pattern_id},
            ).fetchall()
            assert [r[0] for r in rows] == [1, 2]
            assert rows[1][1]["items"] == ["ctx-a"]  # 覆盖缩小但观察覆盖保留


def test_promote_and_demote_commits_procedure_versions(test_dsn, tmp_path):
    """promote 通过门禁产生更高复用等级版本；demote 快速降级（13.11）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        procedure_id = _seed_procedure(env, scope_id, actor_id, level="shadow_only")
        payload = _procedure_payload()
        payload["experiences"] = _verified_experiences()
        payload["holdout_passed"] = True
        payload["min_reliable_experiences"] = 2
        payload["system_permission_ceiling"] = ["read"]
        payload["promotion_level"] = PromotionLevel.SCOPE_DEFAULT.value
        # 权限上限为空 → 不触发「高权限程序变化」R4（R4 需 S1 影子与用户授权）
        payload["permission_ceiling"] = {"grants": []}
        spec = OperationSpec(
            operator=Operator.PROMOTE.value,
            target_type="procedure",
            target_id=procedure_id,
            expected_head_json={"version_no": 1},
            operation_payload_json=payload,
            compensation_hint_json={"demote_on_failure": True},
        )
        res, commit_out = _prepare_and_commit(
            env, svc, scope_id, actor_id, [spec], risk3=True
        )
        assert commit_out.resource_ids["result"] == "committed"
        with env.session_factory() as session:
            level = session.execute(
                text(
                    "SELECT promotion_level FROM core.procedure_versions "
                    "WHERE procedure_id = :p ORDER BY version_no DESC LIMIT 1"
                ),
                {"p": procedure_id},
            ).scalar_one()
            assert level == PromotionLevel.SCOPE_DEFAULT.value

        # demote 快速通道
        demote_spec = OperationSpec(
            operator=Operator.DEMOTE.value,
            target_type="procedure",
            target_id=procedure_id,
            expected_head_json={"version_no": 2},
            operation_payload_json={
                "promotion_level": PromotionLevel.DEMOTED.value,
                "reason": "高严重度反例",
                "emergency": True,
            },
            compensation_hint_json={"restore_level": True},
        )
        _, demote_out = _prepare_and_commit(
            env, svc, scope_id, actor_id, [demote_spec], risk3=True
        )
        assert demote_out.resource_ids["result"] == "committed"
        with env.session_factory() as session:
            level = session.execute(
                text(
                    "SELECT promotion_level FROM core.procedure_versions "
                    "WHERE procedure_id = :p ORDER BY version_no DESC LIMIT 1"
                ),
                {"p": procedure_id},
            ).scalar_one()
            assert level == PromotionLevel.DEMOTED.value


def test_external_text_cannot_promote_via_commit(test_dsn, tmp_path):
    """外部文本经验不能直接晋级（INV-013）：提交被门禁拒绝。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        procedure_id = _seed_procedure(env, scope_id, actor_id, level="shadow_only")
        payload = _procedure_payload()
        payload["experiences"] = [{"provenance": "external_text"}] * 3
        payload["holdout_passed"] = True
        payload["system_permission_ceiling"] = ["read"]
        payload["promotion_level"] = PromotionLevel.SCOPE_DEFAULT.value
        spec = OperationSpec(
            operator=Operator.PROMOTE.value,
            target_type="procedure",
            target_id=procedure_id,
            expected_head_json={"version_no": 1},
            operation_payload_json=payload,
            compensation_hint_json={"demote_on_failure": True},
        )
        k, _ = _keys()
        out = _esvc(env).propose(
            ProposeEvolutionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=k,
                trigger_json={"trigger_kind": "external_advice"},
                operations=[spec],
                target_summary_json={"evaluation_config": _eval_config(risk3=True)},
            )
        )
        proposal_id = out.resource_ids["proposal_id"]
        _persist_ce_run(env, proposal_id)
        from agent_memory.evolution.evaluation import evaluate_proposal

        k2, _ = _keys()
        evaluate_proposal(
            env,
            CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k2),
            proposal_id=proposal_id,
            metrics=_full_metrics(),
            shadow_mode="s2_database",
        )
        k3, _ = _keys()
        _esvc(env).decide(
            ApproveProposalRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=k3,
                proposal_id=proposal_id,
                decision="approved",
            )
        )
        k4, _ = _keys()
        with pytest.raises(InvariantViolationError):
            _esvc(env).commit(
                proposal_id,
                CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k4),
            )
        with env.session_factory() as session:
            # 未产生晋级版本
            count = session.execute(
                text(
                    "SELECT count(*) FROM core.procedure_versions "
                    "WHERE procedure_id = :p AND promotion_level = 'scope_default'"
                ),
                {"p": procedure_id},
            ).scalar_one()
            assert count == 0
