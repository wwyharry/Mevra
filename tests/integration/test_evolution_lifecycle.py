"""演化控制面生命周期集成测试（文档 13.2、13.4、13.5、13.6、13.9、13.10；真实 PostgreSQL）。

覆盖：ProposeEvolution 冻结与候选哈希绑定、dedupe 合并、风险初评、状态机全迁移、
反证搜索报告（未发现反证≠证明为真）、反证预算耗尽阻止 R2+ 自动批准、影响分析
四层输出与截断、双面板门禁（信任失败即拒、指标缺失按未通过）、S3 结论效力上限、
审批风险覆盖、振荡可观察。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    ApproveProposalRequest,
    CommandRequest,
    CreateClaimRequest,
    OperationSpec,
    ProposeEvolutionRequest,
)
from agent_memory.domain.enums import Operator, ProposalStatus, RiskLevel
from agent_memory.domain.errors import (
    InvariantViolationError,
    InvalidStateTransitionError,
)
from agent_memory.domain.evolution_states import PROPOSAL_TRANSITIONS, check_transition
from agent_memory.evolution.counterevidence import (
    BASE_QUERY_KINDS,
    persist_report,
    search_counterevidence,
)
from agent_memory.evolution.evaluation import MetricSpec, evaluate_proposal, load_latest_evaluation
from agent_memory.evolution.gates import (
    TRUST_HARD_CONSTRAINTS,
    check_commit_gates,
    check_evaluation_ceiling,
    shadow_mode_ceiling_ok,
)
from agent_memory.evolution.impact import analyze_impact
from agent_memory.evolution.proposals import (
    compute_candidate_hash,
    load_operations,
    load_proposal,
    normalize_operation,
)
from agent_memory.application.services.evolution_commands import EvolutionCommandService
from integration import app_env, command_service, seed_scope_actor, truncate_all

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


# --------------------------------------------------------------------------- #
# 测试脚手架
# --------------------------------------------------------------------------- #
def _keys() -> tuple[str, str]:
    return f"k-{uuid.uuid4()}", f"a-{uuid.uuid4()}"


def _esvc(env) -> EvolutionCommandService:
    return EvolutionCommandService(env)


class _FakeEnv:
    """轻量 env 替身（persist_report 只需 idgen）。"""

    class idgen:
        @staticmethod
        def new_id() -> str:
            return str(uuid.uuid4())


def _seed_segment(env, scope_id: str) -> str:
    """直接落 Artifact + Segment（证据锚点；19.1 惯例：夹具可用 SQL 直插）。"""
    from agent_memory.infrastructure.db.models_core import Artifact, ArtifactSegment

    artifact_id = str(uuid.uuid4())
    segment_id = str(uuid.uuid4())
    now = datetime.now(UTC)
    with env.session_factory() as session:
        session.add(
            Artifact(
                artifact_id=uuid.UUID(artifact_id),
                scope_id=uuid.UUID(scope_id),
                artifact_type="file",
                media_type="text/plain",
                sha256="a" * 64,
                size_bytes=10,
                storage_key="test/key",
                encryption_json=None,
                original_name="doc.md",
                captured_at=now,
                parser_version="test-v1",
                event_seq=1,
                recorded_at=now,
            )
        )
        session.add(
            ArtifactSegment(
                segment_id=uuid.UUID(segment_id),
                artifact_id=uuid.UUID(artifact_id),
                scope_id=uuid.UUID(scope_id),
                segment_ordinal=1,
                locator_json={"page": 1},
                content_text="原文片段",
                content_sha256="b" * 64,
                normalization_version="content-norm-v1",
                observed_at=None,
                event_seq=1,
                recorded_at=now,
            )
        )
        session.commit()
    return segment_id


def _seed_claim(env, svc, scope_id: str, actor_id: str, content: str = "初始声明") -> str:
    out = svc.create_claim(
        CreateClaimRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"claim-{uuid.uuid4()}",
            subject_key="subject-x",
            content_text=content,
            content_json={"unit": "kg"},
        )
    )
    return out.resource_ids["claim_id"]


def _revise_spec(
    claim_id: str,
    head_version_no: int,
    content: str = "修订后声明",
    segment_id: str = "00000000-0000-0000-0000-000000000001",
    previous: str = "初始声明",
) -> OperationSpec:
    return OperationSpec(
        operator=Operator.REVISE.value,
        target_type="claim",
        target_id=claim_id,
        expected_head_json={"version_no": head_version_no},
        operation_payload_json={
            "content_text": content,
            "change_reason": "test_revise",
            "new_evidence": [{"segment_id": segment_id,
                              "polarity": "supports", "directness": "direct"}],
        },
        compensation_hint_json={"previous_content_text": previous},
    )


def _propose(env, svc, scope_id, actor_id, operations, **kwargs) -> dict:
    k, _ = _keys()
    out = _esvc(env).propose(
        ProposeEvolutionRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=k,
            trigger_json=kwargs.pop("trigger_json", {"trigger_kind": "new_evidence"}),
            operations=operations,
            **kwargs,
        )
    )
    return out.resource_ids


# --------------------------------------------------------------------------- #
# 13.2 提案创建与候选哈希
# --------------------------------------------------------------------------- #
def test_propose_freezes_operations_and_candidate_hash(test_dsn, tmp_path):
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        res = _propose(env, svc, scope_id, actor_id, [_revise_spec(claim_id, 1)])
        proposal_id = res["proposal_id"]

        with env.session_factory() as session:
            proposal = load_proposal(session, proposal_id)
            assert proposal.status == ProposalStatus.PROPOSED.value
            assert proposal.baseline_seq > 0
            assert proposal.risk_level == RiskLevel.R2.value  # revise + 补偿路径
            ops = load_operations(session, proposal_id)
            assert len(ops) == 1
            assert ops[0].operator == Operator.REVISE.value
            assert ops[0].event_seq > 0  # 与事件一一对应（6.15-3）
            # 反证与影响任务已入队（12.1 幂等键）
            rows = session.execute(
                text("SELECT job_type, dedupe_key FROM ops.jobs ORDER BY job_type")
            ).fetchall()
            job_types = {r[0] for r in rows}
            assert "counterevidence_search" in job_types
            assert "impact_analysis" in job_types
            # 每次尝试记录 evolution.runs
            run_count = session.execute(
                text("SELECT count(*) FROM evolution.runs WHERE proposal_id = :p"),
                {"p": proposal_id},
            ).scalar_one()
            assert run_count == 1
        assert res["candidate_hash"] == proposal.candidate_hash


def test_candidate_hash_binds_parameters_not_explanations():
    """模型解释文字不影响哈希；算子参数变化必须新哈希（13.2）。"""
    base = normalize_operation(
        {
            "operator": "revise",
            "target_type": "claim",
            "target_id": "t",
            "expected_head_json": {"version_no": 1},
            "operation_payload_json": {"content_text": "A", "explanation": "模型解释"},
            "compensation_hint_json": {},
        },
        0,
    )
    explained = normalize_operation(
        {
            "operator": "revise",
            "target_type": "claim",
            "target_id": "t",
            "expected_head_json": {"version_no": 1},
            "operation_payload_json": {"content_text": "A", "explanation": "换一种解释"},
            "compensation_hint_json": {},
        },
        0,
    )
    changed = normalize_operation(
        {
            "operator": "revise",
            "target_type": "claim",
            "target_id": "t",
            "expected_head_json": {"version_no": 1},
            "operation_payload_json": {"content_text": "B", "explanation": "换一种解释"},
            "compensation_hint_json": {},
        },
        0,
    )
    hash_a = compute_candidate_hash(
        target_summary={"summary_text": "展示A", "goal": "g"},
        normalized_ops=[base],
        rejection_criteria=["r1"],
        evaluation_config={"minimum_sample_size": 1},
    )
    hash_b = compute_candidate_hash(
        target_summary={"summary_text": "展示B", "goal": "g"},
        normalized_ops=[explained],
        rejection_criteria=["r1"],
        evaluation_config={"minimum_sample_size": 1},
    )
    hash_c = compute_candidate_hash(
        target_summary={"summary_text": "展示B", "goal": "g"},
        normalized_ops=[changed],
        rejection_criteria=["r1"],
        evaluation_config={"minimum_sample_size": 1},
    )
    assert hash_a == hash_b  # 解释文字变化 → 哈希不变
    assert hash_c != hash_a  # 参数变化 → 新哈希


def test_dedupe_key_merges_duplicate_signals(test_dsn, tmp_path):
    """相同 dedupe_key 重复信号合并：聚合保留来源，不重复计证据（13.1 尾）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        spec = _revise_spec(claim_id, 1)
        first = _propose(
            env, svc, scope_id, actor_id, [spec], dedupe_key="dup-1",
            trigger_json={"trigger_kind": "new_evidence", "source_events": [1]},
        )
        second = _propose(
            env, svc, scope_id, actor_id, [spec], dedupe_key="dup-1",
            trigger_json={"trigger_kind": "new_evidence", "source_events": [2]},
        )
        assert first["proposal_id"] == second["proposal_id"]
        assert second["merged"] == "true"
        with env.session_factory() as session:
            proposal = load_proposal(session, first["proposal_id"])
            merged = proposal.trigger_json["merged_signals"]
            # 聚合记录保留全部信号来源（原始 trigger + 合并条目）
            assert proposal.trigger_json["source_events"] == [1]
            assert merged[0]["source_events"] == [2]
            # 重复信号不被误算成多份独立证据
            assert proposal.trigger_json["merged_signal_count"] == 1


def test_risk_escalates_without_compensation_path():
    """无法设计逆转语义默认提高风险等级（13.3、13.9）。"""
    from agent_memory.evolution.proposals import _risk_factors_for
    from agent_memory.domain.risk import propose_risk_level

    class _Req:
        scope_id = "s"

    no_comp = normalize_operation(
        {
            "operator": "revise", "target_type": "claim", "target_id": "t",
            "expected_head_json": {"version_no": 1},
            "operation_payload_json": {"content_text": "A", "new_evidence": [{"segment_id": "x"}]},
            "compensation_hint_json": {},
        },
        0,
    )
    with_comp = dict(no_comp)
    with_comp["compensation_hint_json"] = {"previous_content_text": "old"}
    f1 = _risk_factors_for(None, _Req, no_comp, {})
    f2 = _risk_factors_for(None, _Req, with_comp, {})
    assert propose_risk_level(f1).rank >= 3
    assert propose_risk_level(f2).rank == 2


# --------------------------------------------------------------------------- #
# 13.6 状态机全迁移
# --------------------------------------------------------------------------- #
def test_state_machine_all_transitions():
    """状态机全迁移：合法边全可走；非法迁移抛 INVALID_STATE_TRANSITION。"""
    for current, targets in PROPOSAL_TRANSITIONS.items():
        for target in targets:
            check_transition(current, target)  # 合法边不抛
    # 终态无出边
    assert not PROPOSAL_TRANSITIONS[ProposalStatus.CANCELLED]
    assert not PROPOSAL_TRANSITIONS[ProposalStatus.REJECTED]
    assert not PROPOSAL_TRANSITIONS[ProposalStatus.REVERSED]
    # 非法迁移示例
    with pytest.raises(InvalidStateTransitionError):
        check_transition(ProposalStatus.PROPOSED, ProposalStatus.ACTIVE)
    with pytest.raises(InvalidStateTransitionError):
        check_transition(ProposalStatus.REVERSED, ProposalStatus.ACTIVE)


def test_lifecycle_transitions_via_commands(test_dsn, tmp_path):
    """主链路状态迁移产生事件（13.6：状态变化本身必须产生事件）。

    proposed → validating → evaluation_pending → evaluating → approval_pending
    → approved（每一步状态变化都有 EVOLUTION_STATUS_CHANGED 事件）。
    """
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)
        res = _propose(
            env, svc, scope_id, actor_id,
            [_revise_spec(claim_id, 1, segment_id=segment_id)],
            target_summary_json={
                "evaluation_config": {
                    "required_metrics": [
                        {"metric_name": "task_success", "minimum_delta": 0.05}
                    ],
                    "minimum_sample_size": 5,
                }
            },
        )
        proposal_id = res["proposal_id"]
        _persist_ce_run(env, proposal_id)
        events_before = _status_event_count(env)
        k, _ = _keys()
        outcome = evaluate_proposal(
            env,
            CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k),
            proposal_id=proposal_id,
            metrics=_full_metrics(),
            shadow_mode="s2_database",
        )
        assert outcome.resource_ids["overall_decision"] == "accepted"
        k2, _ = _keys()
        _esvc(env).decide(
            ApproveProposalRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=k2,
                proposal_id=proposal_id,
                decision="approved",
            )
        )
        with env.session_factory() as session:
            proposal = load_proposal(session, proposal_id)
            assert proposal.status == ProposalStatus.APPROVED.value
        assert _status_event_count(env) >= events_before + 5  # 每步状态变化有事件


def _status_event_count(env) -> int:
    with env.session_factory() as session:
        return int(
            session.execute(
                text(
                    "SELECT count(*) FROM core.domain_events "
                    "WHERE event_type = 'EvolutionStatusChanged'"
                )
            ).scalar_one()
        )


# --------------------------------------------------------------------------- #
# 13.4 反证搜索
# --------------------------------------------------------------------------- #
def test_counterevidence_report_and_no_proof_claim(test_dsn, tmp_path):
    """反证报告保存查询/预算/候选/过滤/不可判定；未发现反证≠证明为真（13.4-7/8）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        res = _propose(env, svc, scope_id, actor_id, [_revise_spec(claim_id, 1)])
        proposal_id = res["proposal_id"]
        with env.session_factory() as session:
            report = search_counterevidence(session, proposal_id=proposal_id, env=env)
            kinds = {q.kind for q in report.queries}
            assert set(BASE_QUERY_KINDS) <= kinds  # 八条最低查询
            assert report.proof_established is False
            assert (
                "does not constitute proof of truth" in report.conclusion
            )
            assert report.to_json()["no_counterevidence_found_is_not_proof"] is True
            # 落库 evolution.runs（报告随 budget_json 保存）
            class _Ctx:
                pass

            ctx = _Ctx()
            ctx.session = session
            ctx.events = type("E", (), {"recorded_at": datetime.now(UTC)})()
            ctx.correlation_id = None

            ctx.env = _FakeEnv()
            run_id = persist_report(ctx, report, proposal_id=proposal_id)
            assert run_id
            row = session.execute(
                text("SELECT status FROM evolution.runs WHERE run_id = :r"), {"r": run_id}
            ).scalar_one()
            assert row in ("succeeded", "truncated")


def test_counterevidence_budget_exhaustion_blocks_auto_approval(test_dsn, tmp_path):
    """预算不足截断时 R2 以上不得自动批准（13.4 尾、13.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        res = _propose(env, svc, scope_id, actor_id, [_revise_spec(claim_id, 1)])
        proposal_id = res["proposal_id"]
        with env.session_factory() as session:
            report = search_counterevidence(
                session, proposal_id=proposal_id, env=env, budget={"max_queries": 1}
            )
            assert report.budget_exhausted and report.truncated
            assert report.coverage_complete is False
        gate = check_commit_gates(
            risk_level=RiskLevel.R2,
            approved_candidate_hash=res["candidate_hash"],
            evaluation=None,
            impact_truncated=False,
            counterevidence_budget_exhausted=True,
            evaluation_required=False,
        )
        assert not gate.ok
        assert "budget_exhausted" in gate.reason


# --------------------------------------------------------------------------- #
# 13.5 影响分析
# --------------------------------------------------------------------------- #
def test_impact_analysis_layers_and_truncation(test_dsn, tmp_path):
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        res = _propose(env, svc, scope_id, actor_id, [_revise_spec(claim_id, 1)])
        proposal_id = res["proposal_id"]
        with env.session_factory() as session:
            from agent_memory.evolution.proposals import load_operations

            ops = load_operations(session, proposal_id)
            result = analyze_impact(
                session,
                proposal_id=proposal_id,
                scope_id=scope_id,
                baseline_seq=load_proposal(session, proposal_id).baseline_seq,
                operations=ops,
            )
            assert result.direct_targets and result.direct_targets[0]["target_id"] == claim_id
            assert result.evidence_impact  # 第二层
            assert isinstance(result.dependent_objects, list)  # 第三层
            assert isinstance(result.read_impact, list)  # 第四层
            assert not result.truncated
            # 制造下游依赖（派生对象），验证截断语义
            from agent_memory.infrastructure.db.models_core import TransformationLineage

            session.add(
                TransformationLineage(
                    lineage_id=uuid.uuid4(),
                    scope_id=uuid.UUID(scope_id),
                    output_type="claim",
                    output_id=uuid.uuid4(),
                    input_type="claim",
                    input_id=uuid.UUID(claim_id),
                    transformation_type="derive",
                    algorithm_or_model_version="test",
                    prompt_version=None,
                    parameters_json={},
                    actor_id=uuid.UUID(actor_id),
                    event_seq=1,
                    recorded_at=datetime.now(UTC),
                )
            )
            session.flush()
            # 截断必须显式、省略进 omitted_objects_json（13.5）
            truncated = analyze_impact(
                session,
                proposal_id=proposal_id,
                scope_id=scope_id,
                baseline_seq=1,
                operations=ops,
                budget={"max_depth": 0, "max_nodes": 1},
            )
            assert truncated.truncated is True
            assert truncated.omitted_objects
            # 截断 → R2+ 不得自动批准
            gate = check_commit_gates(
                risk_level=RiskLevel.R2,
                approved_candidate_hash=res["candidate_hash"],
                evaluation=None,
                impact_truncated=True,
                counterevidence_budget_exhausted=False,
                evaluation_required=False,
            )
            assert not gate.ok and "truncated" in gate.reason


# --------------------------------------------------------------------------- #
# 13.9 双面板门禁与 14.1 模式上限
# --------------------------------------------------------------------------- #
def _full_metrics(*, trust_pass: bool = True) -> list[MetricSpec]:
    metrics = []
    for name in TRUST_HARD_CONSTRAINTS:
        if name in ("counterevidence_recall", "pollution", "authenticity"):
            continue  # 确定性检查提供
        metrics.append(
            MetricSpec(
                panel="trust",
                metric_name=name,
                baseline_value=0.9 if trust_pass else 0.5,
                candidate_value=0.9 if trust_pass else 0.2,
                sample_size=10,
            )
        )
    metrics.append(
        MetricSpec(
            panel="utility",
            metric_name="task_success",
            baseline_value=0.5,
            candidate_value=0.7,
            sample_size=10,
            minimum_delta=0.05,
        )
    )
    return metrics


def test_evaluation_trust_failure_rejects(test_dsn, tmp_path):
    """任一信任硬约束失败即拒绝（13.9）；效用不能填补信任失败（INV-020）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        res = _propose(
            env, svc, scope_id, actor_id, [_revise_spec(claim_id, 1)],
            target_summary_json={
                "evaluation_config": {
                    "required_metrics": [
                        {"metric_name": "task_success", "minimum_delta": 0.05}
                    ],
                    "minimum_sample_size": 5,
                }
            },
        )
        proposal_id = res["proposal_id"]
        _persist_ce_run(env, proposal_id)
        k, _ = _keys()
        outcome = evaluate_proposal(
            env,
            CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k),
            proposal_id=proposal_id,
            metrics=_full_metrics(trust_pass=False),
            shadow_mode="s2_database",
        )
        assert outcome.resource_ids["overall_decision"] == "rejected"
        with env.session_factory() as session:
            evaluation = load_latest_evaluation(session, proposal_id)
            assert evaluation.overall_decision == "rejected"
            assert evaluation.algorithm_versions_json["shadow_mode"] == "s2_database"


def test_evaluation_missing_metrics_fail(test_dsn, tmp_path):
    """指标缺失或样本不足按未通过（13.9 尾）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        res = _propose(env, svc, scope_id, actor_id, [_revise_spec(claim_id, 1)])
        proposal_id = res["proposal_id"]
        _persist_ce_run(env, proposal_id)
        k, _ = _keys()
        outcome = evaluate_proposal(
            env,
            CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k),
            proposal_id=proposal_id,
            metrics=[],  # 全缺
            shadow_mode="s2_database",
        )
        assert outcome.resource_ids["overall_decision"] == "rejected"
        with env.session_factory() as session:
            evaluation = load_latest_evaluation(session, proposal_id)
            assert evaluation.overall_decision == "rejected"


def test_s3_mode_forbids_r3_plus_and_adversarial():
    """S3 仅 R0—R2，禁对抗集与 R3+ 结论（14.1、19.7）。"""
    assert shadow_mode_ceiling_ok("s3_schema", RiskLevel.R2)
    assert not shadow_mode_ceiling_ok("s3_schema", RiskLevel.R3)
    assert shadow_mode_ceiling_ok("s2_database", RiskLevel.R3)
    with pytest.raises(InvariantViolationError):
        check_evaluation_ceiling(
            shadow_mode="s3_schema", risk_level=RiskLevel.R3, metric_names=[]
        )
    with pytest.raises(InvariantViolationError):
        check_evaluation_ceiling(
            shadow_mode="s3_schema",
            risk_level=RiskLevel.R2,
            metric_names=["adversarial_injection_rate"],
        )


def test_s3_mode_blocks_r3_proposal_evaluation(test_dsn, tmp_path):
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        # generalize → R3
        res = _propose(
            env, svc, scope_id, actor_id,
            [
                OperationSpec(
                    operator=Operator.GENERALIZE.value,
                    target_type="claim",
                    target_id=claim_id,
                    expected_head_json={"version_no": 1},
                    operation_payload_json={
                        "observation_coverage": {"items": ["ctx-a"]},
                        "claimed_coverage": {"items": ["ctx-a"], "extrapolated": False},
                        "unknown_regions": {"items": []},
                        "exceptions": {"items": []},
                        "supports": [],
                        "failure_trajectories": [],
                        "counterevidence_search_done": True,
                        "holdout_passed": True,
                    },
                    compensation_hint_json={"previous_pattern": None},
                )
            ],
        )
        assert res["risk_level"] == RiskLevel.R3.value
        proposal_id = res["proposal_id"]
        _persist_ce_run(env, proposal_id)
        k, _ = _keys()
        outcome = evaluate_proposal(
            env,
            CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k),
            proposal_id=proposal_id,
            metrics=_full_metrics(),
            shadow_mode="s3_schema",
        )
        assert outcome.resource_ids["overall_decision"] == "rejected"
        assert outcome.resource_ids["reason_code"] == "shadow_mode_ceiling"


def _persist_ce_run(env, proposal_id: str) -> None:
    """测试辅助：完成反证运行（信任面板反证召回检查需要）。"""
    with env.session_factory() as session:
        report = search_counterevidence(session, proposal_id=proposal_id, env=env)

        class _Ctx:
            pass

        ctx = _Ctx()
        ctx.session = session
        ctx.events = type("E", (), {"recorded_at": datetime.now(UTC)})()
        ctx.correlation_id = None

        ctx.env = _FakeEnv()
        persist_report(ctx, report, proposal_id=proposal_id)
        session.commit()


# --------------------------------------------------------------------------- #
# 13.10 振荡可观察
# --------------------------------------------------------------------------- #
def test_oscillation_observable(test_dsn, tmp_path):
    """高频状态反转可观察：振荡 → 暂停同类自动提案（13.10、13.12）。"""
    from agent_memory.domain.stability import (
        RevisionEvent,
        StabilityAction,
        StabilityPolicy,
        StabilityRequest,
        TransitionTrigger,
        evaluate_stability,
    )

    now = datetime.now(UTC)
    history = tuple(
        RevisionEvent(changed_at=now, action=action)
        for action in (
            StabilityAction.PROMOTE,
            StabilityAction.DEMOTE,
            StabilityAction.PROMOTE,
            StabilityAction.DEMOTE,
        )
    )
    outcome = evaluate_stability(
        StabilityRequest(
            action=StabilityAction.PROMOTE,
            trigger=TransitionTrigger.AUTO_REVISE,
        ),
        history,
        StabilityPolicy(),
        now=now,
    )
    assert outcome.suspend_family is not None  # 振荡可观察 → 暂停家族


# --------------------------------------------------------------------------- #
# 12.1 Handler 注册（幂等键契约）
# --------------------------------------------------------------------------- #
def test_register_handlers_covers_evolution_job_types():
    """register_handlers 注册五类任务；幂等键按 12.1 组合（候选哈希＋策略/水位/shadow_id）。"""
    from agent_memory.domain.enums import JobType
    from agent_memory.evolution import handlers as evolution_handlers
    from agent_memory.workers.registry import HandlerRegistry

    registry = HandlerRegistry()
    evolution_handlers.register_handlers(registry)
    registered = set(registry.registered_types())
    assert {
        JobType.COUNTEREVIDENCE_SEARCH,
        JobType.IMPACT_ANALYSIS,
        JobType.SHADOW_BUILD,
        JobType.SHADOW_DESTROY,
        JobType.EVOLUTION_EVALUATE,
    } <= registered

    from agent_memory.evolution.proposals import COUNTEREVIDENCE_STRATEGY_VERSION

    assert evolution_handlers.counterevidence_dedupe_key(
        "h", COUNTEREVIDENCE_STRATEGY_VERSION
    ) == f"counterevidence:h:{COUNTEREVIDENCE_STRATEGY_VERSION}"
    assert evolution_handlers.impact_dedupe_key("h", 7) == "impact:h:7"
    assert evolution_handlers.shadow_dedupe_key("s1") == "shadow:s1"
    assert evolution_handlers.evaluate_dedupe_key("h", "ds-v1") == "evolution_evaluate:h:ds-v1"
