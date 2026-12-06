"""演化提交与逆转集成测试（文档 13.7、13.8、13.13、14.4；真实 PostgreSQL）。

覆盖：复合提交原子性与幂等、候选哈希绑定、基线冲突阻止旧评估提交、无关水位
前进确定性 rebase、expected_head 冲突、评估门禁（信任失败即拒）、pinned 阻止
自动演化、逆转保留后续合法证据（INV-023）、回写边界（14.4）。
"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    AppendClaimVersionRequest,
    ApproveProposalRequest,
    CommandRequest,
    PinTargetRequest,
    ProposeEvolutionRequest,
    RequestReversalRequest,
)
from agent_memory.domain.enums import ProposalStatus
from agent_memory.domain.errors import (
    InvariantViolationError,
    InvalidStateTransitionError,
)
from agent_memory.evolution.evaluation import evaluate_proposal
from agent_memory.evolution.proposals import load_operations, load_proposal
from agent_memory.evolution.reversal import verify_reversal_effect
from agent_memory.evolution.shadow.manager import assert_writeback_boundary
from integration import app_env, command_service, seed_scope_actor, truncate_all

from integration.test_evolution_lifecycle import (  # noqa: E402 —— 共享脚手架
    _full_metrics,
    _keys,
    _persist_ce_run,
    _revise_spec,
    _seed_claim,
    _seed_segment,
    _esvc,
)

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


def _approve(env, scope_id, actor_id, proposal_id):
    k, _ = _keys()
    return _esvc(env).decide(
        ApproveProposalRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=k,
            proposal_id=proposal_id,
            decision="approved",
        )
    )


def _evaluate_accepted(env, scope_id, actor_id, proposal_id):
    k, _ = _keys()
    return evaluate_proposal(
        env,
        CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k),
        proposal_id=proposal_id,
        metrics=_full_metrics(),
        shadow_mode="s2_database",
    )


def _prepare_approved_proposal(env, svc, scope_id, actor_id, claim_id, segment_id):
    """propose → 反证 → 评估（accepted）→ approved。"""
    res = _propose_for_commit(env, svc, scope_id, actor_id, claim_id, segment_id)
    proposal_id = res["proposal_id"]
    _persist_ce_run(env, proposal_id)
    _evaluate_accepted(env, scope_id, actor_id, proposal_id)
    _approve(env, scope_id, actor_id, proposal_id)
    return res


def _propose_for_commit(env, svc, scope_id, actor_id, claim_id, segment_id, **kwargs):
    k, _ = _keys()
    operations = kwargs.pop("operations", None) or [
        _revise_spec(claim_id, 1, segment_id=segment_id)
    ]
    out = _esvc(env).propose(
        ProposeEvolutionRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=k,
            trigger_json={"trigger_kind": "new_evidence"},
            operations=operations,
            target_summary_json={
                "evaluation_config": {
                    "required_metrics": [
                        {"metric_name": "task_success", "minimum_delta": 0.05}
                    ],
                    "minimum_sample_size": 5,
                }
            },
            **kwargs,
        )
    )
    return out.resource_ids


def _commit(env, scope_id, actor_id, proposal_id, key=None):
    k = key or f"commit-{uuid.uuid4()}"
    return _esvc(env).commit(
        proposal_id,
        CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k),
    )


# --------------------------------------------------------------------------- #
# 13.8 原子提交 + 幂等
# --------------------------------------------------------------------------- #
def test_commit_applies_operations_atomically(test_dsn, tmp_path):
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)
        res = _prepare_approved_proposal(env, svc, scope_id, actor_id, claim_id, segment_id)

        out = _commit(env, scope_id, actor_id, res["proposal_id"])
        assert out.resource_ids["result"] == "committed"
        assert out.resource_ids["proposal_status"] == ProposalStatus.ACTIVE.value

        with env.session_factory() as session:
            proposal = load_proposal(session, res["proposal_id"])
            assert proposal.status == ProposalStatus.ACTIVE.value
            # 新 ClaimVersion 产生、旧版仍可回放（13.3）
            rows = session.execute(
                text(
                    "SELECT version_no, content_text FROM core.claim_versions "
                    "WHERE claim_id = :c ORDER BY version_no"
                ),
                {"c": claim_id},
            ).fetchall()
            assert [r[0] for r in rows] == [1, 2]
            assert rows[1][1] == "修订后声明"
            # 必要时新 BeliefRevision（revise 默认）
            br = session.execute(
                text("SELECT count(*) FROM core.belief_revisions WHERE claim_id = :c"),
                {"c": claim_id},
            ).scalar_one()
            assert br >= 1
            # evolution_events 与 domain_events 一对一（6.11）
            ev = session.execute(
                text(
                    "SELECT e.event_seq FROM evolution.evolution_events e "
                    "WHERE e.proposal_id = :p"
                ),
                {"p": res["proposal_id"]},
            ).fetchall()
            assert len(ev) == 1
            paired = session.execute(
                text(
                    "SELECT count(*) FROM core.domain_events WHERE event_seq = :s"
                ),
                {"s": ev[0][0]},
            ).scalar_one()
            assert paired == 1
            # 提交运行史
            run = session.execute(
                text(
                    "SELECT status FROM evolution.runs WHERE proposal_id = :p "
                    "AND run_type = 'commit'"
                ),
                {"p": res["proposal_id"]},
            ).fetchall()
            assert any(r[0] == "succeeded" for r in run)


def test_commit_idempotent(test_dsn, tmp_path):
    """同一幂等键提交两次：返回首次结果，不重复应用（7.4）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)
        res = _prepare_approved_proposal(env, svc, scope_id, actor_id, claim_id, segment_id)

        key = f"commit-{uuid.uuid4()}"
        first = _commit(env, scope_id, actor_id, res["proposal_id"], key=key)
        second = _commit(env, scope_id, actor_id, res["proposal_id"], key=key)
        assert first.resource_ids == second.resource_ids
        with env.session_factory() as session:
            count = session.execute(
                text(
                    "SELECT count(*) FROM core.claim_versions WHERE claim_id = :c"
                ),
                {"c": claim_id},
            ).scalar_one()
            assert count == 2  # 未重复应用


def test_composite_commit_rolls_back_completely(test_dsn, tmp_path):
    """复合操作任一失败全部回滚（13.8：一个事务 N 个事件，不允许部分成功）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)
        res = _prepare_approved_proposal(env, svc, scope_id, actor_id, claim_id, segment_id)

        def fault(phase: str) -> None:
            if phase == "after_operations":
                raise RuntimeError("injected failure mid-commit")

        with pytest.raises(RuntimeError):
            _commit_with_hook(env, scope_id, actor_id, res["proposal_id"], fault)

        with env.session_factory() as session:
            # 无部分语义变更：无新版本、状态未变、无演化提交事件
            count = session.execute(
                text("SELECT count(*) FROM core.claim_versions WHERE claim_id = :c"),
                {"c": claim_id},
            ).scalar_one()
            assert count == 1
            proposal = load_proposal(session, res["proposal_id"])
            assert proposal.status == ProposalStatus.APPROVED.value
            committed = session.execute(
                text(
                    "SELECT count(*) FROM evolution.evolution_events "
                    "WHERE proposal_id = :p"
                ),
                {"p": res["proposal_id"]},
            ).scalar_one()
            assert committed == 0


def _commit_with_hook(env, scope_id, actor_id, proposal_id, fault):
    from agent_memory.evolution.commit import commit_evolution

    return commit_evolution(
        env,
        CommandRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"commit-{uuid.uuid4()}",
        ),
        proposal_id=proposal_id,
        fault_hook=fault,
    )


# --------------------------------------------------------------------------- #
# 13.7 基线检查
# --------------------------------------------------------------------------- #
def test_baseline_conflict_blocks_stale_evaluation(test_dsn, tmp_path):
    """相关变化后旧评估不可用：提交被阻止并回 validating（13.7）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)
        res = _prepare_approved_proposal(env, svc, scope_id, actor_id, claim_id, segment_id)

        # 相关变化：目标声明新增版本（闭包内事件）
        svc.append_claim_version(
            AppendClaimVersionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"append-{uuid.uuid4()}",
                claim_id=claim_id,
                content_text="外部新修订",
            )
        )
        out = _commit(env, scope_id, actor_id, res["proposal_id"])
        assert out.resource_ids["result"] == "baseline_conflict"
        assert out.resource_ids["proposal_status"] == ProposalStatus.VALIDATING.value
        with env.session_factory() as session:
            # 数据库未产生部分规范变化：只有外部修订 + 原版本
            rows = session.execute(
                text(
                    "SELECT content_text FROM core.claim_versions WHERE claim_id = :c "
                    "ORDER BY version_no"
                ),
                {"c": claim_id},
            ).fetchall()
            assert [r[0] for r in rows] == ["初始声明", "外部新修订"]
            committed = session.execute(
                text(
                    "SELECT count(*) FROM evolution.evolution_events "
                    "WHERE proposal_id = :p"
                ),
                {"p": res["proposal_id"]},
            ).scalar_one()
            assert committed == 0


def test_expected_head_mismatch_returns_conflict(test_dsn, tmp_path):
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)
        res = _prepare_approved_proposal(env, svc, scope_id, actor_id, claim_id, segment_id)
        svc.append_claim_version(
            AppendClaimVersionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"append-{uuid.uuid4()}",
                claim_id=claim_id,
                content_text="头已移动",
            )
        )
        out = _commit(env, scope_id, actor_id, res["proposal_id"])
        assert out.resource_ids["result"] == "baseline_conflict"


def test_unrelated_watermark_advance_allows_deterministic_rebase(test_dsn, tmp_path):
    """无关水位前进允许确定性 rebase（更新 baseline_seq 并保存记录，13.7）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)
        res = _prepare_approved_proposal(env, svc, scope_id, actor_id, claim_id, segment_id)

        # 无关材料：另一声明（不在目标/依赖闭包）
        _seed_claim(env, svc, scope_id, actor_id, content="无关声明")
        out = _commit(env, scope_id, actor_id, res["proposal_id"])
        assert out.resource_ids["result"] == "committed"
        with env.session_factory() as session:
            rebase = session.execute(
                text(
                    "SELECT status FROM evolution.runs WHERE proposal_id = :p "
                    "AND status = 'rebased'"
                ),
                {"p": res["proposal_id"]},
            ).fetchall()
            assert rebase  # rebase 记录保存
            proposal = load_proposal(session, res["proposal_id"])
            assert proposal.baseline_seq > 0


def test_candidate_hash_tamper_blocks_commit(test_dsn, tmp_path):
    """候选哈希绑定：冻结算子被改 → 提交拒绝（13.7 候选哈希一致）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)
        res = _prepare_approved_proposal(env, svc, scope_id, actor_id, claim_id, segment_id)
        with env.session_factory() as session:
            row = load_operations(session, res["proposal_id"])[0]
            row.operation_payload_json = {
                **dict(row.operation_payload_json),
                "content_text": "篡改内容",
            }
            session.add(row)
            session.commit()
        with pytest.raises(InvariantViolationError):
            _commit(env, scope_id, actor_id, res["proposal_id"])


def test_trust_rejected_evaluation_blocks_commit(test_dsn, tmp_path):
    """评估门禁：信任失败即拒 → 提案 rejected，不可提交（13.9）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)
        res = _propose_for_commit(env, svc, scope_id, actor_id, claim_id, segment_id)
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
        with pytest.raises(InvalidStateTransitionError):
            _commit(env, scope_id, actor_id, proposal_id)


def test_pinned_target_blocks_automatic_evolution(test_dsn, tmp_path):
    """用户已固定目标内容，除安全隔离外取消自动演化（13.7、INV-025）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)
        res = _prepare_approved_proposal(env, svc, scope_id, actor_id, claim_id, segment_id)
        svc.pin_target(
            PinTargetRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"pin-{uuid.uuid4()}",
                target_type="claim",
                target_id=claim_id,
                pin_status="pinned",
                reason="用户固定",
            )
        )
        # pin 事件在目标闭包上 → 也应触发基线冲突/固定禁令
        with pytest.raises(InvariantViolationError):
            _commit(env, scope_id, actor_id, res["proposal_id"])


# --------------------------------------------------------------------------- #
# 13.13 逆转
# --------------------------------------------------------------------------- #
def test_reversal_preserves_followup_legitimate_evidence(test_dsn, tmp_path):
    """逆转保留后续合法证据；原错误状态不再驱动默认读取（INV-012/023）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        esvc = _esvc(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id, content="正确内容")
        segment_id = _seed_segment(env, scope_id)
        k0, _ = _keys()
        res = _propose_for_commit(
            env, svc, scope_id, actor_id, claim_id, segment_id,
            operations=[_revise_spec(claim_id, 1, segment_id=segment_id, previous="正确内容")],
        )
        _persist_ce_run(env, res["proposal_id"])
        _evaluate_accepted(env, scope_id, actor_id, res["proposal_id"])
        _approve(env, scope_id, actor_id, res["proposal_id"])
        _commit(env, scope_id, actor_id, res["proposal_id"])  # 错误内容生效

        # 原提交后的合法新证据（不得被逆转删除）
        link_out = svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"link-{uuid.uuid4()}",
                claim_version_id=_head_version_id(env, claim_id),
                segment_id=segment_id,
                polarity="supports",
                directness="direct",
            )
        )
        followup_link_id = link_out.resource_ids["evidence_link_id"]
        events_before = _event_count(env)

        k, _ = _keys()
        reversal_res = esvc.request_reversal(
            RequestReversalRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=k,
                original_proposal_id=res["proposal_id"],
                reason="修订无依据",
            )
        ).resource_ids
        with env.session_factory() as session:
            proposal = load_proposal(session, res["proposal_id"])
            assert proposal.status == ProposalStatus.REVERSAL_PENDING.value

        # 逆转提案走同一管线：评估 → 批准 → 提交
        reversal_proposal_id = reversal_res["proposal_id"]
        _persist_ce_run(env, reversal_proposal_id)
        _evaluate_accepted(env, scope_id, actor_id, reversal_proposal_id)
        _approve(env, scope_id, actor_id, reversal_proposal_id)
        out = _commit(env, scope_id, actor_id, reversal_proposal_id)
        assert out.resource_ids["result"] == "committed"
        assert out.resource_ids["proposal_status"] == ProposalStatus.REVERSED.value

        with env.session_factory() as session:
            original = load_proposal(session, res["proposal_id"])
            assert original.status == ProposalStatus.REVERSED.value
            # 1) 后续合法证据仍存在（不因机械恢复被删除）
            link = session.execute(
                text("SELECT count(*) FROM core.evidence_links WHERE evidence_link_id = :l"),
                {"l": followup_link_id},
            ).scalar_one()
            assert link == 1
            # 2) 原事件保留（逆转是补偿演化，不是数据库恢复）
            assert _event_count(env) > events_before
            # 3) 原错误状态不再驱动默认读取：头版本恢复正确内容
            head = session.execute(
                text(
                    "SELECT content_text FROM core.claim_versions WHERE claim_id = :c "
                    "ORDER BY version_no DESC LIMIT 1"
                ),
                {"c": claim_id},
            ).scalar_one()
            assert head == "正确内容"
            # 逆转验证（13.13 第 7 步）
            checks = verify_reversal_effect(
                session,
                original_proposal_id=res["proposal_id"],
                reversal_proposal_id=reversal_proposal_id,
            )
            assert checks["ok"], checks
            assert checks["original_events_preserved"]
            assert checks["followup_evidence_preserved"]


def _head_version_id(env, claim_id: str) -> str:
    with env.session_factory() as session:
        return str(
            session.execute(
                text(
                    "SELECT claim_version_id FROM core.claim_versions "
                    "WHERE claim_id = :c ORDER BY version_no DESC LIMIT 1"
                ),
                {"c": claim_id},
            ).scalar_one()
        )


def _event_count(env) -> int:
    with env.session_factory() as session:
        return int(
            session.execute(text("SELECT count(*) FROM core.domain_events")).scalar_one()
        )


# --------------------------------------------------------------------------- #
# 14.4 回写边界
# --------------------------------------------------------------------------- #
def test_writeback_boundary_rejects_unapproved_operations():
    """只允许已批准候选 Operation 提交回主库（14.4）。"""
    approved = {"hash-a", "hash-b"}
    assert_writeback_boundary(
        operation_hashes=["hash-a", "hash-b"], approved_operation_hashes=approved
    )
    with pytest.raises(InvariantViolationError):
        assert_writeback_boundary(
            operation_hashes=["hash-a", "hash-evil"], approved_operation_hashes=approved
        )
