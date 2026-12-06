"""逆转协议缺陷回归（文档 13.13 第 2/3/7 步与尾注；INV-012/023）。

覆盖 C5：
- 原 revise → 用户纠正 → 逆转：用户纠正内容仍是当前头，错误内容不再是头；
- hint 缺 previous_content_text 时拒绝构造补偿（不追加同文版本空转）；
- verify_reversal_effect 在错误状态仍为当前头时失败并抛错。
"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    AppendClaimVersionRequest,
    OperationSpec,
    RegisterActorRequest,
    RequestReversalRequest,
)
from agent_memory.domain.enums import Operator
from agent_memory.domain.errors import InvariantViolationError
from agent_memory.evolution.reversal import verify_reversal_effect
from integration import app_env, command_service, seed_scope_actor, truncate_all
from integration.test_evolution_commit import (
    _approve,
    _commit,
    _evaluate_accepted,
    _propose_for_commit,
)
from integration.test_evolution_lifecycle import (
    _esvc,
    _keys,
    _persist_ce_run,
    _revise_spec,
    _seed_claim,
    _seed_segment,
)

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


def _run_release_pipeline(env, esvc, scope_id, actor_id, proposal_id):
    """测试辅助：反证 → 评估（accepted）→ 批准 → 提交。"""
    _persist_ce_run(env, proposal_id)
    _evaluate_accepted(env, scope_id, actor_id, proposal_id)
    _approve(env, scope_id, actor_id, proposal_id)
    return _commit(env, scope_id, actor_id, proposal_id)


def _head_text(env, claim_id: str) -> str:
    with env.session_factory() as session:
        return str(
            session.execute(
                text(
                    "SELECT content_text FROM core.claim_versions"
                    " WHERE claim_id = :c ORDER BY version_no DESC LIMIT 1"
                ),
                {"c": claim_id},
            ).scalar_one()
        )


def test_reversal_preserves_user_correction_as_head(test_dsn, tmp_path):
    """13.13 尾：原 revise → 用户纠正 → 逆转，不得把用户纠正一并回滚。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        esvc = _esvc(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id, content="正确内容")
        segment_id = _seed_segment(env, scope_id)

        # 错误修订：错误内容成为当前头（hint 记录旧文本，供逆转机械恢复）
        bad = _propose_for_commit(
            env,
            svc,
            scope_id,
            actor_id,
            claim_id,
            segment_id,
            operations=[
                _revise_spec(
                    claim_id,
                    1,
                    content="错误内容",
                    segment_id=segment_id,
                    previous="正确内容",
                )
            ],
        )
        _run_release_pipeline(env, esvc, scope_id, actor_id, bad["proposal_id"])
        assert _head_text(env, claim_id) == "错误内容"

        # 用户纠正：用户主体追加版本（13.13 第 2 步 user_correction）
        user_actor = svc.register_actor(
            RegisterActorRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"user-actor-{uuid.uuid4()}",
                actor_type="user",
                display_name="User Corrector",
                external_key="user-corrector-1",
            )
        ).resource_ids["actor_id"]
        svc.append_claim_version(
            AppendClaimVersionRequest(
                scope_id=scope_id,
                actor_id=user_actor,
                idempotency_key=f"user-corr-{uuid.uuid4()}",
                claim_id=claim_id,
                expected_version_no=2,
                content_text="用户纠正内容",
                change_reason="user_correction",
            )
        )
        assert _head_text(env, claim_id) == "用户纠正内容"

        # 逆转：不得以旧文本覆盖用户纠正（13.13 尾）
        k, _ = _keys()
        reversal = esvc.request_reversal(
            RequestReversalRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=k,
                original_proposal_id=bad["proposal_id"],
                reason="错误修订无依据",
            )
        ).resource_ids
        out = _run_release_pipeline(env, esvc, scope_id, actor_id, reversal["proposal_id"])
        assert out.resource_ids["result"] == "committed"

        with env.session_factory() as session:
            head = session.execute(
                text(
                    "SELECT content_text FROM core.claim_versions"
                    " WHERE claim_id = :c ORDER BY version_no DESC LIMIT 1"
                ),
                {"c": claim_id},
            ).scalar_one()
            assert head == "用户纠正内容", "用户纠正必须仍是当前头"
            checks = verify_reversal_effect(
                session,
                original_proposal_id=bad["proposal_id"],
                reversal_proposal_id=reversal["proposal_id"],
            )
        assert checks["ok"], checks
        assert checks["error_state_not_head"] is True
        assert checks["user_corrections_preserved"] is True
        assert checks["followup_evidence_preserved"] is True


def test_reversal_rejected_when_previous_text_missing(test_dsn, tmp_path):
    """hint 缺 previous_content_text：拒绝构造 REVISE 补偿并转人工（13.13 第 3 步）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        esvc = _esvc(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id, content="正确内容")
        segment_id = _seed_segment(env, scope_id)

        # 无补偿线索的错误修订：hint 非空但缺 previous_content_text
        spec = OperationSpec(
            operator=Operator.REVISE.value,
            target_type="claim",
            target_id=claim_id,
            expected_head_json={"version_no": 1},
            operation_payload_json={
                "content_text": "错误内容",
                "change_reason": "test_revise",
                "new_evidence": [
                    {
                        "segment_id": segment_id,
                        "polarity": "supports",
                        "directness": "direct",
                    }
                ],
            },
            compensation_hint_json={"manual_review_required": True},
        )
        bad = _propose_for_commit(
            env, svc, scope_id, actor_id, claim_id, segment_id, operations=[spec]
        )
        _run_release_pipeline(env, esvc, scope_id, actor_id, bad["proposal_id"])

        k, _ = _keys()
        with pytest.raises(InvariantViolationError) as excinfo:
            esvc.request_reversal(
                RequestReversalRequest(
                    scope_id=scope_id,
                    actor_id=actor_id,
                    idempotency_key=k,
                    original_proposal_id=bad["proposal_id"],
                    reason="缺少补偿线索",
                )
            )
        assert excinfo.value.context.get("reversal_blocked_needs_human") is True
        # 拒绝即回滚：不产生逆转记录，也不追加同文版本（非空转）
        with env.session_factory() as session:
            reversals = session.execute(
                text("SELECT count(*) FROM evolution.reversals")
            ).scalar_one()
        assert int(reversals) == 0


def test_verify_reversal_effect_fails_when_error_state_still_head(test_dsn, tmp_path):
    """错误状态仍是当前头时，语义验证失败并抛错（13.13 第 7 步）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        esvc = _esvc(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id, content="正确内容")
        segment_id = _seed_segment(env, scope_id)

        bad = _propose_for_commit(
            env,
            svc,
            scope_id,
            actor_id,
            claim_id,
            segment_id,
            operations=[
                _revise_spec(
                    claim_id,
                    1,
                    content="错误内容",
                    segment_id=segment_id,
                    previous="正确内容",
                )
            ],
        )
        _run_release_pipeline(env, esvc, scope_id, actor_id, bad["proposal_id"])

        with env.session_factory() as session:
            # 尚未逆转：错误内容仍是头 → 验证必须失败
            checks = verify_reversal_effect(
                session,
                original_proposal_id=bad["proposal_id"],
                reversal_proposal_id=bad["proposal_id"],
            )
            assert checks["ok"] is False
            assert checks["error_state_not_head"] is False
            with pytest.raises(InvariantViolationError):
                verify_reversal_effect(
                    session,
                    original_proposal_id=bad["proposal_id"],
                    reversal_proposal_id=bad["proposal_id"],
                    raise_on_failure=True,
                )
