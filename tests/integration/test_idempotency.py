"""幂等协议集成测试（文档 7.4、5.6、6.13；真实 PostgreSQL）。

- 同键同哈希 → 返回首次结果，不新增事件、任务或修订；
- 同键不同哈希 → 409 IDEMPOTENCY_CONFLICT；
- 同键同哈希执行中 → pending（不重复提交）；
- 首次记录与规范提交同事务：提交前崩溃 → 无记录、无部分提交。
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

from agent_memory.application.dto import CreateClaimRequest, RecomputeBeliefRequest
from agent_memory.domain.errors import IdempotencyConflictError
from integration import app_env, command_service, seed_scope_actor

pytestmark = pytest.mark.integration

@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    from integration import truncate_all

    truncate_all(db_engine)
    yield



def test_same_key_same_hash_replays_first_result(test_dsn, tmp_path):
    """同键同哈希：返回原结果（含 event_seq），不新增事件（7.4）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        req = CreateClaimRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key="idem-1",
            subject_key="s1",
            content_text="幂等声明",
        )
        first = svc.create_claim(req)
        second = svc.create_claim(req)
        assert second.command_id == first.command_id
        assert second.resource_ids == first.resource_ids
        assert second.event_seq == first.event_seq
        assert second.idempotency_key == first.idempotency_key
        with env.session_factory() as session:
            events = session.execute(
                text(
                    "SELECT count(*) FROM core.domain_events"
                    " WHERE idempotency_key LIKE 'idem-1%'"
                )
            ).scalar_one()
            claims = session.execute(
                text("SELECT count(*) FROM core.claims WHERE scope_id = :sid"),
                {"sid": scope_id},
            ).scalar_one()
        assert claims == 1  # 不新增规范记录
        # 仅首次命令的 ClaimCreated + ClaimVersionAppended（按幂等键前缀计数）
        assert events == 2


def test_same_key_different_hash_conflicts(test_dsn, tmp_path):
    """同键不同哈希 → 409 IDEMPOTENCY_CONFLICT（7.4、5.6）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        req = CreateClaimRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key="idem-2",
            subject_key="s2",
            content_text="第一个载荷",
        )
        svc.create_claim(req)
        with pytest.raises(IdempotencyConflictError) as exc_info:
            svc.create_claim(req.model_copy(update={"content_text": "不同载荷"}))
        assert exc_info.value.error_code == "IDEMPOTENCY_CONFLICT"
        assert exc_info.value.http_status == 409


def test_same_key_in_progress_returns_pending(test_dsn, tmp_path):
    """同键同哈希、命令执行中 → 返回 pending，不重复提交（7.4）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        req = CreateClaimRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key="idem-3",
            subject_key="s3",
            content_text="执行中载荷",
        )
        first = svc.create_claim(req)
        # 把已完成记录改回 pending（模拟同键命令仍在执行的可见状态）
        with env.session_factory() as session:
            session.execute(
                text(
                    "UPDATE ops.idempotency_records SET state = 'pending',"
                    " result_json = NULL, completed_at = NULL"
                    " WHERE idempotency_key = :key"
                ),
                {"key": "idem-3"},
            )
            session.commit()
        with env.session_factory() as session:
            before = session.execute(
                text("SELECT count(*) FROM core.domain_events WHERE scope_id = :sid"),
                {"sid": scope_id},
            ).scalar_one()
        out = svc.create_claim(req)
        assert out.status == "pending"
        # pending 判定不产生任何新规范记录/事件
        with env.session_factory() as session:
            after = session.execute(
                text("SELECT count(*) FROM core.domain_events WHERE scope_id = :sid"),
                {"sid": scope_id},
            ).scalar_one()
        assert after == before  # 水位未推进
        assert out.resource_ids == first.resource_ids


def test_first_record_commits_with_command_or_rolls_back(test_dsn, tmp_path):
    """首次记录与规范提交同事务：整体回滚后无幂等记录（7.4）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env, fault_hook=_fail_at("after_body"))
        scope_id, actor_id = seed_scope_actor(
            command_service(env), env
        )
        req = CreateClaimRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key="idem-4",
            subject_key="s4",
            content_text="会回滚的载荷",
        )
        with pytest.raises(RuntimeError):
            svc.create_claim(req)
        with env.session_factory() as session:
            records = session.execute(
                text(
                    "SELECT count(*) FROM ops.idempotency_records"
                    " WHERE idempotency_key = 'idem-4'"
                )
            ).scalar_one()
            claims = session.execute(
                text("SELECT count(*) FROM core.claims WHERE scope_id = :sid"),
                {"sid": scope_id},
            ).scalar_one()
        assert records == 0  # 幂等记录随事务回滚
        assert claims == 0
        # 同键可正常重试（无残留记录阻塞）
        out = command_service(env).create_claim(req)
        assert out.status == "committed"


def test_recompute_is_idempotent_per_key(test_dsn, tmp_path):
    """重估命令同键重放不追加重复 BeliefRevision（7.4、11.6）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="idem-5",
                subject_key="s5", content_text="重估目标",
            )
        ).resource_ids["claim_id"]
        req = RecomputeBeliefRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key="recompute-1",
            claim_id=claim_id,
        )
        first = svc.recompute_belief(req)
        second = svc.recompute_belief(req)
        assert second.event_seq == first.event_seq
        with env.session_factory() as session:
            revisions = session.execute(
                text("SELECT count(*) FROM core.belief_revisions WHERE claim_id = :cid"),
                {"cid": claim_id},
            ).scalar_one()
        assert revisions == 1


# --------------------------------------------------------------------------- #
# 辅助
# --------------------------------------------------------------------------- #
def _fail_at(phase: str):
    def hook(fired: str) -> None:
        if fired == phase:
            raise RuntimeError(f"injected failure at {phase}")

    return hook
