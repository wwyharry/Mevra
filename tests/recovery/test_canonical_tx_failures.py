"""规范事务故障注入测试（文档 7.1、7.4、7.6、11.6；标记 recovery + integration）。

故障点与预期（7.6）：
- 规范记录写入后、事件写入前崩溃 → 整体回滚，无部分提交；
- 事件写入后、Job 写入前崩溃 → 同事务保证，全部回滚；
- 提交前任意崩溃 → 幂等记录一并回滚，同键可安全重试；
- 同键重复提交 → 无副作用（不新增事件/任务/修订）；
- 基线冲突 → 返回 BASELINE_CONFLICT，不覆盖他人修订（11.6）。
"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    CaptureArtifactRequest,
    CreateClaimRequest,
    RecomputeBeliefRequest,
    RegisterSourceRequest,
)
from agent_memory.domain.errors import BaselineConflictError
from integration import app_env, command_service, seed_scope_actor

pytestmark = [pytest.mark.recovery, pytest.mark.integration]

@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    from integration import truncate_all

    truncate_all(db_engine)
    yield


#: 规范事务各阶段（execute_canonical 的 fault_hook 阶段名）
PHASE_AFTER_BODY = "after_body"
PHASE_AFTER_EVENTS = "after_events"
PHASE_AFTER_JOBS = "after_jobs"
PHASE_BEFORE_COMMIT = "before_commit"
PHASE_BELIEF_AFTER_COLLECT = "belief_after_collect"


def test_crash_after_records_before_events_rolls_back_everything(test_dsn, tmp_path):
    """规范记录写入后、事件写入前崩溃 → 整体回滚无部分提交（7.1、7.6）。"""
    with app_env(test_dsn, tmp_path) as env:
        base = command_service(env)
        scope_id, actor_id = seed_scope_actor(base, env)
        svc = command_service(env, fault_hook=_fail_at(PHASE_AFTER_BODY))
        with pytest.raises(RuntimeError):
            svc.create_claim(
                CreateClaimRequest(
                    scope_id=scope_id,
                    actor_id=actor_id,
                    idempotency_key="crash-1",
                    subject_key="s1",
                    content_text="崩溃载荷",
                )
            )
        _assert_no_partial_commit(env, scope_id, "crash-1")


def test_crash_after_events_before_jobs_is_atomic(test_dsn, tmp_path):
    """事件写入后、Job 写入前崩溃 → 同事务保证，事件与记录全部回滚（7.1、7.6）。"""
    with app_env(test_dsn, tmp_path) as env:
        base = command_service(env)
        scope_id, actor_id = seed_scope_actor(base, env)
        svc = command_service(env, fault_hook=_fail_at(PHASE_AFTER_EVENTS))
        with pytest.raises(RuntimeError):
            svc.create_claim(
                CreateClaimRequest(
                    scope_id=scope_id,
                    actor_id=actor_id,
                    idempotency_key="crash-2",
                    subject_key="s2",
                    content_text="事件后崩溃",
                )
            )
        _assert_no_partial_commit(env, scope_id, "crash-2")


def test_crash_before_commit_rolls_back_jobs_and_checkpoint(test_dsn, tmp_path):
    """提交前崩溃：任务、检查点、幂等记录全部回滚（7.1 步骤 8—10 同事务）。"""
    with app_env(test_dsn, tmp_path) as env:
        base = command_service(env)
        scope_id, actor_id = seed_scope_actor(base, env)
        source_id = _source(base, scope_id, actor_id)
        before_watermark = env.ledger.last_committed_event_seq
        svc = command_service(env, fault_hook=_fail_at(PHASE_BEFORE_COMMIT))
        with pytest.raises(RuntimeError):
            svc.capture_artifact(
                CaptureArtifactRequest(
                    scope_id=scope_id,
                    actor_id=actor_id,
                    idempotency_key="crash-3",
                    source_id=source_id,
                    media_type="text/plain",
                    content_base64="aGVsbG8=",  # "hello"
                )
            )
        _assert_no_partial_commit(env, scope_id, "crash-3")
        with env.session_factory() as session:
            jobs = session.execute(
                text("SELECT count(*) FROM ops.jobs WHERE scope_id = :sid"),
                {"sid": scope_id},
            ).scalar_one()
            checkpoint = session.execute(
                text(
                    "SELECT last_committed_event_seq FROM ops.ledger_checkpoints"
                    " WHERE checkpoint_name = 'canonical'"
                )
            ).scalar_one_or_none()
        assert jobs == 0  # 任务与规范提交同事务
        assert checkpoint is None or int(checkpoint) == before_watermark  # 水位未推进


def test_duplicate_submission_after_success_has_no_side_effects(test_dsn, tmp_path):
    """同键重复提交无副作用：不新增事件、任务或修订（7.4）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        req = CreateClaimRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key="dup-1",
            subject_key="s3",
            content_text="重复提交",
        )
        first = svc.create_claim(req)
        with env.session_factory() as session:
            events_before = session.execute(
                text("SELECT count(*) FROM core.domain_events WHERE scope_id = :sid"),
                {"sid": scope_id},
            ).scalar_one()
        second = svc.create_claim(req)
        assert second.resource_ids == first.resource_ids
        with env.session_factory() as session:
            counts = session.execute(
                text(
                    "SELECT (SELECT count(*) FROM core.domain_events WHERE scope_id = :sid),"
                    " (SELECT count(*) FROM core.claims WHERE scope_id = :sid),"
                    " (SELECT count(*) FROM core.claim_versions WHERE scope_id = :sid),"
                    " (SELECT count(*) FROM ops.jobs WHERE scope_id = :sid),"
                    " (SELECT count(*) FROM core.belief_revisions WHERE scope_id = :sid)"
                ),
                {"sid": scope_id},
            ).one()
        assert counts[0] == events_before  # 事件零新增
        assert counts[1] == 1 and counts[2] == 1
        assert counts[3] == 0 and counts[4] == 0
        # 重复提交（含任意次重试）都是安全的
        third = command_service(env).create_claim(req)
        assert third.event_seq == first.event_seq


def test_belief_baseline_conflict_does_not_overwrite(test_dsn, tmp_path):
    """基线冲突返回 BASELINE_CONFLICT，不覆盖他人修订（11.6、7.6）。"""
    with app_env(test_dsn, tmp_path) as env:
        base = command_service(env)
        scope_id, actor_id = seed_scope_actor(base, env)
        claim = base.create_claim(
            CreateClaimRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key="bl-1",
                subject_key="s4",
                content_text="基线冲突目标",
            )
        ).resource_ids
        competing_revision_id = str(uuid.uuid4())

        def hook(fired: str) -> None:
            if fired == PHASE_BELIEF_AFTER_COLLECT:
                # 收集后、锁头前：另一写者提交新信念头（模拟并发合法修订）
                _insert_competing_revision(
                    env, scope_id, claim, competing_revision_id
                )

        svc = command_service(env, fault_hook=hook)
        with pytest.raises(BaselineConflictError):
            svc.recompute_belief(
                RecomputeBeliefRequest(
                    scope_id=scope_id,
                    actor_id=actor_id,
                    idempotency_key="bl-2",
                    claim_id=claim["claim_id"],
                )
            )
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT belief_revision_id, previous_revision_id"
                    " FROM core.belief_revisions WHERE claim_id = :cid ORDER BY event_seq"
                ),
                {"cid": claim["claim_id"]},
            ).fetchall()
        # 不覆盖：仅并发写者的修订存在，本次命令零写入
        assert len(rows) == 1
        assert str(rows[0][0]) == competing_revision_id
        assert rows[0][1] is None


# --------------------------------------------------------------------------- #
# 辅助
# --------------------------------------------------------------------------- #
def _fail_at(phase: str):
    def hook(fired: str) -> None:
        if fired == phase:
            raise RuntimeError(f"injected crash at {phase}")

    return hook


def _assert_no_partial_commit(env, scope_id: str, cmd_key: str) -> None:
    """崩溃后无任何部分提交：规范记录/事件/任务/幂等记录全部为空（按命令键与 Scope）。"""
    with env.session_factory() as session:
        counts = session.execute(
            text(
                "SELECT (SELECT count(*) FROM core.claims WHERE scope_id = :sid),"
                " (SELECT count(*) FROM core.claim_versions WHERE scope_id = :sid),"
                " (SELECT count(*) FROM core.domain_events"
                "  WHERE idempotency_key LIKE :key),"
                " (SELECT count(*) FROM ops.jobs WHERE scope_id = :sid),"
                " (SELECT count(*) FROM ops.idempotency_records"
                "  WHERE idempotency_key = :exact),"
                " (SELECT count(*) FROM core.artifacts WHERE scope_id = :sid)"
            ),
            {"sid": scope_id, "key": f"{cmd_key}%", "exact": cmd_key},
        ).one()
    assert counts == (0, 0, 0, 0, 0, 0), f"partial commit detected: {counts}"


def _source(svc, scope_id: str, actor_id: str) -> str:
    return svc.register_source(
        RegisterSourceRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"src-{uuid.uuid4()}",
            source_type="user",
        )
    ).resource_ids["source_id"]


def _insert_competing_revision(env, scope_id: str, claim: dict, revision_id: str) -> None:
    """独立连接提交一条并发 BeliefRevision（事件序号取自账本序列）。"""
    engine = env.session_factory.kw["bind"]
    with engine.begin() as conn:
            seq = conn.execute(text("SELECT nextval('ops.ledger_event_seq')")).scalar_one()
            conn.execute(
                text(
                    "INSERT INTO core.belief_revisions"
                    " (belief_revision_id, claim_id, claim_version_id, scope_id,"
                    "  previous_revision_id, epistemic_status, verification_status,"
                    "  availability_status, confidence, calibration_context_id,"
                    "  reason_code, rationale_json, attribution_record_id, event_seq, recorded_at)"
                    " VALUES (:rid, :cid, :cvid, :sid, NULL, 'supported', 'unverified',"
                    "  'active', NULL, NULL, 'concurrent', '{}'::jsonb, NULL, :seq, now())"
                ),
                {
                    "rid": revision_id,
                    "cid": claim["claim_id"],
                    "cvid": claim["claim_version_id"],
                    "sid": scope_id,
                    "seq": seq,
                },
            )

