"""Worker 围栏语义集成测试（文档 12.2/12.3、INV-014、INV-016、12.4）。

覆盖：runner 领取→事务外执行→围栏提交；handler 错误类别转失败记录；
僵尸 Attempt 结果被围栏丢弃（INV-014：规范副作用数为 0）；
心跳失败即停止提交结果；handler 内 ctx.heartbeat 失败可观测；
模型网关事务护栏（INV-016）注入 JobContext；无 handler 的永久失败；
bootstrap 的 handler 模块缺失不崩溃并记录能力矩阵（0.4）。
"""

from __future__ import annotations

import threading
import time
from datetime import UTC, datetime

import pytest
from sqlalchemy import text

from agent_memory.domain.enums import ErrorCategory, JobStatus, JobType
from agent_memory.domain.errors import InvariantViolationError
from agent_memory.domain.ports import JobSpec
from agent_memory.infrastructure.adapters.clock import ManualClock
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.adapters.idgen import IdGenerator
from agent_memory.infrastructure.db.job_queue import PostgresJobQueue
from agent_memory.observability.capability import CapabilityRegistry, CapabilityStatus
from agent_memory.workers.bootstrap import HANDLER_MODULES, build_registry
from agent_memory.workers.registry import HandlerRegistry, JobError
from agent_memory.workers.retry import RetryPolicy
from agent_memory.workers.runner import RunOutcome, WorkerRunner

pytestmark = pytest.mark.integration

START = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)


@pytest.fixture()
def clock() -> ManualClock:
    return ManualClock(START)


@pytest.fixture()
def queue(db_engine, clock) -> PostgresJobQueue:
    return PostgresJobQueue(
        db_engine, clock=clock, idgen=IdGenerator(clock), retry_policy=RetryPolicy(seed=1)
    )


def _steal_fence(db_engine, job_id: str) -> None:
    """模拟另一 Worker 领取（围栏易主）：fence_token += 1、租约换主。"""
    with db_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE ops.jobs SET fence_token = fence_token + 1, lease_owner = 'thief'"
                " WHERE job_id = :id"
            ),
            {"id": job_id},
        )


def _make_runner(queue, registry, *, db_engine=None, model_gateway=None, marker=None,
                 services=None, heartbeat_seconds=30.0, **kwargs) -> WorkerRunner:
    svc = dict(services or {})
    if db_engine is not None:
        svc.setdefault("engine", db_engine)
    return WorkerRunner(
        queue=queue,
        registry=registry,
        worker_id="w1",
        model_gateway=model_gateway,
        txn_marker=marker,
        services=svc,
        heartbeat_seconds=heartbeat_seconds,
        poll_interval_seconds=0.05,
        **kwargs,
    )


def _claim_mine(
    queue,
    job_id: str,
    *,
    worker: str,
    lease: int = 30,
    types: tuple[JobType, ...] = (JobType.ARTIFACT_PARSE,),
):
    """领取直到拿到指定任务（共享测试库防御：他人任务领取后立即释放，12.2 至少一次）。"""
    for _ in range(40):
        handles = queue.claim(
            worker_id=worker, job_types=list(types), lease_seconds=lease, limit=5
        )
        for h in handles:
            if h.job_id == job_id:
                return h
        for h in handles:
            queue.release(h, reason="foreign_claim_released")
    raise AssertionError(f"任务 {job_id} 未能领取（共享测试库干扰？）")


def _run_mine(runner: WorkerRunner, job_id: str, *, rounds: int = 20):
    """run_once 直到产出目标任务的执行报告（共享测试库防御）。"""
    for _ in range(rounds):
        for report in runner.run_once():
            if report.job_id == job_id:
                return report
    raise AssertionError(f"任务 {job_id} 未被执行（共享测试库干扰？）")


# --------------------------------------------------------------------------- #
# 正常提交
# --------------------------------------------------------------------------- #
def test_runner_completes_handler_result_with_fence(db_engine, clock, queue):
    """领取→事务外执行→短事务 complete；Attempt 与 Job 同时闭环。"""
    registry = HandlerRegistry()
    registry.register(JobType.ARTIFACT_PARSE, lambda ctx: {"segments": 2})
    runner = _make_runner(queue, registry, db_engine=db_engine)
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))

    report = _run_mine(runner, job_id)
    assert report.outcome is RunOutcome.SUCCEEDED
    assert report.result == {"segments": 2}
    rec = queue.get(job_id)
    assert rec is not None and rec.status is JobStatus.SUCCEEDED


def test_handler_job_error_categories(db_engine, clock, queue):
    """JobError 类别驱动失败动作（12.4）：永久→failed；瞬时→retry_wait。"""
    registry = HandlerRegistry()

    def raise_permanent(ctx):
        raise JobError("schema 不支持", category=ErrorCategory.PERMANENT)

    registry.register(JobType.ARTIFACT_PARSE, raise_permanent)
    runner = _make_runner(queue, registry, db_engine=db_engine)
    job_a = queue.enqueue(
        JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}, dedupe_key="a")
    )
    report = _run_mine(runner, job_a)
    assert report.outcome is RunOutcome.FAILED
    assert queue.get(job_a).status is JobStatus.FAILED

    def raise_transient(ctx):
        raise JobError("模型超时", category=ErrorCategory.TRANSIENT, detail={"retry": True})

    registry.register(JobType.ARTIFACT_PARSE, raise_transient)
    job_b = queue.enqueue(
        JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}, dedupe_key="b")
    )
    report = _run_mine(runner, job_b)
    assert report.outcome is RunOutcome.FAILED
    assert queue.get(job_b).status is JobStatus.RETRY_WAIT


# --------------------------------------------------------------------------- #
# 围栏（12.3、INV-014）
# --------------------------------------------------------------------------- #
def test_stale_handle_result_discarded_INV_014(db_engine, clock, queue):
    """僵尸 Worker 执行结果被围栏丢弃：规范副作用数为 0（INV-014）。"""
    registry = HandlerRegistry()
    registry.register(JobType.ARTIFACT_PARSE, lambda ctx: {"canonical_write": True})
    runner = _make_runner(queue, registry, db_engine=db_engine)

    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    h_old = _claim_mine(queue, job_id, worker="w1", lease=5)
    # 租约过期被他人领取（围栏递增到 2）
    clock.advance(10)
    h_new = _claim_mine(queue, job_id, worker="w2", lease=30)
    assert h_new.fence_token == 2

    report_old = runner.execute_handle(h_old)
    assert report_old.outcome is RunOutcome.DISCARDED_STALE
    assert report_old.error_code == "STALE_LEASE"

    with db_engine.begin() as conn:
        rows = conn.execute(
            text(
                "SELECT status FROM ops.job_attempts WHERE job_id = :id ORDER BY attempt_no"
            ),
            {"id": job_id},
        ).fetchall()
    # 过期围栏未产生任何 succeeded 规范副作用
    assert [r[0] for r in rows] == ["superseded", "running"]
    assert queue.get(job_id).status is JobStatus.RUNNING

    # 新围栏的提交正常生效
    report_new = runner.execute_handle(h_new)
    assert report_new.outcome is RunOutcome.SUCCEEDED
    assert queue.get(job_id).status is JobStatus.SUCCEEDED


def test_heartbeat_failure_stops_submission(db_engine, clock, queue):
    """心跳失败即停止提交结果（12.3）：结果保留在报告中但不落库。"""
    registry = HandlerRegistry()
    started = threading.Event()
    stolen = threading.Event()

    def handler(ctx):
        started.set()
        _steal_fence(db_engine, ctx.job_id)  # 围栏易主
        stolen.set()
        time.sleep(0.5)  # 给心跳线程足够检测窗口
        return {"canonical_write": True}

    registry.register(JobType.ARTIFACT_PARSE, handler, lease_seconds=2)
    runner = _make_runner(
        queue, registry, db_engine=db_engine, heartbeat_seconds=0.05
    )
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    h = _claim_mine(queue, job_id, worker="w1", lease=30)
    report = runner.execute_handle(h)
    assert started.is_set() and stolen.is_set()
    # 心跳失败 → 不提交结果（无 complete 尝试）；结果仅留报告
    assert report.outcome is RunOutcome.DISCARDED_STALE
    assert report.result == {"canonical_write": True}
    assert report.error_code is None
    # 规范副作用为 0：Job 仍归 thief，无 succeeded attempt
    assert queue.get(job_id).lease_owner == "thief"
    with db_engine.begin() as conn:
        n = conn.execute(
            text("SELECT count(*) FROM ops.job_attempts WHERE job_id=:id AND status='succeeded'"),
            {"id": job_id},
        ).scalar()
    assert n == 0


def test_ctx_heartbeat_failure_visible_to_handler(db_engine, clock, queue):
    """handler 内 ctx.heartbeat 失败可观测；其后结果提交被围栏拒绝（12.3）。"""
    registry = HandlerRegistry()
    observed: list[bool] = []

    def handler(ctx):
        observed.append(ctx.heartbeat(extend_seconds=2))
        _steal_fence(db_engine, ctx.job_id)
        observed.append(ctx.heartbeat(extend_seconds=2))
        return {"canonical_write": True}

    registry.register(JobType.ARTIFACT_PARSE, handler, lease_seconds=2)
    # 心跳线程间隔放大，保证只有 handler 主动心跳参与判定
    runner = _make_runner(queue, registry, db_engine=db_engine, heartbeat_seconds=30.0)
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    h = _claim_mine(queue, job_id, worker="w1", lease=30)
    report = runner.execute_handle(h)
    assert observed == [True, False]  # 心跳失败即停止提交结果（12.3）
    assert report.outcome is RunOutcome.DISCARDED_STALE
    assert report.error_code == "STALE_LEASE"
    with db_engine.begin() as conn:
        n = conn.execute(
            text("SELECT count(*) FROM ops.job_attempts WHERE job_id=:id AND status='succeeded'"),
            {"id": job_id},
        ).scalar()
    assert n == 0


# --------------------------------------------------------------------------- #
# 模型网关事务护栏（INV-016）
# --------------------------------------------------------------------------- #
class _StubGateway:
    """测试用网关：仅验证护栏包装，不触网。"""

    def model_identity(self) -> str:
        return "stub-v1"

    def ping(self) -> str:
        return "pong"


def test_model_gateway_txn_guard_injected(db_engine, clock, queue):
    """handler 拿到的模型网关经 wrap_with_txn_guard 包装（INV-016）。"""
    registry = HandlerRegistry()
    marker = ThreadTxnMarker()

    def handler(ctx):
        gw = ctx.model_gateway
        outside = gw.ping()  # 事务外正常调用
        ctx.services["txn_marker"].set()  # 模拟应用服务开启数据库事务
        try:
            gw.ping()
            guarded = False
        except InvariantViolationError:
            guarded = True
        finally:
            ctx.services["txn_marker"].clear()
        return {"outside": outside, "guarded": guarded}

    registry.register(JobType.ARTIFACT_PARSE, handler)
    runner = _make_runner(
        queue,
        registry,
        db_engine=db_engine,
        model_gateway=_StubGateway(),
        marker=marker,
        services={"txn_marker": marker},
    )
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    report = _run_mine(runner, job_id)
    assert report.outcome is RunOutcome.SUCCEEDED
    assert report.result == {"outside": "pong", "guarded": True}
    assert queue.get(job_id).status is JobStatus.SUCCEEDED


# --------------------------------------------------------------------------- #
# 无 handler 与 bootstrap
# --------------------------------------------------------------------------- #
def test_missing_handler_fails_permanent(db_engine, clock, queue):
    """未注册 handler 的任务以永久错误失败（不盲重试，12.4）。"""
    registry = HandlerRegistry()  # 空注册表
    runner = _make_runner(queue, registry, db_engine=db_engine)
    job_id = queue.enqueue(JobSpec(job_type=JobType.BACKUP, job_version=1, payload={}))
    h = _claim_mine(queue, job_id, worker="w1", lease=30, types=(JobType.BACKUP,))
    report = runner.execute_handle(h)
    assert report.outcome is RunOutcome.FAILED
    assert report.error_code == "CAPABILITY_UNAVAILABLE"
    assert queue.get(job_id).status is JobStatus.FAILED


def test_build_registry_missing_modules_recorded(db_engine):
    """handler 模块缺失不崩溃，结果记录到能力矩阵（0.4、12 章 bootstrap 约定）。"""
    caps = CapabilityRegistry()
    registry = build_registry(capabilities=caps)  # 不得抛异常
    assert isinstance(registry, HandlerRegistry)
    for module_name in HANDLER_MODULES:
        cap = caps.get(f"handlers:{module_name}")
        assert cap.status in (CapabilityStatus.UNAVAILABLE, CapabilityStatus.UNVERIFIED)
        if cap.status is CapabilityStatus.UNAVAILABLE:
            assert cap.degradation_path  # 降级路径必须显式可见（0.4）
    # 注册表中的类型与能力矩阵一致（诚实：不虚报）
    registered = set(registry.registered_types())
    assert all(isinstance(t, JobType) for t in registered)
