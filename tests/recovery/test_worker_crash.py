"""Worker 崩溃与恢复测试（文档 12.2 尾、12.3、12.7、7.6、INV-014）。

覆盖：进程终止后租约过期恢复（7.6：模型已返回、提交前崩溃 → 新 Attempt 重算）；
启动恢复自身未完成 Attempt（12.2 尾）；僵尸 Worker 提交被围栏拒绝（INV-014：
过期围栏产生的规范副作用数为 0）；重复投递不产生重复规范副作用（12.1 幂等目标）；
优雅停机协议路径（12.7、3.6，模拟 handler）。
"""

from __future__ import annotations

import threading
from datetime import UTC, datetime

import pytest
from sqlalchemy import text

from agent_memory.domain.enums import JobStatus, JobType
from agent_memory.domain.errors import StaleLeaseError
from agent_memory.domain.ports import JobSpec
from agent_memory.infrastructure.adapters.clock import ManualClock
from agent_memory.infrastructure.adapters.idgen import IdGenerator
from agent_memory.infrastructure.db.job_queue import PostgresJobQueue
from agent_memory.workers.registry import HandlerRegistry
from agent_memory.workers.retry import RetryPolicy
from agent_memory.workers.runner import RunOutcome, WorkerRunner

pytestmark = [pytest.mark.recovery, pytest.mark.integration]

START = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)


@pytest.fixture()
def clock() -> ManualClock:
    return ManualClock(START)


@pytest.fixture()
def queue(db_engine, clock) -> PostgresJobQueue:
    return PostgresJobQueue(
        db_engine, clock=clock, idgen=IdGenerator(clock), retry_policy=RetryPolicy(seed=9)
    )


def _attempt_rows(db_engine, job_id: str):
    with db_engine.begin() as conn:
        return [
            (r[0], r[1], r[2])
            for r in conn.execute(
                text(
                    "SELECT attempt_no, status, worker_id FROM ops.job_attempts"
                    " WHERE job_id = :id ORDER BY attempt_no"
                ),
                {"id": job_id},
            ).fetchall()
        ]


def _succeeded_attempts(db_engine, job_id: str) -> int:
    with db_engine.begin() as conn:
        return int(
            conn.execute(
                text(
                    "SELECT count(*) FROM ops.job_attempts"
                    " WHERE job_id = :id AND status = 'succeeded'"
                ),
                {"id": job_id},
            ).scalar()
        )


def _make_runner(queue, registry, *, worker_id: str, **kwargs) -> WorkerRunner:
    return WorkerRunner(
        queue=queue,
        registry=registry,
        worker_id=worker_id,
        heartbeat_seconds=30.0,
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
# 进程终止后租约过期恢复（7.6、12.3）
# --------------------------------------------------------------------------- #
def test_lease_expiry_recovery_after_process_kill(db_engine, clock, queue):
    """进程终止（无 complete）后租约过期，由其他 Worker 重算恢复。"""
    registry = HandlerRegistry()
    registry.register(JobType.ARTIFACT_PARSE, lambda ctx: {"ok": True})
    runner_b = _make_runner(queue, registry, worker_id="w2")

    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    # 模拟 w1 领取后进程被强制终止：不 complete、不 fail（不得视为成功或永久失败，12.7）
    _claim_mine(queue, job_id, worker="w1", lease=5)
    clock.advance(10)  # 租约过期

    report = _run_mine(runner_b, job_id)
    assert report.outcome is RunOutcome.SUCCEEDED
    rec = queue.get(job_id)
    assert rec is not None and rec.status is JobStatus.SUCCEEDED
    assert rec.attempt_count == 2  # 新 Attempt 重算（7.6）
    # 历史保留：旧 Attempt 关 superseded，新 Attempt 成功
    assert _attempt_rows(db_engine, job_id) == [
        (1, "superseded", "w1"),
        (2, "succeeded", "w2"),
    ]


def test_startup_recovery_releases_own_unfinished_attempts(db_engine, clock, queue):
    """Worker 启动恢复自身未完成 Attempt 并检查租约（12.2 尾）。"""
    registry = HandlerRegistry()
    registry.register(JobType.ARTIFACT_PARSE, lambda ctx: {"ok": True})
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    _claim_mine(queue, job_id, worker="w1", lease=30)

    runner = _make_runner(queue, registry, worker_id="w1")
    report = runner.recover_startup()
    assert report == {"requeued": 1, "closed": 1}
    rec = queue.get(job_id)
    assert rec is not None
    assert rec.status is JobStatus.RETRY_WAIT  # 释放回可领取态
    assert rec.lease_owner is None
    assert _attempt_rows(db_engine, job_id) == [(1, "interrupted", "w1")]

    # 恢复后重跑成功
    report = _run_mine(runner, job_id)
    assert report.outcome is RunOutcome.SUCCEEDED
    assert queue.get(job_id).status is JobStatus.SUCCEEDED
    assert _attempt_rows(db_engine, job_id)[1][1] == "succeeded"


def test_startup_recovery_closes_lost_attempts(db_engine, clock, queue):
    """租约已易主：本 Worker 的僵尸 Attempt 关 lost，不触碰他人任务（12.2 尾）。"""
    registry = HandlerRegistry()
    registry.register(JobType.ARTIFACT_PARSE, lambda ctx: {"ok": True})
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    _claim_mine(queue, job_id, worker="w1", lease=30)

    # 模拟租约易主但旧 Attempt 未闭环的崩溃窗口（围栏已递增、租约归他人）
    with db_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE ops.jobs SET fence_token = fence_token + 1, lease_owner = 'w2'"
                " WHERE job_id = :id"
            ),
            {"id": job_id},
        )

    runner_a = _make_runner(queue, registry, worker_id="w1")
    report = runner_a.recover_startup()
    assert report == {"requeued": 0, "closed": 1}
    rec = queue.get(job_id)
    assert rec is not None and rec.status is JobStatus.RUNNING and rec.lease_owner == "w2"
    assert _attempt_rows(db_engine, job_id)[0][1] == "lost"


# --------------------------------------------------------------------------- #
# 僵尸提交（INV-014）
# --------------------------------------------------------------------------- #
def test_zombie_submit_rejected_after_recovery(db_engine, clock, queue):
    """崩溃前的僵尸 Worker 提交被围栏拒绝，规范副作用数为 0（INV-014）。"""
    registry = HandlerRegistry()
    registry.register(JobType.ARTIFACT_PARSE, lambda ctx: {"by": "rerun"})
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    h_old = _claim_mine(queue, job_id, worker="w1", lease=30)

    runner = _make_runner(queue, registry, worker_id="w1")
    assert runner.recover_startup() == {"requeued": 1, "closed": 1}
    report = _run_mine(runner, job_id)
    assert report.outcome is RunOutcome.SUCCEEDED

    # 崩溃前的提交全部被围栏拒绝
    with pytest.raises(StaleLeaseError):
        queue.complete(h_old, result={"zombie": True})
    with pytest.raises(StaleLeaseError):
        queue.fail(h_old, error_code="Z", error_detail={}, retryable=True)

    rec = queue.get(job_id)
    assert rec is not None and rec.status is JobStatus.SUCCEEDED
    # 规范副作用只来自新 Attempt（succeeded 数为 1，僵尸贡献 0）
    assert _succeeded_attempts(db_engine, job_id) == 1
    assert _attempt_rows(db_engine, job_id)[0][1] == "interrupted"


# --------------------------------------------------------------------------- #
# 重复投递（12.1 幂等目标）
# --------------------------------------------------------------------------- #
def test_redelivery_no_duplicate_canonical_side_effects(db_engine, clock, queue):
    """重复投递不产生重复规范副作用：handler 以幂等键执行规范写入。"""
    canonical: dict[str, str] = {}
    runs: list[str] = []

    def handler(ctx):
        key = ctx.payload["canonical_key"]
        runs.append(key)
        first = key not in canonical
        if first:
            # 模拟唯一键幂等写入（INSERT ... ON CONFLICT DO NOTHING，7.4）
            canonical[key] = "written"
        return {"first": first}

    registry = HandlerRegistry()
    registry.register(JobType.ARTIFACT_PARSE, handler)
    runner = _make_runner(queue, registry, worker_id="w2")

    job_id = queue.enqueue(
        JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={"canonical_key": "k1"})
    )
    h_old = _claim_mine(queue, job_id, worker="w1", lease=5)
    clock.advance(10)  # 崩溃后租约过期，任务重复投递
    h_new = _claim_mine(queue, job_id, worker="w2", lease=30)

    # 旧 Attempt 的计算结果照常执行但提交被丢弃（模型已返回、提交前崩溃，7.6）
    report_old = runner.execute_handle(h_old)
    assert report_old.outcome is RunOutcome.DISCARDED_STALE
    # 新 Attempt 重算：幂等键阻止重复规范副作用
    report_new = runner.execute_handle(h_new)
    assert report_new.outcome is RunOutcome.SUCCEEDED

    assert runs == ["k1", "k1"]  # handler 至少一次重复执行（至少一次投递语义）
    assert canonical == {"k1": "written"}  # 规范副作用恰好一次
    assert queue.get(job_id).status is JobStatus.SUCCEEDED
    assert _succeeded_attempts(db_engine, job_id) == 1


# --------------------------------------------------------------------------- #
# 优雅停机（12.7、3.6）
# --------------------------------------------------------------------------- #
def test_graceful_shutdown_protocol(db_engine, clock, queue):
    """优雅停机：停止领取 → 等待检查点 → 长任务释放租约 → 迟到结果被丢弃。"""
    started = threading.Event()
    release = threading.Event()

    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))

    def handler(ctx):
        if ctx.job_id != job_id:
            return {"skip": True}  # 共享测试库防御：他人任务快速跳过
        started.set()
        release.wait(10)  # 长任务：停机时未到检查点
        return {"late": True}

    registry = HandlerRegistry()
    registry.register(JobType.ARTIFACT_PARSE, handler, lease_seconds=60)
    runner = _make_runner(
        queue, registry, worker_id="w1", drain_timeout_seconds=0.3
    )

    loop = threading.Thread(target=runner.run_forever, daemon=True)
    loop.start()
    assert started.wait(5)

    report = runner.shutdown()
    assert report.stopped_claiming is True
    assert job_id not in report.still_running  # 长任务租约已释放（可释放租约，12.7）

    rec = queue.get(job_id)
    assert rec is not None
    assert rec.status is JobStatus.RETRY_WAIT  # 其他 Worker 可续跑
    assert rec.lease_owner is None
    assert _attempt_rows(db_engine, job_id) == [(1, "interrupted", "w1")]

    # 停机后不再领取新 Job（12.7）
    assert runner.run_once() == []

    # 长任务迟到结果被围栏丢弃：不得当作成功或永久失败（12.7、INV-014）
    release.set()
    loop.join(10)
    assert not loop.is_alive()
    rec = queue.get(job_id)
    assert rec is not None and rec.status is JobStatus.RETRY_WAIT
    assert _succeeded_attempts(db_engine, job_id) == 0
