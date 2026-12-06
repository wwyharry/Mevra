"""任务队列集成测试（文档 12.2 领取协议、12.3 租约/心跳/围栏、12.4 重试/毒任务、6.13）。

覆盖：领取协议（attempt_count/fence_token 递增、JobAttempt 同事务）、心跳延长租约、
围栏拒绝（INV-014：过期围栏产生的规范副作用数为 0）、dedupe 活跃去重（部分唯一索引）、
过期租约被他人领取、max_attempts→dead、退避可复现、并发领取不重复投递、
Scheduler 扫描器去重与单实例锁（3.5、12.6）。
"""

from __future__ import annotations

import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from agent_memory.domain.enums import ErrorCategory, JobStatus, JobType
from agent_memory.domain.errors import StaleLeaseError
from agent_memory.domain.ports import IdGenerator as IdGenProto
from agent_memory.domain.ports import JobSpec, LeaseHandle
from agent_memory.infrastructure.adapters.clock import ManualClock
from agent_memory.infrastructure.adapters.idgen import IdGenerator
from agent_memory.infrastructure.db.job_queue import PostgresJobQueue
from agent_memory.workers.retry import RetryPolicy
from agent_memory.workers.scheduler import SCANNER_SPECS, TaskScheduler

pytestmark = pytest.mark.integration

#: 确定性起点：与各扫描器窗口对齐，保证 scheduler 去重断言稳定
START = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)


@pytest.fixture()
def clock() -> ManualClock:
    return ManualClock(START)


@pytest.fixture()
def queue(db_engine, clock) -> PostgresJobQueue:
    return PostgresJobQueue(
        db_engine,
        clock=clock,
        idgen=IdGenerator(clock),
        retry_policy=RetryPolicy(base_seconds=2, cap_seconds=300, seed=42),
    )


def _job_row(db_engine, job_id: str):
    with db_engine.begin() as conn:
        return conn.execute(
            text(
                "SELECT status, fence_token, attempt_count, lease_owner, lease_expires_at,"
                " available_at, last_error_code, max_attempts"
                " FROM ops.jobs WHERE job_id = :id"
            ),
            {"id": uuid.UUID(job_id)},
        ).first()


def _attempt_rows(db_engine, job_id: str):
    with db_engine.begin() as conn:
        return [
            (r[0], r[1], r[2], r[3], r[4], r[5])
            for r in conn.execute(
                text(
                    "SELECT attempt_no, fence_token, status, error_code, worker_id, metrics_json"
                    " FROM ops.job_attempts WHERE job_id = :id ORDER BY attempt_no"
                ),
                {"id": uuid.UUID(job_id)},
            ).fetchall()
        ]


def _count_jobs(
    db_engine, *, dedupe_key: str | None = None, dedupe_prefix: str | None = None
) -> int:
    with db_engine.begin() as conn:
        if dedupe_key is not None:
            row = conn.execute(
                text("SELECT count(*) FROM ops.jobs WHERE dedupe_key = :k"), {"k": dedupe_key}
            ).first()
        elif dedupe_prefix is not None:
            row = conn.execute(
                text("SELECT count(*) FROM ops.jobs WHERE dedupe_key LIKE :p"),
                {"p": dedupe_prefix + "%"},
            ).first()
        else:
            row = conn.execute(text("SELECT count(*) FROM ops.jobs")).first()
    return int(row[0])


def _claim(
    queue: PostgresJobQueue,
    worker: str,
    *,
    lease: int = 30,
    limit: int = 5,
    types: tuple[JobType, ...] = (JobType.ARTIFACT_PARSE,),
):
    return queue.claim(
        worker_id=worker,
        job_types=list(types),
        lease_seconds=lease,
        limit=limit,
    )


def _claim_mine(
    queue: PostgresJobQueue,
    job_id: str,
    *,
    worker: str,
    lease: int = 30,
    types: tuple[JobType, ...] = (JobType.ARTIFACT_PARSE,),
):
    """领取直到拿到指定任务（共享测试库防御：他人任务领取后立即释放，12.2 至少一次）。"""
    for _ in range(40):
        handles = _claim(queue, worker, lease=lease, types=types)
        for h in handles:
            if h.job_id == job_id:
                return h
        for h in handles:
            queue.release(h, reason="foreign_claim_released")
    raise AssertionError(f"任务 {job_id} 未能领取（共享测试库干扰？）")


def _mine_not_claimable(queue: PostgresJobQueue, job_id: str, *, worker: str) -> bool:
    """断言指定任务当前不可被领取（他人可领取任务不影响该断言）。"""
    handles = _claim(queue, worker)
    claimed = False
    for h in handles:
        if h.job_id == job_id:
            claimed = True
        queue.release(h, reason="probe_released")
    return not claimed


# --------------------------------------------------------------------------- #
# 领取协议（12.2）
# --------------------------------------------------------------------------- #
def test_enqueue_claim_complete_protocol(db_engine, clock, queue):
    """领取协议：attempt_count/fence_token 递增、JobAttempt 同事务、短事务提交。"""
    job_id = queue.enqueue(
        JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={"artifact_id": "a1"})
    )
    rec = queue.get(job_id)
    assert rec is not None
    assert rec.status is JobStatus.QUEUED
    assert rec.attempt_count == 0 and rec.fence_token == 0

    h = _claim_mine(queue, job_id, worker="w1")
    assert h.job_id == job_id and h.worker_id == "w1" and h.fence_token == 1

    row = _job_row(db_engine, job_id)
    assert row[0] == "running"
    assert row[1] == 1 and row[2] == 1 and row[3] == "w1"
    # 租约时长生效（12.3）
    assert row[4].astimezone(UTC) == clock.now() + timedelta(seconds=30)
    # JobAttempt 与领取同事务落库
    attempts = _attempt_rows(db_engine, job_id)
    assert attempts == [(1, 1, "running", None, "w1", {})]

    # running 期间不可再领取
    assert _mine_not_claimable(queue, job_id, worker="w2")

    assert queue.complete(h, result={"segments": 3}) is True
    rec = queue.get(job_id)
    assert rec is not None and rec.status is JobStatus.SUCCEEDED
    assert rec.lease_owner is None
    attempts = _attempt_rows(db_engine, job_id)
    assert attempts[0][2] == "succeeded"
    assert attempts[0][5] == {"result": {"segments": 3}}


def test_claim_respects_available_at_and_priority(db_engine, clock, queue):
    """available_at 未到不领取；priority 数值小者先领取（6.13）。"""
    future = clock.now() + timedelta(seconds=60)
    job_future = queue.enqueue(
        JobSpec(
            job_type=JobType.ARTIFACT_PARSE,
            job_version=1,
            payload={"n": 1},
            available_at=future,
            dedupe_key="future-1",
        )
    )
    assert _mine_not_claimable(queue, job_future, worker="w1")
    clock.advance(60)
    assert _claim_mine(queue, job_future, worker="w1").job_id == job_future

    job_p10 = queue.enqueue(
        JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={"n": 2}, priority=10,
                dedupe_key="p-10")
    )
    job_p5 = queue.enqueue(
        JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={"n": 3}, priority=5,
                dedupe_key="p-5")
    )
    # 领取顺序：priority=5 先于 priority=10（数值越小越优先，6.13）
    order: list[str] = []
    for _ in range(40):
        if len(order) >= 2:
            break
        handles = _claim(queue, "w1", limit=1)
        for h in handles:
            if h.job_id in (job_p10, job_p5):
                order.append(h.job_id)
            else:
                queue.release(h, reason="foreign_claim_released")
    assert order == [job_p5, job_p10]


# --------------------------------------------------------------------------- #
# 心跳（12.3）
# --------------------------------------------------------------------------- #
def test_heartbeat_extends_lease_and_fences(db_engine, clock, queue):
    """心跳匹配 job_id + worker_id + fence_token 才延长租约；失败返回 False。"""
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    h = _claim_mine(queue, job_id, worker="w1", lease=30)
    clock.advance(10)
    assert queue.heartbeat(h, extend_seconds=30) is True
    row = _job_row(db_engine, job_id)
    assert row[4].astimezone(UTC) == clock.now() + timedelta(seconds=30)
    attempts = _attempt_rows(db_engine, job_id)
    assert attempts[0][1] == 1  # attempt fence 不变

    # 错误围栏 / 错误 worker 心跳失败
    bad = LeaseHandle(job_id=h.job_id, attempt_id=h.attempt_id, fence_token=99, worker_id="w1")
    assert queue.heartbeat(bad, extend_seconds=30) is False
    other = LeaseHandle(job_id=h.job_id, attempt_id=h.attempt_id, fence_token=1, worker_id="w2")
    assert queue.heartbeat(other, extend_seconds=30) is False


# --------------------------------------------------------------------------- #
# 围栏拒绝（12.3、INV-014）
# --------------------------------------------------------------------------- #
def test_zombie_submission_rejected_INV_014(db_engine, clock, queue):
    """过期 Worker 的提交被围栏拒绝：规范副作用数为 0（INV-014）。"""
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    h_old = _claim_mine(queue, job_id, worker="w1", lease=5)
    clock.advance(10)
    # 租约过期后被他人领取（12.3），fence_token 递增
    h_new = _claim_mine(queue, job_id, worker="w2", lease=30)
    assert h_new.fence_token == 2

    # 僵尸 Worker 提交被拒绝（完成必须同时匹配 attempt_id 与 fence_token）
    with pytest.raises(StaleLeaseError):
        queue.complete(h_old, result={"zombie": True})
    with pytest.raises(StaleLeaseError):
        queue.fail(h_old, error_code="X", error_detail={}, retryable=True)

    row = _job_row(db_engine, job_id)
    assert row[0] == "running" and row[3] == "w2" and row[1] == 2
    attempts = _attempt_rows(db_engine, job_id)
    assert attempts[0][2] == "superseded"  # 旧 Attempt 关闭，保留历史
    assert attempts[0][5] == {}  # 僵尸结果未落库
    # 规范副作用（succeeded attempt）数为 0
    assert sum(1 for a in attempts if a[2] == "succeeded") == 0

    assert queue.complete(h_new, result={"owner": "w2"}) is True
    attempts = _attempt_rows(db_engine, job_id)
    assert sum(1 for a in attempts if a[2] == "succeeded") == 1
    assert attempts[1][5] == {"result": {"owner": "w2"}}


def test_expired_lease_reclaimed_by_other_worker(db_engine, clock, queue):
    """过期租约被他人领取；旧 Worker 心跳与提交均失效（12.3）。"""
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    h_old = _claim_mine(queue, job_id, worker="w1", lease=5)
    clock.advance(6)
    # 租约未过期时他人不可领取
    clock.advance(-1)
    assert _mine_not_claimable(queue, job_id, worker="w2")
    clock.advance(1)
    h_new = _claim_mine(queue, job_id, worker="w2", lease=30)
    assert h_new.fence_token == 2 and h_new.worker_id == "w2"
    assert queue.heartbeat(h_old, extend_seconds=30) is False
    with pytest.raises(StaleLeaseError):
        queue.complete(h_old, result={})
    row = _job_row(db_engine, job_id)
    assert row[3] == "w2"
    assert queue.complete(h_new) is True


# --------------------------------------------------------------------------- #
# dedupe 活跃去重（6.15-8、7.4）
# --------------------------------------------------------------------------- #
def test_dedupe_active_unique_and_release_after_terminal(db_engine, queue):
    """活跃任务 dedupe_key 唯一：冲突返回既有 job_id；终结后可重新入队。"""
    spec = JobSpec(
        job_type=JobType.PROJECTION_CATCH_UP, job_version=1, payload={"p": 1}, dedupe_key="proj-1"
    )
    job_id = queue.enqueue(spec)
    # 活跃期间重复入队返回既有 job_id（部分唯一索引裁决）
    assert queue.enqueue(spec) == job_id
    assert queue.enqueue(spec) == job_id
    assert _count_jobs(db_engine, dedupe_key="proj-1") == 1

    # 终结后入队产生新任务（活跃去重不阻塞后续）
    h = _claim_mine(
        queue, job_id, worker="w1", types=(JobType.PROJECTION_CATCH_UP,)
    )
    assert queue.complete(h) is True
    new_id = queue.enqueue(spec)
    assert new_id != job_id
    assert _count_jobs(db_engine, dedupe_key="proj-1") == 2

    # dedupe_key 为空不去重
    a = queue.enqueue(JobSpec(job_type=JobType.BACKUP, job_version=1, payload={}))
    b = queue.enqueue(JobSpec(job_type=JobType.BACKUP, job_version=1, payload={}))
    assert a != b


def test_dedupe_concurrent_single_active_job(db_engine, queue):
    """并发入队同一 dedupe_key：唯一索引裁决，只产生一个活跃任务。"""

    def _enqueue(_: int) -> str:
        return queue.enqueue(
            JobSpec(
                job_type=JobType.RETENTION_SWEEP,
                job_version=1,
                payload={"w": 1},
                dedupe_key="sweep-x",
            )
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(_enqueue, range(8)))
    assert len(set(ids)) == 1
    assert _count_jobs(db_engine, dedupe_key="sweep-x") == 1


def test_claim_concurrent_no_double_delivery(db_engine, queue):
    """并发领取（FOR UPDATE SKIP LOCKED）：每个任务恰好被领取一次。"""
    my_ids: set[str] = set()
    for i in range(10):
        my_ids.add(
            queue.enqueue(
                JobSpec(
                    job_type=JobType.ARTIFACT_PARSE,
                    job_version=1,
                    payload={"i": i},
                    dedupe_key=f"job-{i}",
                )
            )
        )

    def _drain(worker: str) -> list[str]:
        claimed: list[str] = []
        for _ in range(200):
            handles = _claim(queue, worker, lease=60, limit=3)
            if not handles:
                return claimed
            for h in handles:
                if h.job_id in my_ids:
                    claimed.append(h.job_id)
                else:
                    queue.release(h, reason="foreign_claim_released")
        return claimed

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(_drain, ["w1", "w2", "w3", "w4"]))
    all_ids = [jid for part in results for jid in part]
    assert set(all_ids) == my_ids
    assert len(all_ids) == 10  # 每个任务恰好被领取一次


# --------------------------------------------------------------------------- #
# 重试、退避与毒任务（12.4）
# --------------------------------------------------------------------------- #
def test_fail_transient_retry_wait_then_dead_at_max_attempts(db_engine, clock, queue):
    """瞬时错误指数退避进 retry_wait；达到 max_attempts 进 dead（12.4）。"""
    job_id = queue.enqueue(
        JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}, max_attempts=2)
    )
    h1 = _claim_mine(queue, job_id, worker="w1", lease=30)
    assert queue.fail(
        h1,
        error_code="MODEL_TIMEOUT",
        error_detail={"n": 1},
        retryable=True,
        backoff_seconds=7,
        error_category=ErrorCategory.TRANSIENT,
    ) is True
    row = _job_row(db_engine, job_id)
    assert row[0] == "retry_wait"
    assert row[5].astimezone(UTC) == clock.now() + timedelta(seconds=7)
    assert row[6] == "MODEL_TIMEOUT"

    # 退避窗口内不可领取
    clock.advance(6)
    assert _mine_not_claimable(queue, job_id, worker="w1")
    clock.advance(1)
    h2 = _claim_mine(queue, job_id, worker="w1", lease=30)
    assert queue.fail(
        h2,
        error_code="MODEL_TIMEOUT",
        error_detail={"n": 2},
        retryable=True,
        error_category=ErrorCategory.TRANSIENT,
    ) is True
    row = _job_row(db_engine, job_id)
    assert row[0] == "dead"  # attempt_count == max_attempts
    attempts = _attempt_rows(db_engine, job_id)
    assert [a[2] for a in attempts] == ["failed", "failed"]
    # 每次 Attempt 的错误与输入哈希保留（12.4）
    assert attempts[0][3] == "MODEL_TIMEOUT" and attempts[1][3] == "MODEL_TIMEOUT"


def test_fail_category_actions(db_engine, queue):
    """类别动作（12.4）：永久/冲突/安全 → failed；资源 → retry_wait。"""
    cases = [
        (ErrorCategory.PERMANENT, "failed"),
        (ErrorCategory.CONFLICT, "failed"),
        (ErrorCategory.SECURITY, "failed"),
        (ErrorCategory.RESOURCE, "retry_wait"),
    ]
    for category, expected in cases:
        job_id = queue.enqueue(
            JobSpec(
                job_type=JobType.ARTIFACT_PARSE,
                job_version=1,
                payload={},
                dedupe_key=category.value,
            )
        )
        h = _claim_mine(queue, job_id, worker="w1", lease=30)
        assert queue.fail(
            h,
            error_code=category.value.upper(),
            error_detail={"case": category.value},
            retryable=True,
            error_category=category,
        ) is True
        row = _job_row(db_engine, job_id)
        assert row[0] == expected, f"{category} 应为 {expected}，实际 {row[0]}"


def test_poison_task_dead_after_repeated_error(db_engine, clock, queue):
    """毒任务：同一错误码连续反复提前进 dead，不阻塞其他 Job（12.4）。"""
    job_id = queue.enqueue(
        JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}, max_attempts=10)
    )
    for i in range(3):
        h = _claim_mine(queue, job_id, worker="w1", lease=30)
        assert queue.fail(
            h,
            error_code="POISON",
            error_detail={"i": i},
            retryable=True,
            error_category=ErrorCategory.TRANSIENT,
        ) is True
        row = _job_row(db_engine, job_id)
        if i < 2:
            assert row[0] == "retry_wait"
            clock.advance(3600)  # 跨过退避窗口
        else:
            assert row[0] == "dead"  # 第 3 次同错误码 → 毒任务判定


def test_backoff_reproducible_with_seed():
    """退避可复现：同种子同输入恒等；指数增长、有界抖动、cap 封顶（12.4）。"""
    p1 = RetryPolicy(base_seconds=2, cap_seconds=300, jitter_ratio=0.2, seed=7)
    p2 = RetryPolicy(base_seconds=2, cap_seconds=300, jitter_ratio=0.2, seed=7)
    for attempt in range(1, 8):
        d1 = p1.backoff_seconds(attempt, job_key="job-1")
        d2 = p2.backoff_seconds(attempt, job_key="job-1")
        assert d1 == d2
        raw = p1.raw_delay(attempt)
        assert raw * 0.8 - 1e-9 <= d1 <= min(300.0, raw * 1.2 + 1e-9)
    # 不同 job_key 抖动不同（有界内）
    assert p1.backoff_seconds(3, job_key="job-1") != p1.backoff_seconds(3, job_key="job-2")
    # cap 封顶
    assert p1.raw_delay(30) == 300.0
    assert 240.0 <= p1.backoff_seconds(30, job_key="k") <= 300.0
    # 参数版本化
    assert p1.policy_version == "retry-v1"


# --------------------------------------------------------------------------- #
# 过期租约扫描与 Scheduler（12.6、3.5）
# --------------------------------------------------------------------------- #
def test_sweep_expired_resets_and_closes_attempts(db_engine, clock, queue):
    """过期租约与超时 Attempt 扫描：任务复位 retry_wait，Attempt 关 timed_out。"""
    job_id = queue.enqueue(JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={}))
    _claim_mine(queue, job_id, worker="w1", lease=5)
    clock.advance(10)
    result = queue.sweep_expired()
    # 扫描复位了过期租约任务（精确断言落在下面的行级检查；共享库防御用 >=）
    assert result["jobs_reset"] >= 1 and result["attempts_closed"] >= 1
    row = _job_row(db_engine, job_id)
    assert row[0] == "retry_wait" and row[3] is None
    attempts = _attempt_rows(db_engine, job_id)
    assert attempts[0][2] == "timed_out"
    # 复位后立即可领取（不产生重复投递：fence 重新递增）
    h = _claim_mine(queue, job_id, worker="w2", lease=30)
    assert h.fence_token == 2


def test_scheduler_scanner_dedupe_and_single_instance(db_engine, clock, queue):
    """扫描器每次触发写带 dedupe_key 的 Job 防重复入队；维护锁竞争单实例（3.5、12.6）。"""
    idgen: IdGenProto = IdGenerator(clock)
    sched1 = TaskScheduler(
        queue=queue, engine=db_engine, owner_id="s1", clock=clock, idgen=idgen
    )
    sched2 = TaskScheduler(
        queue=queue, engine=db_engine, owner_id="s2", clock=clock, idgen=idgen
    )

    # 单实例：维护锁竞争（3.5）
    assert sched1.acquire_lock() is True
    assert sched2.acquire_lock() is False
    assert sched1.release_lock() is True
    assert sched2.acquire_lock() is True
    assert sched2.release_lock() is True

    r1 = sched1.trigger_scanners()
    r2 = sched1.trigger_scanners()
    # 同一窗口内重复触发：dedupe_key 命中活跃任务唯一索引，不重复入队
    assert r1 == r2
    assert set(r1) == {spec.name for spec in SCANNER_SPECS}
    assert _count_jobs(db_engine, dedupe_prefix="scheduler:") == len(SCANNER_SPECS)

    # 窗口滚动后允许再次入队；未跨窗口的扫描器仍去重
    clock.advance(60)
    r3 = sched1.trigger_scanners()
    assert r3["verification_due"] != r1["verification_due"]
    assert r3["retention_sweep"] == r1["retention_sweep"]
    clock.advance(3600)
    r4 = sched1.trigger_scanners()
    assert r4["retention_sweep"] != r1["retention_sweep"]


def test_scheduler_start_stop_single_instance(db_engine, clock, queue):
    """start() 语义：锁被占不启动；stop() 释放锁幂等。"""
    sched1 = TaskScheduler(
        queue=queue, engine=db_engine, owner_id="s1", clock=clock, idgen=IdGenerator(clock)
    )
    sched2 = TaskScheduler(
        queue=queue, engine=db_engine, owner_id="s2", clock=clock, idgen=IdGenerator(clock)
    )
    assert sched1.start() is True
    assert sched1.running is True
    assert sched2.start() is False
    assert sched2.running is False
    sched1.stop()
    assert sched1.running is False
    assert sched2.start() is True
    sched2.stop()
    sched2.stop()  # 幂等
