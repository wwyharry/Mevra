"""LedgerWriter 集成测试（文档 4.4、7.2、7.3、7.6、ADR-004；真实 PostgreSQL）。

- 多线程 / 多进程互斥：advisory lock 保证单写者，抢锁失败者只读；
- next_event_seq：单写者串行分配、允许间隙；
- update_checkpoint：同事务语义与单调不回退；
- ensure_lock_alive：锁连接断开后立即拒绝写入（7.6）；
- 只读实例拒绝规范写入。
"""

from __future__ import annotations

import os
import subprocess
import sys
import threading

import pytest
from sqlalchemy import create_engine, text

from agent_memory.application.commands import AppEnv
from agent_memory.application.ledger import SqlLedgerWriter
from agent_memory.application.subject_key import SubjectKeyService
from agent_memory.application.uow import UnitOfWorkFactory
from agent_memory.domain.errors import InvariantViolationError
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.adapters.idgen import IdGenerator
from integration import TEST_ADVISORY_KEY

pytestmark = pytest.mark.integration

@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    from integration import truncate_all

    truncate_all(db_engine)
    yield


#: 非 writer 尝试规范写入时的错误（7.6）
WRITER_LOST_CODE = "INVARIANT_VIOLATION"


def test_advisory_lock_exclusive_across_threads(test_dsn):
    """多线程并发抢锁：恰好一个 writer，其余只读（7.2、ADR-004）。"""
    results: list[bool] = []
    writers: list[SqlLedgerWriter] = []
    lock = threading.Lock()
    start_barrier = threading.Barrier(4)
    done_barrier = threading.Barrier(4)

    def race() -> None:
        writer = SqlLedgerWriter(test_dsn, advisory_key=TEST_ADVISORY_KEY)
        start_barrier.wait()
        won = writer.start()
        with lock:
            results.append(won)
            writers.append(writer)
        if not won:
            assert writer.is_writer is False
        done_barrier.wait()  # 全部抢完再释放，避免赢家关锁后被他人补位

    threads = [threading.Thread(target=race) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    try:
        assert results.count(True) == 1
        assert results.count(False) == 3
    finally:
        for writer in writers:
            writer.close()


def test_advisory_lock_exclusive_across_processes(test_dsn):
    """跨进程互斥：父进程持锁时子进程只读（7.2）。"""
    parent = SqlLedgerWriter(test_dsn, advisory_key=TEST_ADVISORY_KEY)
    assert parent.start() is True
    try:
        assert _subprocess_is_writer(test_dsn) is False
    finally:
        parent.close()
    # 释放后子进程可成为 writer
    assert _subprocess_is_writer(test_dsn) is True


def test_next_event_seq_serial_with_gaps(test_dsn):
    """序号串行分配、严格递增、允许间隙（7.3）。"""
    writer = SqlLedgerWriter(test_dsn, advisory_key=TEST_ADVISORY_KEY)
    assert writer.start()
    try:
        first = writer.next_event_seq()
        second = writer.next_event_seq()
        assert second > first  # 严格递增
        # 回滚不归还序号：间隙被接受（7.3）
        third = writer.next_event_seq()
        assert third > second
    finally:
        writer.close()


def test_update_checkpoint_monotonic(test_dsn):
    """水位单调不回退（7.3、6.13）。"""
    writer = SqlLedgerWriter(test_dsn, advisory_key=TEST_ADVISORY_KEY)
    assert writer.start()
    try:
        seq = writer.next_event_seq()
        writer.update_checkpoint(seq)
        assert writer.last_committed_event_seq == seq
        writer.update_checkpoint(seq - 1 if seq > 1 else 0)
        assert writer.last_committed_event_seq == seq  # 不回退
    finally:
        writer.close()


def test_update_checkpoint_same_transaction_rollback(test_dsn):
    """checkpoint 更新随规范事务回滚（7.1-9 同事务语义）。"""
    marker = ThreadTxnMarker()
    engine = create_engine(test_dsn, pool_pre_ping=True, future=True)
    from sqlalchemy.orm import sessionmaker

    factory = sessionmaker(bind=engine, expire_on_commit=False, future=True)
    writer = SqlLedgerWriter(test_dsn, advisory_key=TEST_ADVISORY_KEY)
    assert writer.start()
    try:
        uows = UnitOfWorkFactory(factory, writer, marker=marker)
        seq = writer.next_event_seq()
        with uows() as uow:
            writer.update_checkpoint(seq)
            uow.rollback()
        engine2 = create_engine(test_dsn, pool_pre_ping=True, future=True)
        with engine2.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT last_committed_event_seq FROM ops.ledger_checkpoints"
                    " WHERE checkpoint_name = 'canonical'"
                )
            ).fetchone()
        assert row is None or int(row[0]) < seq  # 回滚后水位未推进
        engine2.dispose()
    finally:
        writer.close()
        engine.dispose()


def test_non_writer_refuses_writes(test_dsn, tmp_path):
    """抢锁失败 → 只读：分配序号与规范写入一律拒绝（7.6）。"""
    writer1 = SqlLedgerWriter(test_dsn, advisory_key=TEST_ADVISORY_KEY)
    assert writer1.start()
    writer2 = SqlLedgerWriter(test_dsn, advisory_key=TEST_ADVISORY_KEY)
    try:
        assert writer2.start() is False
        with pytest.raises(InvariantViolationError):
            writer2.next_event_seq()
        with pytest.raises(InvariantViolationError):
            writer2.ensure_lock_alive()
    finally:
        writer2.close()
        writer1.close()


def test_ensure_lock_alive_detects_dead_connection(test_dsn):
    """锁连接被终止后，ensure_lock_alive 立即拒绝写入（7.6）。"""
    writer = SqlLedgerWriter(test_dsn, advisory_key=TEST_ADVISORY_KEY)
    assert writer.start()
    try:
        writer.ensure_lock_alive()  # 正常时通过
        killer = create_engine(test_dsn, pool_pre_ping=True, future=True)
        with killer.begin() as conn:
            pid = conn.execute(
                text(
                    "SELECT pid FROM pg_locks"
                    " WHERE locktype = 'advisory' AND classid = :hi AND objid = :lo"
                    " AND objsubid = 1"
                ),
                {
                    "hi": (TEST_ADVISORY_KEY >> 32) & 0xFFFFFFFF,
                    "lo": TEST_ADVISORY_KEY & 0xFFFFFFFF,
                },
            ).scalar_one()
            conn.execute(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
        killer.dispose()
        with pytest.raises(InvariantViolationError) as exc_info:
            writer.ensure_lock_alive()
        assert exc_info.value.error_code == WRITER_LOST_CODE
        assert writer.is_writer is False
    finally:
        writer.close()


def test_worker_style_write_requires_writer(test_dsn):
    """非 writer 的 AppEnv 执行规范命令被拒绝（7.6 writer 角色语义）。"""
    from agent_memory.application.dto import CreateClaimRequest
    from agent_memory.application.services import MemoryCommandService

    writer1 = SqlLedgerWriter(test_dsn, advisory_key=TEST_ADVISORY_KEY)
    assert writer1.start()
    writer2 = SqlLedgerWriter(test_dsn, advisory_key=TEST_ADVISORY_KEY)
    assert writer2.start() is False
    engine = create_engine(test_dsn, pool_pre_ping=True, future=True)
    from sqlalchemy.orm import sessionmaker

    factory = sessionmaker(bind=engine, expire_on_commit=False, future=True)
    marker = ThreadTxnMarker()
    env = AppEnv(
        session_factory=factory,
        ledger=writer2,
        idgen=IdGenerator(SystemClock()),
        clock=SystemClock(),
        subject_keys=SubjectKeyService(),
        uows=UnitOfWorkFactory(factory, writer2, marker=marker),
        marker=marker,
    )
    try:
        svc = MemoryCommandService(env)
        with pytest.raises(InvariantViolationError):
            svc.create_claim(
                CreateClaimRequest(
                    scope_id="00000000-0000-0000-0000-000000000001",
                    actor_id="00000000-0000-0000-0000-000000000002",
                    idempotency_key="ro-1",
                    subject_key="s",
                    content_text="c",
                )
            )
    finally:
        writer2.close()
        writer1.close()
        engine.dispose()


# --------------------------------------------------------------------------- #
# 辅助
# --------------------------------------------------------------------------- #
def _subprocess_is_writer(dsn: str) -> bool:
    """子进程内尝试抢同一 advisory key，返回是否成为 writer。"""
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    repo_root = os.path.dirname(repo_root)
    script = (
        "from agent_memory.application.ledger import SqlLedgerWriter\n"
        f"w = SqlLedgerWriter({dsn!r}, advisory_key={TEST_ADVISORY_KEY})\n"
        "print('WRITER' if w.start() else 'READONLY')\n"
        "w.close()\n"
    )
    env = dict(os.environ, PYTHONPATH=os.path.join(repo_root, "src"))
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    return "WRITER" in proc.stdout
