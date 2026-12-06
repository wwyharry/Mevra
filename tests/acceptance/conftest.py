"""验收套件夹具（文档 19.2）。

- 每个验收用例前置/后置清空业务表（借 `tests/conftest.py` 的 db_engine，
  保证与既有分层同样的隔离语义）；
- Worker 围栏类用例（INV-014）需要确定性时钟与 PostgresJobQueue。
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime

import pytest

from integration import truncate_all

#: INV-014 围栏用例的确定性起点（与 workers 集成测试一致）
FENCE_START = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):  # noqa: ANN001 - pytest 夹具类型由 conftest 约定
    """前置清库 + 用例后由 db_engine 自动清库（隔离）。"""
    truncate_all(db_engine)
    yield


@pytest.fixture()
def clock():  # noqa: ANN201
    """确定性手动时钟（租约过期推进用）。"""
    from agent_memory.infrastructure.adapters.clock import ManualClock

    return ManualClock(FENCE_START)


@pytest.fixture()
def queue(db_engine, clock) -> Iterator:  # noqa: ANN001
    """PostgresJobQueue（真实 PostgreSQL 任务领取/围栏语义）。"""
    from agent_memory.infrastructure.adapters.idgen import IdGenerator
    from agent_memory.infrastructure.db.job_queue import PostgresJobQueue
    from agent_memory.workers.retry import RetryPolicy

    yield PostgresJobQueue(
        db_engine, clock=clock, idgen=IdGenerator(clock), retry_policy=RetryPolicy(seed=1)
    )
