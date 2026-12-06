"""测试共享夹具（跨模块约定）。

- 单元/属性测试不依赖数据库；
- 集成测试标记 `@pytest.mark.integration`，使用真实 PostgreSQL
  （文档 19.1：核心集成测试不得用 SQLite 替代）；
- 测试 DSN 由 `AGENT_MEMORY_TEST_DSN` 提供，默认 migrator 角色连 `agent_memory_test`；
- 每个用例后清空所有业务表（保留迁移结构），保证隔离。
"""

from __future__ import annotations

import os
from collections.abc import Iterator

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

DEFAULT_TEST_DSN = (
    "postgresql+psycopg://agent_memory_migrator:agent_memory_dev@127.0.0.1:5432/agent_memory_test"
)

SCHEMAS = ("core", "evolution", "projection", "ops", "evaluation")


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "integration: 需要真实 PostgreSQL 的集成测试")


@pytest.fixture(scope="session")
def test_dsn() -> str:
    return os.environ.get("AGENT_MEMORY_TEST_DSN", DEFAULT_TEST_DSN)


@pytest.fixture(scope="session")
def migrated_engine(test_dsn: str) -> Iterator[Engine]:
    """会话级引擎：先跑 `alembic upgrade head`，再提供连接。"""
    from alembic import command
    from alembic.config import Config

    engine = create_engine(test_dsn, pool_pre_ping=True)
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    cfg = Config(os.path.join(repo_root, "alembic.ini"))
    cfg.set_main_option("sqlalchemy.url", test_dsn.replace("+psycopg", "+psycopg"))
    command.upgrade(cfg, "head")
    yield engine
    engine.dispose()


@pytest.fixture()
def db_engine(migrated_engine: Engine) -> Iterator[Engine]:
    """函数级清理：每个用例后清空业务表数据，保留结构。"""
    yield migrated_engine
    with migrated_engine.begin() as conn:
        for schema in SCHEMAS:
            conn.execute(
                text(
                    "DO $$ DECLARE r RECORD; BEGIN "
                    f"FOR r IN (SELECT tablename FROM pg_tables WHERE schemaname = '{schema}') "
                    f"LOOP EXECUTE format('TRUNCATE TABLE %I.%I CASCADE', '{schema}', r.tablename); "
                    "END LOOP; END $$;"
                )
            )


@pytest.fixture()
def conn(db_engine: Engine) -> Iterator:
    with db_engine.begin() as c:
        yield c
