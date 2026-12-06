"""集成测试包（文档 19.1：核心集成测试使用真实 PostgreSQL）。

共享装配：`app_env()` 上下文管理器构建完整应用环境（LedgerWriter + UnitOfWork
工厂 + ArtifactStore + subject_key 服务），并在退出时清理 writer 连接与引擎。

引导说明：首个 Scope + Actor 配对存在事件外键环（SCOPE_CREATED 事件引用
core.actors，而 Actor 归属 Scope），故种子对经 SQL 直接落库（同
tests/integration/test_schema.py 的直接插入惯例）；其余对象全部走规范命令。
"""

from __future__ import annotations

import base64
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import sessionmaker

from agent_memory.application.commands import AppEnv
from agent_memory.application.dto import (
    CreateScopeRequest,
    RegisterActorRequest,
    RegisterSourceRequest,
)
from agent_memory.application.ledger import SqlLedgerWriter
from agent_memory.application.services import MemoryCommandService, MemoryQueryService
from agent_memory.application.subject_key import SubjectKeyService
from agent_memory.application.uow import UnitOfWorkFactory
from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.adapters.idgen import IdGenerator

#: 测试专用 advisory lock key（与生产默认隔离；advisory lock 按库隔离）
TEST_ADVISORY_KEY = 8_720_043_999


@contextmanager
def app_env(
    dsn: str,
    tmp_path: Path,
    *,
    model_gateway: Any = None,
    alias_map: dict[str, str] | None = None,
    allowed_media_types: tuple[str, ...] = ("*/*",),
) -> Iterator[AppEnv]:
    """构建并清理测试用应用环境（真实 PostgreSQL）。"""
    engine: Engine = create_engine(dsn, pool_pre_ping=True, future=True)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False, future=True)
    clock = SystemClock()
    ledger = SqlLedgerWriter(dsn, advisory_key=TEST_ADVISORY_KEY, clock=clock)
    assert ledger.start(), "测试进程必须抢到 ledger advisory lock"
    marker = ThreadTxnMarker()
    env = AppEnv(
        session_factory=session_factory,
        ledger=ledger,
        idgen=IdGenerator(clock),
        clock=clock,
        subject_keys=SubjectKeyService(alias_map=alias_map or {}),
        uows=UnitOfWorkFactory(session_factory, ledger, marker=marker, clock=clock),
        marker=marker,
        artifact_store=LocalArtifactStore(tmp_path / "artifacts"),
        model_gateway=model_gateway,
        allowed_media_types=allowed_media_types,
    )
    try:
        yield env
    finally:
        ledger.close()
        engine.dispose()


def command_service(env: AppEnv, **kwargs: Any) -> MemoryCommandService:
    return MemoryCommandService(env, **kwargs)


def query_service(env: AppEnv) -> MemoryQueryService:
    return MemoryQueryService(env.session_factory)


def seed_bootstrap(env: AppEnv) -> tuple[str, str]:
    """SQL 种子：引导 Scope + Actor（返回 (scope_id, actor_id)）。"""
    scope_id = str(uuid.uuid4())
    actor_id = str(uuid.uuid4())
    now = datetime.now(UTC)
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.scopes"
                " (scope_id, scope_type, name, policy_json, created_event_seq, recorded_at)"
                " VALUES (:sid, 'user', 'bootstrap-scope', '{}'::jsonb, 1, :now)"
            ),
            {"sid": scope_id, "now": now},
        )
        session.execute(
            text(
                "INSERT INTO core.actors"
                " (actor_id, scope_id, actor_type, display_name, external_key,"
                "  created_event_seq, recorded_at)"
                " VALUES (:aid, :sid, 'user', 'Bootstrap', 'bootstrap-1', 1, :now)"
            ),
            {"aid": actor_id, "sid": scope_id, "now": now},
        )
        session.commit()
    return scope_id, actor_id


def seed_scope_actor(
    svc: MemoryCommandService,
    env: AppEnv,
    *,
    scope_name: str = "test-scope",
    actor_key: str = "tester-1",
) -> tuple[str, str]:
    """预置测试 Scope + Actor（走规范命令；返回 (scope_id, actor_id)）。"""
    _, boot_actor = seed_bootstrap(env)
    scope_id = str(uuid.uuid4())
    svc.create_scope(
        CreateScopeRequest(
            scope_id=scope_id,
            actor_id=boot_actor,
            idempotency_key=f"seed-scope-{uuid.uuid4()}",
            name=scope_name,
            scope_type="project",
        )
    )
    actor = svc.register_actor(
        RegisterActorRequest(
            scope_id=scope_id,
            actor_id=boot_actor,
            idempotency_key=f"seed-actor-{uuid.uuid4()}",
            actor_type="agent",
            display_name="Test Agent",
            external_key=actor_key,
        )
    )
    return scope_id, actor.resource_ids["actor_id"]


def register_user_actor(
    svc: MemoryCommandService,
    *,
    scope_id: str,
    acting_actor_id: str,
    external_key: str | None = None,
) -> str:
    """在目标 Scope 注册真实用户 Actor（15.4：R4 授权人必须是真实用户）。"""
    actor = svc.register_actor(
        RegisterActorRequest(
            scope_id=scope_id,
            actor_id=acting_actor_id,
            idempotency_key=f"seed-user-{uuid.uuid4()}",
            actor_type="user",
            display_name="Test User",
            external_key=external_key or f"user-{uuid.uuid4()}",
        )
    )
    return actor.resource_ids["actor_id"]


def seed_source(svc: MemoryCommandService, scope_id: str, actor_id: str) -> str:
    """预置 Source（走规范命令；返回 source_id）。"""
    out = svc.register_source(
        RegisterSourceRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"seed-source-{uuid.uuid4()}",
            source_type="document",
            canonical_locator="file:///tmp/test-doc.md",
            initial_trust_zone="private_material",
        )
    )
    return out.resource_ids["source_id"]


def truncate_all(engine: Engine) -> None:
    """清空全部业务表（保留结构）：前置隔离，避免历史残留干扰断言。"""
    with engine.begin() as conn:
        for schema in ("core", "evolution", "projection", "ops", "evaluation"):
            conn.execute(
                text(
                    "DO $$ DECLARE r RECORD; BEGIN "
                    f"FOR r IN (SELECT tablename FROM pg_tables WHERE schemaname = '{schema}') "
                    f"LOOP EXECUTE format('TRUNCATE TABLE %I.%I CASCADE',"
                    f" '{schema}', r.tablename); "
                    "END LOOP; END $$;"
                )
            )


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def domain_event_count(env: AppEnv) -> int:
    """当前规范事件总数（断言无副作用用）。"""
    with env.session_factory() as session:
        return int(
            session.execute(text("SELECT count(*) FROM core.domain_events")).scalar_one()
        )


__all__ = [
    "TEST_ADVISORY_KEY",
    "app_env",
    "b64",
    "truncate_all",
    "command_service",
    "domain_event_count",
    "query_service",
    "seed_bootstrap",
    "seed_scope_actor",
    "seed_source",
]
