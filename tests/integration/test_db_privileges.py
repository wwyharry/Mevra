"""数据库权限边界回归（文档 15.5、6.1-4）。

覆盖 C6：
- migration 0003 创建 SECURITY DEFINER 受限函数后，脱敏路径可成功执行；
- 运行角色对 core.domain_events 无 UPDATE/DELETE，仅 SELECT/INSERT，且仅有
  脱敏函数的 EXECUTE（角色不存在时 skip）；
- 函数不可用时脱敏显式失败，不退化为直接 UPDATE。
"""

from __future__ import annotations

import uuid

import psycopg
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import DBAPIError

from agent_memory.cli.commands_db import _grant_runtime_privileges
from agent_memory.deletion.redaction import (
    _apply_redaction_function,
    issue_grant,
    redact_events,
)
from agent_memory.domain.errors import InvariantViolationError
from integration import app_env, seed_bootstrap

pytestmark = pytest.mark.integration


def _insert_event(env, scope_id: str, actor_id: str, payload: str) -> int:
    """直接落一条规范事件（夹具可用 SQL 直插，19.1 惯例）。"""
    with env.session_factory() as session:
        seq = session.execute(
            text(
                "INSERT INTO core.domain_events"
                " (event_id, event_type, event_version, aggregate_type, aggregate_id,"
                "  scope_id, actor_id, recorded_at, idempotency_key, payload_json,"
                "  payload_sha256, commit_kind)"
                " VALUES (:eid, 'ArtifactCaptured', 1, 'artifact', :agg, :sid, :aid,"
                "  now(), :ikey, CAST(:payload AS jsonb), :sha, 'normal')"
                " RETURNING event_seq"
            ),
            {
                "eid": str(uuid.uuid4()),
                "agg": str(uuid.uuid4()),
                "sid": scope_id,
                "aid": actor_id,
                "ikey": f"evt-{uuid.uuid4()}",
                "payload": payload,
                "sha": "c" * 64,
            },
        ).scalar_one()
        session.commit()
    return int(seq)


def test_redaction_function_available_and_redacts(test_dsn, tmp_path, db_engine):
    """migration 0003 后：受限函数存在且脱敏成功（15.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        scope_id, actor_id = seed_bootstrap(env)
        seq = _insert_event(env, scope_id, actor_id, '{"content": "机密正文"}')

        with env.session_factory() as session:
            exists = session.execute(
                text(
                    "SELECT to_regprocedure("
                    "'core.redact_event_payload(bigint, jsonb, text)') IS NOT NULL"
                )
            ).scalar_one()
            assert exists is True
            changed = redact_events(
                session,
                grant=issue_grant("dr-regression"),
                event_seqs=[seq],
            )
            session.commit()
        assert changed == 1

        with env.session_factory() as session:
            row = session.execute(
                text(
                    "SELECT payload_json, payload_sha256 FROM core.domain_events"
                    " WHERE event_seq = :s"
                ),
                {"s": seq},
            ).first()
        assert dict(row[0]).get("redacted") is True
        assert row[1] is None


def test_runtime_role_has_no_update_on_domain_events(test_dsn, db_engine):
    """15.5：运行角色对 core.domain_events 无 UPDATE/DELETE；角色不存在时 skip。"""
    raw_dsn = test_dsn.replace("+psycopg", "")
    with psycopg.connect(raw_dsn, autocommit=True) as conn:
        role_exists = conn.execute(
            "SELECT 1 FROM pg_roles WHERE rolname = 'agent_memory'"
        ).fetchone()
        if role_exists is None:
            pytest.skip("运行角色 agent_memory 不存在")
        # 复用 db init 的授权逻辑，验证其权限语义
        _grant_runtime_privileges(conn, "agent_memory")

    engine = create_engine(test_dsn, isolation_level="AUTOCOMMIT")
    try:
        with engine.connect() as conn:
            def has_table(table: str, privilege: str) -> bool:
                return bool(
                    conn.execute(
                        text("SELECT has_table_privilege('agent_memory', :t, :p)"),
                        {"t": table, "p": privilege},
                    ).scalar_one()
                )

            assert has_table("core.domain_events", "UPDATE") is False
            assert has_table("core.domain_events", "DELETE") is False
            assert has_table("core.domain_events", "SELECT") is True
            assert has_table("core.domain_events", "INSERT") is True
            # 其余业务表仍保有正常运行所需 DML（未过度收紧）
            assert has_table("core.claims", "UPDATE") is True
            has_execute = conn.execute(
                text(
                    "SELECT has_function_privilege('agent_memory',"
                    " 'core.redact_event_payload(bigint, jsonb, text)', 'EXECUTE')"
                )
            ).scalar_one()
            assert bool(has_execute) is True
    finally:
        engine.dispose()


class _MissingFunctionSession:
    """session.execute 抛 undefined_function 的替身。"""

    def execute(self, *_args, **_kwargs):
        orig = Exception("function core.redact_event_payload does not exist")
        orig.sqlstate = "42883"  # type: ignore[attr-defined]
        raise DBAPIError("SELECT core.redact_event_payload(...)", {}, orig)


def test_redaction_fails_explicitly_when_function_missing():
    """函数不可用时显式失败，不退化直连 UPDATE 表（15.5）。"""
    with pytest.raises(InvariantViolationError) as excinfo:
        _apply_redaction_function(
            _MissingFunctionSession(), event_seq=1, payload={"redacted": True}
        )
    assert excinfo.value.context.get("sqlstate") == "42883"
