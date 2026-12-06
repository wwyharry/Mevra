"""S1 独立实例影子集成测试（文档 14.1、19.2 INV-015 基础）。

真实创建独立 PostgreSQL 集群（initdb + pg_ctl，回环随机端口）：
- 空影子表结构就绪、与主库网络隔离（独立端口/数据目录）；
- 显式 S1 不可用时抛 CAPABILITY_UNAVAILABLE 而不是静默降级；
- 销毁必须真实停止进程并清理数据目录（失败不得报告已销毁）；
- 门禁：S1 支撑 R0—R4 结论（S3 仅 R0—R2）。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import text

from agent_memory.domain.enums import RiskLevel, ShadowMode
from agent_memory.domain.errors import CapabilityUnavailableError
from agent_memory.evolution.gates import shadow_mode_ceiling_ok
from agent_memory.evolution.shadow.manager import ShadowManager
from agent_memory.evolution.shadow.s1 import s1_available

pytestmark = [pytest.mark.integration, pytest.mark.recovery]


def _manager(tmp_path: Path, test_dsn: str) -> ShadowManager:
    return ShadowManager(
        admin_dsn=test_dsn,
        role_dsn=test_dsn,
        shadow_base_dir=tmp_path / "shadows",
    )


def test_s1_shadow_lifecycle(tmp_path: Path, test_dsn: str) -> None:
    available, reason = s1_available()
    if not available:
        pytest.skip(f"S1 不可用：{reason}")

    manager = _manager(tmp_path, test_dsn)
    handle = manager.create_empty_shadow(preferred_mode=ShadowMode.S1_INSTANCE)
    try:
        assert handle.mode is ShadowMode.S1_INSTANCE
        assert handle.s1_cluster is not None
        assert handle.database_key.startswith("s1:127.0.0.1:")
        # 独立集群：表结构就绪（迁移在同一协议下执行）
        with handle.connect() as conn:
            assert conn.execute(text("SELECT 1")).scalar() == 1
            tables = {
                row[0]
                for row in conn.execute(
                    text(
                        "SELECT tablename FROM pg_tables WHERE schemaname = 'core'"
                    )
                ).all()
            }
        assert {"scopes", "domain_events", "claims"} <= tables
        # S1 支撑 R4（14.1）；S3 仍限 R0—R2
        assert shadow_mode_ceiling_ok(ShadowMode.S1_INSTANCE, RiskLevel.R4)
        assert not shadow_mode_ceiling_ok(ShadowMode.S3_SCHEMA, RiskLevel.R3)
    finally:
        report = manager.destroy_shadow(handle)

    assert report["destroyed"] is True
    assert handle.s1_cluster is not None
    assert not handle.s1_cluster.data_dir.exists()
    # 端口已关闭：再次连接失败
    import psycopg

    with pytest.raises(Exception):
        psycopg.connect(handle.s1_cluster.libpq_dsn, connect_timeout=2)


def test_s1_explicit_unavailable_raises_not_silent(tmp_path: Path, test_dsn: str, monkeypatch: Any) -> None:
    """显式 S1 但工具缺失 → CAPABILITY_UNAVAILABLE（不静默换 S2/S3）。"""
    from agent_memory.evolution.shadow import s1 as s1_mod

    monkeypatch.setenv("AGENT_MEMORY_PG_BINDIR", str(tmp_path / "no-such-bin"))
    monkeypatch.setattr(s1_mod.shutil, "which", lambda name: None)
    manager = _manager(tmp_path, test_dsn)
    with pytest.raises(CapabilityUnavailableError):
        manager.create_empty_shadow(preferred_mode=ShadowMode.S1_INSTANCE)
