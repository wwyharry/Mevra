"""ClaimVersion 幂等回归测试（文档 6.5、5.1、8.3）。

P2-D：语义同一性此前比较 `valid_range` 的 isoformat 字符串；同一时刻用不同
UTC 偏移表示（如 +08:00 与 UTC）会被误判为不同 → 每次追加都产生新版本。
修复后按 UTC 时刻比较，同一时刻不同偏移的重复提交不产生新版本。
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from agent_memory.application.dto import AppendClaimVersionRequest, CreateClaimRequest
from integration import app_env, command_service, seed_scope_actor, truncate_all

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


def test_same_instant_different_offset_no_new_version(test_dsn, tmp_path):
    """同一时刻不同偏移重复提交 → 不产生新 ClaimVersion（6.5 幂等）。"""
    plus_eight = timezone(timedelta(hours=8))
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"claim-{uuid.uuid4()}",
                subject_key="温度",
                content_text="水在 100 度沸腾。",
                # 声明有效区间：2026-01-01 08:00 (+08:00) == 2026-01-01 00:00 UTC
                valid_range_lower=datetime(2026, 1, 1, 8, 0, tzinfo=plus_eight),
                valid_range_upper=datetime(2026, 1, 2, 8, 0, tzinfo=plus_eight),
            )
        ).resource_ids
        head_version_id = claim["claim_version_id"]

        # 用 UTC 表达同一时刻、相同语义正文再次追加 → 应幂等返回头版本
        out = svc.append_claim_version(
            AppendClaimVersionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"append-{uuid.uuid4()}",
                claim_id=claim["claim_id"],
                expected_version_no=1,
                content_text="水在 100 度沸腾。",
                valid_range_lower=datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
                valid_range_upper=datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc),
            )
        ).resource_ids
        assert out["claim_version_id"] == head_version_id  # 未追加新版本

        with env.session_factory() as session:
            version_count = session.execute(
                text(
                    "SELECT count(*) FROM core.claim_versions WHERE claim_id = :cid"
                ),
                {"cid": claim["claim_id"]},
            ).scalar_one()
        assert version_count == 1
