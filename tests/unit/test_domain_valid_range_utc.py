"""ValidRange 序列化 UTC 归一回归测试（文档 5.1、6.5）。

P2-D：同一时刻的 +08:00 与 UTC 表示此前得到不同的 isoformat 字符串，导致
ClaimVersion 幂等比较误判为新版本；to_json 必须统一 astimezone(UTC)。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from agent_memory.domain.value_objects import ValidRange


def test_to_json_normalizes_offset_to_utc() -> None:
    plus_eight = ValidRange(
        lower=datetime(2026, 1, 1, 8, 0, tzinfo=timezone(timedelta(hours=8))),
        upper=datetime(2026, 1, 2, 8, 0, tzinfo=timezone(timedelta(hours=8))),
    )
    utc = ValidRange(
        lower=datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
        upper=datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc),
    )
    # 同一时刻不同偏移必须序列化一致（6.5：无语义变化不产生新版本）
    assert plus_eight.to_json() == utc.to_json()
    assert plus_eight.to_json()["lower"] == "2026-01-01T00:00:00+00:00"
    assert plus_eight.to_json()["upper"] == "2026-01-02T00:00:00+00:00"


def test_to_json_unbounded_stays_null() -> None:
    assert ValidRange.unbounded().to_json() == {"lower": None, "upper": None}
