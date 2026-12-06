"""UUIDv7 与随机令牌测试（文档 5.1）。

不依赖数据库；时钟注入验证时间位与单调性（文档 3.7：测试用注入式 Clock）。
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from agent_memory.domain import ports
from agent_memory.infrastructure.adapters.clock import (
    FrozenClock,
    ManualClock,
    SystemClock,
)
from agent_memory.infrastructure.adapters.idgen import (
    IdGenerator,
    TokenGenerator,
    UuidV7Generator,
)

_TOKEN_RE = re.compile(r"\A[A-Za-z0-9_-]+\Z")


class TestClock:
    def test_system_clock_tz_aware_utc(self) -> None:
        """SystemClock 返回 tz-aware UTC（文档 3.7：内部统一 UTC）。"""
        now = SystemClock().now()
        assert now.tzinfo is not None
        assert now.utcoffset() == timedelta(0)

    def test_satisfies_port(self) -> None:
        assert isinstance(SystemClock(), ports.Clock)
        assert isinstance(ManualClock(), ports.Clock)

    def test_manual_clock_advance_and_set(self) -> None:
        """ManualClock 时间只在 advance()/set() 时变化（文档 3.7 注入式时钟）。"""
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        clock = ManualClock(start)
        assert clock.now() == start
        clock.advance(90)  # 秒数
        assert clock.now() == start + timedelta(seconds=90)
        clock.advance(timedelta(minutes=1))  # timedelta
        assert clock.now() == start + timedelta(seconds=150)
        later = datetime(2027, 5, 5, tzinfo=timezone.utc)
        clock.set(later)
        assert clock.now() == later

    def test_frozen_clock_does_not_move(self) -> None:
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        frozen = FrozenClock(start)
        assert frozen.now() == start
        assert frozen.now() == start  # 不随真实时间移动

    def test_naive_datetime_rejected(self) -> None:
        """naive 时间显式报错，不猜测时区（文档 3.7）。"""
        with pytest.raises(ValueError):
            ManualClock(datetime(2026, 1, 1))
        with pytest.raises(ValueError):
            ManualClock().set(datetime(2026, 1, 1))


class TestUuidV7Layout:
    def test_version_and_variant(self) -> None:
        """标准 UUIDv7 布局：版本位 7、RFC 4122 变体（文档 5.1）。"""
        gen = UuidV7Generator()
        for _ in range(100):
            u = gen.new_uuid()
            assert u.version == 7
            assert u.variant == uuid.RFC_4122

    def test_timestamp_bits_match_clock(self) -> None:
        """48bit 毫秒时间戳与注入时钟一致（文档 5.1：时间有序性不作为业务时间）。"""
        start = datetime(2026, 1, 2, 3, 4, 5, 678000, tzinfo=timezone.utc)
        clock = ManualClock(start)
        u = UuidV7Generator(clock).new_uuid()
        ts_ms = u.int >> 80
        assert ts_ms == int(start.timestamp() * 1000)

    def test_string_form_parses(self) -> None:
        gen = UuidV7Generator()
        s = gen.new_id()
        assert isinstance(s, str)
        assert uuid.UUID(s).version == 7


class TestMonotonicity:
    def test_strictly_increasing_same_process(self) -> None:
        """同进程连续生成严格递增（文档 5.2：单调一致假设）。"""
        gen = UuidV7Generator()
        ids = [uuid.UUID(gen.new_id()) for _ in range(5000)]
        for a, b in zip(ids, ids[1:], strict=False):
            assert a.int < b.int

    def test_strictly_increasing_frozen_clock(self) -> None:
        """同一毫秒内依靠随机计数段递增，仍严格递增。"""
        clock = ManualClock(datetime(2026, 6, 1, tzinfo=timezone.utc))
        gen = UuidV7Generator(clock)
        ids = [uuid.UUID(gen.new_id()) for _ in range(1000)]
        for a, b in zip(ids, ids[1:], strict=False):
            assert a.int < b.int

    def test_clock_rollback_still_increasing(self) -> None:
        """时钟回拨场景不破坏严格单调（文档 5.2：含时钟回拨场景）。"""
        clock = ManualClock(datetime(2026, 6, 1, tzinfo=timezone.utc))
        gen = UuidV7Generator(clock)
        first = uuid.UUID(gen.new_id())
        clock.advance(-3600)  # 回拨 1 小时
        second = uuid.UUID(gen.new_id())
        clock.advance(-3600)
        third = uuid.UUID(gen.new_id())
        assert first.int < second.int < third.int

    def test_no_duplicates_large_sample(self) -> None:
        gen = UuidV7Generator()
        assert len({gen.new_id() for _ in range(2000)}) == 2000


class TestTokenGenerator:
    def test_urlsafe_charset_and_uniqueness(self) -> None:
        tg = TokenGenerator()
        tokens = [tg.new_token() for _ in range(100)]
        for t in tokens:
            assert _TOKEN_RE.fullmatch(t)
        assert len(set(tokens)) == 100

    def test_nbytes_scales(self) -> None:
        tg = TokenGenerator()
        assert len(tg.new_token(16)) < len(tg.new_token(64))

    def test_invalid_nbytes(self) -> None:
        with pytest.raises(ValueError):
            TokenGenerator().new_token(0)


class TestIdGenerator:
    def test_satisfies_port(self) -> None:
        """组合实现满足 ports.IdGenerator（文档 4.4）。"""
        gen = IdGenerator(SystemClock())
        assert isinstance(gen, ports.IdGenerator)
        assert isinstance(gen.new_id(), str)
        assert isinstance(gen.new_token(), str)

    def test_new_id_monotonic(self) -> None:
        gen = IdGenerator()
        ids = [uuid.UUID(gen.new_id()) for _ in range(500)]
        for a, b in zip(ids, ids[1:], strict=False):
            assert a.int < b.int
