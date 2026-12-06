"""事务护栏测试（文档 9.1 回归护栏，INV-016）。

覆盖：ThreadTxnMarker 线程局部语义、wrap_with_txn_guard 在持事务标记时抛错、
无标记时正常调用、属性透传。不依赖数据库。
"""

from __future__ import annotations

import threading

import pytest

from agent_memory.domain.errors import InvariantViolationError
from agent_memory.infrastructure.adapters.embedding_gateway import DeterministicEmbeddingGateway
from agent_memory.infrastructure.adapters.guardrails import (
    ThreadTxnMarker,
    guarded_call,
    wrap_with_txn_guard,
)
from agent_memory.infrastructure.adapters.model_gateway import DeterministicModelGateway


class _FakeGateway:
    """最小网关替身：一个方法 + 一个纯属性。"""

    def __init__(self) -> None:
        self.calls = 0
        self.name = "fake"

    def run(self, x: int) -> int:
        self.calls += 1
        return x + 1


class TestThreadTxnMarker:
    def test_default_closed(self) -> None:
        assert ThreadTxnMarker().is_open is False

    def test_set_clear(self) -> None:
        marker = ThreadTxnMarker()
        marker.set()
        assert marker.is_open is True
        marker.clear()
        assert marker.is_open is False

    def test_thread_local(self) -> None:
        """线程局部：主线程的标记不影响其他线程（文档 9.1）。"""
        marker = ThreadTxnMarker()
        marker.set()
        seen: dict[str, bool] = {}

        def check() -> None:
            seen["other"] = marker.is_open

        t = threading.Thread(target=check)
        t.start()
        t.join()
        assert seen["other"] is False
        assert marker.is_open is True


class TestWrapWithTxnGuard:
    def test_calls_pass_without_marker(self) -> None:
        fake = _FakeGateway()
        guarded = wrap_with_txn_guard(fake, ThreadTxnMarker())
        assert guarded.run(1) == 2
        assert fake.calls == 1

    def test_raises_when_txn_open(self) -> None:
        """持事务标记时调用直接抛错（INV-016：违规调用数必须为 0）。"""
        fake = _FakeGateway()
        marker = ThreadTxnMarker()
        guarded = wrap_with_txn_guard(fake, marker)
        marker.set()
        with pytest.raises(InvariantViolationError) as excinfo:
            guarded.run(1)
        assert excinfo.value.error_code == "INVARIANT_VIOLATION"
        assert fake.calls == 0  # 调用被拦截，未真正执行

    def test_passes_again_after_clear(self) -> None:
        fake = _FakeGateway()
        marker = ThreadTxnMarker()
        guarded = wrap_with_txn_guard(fake, marker)
        marker.set()
        with pytest.raises(InvariantViolationError):
            guarded.run(1)
        marker.clear()
        assert guarded.run(1) == 2

    def test_attribute_passthrough(self) -> None:
        """纯属性读取不受护栏影响（非外部调用）。"""
        marker = ThreadTxnMarker()
        guarded = wrap_with_txn_guard(_FakeGateway(), marker)
        marker.set()
        assert guarded.name == "fake"

    def test_guard_applies_to_model_gateway(self) -> None:
        """ModelGateway 包装：事务内 extract_structured 被拦截（文档 2.3、9.1）。"""
        marker = ThreadTxnMarker()
        gw = wrap_with_txn_guard(DeterministicModelGateway(), marker)
        marker.set()
        with pytest.raises(InvariantViolationError):
            gw.extract_structured(
                task="t", input_text="x", schema_version="v1", prompt_version="p1"
            )
        with pytest.raises(InvariantViolationError):
            gw.summarize(input_text="x", prompt_version="p1", max_tokens=10)

    def test_guard_applies_to_embedding_gateway(self) -> None:
        marker = ThreadTxnMarker()
        gw = wrap_with_txn_guard(DeterministicEmbeddingGateway(), marker)
        marker.set()
        with pytest.raises(InvariantViolationError):
            gw.embed(["x"])
        assert gw.is_stub is True  # 属性透传


class TestGuardedCall:
    def test_function_level_guard(self) -> None:
        marker = ThreadTxnMarker()
        assert guarded_call(marker, lambda x: x * 2, 3) == 6
        marker.set()
        with pytest.raises(InvariantViolationError):
            guarded_call(marker, lambda x: x * 2, 3)
