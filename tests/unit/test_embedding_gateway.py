"""向量网关测试（文档 4.4、10.6，INV-023 基础）。

覆盖：stub 确定性与 stub 谱系、OpenAICompat 维度校验/L2 归一化/超时重试、
语义冒烟排序逻辑（stub 向量下用可控假数据）、工厂校验。不依赖数据库。
"""

from __future__ import annotations

import json
import math
from typing import Any

import httpx
import pytest

from agent_memory.config import ModelsConfig
from agent_memory.domain import ports
from agent_memory.domain.errors import CapabilityUnavailableError, ValidationError
from agent_memory.infrastructure.adapters.embedding_gateway import (
    SMOKE_SAMPLES,
    STUB_EMBEDDING_MODEL,
    DeterministicEmbeddingGateway,
    OpenAICompatEmbeddingGateway,
    build_embedding_gateway,
    cosine_similarity,
    l2_normalize,
    smoke_semantic_recall,
)


class FakeEmbeddingGateway:
    """可控假向量网关：按文本精确给定向量，用于验证冒烟排序逻辑。"""

    def __init__(self, mapping: dict[str, tuple[float, ...]], *, is_stub: bool = True) -> None:
        self._mapping = mapping
        self._is_stub = is_stub

    @property
    def is_stub(self) -> bool:
        return self._is_stub

    def embed(self, texts):
        results = []
        for text in texts:
            if text not in self._mapping:
                raise KeyError(text)
            vector = self._mapping[text]
            results.append(
                ports.EmbeddingResult(
                    vector=vector,
                    embedding_model="fake",
                    model_revision="fake-v1",
                    dimensions=len(vector),
                    normalization_version="fake-norm",
                )
            )
        return results

    def identity(self):
        raise NotImplementedError


class RaisingEmbeddingGateway:
    """异常网关：冒烟必须吞掉异常并返回 False（能力矩阵如实标记）。"""

    @property
    def is_stub(self) -> bool:
        return True

    def embed(self, texts):
        raise RuntimeError("embedding backend exploded")

    def identity(self):
        raise NotImplementedError


class TestVectorMath:
    def test_cosine_basic(self) -> None:
        assert cosine_similarity((1.0, 0.0), (1.0, 0.0)) == pytest.approx(1.0)
        assert cosine_similarity((1.0, 0.0), (0.0, 1.0)) == pytest.approx(0.0)

    def test_cosine_dimension_mismatch(self) -> None:
        with pytest.raises(ValidationError):
            cosine_similarity((1.0,), (1.0, 2.0))

    def test_l2_normalize_unit_norm(self) -> None:
        v = l2_normalize((3.0, 4.0))
        assert math.sqrt(sum(x * x for x in v)) == pytest.approx(1.0)

    def test_l2_normalize_zero_vector(self) -> None:
        with pytest.raises(ValidationError):
            l2_normalize((0.0, 0.0))


class TestDeterministicStub:
    def test_deterministic_same_text(self) -> None:
        gw = DeterministicEmbeddingGateway(dimensions=32)
        (a,) = gw.embed(["同一段文本"])
        (b,) = gw.embed(["同一段文本"])
        assert a.vector == b.vector
        assert len(a.vector) == 32

    def test_different_text_different_vector(self) -> None:
        gw = DeterministicEmbeddingGateway(dimensions=32)
        (a,) = gw.embed(["文本甲"])
        (b,) = gw.embed(["文本乙"])
        assert a.vector != b.vector

    def test_stub_lineage(self) -> None:
        """is_stub=True、normalization_version 带 stub 标记、identity=local_hash（10.6）。"""
        gw = DeterministicEmbeddingGateway(dimensions=16, normalization_version="l2-v1")
        assert gw.is_stub is True
        (res,) = gw.embed(["x"])
        assert res.embedding_model == STUB_EMBEDDING_MODEL == "local_hash"
        assert res.normalization_version == "l2-v1-stub"
        identity = gw.identity()
        assert identity.embedding_model == "local_hash"
        assert identity.normalization_version.endswith("-stub")
        assert "local_hash" in identity.render()

    def test_vector_is_unit_norm(self) -> None:
        gw = DeterministicEmbeddingGateway(dimensions=64)
        (res,) = gw.embed(["单位向量检查"])
        norm = math.sqrt(sum(x * x for x in res.vector))
        assert norm == pytest.approx(1.0)

    def test_satisfies_port(self) -> None:
        assert isinstance(DeterministicEmbeddingGateway(), ports.EmbeddingGateway)


class TestOpenAICompat:
    def _gateway(self, handler, **kwargs) -> OpenAICompatEmbeddingGateway:
        defaults = {
            "embedding_model": "text-embedding-3-small-2025-01-15",
            "model_revision": "v9",
            "dimensions": 3,
            "normalization_version": "l2-v1",
            "api_base": "https://api.example.com/v1",
            "api_key": "test-key",
            "timeout_seconds": 5.0,
            "max_retries": 2,
            "backoff_seconds": 0.0,
            "transport": httpx.MockTransport(handler),
        }
        defaults.update(kwargs)
        return OpenAICompatEmbeddingGateway(**defaults)

    def test_request_and_response(self) -> None:
        seen: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return httpx.Response(
                200,
                json={
                    "data": [
                        {"index": 0, "embedding": [3.0, 4.0, 0.0]},
                        {"index": 1, "embedding": [0.0, 0.0, 2.0]},
                    ]
                },
            )

        gw = self._gateway(handler)
        results = gw.embed(["甲", "乙"])
        assert seen[0].url.path.endswith("/embeddings")
        body = json.loads(seen[0].content)
        assert body["model"] == "text-embedding-3-small-2025-01-15"
        assert body["input"] == ["甲", "乙"]
        assert gw.is_stub is False
        # L2 归一化（文档 10.6）
        assert results[0].vector == pytest.approx((0.6, 0.8, 0.0))
        assert results[1].vector == pytest.approx((0.0, 0.0, 1.0))
        for r in results:
            assert math.sqrt(sum(x * x for x in r.vector)) == pytest.approx(1.0)

    def test_identity_from_config(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"data": [{"embedding": [1.0, 0.0, 0.0]}]})

        gw = self._gateway(handler)
        identity = gw.identity()
        assert identity.embedding_model == "text-embedding-3-small-2025-01-15"
        assert identity.model_revision == "v9"
        assert identity.dimensions == 3
        assert identity.normalization_version == "l2-v1"
        assert identity.render() == "vector:text-embedding-3-small-2025-01-15:v9:3:l2-v1"

    def test_dimension_mismatch_rejected(self) -> None:
        """真实维度校验：维度与声明身份不符即阻断（文档 10.5、10.6）。"""

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"data": [{"embedding": [1.0, 2.0]}]})

        gw = self._gateway(handler)
        with pytest.raises(ValidationError):
            gw.embed(["甲"])

    def test_count_mismatch_rejected(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"data": [{"embedding": [1.0, 0.0, 0.0]}]})

        gw = self._gateway(handler)
        with pytest.raises(ValidationError):
            gw.embed(["甲", "乙"])

    def test_timeout_retries_then_raises(self) -> None:
        calls: list[int] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(1)
            raise httpx.ReadTimeout("timed out")

        gw = self._gateway(handler, max_retries=1)
        with pytest.raises(CapabilityUnavailableError):
            gw.embed(["甲"])
        assert len(calls) == 2

    def test_empty_input(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:  # pragma: no cover
            raise AssertionError("不应发起请求")

        gw = self._gateway(handler)
        assert gw.embed([]) == []


class TestSmokeSemanticRecall:
    """语义冒烟（INV-023 基础）：固定样例余弦排序正确，失败返回 False。"""

    @staticmethod
    def _mapping(query_vec, similar_vec, unrelated_vec) -> dict[str, tuple[float, ...]]:
        mapping: dict[str, tuple[float, ...]] = {}
        for query, similar, unrelated in SMOKE_SAMPLES:
            mapping[query] = query_vec
            mapping[similar] = similar_vec
            mapping[unrelated] = unrelated_vec
        return mapping

    def test_ordering_ok(self) -> None:
        """可控假数据：语义相近向量夹角小于无关向量 → 冒烟通过。"""
        gw = FakeEmbeddingGateway(self._mapping((1.0, 0.0), (0.9, 0.1), (0.0, 1.0)))
        assert smoke_semantic_recall(gw) is True

    def test_ordering_wrong_returns_false(self) -> None:
        gw = FakeEmbeddingGateway(self._mapping((1.0, 0.0), (0.0, 1.0), (0.9, 0.1)))
        assert smoke_semantic_recall(gw) is False

    def test_stub_vectors_honestly_fail(self) -> None:
        """local_hash stub 无语义能力：冒烟如实返回 False 供能力矩阵标记（文档 10.6）。"""
        gw = DeterministicEmbeddingGateway(dimensions=64)
        assert smoke_semantic_recall(gw) is False

    def test_exception_returns_false(self) -> None:
        assert smoke_semantic_recall(RaisingEmbeddingGateway()) is False


class TestFactory:
    def test_dev_stub(self) -> None:
        cfg = ModelsConfig(mode="dev", embedding_adapter="deterministic_stub")
        gw = build_embedding_gateway(cfg)
        assert isinstance(gw, DeterministicEmbeddingGateway)
        assert gw.is_stub is True
        assert gw.identity().dimensions == cfg.embedding_dimensions

    def test_prod_stub_rejected(self) -> None:
        """生产模式禁止 stub 向量（INV-017、ADR-012）。"""
        cfg = ModelsConfig(mode="prod", embedding_adapter="deterministic_stub")
        with pytest.raises(ValidationError):
            build_embedding_gateway(cfg)

    def test_openai_compat_missing_key_rejected(self) -> None:
        cfg = ModelsConfig(
            mode="prod",
            embedding_adapter="openai_compat",
            api_key_env="AGENT_MEMORY_TEST_NO_KEY_EMB",
        )
        with pytest.raises(CapabilityUnavailableError):
            build_embedding_gateway(cfg)

    def test_onnx_unavailable(self, tmp_path: Any) -> None:
        """显式 onnx 但模型目录缺失 → CAPABILITY_UNAVAILABLE（不静默降级，0.4）。"""
        cfg = ModelsConfig(
            mode="dev",
            embedding_adapter="onnx",
            embedding_onnx_dir=str(tmp_path / "missing-model"),
        )
        with pytest.raises(CapabilityUnavailableError):
            build_embedding_gateway(cfg)

    def test_auto_dev_without_model_or_key_falls_back_to_stub(
        self, tmp_path: Any, monkeypatch: Any
    ) -> None:
        """auto：无模型、无密钥、开发模式 → 显式 stub（生产模式应拒绝，见 test_startup）。"""
        monkeypatch.delenv("AGENT_MEMORY_MODEL_API_KEY", raising=False)
        monkeypatch.setenv("AGENT_MEMORY_ONNX_MODEL_DIR", str(tmp_path / "missing-model"))
        cfg = ModelsConfig(
            mode="dev",
            embedding_adapter="auto",
            embedding_onnx_dir=str(tmp_path / "missing-model"),
        )
        gw = build_embedding_gateway(cfg)
        assert isinstance(gw, DeterministicEmbeddingGateway)
        assert gw.is_stub is True
