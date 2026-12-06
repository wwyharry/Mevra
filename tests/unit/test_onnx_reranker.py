"""本地 ONNX Cross-Encoder 精排器单元测试。"""

from __future__ import annotations

from pathlib import Path

import pytest

from agent_memory.domain.errors import CapabilityUnavailableError
from agent_memory.infrastructure.adapters.onnx_reranker import OnnxCrossEncoderReranker

_DEFAULT_RERANKER_DIR = Path("models/ms-marco-MiniLM-L-6-v2")


def test_missing_model_dir_raises_capability_unavailable(tmp_path: Path) -> None:
    with pytest.raises(CapabilityUnavailableError):
        OnnxCrossEncoderReranker(tmp_path / "missing")


@pytest.mark.skipif(
    not (_DEFAULT_RERANKER_DIR / "onnx" / "model_quantized.onnx").is_file(),
    reason="local ONNX reranker model not downloaded",
)
def test_real_onnx_reranker_ranks_relevant_passage_first() -> None:
    reranker = OnnxCrossEncoderReranker(_DEFAULT_RERANKER_DIR)
    assert reranker.identity.startswith("reranker:ms-marco-MiniLM-L-6-v2:onnx-sha256-")
    passages = [
        "Alice went grocery shopping and bought apples and orange juice.",
        "Production primary database runs PostgreSQL 17 with the pgvector extension.",
        "The weather in Seattle was rainy all afternoon.",
    ]
    hits = reranker.rerank("What database does production use?", passages)
    assert hits[0].index == 1
    assert hits[0].score > hits[1].score
    assert hits[0].score > 0.5
