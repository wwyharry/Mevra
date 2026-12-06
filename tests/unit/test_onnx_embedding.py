"""本地 ONNX Embedding 适配器测试（ADR-012、INV-023）。

模型文件缺失或 onnxruntime/tokenizers 未安装时 skip（deploy/models/download_embedding.py）。
真实语义冒烟：语义相近但词面不同的中文文本余弦相似度必须高于无关文本。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from agent_memory.infrastructure.adapters.onnx_embedding import (
    OnnxEmbeddingGateway,
    resolve_onnx_model_dir,
)

pytestmark = pytest.mark.integration

MODEL_DIR = Path(__file__).resolve().parents[2] / "models" / "bge-small-zh-v1.5"


def _model_ready() -> bool:
    try:
        __import__("onnxruntime")
        __import__("tokenizers")
    except ImportError:
        return False
    return (MODEL_DIR / "onnx" / "model_quantized.onnx").is_file()


requires_model = pytest.mark.skipif(
    not _model_ready(),
    reason="ONNX 模型或依赖缺失（运行 deploy/models/download_embedding.py）",
)


@requires_model
def test_onnx_identity_and_stub_flag() -> None:
    gateway = OnnxEmbeddingGateway(MODEL_DIR)
    identity = gateway.identity()
    assert gateway.is_stub is False
    assert identity.dimensions == 512
    assert identity.embedding_model == "bge-small-zh-v1.5"
    # 模型修订来自文件内容哈希：同文件同身份（10.5 可复现）
    again = OnnxEmbeddingGateway(MODEL_DIR)
    assert again.identity().render() == identity.render()
    assert identity.render().startswith("vector:bge-small-zh-v1.5:onnx-sha256-")


@requires_model
def test_onnx_semantic_smoke_passes() -> None:
    """INV-023：语义相近、词面不同的中文文本可召回。"""
    from agent_memory.infrastructure.adapters.embedding_gateway import (
        cosine_similarity,
        smoke_semantic_recall,
    )

    gateway = OnnxEmbeddingGateway(MODEL_DIR)
    assert smoke_semantic_recall(gateway) is True
    q, s, u = gateway.embed(
        [
            "如何让家里的猫咪保持心情愉悦",
            "给宠物准备玩具与充足陪伴有助于它情绪稳定",
            "本季度营收同比增长了十二个百分点",
        ]
    )
    assert cosine_similarity(q.vector, s.vector) > cosine_similarity(q.vector, u.vector)


@requires_model
def test_onnx_embedding_deterministic_and_batched() -> None:
    gateway = OnnxEmbeddingGateway(MODEL_DIR)
    first = gateway.embed(["检索增强生成"])
    second = gateway.embed(["检索增强生成"])
    assert [x.vector for x in first] == [x.vector for x in second]
    batch = gateway.embed(["第一条", "第二条", "第三条"])
    assert len(batch) == 3
    for result in batch:
        norm = sum(c * c for c in result.vector) ** 0.5
        assert norm == pytest.approx(1.0, abs=1e-4)
        assert result.dimensions == 512


@requires_model
def test_onnx_model_dir_resolution(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # 显式目录优先
    assert resolve_onnx_model_dir(str(MODEL_DIR)) == MODEL_DIR
    # 环境变量回退
    monkeypatch.setenv("AGENT_MEMORY_ONNX_MODEL_DIR", str(MODEL_DIR))
    assert resolve_onnx_model_dir(None) == MODEL_DIR
    # 不存在的显式目录 → 视为未配置
    missing = tmp_path / "nope"
    assert resolve_onnx_model_dir(str(missing)) is None
