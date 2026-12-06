"""算法身份测试（文档 10.5，ADR-014）。

覆盖：强制格式渲染、bm25 缺参拒绝、english 配置拒绝（10.3）、
assert_identity_match 阻断语义（INV-018）。
"""

from __future__ import annotations

import re

import pytest

from agent_memory.domain.algorithm_identity import (
    LexicalAlgorithmIdentity,
    VectorAlgorithmIdentity,
    assert_identity_match,
)
from agent_memory.domain.errors import AlgorithmIdentityMismatchError, ValidationError

_LEXICAL_RE = re.compile(
    r"\Alexical:(gin|bm25):[^:]+:[^:]+:rank=(ts_rank_cd|bm25)(:k1=[^:]+:b=[^:]+)?\Z"
)
_VECTOR_RE = re.compile(r"\Avector:[^:]+:[^:]+:\d+:[^:]+\Z")


class TestLexicalIdentity:
    def test_default_gin_render(self) -> None:
        """格式：lexical:{backend}:{tokenizer_version}:{text_config}:rank={...}（10.5）。"""
        ident = LexicalAlgorithmIdentity.default_gin("jieba-0.42.1-dictv3")
        assert ident.render() == "lexical:gin:jieba-0.42.1-dictv3:simple:rank=ts_rank_cd"
        assert _LEXICAL_RE.match(ident.render())

    def test_bm25_render_includes_k1_b(self) -> None:
        ident = LexicalAlgorithmIdentity(
            backend="bm25",
            tokenizer_version="zhparser-v2",
            text_config="chinese_cfg_v1",
            rank="bm25",
            k1=1.2,
            b=0.75,
        )
        assert ident.render() == (
            "lexical:bm25:zhparser-v2:chinese_cfg_v1:rank=bm25:k1=1.2:b=0.75"
        )
        assert _LEXICAL_RE.match(ident.render())

    def test_bm25_requires_k1_and_b(self) -> None:
        """bm25 缺参拒绝（10.5：k1/b 进算法身份）。"""
        with pytest.raises(ValidationError):
            LexicalAlgorithmIdentity(
                backend="bm25",
                tokenizer_version="zhparser-v2",
                text_config="chinese_cfg_v1",
                rank="bm25",
            )
        with pytest.raises(ValidationError):
            LexicalAlgorithmIdentity(
                backend="bm25",
                tokenizer_version="zhparser-v2",
                text_config="chinese_cfg_v1",
                rank="bm25",
                k1=1.2,
            )

    def test_english_config_forbidden(self) -> None:
        """禁止 english 配置：破坏已分词中文 token、误删否定词（10.3）。"""
        with pytest.raises(ValidationError) as excinfo:
            LexicalAlgorithmIdentity(
                backend="gin",
                tokenizer_version="jieba-0.42.1-dictv3",
                text_config="english",
                rank="ts_rank_cd",
            )
        assert "english" in str(excinfo.value)

    def test_unknown_backend_rejected(self) -> None:
        with pytest.raises(ValidationError):
            LexicalAlgorithmIdentity(
                backend="whoosh",
                tokenizer_version="v1",
                text_config="simple",
                rank="ts_rank_cd",
            )

    def test_unknown_rank_rejected(self) -> None:
        with pytest.raises(ValidationError):
            LexicalAlgorithmIdentity(
                backend="gin",
                tokenizer_version="v1",
                text_config="simple",
                rank="tfidf",
            )

    def test_ts_rank_is_not_bm25(self) -> None:
        """该路径是 ts_rank，不是 BM25（10.3/10.4：如实命名）。"""
        ident = LexicalAlgorithmIdentity.default_gin("v1")
        assert ident.rank == "ts_rank_cd"
        assert "bm25" not in ident.render()


class TestVectorIdentity:
    def test_render_format(self) -> None:
        ident = VectorAlgorithmIdentity(
            embedding_model="bge-m3",
            model_revision="rev-7",
            dimensions=1024,
            normalization_version="norm-v1",
        )
        assert ident.render() == "vector:bge-m3:rev-7:1024:norm-v1"
        assert _VECTOR_RE.match(ident.render())

    def test_dimensions_must_be_positive(self) -> None:
        with pytest.raises(ValidationError):
            VectorAlgorithmIdentity(
                embedding_model="m", model_revision="r", dimensions=0, normalization_version="n"
            )

    def test_model_and_revision_required(self) -> None:
        with pytest.raises(ValidationError):
            VectorAlgorithmIdentity(
                embedding_model="", model_revision="r", dimensions=8, normalization_version="n"
            )
        with pytest.raises(ValidationError):
            VectorAlgorithmIdentity(
                embedding_model="m", model_revision="", dimensions=8, normalization_version="n"
            )

    def test_component_change_changes_identity(self) -> None:
        """更换任一成分必须创建新投影版本（10.5）。"""
        base = dict(
            embedding_model="m", model_revision="r", dimensions=8, normalization_version="n"
        )
        ident = VectorAlgorithmIdentity(**base)  # type: ignore[arg-type]
        for field_name, value in (
            ("model_revision", "r2"),
            ("dimensions", 16),
            ("normalization_version", "n2"),
        ):
            mutated = dict(base)
            mutated[field_name] = value
            assert VectorAlgorithmIdentity(**mutated).render() != ident.render()  # type: ignore[arg-type]


class TestAssertIdentityMatch:
    def test_match_passes(self) -> None:
        ident = LexicalAlgorithmIdentity.default_gin("v1")
        assert_identity_match(ident.render(), ident.render())

    def test_mismatch_blocks(self) -> None:
        """启动/切换校验：不符报 ALGORITHM_IDENTITY_MISMATCH 并阻断（INV-018）。"""
        with pytest.raises(AlgorithmIdentityMismatchError) as excinfo:
            assert_identity_match("lexical:gin:v1:simple:rank=ts_rank_cd", "lexical:bm25:...")
        assert excinfo.value.error_code == "ALGORITHM_IDENTITY_MISMATCH"
        assert excinfo.value.context == {
            "expected": "lexical:gin:v1:simple:rank=ts_rank_cd",
            "actual": "lexical:bm25:...",
        }
