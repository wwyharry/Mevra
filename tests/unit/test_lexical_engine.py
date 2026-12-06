"""词法引擎测试（文档 10.3、10.5）。

覆盖：jieba 分词版本稳定与格式、中文/英文/数字混合 tokenize、规范化
（NFKC + 小写 + 空白折叠 + 英文数字归一）、tsquery 转义、to_tsvector 拼接、
算法身份（default_gin、simple 恒定——禁止 english）。不依赖数据库。
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from agent_memory.domain.algorithm_identity import LexicalAlgorithmIdentity
from agent_memory.domain.errors import ValidationError
from agent_memory.infrastructure.adapters.lexical_engine import (
    JiebaLexicalEngine,
    build_tsquery,
    normalize_for_index,
    to_tsvector_text,
)

_VERSION_RE = re.compile(r"\Ajieba-\d+\.\d+\.\d+-dictv1\Z")


class TestTokenizerVersion:
    def test_version_format_and_stability(self) -> None:
        """tokenizer_version = jieba-{版本}-dictv1，实例间稳定（文档 10.3 版本化）。"""
        e1 = JiebaLexicalEngine()
        e2 = JiebaLexicalEngine()
        assert _VERSION_RE.match(e1.tokenizer_version()), e1.tokenizer_version()
        assert e1.tokenizer_version() == e2.tokenizer_version()
        assert e1.tokenizer_version().startswith("jieba-0.42.1-")

    def test_custom_dict_version_bumps_identity(self) -> None:
        e = JiebaLexicalEngine(dict_version="dictv2")
        assert e.tokenizer_version().endswith("-dictv2")


class TestNormalize:
    def test_nfkc_lower_whitespace(self) -> None:
        assert normalize_for_index("ＡＢＣ　ＸＹＺ") == "abc xyz"
        assert normalize_for_index("Hello\n  World") == "hello world"

    def test_digit_normalization(self) -> None:
        """英文数字归一：全角数字→ASCII、Unicode 数字→ASCII（文档 10.3）。"""
        assert normalize_for_index("１２３") == "123"
        assert normalize_for_index("价格 ١٢٣ 元") == "价格 123 元"

    def test_zero_width_stripped(self) -> None:
        assert normalize_for_index("零\u200b宽") == "零宽"

    def test_engine_normalize_delegates(self) -> None:
        engine = JiebaLexicalEngine()
        assert engine.normalize("ＡＢＣ１２３") == "abc123"


class TestTokenize:
    def test_mixed_cn_en_digits(self) -> None:
        """中文英文数字混合分词合理（精确模式，文档 10.3-1）。"""
        engine = JiebaLexicalEngine()
        tokens = list(engine.tokenize("ＡＢＣ公司2025年营收１２３元"))
        assert tokens == ["abc", "公司", "2025", "年", "营收", "123", "元"]

    def test_precise_mode(self) -> None:
        engine = JiebaLexicalEngine()
        assert list(engine.tokenize("怎样缓解久坐带来的腰背不适")) == [
            "怎样", "缓解", "久坐", "带来", "的", "腰背", "不适",
        ]

    def test_deterministic(self) -> None:
        engine = JiebaLexicalEngine()
        text = "跨平台一致性与事务护栏"
        assert list(engine.tokenize(text)) == list(engine.tokenize(text))

    def test_empty_text(self) -> None:
        assert list(JiebaLexicalEngine().tokenize("   ")) == []

    def test_custom_dict_loaded(self, tmp_path: Path) -> None:
        """自定义词典可由 config 词典文件加载，分词结果随之变化（文档 10.3-1）。"""
        dict_file = tmp_path / "user_dict.txt"
        dict_file.write_text("长尾词表测试 100 nz\n", encoding="utf-8")
        with_dict = JiebaLexicalEngine(dict_path=dict_file, dict_version="dictv2")
        without = JiebaLexicalEngine()
        assert "长尾词表测试" in list(with_dict.tokenize("这是长尾词表测试的效果"))
        assert "长尾词表测试" not in list(without.tokenize("这是长尾词表测试的效果"))

    def test_missing_dict_file_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(ValidationError):
            JiebaLexicalEngine(dict_path=tmp_path / "nope.txt")


class TestTsvectorAndTsquery:
    def test_to_tsvector_text_joins_tokens(self) -> None:
        """token 流空格拼接为 normalized_text，供 to_tsvector('simple', ...)（10.3-2）。"""
        assert to_tsvector_text(["abc", "公司", "2025"]) == "abc 公司 2025"
        assert to_tsvector_text(["a", "", " ", "b"]) == "a b"

    def test_engine_to_tsvector_text(self) -> None:
        engine = JiebaLexicalEngine()
        assert engine.to_tsvector_text("ＡＢＣ公司2025年") == "abc 公司 2025 年"

    def test_build_tsquery_escapes_specials(self) -> None:
        """转义特殊字符：单引号加倍包裹，& | ! ( ) : * 不再是操作符（10.3-3）。"""
        assert build_tsquery(["O'Brien", "a&b", "fat"]) == "'O''Brien' & 'a&b' & 'fat'"

    def test_build_tsquery_skips_punct_only(self) -> None:
        assert build_tsquery(["!!!", "，", "foo"]) == "'foo'"

    def test_build_tsquery_empty(self) -> None:
        assert build_tsquery([]) == ""
        assert build_tsquery(["  ", ""]) == ""

    def test_engine_build_tsquery_from_text(self) -> None:
        engine = JiebaLexicalEngine()
        assert engine.build_tsquery("abc 公司") == "'abc' & '公司'"

    def test_write_query_tokenizer_consistency(self) -> None:
        """写入与查询侧同一 tokenizer 版本：token 流一致（10.3-3 混查禁止）。"""
        engine = JiebaLexicalEngine()
        text = "事务内不得调用模型"
        written = engine.to_tsvector_text(text)
        queried = build_tsquery(engine.tokenize(text))
        assert written.replace(" ", " & ") == queried.replace("'", "")


class TestAlgorithmIdentity:
    def test_default_gin_identity(self) -> None:
        """算法身份由实际配置计算生成（文档 10.5）。"""
        engine = JiebaLexicalEngine()
        identity = engine.algorithm_identity()
        assert identity.backend == "gin"
        assert identity.text_config == "simple"
        assert identity.rank == "ts_rank_cd"
        assert (
            identity.render()
            == f"lexical:gin:{engine.tokenizer_version()}:simple:rank=ts_rank_cd"
        )

    def test_english_config_forbidden(self) -> None:
        """禁止 english 配置：词干/停用词过滤破坏中文 token 并误删否定词（10.3）。"""
        with pytest.raises(ValidationError):
            LexicalAlgorithmIdentity(
                backend="gin",
                tokenizer_version="jieba-0.42.1-dictv1",
                text_config="english",
                rank="ts_rank_cd",
            )
