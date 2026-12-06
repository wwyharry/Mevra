"""值对象测试（文档 5.1、8.3）。

覆盖：NFKC 规范化、别名表、空串哨兵、ValidRange 左闭右开/无界/非法区间、
哈希确定性。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from agent_memory.domain.value_objects import (
    ALIAS_TABLE_VERSION,
    SUBJECT_KEY_VERSION,
    ValidRange,
    content_hash,
    normalize_text,
    sha256_hex,
    subject_key_normalize,
)

UTC = timezone.utc


class TestSha256Hex:
    def test_known_vector(self) -> None:
        assert (
            sha256_hex("")
            == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        )

    def test_str_and_bytes_equal(self) -> None:
        assert sha256_hex("abc") == sha256_hex(b"abc")

    def test_lowercase_hex(self) -> None:
        digest = sha256_hex("x")
        assert digest == digest.lower()
        assert len(digest) == 64

    def test_content_hash_binds_normalized_text(self) -> None:
        assert content_hash("a") == sha256_hex("a")
        assert content_hash("a") != content_hash("b")


class TestNormalizeText:
    def test_nfkc_fullwidth(self) -> None:
        """Unicode NFKC：全角归半角（文档 8.3）。"""
        assert normalize_text("ＮＹＣ") == "nyc"

    def test_lowercase_and_whitespace_collapse(self) -> None:
        assert normalize_text("  Hello   World \t\n") == "hello world"

    def test_idempotent_on_normalized(self) -> None:
        t = normalize_text("Ｆｏｏ　Ｂａｒ")
        assert normalize_text(t) == t


class TestSubjectKeyNormalize:
    def test_versions(self) -> None:
        assert SUBJECT_KEY_VERSION == "subject-key-v1"
        assert ALIAS_TABLE_VERSION == "alias-table-v1"

    def test_nfkc_and_lowercase(self) -> None:
        key, alias_applied = subject_key_normalize("Ｎｅｗ　Ｙｏｒｋ")
        assert key == "new_york"
        assert alias_applied is False

    def test_punctuation_becomes_underscore(self) -> None:
        key, _ = subject_key_normalize("a,b。c")
        assert key == "a_b_c"

    def test_edge_underscores_stripped(self) -> None:
        key, _ = subject_key_normalize("_hello_")
        assert key == "hello"

    def test_empty_string_sentinel(self) -> None:
        """空串/纯空白映射为 `_empty_` 哨兵（8.3 候选稳定键）。"""
        assert subject_key_normalize("") == ("_empty_", False)
        assert subject_key_normalize("   ") == ("_empty_", False)
        assert subject_key_normalize("，。！") == ("_empty_", False)

    def test_alias_map_applied(self) -> None:
        """常见别名表：模型只能提议别名，不能决定同身份（8.3）。"""
        alias_map = {"ny": "new_york", "nyc": "new_york"}
        key, alias_applied = subject_key_normalize("NY", alias_map=alias_map)
        assert key == "new_york"
        assert alias_applied is True

    def test_alias_map_not_applied(self) -> None:
        key, alias_applied = subject_key_normalize("other", alias_map={"ny": "new_york"})
        assert key == "other"
        assert alias_applied is False


class TestValidRange:
    def test_left_closed_right_open(self) -> None:
        """左闭右开 `[)`（文档 5.1 tstzrange）。"""
        lower = datetime(2026, 1, 1, tzinfo=UTC)
        upper = datetime(2026, 2, 1, tzinfo=UTC)
        rng = ValidRange(lower=lower, upper=upper)
        assert rng.contains(lower) is True
        assert rng.contains(upper) is False
        assert rng.contains(upper - timedelta(seconds=1)) is True
        assert rng.contains(lower - timedelta(seconds=1)) is False

    def test_unbounded(self) -> None:
        rng = ValidRange.unbounded()
        assert rng.lower is None and rng.upper is None
        assert rng.contains(datetime(1970, 1, 1, tzinfo=UTC)) is True
        assert rng.contains(datetime(2100, 1, 1, tzinfo=UTC)) is True

    def test_half_open_bounds(self) -> None:
        lower_only = ValidRange(lower=datetime(2026, 1, 1, tzinfo=UTC))
        assert lower_only.contains(datetime(2025, 12, 31, tzinfo=UTC)) is False
        assert lower_only.contains(datetime(2026, 1, 1, tzinfo=UTC)) is True
        upper_only = ValidRange(upper=datetime(2026, 1, 1, tzinfo=UTC))
        assert upper_only.contains(datetime(2025, 12, 31, tzinfo=UTC)) is True
        assert upper_only.contains(datetime(2026, 1, 1, tzinfo=UTC)) is False

    def test_invalid_interval_rejected(self) -> None:
        """非法区间：lower >= upper 拒绝（空区间不允许）。"""
        t = datetime(2026, 1, 1, tzinfo=UTC)
        with pytest.raises(ValueError):
            ValidRange(lower=t, upper=t)
        with pytest.raises(ValueError):
            ValidRange(lower=t + timedelta(days=1), upper=t)

    def test_naive_bounds_rejected(self) -> None:
        with pytest.raises(ValueError):
            ValidRange(lower=datetime(2026, 1, 1))
        with pytest.raises(ValueError):
            ValidRange(upper=datetime(2026, 1, 1))

    def test_naive_query_rejected(self) -> None:
        rng = ValidRange.unbounded()
        with pytest.raises(ValueError):
            rng.contains(datetime(2026, 1, 1))

    def test_json_roundtrip(self) -> None:
        rng = ValidRange(
            lower=datetime(2026, 1, 1, tzinfo=UTC), upper=datetime(2026, 2, 1, tzinfo=UTC)
        )
        assert ValidRange.from_json(rng.to_json()) == rng

    def test_from_json_naive_assumed_utc(self) -> None:
        rng = ValidRange.from_json({"lower": "2026-01-01T00:00:00", "upper": None})
        assert rng.lower is not None
        assert rng.lower.tzinfo is not None
        assert rng.lower.utcoffset() == timedelta(0)

    def test_from_json_unbounded(self) -> None:
        rng = ValidRange.from_json({"lower": None, "upper": None})
        assert rng == ValidRange.unbounded()
