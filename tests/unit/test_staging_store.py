"""LocalStagingStore 测试（文档 3.4、12.7）。

全部使用 tmp_path，不依赖数据库；覆盖 key 安全化、原子写一致性、元数据与幂等。
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from agent_memory.domain.errors import InvariantViolationError, ValidationError
from agent_memory.domain.ports import StagingEntry, StagingStore
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore


def _entry(key: str = "job-1", payload: bytes = b"payload") -> StagingEntry:
    return StagingEntry(
        key=key,
        payload=payload,
        watermark=42,
        input_hash="ab" * 32,
        algorithm_identity="lexical:gin:jieba-0.42.1-dictv3:simple:rank=ts_rank_cd",
    )


@pytest.fixture()
def staging(tmp_path: Path) -> LocalStagingStore:
    return LocalStagingStore(tmp_path)


class TestRoundtrip:
    def test_put_get_preserves_all_fields(self, staging: LocalStagingStore) -> None:
        entry = _entry(payload=b"\x00\x01\x02 binary \xff\xfe")
        staging.put(entry)
        got = staging.get("job-1")
        assert got == entry

    def test_get_missing_returns_none(self, staging: LocalStagingStore) -> None:
        assert staging.get("absent") is None

    def test_put_overwrites(self, staging: LocalStagingStore) -> None:
        staging.put(_entry(payload=b"v1"))
        staging.put(_entry(payload=b"v2-longer"))
        assert staging.get("job-1") is not None
        assert staging.get("job-1").payload == b"v2-longer"

    def test_record_contains_metadata_and_base64_payload(
        self, staging: LocalStagingStore, tmp_path: Path
    ) -> None:
        """JSON 记录含 watermark/input_hash/algorithm_identity 元数据与 base64 payload。"""
        staging.put(_entry())
        (record_path,) = (tmp_path / "staging").glob("*.json")
        record = json.loads(record_path.read_text(encoding="utf-8"))
        assert record["key"] == "job-1"
        assert record["watermark"] == 42
        assert record["input_hash"] == "ab" * 32
        assert record["algorithm_identity"].startswith("lexical:")
        assert isinstance(record["payload_b64"], str)


class TestKeySafety:
    @pytest.mark.parametrize(
        "key",
        ["../escape", "..", "a/b/c", "/abs/path", "staging/../x", "键/ключ/キー", "x" * 1024],
    )
    def test_traversal_keys_stored_safely(
        self, staging: LocalStagingStore, key: str, tmp_path: Path
    ) -> None:
        """key 经 sha256 安全化落盘，任意字符都不构成路径穿越（文档 3.3）。"""
        staging.put(_entry(key=key))
        got = staging.get(key)
        assert got is not None
        assert got.key == key
        # 所有物理文件都在 staging 目录内
        for p in tmp_path.rglob("*"):
            if p.is_file():
                assert p.parent == tmp_path / "staging", f"文件越出 staging: {p}"

    def test_file_name_is_hash_of_key(self, staging: LocalStagingStore, tmp_path: Path) -> None:
        staging.put(_entry(key="probe"))
        expected = hashlib.sha256(b"probe").hexdigest()
        assert (tmp_path / "staging" / f"{expected}.json").is_file()

    @pytest.mark.parametrize("bad_key", ["", "\x00bad", "x" * 1025])
    def test_invalid_keys_rejected(self, staging: LocalStagingStore, bad_key: str) -> None:
        with pytest.raises(ValidationError):
            staging.put(_entry(key=bad_key))
        with pytest.raises(ValidationError):
            staging.get(bad_key)
        with pytest.raises(ValidationError):
            staging.delete(bad_key)


class TestListDelete:
    def test_list_keys_sorted_with_prefix(self, staging: LocalStagingStore) -> None:
        for key in ["proj-b", "proj-a", "other"]:
            staging.put(_entry(key=key))
        assert staging.list_keys() == ["other", "proj-a", "proj-b"]
        assert staging.list_keys(prefix="proj-") == ["proj-a", "proj-b"]

    def test_delete_idempotent(self, staging: LocalStagingStore) -> None:
        staging.put(_entry())
        staging.delete("job-1")
        staging.delete("job-1")
        assert staging.get("job-1") is None

    def test_corrupt_record_raises(self, staging: LocalStagingStore, tmp_path: Path) -> None:
        """记录损坏显式报错，不静默按缺失处理。"""
        staging.put(_entry())
        (record_path,) = (tmp_path / "staging").glob("*.json")
        record_path.write_text("{not json", encoding="utf-8")
        with pytest.raises(InvariantViolationError):
            staging.get("job-1")
        with pytest.raises(InvariantViolationError):
            staging.list_keys()


class TestAtomicity:
    def test_no_tmp_leftovers_after_put(self, staging: LocalStagingStore, tmp_path: Path) -> None:
        """写入与原子写一致（文档 3.4）：成功与异常都不留半成品。"""
        staging.put(_entry())
        assert [p for p in (tmp_path / "staging").rglob("*") if ".tmp-" in p.name] == []

    def test_failed_put_leaves_no_partial_file(
        self, staging: LocalStagingStore, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        def boom(*_args: object, **_kwargs: object) -> None:
            raise OSError("disk full (simulated)")

        monkeypatch.setattr("agent_memory.platform.fs.os.replace", boom)
        with pytest.raises(OSError):
            staging.put(_entry(key="crash"))
        assert staging.get("crash") is None
        assert [p for p in (tmp_path / "staging").rglob("*") if p.is_file()] == []


class TestPortConformance:
    def test_satisfies_staging_store_port(self, staging: LocalStagingStore) -> None:
        assert isinstance(staging, StagingStore)
