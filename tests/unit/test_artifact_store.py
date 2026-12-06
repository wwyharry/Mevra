"""LocalArtifactStore 测试（文档 3.3、3.4、8.1、8.2）。

全部使用 tmp_path，不依赖数据库；覆盖内容寻址、哈希校验、防穿越、
大小上限与删除重试语义。
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from agent_memory.domain.errors import (
    InvariantViolationError,
    ResourceNotFoundError,
    ValidationError,
)
from agent_memory.domain.ports import ArtifactStore
from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _key(data: bytes) -> str:
    d = _digest(data)
    return f"objects/{d[:2]}/{d}"


@pytest.fixture()
def store(tmp_path: Path) -> LocalArtifactStore:
    return LocalArtifactStore(tmp_path)


class TestPut:
    def test_put_bytes_content_addressed(self, store: LocalArtifactStore, tmp_path: Path) -> None:
        obj = store.put_bytes(b"hello world")
        d = _digest(b"hello world")
        assert obj.sha256 == d
        assert obj.size_bytes == 11
        assert obj.storage_key == f"objects/{d[:2]}/{d}"
        # 物理落位 objects/ab/<hash>（文档 3.3）
        assert (tmp_path / "artifacts" / "objects" / d[:2] / d).is_file()
        assert store.exists(obj.storage_key)

    def test_put_stream_chunked_matches_put_bytes(self, store: LocalArtifactStore) -> None:
        chunks = [b"abc", b"", b"defgh", b"ij"]
        obj = store.put_stream(iter(chunks))
        assert obj.sha256 == _digest(b"abcdefghij")
        assert obj.size_bytes == 10
        assert store.open_verified(obj.storage_key) == b"abcdefghij"

    def test_dedup_same_content_same_key(self, store: LocalArtifactStore) -> None:
        a = store.put_bytes(b"same")
        b = store.put_bytes(b"same")
        assert a.storage_key == b.storage_key

    def test_expected_sha256_match(self, store: LocalArtifactStore) -> None:
        obj = store.put_stream(iter([b"xyz"]), expected_sha256=_digest(b"xyz"))
        assert obj.sha256 == _digest(b"xyz")

    def test_expected_sha256_mismatch_rejected(
        self, store: LocalArtifactStore, tmp_path: Path
    ) -> None:
        """expected_sha256 不符报错且不落位（文档 8.1）。"""
        with pytest.raises(ValidationError):
            store.put_stream(iter([b"xyz"]), expected_sha256=_digest(b"other"))
        objects_dir = tmp_path / "artifacts" / "objects"
        assert list(objects_dir.rglob("*")) == []
        assert _leftover_tmp(tmp_path) == []

    def test_max_file_bytes_exceeded(self, tmp_path: Path) -> None:
        """超 max_file_bytes 报 ValidationError；临时文件清理干净。"""
        small = LocalArtifactStore(tmp_path, max_file_bytes=8)
        with pytest.raises(ValidationError):
            small.put_stream(iter([b"12345", b"67890"]))
        assert _leftover_tmp(tmp_path) == []

    def test_put_bytes_respects_max_file_bytes(self, tmp_path: Path) -> None:
        small = LocalArtifactStore(tmp_path, max_file_bytes=4)
        with pytest.raises(ValidationError):
            small.put_bytes(b"12345")

    def test_put_stream_1mib_chunks_large_file(self, store: LocalArtifactStore) -> None:
        """大文件按 1MiB 分块流式写入与计哈希（文档 8.1：事务外流式 SHA-256）。"""
        mib = 1024 * 1024
        payload = b"\xab" * (2 * mib + 17)  # 跨 3 个 1MiB 分块
        chunks = [payload[:mib], payload[mib : 2 * mib], payload[2 * mib :]]
        obj = store.put_stream(iter(chunks))
        assert obj.size_bytes == len(payload)
        assert obj.sha256 == hashlib.sha256(payload).hexdigest()
        assert store.open_verified(obj.storage_key) == payload

    def test_max_file_bytes_across_1mib_chunks(self, tmp_path: Path) -> None:
        """分块累计超限同样报 ValidationError，且临时文件清理干净。"""
        mib = 1024 * 1024
        small = LocalArtifactStore(tmp_path, max_file_bytes=mib + 10)
        with pytest.raises(ValidationError):
            small.put_stream(iter([b"x" * mib, b"y" * mib]))
        assert _leftover_tmp(tmp_path) == []

    def test_invalid_max_file_bytes(self, tmp_path: Path) -> None:
        with pytest.raises(ValidationError):
            LocalArtifactStore(tmp_path, max_file_bytes=0)


class TestRead:
    def test_open_verified_roundtrip(self, store: LocalArtifactStore) -> None:
        obj = store.put_bytes(b"\x00\x01binary\xff")
        assert store.open_verified(obj.storage_key) == b"\x00\x01binary\xff"

    def test_open_verified_missing(self, store: LocalArtifactStore) -> None:
        with pytest.raises(ResourceNotFoundError):
            store.open_verified(_key(b"never-written"))

    def test_open_verified_tampered_content(
        self, store: LocalArtifactStore, tmp_path: Path
    ) -> None:
        """磁盘内容被篡改 → 哈希校验失败报错（文档 3.4：读取侧按哈希校验）。"""
        obj = store.put_bytes(b"original")
        d = _digest(b"original")
        (tmp_path / "artifacts" / "objects" / d[:2] / d).write_bytes(b"tampered!")
        with pytest.raises(InvariantViolationError):
            store.open_verified(obj.storage_key)

    @pytest.mark.parametrize(
        "bad_key",
        [
            "",
            "../secret",
            "objects/../../etc/passwd",
            "objects/../ab/" + "a" * 64,
            "objects\\ab\\" + "a" * 64,
            "/objects/ab/" + "a" * 64,
            "objects/ab/" + "A" * 64,  # 大写不接受
            "objects/ab/xyz",  # 非 64 位
            "objects/ab/" + "a" * 63,
            "objects/ab/" + "a" * 65,
            "objects/abz/" + "a" * 64,
            "objects/ab/" + "a" * 62 + "z",
            "xobjects/ab/" + "a" * 64,
        ],
    )
    def test_traversal_keys_rejected(self, store: LocalArtifactStore, bad_key: str) -> None:
        """读取路径防穿越：不匹配 objects/[0-9a-f]{2}/[0-9a-f]{64} 一律拒绝（文档 3.3）。"""
        with pytest.raises(ValidationError):
            store.open_verified(bad_key)
        with pytest.raises(ValidationError):
            store.exists(bad_key)
        with pytest.raises(ValidationError):
            store.delete(bad_key)

    def test_prefix_must_match_digest(self, store: LocalArtifactStore) -> None:
        """两位前缀必须等于哈希前两位，杜绝构造任意子目录。"""
        d = "cd" + "0" * 62
        with pytest.raises(ValidationError):
            store.open_verified(f"objects/ab/{d}")


class TestDelete:
    def test_delete_then_exists_false(self, store: LocalArtifactStore) -> None:
        obj = store.put_bytes(b"to-delete")
        store.delete(obj.storage_key)
        assert not store.exists(obj.storage_key)

    def test_delete_idempotent(self, store: LocalArtifactStore) -> None:
        obj = store.put_bytes(b"twice")
        store.delete(obj.storage_key)
        store.delete(obj.storage_key)  # 幂等：不存在视为已删除

    def test_delete_retries_handle_occupied(
        self, store: LocalArtifactStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """句柄占用时重试；重试成功后才视为已删除（文档 3.4、15.7 Windows 句柄语义）。"""
        obj = store.put_bytes(b"busy")
        calls = {"n": 0}
        real_unlink = Path.unlink

        def flaky_unlink(self: Path, missing_ok: bool = False) -> None:
            calls["n"] += 1
            if calls["n"] < 3:
                raise PermissionError("handle occupied (simulated)")
            real_unlink(self, missing_ok=missing_ok)

        monkeypatch.setattr(Path, "unlink", flaky_unlink)
        monkeypatch.setattr("time.sleep", lambda _s: None)  # 压掉退避等待
        store.delete(obj.storage_key)
        assert calls["n"] == 3
        assert not store.exists(obj.storage_key)

    def test_delete_handle_occupied_reports_failure(
        self, store: LocalArtifactStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """重试穷尽仍失败必须报告，不得当作已删除（文档 3.4）。"""
        obj = store.put_bytes(b"stuck")

        def stuck_unlink(self: Path, missing_ok: bool = False) -> None:
            raise PermissionError("handle occupied (simulated)")

        monkeypatch.setattr(Path, "unlink", stuck_unlink)
        monkeypatch.setattr("time.sleep", lambda _s: None)  # 压掉退避等待
        with pytest.raises(PermissionError):
            store.delete(obj.storage_key)
        assert store.exists(obj.storage_key)  # 未被当作已删除


class TestPortConformance:
    def test_satisfies_artifact_store_port(self, store: LocalArtifactStore) -> None:
        assert isinstance(store, ArtifactStore)


def _leftover_tmp(tmp_path: Path) -> list[Path]:
    """数据根下所有临时残留（原子写异常清理要求，文档 3.4）。"""
    return [p for p in tmp_path.rglob("*") if p.is_file() and ".tmp-" in p.name]
