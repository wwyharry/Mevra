"""platform.fs 原子写与哈希工具测试（文档 3.4）。

覆盖：同卷临时写入与原子替换、异常清理、HashingWriter、stream_sha256、
read_verified 哈希校验与 retry_on_handle_occupied 语义。不依赖数据库。
"""

from __future__ import annotations

import hashlib
import io
from pathlib import Path

import pytest

from agent_memory.platform import fs


class TestAtomicWrite:
    def test_success_places_file_and_cleans_tmp(self, tmp_path: Path) -> None:
        target = tmp_path / "sub" / "file.bin"
        with fs.atomic_write(target) as (f, hw):
            f.write(hw.feed(b"content-1"))
            f.write(hw.feed(b"content-2"))
        assert target.read_bytes() == b"content-1content-2"
        assert hw.hexdigest() == hashlib.sha256(b"content-1content-2").hexdigest()
        assert hw.size == 18
        assert [p for p in tmp_path.rglob("*") if p.is_file() and ".tmp-" in p.name] == []

    def test_exception_cleans_tmp_and_no_final(self, tmp_path: Path) -> None:
        """异常不留半成品：临时文件清理，目标文件不出现（文档 3.4）。"""
        target = tmp_path / "file.bin"
        with pytest.raises(RuntimeError), fs.atomic_write(target) as (f, hw):
            f.write(hw.feed(b"partial"))
            raise RuntimeError("boom")
        assert not target.exists()
        assert [p for p in tmp_path.rglob("*") if ".tmp-" in p.name] == []

    def test_expected_sha256_mismatch_rejected(self, tmp_path: Path) -> None:
        target = tmp_path / "file.bin"
        with pytest.raises(fs.AtomicWriteError):
            with fs.atomic_write(target, expected_sha256="0" * 64) as (f, hw):
                f.write(hw.feed(b"data"))
        assert not target.exists()
        assert [p for p in tmp_path.rglob("*") if ".tmp-" in p.name] == []

    def test_expected_sha256_match_places_file(self, tmp_path: Path) -> None:
        target = tmp_path / "file.bin"
        expected = hashlib.sha256(b"data").hexdigest()
        with fs.atomic_write(target, expected_sha256=expected) as (f, hw):
            f.write(hw.feed(b"data"))
        assert target.read_bytes() == b"data"

    def test_write_bytes_atomic_returns_digest(self, tmp_path: Path) -> None:
        target = tmp_path / "file.bin"
        digest = fs.write_bytes_atomic(target, b"hello")
        assert digest == hashlib.sha256(b"hello").hexdigest()
        assert target.read_bytes() == b"hello"

    def test_tmp_dir_same_volume_replace(self, tmp_path: Path) -> None:
        """临时目录显式指定（同卷要求）；os.replace 原子落位（文档 3.4）。"""
        tmp_dir = tmp_path / "tmp"
        target = tmp_path / "objects" / "file.bin"
        with fs.atomic_write(target, tmp_dir=tmp_dir) as (f, hw):
            f.write(hw.feed(b"mv"))
        assert target.read_bytes() == b"mv"
        assert list(tmp_dir.iterdir()) == []


class TestHashingWriter:
    def test_feed_returns_data_and_accumulates(self) -> None:
        hw = fs.HashingWriter()
        assert hw.feed(b"abc") == b"abc"
        hw.feed(b"def")
        assert hw.size == 6
        assert hw.hexdigest() == hashlib.sha256(b"abcdef").hexdigest()

    def test_empty_digest(self) -> None:
        assert fs.HashingWriter().hexdigest() == hashlib.sha256(b"").hexdigest()


class TestStreamSha256:
    def test_matches_hashlib_and_size(self) -> None:
        payload = b"x" * (2 * 1024 * 1024 + 17)  # 跨多个 1MiB 分块
        digest, size = fs.stream_sha256(io.BytesIO(payload))
        assert (digest, size) == (hashlib.sha256(payload).hexdigest(), len(payload))

    def test_empty_stream(self) -> None:
        digest, size = fs.stream_sha256(io.BytesIO(b""))
        assert (digest, size) == (hashlib.sha256(b"").hexdigest(), 0)


class TestReadVerified:
    def test_roundtrip(self, tmp_path: Path) -> None:
        path = tmp_path / "f.bin"
        digest = fs.write_bytes_atomic(path, b"payload")
        assert fs.read_verified(path, expected_sha256=digest) == b"payload"

    def test_hash_mismatch_raises(self, tmp_path: Path) -> None:
        """读取侧哈希不符必须报错（文档 3.4：校验后才登记）。"""
        path = tmp_path / "f.bin"
        path.write_bytes(b"tampered")
        with pytest.raises(fs.AtomicWriteError):
            fs.read_verified(path, expected_sha256="0" * 64)

    def test_closing_path_closes_handle(self, tmp_path: Path) -> None:
        path = tmp_path / "f.bin"
        fs.write_bytes_atomic(path, b"z")
        with fs.closing_path(path) as f:
            assert f.read() == b"z"
            handle = f
        assert handle.closed  # 句柄上下文关闭（Windows 句柄约束，文档 3.4）


class TestRetryOnHandleOccupied:
    def test_returns_value_after_transient_failures(self) -> None:
        """暂时性 OSError（句柄占用）退避重试后成功。"""
        calls = {"n": 0}

        def flaky() -> str:
            calls["n"] += 1
            if calls["n"] < 3:
                raise PermissionError("handle occupied")
            return "ok"

        assert fs.retry_on_handle_occupied(flaky, attempts=5, backoff=0.001) == "ok"
        assert calls["n"] == 3

    def test_reports_failure_after_exhaustion(self) -> None:
        """重试穷尽仍失败必须抛出，不得当作成功/已删除（文档 3.4）。"""
        calls = {"n": 0}

        def stuck() -> None:
            calls["n"] += 1
            raise PermissionError("handle occupied")

        with pytest.raises(PermissionError):
            fs.retry_on_handle_occupied(stuck, attempts=4, backoff=0.001)
        assert calls["n"] == 4

    def test_non_oserror_propagates_immediately(self) -> None:
        calls = {"n": 0}

        def failing() -> None:
            calls["n"] += 1
            raise ValueError("not os error")

        with pytest.raises(ValueError):
            fs.retry_on_handle_occupied(failing, attempts=5, backoff=0.001)
        assert calls["n"] == 1
