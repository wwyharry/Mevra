"""KeyProvider 测试：信封加密、crypto-shredding 与 KEK 轮换（文档 15.6）。

全部使用 tmp_path 与注入时钟，不依赖数据库与系统 keyring（keyring 用假后端模拟）。
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from agent_memory.domain.errors import (
    CapabilityUnavailableError,
    ContentDeletedError,
    InvariantViolationError,
    ResourceNotFoundError,
    ValidationError,
)
from agent_memory.domain.ports import KeyProvider
from agent_memory.infrastructure.adapters.clock import ManualClock
from agent_memory.infrastructure.adapters.key_provider import (
    EnvKeyProvider,
    KeyringKeyProvider,
)

_FIXED = datetime(2026, 3, 1, 12, 0, 0, tzinfo=timezone.utc)


@pytest.fixture()
def env_kek(monkeypatch: pytest.MonkeyPatch) -> str:
    """环境变量提供 KEK（64 位 hex 形式）。"""
    kek_hex = "1f" * 32
    monkeypatch.setenv("AGENT_MEMORY_KEK", kek_hex)
    return kek_hex


class TestEnvKeyProvider:
    def test_kek_from_env_reproducible(self, tmp_path: Path, env_kek: str) -> None:
        """KEK 来自环境变量时，新实例可解包既有 wrapped DEK（文档 15.6）。"""
        dek = EnvKeyProvider(tmp_path).get_or_create_dek("scope-a")
        again = EnvKeyProvider(tmp_path).get_or_create_dek("scope-a")
        assert dek == again

    def test_kek_generated_to_secrets_with_0600(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """无环境变量时生成 KEK 落盘 secrets/，权限 0600（文档 15.6、17.1）。"""
        monkeypatch.delenv("AGENT_MEMORY_KEK", raising=False)
        dek = EnvKeyProvider(tmp_path).get_or_create_dek("scope-a")
        kek_file = tmp_path / "secrets" / "kek.hex"
        assert kek_file.is_file()
        if os.name != "nt":
            assert stat.S_IMODE(kek_file.stat().st_mode) == 0o600
        # 同一 KEK 文件被复用：新实例解包成功
        assert EnvKeyProvider(tmp_path).get_or_create_dek("scope-a") == dek

    def test_wrapped_dek_file_has_0600(
        self, tmp_path: Path, env_kek: str
    ) -> None:
        EnvKeyProvider(tmp_path).get_or_create_dek("scope-a")
        wrapped_files = list((tmp_path / "secrets" / "deks").glob("*.wrapped"))
        assert len(wrapped_files) == 1
        if os.name != "nt":
            assert stat.S_IMODE(wrapped_files[0].stat().st_mode) == 0o600

    def test_kek_text_value_derived_deterministically(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """任意文本 KEK 确定性派生（开发便利），跨实例一致。"""
        monkeypatch.setenv("AGENT_MEMORY_KEK", "my dev passphrase")
        dek = EnvKeyProvider(tmp_path).get_or_create_dek("scope-a")
        assert EnvKeyProvider(tmp_path).get_or_create_dek("scope-a") == dek

    def test_dek_distinct_per_scope(self, tmp_path: Path, env_kek: str) -> None:
        kp = EnvKeyProvider(tmp_path)
        assert kp.get_or_create_dek("s1") != kp.get_or_create_dek("s2")

    def test_satisfies_port(self, tmp_path: Path, env_kek: str) -> None:
        assert isinstance(EnvKeyProvider(tmp_path), KeyProvider)


class TestEnvelope:
    def test_wrap_unwrap_roundtrip(self, tmp_path: Path, env_kek: str) -> None:
        kp = EnvKeyProvider(tmp_path)
        dek = kp.get_or_create_dek("scope-a")
        wrapped = kp.wrap_dek("scope-a", dek)
        assert wrapped != dek
        assert kp.unwrap_dek("scope-a", wrapped) == dek

    def test_wrapped_bound_to_scope(self, tmp_path: Path, env_kek: str) -> None:
        """AAD 绑定 scope：wrapped DEK 不可跨 Scope 挪用（文档 15.6）。"""
        kp = EnvKeyProvider(tmp_path)
        dek = kp.get_or_create_dek("scope-a")
        wrapped = kp.wrap_dek("scope-a", dek)
        with pytest.raises(InvariantViolationError):
            kp.unwrap_dek("scope-b", wrapped)

    def test_tampered_wrapped_rejected(self, tmp_path: Path, env_kek: str) -> None:
        kp = EnvKeyProvider(tmp_path)
        dek = kp.get_or_create_dek("scope-a")
        wrapped = bytearray(kp.wrap_dek("scope-a", dek))
        wrapped[-1] ^= 0xFF
        with pytest.raises(InvariantViolationError):
            kp.unwrap_dek("scope-a", bytes(wrapped))

    def test_invalid_dek_length_rejected(self, tmp_path: Path, env_kek: str) -> None:
        kp = EnvKeyProvider(tmp_path)
        with pytest.raises(ValidationError):
            kp.wrap_dek("scope-a", b"short")


class TestDestruction:
    def test_destroy_proof_format(self, tmp_path: Path, env_kek: str) -> None:
        """销毁证明标识格式：dekp-1:<sha256>（时间 + scope + 哈希链，文档 15.6）。"""
        kp = EnvKeyProvider(tmp_path, clock=ManualClock(_FIXED))
        kp.get_or_create_dek("scope-a")
        proof_id = kp.destroy_dek("scope-a")
        assert proof_id.startswith("dekp-1:")
        assert len(proof_id) == len("dekp-1:") + 64
        int(proof_id.split(":", 1)[1], 16)  # 十六进制

    def test_destroy_removes_wrapped_and_blocks_access(
        self, tmp_path: Path, env_kek: str
    ) -> None:
        """销毁 = 删在线包装副本 + 状态不可用；旧 wrapped 副本也不得解包（crypto-shredding）。"""
        kp = EnvKeyProvider(tmp_path)
        dek = kp.get_or_create_dek("scope-a")
        stale_copy = kp.wrap_dek("scope-a", dek)
        kp.destroy_dek("scope-a")
        assert kp.dek_destroyed("scope-a")
        assert list((tmp_path / "secrets" / "deks").glob("*.wrapped")) == []
        with pytest.raises(ContentDeletedError):
            kp.get_or_create_dek("scope-a")
        with pytest.raises(ContentDeletedError):
            kp.unwrap_dek("scope-a", stale_copy)
        with pytest.raises(ContentDeletedError):
            kp.wrap_dek("scope-a", dek)

    def test_destroy_idempotent_returns_same_proof(self, tmp_path: Path, env_kek: str) -> None:
        """幂等：崩溃后续跑返回原证明（文档 15.4 删除协议）。"""
        kp = EnvKeyProvider(tmp_path)
        kp.get_or_create_dek("scope-a")
        first = kp.destroy_dek("scope-a")
        assert kp.destroy_dek("scope-a") == first

    def test_destroy_without_dek_raises(self, tmp_path: Path, env_kek: str) -> None:
        with pytest.raises(ResourceNotFoundError):
            EnvKeyProvider(tmp_path).destroy_dek("no-such-scope")

    def test_proof_hash_chain(self, tmp_path: Path, env_kek: str) -> None:
        """证明链可独立复算：prev_proof_hash 串联，canonical 含时间+scope+wrapped 哈希。"""
        clock = ManualClock(_FIXED)
        kp = EnvKeyProvider(tmp_path, clock=clock)
        kp.get_or_create_dek("s1")
        kp.get_or_create_dek("s2")
        id1 = kp.destroy_dek("s1")
        clock.advance(60)
        id2 = kp.destroy_dek("s2")
        manifest = json.loads((tmp_path / "manifests" / "deks.json").read_text(encoding="utf-8"))
        p1, p2 = manifest["proofs"]["s1"], manifest["proofs"]["s2"]
        assert p1["proof_id"] == id1 and p2["proof_id"] == id2
        assert p1["prev_proof_hash"] == "genesis"
        assert p2["prev_proof_hash"] == p1["proof_hash"]
        assert p1["destroyed_at"] == _FIXED.isoformat()
        assert p2["destroyed_at"] == (_FIXED + timedelta(seconds=60)).isoformat()
        assert manifest["last_proof_hash"] == p2["proof_hash"]
        for scope, p in [("s1", p1), ("s2", p2)]:
            canonical = "\n".join(
                ["dekp-1", p["prev_proof_hash"], p["destroyed_at"], scope, p["wrapped_sha256"]]
            )
            expected = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            assert p["proof_hash"] == expected
            assert p["proof_id"] == f"dekp-1:{expected}"


class TestRotation:
    def test_rotate_kek_rewraps_only(self, tmp_path: Path, env_kek: str) -> None:
        """轮换只重包装 DEK：DEK 不变、正文无需重加密（文档 15.6）。"""
        kp = EnvKeyProvider(tmp_path)
        dek = kp.get_or_create_dek("scope-a")
        stale_wrapped = kp.wrap_dek("scope-a", dek)
        new_kek = b"\x42" * 32
        fp = kp.rotate_kek(new_kek)
        assert fp == hashlib.sha256(new_kek).hexdigest()
        # 同实例继续提供同一 DEK（从重包装副本解出）
        assert kp.get_or_create_dek("scope-a") == dek
        # 旧 KEK 包装的副本在新 KEK 下不可解
        with pytest.raises(InvariantViolationError):
            kp.unwrap_dek("scope-a", stale_wrapped)

    def test_rotated_kek_persisted_and_env_mismatch_is_explicit(
        self, tmp_path: Path, env_kek: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """轮换后环境变量未同步 → 显式报错，不静默用错 KEK。"""
        kp = EnvKeyProvider(tmp_path)
        dek = kp.get_or_create_dek("scope-a")
        new_kek = b"\x43" * 32
        kp.rotate_kek(new_kek)
        with pytest.raises(InvariantViolationError):
            EnvKeyProvider(tmp_path)  # 环境变量仍是旧 KEK
        # 同步环境变量后恢复可用，且 DEK 保持不变
        monkeypatch.setenv("AGENT_MEMORY_KEK", new_kek.hex())
        kp2 = EnvKeyProvider(tmp_path)
        assert kp2.get_or_create_dek("scope-a") == dek

    def test_rotate_with_generated_kek(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """无环境变量场景：轮换后新 KEK 落盘，跨实例可解包。"""
        monkeypatch.delenv("AGENT_MEMORY_KEK", raising=False)
        kp = EnvKeyProvider(tmp_path)
        dek = kp.get_or_create_dek("scope-a")
        kp.rotate_kek()
        assert EnvKeyProvider(tmp_path).get_or_create_dek("scope-a") == dek


class _FakeKeyring:
    """假 keyring 后端（内存 dict），避免依赖系统安全存储。"""

    def __init__(self) -> None:
        self.store: dict[tuple[str, str], str] = {}

    def get_password(self, service: str, account: str) -> str | None:
        return self.store.get((service, account))

    def set_password(self, service: str, account: str, value: str) -> None:
        self.store[(service, account)] = value


class TestKeyringKeyProvider:
    def test_roundtrip_with_fake_backend(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fake = _FakeKeyring()
        monkeypatch.setitem(sys.modules, "keyring", fake)
        dek = KeyringKeyProvider(tmp_path).get_or_create_dek("scope-a")
        assert KeyringKeyProvider(tmp_path).get_or_create_dek("scope-a") == dek
        assert fake.store  # KEK 保管于 keyring

    def test_keyring_missing_explicit_error_no_fallback(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """keyring 不可用时显式报错，不静默降级到文件或环境变量（文档 15.6）。"""
        monkeypatch.setitem(sys.modules, "keyring", None)  # 触发 ImportError
        monkeypatch.delenv("AGENT_MEMORY_KEK", raising=False)
        with pytest.raises(CapabilityUnavailableError):
            KeyringKeyProvider(tmp_path)
        assert not (tmp_path / "secrets" / "kek.hex").exists()  # 未降级生成文件 KEK

    def test_keyring_backend_error_explicit(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        broken = types.SimpleNamespace(
            get_password=lambda *_a: (_ for _ in ()).throw(RuntimeError("no backend")),
            set_password=lambda *_a: None,
        )
        monkeypatch.setitem(sys.modules, "keyring", broken)
        with pytest.raises(CapabilityUnavailableError):
            KeyringKeyProvider(tmp_path)
