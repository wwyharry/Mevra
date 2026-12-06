"""Envelope encryption and crypto-shredding (Design Spec §15.6, §8.2, §4.4).

- One DEK per Scope (AES-256-GCM via `cryptography`), wrapped by a KEK (envelope encryption);
- KEK custody: `EnvKeyProvider` reads `AGENT_MEMORY_KEK` or generates a file in `secrets/`
  (0600, dev/test); `KeyringKeyProvider` stores the KEK in OS secure storage
  (Windows DPAPI / macOS Keychain / Linux Secret Service) and fails explicitly with
  `CAPABILITY_UNAVAILABLE` when keyring is unavailable, never silently degrading;
- Deletion = DEK destruction + online copy removal + Tombstone (caller): `destroy_dek`
  returns a destruction proof ID and `dek_destroyed` queries status; once destroyed,
  even older wrapped DEK copies cannot be unwrapped;
- KEK rotation only re-wraps DEKs without re-encrypting artifact bodies (`rotate_kek`).

Physical layout (Design Spec §17.1): `manifests/deks.json` holds metadata and the
destruction proof chain; `secrets/deks/<sha256(scope)>` holds KEK-wrapped DEK ciphertexts (0600).

Destruction proof format (hash chain):
    proof_id = "dekp-1:" + sha256(canonical).hexdigest()
    canonical = "dekp-1\\n{prev_proof_hash}\\n{destroyed_at}\\n{scope_id}\\n{wrapped_dek_sha256}"
where `prev_proof_hash` is the previous proof hash ("genesis" for the first entry),
binding timestamp + scope + hash chain; complete proof records are persisted in the
manifest for independent recomputation and verification.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import secrets
from pathlib import Path
from typing import Any

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from agent_memory.domain.errors import (
    CapabilityUnavailableError,
    ContentDeletedError,
    InvariantViolationError,
    ResourceNotFoundError,
    ValidationError,
)
from agent_memory.domain.ports import Clock, KeyProvider
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.platform import fs, paths

#: AES-256-GCM: 32-byte DEK, 12-byte GCM nonce
_DEK_LEN = 32
_NONCE_LEN = 12

#: Destruction proof version prefix (bump on format evolution)
_PROOF_VERSION = "dekp-1"

#: Genesis hash for the destruction proof chain
_GENESIS = "genesis"

#: Artifact body envelope encryption algorithm ID (Design Spec §8.2, §15.6; stored in
#: Artifact.encryption_json)
ARTIFACT_ENCRYPTION_ALG = "AES-256-GCM"

_MANIFEST_FORMAT = "deks-manifest-v1"


def _validate_scope_id(scope_id: str) -> str:
    """Validate scope_id: non-empty, no NUL, bounded length (physical filename is hashed, preventing
    traversal).
    """
    if not isinstance(scope_id, str) or not scope_id:
        raise ValidationError("scope_id must be a non-empty string")
    if "\x00" in scope_id:
        raise ValidationError("scope_id must not contain NUL")
    if len(scope_id) > 512:
        raise ValidationError("scope_id too long", context={"len": len(scope_id)})
    return scope_id


def _kek_fingerprint(kek: bytes) -> str:
    """KEK fingerprint (SHA-256): detects mismatch between KEK and wrapped DEKs (e.g., stale env var
    after rotation).
    """
    return hashlib.sha256(kek).hexdigest()


def _write_secret_file(path: Path, data: bytes) -> None:
    """Atomically write secret file with 0600 mode (same-volume temp + fsync + os.replace, Design Spec §3.4).

    Temp file is created with mode 0o600, preserved across replace; guarantees zero
    group/other permissions on POSIX, while Windows relies on ACLs (best-effort chmod).
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.tmp-{os.getpid()}-{secrets.token_hex(8)}"
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_BINARY", 0)
    fd = os.open(tmp_path, flags, 0o600)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    try:
        os.replace(tmp_path, path)
        os.chmod(path, 0o600)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


class FileEnvelopeKeyProvider:
    """File-backed envelope encryption base class (`domain.ports.KeyProvider`, Design Spec §15.6).

    Subclasses implement KEK retrieval and storage (`_resolve_kek` / `_store_kek`);
    DEK lifecycle, wrapping/unwrapping, destruction proofs, and KEK rotation live here.
    """

    def __init__(self, data_root: Path, *, clock: Clock | None = None) -> None:
        layout = paths.ensure_data_layout(data_root)
        self._manifest_path = layout["manifests"] / "deks.json"
        self._deks_dir = layout["secrets"] / "deks"
        self._deks_dir.mkdir(parents=True, exist_ok=True)
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._kek = self._resolve_kek()
        if len(self._kek) != _DEK_LEN:
            raise ValidationError("KEK must be exactly 32 bytes")
        self._manifest = self._load_manifest()
        recorded = self._manifest.get("kek_fingerprint")
        if recorded and recorded != _kek_fingerprint(self._kek):
            raise InvariantViolationError(
                "KEK does not match wrapped DEKs: env var or keyring may be out of sync after rotation",
                context={"expected_fingerprint": recorded},
            )

    # ------------------------------------------------------------------ #
    # KEK backend (implemented by subclasses; fail explicitly, no silent fallback)
    # ------------------------------------------------------------------ #
    def _resolve_kek(self) -> bytes:
        raise NotImplementedError

    def _store_kek(self, kek: bytes) -> None:
        raise NotImplementedError

    # ------------------------------------------------------------------ #
    # DEK lifecycle
    # ------------------------------------------------------------------ #
    def get_or_create_dek(self, scope_id: str) -> bytes:
        """Retrieve (or create) the DEK for a scope; explicitly rejects destroyed scopes (Design Spec
        §15.6).
        """
        scope_id = _validate_scope_id(scope_id)
        rec = self._manifest["deks"].get(scope_id)
        if rec is not None:
            if rec.get("status") == "destroyed":
                raise ContentDeletedError(
                    "scope DEK has been destroyed (crypto-shredding); content is unrecoverable",
                    context={"scope_id": scope_id},
                )
            return self._unwrap_blob(scope_id, self._read_wrapped(scope_id))
        dek = secrets.token_bytes(_DEK_LEN)
        wrapped = self._wrap_blob(scope_id, dek)
        _write_secret_file(self._wrapped_path(scope_id), wrapped)
        self._manifest["deks"][scope_id] = {
            "status": "active",
            "created_at": self._clock.now().isoformat(),
            "wrapped_sha256": hashlib.sha256(wrapped).hexdigest(),
        }
        self._save_manifest()
        return dek

    def wrap_dek(self, scope_id: str, dek: bytes) -> bytes:
        """Wrap DEK with KEK (envelope encryption; binds scope_id as AAD to prevent cross-scope reuse)."""
        scope_id = _validate_scope_id(scope_id)
        self._reject_if_destroyed(scope_id)
        if not isinstance(dek, bytes) or len(dek) != _DEK_LEN:
            raise ValidationError("DEK must be exactly 32 bytes")
        return self._wrap_blob(scope_id, dek)

    def unwrap_dek(self, scope_id: str, wrapped: bytes) -> bytes:
        """Unwrap DEK. After scope destruction, even older wrapped copies cannot be unwrapped (Design
        Spec §15.6).
        """
        scope_id = _validate_scope_id(scope_id)
        self._reject_if_destroyed(scope_id)
        return self._unwrap_blob(scope_id, wrapped)

    def destroy_dek(self, scope_id: str) -> str:
        """Destroy DEK and return destruction proof ID (timestamp + scope + hash chain, Design Spec §15.6).

        Idempotent: returns the original proof ID if already destroyed to support crash
        recovery during deletion workflows (Design Spec §15.4).
        """
        scope_id = _validate_scope_id(scope_id)
        proofs: dict[str, Any] = self._manifest["proofs"]
        if scope_id in proofs:
            return str(proofs[scope_id]["proof_id"])
        rec = self._manifest["deks"].get(scope_id)
        if rec is None or rec.get("status") != "active":
            raise ResourceNotFoundError("no active DEK to destroy", context={"scope_id": scope_id})
        wrapped_path = self._wrapped_path(scope_id)
        wrapped_sha = str(rec.get("wrapped_sha256", ""))
        # Remove online wrapped copy first (retry and report occupied handles; never treat as deleted,
        # Design Spec §3.4)
        fs.retry_on_handle_occupied(lambda: wrapped_path.unlink(missing_ok=True))
        destroyed_at = self._clock.now().isoformat()
        prev = str(self._manifest.get("last_proof_hash", _GENESIS))
        canonical = "\n".join([_PROOF_VERSION, prev, destroyed_at, scope_id, wrapped_sha])
        proof_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        proof_id = f"{_PROOF_VERSION}:{proof_hash}"
        proofs[scope_id] = {
            "proof_id": proof_id,
            "scope_id": scope_id,
            "destroyed_at": destroyed_at,
            "prev_proof_hash": prev,
            "wrapped_sha256": wrapped_sha,
            "proof_hash": proof_hash,
        }
        self._manifest["deks"][scope_id] = {"status": "destroyed", "destroyed_at": destroyed_at}
        self._manifest["last_proof_hash"] = proof_hash
        self._save_manifest()
        return proof_id

    def dek_destroyed(self, scope_id: str) -> bool:
        """Return whether the scope DEK has been destroyed (crypto-shredding status)."""
        scope_id = _validate_scope_id(scope_id)
        rec = self._manifest["deks"].get(scope_id)
        return rec is not None and rec.get("status") == "destroyed"

    # ------------------------------------------------------------------ #
    # KEK rotation (re-wraps DEKs only; artifact bodies stay untouched, Design Spec §15.6)
    # ------------------------------------------------------------------ #
    def rotate_kek(self, new_kek: bytes | None = None) -> str:
        """Rotate KEK: re-wrap all active DEKs with the new KEK and return its fingerprint.

        DEKs themselves are unchanged, so encrypted payloads do not need re-encryption.
        Note: executed in a single-process critical section; mid-flight crashes require
        restoring from backup and re-running (v1 intentionally omits dual-KEK formats).
        """
        if new_kek is None:
            new_kek = secrets.token_bytes(_DEK_LEN)
        if not isinstance(new_kek, bytes) or len(new_kek) != _DEK_LEN:
            raise ValidationError("KEK must be exactly 32 bytes")
        for scope_id, rec in list(self._manifest["deks"].items()):
            if rec.get("status") != "active":
                continue
            dek = self._unwrap_blob(scope_id, self._read_wrapped(scope_id))
            wrapped = _wrap_with(new_kek, scope_id, dek)
            _write_secret_file(self._wrapped_path(scope_id), wrapped)
            rec["wrapped_sha256"] = hashlib.sha256(wrapped).hexdigest()
        self._kek = new_kek
        self._store_kek(new_kek)
        fingerprint = _kek_fingerprint(new_kek)
        self._manifest["kek_fingerprint"] = fingerprint
        self._save_manifest()
        return fingerprint

    # ------------------------------------------------------------------ #
    # Internal
    # ------------------------------------------------------------------ #
    def _reject_if_destroyed(self, scope_id: str) -> None:
        if self.dek_destroyed(scope_id):
            raise ContentDeletedError(
                "scope DEK has been destroyed (crypto-shredding); wrap/unwrap forbidden",
                context={"scope_id": scope_id},
            )

    def _wrapped_path(self, scope_id: str) -> Path:
        """Physical wrapped DEK path: named by sha256(scope_id) to prevent path traversal (Design Spec
        §3.3).
        """
        name = hashlib.sha256(scope_id.encode("utf-8")).hexdigest()
        return self._deks_dir / f"{name}.wrapped"

    def _read_wrapped(self, scope_id: str) -> bytes:
        path = self._wrapped_path(scope_id)
        if not path.is_file():
            raise InvariantViolationError(
                "wrapped DEK file missing", context={"scope_id": scope_id}
            )
        return fs.read_verified(path)

    def _wrap_blob(self, scope_id: str, dek: bytes) -> bytes:
        return _wrap_with(self._kek, scope_id, dek)

    def _unwrap_blob(self, scope_id: str, wrapped: bytes) -> bytes:
        try:
            aead = AESGCM(self._kek)
            dek = aead.decrypt(wrapped[:_NONCE_LEN], wrapped[_NONCE_LEN:], _aad(scope_id))
        except (InvalidTag, ValueError) as exc:
            raise InvariantViolationError(
                "failed to unwrap DEK (KEK or scope binding mismatch)",
                context={"scope_id": scope_id},
            ) from exc
        if len(dek) != _DEK_LEN:
            raise InvariantViolationError("unwrapped DEK has invalid length")
        return dek

    def _load_manifest(self) -> dict[str, Any]:
        if not self._manifest_path.is_file():
            return {
                "format": _MANIFEST_FORMAT,
                "kek_fingerprint": "",
                "deks": {},
                "proofs": {},
                "last_proof_hash": _GENESIS,
            }
        try:
            manifest = json.loads(fs.read_verified(self._manifest_path).decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise InvariantViolationError("deks manifest is corrupted") from exc
        if not isinstance(manifest, dict) or manifest.get("format") != _MANIFEST_FORMAT:
            raise InvariantViolationError("deks manifest format is incompatible")
        manifest.setdefault("deks", {})
        manifest.setdefault("proofs", {})
        manifest.setdefault("last_proof_hash", _GENESIS)
        return manifest

    def _save_manifest(self) -> None:
        self._manifest["format"] = _MANIFEST_FORMAT
        self._manifest["kek_fingerprint"] = _kek_fingerprint(self._kek)
        data = json.dumps(self._manifest, ensure_ascii=False, indent=2).encode("utf-8")
        fs.write_bytes_atomic(self._manifest_path, data)


def _aad(scope_id: str) -> bytes:
    """AES-GCM AAD binding scope_id so a wrapped DEK cannot be transplanted across scopes."""
    return b"agent-memory-dek:" + scope_id.encode("utf-8")


def _wrap_with(kek: bytes, scope_id: str, dek: bytes) -> bytes:
    """AES-GCM wrap: returns nonce || ciphertext || tag."""
    nonce = secrets.token_bytes(_NONCE_LEN)
    return nonce + AESGCM(kek).encrypt(nonce, dek, _aad(scope_id))


def _parse_kek_text(value: str) -> bytes:
    """Parse KEK text: 64-char hex -> 32-byte base64 -> otherwise SHA-256 deterministic derivation (dev
    convenience).
    """
    text = value.strip()
    if len(text) == 64:
        try:
            return bytes.fromhex(text)
        except ValueError:
            pass
    try:
        raw = base64.b64decode(text, validate=True)
        if len(raw) == _DEK_LEN:
            return raw
    except Exception:  # noqa: BLE001 - fall through to SHA-256 derivation on decode failure
        pass
    return hashlib.sha256(text.encode("utf-8")).digest()


class EnvKeyProvider(FileEnvelopeKeyProvider):
    """Dev/test backend (Design Spec §15.6): KEK from env var or generated into `secrets/` (0600).

    Resolution order: env var `AGENT_MEMORY_KEK` -> `secrets/kek.hex` -> generate and persist.
    Note: after rotation the new KEK is persisted to `secrets/kek.hex`; if the env var still
    holds the old value, the next construction fails loudly via fingerprint check.
    """

    def __init__(
        self,
        data_root: Path,
        *,
        env_var: str = "AGENT_MEMORY_KEK",
        clock: Clock | None = None,
    ) -> None:
        self._env_var = env_var
        self._secrets_dir = paths.ensure_data_layout(data_root)["secrets"]
        self._kek_file = self._secrets_dir / "kek.hex"
        super().__init__(data_root, clock=clock)

    def _resolve_kek(self) -> bytes:
        env_value = os.environ.get(self._env_var)
        if env_value:
            return _parse_kek_text(env_value)
        if self._kek_file.is_file():
            try:
                return bytes.fromhex(self._kek_file.read_text(encoding="utf-8").strip())
            except ValueError as exc:
                raise InvariantViolationError("secrets/kek.hex is corrupted") from exc
        kek = secrets.token_bytes(_DEK_LEN)
        self._store_kek(kek)
        return kek

    def _store_kek(self, kek: bytes) -> None:
        _write_secret_file(self._kek_file, kek.hex().encode("ascii"))


class KeyringKeyProvider(FileEnvelopeKeyProvider):
    """Local OS secure-storage backend (Design Spec §15.6): stores KEK in system keyring.

    Raises `CAPABILITY_UNAVAILABLE` explicitly if `keyring` is missing or has no usable
    backend; never silently degrades to files or environment variables.
    """

    def __init__(
        self,
        data_root: Path,
        *,
        service_name: str = "agent-memory",
        account: str = "kek-v1",
        clock: Clock | None = None,
    ) -> None:
        self._service_name = service_name
        self._account = account
        super().__init__(data_root, clock=clock)

    @staticmethod
    def _import_keyring() -> Any:
        try:
            import keyring
        except ImportError as exc:
            raise CapabilityUnavailableError(
                "keyring library unavailable; cannot store KEK (no silent fallback)"
            ) from exc
        return keyring

    def _resolve_kek(self) -> bytes:
        keyring = self._import_keyring()
        try:
            stored = keyring.get_password(self._service_name, self._account)
        except Exception as exc:  # noqa: BLE001 - report all keyring backend failures explicitly
            raise CapabilityUnavailableError(
                "keyring backend unavailable; cannot read KEK (no silent fallback)"
            ) from exc
        if stored is None:
            kek = secrets.token_bytes(_DEK_LEN)
            self._store_kek(kek)
            return kek
        try:
            return bytes.fromhex(stored)
        except ValueError as exc:
            raise InvariantViolationError("KEK record in keyring is corrupted") from exc

    def _store_kek(self, kek: bytes) -> None:
        keyring = self._import_keyring()
        try:
            keyring.set_password(self._service_name, self._account, kek.hex())
        except Exception as exc:  # noqa: BLE001 - report all keyring backend failures explicitly
            raise CapabilityUnavailableError(
                "keyring backend unavailable; cannot save KEK (no silent fallback)"
            ) from exc


def _artifact_aad(scope_id: str) -> bytes:
    """AES-GCM AAD for artifact bodies: binds scope_id to prevent cross-scope ciphertext reuse."""
    return b"agent-memory-artifact:" + scope_id.encode("utf-8")


def encrypt_artifact_content(
    provider: KeyProvider, scope_id: str, plaintext: bytes
) -> tuple[bytes, dict[str, Any]]:
    """Envelope-encrypt artifact content using the per-scope DEK (Design Spec §8.2, §15.6 Plan A).

    Returns `(ciphertext, encryption_json)`. `encryption_json` records algorithm, nonce,
    KEK-wrapped DEK, and plaintext digest so backups carrying this metadata can still be
    proven unreadable offline once the DEK is shredded.
    """
    _validate_scope_id(scope_id)
    dek = provider.get_or_create_dek(scope_id)
    nonce = secrets.token_bytes(_NONCE_LEN)
    ciphertext = AESGCM(dek).encrypt(nonce, plaintext, _artifact_aad(scope_id))
    wrapped = provider.wrap_dek(scope_id, dek)
    metadata: dict[str, Any] = {
        "alg": ARTIFACT_ENCRYPTION_ALG,
        "nonce_b64": base64.b64encode(nonce).decode("ascii"),
        "wrapped_dek_b64": base64.b64encode(wrapped).decode("ascii"),
        "plaintext_sha256": hashlib.sha256(plaintext).hexdigest(),
        "plaintext_size": len(plaintext),
    }
    return ciphertext, metadata


def decrypt_artifact_content(
    provider: KeyProvider,
    scope_id: str,
    encryption_json: Any,
    ciphertext: bytes,
) -> bytes:
    """Decrypt artifact content (Design Spec §8.2, §15.6).

    If the DEK is destroyed, `provider.unwrap_dek` raises `ContentDeletedError`
    (crypto-shredding takes effect even on wrapped DEKs from backups). Corrupted metadata
    or ciphertext raises `InvariantViolationError`.
    """
    if not isinstance(encryption_json, dict):
        raise InvariantViolationError("artifact encryption metadata missing or malformed")
    if encryption_json.get("alg") != ARTIFACT_ENCRYPTION_ALG:
        raise InvariantViolationError(
            "unsupported artifact encryption algorithm",
            context={"alg": encryption_json.get("alg")},
        )
    try:
        nonce = base64.b64decode(str(encryption_json["nonce_b64"]), validate=True)
        wrapped = base64.b64decode(str(encryption_json["wrapped_dek_b64"]), validate=True)
    except (KeyError, ValueError) as exc:
        raise InvariantViolationError("failed to decode artifact encryption metadata") from exc
    dek = provider.unwrap_dek(scope_id, wrapped)
    try:
        plaintext = AESGCM(dek).decrypt(nonce, ciphertext, _artifact_aad(scope_id))
    except (InvalidTag, ValueError) as exc:
        raise InvariantViolationError(
            "artifact ciphertext authentication failed (corrupted content or cross-scope misuse)",
            context={"scope_id": scope_id},
        ) from exc
    expected = encryption_json.get("plaintext_sha256")
    if expected and hashlib.sha256(plaintext).hexdigest() != expected:
        raise InvariantViolationError(
            "artifact plaintext digest mismatch", context={"scope_id": scope_id}
        )
    return plaintext


__all__ = [
    "ARTIFACT_ENCRYPTION_ALG",
    "EnvKeyProvider",
    "FileEnvelopeKeyProvider",
    "KeyringKeyProvider",
    "decrypt_artifact_content",
    "encrypt_artifact_content",
]
