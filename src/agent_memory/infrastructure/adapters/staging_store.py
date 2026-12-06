"""Local staging store (Design Spec §3.4, §12.7).

Stores recoverable intermediate results for models and projections
(`domain.ports.StagingStore` / `StagingEntry`), recording event watermarks, input
hashes, and algorithm identities for long-running job checkpoints and crash recovery.

Design highlights:
- Key safety: physical filename is `sha256(key)`, while the original key is stored
  inside JSON, decoupling paths from key content to prevent traversal (Design Spec §3.3);
- Record format: UTF-8 JSON (`ensure_ascii=False`) + base64 payload with `watermark`,
  `input_hash`, and `algorithm_identity` metadata;
- Atomic writes (Design Spec §3.4): `platform.fs.write_bytes_atomic` (same-volume temp
  file + fsync + os.replace) ensures exceptions never leave partial files.
"""

from __future__ import annotations

import base64
import hashlib
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from agent_memory.domain.errors import InvariantViolationError, ValidationError
from agent_memory.domain.ports import StagingEntry
from agent_memory.platform import fs, paths

#: Record format version (bump on schema evolution while keeping old parsers, Design Spec §17.7)
_FORMAT = "staging-v1"

#: Upper bound on key length (keys are hashed on disk; bounded solely against abuse)
_MAX_KEY_LEN = 1024


class LocalStagingStore:
    """Local staging directory implementation (Design Spec §4.4, §17.1: `<data-root>/staging/`)."""

    def __init__(self, data_root: Path) -> None:
        self._staging_dir = paths.ensure_data_layout(data_root)["staging"]

    # ------------------------------------------------------------------ #
    # Write
    # ------------------------------------------------------------------ #
    def put(self, entry: StagingEntry) -> None:
        """Atomically write (or overwrite) a staging entry (Design Spec §3.4)."""
        key = _validate_key(entry.key)
        record = {
            "format": _FORMAT,
            "key": key,
            "watermark": entry.watermark,
            "input_hash": entry.input_hash,
            "algorithm_identity": entry.algorithm_identity,
            "payload_b64": base64.b64encode(entry.payload).decode("ascii"),
        }
        data = json.dumps(record, ensure_ascii=False).encode("utf-8")
        fs.write_bytes_atomic(self._path_for(key), data)

    # ------------------------------------------------------------------ #
    # Read
    # ------------------------------------------------------------------ #
    def get(self, key: str) -> StagingEntry | None:
        """Read a staging entry; returns None if missing. Corrupted records raise explicitly."""
        key = _validate_key(key)
        path = self._path_for(key)
        if not path.is_file():
            return None
        try:
            record = json.loads(fs.read_verified(path).decode("utf-8"))
            return _entry_from_record(record, key)
        except (json.JSONDecodeError, UnicodeDecodeError, KeyError, TypeError, ValueError) as exc:
            raise InvariantViolationError(
                "staging record is corrupted or incompatible",
                context={"key": key, "path": str(path)},
            ) from exc

    def list_keys(self, *, prefix: str = "") -> Sequence[str]:
        """List keys in deterministic lexicographical order, optionally filtered by `prefix`."""
        keys: list[str] = []
        for path in self._staging_dir.glob("*.json"):
            try:
                record = json.loads(path.read_text(encoding="utf-8"))
                key = record["key"]
            except (json.JSONDecodeError, UnicodeDecodeError, KeyError, TypeError) as exc:
                raise InvariantViolationError(
                    "staging record is corrupted or incompatible", context={"path": str(path)}
                ) from exc
            if isinstance(key, str) and key.startswith(prefix):
                keys.append(key)
        return sorted(keys)

    # ------------------------------------------------------------------ #
    # Delete
    # ------------------------------------------------------------------ #
    def delete(self, key: str) -> None:
        """Delete a staging entry (idempotent). Retries and reports occupied handles (Design Spec §3.4)."""
        key = _validate_key(key)
        path = self._path_for(key)
        fs.retry_on_handle_occupied(lambda: path.unlink(missing_ok=True))

    # ------------------------------------------------------------------ #
    # Internal
    # ------------------------------------------------------------------ #
    def _path_for(self, key: str) -> Path:
        """Map key -> physical filename `sha256(key).json` to prevent path traversal (Design Spec §3.3)."""
        name = hashlib.sha256(key.encode("utf-8")).hexdigest()
        return self._staging_dir / f"{name}.json"


def _validate_key(key: str) -> str:
    """Validate key: non-empty, no NUL, bounded length (physical filename is hashed, safe against
    traversal).
    """
    if not isinstance(key, str) or not key:
        raise ValidationError("staging key must be a non-empty string")
    if "\x00" in key:
        raise ValidationError("staging key must not contain NUL", context={"key": repr(key)})
    if len(key) > _MAX_KEY_LEN:
        raise ValidationError(
            "staging key too long", context={"len": len(key), "max": _MAX_KEY_LEN}
        )
    return key


def _entry_from_record(record: Any, key: str) -> StagingEntry:
    """Reconstruct StagingEntry from JSON; raises ValueError on missing/invalid fields for caller wrapping."""
    if not isinstance(record, dict) or record.get("format") != _FORMAT:
        raise ValueError("unsupported staging record format")
    payload = base64.b64decode(record["payload_b64"], validate=True)
    watermark = record["watermark"]
    if not isinstance(watermark, int):
        raise ValueError("watermark must be int")
    input_hash = record["input_hash"]
    algo = record["algorithm_identity"]
    if not isinstance(input_hash, str) or not isinstance(algo, str):
        raise ValueError("input_hash/algorithm_identity must be str")
    return StagingEntry(
        key=key,
        payload=payload,
        watermark=watermark,
        input_hash=input_hash,
        algorithm_identity=algo,
    )


__all__ = ["LocalStagingStore"]
