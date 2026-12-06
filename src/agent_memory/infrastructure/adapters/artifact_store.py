"""Local content-addressed artifact store (Design Spec §3.3, §3.4, §8.1, §8.2; ADR-006).

Unified flow (Design Spec §3.4): same-volume temp file -> streaming write with SHA-256
-> fsync -> atomic `os.replace` placement -> verified read on registration.

Security constraint (Design Spec §3.3): storage keys are never arbitrary server paths;
before reading/deleting, validate `objects/[0-9a-f]{2}/[0-9a-f]{64}` with matching
prefix and hash, rejecting all path-traversal inputs. Physical objects are deduplicated
by hash (Design Spec §8.2); repeated writes of identical content idempotently land on
the same object.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Iterator
from pathlib import Path

from agent_memory.domain.errors import (
    InvariantViolationError,
    ResourceNotFoundError,
    ValidationError,
)
from agent_memory.domain.ports import StoredObject
from agent_memory.platform import fs, paths

#: Content-addressed storage key pattern (Design Spec §3.3): objects/<2-hex>/<full sha256>
_STORAGE_KEY_RE = re.compile(r"\Aobjects/([0-9a-f]{2})/([0-9a-f]{64})\Z")

#: Streaming write chunk size (1 MiB, avoids loading large files into memory)
_CHUNK_BYTES = 1024 * 1024

#: Default per-file size limit (matches config.ArtifactConfig.max_file_bytes, Design Spec §17.2)
DEFAULT_MAX_FILE_BYTES = 512 * 1024 * 1024


def _validate_storage_key(storage_key: str) -> tuple[str, str]:
    """Validate storage key and return (storage_key, sha256).

    Path-traversal defense (Design Spec §3.3): full-string anchored regex allowing only
    fixed lowercase hex; also enforces that the 2-char prefix matches the first 2 chars
    of the hash, blocking `..`, absolute paths, backslashes, and case variants.
    """
    m = _STORAGE_KEY_RE.fullmatch(storage_key)
    if m is None or m.group(1) != m.group(2)[:2]:
        raise ValidationError(
            "invalid storage_key (must match objects/[0-9a-f]{2}/[0-9a-f]{64})",
            context={"storage_key": storage_key},
        )
    return storage_key, m.group(2)


class LocalArtifactStore:
    """Local content-addressed object store (`domain.ports.ArtifactStore`, Design Spec §4.4).

    `data_root` is the data directory root (Design Spec §17.1 layout); objects land at
    `artifacts/objects/ab/<hash>`, and temporary files default to `artifacts/tmp`
    (same volume to guarantee atomic rename, Design Spec §3.4).
    """

    def __init__(
        self,
        data_root: Path,
        *,
        max_file_bytes: int = DEFAULT_MAX_FILE_BYTES,
        tmp_dir: Path | None = None,
    ) -> None:
        layout = paths.ensure_data_layout(data_root)
        self._objects_dir = layout["artifacts_objects"]
        # Parent of objects/ is the artifacts/ root: storage key objects/ab/<hash> joins relative to it
        self._artifacts_dir = self._objects_dir.parent
        self._tmp_dir = tmp_dir if tmp_dir is not None else layout["artifacts_tmp"]
        if max_file_bytes <= 0:
            raise ValidationError("max_file_bytes must be positive")
        self._max_file_bytes = max_file_bytes

    # ------------------------------------------------------------------ #
    # Write (Design Spec §3.4, §8.1: streaming SHA-256 & temp write outside DB txn)
    # ------------------------------------------------------------------ #
    def put_stream(
        self, data: Iterator[bytes], *, expected_sha256: str | None = None
    ) -> StoredObject:
        """Stream write: same-volume temp file -> chunked hashing -> fsync -> atomic placement.

        Implements Design Spec §3.4. Raises `ValidationError` if exceeding `max_file_bytes`
        or if `expected_sha256` mismatches (without placing the object).
        """
        expected = expected_sha256.lower() if expected_sha256 is not None else None
        provisional = self._tmp_dir / f"upload-{uuid.uuid4().hex}"
        hw: fs.HashingWriter
        with fs.atomic_write(provisional, tmp_dir=self._tmp_dir) as (f, hw):
            for chunk in data:
                if not chunk:
                    continue
                if hw.size + len(chunk) > self._max_file_bytes:
                    # fail-fast: do not write oversized chunk; atomic_write cleans up temp file
                    raise ValidationError(
                        "artifact exceeds max_file_bytes",
                        context={"max_file_bytes": self._max_file_bytes},
                    )
                f.write(hw.feed(chunk))
        digest = hw.hexdigest()
        if expected is not None and digest != expected:
            provisional.unlink(missing_ok=True)
            raise ValidationError(
                "content hash mismatch",
                context={"expected_sha256": expected, "actual_sha256": digest},
            )
        return self._place(provisional, digest, hw.size)

    def put_bytes(self, data: bytes) -> StoredObject:
        """Write raw bytes (convenience entry point for small objects).

        Feeds 1 MiB chunks; use put_stream for large objects.
        """
        return self.put_stream(
            data[i : i + _CHUNK_BYTES] for i in range(0, len(data), _CHUNK_BYTES)
        )

    def _place(self, provisional: Path, digest: str, size: int) -> StoredObject:
        """Atomically move temp artifact into its content-addressed path.

        Uses same-volume os.replace (Design Spec §3.4).
        """
        storage_key = paths.object_storage_key(digest)
        final_path = self._artifacts_dir.joinpath(*storage_key.split("/"))
        final_path.parent.mkdir(parents=True, exist_ok=True)
        # Same-volume atomic placement; identical content under content addressing
        provisional.replace(final_path)
        return StoredObject(storage_key=storage_key, sha256=digest, size_bytes=size)

    # ------------------------------------------------------------------ #
    # Read
    # ------------------------------------------------------------------ #
    def open_verified(self, storage_key: str) -> bytes:
        """Read and verify content hash; file handle closes promptly inside context.

        Satisfies the Design Spec §3.4 Windows handle constraint:
        - Invalid storage key -> `ValidationError` (traversal protection);
        - Missing object -> `ResourceNotFoundError`;
        - Content hash mismatch (disk corruption/tampering) -> `InvariantViolationError`.
        """
        key, digest = _validate_storage_key(storage_key)
        path = self._object_path(key)
        if not path.is_file():
            raise ResourceNotFoundError(
                "storage object not found", context={"storage_key": storage_key}
            )
        try:
            return fs.read_verified(path, expected_sha256=digest)
        except fs.AtomicWriteError as exc:
            raise InvariantViolationError(
                "storage object content does not match its hash",
                context={"storage_key": storage_key},
            ) from exc

    def exists(self, storage_key: str) -> bool:
        """Check whether the object exists (also rejects invalid storage keys for traversal defense)."""
        key, _ = _validate_storage_key(storage_key)
        return self._object_path(key).is_file()

    # ------------------------------------------------------------------ #
    # Delete
    # ------------------------------------------------------------------ #
    def delete(self, storage_key: str) -> None:
        """Delete the physical object (caller decides when refcount hits zero, Design Spec §8.2).

        Idempotent: missing object is treated as already deleted. Occupied file handles
        must be retried and reported rather than treated as deleted (Design Spec §3.4
        platform notes): `retry_on_handle_occupied` raises if retries are exhausted.
        """
        key, _ = _validate_storage_key(storage_key)
        path = self._object_path(key)
        fs.retry_on_handle_occupied(lambda: path.unlink(missing_ok=True))

    # ------------------------------------------------------------------ #
    # Internal
    # ------------------------------------------------------------------ #
    def _object_path(self, storage_key: str) -> Path:
        """Join validated storage key into a platform path (already validated against traversal)."""
        return self._artifacts_dir.joinpath(*storage_key.split("/"))


__all__ = ["LocalArtifactStore", "DEFAULT_MAX_FILE_BYTES"]
