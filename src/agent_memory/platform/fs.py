"""Atomic file writes and durability helpers (Design Spec §3.4).

Unified flow: same-volume temp file -> streaming write with SHA-256 -> fsync ->
atomic `os.replace` -> reader-side hash verification before registration.

Platform notes:
- On Windows, a file with an open handle in any process cannot be moved or deleted:
  all reads use context managers to close handles promptly; deletion propagation
  must retry and report occupied-handle errors instead of treating the file as deleted.
- Directory fsync is unavailable on Windows and is not guaranteed cross-platform;
  crash recovery relies on the database reference manifest + file hash verification
  + orphan cleanup.
"""

from __future__ import annotations

import contextlib
import hashlib
import os
import time
from collections.abc import Iterator
from pathlib import Path
from typing import BinaryIO

_CHUNK = 1024 * 1024


class AtomicWriteError(Exception):
    pass


@contextlib.contextmanager
def atomic_write(
    final_path: Path,
    *,
    tmp_dir: Path | None = None,
    expected_sha256: str | None = None,
) -> Iterator[tuple[BinaryIO, "HashingWriter"]]:
    """Context manager: write to a same-volume temp file, then fsync + atomic os.replace on exit.

    Yields (fileobj, hasher); feed written bytes through hasher to compute the digest.
    """
    final_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_base = tmp_dir if tmp_dir is not None else final_path.parent
    tmp_base.mkdir(parents=True, exist_ok=True)
    tmp_path = tmp_base / f".{final_path.name}.tmp-{os.getpid()}-{time.monotonic_ns()}"
    hw = HashingWriter()
    try:
        with open(tmp_path, "wb") as f:
            yield f, hw
            f.flush()
            os.fsync(f.fileno())
        if expected_sha256 is not None and hw.hexdigest() != expected_sha256.lower():
            tmp_path.unlink(missing_ok=True)
            raise AtomicWriteError(
                f"content hash mismatch: expected {expected_sha256}, got {hw.hexdigest()}"
            )
        os.replace(tmp_path, final_path)  # Same-volume atomic replace (holds on Windows and POSIX)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink(missing_ok=True)
        raise


class HashingWriter:
    """Helper: streaming SHA-256 accumulator (wraps file.write or fed directly)."""

    def __init__(self) -> None:
        self._h = hashlib.sha256()
        self.size = 0

    def feed(self, data: bytes) -> bytes:
        self._h.update(data)
        self.size += len(data)
        return data

    def hexdigest(self) -> str:
        return self._h.hexdigest()


def write_bytes_atomic(
    final_path: Path,
    data: bytes,
    *,
    tmp_dir: Path | None = None,
) -> str:
    """Atomically write bytes to disk and return the SHA-256 hex digest."""
    with atomic_write(final_path, tmp_dir=tmp_dir) as (f, hw):
        f.write(hw.feed(data))
    return hw.hexdigest()


def read_verified(path: Path, *, expected_sha256: str | None = None) -> bytes:
    """Read file bytes and verify SHA-256; closes handle promptly via context manager (Windows constraint)."""
    with open(path, "rb") as f:
        data = f.read()
    if expected_sha256 is not None:
        actual = hashlib.sha256(data).hexdigest()
        if actual != expected_sha256.lower():
            raise AtomicWriteError(
                f"read hash mismatch for {path}: expected {expected_sha256}, got {actual}"
            )
    return data


def stream_sha256(fileobj: BinaryIO) -> tuple[str, int]:
    """Compute SHA-256 in chunks without loading large files entirely into memory."""
    h = hashlib.sha256()
    size = 0
    while True:
        chunk = fileobj.read(_CHUNK)
        if not chunk:
            break
        h.update(chunk)
        size += len(chunk)
    return h.hexdigest(), size


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@contextlib.contextmanager
def closing_path(path: Path, mode: str = "rb") -> Iterator[BinaryIO]:
    """Open a file with explicit handle closing (Design Spec §3.4 platform notes)."""
    f = open(path, mode)  # noqa: SIM115 - guaranteed closed by context manager
    try:
        yield f  # type: ignore[misc]
    finally:
        f.close()


def retry_on_handle_occupied(fn, *, attempts: int = 5, backoff: float = 0.2):
    """Retry on Windows occupied-handle errors (failed delete/move must not be treated as deleted).

    `fn` is a zero-argument callable; retries with exponential backoff on OSError and re-raises if exhausted.
    """
    last: Exception | None = None
    for i in range(attempts):
        try:
            return fn()
        except OSError as exc:  # PermissionError/WindowsError are subclasses of OSError
            last = exc
            time.sleep(backoff * (2**i))
    assert last is not None
    raise last


__all__ = [
    "AtomicWriteError",
    "HashingWriter",
    "atomic_write",
    "write_bytes_atomic",
    "read_verified",
    "stream_sha256",
    "sha256_bytes",
    "closing_path",
    "retry_on_handle_occupied",
]
