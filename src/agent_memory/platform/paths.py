"""Paths and data directory layout (Design Spec §3.3).

Data root resolution order: CLI argument -> `AGENT_MEMORY_DATA_ROOT` env var ->
`platformdirs` default user data directory. Code must not hardcode `/`, `\\`, `/tmp`, or `~`.
"""

from __future__ import annotations

import os
from pathlib import Path

from platformdirs import user_data_path

APP_NAME = "agent-memory"

#: Startup check raises a clear error if the data root path is too long (Windows path length limit)
_MAX_DATA_ROOT_LEN = 180


def resolve_data_root(cli_root: Path | None = None) -> Path:
    """Resolve the data root directory (Design Spec §3.3 resolution order)."""
    if cli_root is not None:
        return cli_root.expanduser()
    env = os.environ.get("AGENT_MEMORY_DATA_ROOT")
    if env:
        return Path(env).expanduser()
    return user_data_path(APP_NAME, appauthor=False)


def ensure_data_layout(root: Path) -> dict[str, Path]:
    """Create the Design Spec §17.1 data root layout and return its subdirectory map."""
    subdirs = {
        "artifacts_objects": root / "artifacts" / "objects",
        "artifacts_tmp": root / "artifacts" / "tmp",
        "staging": root / "staging",
        "exports": root / "exports",
        "backups": root / "backups",
        "manifests": root / "manifests",
        "config": root / "config",
        "secrets": root / "secrets",
    }
    for p in subdirs.values():
        p.mkdir(parents=True, exist_ok=True)
    return subdirs


def check_data_root(root: Path) -> None:
    """Startup check: fail explicitly if the data root path exceeds the safe length (Design Spec §3.3)."""
    resolved = str(root.resolve())
    if len(resolved) > _MAX_DATA_ROOT_LEN:
        raise ValueError(
            f"data root path too long ({len(resolved)} chars): {resolved!r} "
            f"(limit {_MAX_DATA_ROOT_LEN})"
        )
    if not root.exists():
        root.mkdir(parents=True, exist_ok=True)


def object_storage_key(sha256_hex: str) -> str:
    """Content-addressed storage key: lowercase hex digest relative path (`objects/ab/<hash>`).

    Storage keys are never arbitrary server paths and must not be accepted via the API (Design Spec §3.3).
    """
    digest = sha256_hex.lower()
    if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise ValueError(f"invalid sha256 hex: {sha256_hex!r}")
    return f"objects/{digest[:2]}/{digest}"
