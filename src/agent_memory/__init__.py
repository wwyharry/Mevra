"""Mevra (`agent_memory`): verifiable, replayable, and governed epistemic memory engine.

Architecture overview: `docs/design/ARCHITECTURE_EN.md`.
Technical whitepaper: `docs/paper/MEVRA_WHITEPAPER.md`.
"""

from __future__ import annotations

from typing import Any

__version__ = "0.1.0"
__all__ = ["AgentMemoryClient", "MevraClient", "__version__"]


def __getattr__(name: str) -> Any:
    if name in {"AgentMemoryClient", "MevraClient"}:
        from agent_memory.client import AgentMemoryClient

        return AgentMemoryClient
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
