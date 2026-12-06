"""Mevra: verifiable, replayable, and governed epistemic memory engine for long-horizon AI agents.

Public Python entry point exposing `MevraClient` and core package metadata.
"""

from __future__ import annotations

from typing import Any

from agent_memory import __version__

__all__ = ["BOOTSTRAP_ACTOR_ID", "AgentMemoryClient", "MevraClient", "__version__"]


def __getattr__(name: str) -> Any:
    if name in {"MevraClient", "AgentMemoryClient"}:
        from agent_memory.client import MevraClient

        return MevraClient
    if name == "BOOTSTRAP_ACTOR_ID":
        from agent_memory.client import BOOTSTRAP_ACTOR_ID

        return BOOTSTRAP_ACTOR_ID
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
