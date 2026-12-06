"""Transaction guardrails (Design Spec §9.1 regression guardrail, INV-016 infrastructure).

Canonical transaction structure (Design Spec §7.1, §9.1) requires: **no model,
embedding, network, or external tool calls may occur inside a database transaction**.
This module provides a thread-local transaction marker and gateway wrapper:

- `ThreadTxnMarker`: `set()` when the application layer opens a DB transaction,
  `clear()` after commit/rollback;
- `wrap_with_txn_guard(gateway, marker)`: wraps ModelGateway / EmbeddingGateway
  and raises immediately if any method is invoked while a transaction is open on
  the current thread.

Enabled across all integration tests (INV-016: violating calls must be 0); reusable
for three-phase worker/projection batching (txn A read -> off-txn compute -> txn B write).
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import Any

from agent_memory.domain.errors import InvariantViolationError


class ThreadTxnMarker:
    """Thread-local database transaction marker (Design Spec §9.1).

    Isolated per thread: an open transaction on the main thread does not affect model
    calls on other threads; callers (application-layer transaction context managers)
    must pair nested `set()` and `clear()` calls.
    """

    def __init__(self) -> None:
        self._local = threading.local()

    def set(self) -> None:
        """Mark the current thread as having an open database transaction."""
        self._local.open = True

    def clear(self) -> None:
        """Clear the transaction marker for the current thread (called after commit/rollback)."""
        self._local.open = False

    @property
    def is_open(self) -> bool:
        """Return whether the current thread currently has an open database transaction."""
        return bool(getattr(self._local, "open", False))


class _TxnGuardedGateway:
    """Gateway wrapper that checks the thread transaction marker before calling public methods (INV-016)."""

    def __init__(self, gateway: Any, marker: ThreadTxnMarker) -> None:
        object.__setattr__(self, "_gateway", gateway)
        object.__setattr__(self, "_marker", marker)

    def __getattr__(self, name: str) -> Any:
        attr = getattr(object.__getattribute__(self, "_gateway"), name)
        if not callable(attr):
            # Non-callable attributes (e.g., model_identity / is_stub) perform no external calls; pass through
            return attr

        def guarded(*args: Any, **kwargs: Any) -> Any:
            marker: ThreadTxnMarker = object.__getattribute__(self, "_marker")
            if marker.is_open:
                raise InvariantViolationError(
                    "gateway call inside an open database transaction is forbidden "
                    "(Design Spec §9.1 regression guardrail, INV-016)",
                    context={"gateway_attr": name},
                )
            return attr(*args, **kwargs)

        return guarded

    def __repr__(self) -> str:
        return f"<TxnGuarded {object.__getattribute__(self, '_gateway')!r}>"


def wrap_with_txn_guard[T](gateway: T, marker: ThreadTxnMarker) -> T:
    """Wrap a gateway to raise immediately if called while a DB transaction is open on the current thread.

    Usage (application layer sets/clears around transactions; always enabled in integration tests):

        marker = ThreadTxnMarker()
        model = wrap_with_txn_guard(build_model_gateway(cfg.models), marker)

    All public callable members (`extract_structured`, `summarize`, `embed`, etc.) are
    guarded; plain attribute access is unaffected. Return type matches input for duck typing.
    """
    return _TxnGuardedGateway(gateway, marker)  # type: ignore[return-value]


def guarded_call[T](marker: ThreadTxnMarker, fn: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    """Function-level guardrail: verify no open transaction before calling `fn` (for ad-hoc call sites)."""
    if marker.is_open:
        raise InvariantViolationError(
            "external call inside an open database transaction is forbidden "
            "(Design Spec §9.1 regression guardrail, INV-016)",
            context={"function": getattr(fn, "__name__", repr(fn))},
        )
    return fn(*args, **kwargs)


__all__ = ["ThreadTxnMarker", "guarded_call", "wrap_with_txn_guard"]
