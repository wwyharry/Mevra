"""Process lifecycle, graceful shutdown, and console encoding (Design Spec §3.2, §3.6).

- Unified signal handling: SIGINT/SIGTERM on POSIX; CTRL_C/CTRL_BREAK on Windows consoles;
  service deployments provide `agent-memory stop` (triggered via a DB control flag or
  loopback admin endpoint) without relying on Unix-only signal semantics.
- No reliance on `fork`: workers are always launched as independent processes by the CLI;
  multiprocessing uses explicit spawn.
- Reconfigures stdout/stderr to UTF-8 at CLI startup to avoid garbled legacy Windows code pages.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import sys
import threading
from collections.abc import Callable


def configure_console_utf8() -> None:
    """Configure Windows console UTF-8 output (Design Spec §3.2). Log files are always UTF-8."""
    for stream in (sys.stdout, sys.stderr):
        with contextlib.suppress(Exception):
            stream.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]


class StopSignal:
    """Cross-platform stop signal unifying POSIX signals, Windows events, and programmatic triggers."""

    def __init__(self) -> None:
        self._event = threading.Event()

    def trigger(self) -> None:
        self._event.set()

    def is_set(self) -> bool:
        return self._event.is_set()

    def wait(self, timeout: float | None = None) -> bool:
        return self._event.wait(timeout)

    def install(self) -> None:
        """Register platform signal handlers (Design Spec §3.6). On Windows, CTRL_C raises
        KeyboardInterrupt by default; install() intercepts it and invokes trigger()."""

        def _handler(signum: int, frame: object) -> None:
            self.trigger()

        with contextlib.suppress(ValueError, OSError):
            signal.signal(signal.SIGINT, _handler)
        with contextlib.suppress(ValueError, OSError, AttributeError):
            signal.signal(signal.SIGTERM, _handler)
        if sys.platform == "win32":
            with contextlib.suppress(ValueError, OSError, AttributeError):
                signal.signal(signal.SIGBREAK, _handler)  # CTRL_BREAK

    async def wait_async(self) -> None:
        """Asynchronously wait for the stop signal (for ASGI servers)."""
        while not self.is_set():
            await asyncio.sleep(0.2)


@contextlib.contextmanager
def graceful_shutdown_section(stop: StopSignal, on_stop: Callable[[], None] | None = None):
    """Shutdown protocol wrapper: runs on_stop on exit (release leases/advisory locks, close pools)."""
    try:
        yield
    finally:
        stop.trigger()
        if on_stop is not None:
            with contextlib.suppress(Exception):
                on_stop()
