"""Clock adapters (Design Spec §3.7).

All internal timestamps are tz-aware UTC; tests inject Clock instances instead
of monkeypatching system time. Implements `domain.ports.Clock` via structural typing.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone


class SystemClock:
    """System UTC clock (Design Spec §3.7: uniform internal UTC)."""

    def now(self) -> datetime:
        """Return the current tz-aware UTC timestamp."""
        return datetime.now(timezone.utc)


class ManualClock:
    """Test-injectable clock: time changes only on `advance()` / `set()` (Design Spec §3.7).

    Typical usage: inject into IdGenerator / KeyProvider / Worker so time-dependent
    outputs (UUIDv7 timestamp bits, destruction proof timestamps, etc.) remain
    deterministic instead of monkeypatching system time.
    """

    def __init__(self, start: datetime | None = None) -> None:
        if start is None:
            start = datetime.now(timezone.utc)
        self._now = _require_aware(start)

    def now(self) -> datetime:
        """Return the current frozen tz-aware UTC timestamp."""
        return self._now

    def advance(self, delta: float | timedelta) -> None:
        """Advance the clock by seconds (`float`) or `timedelta`; negative values simulate clock rollback."""
        if isinstance(delta, (int, float)):
            delta = timedelta(seconds=float(delta))
        self._now = self._now + delta

    def set(self, now: datetime) -> None:
        """Set the current time directly (must be tz-aware; naive input raises explicitly)."""
        self._now = _require_aware(now)


#: FrozenClock is an alias for ManualClock (frozen by default; moves only on advance/set)
FrozenClock = ManualClock


def _require_aware(t: datetime) -> datetime:
    """Validate tz-awareness and normalize to UTC (Design Spec §3.7: uniform internal UTC)."""
    if t.tzinfo is None:
        raise ValueError("clock requires tz-aware datetime (UTC)")
    return t.astimezone(timezone.utc)


__all__ = ["SystemClock", "ManualClock", "FrozenClock"]
