"""ID generation: UUIDv7 and random tokens (Design Spec §5.1).

UUIDv7 uses the standard RFC 9562 layout: 48-bit millisecond timestamp + 4-bit version (7)
+ 12-bit rand_a + 2-bit variant (0b10) + 62-bit rand_b. Time ordering is solely for
index locality, never as business time (Design Spec §5.1); real time is expressed via
Clock and dedicated timestamp fields.

Strictly monotonic within a process: within the same millisecond (or on clock rollback),
increments the 74-bit random counter so consecutive UUIDs increase strictly, aiding
B-tree/index locality (Design Spec §5.2 monotonicity assumption).
"""

from __future__ import annotations

import secrets
import uuid
from datetime import timezone

from agent_memory.domain.ports import Clock
from agent_memory.infrastructure.adapters.clock import SystemClock

#: Total random bits in UUIDv7 (rand_a 12-bit + rand_b 62-bit)
_RAND_BITS = 74
_RAND_MASK = (1 << _RAND_BITS) - 1


class UuidV7Generator:
    """UUIDv7 generator with injectable Clock for testing (Design Spec §3.7, §5.1)."""

    def __init__(self, clock: Clock | None = None) -> None:
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._last_ms = -1
        self._last_rand = 0

    def new_uuid(self) -> uuid.UUID:
        """Generate a UUIDv7, strictly monotonically increasing within the process."""
        ts_ms = self._now_ms()
        if ts_ms > self._last_ms:
            self._last_ms = ts_ms
            self._last_rand = secrets.randbits(_RAND_BITS)
        else:
            # Same millisecond or clock rollback: hold timestamp and increment random counter
            # to preserve strict monotonicity (Design Spec §5.2)
            self._last_rand += 1
            if self._last_rand > _RAND_MASK:
                # Extreme overflow: carry into timestamp field while preserving strict monotonicity
                self._last_ms += 1
                self._last_rand = secrets.randbits(_RAND_BITS)
        return uuid.UUID(int=self._compose_int())

    def new_id(self) -> str:
        """Generate a UUIDv7 string (`domain.ports.IdGenerator` contract)."""
        return str(self.new_uuid())

    def _now_ms(self) -> int:
        """Unix timestamp in milliseconds from the injected clock."""
        now = self._clock.now()
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        return int(now.timestamp() * 1000)

    def _compose_int(self) -> int:
        """Assemble 128-bit RFC 9562 layout: ts(48) | ver(4) | rand_a(12) | var(2) | rand_b(62)."""
        rand_a = (self._last_rand >> 62) & 0xFFF
        rand_b = self._last_rand & ((1 << 62) - 1)
        return (
            (self._last_ms << 80)
            | (0x7 << 76)  # Version 7
            | (rand_a << 64)
            | (0b10 << 62)  # RFC 4122 variant bits
            | rand_b
        )


class TokenGenerator:
    """URL-safe random token generator (`secrets.token_urlsafe`, Design Spec §5.1)."""

    def new_token(self, nbytes: int = 32) -> str:
        """Generate a URL-safe base64 token with `nbytes` bytes of entropy (stateless)."""
        if nbytes <= 0:
            raise ValueError("nbytes must be positive")
        return secrets.token_urlsafe(nbytes)


class IdGenerator:
    """Composite `domain.ports.IdGenerator`: UUIDv7 + random tokens (Design Spec §4.4, §5.1)."""

    def __init__(self, clock: Clock | None = None) -> None:
        self._uuids = UuidV7Generator(clock)
        self._tokens = TokenGenerator()

    def new_id(self) -> str:
        """Generate a UUIDv7 string."""
        return self._uuids.new_id()

    def new_token(self, nbytes: int = 32) -> str:
        """Generate a random token (URL-safe base64)."""
        return self._tokens.new_token(nbytes)


__all__ = ["UuidV7Generator", "TokenGenerator", "IdGenerator"]
