"""Maintenance lock (Design Spec §3.5, §6.13 `ops.maintenance_locks`).

Database row plus fence token used for mutual exclusion across backups, projection
cutovers, shadow cleanup, and single-instance Scheduler execution; does not replace
PostgreSQL transaction locks. Cross-platform mutual exclusion uses PostgreSQL as the
coordination source of truth (ADR-013); platform-specific lock-file protocols must
never be relied upon for correctness.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection


@dataclass(frozen=True, slots=True)
class LockHandle:
    lock_name: str
    owner_id: str
    fence_token: int
    expires_at: datetime


class MaintenanceLock:
    """Lease-based mutual exclusion lock backed by `ops.maintenance_locks`."""

    def __init__(self, conn: Connection) -> None:
        self._conn = conn

    def try_acquire(
        self,
        lock_name: str,
        *,
        owner_id: str,
        ttl_seconds: int = 60,
    ) -> LockHandle | None:
        """Attempt to acquire the lock; returns None if held by another owner and not expired.

        Both acquisition and renewal increment `fence_token`, so renewals or releases by
        stale holders are rejected on token mismatch.
        """
        now = datetime.now(timezone.utc)
        expires = now + timedelta(seconds=ttl_seconds)
        row = self._conn.execute(
            text(
                """
                INSERT INTO ops.maintenance_locks
                    (lock_name, owner_id, fence_token, acquired_at, expires_at, heartbeat_at)
                VALUES (:name, :owner, 1, :now, :expires, :now)
                ON CONFLICT (lock_name) DO UPDATE
                SET owner_id = EXCLUDED.owner_id,
                    fence_token = ops.maintenance_locks.fence_token + 1,
                    acquired_at = EXCLUDED.heartbeat_at,
                    expires_at = EXCLUDED.expires_at,
                    heartbeat_at = EXCLUDED.heartbeat_at
                WHERE ops.maintenance_locks.expires_at <= :now
                   OR ops.maintenance_locks.owner_id = EXCLUDED.owner_id
                RETURNING fence_token
                """
            ),
            {"name": lock_name, "owner": owner_id, "now": now, "expires": expires},
        ).first()
        if row is None:
            return None
        return LockHandle(
            lock_name=lock_name,
            owner_id=owner_id,
            fence_token=int(row[0]),
            expires_at=expires,
        )

    def heartbeat(self, handle: LockHandle, *, ttl_seconds: int = 60) -> bool:
        """Renew the lease; returns False if `fence_token` no longer matches (preempted)."""
        now = datetime.now(timezone.utc)
        expires = now + timedelta(seconds=ttl_seconds)
        res = self._conn.execute(
            text(
                """
                UPDATE ops.maintenance_locks
                SET heartbeat_at = :now, expires_at = :expires,
                    fence_token = fence_token + 1
                WHERE lock_name = :name AND owner_id = :owner AND fence_token = :token
                RETURNING fence_token
                """
            ),
            {
                "name": handle.lock_name,
                "owner": handle.owner_id,
                "token": handle.fence_token,
                "now": now,
                "expires": expires,
            },
        ).first()
        return res is not None

    def release(self, handle: LockHandle) -> bool:
        """Release the lock; refuses and returns False if `fence_token` no longer matches."""
        res = self._conn.execute(
            text(
                """
                DELETE FROM ops.maintenance_locks
                WHERE lock_name = :name AND owner_id = :owner AND fence_token = :token
                """
            ),
            {"name": handle.lock_name, "owner": handle.owner_id, "token": handle.fence_token},
        )
        return res.rowcount > 0

    def status(self, lock_name: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            text(
                "SELECT owner_id, fence_token, acquired_at, expires_at FROM ops.maintenance_locks"
                " WHERE lock_name = :name"
            ),
            {"name": lock_name},
        ).first()
        if row is None:
            return None
        return {
            "owner_id": row[0],
            "fence_token": int(row[1]),
            "acquired_at": row[2].isoformat() if row[2] else None,
            "expires_at": row[3].isoformat() if row[3] else None,
        }
