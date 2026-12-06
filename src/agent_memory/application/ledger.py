"""LedgerWriter implementation: single-writer canonical ledger (Design Spec §4.4, §7.2, §7.3, §7.6; ADR-004).

- A dedicated persistent connection holds the **session-level**
  `pg_advisory_lock(config.database.writer_advisory_key)`. If lock acquisition
  fails, the writer does not start, the instance stays read-only
  (`is_writer=False`), and all canonical writes are refused;
- `next_event_seq` allocates from `ops.ledger_event_seq` sequentially under the
  single writer (the next sequence is allocated only after the previous
  canonical transaction commits or rolls back); sequence gaps are allowed (§7.3);
- `update_checkpoint` updates the single-row `ops.ledger_checkpoints` table
  **within the same transaction** (§7.1-9), using the UnitOfWork session bound
  via `bind_session`;
- `ensure_lock_alive` verifies lock-connection liveness before every canonical
  commit and immediately refuses writes if the connection drops (§7.6).

The advisory lock is session-scoped on a dedicated connection (§7.2);
cross-process mutual exclusion is enforced by PostgreSQL.
"""

from __future__ import annotations

import contextlib
import threading
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.orm import Session

from agent_memory.domain.errors import InvariantViolationError
from agent_memory.domain.ports import Clock
from agent_memory.infrastructure.adapters.clock import SystemClock

#: Single-row ledger checkpoint name (Design Spec §6.13: fixed to "canonical")
CHECKPOINT_NAME = "canonical"

#: Post-commit NOTIFY channel (Design Spec §7.1-11: worker wakeup only; periodic scan recovers misses)
NOTIFY_CHANNEL = "agent_memory_jobs"


class SqlLedgerWriter:
    """PostgreSQL implementation of `domain.ports.LedgerWriter`.

    In-process multithreaded canonical writes are serialized by `_serial`;
    cross-process exclusion is enforced by the advisory lock: only one process
    succeeds at `pg_try_advisory_lock` for a given key while others stay read-only.
    """

    def __init__(
        self,
        dsn: str,
        *,
        advisory_key: int,
        clock: Clock | None = None,
    ) -> None:
        self._advisory_key = int(advisory_key)
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._engine: Engine = create_engine(
            dsn, pool_size=1, max_overflow=0, pool_pre_ping=True, future=True
        )
        self._conn: Connection | None = None
        self._writer = False
        # Single-writer serial allocation: RLock allows multiple allocations within one thread's canonical txn
        self._serial = threading.RLock()
        self._tls = threading.local()
        self._checkpoint_cache: int | None = None

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #
    def start(self) -> bool:
        """Acquire the advisory lock to become writer; returns False if already held (§4.4, ADR-004)."""
        if self._conn is not None:
            return self._writer
        # Dedicated connection uses AUTOCOMMIT to avoid holding a long txn snapshot (§7.2: session lock)
        self._conn = self._engine.connect().execution_options(isolation_level="AUTOCOMMIT")
        row = self._conn.execute(
            text("SELECT pg_try_advisory_lock(:key)"), {"key": self._advisory_key}
        ).first()
        self._writer = bool(row is not None and row[0])
        return self._writer

    def close(self) -> None:
        """Release the advisory lock and close the dedicated connection (process exit / test teardown)."""
        if self._conn is not None:
            with contextlib.suppress(Exception):  # Best-effort cleanup
                if self._writer:
                    self._conn.execute(
                        text("SELECT pg_advisory_unlock(:key)"), {"key": self._advisory_key}
                    )
            with contextlib.suppress(Exception):  # Best-effort cleanup
                self._conn.close()
            self._conn = None
        self._writer = False
        self._engine.dispose()

    @property
    def is_writer(self) -> bool:
        """Whether this instance currently holds the ledger writer role."""
        return self._writer

    @property
    def advisory_key(self) -> int:
        """Advisory lock key (from `config.database.writer_advisory_key`)."""
        return self._advisory_key

    # ------------------------------------------------------------------ #
    # Port protocol (domain.ports.LedgerWriter)
    # ------------------------------------------------------------------ #
    @property
    def last_committed_event_seq(self) -> int:
        """Highest committed event sequence recorded in the ledger checkpoint (0 if none)."""
        if self._checkpoint_cache is not None:
            return self._checkpoint_cache
        conn = self._require_conn()
        row = conn.execute(
            text(
                "SELECT last_committed_event_seq FROM ops.ledger_checkpoints"
                " WHERE checkpoint_name = :name"
            ),
            {"name": CHECKPOINT_NAME},
        ).first()
        self._checkpoint_cache = int(row[0]) if row is not None else 0
        return self._checkpoint_cache

    def ensure_lock_alive(self) -> None:
        """Verify lock-connection liveness before commit; refuse writes immediately if lost (§7.6)."""
        if not self._writer or self._conn is None:
            raise InvariantViolationError(
                "ledger writer role is not held; refusing canonical write (Design Spec §7.6)",
                context={"advisory_key": self._advisory_key},
            )
        try:
            self._conn.execute(text("SELECT 1"))
        except Exception as exc:  # noqa: BLE001 - treat any connection error as lock loss
            self._writer = False
            raise InvariantViolationError(
                "ledger lock connection lost; refusing canonical write (Design Spec §7.6)",
                context={"advisory_key": self._advisory_key},
            ) from exc

    def next_event_seq(self) -> int:
        """Allocate an event sequence from `ops.ledger_event_seq` (gaps allowed; §7.3).

        Allocates on the bound canonical transaction session when present;
        otherwise falls back to the dedicated connection. Serialized so the next
        sequence is only allocated after the prior canonical transaction commits
        or rolls back, preventing out-of-order commits.
        """
        with self._serial:
            if not self._writer:
                raise InvariantViolationError(
                    "ledger writer role is not held; refusing sequence allocation (Design Spec §7.3)"
                )
            session = getattr(self._tls, "session", None)
            target: Any = session if session is not None else self._require_conn()
            row = target.execute(text("SELECT nextval('ops.ledger_event_seq')")).first()
            return int(row[0])

    def update_checkpoint(self, last_committed_event_seq: int) -> None:
        """Update `ops.ledger_checkpoints` (called within the canonical transaction, §7.1-9).

        Commits/rolls back with the bound session; when unbound, commits
        immediately on the dedicated connection (test/ops path only).
        Monotonic: never regresses to a lower watermark.
        """
        with self._serial:
            now = self._clock.now()
            stmt = text(
                "INSERT INTO ops.ledger_checkpoints"
                " (checkpoint_name, last_committed_event_seq, updated_at)"
                " VALUES (:name, :seq, :now)"
                " ON CONFLICT (checkpoint_name) DO UPDATE"
                " SET last_committed_event_seq = GREATEST("
                " ops.ledger_checkpoints.last_committed_event_seq,"
                " EXCLUDED.last_committed_event_seq),"
                " updated_at = EXCLUDED.updated_at"
            )
            params = {"name": CHECKPOINT_NAME, "seq": int(last_committed_event_seq), "now": now}
            session = getattr(self._tls, "session", None)
            if session is not None:
                session.execute(stmt, params)
            else:
                self._require_conn().execute(stmt, params)
            # Matches SQL GREATEST: monotonically non-decreasing (§7.3)
            self._checkpoint_cache = max(self._checkpoint_cache or 0, int(last_committed_event_seq))

    # ------------------------------------------------------------------ #
    # UnitOfWork coordination (application-internal extension, not part of port)
    # ------------------------------------------------------------------ #
    def bind_session(self, session: Session) -> None:
        """Bind the current thread's canonical transaction session (sequences and checkpoints follow it)."""
        self._tls.session = session

    def unbind_session(self) -> None:
        """Unbind the current thread's session."""
        self._tls.session = None

    def acquire_serial(self) -> None:
        """Enter the serial allocation critical section (called when UnitOfWork opens)."""
        self._serial.acquire()

    def release_serial(self) -> None:
        """Leave the serial allocation critical section (called on UnitOfWork commit/rollback)."""
        self._serial.release()

    def notify_wakeup(self) -> None:
        """Send post-commit NOTIFY to wake workers (Design Spec §7.1-11); periodic scan covers misses."""
        if self._conn is None:
            return
        with contextlib.suppress(Exception):  # Best-effort notification, not a correctness dependency
            self._conn.execute(text(f"NOTIFY {NOTIFY_CHANNEL}"))

    # ------------------------------------------------------------------ #
    # Internal
    # ------------------------------------------------------------------ #
    def _require_conn(self) -> Connection:
        if self._conn is None:
            # Lazy start: acquire the lock automatically on first use if start() was not called
            self.start()
        if self._conn is None:  # pragma: no cover - connection always exists after start()
            raise InvariantViolationError("ledger lock connection is not available")
        return self._conn


def build_ledger_writer(container: Any) -> SqlLedgerWriter:
    """ServiceContainer factory (`api/container._resolve_ledger_writer` contract).

    Constructs the canonical single writer and attempts to acquire the
    session-level advisory lock; returns in read-only mode (`is_writer=False`,
    per ADR-004) if acquisition fails.
    """
    dsn = str(container.config.database.dsn)
    if dsn.startswith("postgresql://"):
        dsn = "postgresql+psycopg://" + dsn[len("postgresql://") :]
    writer = SqlLedgerWriter(
        dsn,
        advisory_key=int(container.config.database.writer_advisory_key),
        clock=container.clock,
    )
    writer.start()
    return writer


__all__ = ["CHECKPOINT_NAME", "NOTIFY_CHANNEL", "SqlLedgerWriter", "build_ledger_writer"]
