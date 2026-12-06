"""SQLAlchemyUnitOfWork: short-transaction unit of work (Design Spec §4.4, §7.1, §7.2, §9.1).

Carries the begin/commit/rollback lifecycle of the canonical transaction
structure (§7.1):

- Short transactions: only short DB reads/writes inside the transaction; model,
  embedding, and network calls are forbidden (INV-016);
- `ThreadTxnMarker` integration: `set()` on transaction open and `clear()` on
  commit/rollback, working with `infrastructure.adapters.guardrails` to block
  external calls inside transactions (§9.1);
- Lock ordering `scope -> aggregate -> proposal -> idempotency` (§7.1-4):
  shared rows are locked with `SELECT ... FOR UPDATE` in this order; each
  idempotency record uses a per-command exclusive key inserted in §7.1 Step 3,
  which is key-scoped and never forms a deadlock cycle with shared rows;
- Verifies lock-connection liveness via `LedgerWriter.ensure_lock_alive` before
  committing (§7.6).

This module implements `domain.ports.UnitOfWork` on SQLAlchemy as application-
layer transaction-boundary infrastructure; business commands must not bypass it
to open long transactions.
"""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.application.ledger import SqlLedgerWriter
from agent_memory.domain.errors import ResourceNotFoundError
from agent_memory.domain.ports import Clock
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.db.models_core import Scope


class SQLAlchemyUnitOfWork:
    """Short-transaction implementation of `domain.ports.UnitOfWork`.

    Usage (handles steps 2, 10, and 11 of the 11-step structure in Design Spec §7.1):

        with uow_factory() as uow:
            ...  # idempotency, locking, canonical records, events, jobs
            uow.commit()
    """

    def __init__(
        self,
        session_factory: sessionmaker[Session],
        ledger: SqlLedgerWriter,
        *,
        marker: ThreadTxnMarker,
        clock: Clock | None = None,
    ) -> None:
        self._factory = session_factory
        self._ledger = ledger
        self._marker = marker
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._session: Session | None = None
        self._finished = False

    # ------------------------------------------------------------------ #
    # Port protocol (domain.ports.UnitOfWork)
    # ------------------------------------------------------------------ #
    def __enter__(self) -> SQLAlchemyUnitOfWork:
        self._session = self._factory()
        # Single-writer serialization: hold slot on txn entry so sequence allocation awaits prior txn (§7.3)
        self._ledger.acquire_serial()
        self._ledger.bind_session(self._session)
        # Start the DB transaction immediately so guardrail marker matches real txn state (§9.1, INV-016)
        self._session.execute(select(1))
        self._marker.set()  # Transaction open: enable guardrail marker (§9.1, INV-016)
        return self

    def __exit__(self, *exc: object) -> None:
        if self._session is not None and self._session.in_transaction():
            # Roll back any uncommitted transaction: failure at any step rolls back the entire txn (§7.1)
            self._session.rollback()
        if self._session is not None:
            self._session.close()
        self._finish()
        self._session = None

    @property
    def in_transaction(self) -> bool:
        return self._session is not None and self._session.in_transaction()

    def commit(self) -> None:
        """Verify lock-connection liveness (§7.6), commit, and clear the guardrail marker."""
        session = self._require_session()
        self._ledger.ensure_lock_alive()
        session.commit()
        self._finish()

    def rollback(self) -> None:
        session = self._require_session()
        session.rollback()
        self._finish()

    @property
    def session(self) -> Session:
        """Underlying SQLAlchemy Session (adapter internal; business code goes through commands)."""
        return self._require_session()

    # ------------------------------------------------------------------ #
    # Locking helpers (Design Spec §7.1-4: scope -> aggregate -> proposal -> idempotency)
    # ------------------------------------------------------------------ #
    def lock_scope(self, scope_id: str) -> Scope:
        """Lock and return the Scope row (first link in lock order); raises 404 semantics if missing."""
        session = self._require_session()
        row = session.execute(
            select(Scope).where(Scope.scope_id == _as_uuid(scope_id)).with_for_update()
        ).scalar_one_or_none()
        if row is None:
            raise ResourceNotFoundError(
                "scope not found", context={"scope_id": str(scope_id)}
            )
        return row

    def lock_row(self, stmt: Any) -> Any:
        """Lock a single aggregate head row by statement (2nd/3rd link: aggregate / proposal).

        `stmt` is `select(Model).where(...)`; `FOR UPDATE` is applied internally.
        Returns `None` if no row matches.
        """
        session = self._require_session()
        return session.execute(stmt.with_for_update()).scalar_one_or_none()

    # ------------------------------------------------------------------ #
    # Internal
    # ------------------------------------------------------------------ #
    def _require_session(self) -> Session:
        if self._session is None:
            raise RuntimeError("UnitOfWork is not active; use `with uow:` first")
        return self._session

    def _finish(self) -> None:
        """Post-commit/rollback cleanup: unbind session, release serial slot, clear guardrail marker."""
        if self._finished:
            return
        self._finished = True
        self._ledger.unbind_session()
        self._ledger.release_serial()
        self._marker.clear()  # Transaction closed: clear guardrail marker


class UnitOfWorkFactory:
    """Factory creating an independent short transaction per call (sharing ledger/marker in-process)."""

    def __init__(
        self,
        session_factory: sessionmaker[Session],
        ledger: SqlLedgerWriter,
        *,
        marker: ThreadTxnMarker,
        clock: Clock | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._ledger = ledger
        self._marker = marker
        self._clock: Clock = clock if clock is not None else SystemClock()

    def __call__(self) -> SQLAlchemyUnitOfWork:
        return SQLAlchemyUnitOfWork(
            self._session_factory,
            self._ledger,
            marker=self._marker,
            clock=self._clock,
        )


def _as_uuid(value: str) -> uuid.UUID:
    try:
        return uuid.UUID(str(value))
    except ValueError as exc:
        from agent_memory.domain.errors import ValidationError

        raise ValidationError("invalid uuid", context={"value": str(value)}) from exc


__all__ = ["SQLAlchemyUnitOfWork", "UnitOfWorkFactory"]
