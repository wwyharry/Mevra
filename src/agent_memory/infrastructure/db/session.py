"""SQLAlchemy engine and session management (connection and transaction infrastructure).

Runtime database accounts have no DDL privileges by default (Design Spec §6.1-4);
advisory locks use dedicated session-level connections (Design Spec §7.2).
Separate pools and timeouts for API vs. long-running jobs belong to the service
phase (Design Spec §16.5); the initial local release uses a single pool.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker


def build_engine(dsn: str, *, pool_size: int = 5, max_overflow: int = 5) -> Engine:
    return create_engine(
        dsn,
        pool_pre_ping=True,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_recycle=1800,
        future=True,
    )


def build_session_factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)


@contextmanager
def session_scope(factory: sessionmaker[Session]) -> Iterator[Session]:
    """Short-transaction session context: rolls back on error and commits on success."""
    session = factory()
    try:
        yield session
        session.commit()
    except BaseException:
        session.rollback()
        raise
    finally:
        session.close()
