"""SQLAlchemy 2.0 declarative base and shared database primitives (Design Spec §6.1, §6.2).

- `Base` is inherited by all ORM models; Alembic `target_metadata` is taken from
  `Base.metadata`.
- Naming conventions (Design Spec §6.2): foreign keys `fk_<table>_<col>`, checks
  `ck_<table>_<col>`, uniques `uq_<table>_<cols>`, indexes `ix_<table>_<cols>`.
  All constraints are explicitly named in the models; the naming convention serves
  only as a fallback for unnamed constraints.
- Table names are plural and domain objects are singular; boolean columns use the
  `is_`/`has_` prefix (unless explicitly named otherwise in the spec); JSONB columns
  use the `_json` suffix (unless explicitly named otherwise in the spec; see table
  comments).
"""

from __future__ import annotations

import enum

from sqlalchemy import CHAR, CheckConstraint, MetaData
from sqlalchemy.orm import DeclarativeBase

#: Fallback naming convention (under normal circumstances all constraints are explicitly named)
NAMING_CONVENTION: dict[str, str] = {
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(column_0_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s",
    "pk": "pk_%(table_name)s",
}

#: Fixed-length lowercase hexadecimal SHA-256 digest (Design Spec §5.1)
SHA256 = CHAR(64)


class Base(DeclarativeBase):
    """Declarative base class for all ORM tables."""

    metadata = MetaData(naming_convention=NAMING_CONVENTION)


def enum_check(constraint_name: str, column_name: str, enum_cls: type[enum.Enum]) -> CheckConstraint:
    """Generate an explicitly named CHECK constraint for an enum column (Design Spec §5.4).

    Core enums are enforced jointly by database CHECK constraints and application enums.
    Allowed values come directly from `domain.enums`; adding a new enum value is a
    protocol upgrade requiring a corresponding migration for the CHECK constraint.
    """
    values = ", ".join("'" + str(m.value) + "'" for m in enum_cls)
    return CheckConstraint(f"{column_name} IN ({values})", name=constraint_name)


def values_check(constraint_name: str, expression: str) -> CheckConstraint:
    """Generate an explicitly named CHECK constraint (ranges, paired columns, etc.; Design Spec §6.15)."""
    return CheckConstraint(expression, name=constraint_name)
