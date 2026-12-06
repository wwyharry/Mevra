"""Tombstone writes and queries (Design Spec §6.10).

`core.tombstones` is the minimal audit record of deletion, designed to prevent old events
and old projections from resurrecting deleted content online without creating a permanent
privacy-sensitive copy:

- `tombstone_id` is a random identifier (`uuid4`, carrying no time-identifiable bits);
- `target_token` is an **irreversible identifier** (the object's opaque UUID text, one of
  the two options in Design Spec §6.10) that never stores original plaintext, searchable
  snippets, embeddings, original filenames, or content-recoverable hashes; HMAC tokens
  would require a projection contract upgrade (projectors currently match `target_token`
  by exact equality against `from_id::text`, etc.) and remain a deferred design item;
- Query helpers are applied during projection rebuilds and old backup restores to prevent
  resurrection (Design Spec §15.4 step 10 continuous protection);
- `projection.base.load_deletion_state`, `queries.memory`, and `commands.belief` all match
  this table strictly by `target_type + target_token` (aligned with target ID text).
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Sequence
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from agent_memory.domain.errors import ValidationError
from agent_memory.infrastructure.db.models_core import Tombstone

#: Allowed target_type values (aligned with projection/query vocabulary; Design Spec §5.4)
TOMBSTONE_TARGET_TYPES = (
    "artifact",
    "segment",
    "observation",
    "claim",
    "claim_version",
    "evidence_link",
    "source",
    "pattern",
    "pattern_version",
    "procedure",
    "procedure_version",
    "context_package",
    "episode",
    "scope",
)


def target_token_of(target_id: str) -> str:
    """Return the irreversible target token (Design Spec §6.10): canonical opaque UUID string.

    This token is not a content hash and cannot be used to reconstruct or search plaintext;
    never derive it from content or filenames.
    """
    try:
        return str(uuid.UUID(str(target_id)))
    except ValueError as exc:
        raise ValidationError("invalid target id for tombstone") from exc


def write_tombstone(
    session: Session,
    *,
    scope_id: str,
    target_type: str,
    target_id: str,
    deletion_type: str,
    deleted_at: datetime,
    deletion_request_id: str,
    event_seq: int,
) -> Tombstone:
    """Write a Tombstone row (Design Spec §6.10) without body text, vectors, filenames, or content hashes.

    Idempotent: if a tombstone already exists for `(target_type, target_token)`, returns the
    existing row directly (safe for deletion resumption).
    """
    if target_type not in TOMBSTONE_TARGET_TYPES:
        raise ValidationError(
            "unknown tombstone target_type",
            context={"target_type": target_type, "allowed": list(TOMBSTONE_TARGET_TYPES)},
        )
    token = target_token_of(target_id)
    existing = session.execute(
        select(Tombstone).where(
            Tombstone.target_type == target_type, Tombstone.target_token == token
        )
    ).scalar_one_or_none()
    if existing is not None:
        return existing
    row = Tombstone(
        tombstone_id=uuid.uuid4(),  # Random identifier (Design Spec §6.10)
        scope_id=uuid.UUID(scope_id),
        target_type=target_type,
        target_token=token,
        deletion_type=deletion_type,
        deleted_at=deleted_at,
        deletion_request_id=uuid.UUID(deletion_request_id),
        event_seq=event_seq,
    )
    session.add(row)
    return row


def tombstone_lookup(
    session: Session, targets: Iterable[tuple[str, str]]
) -> dict[tuple[str, str], Tombstone]:
    """Batch-lookup tombstones by `(target_type, target_id)` for rebuild/restore guards (§15.4 step 10)."""
    pairs = [(t, target_token_of(i)) for t, i in targets]
    if not pairs:
        return {}
    tokens = sorted({token for _, token in pairs})
    rows = session.execute(select(Tombstone).where(Tombstone.target_token.in_(tokens))).scalars()
    found: dict[tuple[str, str], Tombstone] = {}
    for row in rows:
        found[(str(row.target_type), str(row.target_token))] = row
    return {
        (t, token): found[(t, token)] for t, token in pairs if (t, token) in found
    }


def tombstoned_tokens(session: Session, *, scope_id: str | None = None) -> set[str]:
    """Return all tombstoned tokens to keep deleted targets invisible on rebuild/restore (§15.4 step 10)."""
    stmt = select(Tombstone.target_token)
    if scope_id is not None:
        stmt = stmt.where(Tombstone.scope_id == uuid.UUID(scope_id))
    return set(session.execute(stmt).scalars())


def is_deleted(session: Session, *, target_type: str, target_id: str) -> bool:
    """Return whether a target has been deleted (a Tombstone implies deleted; Design Spec §6.10, §8.4)."""
    row = session.execute(
        select(Tombstone.tombstone_id).where(
            Tombstone.target_type == target_type,
            Tombstone.target_token == target_token_of(target_id),
        )
    ).first()
    return row is not None


def filter_deleted(
    session: Session, *, target_type: str, target_ids: Sequence[str]
) -> set[str]:
    """Filter and return deleted target IDs to skip during rebuild (Design Spec §9.2 Tombstone precedence)."""
    if not target_ids:
        return set()
    tokens = [target_token_of(i) for i in target_ids]
    rows = session.execute(
        select(Tombstone.target_token).where(
            Tombstone.target_type == target_type, Tombstone.target_token.in_(tokens)
        )
    ).scalars()
    return {str(r) for r in rows}


def tombstone_facts(row: Tombstone) -> dict[str, Any]:
    """Return minimal tombstone facts for reports without exposing plaintext (Design Spec §6.10)."""
    return {
        "tombstone_id": str(row.tombstone_id),
        "scope_id": str(row.scope_id),
        "target_type": str(row.target_type),
        "target_token": str(row.target_token),
        "deletion_type": str(row.deletion_type),
        "deleted_at": row.deleted_at.isoformat(),
        "deletion_request_id": str(row.deletion_request_id),
        "event_seq": int(row.event_seq),
    }


__all__ = [
    "TOMBSTONE_TARGET_TYPES",
    "filter_deleted",
    "is_deleted",
    "target_token_of",
    "tombstone_facts",
    "tombstone_lookup",
    "tombstoned_tokens",
    "write_tombstone",
]
