"""Event ledger redaction (Design Spec §15.5).

Normal events are immutable, but authorized deletion permits the **privileged
DeletionService** to replace the relevant `payload_json` with a versioned `redacted`
payload and clear the content hash (`payload_sha256`) that may no longer be retained.
Event sequence numbers, event types, minimal aggregate placeholders, and deletion
references are preserved to maintain ordering and failure auditability.

Replayer protocol (Design Spec §15.5, `REPLAY_GUIDANCE`): when encountering a redacted
event, do not attempt to recover content from other projections; keep targets invisible
according to Tombstones; rebuild surviving legal downstream objects strictly from
non-deleted independent sources; when surviving semantics cannot be determined, mark
`needs_review` instead of synthesizing replacement content.

Privilege boundary: normal application code and the Ledger Writer lack UPDATE privileges
on `DomainEvent` — the sole UPDATE to `core.domain_events` is encapsulated inside the
restricted `SECURITY DEFINER` function `core.redact_event_payload` from migration 0003.
This module is granted only EXECUTE and requires a `DeletionRedactionGrant` (issued
exclusively by `deletion.propagation` during authorized deletion).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import or_, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from agent_memory.domain.errors import InvariantViolationError, ValidationError
from agent_memory.infrastructure.db.models_core import DomainEvent

#: Redacted payload schema version (increment on format changes while preserving old parsers; §17.7)
REDACTED_PAYLOAD_VERSION = 1

#: Marker key for redacted payloads
REDACTED_MARKER = "redacted"

#: Replayer protocol guidance (Design Spec §15.5), persisted alongside redacted payloads
REPLAY_GUIDANCE: dict[str, str] = {
    "on_redacted": (
        "Do not attempt to recover plaintext from other projections; "
        "preserve event ordering and aggregate placeholder"
    ),
    "tombstone": (
        "Keep tombstoned targets invisible during both projection rebuilds "
        "and backup restores (Design Spec §6.10)"
    ),
    "survivor_semantics": (
        "Rebuild strictly from non-deleted independent sources; "
        "mark needs_review when surviving semantics are uncertain"
    ),
}

#: Structured reference keys in event payloads (exact match only; never scan body text)
_RESOURCE_KEYS = (
    "resource_id",
    "artifact_id",
    "segment_id",
    "observation_id",
    "claim_id",
    "claim_version_id",
    "evidence_link_id",
    "belief_revision_id",
    "source_id",
    "context_package_id",
)


#: Deletion events themselves carry only tombstone references and must never be overwritten (§9.2)
_DELETION_EVENT_TYPES = frozenset({"ArtifactDeleted", "ContentDeleted"})


@dataclass(frozen=True, slots=True)
class DeletionRedactionGrant:
    """Privileged redaction grant (Design Spec §15.5), issued only by deletion propagation.

    Normal application code and the Ledger Writer cannot construct this grant and thus
    cannot UPDATE DomainEvent rows.
    """

    deletion_request_id: str


def issue_grant(deletion_request_id: str) -> DeletionRedactionGrant:
    """Issue a redaction grant (called only by deletion.propagation during authorized deletion)."""
    if not deletion_request_id:
        raise ValidationError("deletion_request_id is required for redaction grant")
    return DeletionRedactionGrant(deletion_request_id=deletion_request_id)


def is_redacted(payload: Any) -> bool:
    """Return whether a payload is already redacted (used by replayers; Design Spec §15.5)."""
    return isinstance(payload, dict) and payload.get(REDACTED_MARKER) is True


def redacted_payload(
    *,
    deletion_request_id: str,
    tombstone_ids: Sequence[str] = (),
    resource_type: str | None = None,
    resource_id: str | None = None,
) -> dict[str, Any]:
    """Build a versioned redacted payload retaining minimal aggregate placeholder and deletion link
    (§15.5).
    """
    payload: dict[str, Any] = {
        REDACTED_MARKER: True,
        "redacted_version": REDACTED_PAYLOAD_VERSION,
        "deletion_request_id": deletion_request_id,
        "tombstone_ids": list(tombstone_ids),
        "replay": dict(REPLAY_GUIDANCE),
    }
    if resource_type is not None:
        payload["resource_type"] = resource_type
    if resource_id is not None:
        payload["resource_id"] = resource_id
    return payload


def find_event_seqs_for_targets(session: Session, target_ids: Sequence[str]) -> list[int]:
    """Locate event sequence numbers referencing target IDs via exact structured references.

    Matches `aggregate_id` and structured payload reference keys (`resource_id`, etc.) by
    exact equality (JSONB key lookup; body LIKE scans are prohibited).
    """
    ids = [uuid.UUID(str(i)) for i in target_ids]
    if not ids:
        return []
    id_texts = [str(i) for i in ids]
    conds = [DomainEvent.aggregate_id.in_(ids)]
    for key in _RESOURCE_KEYS:
        conds.append(DomainEvent.payload_json[key].astext.in_(id_texts))
    rows = session.execute(
        select(DomainEvent.event_seq).where(or_(*conds)).order_by(DomainEvent.event_seq)
    ).scalars()
    return [int(s) for s in rows]


def redact_events(
    session: Session,
    *,
    grant: DeletionRedactionGrant,
    event_seqs: Sequence[int],
    tombstone_ids: Sequence[str] = (),
) -> int:
    """Replace target event payloads with redacted payloads and clear content hashes (§15.5).

    - Preserves `event_seq`, `event_type`, aggregate placeholder, and deletion association;
    - Idempotent: already-redacted events are left untouched (retaining the first deletion link);
    - Executes UPDATE exclusively via the restricted SECURITY DEFINER function (§15.5).
    """
    if not isinstance(grant, DeletionRedactionGrant):
        raise InvariantViolationError(
            "redaction requires DeletionRedactionGrant (Design Spec §15.5 privileged path)"
        )
    seqs = sorted({int(s) for s in event_seqs})
    if not seqs:
        return 0
    rows = session.execute(
        select(DomainEvent.event_seq, DomainEvent.event_type, DomainEvent.payload_json).where(
            DomainEvent.event_seq.in_(seqs)
        )
    ).all()
    changed = 0
    for row in rows:
        if row.event_type in _DELETION_EVENT_TYPES:
            # Deletion directive events contain no body text; preserve target_token refs (§9.2).
            continue
        payload = dict(row.payload_json or {})
        if is_redacted(payload):
            continue  # Idempotent: keep the initial deletion association.
        new_payload = redacted_payload(
            deletion_request_id=grant.deletion_request_id,
            tombstone_ids=tombstone_ids,
            resource_type=payload.get("resource_type"),
            resource_id=payload.get("resource_id"),
        )
        _apply_redaction_function(session, event_seq=int(row.event_seq), payload=new_payload)
        changed += 1
    return changed


#: Restricted redaction function call (§15.5: runtime role has EXECUTE only, no direct table UPDATE)
_REDACTION_FUNCTION_SQL = text(
    "SELECT core.redact_event_payload("
    "CAST(:event_seq AS bigint), CAST(:payload_json AS jsonb),"
    " CAST(:payload_sha256 AS text))"
)

#: SQLSTATE codes for missing function/table (42883 undefined_function, 42P01 undefined_table)
_REDACTION_FUNCTION_MISSING_SQLSTATES = frozenset({"42883", "42P01"})


def _apply_redaction_function(
    session: Session, *, event_seq: int, payload: dict[str, Any]
) -> None:
    """Apply redaction via the restricted SECURITY DEFINER function (§15.5); fail explicitly if missing."""
    try:
        session.execute(
            _REDACTION_FUNCTION_SQL,
            {
                "event_seq": event_seq,
                "payload_json": json.dumps(payload, ensure_ascii=False, sort_keys=True),
                "payload_sha256": None,
            },
        )
    except DBAPIError as exc:
        sqlstate = getattr(getattr(exc, "orig", None), "sqlstate", None)
        if sqlstate in _REDACTION_FUNCTION_MISSING_SQLSTATES:
            raise InvariantViolationError(
                "redaction function core.redact_event_payload is unavailable "
                "(Design Spec §15.5: do not relax table privileges)",
                context={"event_seq": event_seq, "sqlstate": sqlstate},
            ) from exc
        raise


def redaction_facts(session: Session, *, event_seq: int) -> dict[str, Any]:
    """Return minimal redaction status facts for verification channels without exposing body text."""
    row = session.execute(
        select(DomainEvent.event_seq, DomainEvent.payload_json).where(
            DomainEvent.event_seq == event_seq
        )
    ).first()
    if row is None:
        return {"event_seq": event_seq, "present": False}
    payload = dict(row.payload_json or {})
    return {
        "event_seq": event_seq,
        "present": True,
        "redacted": is_redacted(payload),
        "redacted_version": payload.get("redacted_version"),
        "deletion_request_id": payload.get("deletion_request_id"),
    }


__all__ = [
    "DeletionRedactionGrant",
    "REDACTED_MARKER",
    "REDACTED_PAYLOAD_VERSION",
    "REPLAY_GUIDANCE",
    "find_event_seqs_for_targets",
    "is_redacted",
    "issue_grant",
    "redact_events",
    "redacted_payload",
    "redaction_facts",
]
