"""Restricted redaction function (Design Spec §15.5 privilege boundary): core.redact_event_payload.

Normal events are immutable, but authorized deletion allows the privileged DeletionService to replace
an event's `payload_json` with a versioned `redacted` payload and clear its body hash. Design Spec
§15.5 requires that regular application roles and the Ledger Writer hold no UPDATE privilege on
DomainEvent, so the sole UPDATE path is encapsulated in a SECURITY DEFINER restricted function:

- The function owner is the migration account (which holds UPDATE privilege on core.domain_events).
- Runtime roles are granted EXECUTE only (see `cli.commands_db._grant_runtime_privileges`).
- If the function is unavailable, the deletion path fails explicitly without relaxing table privileges.

Revision ID: 0003
Revises: 0002
Create Date: 2026-11-29
"""

from __future__ import annotations

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

#: Redaction function signature (shared by GRANT EXECUTE and to_regprocedure)
_SIGNATURE = "core.redact_event_payload(bigint, jsonb, text)"

_CREATE_FUNCTION = """
CREATE OR REPLACE FUNCTION core.redact_event_payload(
    p_event_seq bigint,
    p_payload_json jsonb,
    p_payload_sha256 text
) RETURNS integer
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, core
AS $redact$
DECLARE
    v_updated integer;
BEGIN
    UPDATE core.domain_events
       SET payload_json = p_payload_json,
           payload_sha256 = NULLIF(p_payload_sha256, '')::char(64)
     WHERE event_seq = p_event_seq;
    GET DIAGNOSTICS v_updated = ROW_COUNT;
    RETURN v_updated;
END;
$redact$;
"""


def upgrade() -> None:
    # Design Spec §15.5: funnel the sole UPDATE path on core.domain_events through a restricted function
    op.execute(_CREATE_FUNCTION)
    # Revoke PUBLIC execution by default; `db init` grants EXECUTE only to the runtime role
    op.execute(f"REVOKE ALL ON FUNCTION {_SIGNATURE} FROM PUBLIC;")


def downgrade() -> None:
    op.execute(f"DROP FUNCTION IF EXISTS {_SIGNATURE};")
