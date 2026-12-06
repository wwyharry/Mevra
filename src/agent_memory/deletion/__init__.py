"""Authorized deletion, retention policies, and management services (Design Spec §15.4–§15.6, §12.5,
§6.10, §18.4).

Module responsibilities:
- `selectors`: resolves deletion selectors into deterministic target manifests (Design Spec §15.4 steps
  1–2, persisting resolution watermarks);
- `propagation`: executes the 10-step deletion propagation protocol (Design Spec §15.4) via short
  resumable transactions with idempotent DeletionItem tracking;
- `redaction`: event ledger redaction (Design Spec §15.5); only the privileged deletion code path may
  UPDATE DomainEvent rows;
- `tombstones`: Tombstone writes and lookups (Design Spec §6.10) to prevent resurrection during
  projection rebuilds and backup restores;
- `retention`: retention policy enforcement (Design Spec §12.5) with batched deletion, audit exemptions,
  and `ops.retention_runs` logging;
- `handlers`: worker handler registration for RETENTION_SWEEP and DELETE_CONTENT (workers/registry contract).
"""

from agent_memory.deletion.propagation import execute_deletion
from agent_memory.deletion.retention import run_retention_sweep
from agent_memory.deletion.selectors import ResolvedDeletion, resolve_selector
from agent_memory.deletion.tombstones import tombstone_lookup, write_tombstone

__all__ = [
    "ResolvedDeletion",
    "execute_deletion",
    "resolve_selector",
    "run_retention_sweep",
    "tombstone_lookup",
    "write_tombstone",
]
