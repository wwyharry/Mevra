"""Historical as-of shadow built strictly via event replay (Design Spec §14.1; INV-004/015).

- Always constructed via event replay: given `knowledge_seq` and optional `world_as_of`,
  exports events with `event_seq <= knowledge_seq` and the objects visible at that point
  from canonical core, replaying them in event order into an empty shadow; only Artifacts
  and Segments referenced by those objects are exported;
- Verifies that future event count, future recorded object count, and future derivation
  count are all zero;
- **Copying the latest database and masking future rows via query filters is prohibited**
  (this module exposes only replay-based APIs);
- Applies world valid-time filtering and distinguishes no-hindsight replay from hindsight
  studies; candidate generation may only read data inside the shadow.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from agent_memory.domain.enums import ShadowMode
from agent_memory.domain.errors import InvariantViolationError
from agent_memory.evolution.shadow.manager import ShadowHandle, build_manifest
from agent_memory.evolution.shadow.manifest import SnapshotManifest

#: Canonical core schema (evolution/projection/evaluation tables are excluded from historical shadows)
CORE_SCHEMA = "core"

#: Tables subject to world valid-time filtering (`valid_range` column)
_WORLD_FILTERED_TABLES: frozenset[str] = frozenset({"claim_versions", "pattern_versions"})

#: Derived-object tables checked for zero future derivations (Design Spec §14.1)
_DERIVATION_TABLES: tuple[str, ...] = (
    "transformation_lineage",
    "pattern_supports",
    "belief_revisions",
)


@dataclass(slots=True)
class ReplayReport:
    """Replay verification report (Design Spec §14.1 checks; recorded with evaluation)."""

    knowledge_seq: int
    world_as_of: datetime | None
    events_replayed: int = 0
    objects_replayed: dict[str, int] = field(default_factory=dict)
    world_filtered_count: int = 0
    future_event_count: int = -1
    future_recorded_object_count: int = -1
    future_derivation_count: int = -1
    hindsight: bool = False
    validation_passed: bool = False

    def to_json(self) -> dict[str, Any]:
        return {
            "knowledge_seq": self.knowledge_seq,
            "world_as_of": self.world_as_of.isoformat() if self.world_as_of else None,
            "events_replayed": self.events_replayed,
            "objects_replayed": self.objects_replayed,
            "world_filtered_count": self.world_filtered_count,
            "future_event_count": self.future_event_count,
            "future_recorded_object_count": self.future_recorded_object_count,
            "future_derivation_count": self.future_derivation_count,
            "hindsight": self.hindsight,
            "validation_passed": self.validation_passed,
        }


def export_and_replay(
    handle: ShadowHandle,
    source_session: Session,
    *,
    knowledge_seq: int,
    world_as_of: datetime | None = None,
    hindsight: bool = False,
    candidate_hash: str = "",
    baseline_seq: int | None = None,
) -> tuple[SnapshotManifest, ReplayReport]:
    """Build a historical as-of shadow (§14.1): export -> ordered replay -> zero-future check.

    Returns `(SnapshotManifest, ReplayReport)`. `hindsight=True` denotes a hindsight study
    whose conclusions must never be presented as no-hindsight replay.
    """
    if knowledge_seq <= 0:
        raise InvariantViolationError("knowledge_seq must be positive")

    report = ReplayReport(
        knowledge_seq=knowledge_seq, world_as_of=world_as_of, hindsight=hindsight
    )
    tables = _core_tables()

    # ---- Export: events + objects visible at or before knowledge_seq ----
    events = list(
        source_session.execute(
            select(_domain_events_table())
            .where(_domain_events_table().c.event_seq <= knowledge_seq)
            .order_by(_domain_events_table().c.event_seq)
        ).mappings()
    )
    batches: dict[int, list[tuple[Any, dict[str, Any]]]] = {}
    for table in tables:
        key_col = _event_key(table)
        if key_col is None:
            continue
        rows = source_session.execute(
            select(table).where(table.c[key_col] <= knowledge_seq).order_by(table.c[key_col])
        ).mappings()
        for row in rows:
            data = dict(row)
            if _world_excluded(table, data, world_as_of=world_as_of, hindsight=hindsight):
                report.world_filtered_count += 1
                continue
            key = int(data[key_col])
            batches.setdefault(key, []).append((table, data))

    # ---- Replay: insert in event order into empty shadow (never copy latest DB + filter) ----
    shadow_conn = handle.connect()
    try:
        for key in sorted(batches):
            payload_by_table: dict[Any, list[dict[str, Any]]] = {}
            for table, data in batches[key]:
                payload_by_table.setdefault(table, []).append(data)
            for table in tables:
                for data in payload_by_table.get(table, []):
                    shadow_conn.execute(table.insert().values(**data))
                    name = table.name
                    report.objects_replayed[name] = report.objects_replayed.get(name, 0) + 1
        shadow_conn.commit()
    finally:
        shadow_conn.close()
    report.events_replayed = len(events)

    # ---- Verify: future events / recorded objects / derivations must all be zero (§14.1) ----
    report.future_event_count = _count(
        handle, _domain_events_table(), "event_seq", knowledge_seq
    )
    future_objects = 0
    for table in tables:
        key_col = _event_key(table)
        if key_col is None:
            continue
        future_objects += _count(handle, table, key_col, knowledge_seq)
    report.future_recorded_object_count = future_objects
    future_derivations = 0
    for name in _DERIVATION_TABLES:
        table = _table_by_name(tables, name)
        if table is not None:
            future_derivations += _count(handle, table, "event_seq", knowledge_seq)
    report.future_derivation_count = future_derivations
    report.validation_passed = (
        report.future_event_count == 0
        and report.future_recorded_object_count == 0
        and report.future_derivation_count == 0
    )
    if not report.validation_passed:
        raise InvariantViolationError(
            "historical shadow contains future information (Design Spec §14.1; INV-004/015)",
            context=report.to_json(),
        )

    knowledge_as_of = _knowledge_as_of(source_session, knowledge_seq)
    manifest = build_manifest(
        shadow_id=handle.shadow_id,
        mode=handle.mode,
        knowledge_seq=knowledge_seq,
        knowledge_as_of=knowledge_as_of,
        baseline_seq=baseline_seq if baseline_seq is not None else knowledge_seq,
        candidate_hash=candidate_hash,
        world_as_of=world_as_of,
        snapshot_mode="historical_replay",
        hindsight=hindsight,
    )
    return manifest, report


# --------------------------------------------------------------------------- #
# Internal helpers
# --------------------------------------------------------------------------- #
def _core_tables() -> list[Any]:
    """Return `core` schema tables in foreign-key topological order (parents before children)."""
    from agent_memory.infrastructure.db.base import Base

    tables = [t for t in Base.metadata.sorted_tables if t.schema == CORE_SCHEMA]
    return tables


def _domain_events_table() -> Any:
    from agent_memory.infrastructure.db.models_core import DomainEvent

    return DomainEvent.__table__


def _event_key(table: Any) -> str | None:
    """Return the table's event watermark column (`event_seq` or `created_event_seq`), or None."""
    names = {c.name for c in table.columns}
    if "event_seq" in names:
        return "event_seq"
    if "created_event_seq" in names:
        return "created_event_seq"
    return None


def _table_by_name(tables: list[Any], name: str) -> Any | None:
    for table in tables:
        if table.name == name:
            return table
    return None


def _world_excluded(
    table: Any, data: dict[str, Any], *, world_as_of: datetime | None, hindsight: bool
) -> bool:
    """Apply world valid-time filter (§14.1); hindsight studies skip filtering but mark hindsight=True."""
    if hindsight or world_as_of is None:
        return False
    if table.name not in _WORLD_FILTERED_TABLES:
        return False
    valid_range = data.get("valid_range")
    if valid_range is None:
        return False
    lower = getattr(valid_range, "lower", None)
    # Exclude objects not yet effective (valid_range lower bound after world_as_of) from no-hindsight shadow.
    return lower is not None and lower > world_as_of


def _count(handle: ShadowHandle, table: Any, key_col: str, knowledge_seq: int) -> int:
    from sqlalchemy import func

    conn = handle.connect()
    try:
        return int(
            conn.execute(
                select(func.count()).select_from(table).where(table.c[key_col] > knowledge_seq)
            ).scalar_one()
        )
    finally:
        conn.close()


def _knowledge_as_of(source_session: Session, knowledge_seq: int) -> datetime:
    table = _domain_events_table()
    rows = source_session.execute(
        select(table.c.recorded_at)
        .where(table.c.event_seq <= knowledge_seq)
        .order_by(table.c.event_seq.desc())
        .limit(1)
    ).first()
    if rows is None:
        raise InvariantViolationError("no events at or below knowledge_seq")
    return rows[0]


def validate_shadow_has_no_future(
    handle: ShadowHandle, *, knowledge_seq: int
) -> dict[str, int]:
    """Run zero-future leakage check (Design Spec §14.1; safe to invoke independently)."""
    tables = _core_tables()
    report = {
        "future_event_count": _count(handle, _domain_events_table(), "event_seq", knowledge_seq),
        "future_recorded_object_count": 0,
        "future_derivation_count": 0,
    }
    for table in tables:
        key_col = _event_key(table)
        if key_col is None:
            continue
        report["future_recorded_object_count"] += _count(
            handle, table, key_col, knowledge_seq
        )
    for name in _DERIVATION_TABLES:
        table = _table_by_name(tables, name)
        if table is not None:
            report["future_derivation_count"] += _count(
                handle, table, "event_seq", knowledge_seq
            )
    return report


def shadow_mode_of(handle: ShadowHandle) -> ShadowMode:
    return handle.mode


__all__ = [
    "CORE_SCHEMA",
    "ReplayReport",
    "export_and_replay",
    "validate_shadow_has_no_future",
]
