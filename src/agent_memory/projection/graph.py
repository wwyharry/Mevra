"""GraphEdge projection (Design Spec §6.12, §6.15-10, §9.2).

Covers at least 8 edge types (§6.12): derived_from / supports / refutes / depends_on /
revision_of / specializes / generalizes / used_in. Derivation rules are deterministic
(rebuilding from the same events and rules produces identical edges, INV-008):

- EvidenceLinkAdded: claim_version --derived_from--> segment (provenance), plus
  supports / refutes / depends_on(contextualizes) according to polarity;
- ClaimVersionAppended (with based_on_version_id): claim_version --revision_of--> predecessor;
- EvolutionCommitted (operator=specialize/generalize): specializes / generalizes;
- PatternVersionAppended / ProcedureVersionAppended (with claim_version_ids):
  claim_version --used_in--> pattern/procedure version.

Recursive queries must enforce depth, node, and scope bounds (§6.15-10): this module's
API enforces all three bounds, raising on excess rather than returning unbounded closures
(§9.4 degradation also bounds recursion depth).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import cast, delete, literal, select, text
from sqlalchemy.dialects.postgresql import TSTZRANGE
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from agent_memory.domain.errors import ValidationError
from agent_memory.domain.ports import StagingStore
from agent_memory.infrastructure.db.models_projection import GraphEdge
from agent_memory.projection.base import (
    ApplyResult,
    BaseProjector,
    CheckResult,
    DeletionRef,
    EventRecord,
    PreparedBatch,
    PreparedItem,
    ProjectionIdentity,
    ValidationReport,
    canonical_json,
    event_resource,
    load_deletion_state,
    payload_input_hash,
    stable_uuid,
    stage_or_reuse,
)

#: Projection name
PROJECTION_NAME = "graph_edges"

#: Minimum supported event schema version
MIN_EVENT_SCHEMA_VERSION = 1

#: Edge-type vocabulary required by Design Spec §6.12 (open TEXT column; closed derivation set)
EDGE_TYPES: frozenset[str] = frozenset(
    {
        "derived_from",
        "supports",
        "refutes",
        "depends_on",
        "revision_of",
        "specializes",
        "generalizes",
        "used_in",
    }
)

#: Consumed event types
_GRAPH_EVENTS = frozenset(
    {
        "EvidenceLinkAdded",
        "ClaimVersionAppended",
        "EvolutionCommitted",
        "PatternVersionAppended",
        "ProcedureVersionAppended",
    }
)
_DELETE_EVENTS = frozenset({"ArtifactDeleted", "ContentDeleted"})

#: Hard ceilings for recursive queries (§6.15-10; §9.4 degradation also limits depth)
MAX_RECURSION_DEPTH = 5
MAX_RECURSION_NODES = 10_000

#: Deterministic mapping from evidence polarity to graph edge type
_POLARITY_EDGE = {
    "supports": "supports",
    "refutes": "refutes",
    "contextualizes": "depends_on",
}


class GraphEdgeProjector(BaseProjector):
    """GraphEdge projector."""

    def __init__(
        self,
        *,
        staging: StagingStore,
        projection_version: str,
        projection_name: str = PROJECTION_NAME,
    ) -> None:
        self._staging = staging
        self._version = projection_version
        self._name = projection_name

    # ------------------------------------------------------------------ #
    # Design Spec §9.1 interface
    # ------------------------------------------------------------------ #
    def identity(self) -> ProjectionIdentity:
        return ProjectionIdentity(
            projection_name=self._name,
            algorithm_identity=f"graph:ruleset=edges-v1:types={len(EDGE_TYPES)}",
            min_event_schema_version=MIN_EVENT_SCHEMA_VERSION,
            projection_version=self._version,
        )

    def supports(self, event: EventRecord) -> bool:
        return event.event_type in _GRAPH_EVENTS or event.event_type in _DELETE_EVENTS

    def read_inputs(self, session: Session, events: Sequence[EventRecord]) -> Mapping[str, Any]:
        """Transaction A: load evidence links, claim version predecessors, and deletion state."""
        evidence: list[dict[str, Any]] = []
        claim_versions: dict[str, dict[str, Any]] = {}
        for event in events:
            ref = event_resource(event)
            if ref is None:
                continue
            resource_type, resource_id = ref
            if resource_type == "evidence_link":
                row = session.execute(
                    text(
                        "SELECT el.evidence_link_id::text AS evidence_link_id, "
                        "el.claim_version_id::text AS claim_version_id, "
                        "el.segment_id::text AS segment_id, el.polarity AS polarity, "
                        "el.scope_id::text AS scope_id, el.event_seq AS event_seq "
                        "FROM core.evidence_links el WHERE el.evidence_link_id = :rid"
                    ),
                    {"rid": resource_id},
                ).mappings().first()
                if row is not None:
                    evidence.append(dict(row))
            elif resource_type == "claim_version":
                vid = str(resource_id)
                if vid not in claim_versions:
                    row = session.execute(
                        text(
                            "SELECT cv.claim_version_id::text AS claim_version_id, "
                            "cv.claim_id::text AS claim_id, "
                            "cv.based_on_version_id::text AS based_on_version_id, "
                            "cv.scope_id::text AS scope_id, cv.event_seq AS event_seq "
                            "FROM core.claim_versions cv WHERE cv.claim_version_id = :rid"
                        ),
                        {"rid": resource_id},
                    ).mappings().first()
                    if row is not None:
                        claim_versions[vid] = dict(row)
        deletions, deleted_ids = load_deletion_state(session, events)
        return {
            "evidence": evidence,
            "claim_versions": claim_versions,
            "deletions": deletions,
            "deleted_ids": deleted_ids,
        }

    def prepare(self, events: Sequence[EventRecord], inputs: Mapping[str, Any]) -> PreparedBatch:
        """Out-of-tx compute: deterministic edge derivation (no model calls) -> staging."""
        identity = self.identity()
        deleted_ids: set[str] = set(inputs.get("deleted_ids", ()))
        evidence = {e["evidence_link_id"]: e for e in inputs.get("evidence", ())}
        claim_versions = dict(inputs.get("claim_versions", {}))
        items: list[PreparedItem] = []
        computed = reused = 0
        for event in events:
            edges = self._derive_edges(event, evidence, claim_versions)
            for edge in edges:
                # Tombstones supersede earlier content in the same batch (§9.2)
                if edge["from_id"] in deleted_ids or edge["to_id"] in deleted_ids:
                    continue
                watermark = int(edge["source_event_seq"])
                input_hash = payload_input_hash(
                    edge["from_type"], edge["from_id"], edge["edge_type"],
                    edge["to_type"], edge["to_id"], watermark,
                )
                key = (
                    f"projection/{self._name}/{self._version}/edge/"
                    f"{edge['from_type']}/{edge['from_id']}/{edge['edge_type']}/"
                    f"{edge['to_type']}/{edge['to_id']}/{watermark}"
                )
                if stage_or_reuse(
                    self._staging,
                    key=key,
                    payload=canonical_json(edge),
                    watermark=watermark,
                    input_hash=input_hash,
                    algorithm_identity=identity.algorithm_identity,
                ):
                    computed += 1
                else:
                    reused += 1
                items.append(
                    PreparedItem(
                        staging_key=key,
                        input_hash=input_hash,
                        watermark=watermark,
                        kind="edge",
                        ref=f"{edge['from_type']}:{edge['from_id']}",
                    )
                )
        return PreparedBatch(
            identity=identity,
            watermark=max((i.watermark for i in items), default=0),
            items=tuple(items),
            deletions=tuple(inputs.get("deletions", ())),
            staging_computed=computed,
            staging_reused=reused,
        )

    def apply(self, session: Session, batch: PreparedBatch) -> ApplyResult:
        """Transaction B: deletions first, then idempotent graph_edges writes (deduped by
        endpoints/type/seq/version).
        """
        rows_deleted = 0
        for ref in batch.deletions:
            rows_deleted += self._delete_target(session, ref)
        rows_written = 0
        table = GraphEdge.__table__
        for item in batch.items:
            entry = self._staging.get(item.staging_key)
            if entry is None:
                continue
            edge = json.loads(entry.payload.decode("utf-8"))
            if edge["edge_type"] not in EDGE_TYPES:
                raise ValidationError(
                    "unknown graph edge type (Design Spec §6.12 edge vocabulary)",
                    context={"edge_type": edge["edge_type"]},
                )
            edge_id = stable_uuid(
                "edge",
                self._version,
                edge["from_type"],
                edge["from_id"],
                edge["edge_type"],
                edge["to_type"],
                edge["to_id"],
                int(edge["source_event_seq"]),
            )
            stmt = pg_insert(table).values(
                projection_version=self._version,
                graph_edge_id=edge_id,
                scope_id=uuid.UUID(edge["scope_id"]),
                from_type=edge["from_type"],
                from_id=uuid.UUID(edge["from_id"]),
                edge_type=edge["edge_type"],
                to_type=edge["to_type"],
                to_id=uuid.UUID(edge["to_id"]),
                source_event_seq=int(edge["source_event_seq"]),
                valid_range=cast(literal("(,)"), TSTZRANGE),
                last_event_seq=int(edge["source_event_seq"]),
            )
            stmt = stmt.on_conflict_do_nothing(
                index_elements=["projection_version", "graph_edge_id"]
            )
            rows = session.execute(stmt.returning(table.c.graph_edge_id)).all()
            rows_written += len(rows)
        return ApplyResult(rows_written=rows_written, rows_deleted=rows_deleted)

    def validate(self, session: Session) -> ValidationReport:
        """Projection validation: edge-type vocabulary, tombstone non-resurrection, row count."""
        rows = (
            session.execute(
                select(GraphEdge).where(GraphEdge.projection_version == self._version)
            )
            .scalars()
            .all()
        )
        bad_types = sorted({r.edge_type for r in rows} - EDGE_TYPES)
        revived = session.execute(
            text(
                "SELECT count(*) FROM projection.graph_edges g "
                "JOIN core.tombstones t ON t.target_token IN (g.from_id::text, g.to_id::text) "
                "WHERE g.projection_version = :v"
            ),
            {"v": self._version},
        ).scalar_one()
        return ValidationReport(
            checks=(
                CheckResult(
                    name="edge_type_vocabulary",
                    passed=not bad_types,
                    detail={"unexpected": bad_types},
                ),
                CheckResult(
                    name="tombstone_not_resurrected",
                    passed=int(revived) == 0,
                    detail={"revived": int(revived)},
                ),
                CheckResult(name="object_count", passed=True, detail={"rows": len(rows)}),
            )
        )

    # ------------------------------------------------------------------ #
    # Recursive query (Design Spec §6.15-10: enforce depth, node, and scope bounds)
    # ------------------------------------------------------------------ #
    def neighbors(
        self,
        session: Session,
        *,
        from_type: str,
        from_id: uuid.UUID,
        scope_id: uuid.UUID,
        max_depth: int = 2,
        max_nodes: int = 200,
    ) -> Sequence[Mapping[str, Any]]:
        """Depth-, node-, and scope-bounded recursive neighbor query (raises if bounds are exceeded)."""
        if max_depth < 1 or max_depth > MAX_RECURSION_DEPTH:
            raise ValidationError(
                "graph recursion depth out of bounds (Design Spec §6.15-10)",
                context={"max_depth": max_depth, "limit": MAX_RECURSION_DEPTH},
            )
        if max_nodes < 1 or max_nodes > MAX_RECURSION_NODES:
            raise ValidationError(
                "graph recursion node budget out of bounds (Design Spec §6.15-10)",
                context={"max_nodes": max_nodes, "limit": MAX_RECURSION_NODES},
            )
        rows = session.execute(
            text(
                """
                WITH RECURSIVE walk AS (
                    SELECT from_type, from_id::text AS from_id, edge_type,
                           to_type, to_id::text AS to_id, 1 AS depth
                    FROM projection.graph_edges
                    WHERE projection_version = :v AND scope_id = :scope
                      AND from_type = :ft AND from_id = :fid
                    UNION ALL
                    SELECT e.from_type, e.from_id::text, e.edge_type,
                           e.to_type, e.to_id::text, w.depth + 1
                    FROM walk w
                    JOIN projection.graph_edges e
                      ON e.projection_version = :v AND e.scope_id = :scope
                     AND e.from_type = w.to_type AND e.from_id::text = w.to_id
                    WHERE w.depth < :max_depth
                )
                SELECT from_type, from_id, edge_type, to_type, to_id, depth
                FROM walk LIMIT :max_nodes
                """
            ),
            {
                "v": self._version,
                "scope": scope_id,
                "ft": from_type,
                "fid": from_id,
                "max_depth": max_depth,
                "max_nodes": max_nodes,
            },
        ).mappings().all()
        return [dict(row) for row in rows]

    # ------------------------------------------------------------------ #
    # Edge derivation (deterministic rules; INV-008 rebuild consistency)
    # ------------------------------------------------------------------ #
    def _derive_edges(
        self,
        event: EventRecord,
        evidence: Mapping[str, Mapping[str, Any]],
        claim_versions: Mapping[str, Mapping[str, Any]],
    ) -> list[dict[str, Any]]:
        edges: list[dict[str, Any]] = []
        ref = event_resource(event)
        if ref is None:
            return edges
        resource_type, resource_id = ref
        seq = event.event_seq
        scope = str(event.scope_id)

        if event.event_type == "EvidenceLinkAdded" and resource_type == "evidence_link":
            link = evidence.get(str(resource_id))
            if link is None:
                return edges
            cv, seg = link["claim_version_id"], link["segment_id"]
            edges.append(
                _edge(scope, "claim_version", cv, "derived_from", "artifact_segment", seg, seq)
            )
            edge_type = _POLARITY_EDGE.get(str(link["polarity"]))
            if edge_type is not None:
                edges.append(
                    _edge(scope, "claim_version", cv, edge_type, "artifact_segment", seg, seq)
                )
            return edges

        if event.event_type == "ClaimVersionAppended" and resource_type == "claim_version":
            cv = claim_versions.get(str(resource_id))
            if cv is not None and cv.get("based_on_version_id"):
                edges.append(
                    _edge(
                        scope,
                        "claim_version",
                        cv["claim_version_id"],
                        "revision_of",
                        "claim_version",
                        cv["based_on_version_id"],
                        seq,
                    )
                )
            operator = event.payload.get("operator")
            if operator in ("specialize", "generalize") and cv is not None:
                base = cv.get("based_on_version_id")
                if base:
                    edges.append(
                        _edge(
                            scope,
                            "claim_version",
                            cv["claim_version_id"],
                            f"{operator}s" if operator == "specialize" else "generalizes",
                            "claim_version",
                            base,
                            seq,
                        )
                    )
            return edges

        if event.event_type == "EvolutionCommitted" and resource_type == "claim_version":
            operator = event.payload.get("operator")
            base = event.payload.get("based_on_version_id")
            if operator == "specialize" and base:
                edges.append(
                    _edge(scope, "claim_version", str(resource_id), "specializes",
                          "claim_version", str(base), seq)
                )
            elif operator == "generalize" and base:
                edges.append(
                    _edge(scope, "claim_version", str(resource_id), "generalizes",
                          "claim_version", str(base), seq)
                )
            return edges

        if event.event_type in ("PatternVersionAppended", "ProcedureVersionAppended"):
            is_pattern = event.event_type == "PatternVersionAppended"
            target_type = "pattern_version" if is_pattern else "procedure_version"
            for cv_id in event.payload.get("claim_version_ids", []) or []:
                edges.append(
                    _edge(scope, "claim_version", str(cv_id), "used_in", target_type,
                          str(resource_id), seq)
                )
            return edges

        return edges

    def _delete_target(self, session: Session, ref: DeletionRef) -> int:
        try:
            token_uuid = uuid.UUID(ref.target_token)
        except ValueError:
            return 0
        result = session.execute(
            delete(GraphEdge).where(
                GraphEdge.projection_version == self._version,
                (GraphEdge.from_id == token_uuid) | (GraphEdge.to_id == token_uuid),
            )
        )
        return int(result.rowcount or 0)

    def delete_version_rows(self, session: Session, version: str) -> int:
        result = session.execute(
            delete(GraphEdge).where(GraphEdge.projection_version == version)
        )
        return int(result.rowcount or 0)


def _edge(
    scope_id: str,
    from_type: str,
    from_id: str,
    edge_type: str,
    to_type: str,
    to_id: str,
    source_event_seq: int,
) -> dict[str, Any]:
    return {
        "scope_id": scope_id,
        "from_type": from_type,
        "from_id": from_id,
        "edge_type": edge_type,
        "to_type": to_type,
        "to_id": to_id,
        "source_event_seq": source_event_seq,
    }


__all__ = [
    "EDGE_TYPES",
    "MAX_RECURSION_DEPTH",
    "MAX_RECURSION_NODES",
    "MIN_EVENT_SCHEMA_VERSION",
    "PROJECTION_NAME",
    "GraphEdgeProjector",
]
