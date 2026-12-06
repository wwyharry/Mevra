"""Parallel candidate recall channels (Design Spec §10.2 Stage 3, §10.3, §10.6, §10.7).

Three channels:
- Lexical channel: GIN query over `projection.search_documents` using `JiebaLexicalEngine`
  with matching tokenizer version and `to_tsquery('simple')`; mixing write/query tokenizer
  versions is forbidden (§10.3), so queries filter strictly on `tokenizer_version`;
- Vector channel: pgvector cosine distance over `projection.embeddings`; rows with
  mismatched algorithm-identity 4-tuples are never mixed (§6.15-6); when no approximate
  index exists, falls back to exact scan with an explicit degradation marker (§10.6);
- Canonical exact channel: exact matching of quoted phrases, identifiers, and numeric
  terms against `core.claim_versions` (direct canonical read bounded by knowledge watermark).

Every candidate records channel, score, rank, and algorithm version (§10.2 Stage 3).
Channels execute concurrently via `ThreadPoolExecutor` (each with its own short read
transaction) and merge deterministically regardless of thread completion order.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.domain.ports import LexicalEngine
from agent_memory.infrastructure.adapters.lexical_engine import build_tsquery
from agent_memory.infrastructure.db.models_core import ClaimVersion
from agent_memory.infrastructure.db.models_projection import Embedding, SearchDocument

#: Channel identifiers (used in algorithm version and Trace)
CHANNEL_LEXICAL = "lexical"
CHANNEL_VECTOR = "vector"
CHANNEL_CANONICAL = "canonical"

#: Lexical tsvector text config fixed to `simple` (§10.3: `english` is forbidden)
_REGCONFIG = "simple"

#: Approximate vector index methods in pgvector; absent -> exact scan with degradation marker
_APPROX_INDEX_METHODS = ("hnsw", "ivfflat")

#: Query term join operator: OR (recall-first, with ts_rank_cd weighting co-occurrence).
#: AND yields overly low recall on multi-term Chinese queries (any missing interrogative
#: causes zero hits, verified in §19.5 benchmark); tokenization and escaping still use the
#: same-version tokenizer with `to_tsquery('simple')` (§10.3).
QUERY_JOIN_OP = "|"


@dataclass(frozen=True, slots=True)
class ChannelCandidate:
    """Single channel candidate (§10.2 Stage 3: channel, score, rank, and algorithm_version are required)."""

    channel: str
    target_type: str
    target_id: str
    target_version_id: str | None
    scope_id: str
    score: float
    rank: int
    algorithm_version: str
    content_hash: str | None = None
    source_segment_id: str | None = None
    last_event_seq: int = 0
    extra: Mapping[str, Any] = field(default_factory=dict)

    def candidate_key(self) -> tuple[str, str]:
        """Fusion key (§10.7: `(target_type, target_version_id)`, falling back to `target_id`)."""
        return (self.target_type, self.target_version_id or self.target_id)


@dataclass(frozen=True, slots=True)
class ChannelResult:
    """Single-channel recall output: candidates, algorithm version, and degradation markers."""

    channel: str
    algorithm_version: str
    candidates: tuple[ChannelCandidate, ...]
    degraded: bool = False
    degradation_markers: tuple[str, ...] = ()
    error: str | None = None

    def to_trace_json(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "algorithm_version": self.algorithm_version,
            "candidate_count": len(self.candidates),
            "degraded": self.degraded,
            "degradation_markers": list(self.degradation_markers),
            "error": self.error,
            "candidates": [
                {
                    "target_type": c.target_type,
                    "target_id": c.target_id,
                    "target_version_id": c.target_version_id,
                    "score": c.score,
                    "rank": c.rank,
                }
                for c in self.candidates
            ],
        }


def _limit(limit: int) -> int:
    return max(1, int(limit))


class LexicalChannel:
    """Lexical channel (Design Spec §10.3): same-version tokenization + `to_tsquery('simple')` + `ts_rank_cd`.

    - Never mixes mismatched tokenizer versions: WHERE filters on equal `tokenizer_version`;
    - Pushes scope, availability, and temporal filters into the indexed query (§10.7);
    - Uses `ts_rank_cd`, not BM25 (§10.3 honest naming).
    """

    def __init__(
        self,
        session_factory: sessionmaker[Session],
        lexical: LexicalEngine,
        *,
        projection_version: str,
    ) -> None:
        self._factory = session_factory
        self._lexical = lexical
        self._projection_version = projection_version

    @property
    def algorithm_version(self) -> str:
        return self._lexical.algorithm_identity().render()

    def build_query_tsquery(self, query: str) -> str:
        """Build query-side tsquery (§10.3): same-version tokenization, escaping, and OR join.

        Reuses `lexical_engine.build_tsquery` to escape each lexeme individually before joining.
        """
        lexemes = [
            part
            for part in (build_tsquery([tok]) for tok in self._lexical.tokenize(query))
            if part
        ]
        return f" {QUERY_JOIN_OP} ".join(lexemes)

    def run(
        self,
        *,
        query: str,
        scope_id: str,
        target_seq: int,
        limit: int,
        world_as_of: datetime | None = None,
    ) -> ChannelResult:
        algorithm_version = self.algorithm_version
        tsquery = self.build_query_tsquery(query)
        if not tsquery:
            return ChannelResult(
                channel=CHANNEL_LEXICAL,
                algorithm_version=algorithm_version,
                candidates=(),
            )
        tsq = func.to_tsquery(_REGCONFIG, tsquery)
        match = SearchDocument.lexical_vector.op("@@")(tsq)
        rank = func.ts_rank_cd(SearchDocument.lexical_vector, tsq)
        stmt = (
            select(
                SearchDocument.search_document_id,
                SearchDocument.target_type,
                SearchDocument.target_id,
                SearchDocument.target_version_id,
                SearchDocument.scope_id,
                SearchDocument.source_segment_id,
                SearchDocument.last_event_seq,
                rank.label("score"),
            )
            .where(
                SearchDocument.projection_version == self._projection_version,
                SearchDocument.scope_id == scope_id,
                SearchDocument.availability_status == "active",
                # Never mix mismatched tokenizer versions (§10.3)
                SearchDocument.tokenizer_version == self._lexical.tokenizer_version(),
                # Knowledge watermark cutoff (§7.5 consistent replay)
                SearchDocument.last_event_seq <= target_seq,
                match,
            )
            .order_by(rank.desc(), SearchDocument.search_document_id)
            .limit(_limit(limit))
        )
        if world_as_of is not None:
            stmt = stmt.where(SearchDocument.valid_range.op("@>")(world_as_of))
        with self._factory() as session:
            rows = session.execute(stmt).mappings().all()
        candidates = tuple(
            ChannelCandidate(
                channel=CHANNEL_LEXICAL,
                target_type=str(row["target_type"]),
                target_id=str(row["target_id"]),
                target_version_id=(
                    str(row["target_version_id"]) if row["target_version_id"] else None
                ),
                scope_id=str(row["scope_id"]),
                score=float(row["score"]),
                rank=idx + 1,
                algorithm_version=algorithm_version,
                content_hash=None,
                source_segment_id=(
                    str(row["source_segment_id"]) if row["source_segment_id"] else None
                ),
                last_event_seq=int(row["last_event_seq"]),
            )
            for idx, row in enumerate(rows)
        )
        return ChannelResult(
            channel=CHANNEL_LEXICAL,
            algorithm_version=algorithm_version,
            candidates=candidates,
        )


class VectorChannel:
    """Vector channel (Design Spec §10.6): pgvector cosine; no cross-model mixing; explicit exact-scan
    degradation.

    The query embedding must be computed outside any DB transaction by the caller (INV-016).
    """

    def __init__(
        self,
        session_factory: sessionmaker[Session],
        *,
        projection_version: str,
        identity: str,
        embedding_model: str,
        model_revision: str,
        dimensions: int,
        normalization_version: str,
    ) -> None:
        self._factory = session_factory
        self._projection_version = projection_version
        self._identity = identity
        self._embedding_model = embedding_model
        self._model_revision = model_revision
        self._dimensions = dimensions
        self._normalization_version = normalization_version

    @property
    def algorithm_version(self) -> str:
        return self._identity

    def has_approx_index(self) -> bool:
        """Check whether an approximate vector index exists (§10.6: exact scan must be tagged degraded)."""
        with self._factory() as session:
            count = session.execute(
                text(
                    "SELECT count(*) FROM pg_indexes WHERE schemaname = 'projection' "
                    "AND tablename = 'embeddings' AND indexdef ~* :pat"
                ),
                {"pat": "USING (hnsw|ivfflat)"},
            ).scalar_one()
        return int(count) > 0

    def run(
        self,
        *,
        query_vector: Sequence[float] | None,
        scope_id: str,
        target_seq: int,
        limit: int,
        world_as_of: datetime | None = None,
    ) -> ChannelResult:
        identity = self._identity
        if query_vector is None:
            return ChannelResult(
                channel=CHANNEL_VECTOR,
                algorithm_version=identity,
                candidates=(),
                degraded=True,
                degradation_markers=("vector_unavailable:no_query_embedding",),
                error="query embedding unavailable",
            )
        markers: list[str] = []
        if not self.has_approx_index():
            markers.append("vector_exact_scan")  # §10.6: tag exact-scan degradation explicitly
        distance = Embedding.vector.cosine_distance(list(query_vector))
        stmt = (
            select(
                Embedding.embedding_id,
                Embedding.target_type,
                Embedding.target_id,
                Embedding.target_version_id,
                Embedding.scope_id,
                Embedding.content_hash,
                Embedding.source_segment_id,
                Embedding.last_event_seq,
                distance.label("distance"),
            )
            .where(
                Embedding.projection_version == self._projection_version,
                Embedding.scope_id == scope_id,
                # Algorithm identity 4-tuple: never mix vectors across model versions (§6.15-6)
                Embedding.embedding_model == self._embedding_model,
                Embedding.model_revision == self._model_revision,
                Embedding.dimensions == self._dimensions,
                Embedding.normalization_version == self._normalization_version,
                Embedding.last_event_seq <= target_seq,
            )
            .order_by(distance.asc(), Embedding.embedding_id)
            .limit(_limit(limit))
        )
        # Embedding rows lack valid_range; world_as_of filtering is enforced in canonical check (Stage 4)
        _ = world_as_of
        with self._factory() as session:
            rows = session.execute(stmt).mappings().all()
        candidates = tuple(
            ChannelCandidate(
                channel=CHANNEL_VECTOR,
                target_type=str(row["target_type"]),
                target_id=str(row["target_id"]),
                target_version_id=(
                    str(row["target_version_id"]) if row["target_version_id"] else None
                ),
                scope_id=str(row["scope_id"]),
                score=1.0 - float(row["distance"]),
                rank=idx + 1,
                algorithm_version=identity,
                content_hash=row["content_hash"],
                source_segment_id=(
                    str(row["source_segment_id"]) if row["source_segment_id"] else None
                ),
                last_event_seq=int(row["last_event_seq"]),
            )
            for idx, row in enumerate(rows)
        )
        return ChannelResult(
            channel=CHANNEL_VECTOR,
            algorithm_version=identity,
            candidates=candidates,
            degraded=bool(markers),
            degradation_markers=tuple(markers),
        )


class CanonicalExactChannel:
    """Canonical exact-match channel: locates identifiers, numbers, and quoted phrases in
    `core.claim_versions`.

    Bounded by scope and knowledge watermark; score equals matched term count with
    deterministic tie-breaking (hits desc, event_seq desc, claim_version_id asc).
    """

    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self._factory = session_factory

    @property
    def algorithm_version(self) -> str:
        return "canonical-exact:ilike:terms-v1"

    def run(
        self,
        *,
        exact_terms: Sequence[str],
        scope_id: str,
        target_seq: int,
        limit: int,
        world_as_of: datetime | None = None,
    ) -> ChannelResult:
        algorithm_version = self.algorithm_version
        if not exact_terms:
            return ChannelResult(
                channel=CHANNEL_CANONICAL,
                algorithm_version=algorithm_version,
                candidates=(),
            )
        stmt = (
            select(
                ClaimVersion.claim_version_id,
                ClaimVersion.claim_id,
                ClaimVersion.scope_id,
                ClaimVersion.content_hash,
                ClaimVersion.event_seq,
                ClaimVersion.content_text,
            )
            .where(
                ClaimVersion.scope_id == scope_id,
                ClaimVersion.event_seq <= target_seq,
            )
            .order_by(ClaimVersion.event_seq.desc(), ClaimVersion.claim_version_id)
            .limit(2000)  # Scan cap before scoring by exact-term hits and truncating
        )
        if world_as_of is not None:
            stmt = stmt.where(ClaimVersion.valid_range.op("@>")(world_as_of))
        with self._factory() as session:
            rows = session.execute(stmt).mappings().all()
        scored: list[tuple[int, Mapping[str, Any]]] = []
        for row in rows:
            text = str(row["content_text"]).lower()
            hits = sum(1 for term in exact_terms if term.lower() in text)
            if hits > 0:
                scored.append((hits, row))
        scored.sort(
            key=lambda pair: (
                -pair[0],
                -int(pair[1]["event_seq"]),
                str(pair[1]["claim_version_id"]),
            )
        )
        candidates = tuple(
            ChannelCandidate(
                channel=CHANNEL_CANONICAL,
                target_type="claim",
                target_id=str(row["claim_id"]),
                target_version_id=str(row["claim_version_id"]),
                scope_id=str(row["scope_id"]),
                score=float(hits),
                rank=idx + 1,
                algorithm_version=algorithm_version,
                content_hash=row["content_hash"],
                source_segment_id=None,
                last_event_seq=int(row["event_seq"]),
                extra={"exact_term_hits": hits},
            )
            for idx, (hits, row) in enumerate(scored[: _limit(limit)])
        )
        return ChannelResult(
            channel=CHANNEL_CANONICAL,
            algorithm_version=algorithm_version,
            candidates=candidates,
        )


def run_channels_parallel(
    channel_runs: Mapping[str, Any],
    *,
    max_workers: int = 3,
) -> dict[str, ChannelResult]:
    """Run channel queries in parallel (Design Spec §10.2 Stage 3 "Parallel Candidate Recall").

    `channel_runs`: mapping of channel name -> zero-arg callable returning ChannelResult.
    Results are merged deterministically by sorted channel name regardless of completion order.
    """
    if not channel_runs:
        return {}
    names = sorted(channel_runs)
    if max_workers <= 1 or len(names) == 1:
        return {name: channel_runs[name]() for name in names}
    results: dict[str, ChannelResult] = {}
    with ThreadPoolExecutor(max_workers=min(max_workers, len(names))) as pool:
        futures = {name: pool.submit(channel_runs[name]) for name in names}
        for name in names:
            results[name] = futures[name].result()
    return results


__all__ = [
    "CHANNEL_CANONICAL",
    "CHANNEL_LEXICAL",
    "CHANNEL_VECTOR",
    "QUERY_JOIN_OP",
    "CanonicalExactChannel",
    "ChannelCandidate",
    "ChannelResult",
    "LexicalChannel",
    "VectorChannel",
    "run_channels_parallel",
]
