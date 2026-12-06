"""RetrievalQueryService: dto.RetrievalQueryServiceProto pipeline implementation (Design Spec Ch. 10).

Eight-stage pipeline (§10.2): query interpretation -> watermark resolution -> parallel candidate
recall -> canonical re-check -> fusion and deduplication -> evidence and conflict expansion ->
ranking and budgeting -> context assembly (ContextPackage + Trace).

- Model/Embedding calls run outside transactions (INV-016): query embeddings are computed before
  opening any DB session, and DB stages run under the ThreadTxnMarker guardrail;
- Consistency (§7.5): consistent_snapshot target watermark = min(knowledge cutoff, common watermark
  of required projections);
- Writes to context_packages / package_item_refs / retrieval_traces are short-transaction
  projection writes.

Container wiring contract (api/container): `RetrievalQueryService` and
`build_retrieval_query_service(container)` reside in this module and are wired via
`agent_memory.application.services`.
"""

from __future__ import annotations

import time
from contextlib import contextmanager
from datetime import datetime
from typing import TYPE_CHECKING, Any, Iterator

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.application.dto import ContextPackage, RecallRequest
from agent_memory.application.queries.memory import checkpoint_seq_sql
from agent_memory.config import ProjectionConfig, RetrievalConfig
from agent_memory.domain.ports import Clock, EmbeddingGateway, IdGenerator, LexicalEngine
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.adapters.idgen import IdGenerator as DefaultIdGenerator
from agent_memory.infrastructure.db.models_core import DomainEvent
from agent_memory.retrieval.budget import rank_and_select
from agent_memory.retrieval.canonical_check import check_candidates
from agent_memory.retrieval.channels import (
    CanonicalExactChannel,
    LexicalChannel,
    VectorChannel,
)
from agent_memory.retrieval.expansion import expand
from agent_memory.retrieval.fusion import FusionParams, fuse
from agent_memory.retrieval.package import (
    PROJECTION_GRAPH,
    PROJECTION_LEXICAL,
    PROJECTION_VECTOR,
    assemble_package,
    persist_package,
    resolve_watermarks,
)
from agent_memory.retrieval.plan import RecallPlan, build_recall_plan, plan_from_request_json
from agent_memory.retrieval.recall import RecallLimits, recall_candidates
from agent_memory.retrieval.trace import TraceInputs, build_trace, save_trace

if TYPE_CHECKING:  # pragma: no cover -- typing only
    from agent_memory.api.container import ServiceContainer

# Fusion parameter versioning (fusion.FUSION_STRATEGY_VERSION tracks the strategy version)
FUSION_PARAMS_VERSION_NOTE = "rrf params from config.RetrievalConfig (versioned in Trace)"


class RetrievalQueryService:
    """`dto.RetrievalQueryServiceProto.recall` implementation: retrieval and ContextPackage."""

    def __init__(
        self,
        session_factory: sessionmaker[Session],
        lexical_engine: LexicalEngine,
        embedding_gateway: EmbeddingGateway | None = None,
        *,
        clock: Clock | None = None,
        idgen: IdGenerator | None = None,
        marker: ThreadTxnMarker | None = None,
        retrieval_config: RetrievalConfig | None = None,
        projection_config: ProjectionConfig | None = None,
        channel_workers: int = 3,
    ) -> None:
        self._factory = session_factory
        self._lexical = lexical_engine
        self._embedding = embedding_gateway
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._idgen: IdGenerator = (
            idgen if idgen is not None else DefaultIdGenerator(self._clock)
        )
        self._marker = marker if marker is not None else ThreadTxnMarker()
        self._retrieval_cfg = (
            retrieval_config if retrieval_config is not None else RetrievalConfig()
        )
        self._projection_cfg = (
            projection_config if projection_config is not None else ProjectionConfig()
        )
        self._channel_workers = channel_workers

    # ------------------------------------------------------------------ #
    # dto.RetrievalQueryServiceProto
    # ------------------------------------------------------------------ #
    def recall(self, req: RecallRequest) -> ContextPackage:
        """Retrieval entry point (§10.1/§10.2): eight-stage pipeline returning a ContextPackage."""
        started = time.monotonic()
        timings: dict[str, float] = {}

        # Query embedding: invoke embedding gateway outside any DB session (INV-016)
        query_vector = self._embed_query(req)

        # Stage 1: query interpretation + §10.1 watermark bound check (guarded short read)
        plan = build_recall_plan(req, resolver=self._knowledge_resolver)
        t = time.monotonic()
        timings["plan"] = t - started

        with self._guard():
            with self._factory() as session:
                resolution = resolve_watermarks(
                    session,
                    plan,
                    knowledge_bound=plan.target_knowledge_seq,
                    session_factory=self._factory,
                )
        plan = plan.with_target_seq(resolution.target_seq)
        timings["watermark"] = time.monotonic() - t
        t = time.monotonic()

        channels, channel_results, channel_degraded = self._run_channels(
            plan, resolution, query_vector, timings
        )
        candidate_set = channels
        timings["recall_total"] = time.monotonic() - t
        t = time.monotonic()

        with self._guard():
            eligible = check_candidates(
                self._factory,
                plan,
                candidate_set.all_candidates(),
                post_check_cap=candidate_set.limits.post_check_cap,
            )
        timings["canonical_check"] = time.monotonic() - t
        t = time.monotonic()

        fused = fuse(
            eligible.eligible,
            params=FusionParams(
                k=self._retrieval_cfg.rrf_k,
                channel_weights={
                    "lexical": self._retrieval_cfg.lexical_weight,
                    "vector": self._retrieval_cfg.vector_weight,
                    "canonical": 1.0,
                },
            ),
            world_as_of=plan.world_as_of,
        )
        timings["fusion"] = time.monotonic() - t
        t = time.monotonic()

        graph_version = self._projection_version_of(resolution, PROJECTION_GRAPH)
        with self._guard():
            expanded = expand(
                self._factory,
                fused,
                scope_id=plan.scope_id,
                target_seq=plan.target_knowledge_seq,
                world_as_of=plan.world_as_of,
                include_counterevidence=plan.include_counterevidence,
                max_graph_depth=plan.budget.max_graph_depth,
                max_graph_nodes=plan.budget.max_graph_nodes,
                graph_projection_version=graph_version,
            )
        timings["expansion"] = time.monotonic() - t
        t = time.monotonic()

        elapsed_ms = (t - started) * 1000
        with self._guard():
            outcome = rank_and_select(
                self._factory,
                expanded,
                budget=plan.budget,
                target_seq=plan.target_knowledge_seq,
                elapsed_ms=elapsed_ms,
            )
        timings["budget"] = time.monotonic() - t
        t = time.monotonic()

        token_count = sum(entry.estimated_tokens for entry in outcome.selected)
        extra_degraded = tuple(channel_degraded)
        package_id = self._idgen.new_id()
        request_hash = sha256_hex(_canonical_request_json(req))
        assembled = assemble_package(
            plan,
            package_id=package_id,
            budget_outcome=outcome,
            expanded=expanded,
            conflicts=expanded.conflicts,
            resolution=resolution,
            extra_degraded=extra_degraded,
            request_hash=request_hash,
            token_count=token_count,
        )
        trace_id = self._idgen.new_id()
        trace = build_trace(
            TraceInputs(
                plan=plan,
                channel_results=channel_results,
                eligible=eligible,
                fused=fused,
                expanded=expanded,
                budget_outcome=outcome,
                resolution=resolution,
                timings=dict(timings),
            ),
            trace_id=trace_id,
            context_package_id=package_id,
            token_count=token_count,
            item_count=len(assembled.package.items),
        )
        now = self._clock.now()
        expires_at = None
        with self._guard():
            with self._factory() as session:
                persist_package(
                    session,
                    assembled,
                    query_type=plan.query_type,
                    now=now,
                    expires_at=expires_at,
                )
                save_trace(session, trace)
                session.commit()
        timings["persist"] = time.monotonic() - t
        return assembled.package.model_copy(update={"trace_id": trace_id})

    # ------------------------------------------------------------------ #
    # Internal stages
    # ------------------------------------------------------------------ #
    @contextmanager
    def _guard(self) -> Iterator[None]:
        """DB-phase guardrail: model/network calls inside raise INV-016 (§9.1)."""
        self._marker.set()
        try:
            yield
        finally:
            self._marker.clear()

    def _embed_query(self, req: RecallRequest) -> tuple[float, ...] | None:
        """Embed the query outside transactions (INV-016); returns None on failure/disabled."""
        if self._embedding is None or "vector" not in req.allowed_projections:
            return None
        try:
            results = self._embedding.embed([req.query])
        except Exception:
            return None  # Channel degradation marker is recorded by VectorChannel (§10.6)
        if not results:
            return None
        return tuple(results[0].vector)

    def _knowledge_resolver(
        self, knowledge_as_of: datetime | None, knowledge_seq: int | None
    ) -> int:
        """Resolve knowledge_as_of -> max(event_seq WHERE recorded_at <= T) (§5.2)."""
        del knowledge_seq  # Consistency check is handled by plan.resolve_knowledge_seq
        with self._guard():
            with self._factory() as session:
                if knowledge_as_of is not None:
                    max_seq = session.execute(
                        select(func.max(DomainEvent.event_seq)).where(
                            DomainEvent.recorded_at <= knowledge_as_of
                        )
                    ).scalar_one_or_none()
                    return int(max_seq or 0)
                row = session.execute(checkpoint_seq_sql()).first()
                return int(row[0] or 0) if row else 0

    def _run_channels(
        self,
        plan: RecallPlan,
        resolution: Any,
        query_vector: tuple[float, ...] | None,
        timings: dict[str, float],
    ) -> tuple[Any, dict[str, Any], list[str]]:
        """Stage 3: build and run recall channels in parallel (disabled channels skipped, §10.8)."""
        limits = RecallLimits(
            lexical_candidates=self._projection_cfg.lexical_candidates,
            vector_candidates=self._projection_cfg.vector_candidates,
            fusion_input_cap=self._retrieval_cfg.fusion_candidates_cap,
            # Post-check candidate cap is the stricter of config and request budget (§10.7 default 120)
            post_check_cap=min(
                self._retrieval_cfg.max_candidates, plan.budget.max_candidates
            ),
        )
        degraded: list[str] = []
        disabled_markers = {d.marker for d in resolution.disabled}
        degraded.extend(sorted(disabled_markers))

        lexical = None
        if "lexical" in plan.allowed_projections:
            version = self._projection_version_of(resolution, PROJECTION_LEXICAL)
            if version is not None:
                lexical = LexicalChannel(
                    self._factory, self._lexical, projection_version=version
                )

        vector = None
        if "vector" in plan.allowed_projections and not any(
            m.startswith("vector:") for m in disabled_markers
        ):
            version = self._projection_version_of(resolution, PROJECTION_VECTOR)
            if version is not None and self._embedding is not None:
                identity = self._embedding.identity()
                vector = VectorChannel(
                    self._factory,
                    projection_version=version,
                    identity=identity.render(),
                    embedding_model=identity.embedding_model,
                    model_revision=identity.model_revision,
                    dimensions=identity.dimensions,
                    normalization_version=identity.normalization_version,
                )

        canonical = CanonicalExactChannel(self._factory)

        candidate_set = recall_candidates(
            plan,
            lexical=lexical,
            vector=vector,
            canonical=canonical,
            query_vector=query_vector,
            limits=limits,
            marker=self._marker,
            max_workers=self._channel_workers,
        )
        for result in candidate_set.channels.values():
            degraded.extend(result.degradation_markers)
            if result.error:
                degraded.append(f"{result.channel}:channel_error")
        timings.update(candidate_set.timings)
        return candidate_set, dict(candidate_set.channels), degraded

    @staticmethod
    def _projection_version_of(resolution: Any, projection_name: str) -> str | None:
        for proj in resolution.projections:
            if proj.projection_name == projection_name:
                return proj.projection_version
        return None


def _canonical_request_json(req: RecallRequest) -> str:
    """Canonicalized request hash payload (§10.7 cache key; excludes volatile transport fields)."""
    import json

    return json.dumps(
        plan_from_request_json(req.model_dump(mode="json")),
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )


def build_retrieval_query_service(container: ServiceContainer) -> RetrievalQueryService:
    """Container factory (api/container._SERVICE_SPECS['retrieval'] contract).

    Wraps the embedding gateway with wrap_with_txn_guard so in-transaction calls fail fast (INV-016).
    """
    from agent_memory.infrastructure.adapters.guardrails import wrap_with_txn_guard

    marker = ThreadTxnMarker()
    gateway = wrap_with_txn_guard(container.embedding_gateway, marker)
    return RetrievalQueryService(
        container.session_factory,
        container.lexical_engine,
        gateway,
        clock=container.clock,
        idgen=container.idgen,
        marker=marker,
        retrieval_config=container.config.retrieval,
        projection_config=container.config.projection,
    )


__all__ = [
    "FUSION_PARAMS_VERSION_NOTE",
    "RetrievalQueryService",
    "build_retrieval_query_service",
]
