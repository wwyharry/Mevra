"""AML-aligned local scorecard runner (LongMemEval-S).

Workflow (isomorphic to the public AML evaluation contract):
1. **Add**: Capture each evaluation instance's multi-session history per session as an Artifact ->
   parse into Segments (via application canonical commands + ARTIFACT_PARSE handler, running the
   real pipeline).
2. **Projection**: Catch up lexical (GIN; optional ONNX vector) projections to the ledger watermark.
3. **Search**: Recall memories within the instance's Scope (lexical + optional vector, RRF fusion,
   top_k) and export as AML pipeline input (`speaker_1_memories`).
4. **Answer / Judge**: Invoke the official public AML pipeline (`data/longmemeval-s/pipeline.py`)
   against either the local OpenAI-compatible stub (`deploy/eval/local_llm_stub.py`) or any live
   OpenAI-compatible endpoint.
5. **Scorecard**: Overall score + per-capability accuracy + retrieval metrics (session/evidence turn
   recall) + cost/latency.

Note: The local stub is a deterministic heuristic; scores produced with it are for pipeline
validation and retrieval diagnostics and **do not represent official AML leaderboard results**.
Connecting a real model endpoint (via ANSWER_API_*/JUDGE_API_* env vars) runs the exact same
evaluation workflow.

Usage:
    # 1) Start the local model stub
    python deploy/eval/local_llm_stub.py &
    # 2) Run the scorecard (start with a small slice)
    python deploy/eval/aml_runner.py run \
        --dataset data/eval/longmemeval/longmemeval_s_cleaned.json \
        --per-type 2 --top-k 100 --workdir data/eval/runs/lme-s-smoke
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import time
import uuid
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import sessionmaker

from agent_memory.application.commands import AppEnv
from agent_memory.application.dto import (
    CaptureArtifactRequest,
    CreateScopeRequest,
    RegisterActorRequest,
    RegisterSourceRequest,
)
from agent_memory.application.handlers import handle_artifact_parse
from agent_memory.application.ledger import SqlLedgerWriter
from agent_memory.application.services import MemoryCommandService
from agent_memory.application.subject_key import SubjectKeyService
from agent_memory.application.uow import UnitOfWorkFactory
from agent_memory.domain.enums import JobType
from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.embedding_gateway import (
    DeterministicEmbeddingGateway,
    build_embedding_gateway,
)
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.adapters.idgen import IdGenerator
from agent_memory.infrastructure.adapters.lexical_engine import JiebaLexicalEngine
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
from agent_memory.projection.base import ProjectorBatchRunner
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_SERVING,
    ProjectionCheckpointStore,
)
from agent_memory.projection.embeddings import EmbeddingProjector
from agent_memory.projection.lexical import SearchDocumentProjector
from agent_memory.retrieval.channels import (
    LexicalChannel,
    VectorChannel,
)
from agent_memory.workers.registry import JobContext, LeaseHandle
from memory_search import abstention_gate, decompose_question

EVAL_ADVISORY_KEY = 8_720_043_777  # Isolated from test/prod (advisory locks are DB-scoped)
QUESTION_TYPES = (
    "single-session-user",
    "single-session-assistant",
    "single-session-preference",
    "temporal-reasoning",
    "knowledge-update",
    "multi-session",
)
RRF_K = 60


# --------------------------------------------------------------------------- #
# Dataset helpers
# --------------------------------------------------------------------------- #
def parse_dataset_date(value: str) -> datetime | None:
    """Parse LongMemEval (`2023/05/30 (Tue) 23:40`) or LoCoMo (`1:56 pm on 8 May, 2023`) dates."""
    match = re.match(r"(\d{4})/(\d{2})/(\d{2})(?:\s*\([^)]*\))?(?:\s+(\d{2}):(\d{2}))?", value or "")
    if match:
        year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
        hour = int(match.group(4) or 0)
        minute = int(match.group(5) or 0)
        return datetime(year, month, day, hour, minute, tzinfo=timezone.utc)
    locomo = re.match(
        r"\s*(\d{1,2}):(\d{2})\s*(am|pm)\s+on\s+(\d{1,2})\s+([A-Za-z]+),?\s+(\d{4})",
        value or "",
        re.I,
    )
    if locomo:
        months = {
            "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
            "july": 7, "august": 8, "september": 9, "october": 10, "november": 11,
            "december": 12,
        }
        month = months.get(locomo.group(5).lower())
        if month is not None:
            hour = int(locomo.group(1)) % 12
            if locomo.group(3).lower() == "pm":
                hour += 12
            return datetime(
                int(locomo.group(6)), month, int(locomo.group(4)), hour,
                int(locomo.group(2)), tzinfo=timezone.utc,
            )
    return None


def select_instances(
    dataset_path: Path, *, per_type: int, abstention_limit: int
) -> list[dict[str, Any]]:
    """Balanced sampling by question type (including abstentions with `_abs` question_id suffix)."""
    with open(dataset_path, encoding="utf-8") as handle:
        data = json.load(handle)
    by_type: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in data:
        by_type[str(item.get("question_type"))].append(item)
    selected: list[dict[str, Any]] = []
    chosen_ids: set[str] = set()
    for qtype in QUESTION_TYPES:
        for item in by_type.get(qtype, [])[:per_type]:
            selected.append(item)
            chosen_ids.add(str(item["question_id"]))
    abstentions = [
        item
        for item in data
        if str(item["question_id"]).endswith("_abs") and str(item["question_id"]) not in chosen_ids
    ][:abstention_limit]
    selected.extend(abstentions)
    print(
        f"Sampled {len(selected)} instances (per_type={per_type}, abstention={len(abstentions)}) "
        f"from {len(data)} total"
    )
    return selected


# --------------------------------------------------------------------------- #
# Environment
# --------------------------------------------------------------------------- #
def ensure_migrations(dsn: str) -> None:
    from agent_memory.cli.commands_db import _find_alembic_ini, _run_migrations

    if _find_alembic_ini() is None:
        raise SystemExit("alembic.ini not found")
    rc = _run_migrations(dsn.replace("+psycopg", "+psycopg"))
    if rc != 0:
        raise SystemExit("Database migration failed")


def _libpq_to_sa(dsn: str) -> str:
    return dsn if dsn.startswith("postgresql+psycopg://") else dsn.replace(
        "postgresql://", "postgresql+psycopg://", 1
    )


def truncate_all(engine: Engine) -> None:
    with engine.begin() as conn:
        for schema in ("core", "evolution", "projection", "ops", "evaluation"):
            conn.execute(
                text(
                    "DO $$ DECLARE r RECORD; BEGIN "
                    f"FOR r IN (SELECT tablename FROM pg_tables WHERE schemaname = '{schema}') "
                    f"LOOP EXECUTE format('TRUNCATE TABLE %I.%I CASCADE', '{schema}', r.tablename); "
                    "END LOOP; END $$;"
                )
            )


@contextmanager
def eval_env(dsn: str, data_root: Path) -> Iterator[tuple[AppEnv, Engine]]:
    engine: Engine = create_engine(dsn, pool_pre_ping=True, future=True)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False, future=True)
    clock = SystemClock()
    ledger = SqlLedgerWriter(dsn, advisory_key=EVAL_ADVISORY_KEY, clock=clock)
    if not ledger.start():
        raise SystemExit(
            "Failed to acquire Ledger Writer advisory lock (eval DB is held by another process)"
        )
    marker = ThreadTxnMarker()
    env = AppEnv(
        session_factory=session_factory,
        ledger=ledger,
        idgen=IdGenerator(clock),
        clock=clock,
        subject_keys=SubjectKeyService(),
        uows=UnitOfWorkFactory(session_factory, ledger, marker=marker, clock=clock),
        marker=marker,
        artifact_store=LocalArtifactStore(data_root),
        model_gateway=None,
        allowed_media_types=("*/*",),
    )
    try:
        yield env, engine
    finally:
        ledger.close()
        engine.dispose()


class _DummyQueue:
    def heartbeat(self, handle: Any, *, extend_seconds: int) -> bool:  # noqa: ARG002
        return True

    def complete(self, handle: Any, *, result: Any = None) -> bool:  # noqa: ARG002
        return True

    def fail(self, handle: Any, **kwargs: Any) -> bool:  # noqa: ARG002
        return True


def _job_ctx(env: AppEnv, *, scope_id: str, actor_id: str, artifact_id: str) -> JobContext:
    handle = LeaseHandle(
        job_id=str(uuid.uuid4()), attempt_id=str(uuid.uuid4()), fence_token=1, worker_id="aml-runner"
    )
    return JobContext(
        handle=handle,
        job_id=handle.job_id,
        job_type=JobType.ARTIFACT_PARSE,
        job_version=1,
        payload={"artifact_id": artifact_id, "scope_id": scope_id, "actor_id": actor_id},
        scope_id=scope_id,
        correlation_id=None,
        attempt_no=1,
        queue=_DummyQueue(),  # type: ignore[arg-type]
        services={"app_env": env},
    )


# --------------------------------------------------------------------------- #
# Add: ingestion
# --------------------------------------------------------------------------- #
def seed_bootstrap(engine: Engine) -> str:
    """Bootstrap Scope + user Actor (direct SQL matching test bootstrap; returns actor_id)."""
    scope_id = str(uuid.uuid4())
    actor_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO core.scopes (scope_id, scope_type, name, policy_json,"
                " created_event_seq, recorded_at)"
                " VALUES (:sid, 'user', 'aml-bootstrap', '{}'::jsonb, 1, :now)"
            ),
            {"sid": scope_id, "now": now},
        )
        conn.execute(
            text(
                "INSERT INTO core.actors (actor_id, scope_id, actor_type, display_name,"
                " external_key, created_event_seq, recorded_at)"
                " VALUES (:aid, :sid, 'user', 'AML Bootstrap', 'aml-bootstrap', 1, :now)"
            ),
            {"aid": actor_id, "sid": scope_id, "now": now},
        )
    return actor_id


@dataclass
class InstanceRef:
    question_id: str
    scope_id: str
    actor_id: str
    session_index: dict[str, int]  # session_id -> position
    session_dates: list[str]
    evidence_sessions: set[str]
    evidence_turns: set[tuple[str, int]]  # (session_id, turn_index)


@dataclass
class Ingested:
    refs: list[InstanceRef] = field(default_factory=list)


def _tag_segments(env: AppEnv, *, artifact_id: str, session_id: str, date: str) -> int:
    """Annotate segment `locator_json` with session ID and turn index (for recall evaluation)."""
    with env.session_factory() as session:
        rows = session.execute(
            text(
                "SELECT segment_id FROM core.artifact_segments WHERE artifact_id = :aid"
                " ORDER BY segment_ordinal, segment_id"
            ),
            {"aid": artifact_id},
        ).scalars().all()
        for turn_index, segment_id in enumerate(rows):
            session.execute(
                text(
                    "UPDATE core.artifact_segments"
                    " SET locator_json = CAST(:loc AS jsonb) WHERE segment_id = :sid"
                ),
                {
                    "loc": json.dumps(
                        {"session_id": session_id, "turn_index": turn_index, "session_date": date},
                        ensure_ascii=False,
                    ),
                    "sid": segment_id,
                },
            )
        session.commit()
        return len(rows)


def ingest(
    svc: MemoryCommandService, env: AppEnv, instances: list[dict[str, Any]], *, boot_actor: str
) -> Ingested:
    started = time.monotonic()
    ingested = Ingested()
    for index, item in enumerate(instances, start=1):
        scope_id = str(uuid.uuid4())
        svc.create_scope(
            CreateScopeRequest(
                scope_id=scope_id,
                actor_id=boot_actor,
                idempotency_key=f"lme-scope-{item['question_id']}",
                name=f"lme-{item['question_id']}",
                scope_type="project",
            )
        )
        registered = svc.register_actor(
            RegisterActorRequest(
                scope_id=scope_id,
                actor_id=boot_actor,
                idempotency_key=f"lme-actor-{item['question_id']}",
                actor_type="user",
                display_name="LongMemEval User",
                external_key=f"lme-user-{item['question_id']}",
            )
        )
        actor_id = registered.resource_ids["actor_id"]
        source_id = svc.register_source(
            RegisterSourceRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"lme-src-{item['question_id']}",
                source_type="conversation",
                initial_trust_zone="private_material",
            )
        ).resource_ids["source_id"]

        session_ids = list(item.get("haystack_session_ids") or [])
        dates = list(item.get("haystack_dates") or [])
        sessions = list(item.get("haystack_sessions") or [])
        session_index = {sid: pos for pos, sid in enumerate(session_ids)}
        evidence_sessions = set(item.get("answer_session_ids") or [])
        evidence_turns: set[tuple[str, int]] = set()
        for pos, session in enumerate(sessions):
            sid = session_ids[pos] if pos < len(session_ids) else f"session-{pos}"
            for turn_pos, turn in enumerate(session):
                if isinstance(turn, dict) and turn.get("has_answer"):
                    evidence_turns.add((sid, turn_pos))

        for pos, session in enumerate(sessions):
            sid = session_ids[pos] if pos < len(session_ids) else f"session-{pos}"
            date = dates[pos] if pos < len(dates) else ""
            content = "\n\n".join(
                f"{turn.get('role', 'user')}: {turn.get('content', '')}"
                for turn in session
                if isinstance(turn, dict)
            )
            artifact_id = svc.capture_artifact(
                CaptureArtifactRequest(
                    scope_id=scope_id,
                    actor_id=actor_id,
                    idempotency_key=f"lme-art-{item['question_id']}-{pos}",
                    source_id=source_id,
                    media_type="text/plain",
                    content_base64=base64.b64encode(content.encode("utf-8")).decode("ascii"),
                    captured_at=parse_dataset_date(date),
                    original_name=f"{sid}.txt",
                )
            ).resource_ids["artifact_id"]
            handle_artifact_parse(
                _job_ctx(env, scope_id=scope_id, actor_id=actor_id, artifact_id=artifact_id)
            )
            _tag_segments(env, artifact_id=artifact_id, session_id=sid, date=date)

        ingested.refs.append(
            InstanceRef(
                question_id=str(item["question_id"]),
                scope_id=scope_id,
                actor_id=actor_id,
                session_index=session_index,
                session_dates=dates,
                evidence_sessions=evidence_sessions,
                evidence_turns=evidence_turns,
            )
        )
        if index % 5 == 0 or index == len(instances):
            elapsed = time.monotonic() - started
            print(f"  Ingested {index}/{len(instances)} instances ({elapsed:.0f}s)")
    return ingested


def build_refs_from_db(engine: Engine, instances: list[dict[str, Any]]) -> list[InstanceRef]:
    """Reconstruct instance references from an already-ingested eval DB (for `--skip-add`)."""
    refs: list[InstanceRef] = []
    with engine.begin() as conn:
        for item in instances:
            qid = str(item["question_id"])
            row = conn.execute(
                text("SELECT scope_id FROM core.scopes WHERE name = :name"),
                {"name": f"lme-{qid}"},
            ).fetchone()
            if row is None:
                raise SystemExit(
                    f"Missing Scope for instance {qid} in eval DB (run a full pass first)"
                )
            scope_id = str(row[0])
            actor = conn.execute(
                text(
                    "SELECT actor_id FROM core.actors WHERE scope_id = CAST(:sid AS uuid)"
                    " AND actor_type = 'user' LIMIT 1"
                ),
                {"sid": scope_id},
            ).fetchone()
            if actor is None:
                raise SystemExit(f"Missing Actor for instance {qid} in eval DB")
            session_ids = list(item.get("haystack_session_ids") or [])
            evidence_turns: set[tuple[str, int]] = set()
            for pos, session in enumerate(item.get("haystack_sessions") or []):
                sid = session_ids[pos] if pos < len(session_ids) else f"session-{pos}"
                for turn_pos, turn in enumerate(session):
                    if isinstance(turn, dict) and turn.get("has_answer"):
                        evidence_turns.add((sid, turn_pos))
            refs.append(
                InstanceRef(
                    question_id=qid,
                    scope_id=scope_id,
                    actor_id=str(actor[0]),
                    session_index={sid: pos for pos, sid in enumerate(session_ids)},
                    session_dates=list(item.get("haystack_dates") or []),
                    evidence_sessions=set(item.get("answer_session_ids") or []),
                    evidence_turns=evidence_turns,
                )
            )
    return refs


# --------------------------------------------------------------------------- #
# Projections
# --------------------------------------------------------------------------- #
def _ensure_checkpoint(env: AppEnv, checkpoints: ProjectionCheckpointStore, projector: Any) -> None:
    identity = projector.identity()
    session = env.session_factory()
    try:
        checkpoints.ensure(
            session,
            identity.projection_name,
            identity.projection_version,
            algorithm_identity=identity.to_json(),
            source_schema_version="1",
            build_id=uuid.uuid4(),
            status=CHECKPOINT_STATUS_SERVING,
        )
        session.commit()
    finally:
        session.close()


def _catch_up(env: AppEnv, checkpoints: ProjectionCheckpointStore, staging: Any, projector: Any) -> int:
    _ensure_checkpoint(env, checkpoints, projector)
    runner = ProjectorBatchRunner(
        projector=projector,
        session_factory=env.session_factory,
        checkpoints=checkpoints,
        staging=staging,
        marker=env.marker,
        batch_size=200,
    )
    watermark = 0
    for _ in range(10_000):
        result = runner.run_batch()
        if result.watermark == 0 or result.watermark == watermark:
            break
        watermark = result.watermark
    return watermark


def build_projections(
    env: AppEnv,
    *,
    data_root: Path,
    with_vector: bool,
    stub_embedding: bool,
    embedding_dir: str | None = None,
) -> tuple[dict[str, Any], Any, Any]:
    """Build lexical (+ optional vector) projections; return `(versions, lexical, gateway)`."""
    checkpoints = ProjectionCheckpointStore()
    staging = LocalStagingStore(data_root)
    lexical = JiebaLexicalEngine()
    versions: dict[str, Any] = {}

    lex_projector = SearchDocumentProjector(
        staging=staging, projection_version="lme-lex-b0001", lexical=lexical
    )
    watermark = _catch_up(env, checkpoints, staging, lex_projector)
    versions["lexical"] = "lme-lex-b0001"
    print(f"  Lexical projection caught up: watermark={watermark}")

    gateway: Any = None
    if with_vector:
        if stub_embedding:
            gateway = DeterministicEmbeddingGateway()
        elif embedding_dir:
            from agent_memory.infrastructure.adapters.onnx_embedding import (
                OnnxEmbeddingGateway,
            )

            gateway = OnnxEmbeddingGateway(Path(embedding_dir))
        else:
            gateway = build_embedding_gateway(env_config_models())
        vec_projector = EmbeddingProjector(
            staging=staging, projection_version="lme-vec-b0001", gateway=gateway
        )
        watermark = _catch_up(env, checkpoints, staging, vec_projector)
        versions["vector"] = "lme-vec-b0001"
        print(f"  Vector projection caught up: watermark={watermark} (gateway stub={gateway.is_stub})")
    return versions, lexical, gateway


def env_config_models() -> Any:
    from agent_memory.config import load_config

    return load_config().models


# --------------------------------------------------------------------------- #
# Search: memory recall
# --------------------------------------------------------------------------- #
def _format_date_anchor(raw_date: str, parsed: datetime | None) -> str:
    """Zero-cost deterministic date anchor: annotates session date and yesterday reference to
    prevent calendar arithmetic errors."""
    if parsed is None:
        return raw_date
    day = parsed.strftime("%Y-%m-%d %a")
    yday = (parsed - timedelta(days=1)).strftime("%Y-%m-%d")
    return f"{raw_date} ({day}; yesterday={yday})"


def _extract_anchor_terms(text_value: str, *, max_terms: int = 8) -> list[str]:
    """Zero-cost extraction of proper nouns / rare entity terms for cross-session bridging (no LLM)."""
    from memory_search import key_terms

    raw = key_terms(text_value)
    # Prioritize proper nouns and longer content words; filter very short/generic terms
    ranked = sorted(
        raw,
        key=lambda t: (0 if (t[:1].isupper() and not t.isupper()) else 1, -len(t), t.lower()),
    )
    out: list[str] = []
    seen: set[str] = set()
    for term in ranked:
        low = term.lower()
        if len(low) < 4 or low in seen:
            continue
        seen.add(low)
        out.append(term)
        if len(out) >= max_terms:
            break
    return out


def memory_query(
    *,
    env: AppEnv,
    ref: InstanceRef,
    question: str,
    versions: dict[str, Any],
    lexical: Any,
    gateway: Any,
    top_k: int,
    max_sessions: int = 8,
    max_turns_per_session: int = 60,
    max_memory_chars: int = 60_000,
    # Disabled by default: 200-question ablation showed net loss on multi-hop (see eval report)
    decompose: bool = False,
    reranker: Any = None,
    window_mode: bool = False,
    window_radius: int = 2,
    max_window_hits: int = 24,
    entity_expand: bool = False,
    date_anchors: bool = False,
    claims_for_scope: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], float]:
    """Lexical (+ vector) recall -> optional cross-session entity expansion -> optional ONNX
    reranking -> session/window assembly.

    Supports two assembly modes:
    - Default (`window_mode=False`): aggregates segment scores by session and includes full
      sessions in chronological order.
    - Compact window (`window_mode=True`): takes `+/-window_radius` dialogue windows around
      top-scoring turns, cutting noisy tokens by ~65% while preserving complete Q&A pairs.
    """
    started = time.monotonic()
    target_seq = env.ledger.last_committed_event_seq
    recall_limit = max(top_k * 4, 200)
    segment_scores: dict[str, float] = {}

    queries = decompose_question(question) if decompose else [question]
    queries = queries or [question]

    lexical_channel = LexicalChannel(
        env.session_factory, lexical, projection_version=versions["lexical"]
    )
    for subquery in queries:
        lex_result = lexical_channel.run(
            query=subquery, scope_id=ref.scope_id, target_seq=target_seq, limit=recall_limit
        )
        for candidate in lex_result.candidates:
            if candidate.target_type != "artifact_segment":
                continue
            segment_scores[candidate.target_id] = segment_scores.get(
                candidate.target_id, 0.0
            ) + 1.0 / (RRF_K + candidate.rank)

    if versions.get("vector") and gateway is not None:
        identity = gateway.identity()
        vector_channel = VectorChannel(
            env.session_factory,
            projection_version=versions["vector"],
            identity=identity.render(),
            embedding_model=identity.embedding_model,
            model_revision=identity.model_revision,
            dimensions=identity.dimensions,
            normalization_version=identity.normalization_version,
        )
        query_vectors = [tuple(r.vector) for r in gateway.embed(queries)]
        for query_vector in query_vectors:
            vec_result = vector_channel.run(
                query_vector=query_vector,
                scope_id=ref.scope_id,
                target_seq=target_seq,
                limit=recall_limit,
            )
            for candidate in vec_result.candidates:
                if candidate.target_type != "artifact_segment":
                    continue
                segment_scores[candidate.target_id] = segment_scores.get(
                    candidate.target_id, 0.0
                ) + 1.0 / (RRF_K + candidate.rank)

    if not segment_scores:
        return [], (time.monotonic() - started) * 1000

    # Optional: zero-cost cross-session entity bridging (targets multi-hop / multi-session recall)
    if entity_expand:
        top_seed_ids = [
            seg_id
            for seg_id, _ in sorted(segment_scores.items(), key=lambda kv: -kv[1])[:12]
        ]
        with env.session_factory() as session:
            seed_texts = session.execute(
                text(
                    "SELECT content_text FROM core.artifact_segments"
                    " WHERE segment_id::text = ANY(:ids)"
                ),
                {"ids": top_seed_ids},
            ).scalars().all()
        seed_anchors = _extract_anchor_terms(
            question + " " + " ".join(str(t or "") for t in seed_texts[:6]), max_terms=6
        )
        if seed_anchors:
            bridge_query = " ".join(seed_anchors)
            bridge_res = lexical_channel.run(
                query=bridge_query, scope_id=ref.scope_id, target_seq=target_seq, limit=120
            )
            for candidate in bridge_res.candidates:
                if candidate.target_type != "artifact_segment":
                    continue
                segment_scores[candidate.target_id] = segment_scores.get(
                    candidate.target_id, 0.0
                ) + 0.55 / (RRF_K + candidate.rank)

    with env.session_factory() as session:
        rows = session.execute(
            text(
                "SELECT segment_id::text, content_text, locator_json"
                " FROM core.artifact_segments WHERE segment_id::text = ANY(:ids)"
            ),
            {"ids": list(segment_scores)},
        ).all()
    seg_meta_map: dict[str, tuple[str, dict[str, Any]]] = {
        seg_id: (str(content or "").strip(), dict(locator or {})) for seg_id, content, locator in rows
    }

    # Optional: local ONNX Cross-Encoder reranking over Top-80 candidate turns (zero API cost)
    if reranker is not None and seg_meta_map:
        top_for_rerank = sorted(
            (sid for sid in segment_scores if sid in seg_meta_map),
            key=lambda sid: -segment_scores[sid],
        )[:80]
        passages = [
            f"[{seg_meta_map[sid][1].get('session_date', '')}] {seg_meta_map[sid][0]}"
            for sid in top_for_rerank
        ]
        rerank_hits = reranker.rerank(question, passages)
        # Fuse with original RRF ranking (rerank weight 1.5 + RRF weight 1.0) for semantic + lexical balance
        rrf_rank_map = {sid: idx + 1 for idx, sid in enumerate(top_for_rerank)}
        for rank_pos, hit in enumerate(rerank_hits, start=1):
            sid = top_for_rerank[hit.index]
            segment_scores[sid] = (
                1.5 / (25 + rank_pos) + 1.0 / (RRF_K + rrf_rank_map[sid]) + 0.2 * hit.score
            )

    def _session_time(sid: str) -> datetime:
        pos = ref.session_index.get(sid)
        if pos is None or pos >= len(ref.session_dates):
            return datetime.min.replace(tzinfo=timezone.utc)
        return parse_dataset_date(ref.session_dates[pos]) or datetime.min.replace(
            tzinfo=timezone.utc
        )

    # ---- Mode A: Compact dialogue window assembly (preserves +/-window_radius pairs, cuts noise) ----
    if window_mode:
        ranked_segs = sorted(
            (sid for sid in segment_scores if sid in seg_meta_map),
            key=lambda sid: -segment_scores[sid],
        )[:max_window_hits]
        # Merge +/-window_radius intervals per session
        session_intervals: dict[str, list[tuple[int, int]]] = defaultdict(list)
        session_best_score: dict[str, float] = {}
        for seg_id in ranked_segs:
            _, meta = seg_meta_map[seg_id]
            sid = str(meta.get("session_id") or "")
            tidx = meta.get("turn_index")
            if not sid or tidx is None:
                continue
            t = int(tidx)
            session_intervals[sid].append((max(0, t - window_radius), t + window_radius))
            session_best_score[sid] = max(session_best_score.get(sid, 0.0), segment_scores[seg_id])

        ordered_sids = sorted(
            session_intervals, key=lambda sid: (-session_best_score.get(sid, 0.0), sid)
        )[:max_sessions]

        selected_turns: list[dict[str, Any]] = []
        total_chars = 0

        # If structured atomic claims are provided, prepend the top-relevant items via reranker/keywords
        if claims_for_scope:
            claim_texts = [str(c.get("text") or "") for c in claims_for_scope if c.get("text")]
            if claim_texts:
                if reranker is not None:
                    c_hits = reranker.rerank(question, claim_texts, top_n=20)
                    chosen_claims = [claims_for_scope[h.index] for h in c_hits]
                else:
                    q_terms = {t.lower() for t in _extract_anchor_terms(question, max_terms=10)}
                    scored_c = sorted(
                        claims_for_scope,
                        key=lambda c: -sum(1 for t in q_terms if t in str(c.get("text", "")).lower()),
                    )
                    chosen_claims = scored_c[:20]
                for claim_obj in chosen_claims:
                    line = f"[FACT {claim_obj.get('date', '')}] {claim_obj['text']}".strip()
                    if total_chars + len(line) > max_memory_chars // 3:
                        break
                    total_chars += len(line)
                    selected_turns.append(
                        {
                            "segment_id": "",
                            "session_id": str(claim_obj.get("session_id") or ""),
                            "turn_index": -1,
                            "dia_id": "",
                            "date": str(claim_obj.get("date") or ""),
                            "text": line,
                            "sort_date": _session_time(str(claim_obj.get("session_id") or "")),
                            "is_fact": True,
                        }
                    )

        with env.session_factory() as session:
            for sid in ordered_sids:
                intervals = sorted(session_intervals[sid])
                merged: list[tuple[int, int]] = []
                for lo, hi in intervals:
                    if merged and lo <= merged[-1][1] + 1:
                        merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
                    else:
                        merged.append((lo, hi))
                seg_rows = session.execute(
                    text(
                        "SELECT segment_id::text, content_text, locator_json"
                        " FROM core.artifact_segments"
                        " WHERE scope_id = CAST(:scope AS uuid)"
                        "   AND locator_json->>'session_id' = :sid"
                        " ORDER BY (locator_json->>'turn_index')::int, segment_id"
                    ),
                    {"scope": ref.scope_id, "sid": sid},
                ).all()
                s_time = _session_time(sid)
                for seg_id, content, locator in seg_rows:
                    meta = dict(locator or {})
                    tidx = meta.get("turn_index")
                    if tidx is None:
                        continue
                    t = int(tidx)
                    if not any(lo <= t <= hi for lo, hi in merged):
                        continue
                    text_content = (content or "").strip()
                    if not text_content:
                        continue
                    raw_date = str(meta.get("session_date") or "")
                    date_str = _format_date_anchor(raw_date, s_time) if date_anchors else raw_date
                    line = f"[{date_str}] {text_content}" if date_str else text_content
                    if total_chars + len(line) > max_memory_chars and selected_turns:
                        break
                    total_chars += len(line)
                    selected_turns.append(
                        {
                            "segment_id": seg_id,
                            "session_id": sid,
                            "turn_index": t,
                            "dia_id": meta.get("dia_id"),
                            "date": raw_date,
                            "text": line,
                            "sort_date": s_time,
                            "is_fact": False,
                        }
                    )
                if total_chars >= max_memory_chars:
                    break

        selected_turns.sort(
            key=lambda m: (0 if m.get("is_fact") else 1, m["sort_date"], m["session_id"], m["turn_index"] or 0)
        )
        for item in selected_turns:
            item.pop("sort_date", None)
        return selected_turns, (time.monotonic() - started) * 1000

    # ---- Mode B (default): Full-session assembly (maintains full compatibility with baseline) ----
    session_scores: dict[str, list[float]] = defaultdict(list)
    session_meta: dict[str, tuple[str, str]] = {}
    for seg_id, (_, meta) in seg_meta_map.items():
        sid = str(meta.get("session_id") or "")
        if not sid:
            continue
        session_scores[sid].append(segment_scores.get(seg_id, 0.0))
        session_meta.setdefault(sid, (str(meta.get("session_date") or ""), sid))

    # Use claims solely as a recall index channel (do not inject paraphrased summaries into the
    # answer prompt, avoiding shortcuts, double-counting, and temporal granularity loss):
    # fast shortlist Top-50 claims -> local ONNX Cross-Encoder rerank -> boost candidate sessions.
    if claims_for_scope:
        q_terms = {t.lower() for t in _extract_anchor_terms(question, max_terms=12)}
        scored_claims: list[tuple[float, dict[str, Any]]] = []
        for c in claims_for_scope:
            ctext = str(c.get("text") or "").strip()
            if not ctext:
                continue
            low = ctext.lower()
            ents = " ".join(str(e).lower() for e in (c.get("entities") or []))
            overlap = sum(1.0 for t in q_terms if t in low or t in ents)
            scored_claims.append((overlap, c))
        scored_claims.sort(key=lambda pair: -pair[0])
        pool = [c for _, c in scored_claims[:50]]
        if pool:
            if reranker is not None:
                c_texts = [f"[{c.get('date', '')}] {c.get('speaker', '')}: {c.get('text', '')}" for c in pool]
                c_hits = reranker.rerank(question, c_texts, top_n=15)
                for rank_pos, hit in enumerate(c_hits, start=1):
                    if hit.score < 0.05:
                        continue
                    sid = str(pool[hit.index].get("session_id") or "")
                    if sid:
                        session_scores[sid].append(1.2 / (25 + rank_pos) + 0.15 * hit.score)
            else:
                for rank_pos, (ov, c) in enumerate(scored_claims[:15], start=1):
                    if ov <= 0:
                        continue
                    sid = str(c.get("session_id") or "")
                    if sid:
                        session_scores[sid].append(0.8 / (RRF_K + rank_pos))

    ordered_sessions = sorted(
        session_scores.items(),
        key=lambda kv: (-(max(kv[1]) + 0.2 * (sum(kv[1]) / len(kv[1]))), kv[0]),
    )[:max_sessions]
    selected_sessions = [sid for sid, _ in ordered_sessions]

    session_turns: dict[str, list[dict[str, Any]]] = {}
    total_chars = 0
    with env.session_factory() as session:
        for sid in selected_sessions:  # Relevance order
            seg_rows = session.execute(
                text(
                    "SELECT segment_id::text, content_text, locator_json"
                    " FROM core.artifact_segments"
                    " WHERE scope_id = CAST(:scope AS uuid)"
                    "   AND locator_json->>'session_id' = :sid"
                    " ORDER BY (locator_json->>'turn_index')::int, segment_id"
                    " LIMIT :lim"
                ),
                {"scope": ref.scope_id, "sid": sid, "lim": max_turns_per_session},
            ).all()
            turns: list[dict[str, Any]] = []
            session_chars = 0
            s_time = _session_time(sid)
            header_added = False
            for seg_id, content, locator in seg_rows:
                text_content = (content or "").strip()
                if not text_content:
                    continue
                meta = dict(locator or {})
                raw_date = str(meta.get("session_date") or "")
                if date_anchors:
                    if not header_added:
                        header = f"=== Session {sid} | {_format_date_anchor(raw_date, s_time)} ==="
                        line = f"{header}\n{text_content}"
                        header_added = True
                    else:
                        line = text_content
                else:
                    line = f"[{raw_date}] {text_content}" if raw_date else text_content
                if total_chars + session_chars + len(line) > max_memory_chars and session_turns:
                    break
                session_chars += len(line)
                turns.append(
                    {
                        "segment_id": seg_id,
                        "session_id": sid,
                        "turn_index": meta.get("turn_index"),
                        "dia_id": meta.get("dia_id"),
                        "date": raw_date,
                        "text": line,
                        "sort_date": s_time,
                    }
                )
            if turns:
                session_turns[sid] = turns
                total_chars += session_chars
            if total_chars >= max_memory_chars:
                break

    memories: list[dict[str, Any]] = []
    for sid in sorted(session_turns, key=_session_time):  # Chronological presentation order
        memories.extend(session_turns[sid])
    memories.sort(key=lambda m: (m["sort_date"], m["session_id"], m["turn_index"] or 0))
    for memory in memories:
        memory.pop("sort_date", None)
    return memories, (time.monotonic() - started) * 1000


# --------------------------------------------------------------------------- #
# AML pipeline (official public implementation)
# --------------------------------------------------------------------------- #
def _load_aml_module(aml_dir: Path, *, subdir: str = "longmemeval-s") -> Any:
    """Load the official public AML pipeline module (reusing its prompt rendering and judge
    parsing to keep evaluation methodology identical).

    Its CLI cannot run directly on Python 3.14 due to `async with` file-handle incompatibility;
    this runner synchronously orchestrates the same module's pure functions (`render_answer_prompt`,
    `render_accuracy_prompt`, `parse_judge_label`, `gold_answer`) without altering semantics.
    """
    import importlib.util

    pipeline = aml_dir / "data" / subdir / "pipeline.py"
    if not pipeline.is_file():
        raise SystemExit(f"Missing AML pipeline: {pipeline} (see docs/eval/AML_LOCAL_EVAL.md)")
    spec = importlib.util.spec_from_file_location("aml_pipeline", pipeline)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _chat(
    base_url: str,
    model: str,
    prompt: str,
    *,
    api_key: str = "local-stub",
    max_tokens: int = 2048,
    timeout: int = 180,
) -> str:
    """OpenAI-compatible call with reasoning-model fallback (falls back to `reasoning_content`
    when `content` is empty).

    Reasoning models such as deepseek-flash emit thinking tokens first: when `max_tokens` is too
    small, `message.content` may be empty (`finish_reason=length`). Retry once with doubled
    `max_tokens` and fall back to `reasoning_content` to avoid misclassifying truncation as WRONG.
    """
    import httpx

    def _call(tokens: int) -> dict:
        response = httpx.post(
            base_url.rstrip("/") + "/chat/completions",
            headers={"Authorization": f"Bearer {api_key}"},
            json={
                "model": model,
                "messages": [{"role": "user", "content": prompt}],
                "temperature": 0,
                "max_tokens": tokens,
            },
            timeout=timeout,
        )
        response.raise_for_status()
        return response.json()

    payload = _call(max_tokens)
    choice = payload["choices"][0]
    message = choice.get("message") or {}
    content = str(message.get("content") or "").strip()
    if not content:
        reasoning = str(message.get("reasoning_content") or "").strip()
        if reasoning:
            return reasoning
        # Empty content (common when reasoning exhausts max_tokens): retry once with 2x budget
        payload = _call(max_tokens * 2)
        choice = payload["choices"][0]
        message = choice.get("message") or {}
        content = str(message.get("content") or "").strip()
        if not content:
            content = str(message.get("reasoning_content") or "").strip()
    return content


def run_aml_pipeline(
    *,
    aml_dir: Path,
    workdir: Path,
    stub_url: str,
    answer_model: str,
    judge_model: str,
    api_key: str = "local-stub",
    gate_flags: dict[str, bool] | None = None,
) -> tuple[Path, Path]:
    module = _load_aml_module(aml_dir)
    items = _read_jsonl(workdir / "items.jsonl")

    answers_path = workdir / "answers.jsonl"
    gate_flags = gate_flags or {}
    with answers_path.open("w", encoding="utf-8") as handle:
        for item in items:
            if gate_flags.get(item["id"]):
                # Gate triggered: abstain explicitly without calling the answer model (Design Spec §10.6)
                content = "You did not mention this information."
            else:
                prompt = module.render_answer_prompt(item)
                content = _chat(stub_url, answer_model, prompt, api_key=api_key)
            handle.write(
                json.dumps(
                    {"id": item["id"], "generated_answer": content}, ensure_ascii=False
                )
                + "\n"
            )
    answers = {row["id"]: row["generated_answer"] for row in _read_jsonl(answers_path)}

    results_path = workdir / "judged.jsonl"
    with results_path.open("w", encoding="utf-8") as handle:
        for item in items:
            prompt = module.render_accuracy_prompt(item, answers[item["id"]])
            response = _chat(
                stub_url, judge_model, prompt, api_key=api_key, max_tokens=256
            )
            try:
                label = module.parse_judge_label(response)
            except Exception:  # noqa: BLE001 - conservatively classify unparsed judge output as WRONG
                label = "WRONG"
            handle.write(
                json.dumps(
                    {
                        "id": item["id"],
                        "label": label,
                        "is_correct": label == "CORRECT",
                        "judge_response": response,
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )
    return answers_path, results_path


# --------------------------------------------------------------------------- #
# Scorecard
# --------------------------------------------------------------------------- #
def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def build_scorecard(
    *,
    instances: list[dict[str, Any]],
    refs: dict[str, InstanceRef],
    memories_map: dict[str, list[dict[str, Any]]],
    latencies: dict[str, float],
    results: list[dict[str, Any]],
    config: dict[str, Any],
    gate_flags: dict[str, bool] | None = None,
) -> dict[str, Any]:
    by_type: dict[str, list[bool]] = defaultdict(list)
    abstention: list[bool] = []
    per_item: list[dict[str, Any]] = []
    session_recalls: list[float] = []
    turn_recalls: list[float] = []
    memory_chars: list[int] = []

    judged = {str(r["id"]): bool(r.get("is_correct")) for r in results}
    judge_unparsed = sum(
        1
        for r in results
        if not str(r.get("judge_response") or "").strip()
        or (
            "label" not in str(r.get("judge_response") or "")
            and not str(r.get("judge_response") or "").strip().startswith("{")
        )
    )
    gate_flags = gate_flags or {}
    for item in instances:
        qid = str(item["question_id"])
        ok = judged.get(qid)
        qtype = str(item.get("question_type"))
        if ok is not None:
            by_type[qtype].append(ok)
            if qid.endswith("_abs"):
                abstention.append(ok)
        ref = refs[qid]
        memories = memories_map.get(qid, [])
        memory_chars.append(sum(len(m["text"]) for m in memories))
        retrieved_sessions = {
            m["session_id"] for m in memories if m.get("session_id") is not None
        }
        if ref.evidence_sessions:
            session_recalls.append(
                len(retrieved_sessions & ref.evidence_sessions) / len(ref.evidence_sessions)
            )
        retrieved_turns = {
            (m["session_id"], m["turn_index"])
            for m in memories
            if m.get("session_id") is not None and m.get("turn_index") is not None
        }
        if ref.evidence_turns:
            turn_recalls.append(
                len(retrieved_turns & ref.evidence_turns) / len(ref.evidence_turns)
            )
        per_item.append(
            {
                "question_id": qid,
                "question_type": qtype,
                "abstention": qid.endswith("_abs"),
                "correct": ok,
                "memory_count": len(memories),
                "memory_chars": sum(len(m["text"]) for m in memories),
                "session_recall": (
                    round(
                        len(retrieved_sessions & ref.evidence_sessions)
                        / len(ref.evidence_sessions),
                        4,
                    )
                    if ref.evidence_sessions
                    else None
                ),
                "turn_recall": (
                    round(
                        len(retrieved_turns & ref.evidence_turns) / len(ref.evidence_turns), 4
                    )
                    if ref.evidence_turns
                    else None
                ),
                "search_latency_ms": round(latencies.get(qid, 0.0), 2),
                "gate_abstained": bool(gate_flags.get(qid)),
            }
        )

    def _acc(values: list[bool]) -> float | None:
        return round(sum(1 for v in values if v) / len(values), 4) if values else None

    return {
        "evaluation": "AML-local-scorecard",
        "dataset": "LongMemEval-S (cleaned)",
        "config": config,
        "total_items": len(instances),
        "judged_items": sum(len(v) for v in by_type.values()),
        "accuracy_overall": _acc([v for values in by_type.values() for v in values]),
        "accuracy_by_type": {k: _acc(v) for k, v in sorted(by_type.items())},
        "accuracy_abstention": _acc(abstention),
        "judge_unparsed_count": judge_unparsed,
        "gate_abstained_count": sum(1 for v in gate_flags.values() if v),
        "accuracy_excluding_unparsed": None,
        "retrieval": {
            "session_recall_at_k_mean": (
                round(sum(session_recalls) / len(session_recalls), 4) if session_recalls else None
            ),
            "turn_recall_at_k_mean": (
                round(sum(turn_recalls) / len(turn_recalls), 4) if turn_recalls else None
            ),
            "memory_count_mean": round(
                sum(p["memory_count"] for p in per_item) / len(per_item), 2
            )
            if per_item
            else 0,
            "memory_chars_mean": round(sum(memory_chars) / len(memory_chars), 1)
            if memory_chars
            else 0,
            "search_latency_ms_mean": round(
                sum(latencies.values()) / len(latencies), 2
            )
            if latencies
            else 0,
        },
        "per_item": per_item,
        "caveats": [
            "The local model stub is a deterministic heuristic (not an LLM); scores are for "
            "pipeline validation and retrieval diagnostics. Official AML uses live LLMs for "
            "answering and judging; swap ANSWER_API_*/JUDGE_API_* to rerun under the same contract.",
            "Search uses the lexical channel (plus optional ONNX vector) with RRF fusion and fixed "
            "top_k; does not include the private AML blind test set.",
            "This scorecard is not directly comparable to the official AML leaderboard "
            "(different dataset version, answer model, and judge model).",
        ],
    }


# --------------------------------------------------------------------------- #
# Main workflow
# --------------------------------------------------------------------------- #
def run(args: argparse.Namespace) -> int:
    dataset = Path(args.dataset)
    workdir = Path(args.workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    data_root = Path(args.data_root) if args.data_root else workdir / "data-root"
    data_root.mkdir(parents=True, exist_ok=True)
    dsn = _libpq_to_sa(
        args.dsn
        or os.environ.get("AGENT_MEMORY_EVAL_DSN")
        or "postgresql://agent_memory_migrator:agent_memory_dev@127.0.0.1:5432/agent_memory_eval"
    )

    instances = select_instances(
        dataset, per_type=args.per_type, abstention_limit=args.abstention_limit
    )
    ensure_migrations(dsn)

    with eval_env(dsn, data_root) as (env, engine):
        lexical = JiebaLexicalEngine()
        gateway: Any = None
        if args.with_vector:
            if args.stub_embedding:
                gateway = DeterministicEmbeddingGateway()
            elif args.embedding_dir:
                from agent_memory.infrastructure.adapters.onnx_embedding import (
                    OnnxEmbeddingGateway,
                )

                gateway = OnnxEmbeddingGateway(Path(args.embedding_dir))
            else:
                gateway = build_embedding_gateway(env_config_models())
        if args.skip_add:
            print("Skip-Add: reusing previously ingested data in eval DB...")
            refs = build_refs_from_db(engine, instances)
            versions = {"lexical": "lme-lex-b0001"}
            if args.with_vector:
                versions["vector"] = "lme-vec-b0001"
        else:
            if args.reset:
                truncate_all(engine)
                print("Cleared eval database")
            svc = MemoryCommandService(env)
            boot_actor = seed_bootstrap(engine)
            print("Add: ingesting multi-session histories...", flush=True)
            ingested = ingest(svc, env, instances, boot_actor=boot_actor)
            print("Projection: catching up lexical/vector...", flush=True)
            versions, lexical, gateway = build_projections(
                env,
                data_root=data_root,
                with_vector=args.with_vector,
                stub_embedding=args.stub_embedding,
                embedding_dir=args.embedding_dir,
            )
            refs = ingested.refs
        print("Search: recalling memories per question...")
        refs_by_id = {r.question_id: r for r in refs}
        memories_map: dict[str, list[dict[str, Any]]] = {}
        latencies: dict[str, float] = {}
        gate_flags: dict[str, bool] = {}
        items_rows: list[dict[str, Any]] = []
        for item in instances:
            qid = str(item["question_id"])
            ref = refs_by_id[qid]
            memories, latency = memory_query(
                env=env,
                ref=ref,
                question=str(item["question"]),
                versions=versions,
                lexical=lexical,
                gateway=gateway,
                top_k=args.top_k,
                max_memory_chars=args.max_memory_chars,
            )
            memories_map[qid] = memories
            latencies[qid] = latency
            # Entity-presence gate: abstain explicitly when key question entities are absent from
            # retrieved memories (adversarial dia recall was 0.938 yet accuracy 7.1% due to guessing)
            gate = abstention_gate(
                str(item["question"]), "\n".join(m["text"] for m in memories)
            )
            gate_flags[qid] = gate.should_abstain
            items_rows.append(
                {
                    "id": qid,
                    "question": item["question"],
                    "gold_answer": item["answer"],
                    "question_type": item["question_type"],
                    "question_date": item.get("question_date"),
                    "speaker_1_name": "User",
                    "speaker_1_memories": "\n".join(m["text"] for m in memories),
                    "speaker_2_name": "Assistant",
                    "speaker_2_memories": "",
                }
            )
        items_path = workdir / "items.jsonl"
        items_path.write_text(
            "\n".join(json.dumps(row, ensure_ascii=False) for row in items_rows) + "\n",
            encoding="utf-8",
        )
        print(f"Exported AML pipeline input: {items_path}")

        if args.skip_pipeline:
            print("Skipping AML pipeline (--skip-pipeline)")
            results: list[dict[str, Any]] = []
        else:
            print(
                "Answer/Judge: running official public AML pipeline (OpenAI-compatible endpoint)...",
                flush=True,
            )
            _, judged_path = run_aml_pipeline(
                aml_dir=Path(args.aml_dir),
                workdir=workdir,
                stub_url=args.stub_url,
                answer_model=args.answer_model,
                judge_model=args.judge_model,
                api_key=args.api_key,
                gate_flags=gate_flags,
            )
            results = _read_jsonl(judged_path)

        config = {
            "dataset": str(dataset),
            "per_type": args.per_type,
            "abstention_limit": args.abstention_limit,
            "top_k": args.top_k,
            "with_vector": args.with_vector,
            "stub_embedding": args.stub_embedding,
            "answer_model": args.answer_model,
            "judge_model": args.judge_model,
            "stub_url": args.stub_url,
            "lexical_backend": lexical.algorithm_identity().render(),
            "generated_at": datetime.now(timezone.utc).isoformat(),
        }
        scorecard = build_scorecard(
            instances=instances,
            refs=refs_by_id,
            memories_map=memories_map,
            latencies=latencies,
            results=results,
            config=config,
            gate_flags=gate_flags,
        )
        report_path = workdir / "scorecard.json"
        report_path.write_text(
            json.dumps(scorecard, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        print(json.dumps(
            {
                "accuracy_overall": scorecard["accuracy_overall"],
                "accuracy_by_type": scorecard["accuracy_by_type"],
                "accuracy_abstention": scorecard["accuracy_abstention"],
                "retrieval": scorecard["retrieval"],
            },
            ensure_ascii=False,
            indent=2,
        ))
        print(f"Scorecard written to: {report_path}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="AML-aligned local scorecard (LongMemEval-S)")
    sub = parser.add_subparsers(dest="command", required=True)
    run_parser = sub.add_parser("run", help="Ingest -> project -> search -> AML pipeline -> scorecard")
    run_parser.add_argument(
        "--dataset",
        default="data/eval/longmemeval/longmemeval_s_cleaned.json",
    )
    run_parser.add_argument("--per-type", type=int, default=2, help="Samples per question type")
    run_parser.add_argument("--abstention-limit", type=int, default=4)
    run_parser.add_argument("--top-k", type=int, default=100)
    run_parser.add_argument(
        "--max-memory-chars",
        type=int,
        default=60000,
        help="Memory character budget per question (~tokens * 4)",
    )
    run_parser.add_argument("--dsn", default=None)
    run_parser.add_argument("--data-root", default=None)
    run_parser.add_argument("--workdir", default="data/eval/runs/lme-s")
    run_parser.add_argument("--with-vector", action="store_true")
    run_parser.add_argument(
        "--embedding-dir", default="models/all-MiniLM-L6-v2", help="ONNX embedding model directory"
    )
    run_parser.add_argument("--stub-embedding", action="store_true", help="Use local_hash stub vectors")
    run_parser.add_argument("--reset", action="store_true", default=True)
    run_parser.add_argument("--no-reset", dest="reset", action="store_false")
    run_parser.add_argument(
        "--skip-add",
        action="store_true",
        help="Reuse already-ingested data in eval DB (resume answer/judge)",
    )
    run_parser.add_argument("--skip-pipeline", action="store_true")
    run_parser.add_argument("--aml-dir", default="data/eval/aml")
    run_parser.add_argument("--stub-url", default="http://127.0.0.1:8799/v1")
    run_parser.add_argument(
        "--api-key", default="local-stub", help="OpenAI-compatible API key (defaults to local stub)"
    )
    run_parser.add_argument(
        "--api-key-env",
        default=None,
        help="Read API key from this env var (recommended to avoid leaking keys in CLI/logs)",
    )
    run_parser.add_argument("--answer-model", default="local-stub")
    run_parser.add_argument("--judge-model", default="local-stub")
    run_parser.set_defaults(func=run)
    args = parser.parse_args()
    if getattr(args, "api_key_env", None):
        args.api_key = os.environ.get(args.api_key_env, "")
        if not args.api_key:
            raise SystemExit(f"Environment variable {args.api_key_env} is not set")
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
