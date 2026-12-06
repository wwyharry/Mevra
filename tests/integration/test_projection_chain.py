"""投影追赶链路集成测试（文档 12.6、13.8-9、7.5、9.1、12.1）。

覆盖已确认缺陷 C1：`evolution/commit.py` / Scheduler 入队的 PROJECTION_CATCH_UP
不携带 `projection_name`，而 handler 曾要求该字段，导致任务永久失败、投影水位
永不推进。回归断言：

1. 生产入队形态（无 `projection_name`，仅 scanner/水位）执行 handler 后，
   5 个读取投影 checkpoint 全部推进到账本水位，且 current_beliefs /
   search_documents 实际落行；
2. Scheduler「落后投影」扫描会按投影逐个入队携带 `projection_name` +
   `target_seq` 的追赶任务（去重键按投影＋水位），而不是只放扫描器名。
"""

from __future__ import annotations

import json
import uuid

import pytest
from sqlalchemy import text

from agent_memory.domain.enums import JobType
from agent_memory.domain.ports import LeaseHandle
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.embedding_gateway import (
    DeterministicEmbeddingGateway,
)
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.adapters.idgen import IdGenerator
from agent_memory.infrastructure.adapters.model_gateway import DeterministicModelGateway
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
from agent_memory.infrastructure.db.job_queue import PostgresJobQueue
from agent_memory.infrastructure.db.session import build_session_factory
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_SERVING,
    ProjectionCheckpointStore,
)
from agent_memory.projection.current_belief import CurrentBeliefProjector
from agent_memory.projection.embeddings import EmbeddingProjector
from agent_memory.projection.graph import GraphEdgeProjector
from agent_memory.projection.handlers import (
    ProjectionServices,
    projection_catch_up_handler,
)
from agent_memory.projection.lexical import SearchDocumentProjector
from agent_memory.projection.summaries import SummaryProjector
from agent_memory.workers.registry import JobContext
from agent_memory.workers.scheduler import TaskScheduler

pytestmark = pytest.mark.integration

PROJECTION_NAMES = (
    "current_belief",
    "search_documents",
    "graph_edges",
    "embeddings",
    "summaries",
)


class _FakeQueue:
    """JobContext 最小队列替身（catch-up handler 只使用 heartbeat）。"""

    def heartbeat(self, handle, *, extend_seconds) -> bool:  # noqa: ANN001
        return True


def _job_context(payload: dict, services: ProjectionServices) -> JobContext:
    handle = LeaseHandle(
        job_id=str(uuid.uuid4()),
        attempt_id=str(uuid.uuid4()),
        fence_token=1,
        worker_id="test-worker",
    )
    return JobContext(
        handle=handle,
        job_id=handle.job_id,
        job_type=JobType.PROJECTION_CATCH_UP,
        job_version=1,
        payload=payload,
        scope_id=None,
        correlation_id=None,
        attempt_no=1,
        queue=_FakeQueue(),
        services={"projection_services": services},
    )


def _json(payload: dict) -> str:
    return json.dumps(payload, ensure_ascii=False)


def _seed_projection_world(conn) -> dict[str, uuid.UUID]:
    """预置规范对象与两条规范事件（1=ClaimVersionAppended，2=BeliefRevisionAppended）。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, claim_version_id = uuid.uuid4(), uuid.uuid4()
    belief_revision_id = uuid.uuid4()
    content_text = "投影追赶链路回归测试内容"

    conn.execute(
        text(
            "INSERT INTO core.scopes "
            "(scope_id, scope_type, name, policy_json, created_event_seq, recorded_at) "
            "VALUES (:sid, 'user', 'proj-chain', '{}'::jsonb, 1, now())"
        ),
        {"sid": scope_id},
    )
    conn.execute(
        text(
            "INSERT INTO core.actors "
            "(actor_id, scope_id, actor_type, display_name, external_key, "
            " created_event_seq, recorded_at) "
            "VALUES (:aid, :sid, 'agent', 'tester', 'tester-chain', 1, now())"
        ),
        {"aid": actor_id, "sid": scope_id},
    )
    conn.execute(
        text(
            "INSERT INTO core.claims "
            "(claim_id, scope_id, subject_key, claim_type, created_by_actor_id, "
            " created_event_seq, recorded_at) "
            "VALUES (:cid, :sid, 'subject_a', 'fact', :aid, 1, now())"
        ),
        {"cid": claim_id, "sid": scope_id, "aid": actor_id},
    )
    conn.execute(
        text(
            "INSERT INTO core.claim_versions "
            "(claim_version_id, claim_id, scope_id, version_no, content_text, content_json, "
            " valid_range, language, content_hash, change_reason, based_on_version_id, "
            " event_seq, recorded_at) "
            "VALUES (:cvid, :cid, :sid, 1, :content, '{}'::jsonb, '(,)'::tstzrange, 'zh', "
            " :hash, 'init', NULL, 1, now())"
        ),
        {
            "cvid": claim_version_id,
            "cid": claim_id,
            "sid": scope_id,
            "content": content_text,
            "hash": sha256_hex(content_text),
        },
    )
    conn.execute(
        text(
            "INSERT INTO core.belief_revisions "
            "(belief_revision_id, claim_id, claim_version_id, scope_id, previous_revision_id, "
            " epistemic_status, verification_status, availability_status, confidence, "
            " calibration_context_id, reason_code, rationale_json, attribution_record_id, "
            " event_seq, recorded_at) "
            "VALUES (:brid, :cid, :cvid, :sid, NULL, 'supported', 'unverified', 'active', "
            " NULL, NULL, 'initial_belief', '{}'::jsonb, NULL, 2, now())"
        ),
        {
            "brid": belief_revision_id,
            "cid": claim_id,
            "cvid": claim_version_id,
            "sid": scope_id,
        },
    )

    events = (
        (
            1,
            "ClaimVersionAppended",
            "claim_version",
            claim_version_id,
            {"resource_type": "claim_version", "resource_id": str(claim_version_id)},
        ),
        (
            2,
            "BeliefRevisionAppended",
            "belief_revision",
            belief_revision_id,
            {
                "resource_type": "belief_revision",
                "resource_id": str(belief_revision_id),
            },
        ),
    )
    for event_seq, event_type, aggregate_type, aggregate_id, payload in events:
        conn.execute(
            text(
                "INSERT INTO core.domain_events "
                "(event_seq, event_id, event_type, event_version, aggregate_type, aggregate_id, "
                " scope_id, actor_id, occurred_at, recorded_at, correlation_id, causation_id, "
                " idempotency_key, payload_json, payload_sha256, commit_kind) "
                "VALUES (:eseq, :eid, :etype, 1, :atype, :aagg, :sid, :aid, now(), now(), "
                " NULL, NULL, :idem, :payload, NULL, 'normal')"
            ),
            {
                "eseq": event_seq,
                "eid": uuid.uuid4(),
                "etype": event_type,
                "atype": aggregate_type,
                "aagg": aggregate_id,
                "sid": scope_id,
                "aid": actor_id,
                "idem": f"chain-{event_seq}",
                "payload": _json(payload),
            },
        )
    conn.execute(
        text(
            "INSERT INTO ops.ledger_checkpoints "
            "(checkpoint_name, last_committed_event_seq, updated_at) "
            "VALUES ('canonical', 2, now()) "
            "ON CONFLICT (checkpoint_name) DO UPDATE "
            "SET last_committed_event_seq = EXCLUDED.last_committed_event_seq, "
            "    updated_at = EXCLUDED.updated_at"
        )
    )
    return {
        "scope_id": scope_id,
        "actor_id": actor_id,
        "claim_id": claim_id,
        "claim_version_id": claim_version_id,
        "belief_revision_id": belief_revision_id,
    }


def _build_services(db_engine, tmp_path) -> ProjectionServices:
    staging = LocalStagingStore(tmp_path)
    checkpoints = ProjectionCheckpointStore()
    session_factory = build_session_factory(db_engine)
    projectors = {
        "current_belief": CurrentBeliefProjector(
            staging=staging, projection_version="current_belief-b0001"
        ),
        "search_documents": SearchDocumentProjector(
            staging=staging, projection_version="search_documents-b0001"
        ),
        "graph_edges": GraphEdgeProjector(staging=staging, projection_version="graph-b0001"),
        "embeddings": EmbeddingProjector(
            staging=staging,
            projection_version="embeddings-b0001",
            gateway=DeterministicEmbeddingGateway(dimensions=8),
        ),
        "summaries": SummaryProjector(
            staging=staging,
            projection_version="summaries-b0001",
            model_gateway=DeterministicModelGateway(),
        ),
    }
    session = session_factory()
    try:
        for name, projector in projectors.items():
            identity = projector.identity()
            checkpoints.ensure(
                session,
                name,
                identity.projection_version,
                algorithm_identity=identity.to_json(),
                source_schema_version="1",
                build_id=uuid.uuid4(),
                status=CHECKPOINT_STATUS_SERVING,
                last_event_seq=0,
            )
    finally:
        session.commit()
        session.close()
    return ProjectionServices(
        session_factory=session_factory,
        checkpoints=checkpoints,
        staging=staging,
        projectors=projectors,
        marker=ThreadTxnMarker(),
    )


def _watermarks(db_engine) -> dict[str, int]:
    with db_engine.begin() as conn:
        rows = conn.execute(
            text(
                "SELECT projection_name, last_event_seq FROM ops.projection_checkpoints "
                "WHERE status = 'serving'"
            )
        ).all()
    return {str(name): int(seq) for name, seq in rows}


def test_catch_up_without_projection_name_advances_all_projections(db_engine, tmp_path):
    """无 projection_name 的生产入队形态：5 个投影全部追平账本水位（C1、12.6、13.8-9）。"""
    with db_engine.begin() as conn:
        _seed_projection_world(conn)
    services = _build_services(db_engine, tmp_path)

    payload = {"scanner": "projection_catch_up"}  # 生产入队只有扫描器/水位信息
    result = projection_catch_up_handler(_job_context(payload, services))

    assert {item["projection_name"] for item in result["projections"]} == set(PROJECTION_NAMES)
    assert _watermarks(db_engine) == {name: 2 for name in PROJECTION_NAMES}

    with db_engine.begin() as conn:
        belief_rows = conn.execute(
            text(
                "SELECT count(*) FROM projection.current_beliefs "
                "WHERE projection_version = 'current_belief-b0001'"
            )
        ).scalar_one()
        search_rows = conn.execute(
            text(
                "SELECT count(*) FROM projection.search_documents "
                "WHERE projection_version = 'search_documents-b0001'"
            )
        ).scalar_one()
    assert int(belief_rows) == 1
    assert int(search_rows) >= 1


def test_scheduler_lagging_scan_enqueues_payload_with_projection_name(db_engine, tmp_path):
    """Scheduler 落后投影扫描：按投影＋水位入队，载荷含 projection_name/target_seq（C1）。"""
    with db_engine.begin() as conn:
        _seed_projection_world(conn)
    _build_services(db_engine, tmp_path)  # 建立 5 个 serving checkpoint（水位 0）

    clock = SystemClock()
    queue = PostgresJobQueue(db_engine, clock=clock, idgen=IdGenerator(clock))
    scheduler = TaskScheduler(
        queue=queue,
        engine=db_engine,
        owner_id="test-scheduler",
        clock=clock,
        idgen=IdGenerator(clock),
    )

    lagging = scheduler.lagging_projections()
    assert {name for name, _ in lagging} == set(PROJECTION_NAMES)
    assert all(target == 2 for _, target in lagging)

    first = scheduler.enqueue_lagging_projections()
    assert set(first) == set(PROJECTION_NAMES)
    # 同一投影同一水位重复扫描幂等（去重键按投影＋水位窗口）
    assert scheduler.enqueue_lagging_projections() == first

    with db_engine.begin() as conn:
        rows = conn.execute(
            text(
                "SELECT payload_json, dedupe_key FROM ops.jobs "
                "WHERE job_type = 'projection_catch_up' "
                "AND dedupe_key LIKE 'projection_catch_up:%'"
            )
        ).all()
    assert len(rows) == len(PROJECTION_NAMES)
    for payload_json, dedupe_key in rows:
        payload = dict(payload_json)
        assert payload["projection_name"] in PROJECTION_NAMES
        assert int(payload["target_seq"]) == 2
        assert dedupe_key == f"projection_catch_up:{payload['projection_name']}:2"

    # trigger_scanners 仍保留通用扫描器任务，同时携带落后投影子任务
    triggered = scheduler.trigger_scanners()
    assert "projection_catch_up" in triggered
    with db_engine.begin() as conn:
        count = conn.execute(
            text(
                "SELECT count(*) FROM ops.jobs WHERE job_type = 'projection_catch_up' "
                "AND dedupe_key LIKE 'projection_catch_up:%'"
            )
        ).scalar_one()
    assert int(count) == len(PROJECTION_NAMES)


def test_scheduler_scan_is_noop_without_lag(db_engine, tmp_path):
    """投影已追平或尚无账本水位时不产生追赶任务（12.6）。"""
    clock = SystemClock()
    queue = PostgresJobQueue(db_engine, clock=clock, idgen=IdGenerator(clock))
    scheduler = TaskScheduler(
        queue=queue,
        engine=db_engine,
        owner_id="test-scheduler",
        clock=clock,
        idgen=IdGenerator(clock),
    )
    assert scheduler.lagging_projections() == ()
    assert scheduler.enqueue_lagging_projections() == {}
