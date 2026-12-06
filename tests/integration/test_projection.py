"""投影子系统集成测试（文档 9.1/9.2/6.13/6.15-6/6.15-14、INV-007/019）。

覆盖：三段协议（事务 A 读 → 事务外算 → 事务 B 写，Checkpoint 与投影写同事务）、
Checkpoint 单调与读取一致性（7.5）、staging 复用（9.1）、维度固定校验（6.15-6）、
索引存在性阻断切流（6.15-14/INV-019）。

全程启用 INV-016 回归护栏：Embedding/Model 网关经
`guardrails.wrap_with_txn_guard` 包装，事务段内调用直接抛错。
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from agent_memory.domain.enums import JobType
from agent_memory.domain.errors import (
    AlgorithmIdentityMismatchError,
    InvariantViolationError,
    ProjectionNotReadyError,
)
from agent_memory.domain.ports import LeaseHandle
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.adapters.embedding_gateway import DeterministicEmbeddingGateway
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker, wrap_with_txn_guard
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
from agent_memory.infrastructure.db.session import build_session_factory
from agent_memory.projection.base import ProjectorBatchRunner
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_BUILDING,
    CHECKPOINT_STATUS_SERVING,
    ProjectionCheckpointStore,
)
from agent_memory.projection.embeddings import EmbeddingProjector
from agent_memory.projection.handlers import (
    ProjectionServices,
    index_maintenance_handler,
)
from agent_memory.projection.lexical import GIN_INDEX_NAME, SearchDocumentProjector
from agent_memory.projection.rebuild import BlueGreenRebuilder
from agent_memory.workers.registry import HandlerRegistry, JobContext, JobError

pytestmark = pytest.mark.integration

#: 通用 64 位十六进制哈希占位
HASH = "0" * 64


# --------------------------------------------------------------------------- #
# 播种辅助（最小规范数据 + 规范事件）
# --------------------------------------------------------------------------- #
def _seed_scope_actor(conn, scope_id, actor_id) -> None:
    conn.execute(
        text(
            "INSERT INTO core.scopes "
            "(scope_id, scope_type, name, policy_json, created_event_seq, recorded_at) "
            "VALUES (:sid, 'user', 'proj-test', '{}'::jsonb, 1, now())"
        ),
        {"sid": scope_id},
    )
    conn.execute(
        text(
            "INSERT INTO core.actors "
            "(actor_id, scope_id, actor_type, display_name, external_key, "
            " created_event_seq, recorded_at) "
            "VALUES (:aid, :sid, 'agent', 'tester', 'tester-1', 1, now())"
        ),
        {"aid": actor_id, "sid": scope_id},
    )


def _seed_claim_version(
    conn,
    *,
    scope_id,
    actor_id,
    claim_id,
    claim_version_id,
    event_seq,
    content_text,
) -> None:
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
            " :hash, 'init', NULL, :eseq, now())"
        ),
        {
            "cvid": claim_version_id,
            "cid": claim_id,
            "sid": scope_id,
            "content": content_text,
            "hash": sha256_hex(content_text),
            "eseq": event_seq,
        },
    )


def _insert_event(
    conn, *, event_seq, event_type, aggregate_id, scope_id, actor_id, payload
) -> None:
    conn.execute(
        text(
            "INSERT INTO core.domain_events "
            "(event_seq, event_id, event_type, event_version, aggregate_type, aggregate_id, "
            " scope_id, actor_id, occurred_at, recorded_at, correlation_id, causation_id, "
            " idempotency_key, payload_json, payload_sha256, commit_kind) "
            "VALUES (:eseq, :eid, :etype, 1, 'claim_version', :aid_agg, :sid, :aid, now(), now(), "
            " NULL, NULL, :idem, :payload, NULL, 'normal')"
        ),
        {
            "eseq": event_seq,
            "eid": uuid.uuid4(),
            "etype": event_type,
            "aid_agg": aggregate_id,
            "sid": scope_id,
            "aid": actor_id,
            "idem": f"key-{event_seq}",
            "payload": _json(payload),
        },
    )


def _json(payload: dict) -> str:
    import json

    return json.dumps(payload, ensure_ascii=False)


class _CountingGateway:
    """Embedding 网关装饰：计数 embed 调用（配合 guardrails 护栏使用）。"""

    def __init__(self, inner) -> None:
        self._inner = inner
        self.calls = 0

    @property
    def is_stub(self) -> bool:
        return self._inner.is_stub

    def identity(self):
        return self._inner.identity()

    def embed(self, texts):
        self.calls += 1
        return self._inner.embed(texts)


class _FakeQueue:
    """JobContext 最小队列替身（heartbeat 恒成功）。"""

    def heartbeat(self, handle, *, extend_seconds) -> bool:
        return True


def _job_context(payload: dict, services: ProjectionServices) -> JobContext:
    return JobContext(
        handle=LeaseHandle(
            job_id=str(uuid.uuid4()),
            attempt_id=str(uuid.uuid4()),
            fence_token=1,
            worker_id="test-worker",
        ),
        job_id=str(uuid.uuid4()),
        job_type=JobType.INDEX_MAINTENANCE,
        job_version=1,
        payload=payload,
        scope_id=None,
        correlation_id=None,
        attempt_no=1,
        queue=_FakeQueue(),
        services={"projection_services": services},
    )


@pytest.fixture()
def env(db_engine, tmp_path):
    """投影测试环境：护栏标记、staging、checkpoint、会话工厂。"""
    marker = ThreadTxnMarker()
    staging = LocalStagingStore(tmp_path)
    checkpoints = ProjectionCheckpointStore()
    session_factory = build_session_factory(db_engine)
    return SimpleNamespace(
        engine=db_engine,
        marker=marker,
        staging=staging,
        checkpoints=checkpoints,
        sessions=session_factory,
    )


def _ensure_checkpoint(env, projector) -> None:
    identity = projector.identity()
    session = env.sessions()
    try:
        env.checkpoints.ensure(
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


# --------------------------------------------------------------------------- #
# 1. 三段协议（9.1）
# --------------------------------------------------------------------------- #
def test_three_phase_protocol(env) -> None:
    """事务 A（读）→ 事务外（算）→ 事务 B（写）；Checkpoint 与投影写同事务；staging 清理。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, cv_id = uuid.uuid4(), uuid.uuid4()
    with env.engine.begin() as conn:
        _seed_scope_actor(conn, scope_id, actor_id)
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            event_seq=1,
            content_text="投影三段协议测试内容",
        )
        _insert_event(
            conn,
            event_seq=1,
            event_type="ClaimVersionAppended",
            aggregate_id=cv_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "claim_version", "resource_id": str(cv_id)},
        )

    counting = _CountingGateway(DeterministicEmbeddingGateway(dimensions=8))
    guarded = wrap_with_txn_guard(counting, env.marker)
    projector = EmbeddingProjector(
        staging=env.staging, projection_version="emb-b0001", gateway=guarded
    )
    _ensure_checkpoint(env, projector)

    # 阶段顺序跟踪
    phases: list[str] = []
    orig_read, orig_prepare, orig_apply = (
        projector.read_inputs,
        projector.prepare,
        projector.apply,
    )
    projector.read_inputs = lambda s, ev: (phases.append("A"), orig_read(s, ev))[1]
    projector.prepare = lambda ev, inputs: (phases.append("compute"), orig_prepare(ev, inputs))[1]
    projector.apply = lambda s, b: (phases.append("B"), orig_apply(s, b))[1]

    runner = ProjectorBatchRunner(
        projector=projector,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    result = runner.run_batch()

    # 严格三段顺序；模型调用发生在事务外（护栏未触发即证明）
    assert phases == ["A", "compute", "B"]
    assert counting.calls == 1
    assert result.watermark == 1
    assert result.rows_written == 1

    # Checkpoint 推进到本批最后事件序号
    session = env.sessions()
    try:
        view = env.checkpoints.get(session, "embeddings", "emb-b0001")
    finally:
        session.close()
    assert view is not None and view.last_event_seq == 1

    # 投影行落库（维度固定 8）
    with env.engine.begin() as conn:
        row = conn.execute(
            text(
                "SELECT dimensions, content_hash FROM projection.embeddings "
                "WHERE projection_version = 'emb-b0001'"
            )
        ).one()
    assert int(row[0]) == 8

    # 提交后清理 staging
    assert not env.staging.list_keys()


def test_checkpoint_and_rows_share_transaction(env) -> None:
    """事务 B 失败整体回滚：投影行不落库、Checkpoint 不得单独推进（9.1）。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, cv_id = uuid.uuid4(), uuid.uuid4()
    with env.engine.begin() as conn:
        _seed_scope_actor(conn, scope_id, actor_id)
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            event_seq=1,
            content_text="事务原子性测试",
        )
        _insert_event(
            conn,
            event_seq=1,
            event_type="ClaimVersionAppended",
            aggregate_id=cv_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "claim_version", "resource_id": str(cv_id)},
        )

    guarded = wrap_with_txn_guard(DeterministicEmbeddingGateway(dimensions=8), env.marker)
    projector = EmbeddingProjector(
        staging=env.staging, projection_version="emb-b0001", gateway=guarded
    )
    _ensure_checkpoint(env, projector)

    orig_apply = projector.apply

    def apply_then_fail(session, batch):
        orig_apply(session, batch)
        raise RuntimeError("simulated failure before commit")

    projector.apply = apply_then_fail

    runner = ProjectorBatchRunner(
        projector=projector,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    with pytest.raises(RuntimeError):
        runner.run_batch()

    session = env.sessions()
    try:
        view = env.checkpoints.get(session, "embeddings", "emb-b0001")
    finally:
        session.close()
    assert view is not None and view.last_event_seq == 0  # 不得只推进 Checkpoint
    with env.engine.begin() as conn:
        count = conn.execute(
            text(
                "SELECT count(*) FROM projection.embeddings "
                "WHERE projection_version = 'emb-b0001'"
            )
        ).scalar_one()
    assert int(count) == 0


# --------------------------------------------------------------------------- #
# 2. Checkpoint 单调 + 读取一致性（7.5、INV-007）
# --------------------------------------------------------------------------- #
def test_checkpoint_monotonic(env) -> None:
    """水位只增不减（INV-007）：回退抛错、同值幂等。"""
    store = env.checkpoints
    session = env.sessions()
    try:
        store.ensure(
            session,
            "current_belief",
            "cb-b0001",
            algorithm_identity={"projection_name": "current_belief"},
            source_schema_version="1",
            build_id=uuid.uuid4(),
        )
        store.advance(session, "current_belief", "cb-b0001", last_event_seq=5)
        session.commit()
    finally:
        session.close()

    session = env.sessions()
    try:
        with pytest.raises(InvariantViolationError):
            store.advance(session, "current_belief", "cb-b0001", last_event_seq=3)
        session.rollback()
        # 同值重复推进幂等
        store.advance(session, "current_belief", "cb-b0001", last_event_seq=5)
        store.advance(session, "current_belief", "cb-b0001", last_event_seq=7)
        session.commit()
        view = store.get(session, "current_belief", "cb-b0001")
        assert view is not None and view.last_event_seq == 7
    finally:
        session.close()


def test_read_your_writes_wait_and_common_watermark(env) -> None:
    """read-your-writes 等待与 consistent_snapshot 共同水位（7.5）。"""
    store = env.checkpoints
    session = env.sessions()
    try:
        store.ensure(
            session,
            "current_belief",
            "cb-b0001",
            algorithm_identity={},
            source_schema_version="1",
            build_id=uuid.uuid4(),
            status=CHECKPOINT_STATUS_SERVING,
            last_event_seq=5,
        )
        store.ensure(
            session,
            "embeddings",
            "emb-b0001",
            algorithm_identity={},
            source_schema_version="1",
            build_id=uuid.uuid4(),
            status=CHECKPOINT_STATUS_SERVING,
            last_event_seq=3,
        )
        session.commit()
    finally:
        session.close()

    # 已追平：直接返回
    store.read_your_writes_wait(env.sessions, "current_belief", "cb-b0001", 3, timeout=0.2)

    # 未追平：超时 PROJECTION_NOT_READY
    with pytest.raises(ProjectionNotReadyError):
        store.read_your_writes_wait(
            env.sessions, "current_belief", "cb-b0001", 99, timeout=0.05, poll_interval=0.01
        )

    # consistent_snapshot：取所需投影共同值
    session = env.sessions()
    try:
        common = store.common_watermark(
            session, {"current_belief": None, "embeddings": None}
        )
        assert common == 3
        with pytest.raises(ProjectionNotReadyError):
            store.common_watermark(session, {"no_such_projection": None})
    finally:
        session.close()


# --------------------------------------------------------------------------- #
# 3. staging 复用（9.1：模型已计算但事务失败时可复用）
# --------------------------------------------------------------------------- #
def test_staging_reuse_after_tx_failure(env) -> None:
    """事务 B 失败后重试不重算模型：staging 复用（9.1）。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, cv_id = uuid.uuid4(), uuid.uuid4()
    with env.engine.begin() as conn:
        _seed_scope_actor(conn, scope_id, actor_id)
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            event_seq=1,
            content_text="staging 复用测试内容",
        )
        _insert_event(
            conn,
            event_seq=1,
            event_type="ClaimVersionAppended",
            aggregate_id=cv_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "claim_version", "resource_id": str(cv_id)},
        )

    counting = _CountingGateway(DeterministicEmbeddingGateway(dimensions=8))
    guarded = wrap_with_txn_guard(counting, env.marker)
    projector = EmbeddingProjector(
        staging=env.staging, projection_version="emb-b0001", gateway=guarded
    )
    _ensure_checkpoint(env, projector)

    calls = {"n": 0}
    orig_apply = projector.apply

    def fail_once(session, batch):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("tx B simulated failure")
        return orig_apply(session, batch)

    projector.apply = fail_once

    runner = ProjectorBatchRunner(
        projector=projector,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )

    # 第一次：模型已计算（1 次），事务 B 失败，staging 保留
    with pytest.raises(RuntimeError):
        runner.run_batch()
    assert counting.calls == 1
    assert len(env.staging.list_keys()) == 1

    # 第二次：复用 staging，不重算模型
    result = runner.run_batch()
    assert counting.calls == 1
    assert result.staging_reused == 1
    assert result.staging_computed == 0
    assert result.rows_written == 1
    assert not env.staging.list_keys()


# --------------------------------------------------------------------------- #
# 4. 维度固定校验（6.15-6、10.6）
# --------------------------------------------------------------------------- #
def test_dimension_fixed_per_projection_version(env) -> None:
    """同一 projection_version 维度/算法身份固定；不符抛 INVARIANT_VIOLATION（6.15-6）。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, cv_id = uuid.uuid4(), uuid.uuid4()
    claim_id2, cv_id2 = uuid.uuid4(), uuid.uuid4()
    with env.engine.begin() as conn:
        _seed_scope_actor(conn, scope_id, actor_id)
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            event_seq=1,
            content_text="第一段内容",
        )
        _insert_event(
            conn,
            event_seq=1,
            event_type="ClaimVersionAppended",
            aggregate_id=cv_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "claim_version", "resource_id": str(cv_id)},
        )

    # 版本 1：维度 8（消费事件 1）
    gateway8 = wrap_with_txn_guard(DeterministicEmbeddingGateway(dimensions=8), env.marker)
    projector8 = EmbeddingProjector(
        staging=env.staging, projection_version="emb-b0001", gateway=gateway8
    )
    _ensure_checkpoint(env, projector8)
    runner8 = ProjectorBatchRunner(
        projector=projector8,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    runner8.run_batch()

    # 追加事件 2：同版本换维度 4 的网关 → apply 阻断（6.15-6）
    with env.engine.begin() as conn:
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id2,
            claim_version_id=cv_id2,
            event_seq=2,
            content_text="第二段内容",
        )
        _insert_event(
            conn,
            event_seq=2,
            event_type="ClaimVersionAppended",
            aggregate_id=cv_id2,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "claim_version", "resource_id": str(cv_id2)},
        )

    gateway4 = wrap_with_txn_guard(DeterministicEmbeddingGateway(dimensions=4), env.marker)
    projector4 = EmbeddingProjector(
        staging=env.staging, projection_version="emb-b0001", gateway=gateway4
    )
    runner4 = ProjectorBatchRunner(
        projector=projector4,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    with pytest.raises(InvariantViolationError):
        runner4.run_batch()  # 事件 2 → 4 维向量与既有 8 维行冲突

    # 换模型必须新投影版本（10.6/INV-018）：期望身份不符阻断构造
    with pytest.raises(AlgorithmIdentityMismatchError):
        EmbeddingProjector(
            staging=env.staging,
            projection_version="emb-b0002",
            gateway=gateway4,
            expected_algorithm_identity="vector:local_hash:local_hash-v1:8:l2-v1-stub",
        )


# --------------------------------------------------------------------------- #
# 5. 索引存在性阻断切流（6.15-14/INV-019）
# --------------------------------------------------------------------------- #
def test_index_existence_blocks_cutover(env) -> None:
    """GIN 索引未建成：重建校验失败、版本停留 building、不切流（INV-019）。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, cv_id = uuid.uuid4(), uuid.uuid4()
    with env.engine.begin() as conn:
        _seed_scope_actor(conn, scope_id, actor_id)
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            event_seq=1,
            content_text="词法投影索引校验内容",
        )
        _insert_event(
            conn,
            event_seq=1,
            event_type="ClaimVersionAppended",
            aggregate_id=cv_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "claim_version", "resource_id": str(cv_id)},
        )

    # 模拟索引建设失败：删除 GIN 索引
    with env.engine.begin() as conn:
        conn.execute(text(f"DROP INDEX IF EXISTS projection.{GIN_INDEX_NAME}"))

    try:
        rebuilder = BlueGreenRebuilder(
            projector_factory=lambda version: SearchDocumentProjector(
                staging=env.staging, projection_version=version
            ),
            session_factory=env.sessions,
            checkpoints=env.checkpoints,
            staging=env.staging,
            marker=env.marker,
        )
        report1 = rebuilder.rebuild("search_documents", target_seq=1, switch=True)

        # 校验失败：不切流，新版本停留 building（INV-019）
        assert report1.switched is False
        gin_check = [c for c in report1.validation.checks if c.name == "gin_index_exists"]
        assert gin_check and gin_check[0].passed is False
        session = env.sessions()
        try:
            view = env.checkpoints.get(session, "search_documents", report1.new_version)
        finally:
            session.close()
        assert view is not None and view.status == CHECKPOINT_STATUS_BUILDING

        # INDEX_MAINTENANCE：CREATE INDEX + pg_indexes 验证（6.15-14）
        services = ProjectionServices(
            session_factory=env.sessions,
            checkpoints=env.checkpoints,
            staging=env.staging,
            projectors={},
        )
        payload = {
            "index_name": GIN_INDEX_NAME,
            "ddl": (
                f"CREATE INDEX {GIN_INDEX_NAME} ON projection.search_documents "
                "USING gin (lexical_vector)"
            ),
            "projection_name": "search_documents",
            "projection_version": report1.new_version,
        }
        result = index_maintenance_handler(_job_context(payload, services))
        assert result["exists"] is True

        # 校验结果写回 checkpoint validation_json
        session = env.sessions()
        try:
            view = env.checkpoints.get(session, "search_documents", report1.new_version)
        finally:
            session.close()
        assert view is not None and view.validation.get(f"index:{GIN_INDEX_NAME}") is True

        # 索引就绪后重建可切流
        report2 = rebuilder.rebuild("search_documents", target_seq=1, switch=True)
        assert report2.switched is True
        session = env.sessions()
        try:
            serving = env.checkpoints.serving_version(session, "search_documents")
        finally:
            session.close()
        assert serving == report2.new_version

        # 验证失败路径：索引不存在时 handler 报警式失败（INV-019）
        bad_payload = {"index_name": "ix_no_such_index", "ddl": None}
        with pytest.raises(JobError):
            index_maintenance_handler(_job_context(bad_payload, services))
    finally:
        # 恢复 GIN 索引（迁移结构不被测试破坏）
        with env.engine.begin() as conn:
            exists = conn.execute(
                text(
                    "SELECT count(*) FROM pg_indexes WHERE schemaname = 'projection' "
                    "AND indexname = :idx"
                ),
                {"idx": GIN_INDEX_NAME},
            ).scalar_one()
            if int(exists) == 0:
                conn.execute(
                    text(
                        f"CREATE INDEX {GIN_INDEX_NAME} ON projection.search_documents "
                        "USING gin (lexical_vector)"
                    )
                )


# --------------------------------------------------------------------------- #
# 6. 处理器注册契约（12.1）
# --------------------------------------------------------------------------- #
def test_register_handlers_contract() -> None:
    """register_handlers 注册 PROJECTION_CATCH_UP / EMBEDDING_PREPARE / INDEX_MAINTENANCE。"""
    registry = HandlerRegistry()
    from agent_memory.projection.handlers import register_handlers

    register_handlers(registry)
    registered = set(registry.registered_types())
    assert {
        JobType.PROJECTION_CATCH_UP,
        JobType.EMBEDDING_PREPARE,
        JobType.INDEX_MAINTENANCE,
    } <= registered
