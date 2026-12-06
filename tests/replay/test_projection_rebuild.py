"""投影重建与重复消费回放测试（文档 9.2/9.3；INV-007/008/011/016）。

覆盖：
- 重复消费无重复对象（INV-007：重复对象、边、向量和 Checkpoint 回退数为 0）；
- 同事件同规则重建一致（INV-008：投影抽样哈希一致；INV-011 基础：规范表
  数量与哈希重建前后不变）；
- Tombstone 优先于同批内容（9.2：重建不得让已删除内容复活）；
- 蓝绿切换保留旧版本（9.3：观察窗内旧版本行与 checkpoint 保留）；
- 模型调用不在事务内（INV-016 护栏测试：违规调用被护栏拦截，合规路径全程通过）。
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from agent_memory.domain.errors import InvariantViolationError
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.adapters.embedding_gateway import DeterministicEmbeddingGateway
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker, wrap_with_txn_guard
from agent_memory.infrastructure.adapters.model_gateway import DeterministicModelGateway
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
from agent_memory.infrastructure.db.session import build_session_factory
from agent_memory.projection.base import (
    EventRecord,
    ProjectorBatchRunner,
)
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_OBSERVING,
    CHECKPOINT_STATUS_SERVING,
    ProjectionCheckpointStore,
)
from agent_memory.projection.current_belief import CurrentBeliefProjector
from agent_memory.projection.embeddings import EmbeddingProjector
from agent_memory.projection.graph import GraphEdgeProjector
from agent_memory.projection.rebuild import BlueGreenRebuilder
from agent_memory.projection.summaries import (
    STUB_MODEL_IDENTITY,
    SummaryProjector,
    stub_lineage_degradation,
)

pytestmark = [pytest.mark.replay, pytest.mark.integration]


# --------------------------------------------------------------------------- #
# 播种辅助
# --------------------------------------------------------------------------- #
def _seed_scope_actor(conn, scope_id, actor_id) -> None:
    conn.execute(
        text(
            "INSERT INTO core.scopes "
            "(scope_id, scope_type, name, policy_json, created_event_seq, recorded_at) "
            "VALUES (:sid, 'user', 'replay-test', '{}'::jsonb, 1, now())"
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
    conn, *, scope_id, actor_id, claim_id, claim_version_id, event_seq, content_text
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


def _seed_belief_revision(
    conn, *, scope_id, claim_id, claim_version_id, revision_id, event_seq
) -> None:
    conn.execute(
        text(
            "INSERT INTO core.belief_revisions "
            "(belief_revision_id, claim_id, claim_version_id, scope_id, previous_revision_id, "
            " epistemic_status, verification_status, availability_status, confidence, "
            " calibration_context_id, reason_code, rationale_json, attribution_record_id, "
            " event_seq, recorded_at) "
            "VALUES (:rid, :cid, :cvid, :sid, NULL, 'supported', 'unverified', 'active', "
            " NULL, NULL, 'init', '{}'::jsonb, NULL, :eseq, now())"
        ),
        {
            "rid": revision_id,
            "cid": claim_id,
            "cvid": claim_version_id,
            "sid": scope_id,
            "eseq": event_seq,
        },
    )


def _insert_event(conn, *, event_seq, event_type, aggregate_type, aggregate_id, scope_id,
                  actor_id, payload) -> None:
    import json

    conn.execute(
        text(
            "INSERT INTO core.domain_events "
            "(event_seq, event_id, event_type, event_version, aggregate_type, aggregate_id, "
            " scope_id, actor_id, occurred_at, recorded_at, correlation_id, causation_id, "
            " idempotency_key, payload_json, payload_sha256, commit_kind) "
            "VALUES (:eseq, :eid, :etype, 1, :aggtype, :aid_agg, :sid, :aid, now(), now(), "
            " NULL, NULL, :idem, :payload, NULL, 'normal')"
        ),
        {
            "eseq": event_seq,
            "eid": uuid.uuid4(),
            "etype": event_type,
            "aggtype": aggregate_type,
            "aid_agg": aggregate_id,
            "sid": scope_id,
            "aid": actor_id,
            "idem": f"key-{event_seq}",
            "payload": json.dumps(payload, ensure_ascii=False),
        },
    )


@pytest.fixture()
def env(db_engine, tmp_path):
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


def _ensure_checkpoint(env, projector, *, status=CHECKPOINT_STATUS_SERVING) -> None:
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
            status=status,
        )
        session.commit()
    finally:
        session.close()


def _count(env, sql: str, **params) -> int:
    with env.engine.begin() as conn:
        return int(conn.execute(text(sql), params).scalar_one())


# --------------------------------------------------------------------------- #
# 1. 重复消费无重复对象（INV-007）
# --------------------------------------------------------------------------- #
def test_duplicate_consumption_no_duplicates(env) -> None:
    """重复消费同一事件：无重复对象/边/向量，Checkpoint 不回退（INV-007）。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, cv_id = uuid.uuid4(), uuid.uuid4()
    revision_id = uuid.uuid4()
    with env.engine.begin() as conn:
        _seed_scope_actor(conn, scope_id, actor_id)
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            event_seq=1,
            content_text="重复消费去重内容",
        )
        _seed_belief_revision(
            conn,
            scope_id=scope_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            revision_id=revision_id,
            event_seq=2,
        )
        _insert_event(
            conn,
            event_seq=2,
            event_type="BeliefRevisionAppended",
            aggregate_type="belief_revision",
            aggregate_id=revision_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "belief_revision", "resource_id": str(revision_id)},
        )

    # CurrentBelief：同一事件的手工 batch 重复 apply 两次 → 仍只有一行
    projector = CurrentBeliefProjector(staging=env.staging, projection_version="cb-b0001")
    _ensure_checkpoint(env, projector)
    event = EventRecord(
        event_seq=2,
        event_id=uuid.uuid4(),
        event_type="BeliefRevisionAppended",
        event_version=1,
        aggregate_type="belief_revision",
        aggregate_id=revision_id,
        scope_id=scope_id,
        actor_id=actor_id,
        recorded_at=datetime.now(timezone.utc),
        payload={"resource_type": "belief_revision", "resource_id": str(revision_id)},
    )
    session = env.sessions()
    try:
        inputs = projector.read_inputs(session, [event])
        session.commit()
    finally:
        session.close()
    batch = projector.prepare([event], inputs)
    for _ in range(2):
        s = env.sessions()
        try:
            projector.apply(s, batch)
            s.commit()
        finally:
            s.close()
    assert _count(
        env,
        "SELECT count(*) FROM projection.current_beliefs WHERE projection_version = 'cb-b0001'",
    ) == 1

    # Embedding：同一 batch 重复 apply → 向量不重复
    guarded = wrap_with_txn_guard(DeterministicEmbeddingGateway(dimensions=8), env.marker)
    emb = EmbeddingProjector(staging=env.staging, projection_version="emb-b0001", gateway=guarded)
    _ensure_checkpoint(env, emb)
    claim_event = EventRecord(
        event_seq=1,
        event_id=uuid.uuid4(),
        event_type="ClaimVersionAppended",
        event_version=1,
        aggregate_type="claim_version",
        aggregate_id=cv_id,
        scope_id=scope_id,
        actor_id=actor_id,
        recorded_at=datetime.now(timezone.utc),
        payload={"resource_type": "claim_version", "resource_id": str(cv_id)},
    )
    session = env.sessions()
    try:
        emb_inputs = emb.read_inputs(session, [claim_event])
        session.commit()
    finally:
        session.close()
    emb_batch = emb.prepare([claim_event], emb_inputs)
    for _ in range(2):
        s = env.sessions()
        try:
            emb.apply(s, emb_batch)
            s.commit()
        finally:
            s.close()
    assert _count(
        env,
        "SELECT count(*) FROM projection.embeddings WHERE projection_version = 'emb-b0001'",
    ) == 1

    # Graph：同一事件重复 apply → 边不重复（两端+边类型+来源事件+版本去重）
    link_id = uuid.uuid4()
    with env.engine.begin() as conn:
        # 先建真实片段（evidence_links.segment_id 外键要求）
        conn.execute(
            text(
                "INSERT INTO core.artifacts "
                "(artifact_id, scope_id, artifact_type, media_type, sha256, size_bytes, "
                " storage_key, encryption_json, original_name, captured_at, parser_version, "
                " event_seq, recorded_at) "
                "VALUES (:aid, :sid, 'file', 'text/plain', :hash, 1, 'objects/aa/bb', "
                " NULL, NULL, now(), NULL, 1, now())"
            ),
            {"aid": (artifact_id := uuid.uuid4()), "sid": scope_id, "hash": sha256_hex("seg")},
        )
        conn.execute(
            text(
                "INSERT INTO core.artifact_segments "
                "(segment_id, artifact_id, scope_id, segment_ordinal, locator_json, "
                " content_text, content_sha256, normalization_version, observed_at, "
                " event_seq, recorded_at) "
                "VALUES (:sid_seg, :aid, :sid, 0, '{}'::jsonb, '片段正文', :hash, 'v1', "
                " now(), 3, now())"
            ),
            {
                "sid_seg": (segment_id := uuid.uuid4()),
                "aid": artifact_id,
                "sid": scope_id,
                "hash": sha256_hex("片段正文"),
            },
        )
        conn.execute(
            text(
                "INSERT INTO core.evidence_links "
                "(evidence_link_id, link_group_id, previous_link_id, claim_version_id, "
                " segment_id, scope_id, polarity, directness, evidence_role, assertion_status, "
                " source_group_id, rationale_json, observed_at, event_seq, recorded_at) "
                "VALUES (:lid, :lid, NULL, :cvid, :seg, :sid, 'supports', 'direct', "
                " 'observation', 'active', NULL, '{}'::jsonb, NULL, 4, now())"
            ),
            {"lid": link_id, "cvid": cv_id, "seg": segment_id, "sid": scope_id},
        )
    graph = GraphEdgeProjector(staging=env.staging, projection_version="gr-b0001")
    _ensure_checkpoint(env, graph)
    link_event = EventRecord(
        event_seq=4,
        event_id=uuid.uuid4(),
        event_type="EvidenceLinkAdded",
        event_version=1,
        aggregate_type="evidence_link",
        aggregate_id=link_id,
        scope_id=scope_id,
        actor_id=actor_id,
        recorded_at=datetime.now(timezone.utc),
        payload={"resource_type": "evidence_link", "resource_id": str(link_id)},
    )
    session = env.sessions()
    try:
        gr_inputs = graph.read_inputs(session, [link_event])
        session.commit()
    finally:
        session.close()
    gr_batch = graph.prepare([link_event], gr_inputs)
    for _ in range(2):
        s = env.sessions()
        try:
            graph.apply(s, gr_batch)
            s.commit()
        finally:
            s.close()
    assert _count(
        env,
        "SELECT count(*) FROM projection.graph_edges WHERE projection_version = 'gr-b0001'",
    ) == 2  # derived_from + supports 各一条，重复 apply 不翻倍

    # 重复 run_batch：不重复建边、Checkpoint 只进不退（INV-007）
    runner = ProjectorBatchRunner(
        projector=graph,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    result = runner.run_batch()
    assert result.rows_written == 0
    session = env.sessions()
    try:
        view = env.checkpoints.get(session, "graph_edges", "gr-b0001")
    finally:
        session.close()
    assert view is not None and view.last_event_seq == 2  # 消费到批末事件（不回退）
    assert _count(
        env,
        "SELECT count(*) FROM projection.graph_edges WHERE projection_version = 'gr-b0001'",
    ) == 2  # 重复消费不翻倍


# --------------------------------------------------------------------------- #
# 2. 同事件同规则重建一致（INV-008）+ 规范指纹不变（INV-011 基础）
# --------------------------------------------------------------------------- #
def test_rebuild_same_events_same_rules(env) -> None:
    """同事件同规则重建：投影抽样哈希一致；规范表数量与哈希重建前后不变。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, cv_id = uuid.uuid4(), uuid.uuid4()
    revision_id = uuid.uuid4()
    with env.engine.begin() as conn:
        _seed_scope_actor(conn, scope_id, actor_id)
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            event_seq=1,
            content_text="重建一致性内容 alpha",
        )
        _seed_belief_revision(
            conn,
            scope_id=scope_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            revision_id=revision_id,
            event_seq=2,
        )
        _insert_event(
            conn,
            event_seq=1,
            event_type="ClaimVersionAppended",
            aggregate_type="claim_version",
            aggregate_id=cv_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "claim_version", "resource_id": str(cv_id)},
        )
        _insert_event(
            conn,
            event_seq=2,
            event_type="BeliefRevisionAppended",
            aggregate_type="belief_revision",
            aggregate_id=revision_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "belief_revision", "resource_id": str(revision_id)},
        )

    def lexical_factory(version):
        from agent_memory.projection.lexical import SearchDocumentProjector

        return SearchDocumentProjector(staging=env.staging, projection_version=version)

    rebuilder = BlueGreenRebuilder(
        projector_factory=lexical_factory,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    report1 = rebuilder.rebuild("search_documents", target_seq=2, switch=False)
    report2 = rebuilder.rebuild("search_documents", target_seq=2, switch=False)
    assert report1.validation.ok and report2.validation.ok

    # INV-011 基础：重建前后规范表数量与哈希不变
    assert report1.fingerprint_before == report1.fingerprint_after
    assert report2.fingerprint_before == report2.fingerprint_after

    def row_hashes(version: str) -> set[str]:
        with env.engine.begin() as conn:
            rows = conn.execute(
                text(
                    "SELECT target_id::text, target_version_id::text, normalized_text "
                    "FROM projection.search_documents WHERE projection_version = :v"
                ),
                {"v": version},
            ).all()
        return {sha256_hex(f"{r[0]}|{r[1]}|{r[2]}") for r in rows}

    # INV-008：同事件同规则重建，投影抽样哈希一致
    h1, h2 = row_hashes(report1.new_version), row_hashes(report2.new_version)
    assert h1 and h1 == h2

    # CurrentBelief 同样一致
    cb_rebuilder = BlueGreenRebuilder(
        projector_factory=lambda v: CurrentBeliefProjector(
            staging=env.staging, projection_version=v
        ),
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    cb1 = cb_rebuilder.rebuild("current_belief", target_seq=2, switch=False)
    cb2 = cb_rebuilder.rebuild("current_belief", target_seq=2, switch=False)
    assert cb1.validation.ok and cb2.validation.ok

    def belief_states(version: str) -> set[tuple]:
        with env.engine.begin() as conn:
            rows = conn.execute(
                text(
                    "SELECT claim_id::text, epistemic_status, verification_status, "
                    "availability_status FROM projection.current_beliefs "
                    "WHERE projection_version = :v"
                ),
                {"v": version},
            ).all()
        return {tuple(r) for r in rows}

    assert belief_states(cb1.new_version) == belief_states(cb2.new_version)


# --------------------------------------------------------------------------- #
# 3. Tombstone 优先于同批内容（9.2）
# --------------------------------------------------------------------------- #
def test_tombstone_wins_over_same_batch_content(env) -> None:
    """同批较早内容 + 删除事件：删除优先生效，重建不得复活（9.2）。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, cv_id = uuid.uuid4(), uuid.uuid4()
    revision_id = uuid.uuid4()
    with env.engine.begin() as conn:
        _seed_scope_actor(conn, scope_id, actor_id)
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            event_seq=5,
            content_text="将被删除的内容",
        )
        _seed_belief_revision(
            conn,
            scope_id=scope_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            revision_id=revision_id,
            event_seq=5,
        )
        # 内容事件（较早）
        _insert_event(
            conn,
            event_seq=5,
            event_type="BeliefRevisionAppended",
            aggregate_type="belief_revision",
            aggregate_id=revision_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "belief_revision", "resource_id": str(revision_id)},
        )
        _insert_event(
            conn,
            event_seq=6,
            event_type="ClaimVersionAppended",
            aggregate_type="claim_version",
            aggregate_id=cv_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "claim_version", "resource_id": str(cv_id)},
        )
        # 删除事件（同批较后）
        _insert_event(
            conn,
            event_seq=7,
            event_type="ContentDeleted",
            aggregate_type="claim",
            aggregate_id=claim_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"target_type": "claim", "target_token": str(claim_id)},
        )

    projector = CurrentBeliefProjector(staging=env.staging, projection_version="cb-b0001")
    _ensure_checkpoint(env, projector)
    runner = ProjectorBatchRunner(
        projector=projector,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
        batch_size=100,  # 三事件同批
    )
    runner.run_batch()

    # Tombstone 优先于同批较早内容：不得产生投影行
    assert _count(
        env,
        "SELECT count(*) FROM projection.current_beliefs WHERE projection_version = 'cb-b0001'",
    ) == 0

    # 词法投影同样不复活
    from agent_memory.projection.lexical import SearchDocumentProjector

    lex = SearchDocumentProjector(staging=env.staging, projection_version="lex-b0001")
    _ensure_checkpoint(env, lex)
    lex_runner = ProjectorBatchRunner(
        projector=lex,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
        batch_size=100,
    )
    lex_runner.run_batch()
    assert _count(
        env,
        "SELECT count(*) FROM projection.search_documents WHERE projection_version = 'lex-b0001'",
    ) == 0

    # 重建（从空回放同一批事件）同样不得复活
    rebuilder = BlueGreenRebuilder(
        projector_factory=lambda v: CurrentBeliefProjector(
            staging=env.staging, projection_version=v
        ),
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    report = rebuilder.rebuild("current_belief", target_seq=7, switch=True)
    assert report.validation.ok
    assert _count(
        env,
        "SELECT count(*) FROM projection.current_beliefs WHERE projection_version = :v",
        v=report.new_version,
    ) == 0


# --------------------------------------------------------------------------- #
# 4. 蓝绿切换保留旧版本（9.3）
# --------------------------------------------------------------------------- #
def test_blue_green_switch_keeps_old_version(env) -> None:
    """切换后旧版本行与 checkpoint 在观察窗内保留（9.3）。"""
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
            content_text="蓝绿切换内容",
        )
        _insert_event(
            conn,
            event_seq=1,
            event_type="ClaimVersionAppended",
            aggregate_type="claim_version",
            aggregate_id=cv_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "claim_version", "resource_id": str(cv_id)},
        )

    from agent_memory.projection.lexical import SearchDocumentProjector

    rebuilder = BlueGreenRebuilder(
        projector_factory=lambda v: SearchDocumentProjector(
            staging=env.staging, projection_version=v
        ),
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    report1 = rebuilder.rebuild("search_documents", target_seq=1, switch=True)
    assert report1.switched is True and report1.old_version is None

    report2 = rebuilder.rebuild("search_documents", target_seq=1, switch=True)
    assert report2.switched is True and report2.old_version == report1.new_version

    session = env.sessions()
    try:
        serving = env.checkpoints.serving_version(session, "search_documents")
        old_view = env.checkpoints.get(session, "search_documents", report1.new_version)
    finally:
        session.close()
    assert serving == report2.new_version
    assert old_view is not None and old_view.status == CHECKPOINT_STATUS_OBSERVING

    # 观察窗内旧版本投影行保留（6.15-12：切换前保留旧版本）
    for version in (report1.new_version, report2.new_version):
        assert (
            _count(
                env,
                "SELECT count(*) FROM projection.search_documents "
                "WHERE projection_version = :v",
                v=version,
            )
            == 1
        )
    assert report2.keep_old_until is not None


# --------------------------------------------------------------------------- #
# 5. 模型调用不在事务内（INV-016 护栏测试）+ Summary stub 谱系
# --------------------------------------------------------------------------- #
def test_model_calls_outside_transactions(env) -> None:
    """INV-016：事务段内网关调用被护栏拦截；合规路径全程通过且 stub 谱系可见。"""
    # 5a. 护栏直接拦截：标记打开时调用网关抛错
    guarded = wrap_with_txn_guard(DeterministicEmbeddingGateway(dimensions=4), env.marker)
    env.marker.set()
    try:
        with pytest.raises(InvariantViolationError):
            guarded.embed(["违规调用"])
    finally:
        env.marker.clear()
    assert guarded.embed(["合规调用"])  # 标记清除后正常

    # 5b. 违规投影器：事务 A 内调用网关 → Runner 抛错（护栏生效）
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, cv_id = uuid.uuid4(), uuid.uuid4()
    revision_id = uuid.uuid4()
    with env.engine.begin() as conn:
        _seed_scope_actor(conn, scope_id, actor_id)
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            event_seq=1,
            content_text="护栏测试内容",
        )
        _seed_belief_revision(
            conn,
            scope_id=scope_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            revision_id=revision_id,
            event_seq=2,
        )
        _insert_event(
            conn,
            event_seq=2,
            event_type="BeliefRevisionAppended",
            aggregate_type="belief_revision",
            aggregate_id=revision_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "belief_revision", "resource_id": str(revision_id)},
        )

    projector = CurrentBeliefProjector(staging=env.staging, projection_version="cb-b0001")
    _ensure_checkpoint(env, projector)
    orig_read = projector.read_inputs

    def evil_read(session, events):
        guarded.embed(["事务内违规"])  # INV-016 违规点
        return orig_read(session, events)

    projector.read_inputs = evil_read
    runner = ProjectorBatchRunner(
        projector=projector,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    with pytest.raises(InvariantViolationError):
        runner.run_batch()

    # 5c. 合规路径：Summary 经 ModelGateway（护栏外）生成，stub 谱系标记可见
    artifact_id, segment_id = uuid.uuid4(), uuid.uuid4()
    with env.engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO core.artifacts "
                "(artifact_id, scope_id, artifact_type, media_type, sha256, size_bytes, "
                " storage_key, encryption_json, original_name, captured_at, parser_version, "
                " event_seq, recorded_at) "
                "VALUES (:aid, :sid, 'file', 'text/plain', :hash, 1, 'objects/aa/cc', "
                " NULL, NULL, now(), NULL, 3, now())"
            ),
            {"aid": artifact_id, "sid": scope_id, "hash": sha256_hex("summary-src")},
        )
        conn.execute(
            text(
                "INSERT INTO core.artifact_segments "
                "(segment_id, artifact_id, scope_id, segment_ordinal, locator_json, "
                " content_text, content_sha256, normalization_version, observed_at, "
                " event_seq, recorded_at) "
                "VALUES (:seg, :aid, :sid, 0, '{}'::jsonb, '待摘要片段', :hash, 'v1', "
                " now(), 4, now())"
            ),
            {"seg": segment_id, "aid": artifact_id, "sid": scope_id, "hash": sha256_hex("x")},
        )
        _insert_event(
            conn,
            event_seq=4,
            event_type="SegmentRecorded",
            aggregate_type="artifact_segment",
            aggregate_id=segment_id,
            scope_id=scope_id,
            actor_id=actor_id,
            payload={"resource_type": "artifact_segment", "resource_id": str(segment_id)},
        )

    model = wrap_with_txn_guard(DeterministicModelGateway(), env.marker)
    summary = SummaryProjector(
        staging=env.staging, projection_version="sm-b0001", model_gateway=model
    )
    _ensure_checkpoint(env, summary)
    sm_runner = ProjectorBatchRunner(
        projector=summary,
        session_factory=env.sessions,
        checkpoints=env.checkpoints,
        staging=env.staging,
        marker=env.marker,
    )
    result = sm_runner.run_batch()
    assert result.rows_written == 1

    with env.engine.begin() as conn:
        row = conn.execute(
            text(
                "SELECT model_identity, summary_hash, source_manifest_json, omissions_json "
                "FROM projection.summaries WHERE projection_version = 'sm-b0001'"
            )
        ).one()
    # stub 谱系标记（5.5/INV-017）与来源锚定（6.12）
    assert row[0] == STUB_MODEL_IDENTITY == "deterministic_stub"
    assert row[2] and row[2][0]["segment_id"] == str(segment_id)
    assert row[3].get("stub_lineage") is True

    # 能力降级可见（9.4）
    degradation = stub_lineage_degradation(row[0])
    assert degradation is not None and degradation["mode"] == "deterministic_stub"

    # 投影自身校验通过
    session = env.sessions()
    try:
        report = summary.validate(session)
        session.commit()
    finally:
        session.close()
    assert report.ok
