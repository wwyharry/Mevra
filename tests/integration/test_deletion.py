"""授权删除集成测试（文档 15.4—15.6、6.10、12.1、19.5 删除与恢复）。

覆盖：选择器解析为确定对象清单（解析水位落库）、R4 批量删除明确用户授权、
删除传播十步（派生副本/规范载荷/事件脱敏/Tombstone/ContentDeleted）、
幸存对象重算与唯一依据撤回（纠正链）、完成报告只在全部必需项成功后生成、
DeletionItem 幂等续跑、判断快照全依据删除脱敏、删除报告查询。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    CaptureArtifactRequest,
    CreateClaimRequest,
    RecomputeBeliefRequest,
    RequestDeletionRequest,
    DeletionSelector,
)
from agent_memory.application.services.deletion_commands import (
    BULK_OBJECT_THRESHOLD,
    DeletionCommandService,
    requires_explicit_authorization,
)
from agent_memory.domain.errors import ResourceNotFoundError, ValidationError
from agent_memory.domain.value_objects import content_hash, normalize_text
from agent_memory.deletion.handlers import handle_delete_content
from agent_memory.deletion.propagation import (
    CLEARED_SHA256,
    REQUEST_STATUS_COMPLETED,
    REQUEST_STATUS_FAILED,
)
from agent_memory.workers.registry import JobContext, JobType
from integration import (
    app_env,
    b64,
    command_service,
    register_user_actor,
    seed_scope_actor,
    seed_source,
    truncate_all,
)

pytestmark = pytest.mark.integration

HASH64 = "0" * 64
SEGMENT_TEXT = "实测水沸点 100 摄氏度。"
SEGMENT2_TEXT = "复测水沸点 100 摄氏度。"


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    truncate_all(db_engine)
    yield


@dataclass
class _World:
    env: object
    scope_id: str
    actor_id: str
    source_id: str
    artifact_id: str
    storage_key: str
    segment_id: str
    claim_id: str
    claim_version_id: str
    evidence_link_id: str
    belief_revision_id: str
    claim2_id: str
    claim2_version_id: str
    artifact2_id: str
    segment2_id: str
    claim2_revision_id: str
    knowledge_seq: int
    user_actor_id: str = ""


def _insert_segment(env, *, artifact_id: str, scope_id: str, content: str) -> str:
    segment_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.artifact_segments"
                " (segment_id, artifact_id, scope_id, segment_ordinal, locator_json,"
                "  content_text, content_sha256, normalization_version, event_seq, recorded_at)"
                " VALUES (:sid, :aid, :scid, 1, '{}'::jsonb, :content, :hash,"
                "  'segment-norm-v1', 1, now())"
            ),
            {
                "sid": segment_id,
                "aid": artifact_id,
                "scid": scope_id,
                "content": content,
                "hash": content_hash(normalize_text(content)),
            },
        )
        session.commit()
    return segment_id


def _seed_world(env) -> _World:
    """预置删除测试世界：单依据 Claim1 + 双依据 Claim2 + 派生副本 + 上下文包。"""
    svc = command_service(env)
    scope_id, actor_id = seed_scope_actor(svc, env)
    user_actor_id = register_user_actor(svc, scope_id=scope_id, acting_actor_id=actor_id)
    source_id = seed_source(svc, scope_id, actor_id)

    def _capture(content: str) -> tuple[str, str, str]:
        artifact_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"art-{uuid.uuid4()}",
                source_id=source_id,
                media_type="text/plain",
                content_base64=b64(content.encode("utf-8")),
                original_name="secret-note.txt",
            )
        ).resource_ids["artifact_id"]
        with env.session_factory() as session:
            row = session.execute(
                text("SELECT storage_key FROM core.artifacts WHERE artifact_id = :a"),
                {"a": artifact_id},
            ).first()
            storage_key = str(row[0])
        segment_id = _insert_segment(
            env, artifact_id=artifact_id, scope_id=scope_id, content=content
        )
        return artifact_id, segment_id, storage_key

    artifact_id, segment_id, storage_key = _capture(SEGMENT_TEXT)
    artifact2_id, segment2_id, _ = _capture(SEGMENT2_TEXT)

    def _claim(content: str) -> tuple[str, str]:
        out = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"claim-{uuid.uuid4()}",
                subject_key="水",
                content_text=content,
                content_json={"subject": "水"},
            )
        ).resource_ids
        return out["claim_id"], out["claim_version_id"]

    claim_id, claim_version_id = _claim("水在 100 摄氏度沸腾。")
    claim2_id, claim2_version_id = _claim("水沸点可重复观测。")

    def _link(claim_version_id: str, segment_id: str) -> str:
        return svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"link-{uuid.uuid4()}",
                claim_version_id=claim_version_id,
                segment_id=segment_id,
                polarity="supports",
                directness="direct",
            )
        ).resource_ids["evidence_link_id"]

    evidence_link_id = _link(claim_version_id, segment_id)
    _link(claim2_version_id, segment_id)
    _link(claim2_version_id, segment2_id)

    belief_revision_id = svc.recompute_belief(
        RecomputeBeliefRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"recompute-{uuid.uuid4()}",
            claim_id=claim_id,
        )
    ).resource_ids["belief_revision_id"]
    claim2_revision_id = svc.recompute_belief(
        RecomputeBeliefRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"recompute-{uuid.uuid4()}",
            claim_id=claim2_id,
        )
    ).resource_ids["belief_revision_id"]
    knowledge_seq = env.ledger.last_committed_event_seq

    _seed_derived_copies(env, scope_id=scope_id, segment_id=segment_id, claim_id=claim_id)
    return _World(
        env=env,
        scope_id=scope_id,
        actor_id=actor_id,
        source_id=source_id,
        artifact_id=artifact_id,
        storage_key=storage_key,
        segment_id=segment_id,
        claim_id=claim_id,
        claim_version_id=claim_version_id,
        evidence_link_id=evidence_link_id,
        belief_revision_id=belief_revision_id,
        claim2_id=claim2_id,
        claim2_version_id=claim2_version_id,
        artifact2_id=artifact2_id,
        segment2_id=segment2_id,
        claim2_revision_id=claim2_revision_id,
        knowledge_seq=knowledge_seq,
        user_actor_id=user_actor_id,
    )


def _seed_derived_copies(env, *, scope_id: str, segment_id: str, claim_id: str) -> None:
    """派生副本：全文/向量/图/摘要/上下文包 + 条目引用 + 检索 Trace。"""
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO projection.search_documents"
                " (projection_version, search_document_id, scope_id, target_type, target_id,"
                "  target_version_id, content_text, normalized_text, lexical_vector,"
                "  tokenizer_version, algorithm_identity, source_segment_id,"
                "  availability_status, valid_range, recorded_at, last_event_seq)"
                " VALUES ('lex-v1', :sdid, :sid, 'segment', :tid, NULL, :content, :content,"
                "  to_tsvector('simple', :content), 'jieba-v1', 'lex-v1', :tid,"
                "  'active', '(,)'::tstzrange, now(), 1)"
            ),
            {"sdid": uuid.uuid4(), "sid": scope_id, "tid": segment_id, "content": SEGMENT_TEXT},
        )
        session.execute(
            text(
                "INSERT INTO projection.embeddings"
                " (projection_version, embedding_id, scope_id, target_type, target_id,"
                "  target_version_id, source_segment_id, embedding_model, model_revision,"
                "  dimensions, normalization_version, vector, content_hash, last_event_seq,"
                "  created_at)"
                " VALUES ('vec-v1', :eid, :sid, 'segment', :tid, NULL, :tid,"
                "  'stub-model', 'v1', 3, 'l2-v1', CAST(:vec AS vector), :hash, 1, now())"
            ),
            {
                "eid": uuid.uuid4(),
                "sid": scope_id,
                "tid": segment_id,
                "vec": "[0.1,0.2,0.3]",
                "hash": HASH64,
            },
        )
        session.execute(
            text(
                "INSERT INTO projection.graph_edges"
                " (projection_version, graph_edge_id, scope_id, from_type, from_id,"
                "  edge_type, to_type, to_id, source_event_seq, valid_range, last_event_seq)"
                " VALUES ('g-v1', :gid, :sid, 'claim', :cid, 'used_in', 'segment', :tid,"
                "  1, '(,)'::tstzrange, 1)"
            ),
            {"gid": uuid.uuid4(), "sid": scope_id, "cid": claim_id, "tid": segment_id},
        )
        session.execute(
            text(
                "INSERT INTO projection.summaries"
                " (summary_id, projection_version, scope_id, target_type, target_id,"
                "  target_version_id, summary_text, summary_hash, template_version,"
                "  model_identity, source_manifest_json, coverage_json, omissions_json,"
                "  last_event_seq, created_at)"
                " VALUES (:mid, 'sum-v1', :sid, 'segment', :tid, NULL, :stext, :hash,"
                "  'tpl-v1', 'stub-model', '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, 1, now())"
            ),
            {
                "mid": uuid.uuid4(),
                "sid": scope_id,
                "tid": segment_id,
                "stext": "摘要：" + SEGMENT_TEXT,
                "hash": HASH64,
            },
        )
        pkg_id = uuid.uuid4()
        session.execute(
            text(
                "INSERT INTO projection.context_packages"
                " (context_package_id, scope_id, request_hash, query_type, knowledge_seq,"
                "  world_as_of, consistency_mode, package_json, package_hash,"
                "  projection_watermarks_json, token_count, created_at, expires_at)"
                " VALUES (:cpid, :sid, :h1, 'research', 1, NULL, 'canonical',"
                "  :pkg, :h2, '{}'::jsonb, 1, now(), NULL)"
            ),
            {
                "cpid": pkg_id,
                "sid": scope_id,
                "h1": HASH64,
                "h2": HASH64,
                "pkg": '{"items": [{"target_id": "%s", "text": "%s"}]}'
                % (segment_id, SEGMENT_TEXT),
            },
        )
        session.execute(
            text(
                "INSERT INTO projection.package_item_refs"
                " (ref_id, context_package_id, scope_id, target_type, target_id,"
                "  target_version_id, item_role, created_at)"
                " VALUES (:rid, :cpid, :sid, 'segment', :tid, NULL, 'evidence', now())"
            ),
            {"rid": uuid.uuid4(), "cpid": pkg_id, "sid": scope_id, "tid": segment_id},
        )
        session.execute(
            text(
                "INSERT INTO projection.retrieval_traces"
                " (trace_id, context_package_id, scope_id, query_hash, recall_plan_json,"
                "  candidates_json, fusion_json, filter_results_json, expansion_json,"
                "  budget_json, omissions_json, timings_json, algorithm_versions_json,"
                "  created_at)"
                " VALUES (:tid, :cpid, :sid, :qh, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,"
                "  '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,"
                "  '{}'::jsonb, now())"
            ),
            {"tid": uuid.uuid4(), "cpid": pkg_id, "sid": scope_id, "qh": HASH64},
        )
        session.commit()


def _insert_package(env, scope_id: str, knowledge_seq: int = 1) -> str:
    """插入空 ContextPackage（判断冻结依据用）。"""
    package_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO projection.context_packages"
                " (context_package_id, scope_id, request_hash, query_type, knowledge_seq,"
                "  world_as_of, consistency_mode, package_json, package_hash,"
                "  projection_watermarks_json, token_count, created_at, expires_at)"
                " VALUES (:cpid, :sid, :h1, 'research', :kseq, NULL, 'canonical',"
                "  '{}'::jsonb, :h2, '{}'::jsonb, 0, now(), NULL)"
            ),
            {
                "cpid": package_id,
                "sid": scope_id,
                "h1": HASH64,
                "h2": HASH64,
                "kseq": knowledge_seq,
            },
        )
        session.commit()
    return package_id


def _service(env) -> DeletionCommandService:
    return DeletionCommandService(env)


def _request(world: _World, **kwargs) -> RequestDeletionRequest:
    defaults = dict(
        scope_id=world.scope_id,
        actor_id=world.actor_id,
        idempotency_key=f"del-{uuid.uuid4()}",
        selector=DeletionSelector(target_type="artifact", target_id=world.artifact_id),
        deletion_type="artifact",
    )
    defaults.update(kwargs)
    return RequestDeletionRequest(**defaults)


def _job_ctx(env, payload: dict, **services) -> JobContext:
    class _Q:
        def heartbeat(self, handle, *, extend_seconds):  # noqa: ANN001
            return True

    from agent_memory.domain.ports import LeaseHandle

    handle = LeaseHandle(
        job_id=str(uuid.uuid4()),
        attempt_id=str(uuid.uuid4()),
        fence_token=1,
        worker_id="w1",
    )
    return JobContext(
        handle=handle,
        job_id=handle.job_id,
        job_type=JobType.DELETE_CONTENT,
        job_version=1,
        payload=payload,
        scope_id=payload.get("scope_id"),
        correlation_id=None,
        attempt_no=1,
        queue=_Q(),
        model_gateway=None,
        services={"app_env": env, **services},
    )


def _count(env, sql: str, **params) -> int:
    with env.session_factory() as session:
        return int(session.execute(text(sql), params).scalar_one())


# --------------------------------------------------------------------------- #
# 1. 删除请求：确定清单 + 条目 + 任务持久化（15.4）
# --------------------------------------------------------------------------- #
def test_request_deletion_persists_request_items_and_job(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        outcome = _service(env).request_deletion(_request(world))
        assert outcome.status == "queued"
        assert outcome.job_id
        rid = outcome.query_location.rsplit("/", 1)[-1]

        with env.session_factory() as session:
            row = session.execute(
                text("SELECT status, selector_json FROM ops.deletion_requests"
                     " WHERE deletion_request_id = :r"),
                {"r": rid},
            ).first()
            assert row is not None
            resolved = dict(row[1] or {}).get("resolved", {})
            # 解析水位落库 + 确定对象清单（15.4 步骤 1-2）
            assert int(resolved["resolved_watermark"]) > 0
            purge = resolved["purge"]
            assert world.artifact_id in purge["artifact_ids"]
            assert world.segment_id in purge["segment_ids"]
            assert world.evidence_link_id in purge["evidence_link_ids"]
            assert world.claim_id in resolved["affected"]["recompute_claim_ids"]

            items = session.execute(
                text("SELECT action, status FROM ops.deletion_items"
                     " WHERE deletion_request_id = :r"),
                {"r": rid},
            ).all()
            actions = sorted({a for a, _ in items})
            assert actions == ["purge", "recompute", "verify"]
            assert all(status == "pending" for _, status in items)

            job = session.execute(
                text("SELECT job_type, dedupe_key, status FROM ops.jobs WHERE job_id = :j"),
                {"j": outcome.job_id},
            ).first()
            assert job[0] == "delete_content"
            assert job[1] == f"delete_content:{rid}"
            assert job[2] == "queued"

            event = session.execute(
                text(
                    "SELECT count(*) FROM core.domain_events"
                    " WHERE event_type = 'DeletionRequested'"
                )
            ).scalar_one()
            assert int(event) == 1


# --------------------------------------------------------------------------- #
# 2. R4 批量删除明确用户授权（15.4）
# --------------------------------------------------------------------------- #
def test_r4_bulk_requires_explicit_user_authorization(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        svc = _service(env)
        # 整 Scope 批量删除：无授权拒绝
        with pytest.raises(ValidationError):
            svc.request_deletion(
                _request(
                    world,
                    selector=DeletionSelector(target_type="scope", target_id=world.scope_id),
                    deletion_type="scope",
                )
            )
        # 有明确用户授权：受理
        outcome = svc.request_deletion(
            _request(
                world,
                selector=DeletionSelector(target_type="scope", target_id=world.scope_id),
                deletion_type="scope",
                authorization_json={
                    "user_authorized": True,
                    "authorized_by": world.user_actor_id,
                    "statement": "删除该 Scope 全部内容",
                },
            )
        )
        assert outcome.job_id
        # 时间范围批量同样要求授权
        with pytest.raises(ValidationError):
            svc.request_deletion(
                _request(
                    world,
                    selector=DeletionSelector(
                        target_type="time_range",
                        time_range={"lower": "2000-01-01T00:00:00+00:00", "upper": None},
                    ),
                    deletion_type="time_range",
                )
            )
        # 阈值语义：单对象非批量，超阈值为批量
        assert not requires_explicit_authorization("artifact", 1)
        assert requires_explicit_authorization("artifact", BULK_OBJECT_THRESHOLD + 1)
        assert requires_explicit_authorization("scope", 1)


# --------------------------------------------------------------------------- #
# 3. 删除传播：全副本清理 + 最小审计（15.4 步骤 3-6）
# --------------------------------------------------------------------------- #
def test_delete_content_full_propagation(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        svc = _service(env)
        outcome = svc.request_deletion(_request(world))
        rid = outcome.query_location.rsplit("/", 1)[-1]

        report = handle_delete_content(
            _job_ctx(
                env,
                {
                    "deletion_request_id": rid,
                    "scope_id": world.scope_id,
                    "actor_id": world.actor_id,
                },
                staging_store=None,
            )
        )
        assert report is not None and report["deletion_request_id"] == rid

        # 派生副本物理删除（15.4 步骤 4）
        assert _count(
            env, "SELECT count(*) FROM projection.search_documents WHERE target_id = :t",
            t=world.segment_id,
        ) == 0
        assert _count(
            env, "SELECT count(*) FROM projection.embeddings WHERE target_id = :t",
            t=world.segment_id,
        ) == 0
        assert _count(
            env, "SELECT count(*) FROM projection.graph_edges WHERE to_id = :t",
            t=world.segment_id,
        ) == 0
        assert _count(
            env, "SELECT count(*) FROM projection.summaries WHERE target_id = :t",
            t=world.segment_id,
        ) == 0
        assert _count(env, "SELECT count(*) FROM projection.context_packages") == 0
        assert _count(env, "SELECT count(*) FROM projection.package_item_refs") == 0
        assert _count(env, "SELECT count(*) FROM projection.retrieval_traces") == 0

        # 规范载荷正文清除 + 文件删除（15.4 步骤 5）
        with env.session_factory() as session:
            seg = session.execute(
                text("SELECT content_text, content_sha256 FROM core.artifact_segments"
                     " WHERE segment_id = :s"),
                {"s": world.segment_id},
            ).first()
            assert seg[0] is None and seg[1] == CLEARED_SHA256
            art = session.execute(
                text(
                    "SELECT storage_key, original_name FROM core.artifacts"
                    " WHERE artifact_id = :a"
                ),
                {"a": world.artifact_id},
            ).first()
            assert art[0] == "deleted" and art[1] is None
        from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore

        assert not LocalArtifactStore(tmp_path / "artifacts").exists(world.storage_key)

        # 最小审计：Tombstone + ContentDeleted 只引用 Tombstone（15.4 步骤 6）
        tombstone_count = _count(
            env, "SELECT count(*) FROM core.tombstones WHERE deletion_request_id = :r", r=rid
        )
        assert tombstone_count >= 4  # artifact/segment/evidence_link/observation 等
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT payload_json FROM core.domain_events"
                    " WHERE event_type = 'ContentDeleted'"
                )
            ).all()
            assert rows
            for (payload,) in rows:
                payload = dict(payload)
                assert payload.get("tombstone_id")
                assert payload.get("target_token")
                assert "content" not in str(payload).lower()
                assert SEGMENT_TEXT not in str(payload)

        # 事件账本脱敏（15.5）：ArtifactCaptured 载荷替换为 redacted
        with env.session_factory() as session:
            row = session.execute(
                text("SELECT payload_json, payload_sha256 FROM core.domain_events"
                     " WHERE event_type = 'ArtifactCaptured' AND aggregate_id = :a"),
                {"a": world.artifact_id},
            ).first()
            assert dict(row[0]).get("redacted") is True
            assert row[1] is None

        # 完成报告（15.4 步骤 9）：全部必需项成功
        detail = svc.get_deletion_report(rid)
        assert detail["status"] == REQUEST_STATUS_COMPLETED
        report_json = detail["report"]
        assert report_json["completed"] is True
        assert report_json["verification"]["ok"] is True
        assert report_json["backup_limits"]["online_zero_residue"] is True
        assert report_json["frozen_watermark"] > 0
        assert detail["item_summary"].get("purge:done", 0) >= 4
        assert detail["item_summary"].get("verify:done", 0) == 1


# --------------------------------------------------------------------------- #
# 4. 幸存对象重算：唯一依据撤回 + 纠正链（15.4 步骤 7）
# --------------------------------------------------------------------------- #
def test_survivor_recompute_withdrawal_and_correction_chain(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        svc = _service(env)
        outcome = svc.request_deletion(_request(world))
        rid = outcome.query_location.rsplit("/", 1)[-1]
        handle_delete_content(
            _job_ctx(
                env,
                {
                    "deletion_request_id": rid,
                    "scope_id": world.scope_id,
                    "actor_id": world.actor_id,
                },
            )
        )

        # Claim1（唯一依据被删）：撤回为 unknown/no_evidence，纠正链 previous 链接
        with env.session_factory() as session:
            rows = session.execute(
                text("SELECT belief_revision_id, epistemic_status, reason_code,"
                     " previous_revision_id FROM core.belief_revisions"
                     " WHERE claim_id = :c ORDER BY event_seq"),
                {"c": world.claim_id},
            ).all()
        assert len(rows) >= 2  # 初始 revision + 撤回 revision
        first, last = rows[0], rows[-1]
        assert last[1] == "unknown"
        assert last[2] == "no_evidence"
        assert str(last[3]) == str(first[0])  # 纠正链链接前驱

        # Claim2（双依据，其一被删）：重算后仍有幸存证据，保持 supported
        with env.session_factory() as session:
            head = session.execute(
                text("SELECT epistemic_status FROM core.belief_revisions"
                     " WHERE claim_id = :c ORDER BY event_seq DESC LIMIT 1"),
                {"c": world.claim2_id},
            ).first()
        assert head[0] == "supported"

        detail = svc.get_deletion_report(rid)
        assert world.claim_id in detail["report"]["withdrawn_claims"]
        assert world.claim_id in detail["report"]["recomputed_claims"]
        assert world.claim2_id in detail["report"]["recomputed_claims"]


# --------------------------------------------------------------------------- #
# 5. 幸存策略=删除：唯一依据被删的 Claim 一并清除（15.4 步骤 7）
# --------------------------------------------------------------------------- #
def test_survivor_policy_delete_purges_sole_basis_claim(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        svc = _service(env)
        outcome = svc.request_deletion(
            _request(world, backup_policy_json={"survivor_policy": "delete"})
        )
        rid = outcome.query_location.rsplit("/", 1)[-1]
        handle_delete_content(
            _job_ctx(
                env,
                {
                    "deletion_request_id": rid,
                    "scope_id": world.scope_id,
                    "actor_id": world.actor_id,
                },
            )
        )
        # Claim1 整链清除：版本正文清空 + 墓碑
        assert _count(
            env, "SELECT count(*) FROM core.tombstones WHERE target_token = :t",
            t=world.claim_id,
        ) == 1
        with env.session_factory() as session:
            row = session.execute(
                text("SELECT content_text, content_hash FROM core.claim_versions"
                     " WHERE claim_version_id = :v"),
                {"v": world.claim_version_id},
            ).first()
            assert row[0] == "" and row[1] == CLEARED_SHA256
        # Claim2 幸存重算
        assert world.claim2_id not in _deleted_targets(env, rid)


def _deleted_targets(env, rid: str) -> set[str]:
    with env.session_factory() as session:
        rows = session.execute(
            text("SELECT target_token FROM core.tombstones WHERE deletion_request_id = :r"),
            {"r": rid},
        ).scalars()
        return {str(r) for r in rows}


# --------------------------------------------------------------------------- #
# 6. 幂等续跑：重复执行不重复审计（15.4 DeletionItem 幂等）
# --------------------------------------------------------------------------- #
def test_deletion_resume_idempotent(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        svc = _service(env)
        outcome = svc.request_deletion(_request(world))
        rid = outcome.query_location.rsplit("/", 1)[-1]
        ctx_payload = {
            "deletion_request_id": rid,
            "scope_id": world.scope_id,
            "actor_id": world.actor_id,
        }
        handle_delete_content(_job_ctx(env, dict(ctx_payload)))
        events_after_first = _count(env, "SELECT count(*) FROM core.domain_events")
        tombstones_after_first = _count(env, "SELECT count(*) FROM core.tombstones")

        report = handle_delete_content(_job_ctx(env, dict(ctx_payload)))
        assert report["deletion_request_id"] == rid
        assert _count(env, "SELECT count(*) FROM core.domain_events") == events_after_first
        assert _count(env, "SELECT count(*) FROM core.tombstones") == tombstones_after_first


# --------------------------------------------------------------------------- #
# 7. 完成报告只在全部必需项成功后生成（15.4；句柄占用续跑）
# --------------------------------------------------------------------------- #
def test_report_only_when_all_required_items_succeed(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        svc = _service(env)
        outcome = svc.request_deletion(_request(world))
        rid = outcome.query_location.rsplit("/", 1)[-1]

        class _FailingStore:
            def delete(self, storage_key: str) -> None:
                raise OSError("handle occupied")

            def exists(self, storage_key: str) -> bool:
                return True

        with pytest.raises(Exception) as excinfo:
            handle_delete_content(
                _job_ctx(
                    env,
                    {
                        "deletion_request_id": rid,
                        "scope_id": world.scope_id,
                        "actor_id": world.actor_id,
                    },
                    artifact_store=_FailingStore(),
                )
            )
        assert "not completed" in str(excinfo.value)

        detail = svc.get_deletion_report(rid)
        assert detail["status"] == REQUEST_STATUS_FAILED
        assert detail["report"]["completed"] is False
        assert detail["report"]["failures"]
        assert detail["item_summary"].get("purge:failed", 0) >= 1

        # 续跑（句柄释放后）：全部成功才标记完成
        from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore

        handle_delete_content(
            _job_ctx(
                env,
                {
                    "deletion_request_id": rid,
                    "scope_id": world.scope_id,
                    "actor_id": world.actor_id,
                },
                artifact_store=LocalArtifactStore(tmp_path / "artifacts"),
            )
        )
        detail = svc.get_deletion_report(rid)
        assert detail["status"] == REQUEST_STATUS_COMPLETED
        assert detail["report"]["completed"] is True


# --------------------------------------------------------------------------- #
# 8. 判断快照：全依据被删脱敏、部分依据保持原样（15.4 审计最小化）
# --------------------------------------------------------------------------- #
def test_judgment_statement_redacted_when_basis_purged(test_dsn, tmp_path) -> None:
    from agent_memory.application.dto import JudgmentBasisItem, RegisterJudgmentRequest
    from agent_memory.application.services.judgment_commands import JudgmentCommandService

    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        jsvc = JudgmentCommandService(env)
        package_id = _insert_package(env, world.scope_id, world.knowledge_seq)
        judgment_id = jsvc.register_judgment(
            RegisterJudgmentRequest(
                scope_id=world.scope_id,
                actor_id=world.actor_id,
                idempotency_key=f"judge-{uuid.uuid4()}",
                judgment_type="prediction",
                statement_json={"statement": "水在 100 摄氏度沸腾", "probability": 0.9},
                knowledge_seq=world.knowledge_seq,
                context_package_id=package_id,
                basis=[
                    JudgmentBasisItem(
                        claim_version_id=world.claim_version_id,
                        belief_revision_id=world.belief_revision_id,
                        basis_role="support",
                    )
                ],
            )
        ).resource_ids["judgment_id"]

        # 删除 Claim1：判断的全部依据被清除 → statement 脱敏
        svc = _service(env)
        outcome = svc.request_deletion(
            _request(
                world,
                selector=DeletionSelector(target_type="claim", target_id=world.claim_id),
                deletion_type="claim",
            )
        )
        rid = outcome.query_location.rsplit("/", 1)[-1]
        handle_delete_content(
            _job_ctx(
                env,
                {
                    "deletion_request_id": rid,
                    "scope_id": world.scope_id,
                    "actor_id": world.actor_id,
                },
            )
        )
        with env.session_factory() as session:
            row = session.execute(
                text("SELECT statement_json FROM core.judgment_snapshots WHERE judgment_id = :j"),
                {"j": judgment_id},
            ).first()
        statement = dict(row[0])
        assert statement.get("redacted") is True
        assert statement.get("deletion_request_id") == rid
        assert "沸腾" not in str(statement)


# --------------------------------------------------------------------------- #
# 9. 未知选择器/未授权查询路径
# --------------------------------------------------------------------------- #
def test_get_deletion_report_not_found(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        with pytest.raises(ResourceNotFoundError):
            _service(env).get_deletion_report(str(uuid.uuid4()))


def test_selector_type_mismatch_rejected(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        with pytest.raises(ValidationError):
            _service(env).request_deletion(
                _request(
                    world,
                    selector=DeletionSelector(target_type="claim", target_id=world.claim_id),
                    deletion_type="artifact",
                )
            )
