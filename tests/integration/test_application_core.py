"""应用核心集成测试（文档 7.1、8.1—8.4、5.2、5.3、6.3—6.7；真实 PostgreSQL）。

覆盖：Scope/Actor/Source 命令、Artifact 捕获（同 Scope 去重、跨 Scope 物理共享、
解析 Job）、Episode/Observation、Claim/ClaimVersion 语义版本规则、EvidenceLink
校验与撤回断言链、来源隔离、固定断言链、查询服务（5.2 水位解析等）、
事务基数（一次提交 N 事件共享 correlation_id 与幂等键前缀，6.7）与
INV-016 事务内模型调用护栏。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from agent_memory.application.commands import AppEnv
from agent_memory.application.commands.capture import TEXT_PARSER_VERSION, physical_refcount
from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    AppendClaimVersionRequest,
    CaptureArtifactRequest,
    CreateClaimRequest,
    CreateEpisodeRequest,
    CreateScopeRequest,
    PinTargetRequest,
    QuarantineSourceRequest,
    RecordObservationRequest,
    RegisterActorRequest,
    RegisterSourceRequest,
)
from agent_memory.domain.errors import (
    BaselineConflictError,
    ContentDeletedError,
    InvariantViolationError,
    ResourceNotFoundError,
    ScopeForbiddenError,
    ValidationError,
)
from agent_memory.domain.ports import ModelResult
from agent_memory.infrastructure.adapters.guardrails import wrap_with_txn_guard
from integration import (
    app_env,
    b64,
    command_service,
    query_service,
    seed_scope_actor,
    seed_source,
)

pytestmark = pytest.mark.integration

@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    from integration import truncate_all

    truncate_all(db_engine)
    yield



def _cmd_keys() -> tuple[str, str]:
    return f"k-{uuid.uuid4()}", f"a-{uuid.uuid4()}"


# --------------------------------------------------------------------------- #
# Scope / Actor / Source（5.3、6.3）
# --------------------------------------------------------------------------- #
def test_create_scope_parent_pointer_immutable(test_dsn, tmp_path):
    """父指针创建后不可变：create_scope 只创建，父不存在即报错（5.3、6.3）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        # 父不存在 → RESOURCE_NOT_FOUND
        k, _ = _cmd_keys()
        with pytest.raises(ResourceNotFoundError):
            svc.create_scope(
                CreateScopeRequest(
                    scope_id=str(uuid.uuid4()),
                    actor_id=actor_id,
                    idempotency_key=k,
                    name="orphan",
                    parent_scope_id=str(uuid.uuid4()),
                )
            )
        # 子 Scope 创建成功且父指针不可变（无任何改父入口）
        child_id = str(uuid.uuid4())
        out = svc.create_scope(
            CreateScopeRequest(
                scope_id=child_id,
                actor_id=actor_id,
                idempotency_key=k,
                name="child",
                parent_scope_id=scope_id,
            )
        )
        assert out.resource_ids["scope_id"] == child_id
        with env.session_factory() as session:
            parent = session.execute(
                text("SELECT parent_scope_id FROM core.scopes WHERE scope_id = :sid"),
                {"sid": child_id},
            ).scalar_one()
        assert str(parent) == scope_id


def test_register_actor_external_key_unique(test_dsn, tmp_path):
    """external_key 唯一（6.3）：同键同义幂等返回；同键异义拒绝。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        req = RegisterActorRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key="actor-unique-1",
            actor_type="tool",
            display_name="Tool A",
            external_key="tool-a",
        )
        first = svc.register_actor(req)
        # 同键同义（新幂等键）→ 返回既有主体，不新增事件
        before = _event_count(env)
        again = svc.register_actor(req.model_copy(update={"idempotency_key": "actor-unique-2"}))
        assert again.resource_ids == first.resource_ids
        assert _event_count(env) == before
        # 同键异义 → VALIDATION_FAILED
        with pytest.raises(ValidationError):
            svc.register_actor(
                req.model_copy(
                    update={"idempotency_key": "actor-unique-3", "display_name": "Tool B"}
                )
            )


def test_register_source_locator_not_identity(test_dsn, tmp_path):
    """同 locator 来源不合并（6.3）：locator_fingerprint 不代替来源身份判断。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        req = RegisterSourceRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key="src-1",
            source_type="web",
            canonical_locator="https://example.com/doc",
            initial_trust_zone="external_untrusted",
        )
        s1 = svc.register_source(req).resource_ids["source_id"]
        s2 = svc.register_source(
            req.model_copy(update={"idempotency_key": "src-2"})
        ).resource_ids["source_id"]
        assert s1 != s2


# --------------------------------------------------------------------------- #
# Artifact 捕获（8.1、8.2）
# --------------------------------------------------------------------------- #
def test_capture_artifact_dedupe_and_parse_job(test_dsn, tmp_path):
    """同 Scope + sha256 去重；解析 Job 入队（8.1、12.1）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        req = CaptureArtifactRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key="cap-dup-1",
            source_id=source_id,
            media_type="text/plain",
            content_base64=b64(b"hello world"),
            original_name="hello.txt",
        )
        first = svc.capture_artifact(req)
        artifact_id = first.resource_ids["artifact_id"]
        # 同 Scope 重复内容（不同幂等键）→ 去重返回既有 Artifact，不增事件
        before = _event_count(env)
        dup = svc.capture_artifact(req.model_copy(update={"idempotency_key": "cap-dup-2"}))
        assert dup.resource_ids["artifact_id"] == artifact_id
        assert dup.resource_ids.get("deduplicated") == "true"
        assert _event_count(env) == before
        # 解析 Job 入队且载荷只存 ID 与水位（8.6）
        with env.session_factory() as session:
            row = session.execute(
                text(
                    "SELECT dedupe_key, payload_json FROM ops.jobs"
                    " WHERE job_type = 'artifact_parse'"
                    " AND payload_json->>'artifact_id' = :aid"
                ),
                {"aid": artifact_id},
            ).fetchone()
        assert row[0] == f"artifact_parse:{artifact_id}:{TEXT_PARSER_VERSION}"
        assert "hello world" not in str(row[1])
        assert row[1]["artifact_id"] == artifact_id


def test_capture_artifact_cross_scope_shares_physical_object(test_dsn, tmp_path):
    """跨 Scope 同内容共享物理对象，Scope 元数据独立（8.2）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_a, actor_a = seed_scope_actor(svc, env)
        scope_b = str(uuid.uuid4())
        svc.create_scope(
            CreateScopeRequest(
                scope_id=scope_b,
                actor_id=actor_a,
                idempotency_key="scope-b",
                name="scope-b",
            )
        )
        source_a = seed_source(svc, scope_a, actor_a)
        source_b = svc.register_source(
            RegisterSourceRequest(
                scope_id=scope_b,
                actor_id=actor_a,
                idempotency_key="src-b",
                source_type="user",
            )
        ).resource_ids["source_id"]
        content = b64(b"same bytes")
        a_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_a, actor_id=actor_a, idempotency_key="cap-a",
                source_id=source_a, media_type="text/plain", content_base64=content,
            )
        ).resource_ids["artifact_id"]
        b_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_b, actor_id=actor_a, idempotency_key="cap-b",
                source_id=source_b, media_type="text/plain", content_base64=content,
            )
        ).resource_ids["artifact_id"]
        assert a_id != b_id  # Scope 元数据独立
        with env.session_factory() as session:
            keys = session.execute(
                text(
                    "SELECT DISTINCT storage_key FROM core.artifacts"
                    " WHERE artifact_id IN (:a, :b)"
                ),
                {"a": a_id, "b": b_id},
            ).scalars().all()
            assert len(keys) == 1  # 物理对象共享
            assert physical_refcount(session, keys[0]) == 2


def test_capture_rejects_bad_media_and_base64(test_dsn, tmp_path):
    with app_env(test_dsn, tmp_path, allowed_media_types=("text/plain",)) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        with pytest.raises(ValidationError):
            svc.capture_artifact(
                CaptureArtifactRequest(
                    scope_id=scope_id, actor_id=actor_id, idempotency_key="cap-x1",
                    source_id=source_id, media_type="application/pdf",
                    content_base64=b64(b"x"),
                )
            )
        with pytest.raises(ValidationError):
            svc.capture_artifact(
                CaptureArtifactRequest(
                    scope_id=scope_id, actor_id=actor_id, idempotency_key="cap-x2",
                    source_id=source_id, media_type="text/plain", content_base64="!!notb64!!",
                )
            )


# --------------------------------------------------------------------------- #
# Episode / Observation（6.4）
# --------------------------------------------------------------------------- #
def test_create_episode_and_record_observation(test_dsn, tmp_path):
    """Episode/Observation：范围校验；信任继承来源不自动成为长期事实（6.4）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        q = query_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        start = datetime.now(UTC) - timedelta(minutes=5)
        ep = svc.create_episode(
            CreateEpisodeRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="ep-1",
                episode_type="task", started_at=start,
                environment_json={"model": "gpt-x-2025-01-01", "tool_versions": {"fs": "v1"}},
            )
        ).resource_ids["episode_id"]
        obs = svc.record_observation(
            RecordObservationRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="obs-1",
                episode_id=ep, subject_key="New York",
                observation_type="note", content_json={"text": "visited"},
            )
        )
        assert obs.resource_ids["observation_id"]
        with env.session_factory() as session:
            row = session.execute(
                text(
                    "SELECT subject_key, content_json FROM core.observations"
                    " WHERE observation_id = :oid"
                ),
                {"oid": obs.resource_ids["observation_id"]},
            ).fetchone()
        assert row[0] == "new_york"  # subject_key 确定性规范化（8.3）
        assert row[1]["subject_key_meta"]["identity_unresolved"] is False
        # 跨 Scope Episode 引用被拒
        other = str(uuid.uuid4())
        svc.create_scope(
            CreateScopeRequest(
                scope_id=other, actor_id=actor_id, idempotency_key="scope-o", name="other",
            )
        )
        with pytest.raises(ScopeForbiddenError):
            svc.record_observation(
                RecordObservationRequest(
                    scope_id=other, actor_id=actor_id, idempotency_key="obs-2",
                    episode_id=ep, content_json={"text": "x"},
                )
            )
        assert q.resolve_knowledge_seq() > 0


# --------------------------------------------------------------------------- #
# Claim / ClaimVersion（6.5、8.3）
# --------------------------------------------------------------------------- #
def test_create_claim_two_events_shared_correlation(test_dsn, tmp_path):
    """一次提交 N 事件（6.7）：ClaimCreated + ClaimVersionAppended 共享
    correlation_id 与幂等键前缀；payload 引用规范记录不放大段正文。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        out = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="claim-ev-1",
                subject_key="New York", content_text="New York 是城市。",
            )
        )
        claim_id = out.resource_ids["claim_id"]
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT event_type, correlation_id, idempotency_key, payload_json"
                    " FROM core.domain_events WHERE aggregate_id = :cid ORDER BY event_seq"
                ),
                {"cid": claim_id},
            ).fetchall()
        assert [r[0] for r in rows] == ["ClaimCreated", "ClaimVersionAppended"]
        assert rows[0][1] == rows[1][1]  # 共享 correlation_id
        assert rows[0][2].startswith("claim-ev-1")  # 共享幂等键前缀
        assert rows[1][2].startswith("claim-ev-1")
        assert "New York 是城市" not in str(rows[0][3])  # 载荷只引用规范记录


def test_append_claim_version_semantic_rules(test_dsn, tmp_path):
    """仅语义变化产生新版本；线性链；前置版本头检查（6.5、11.6）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        created = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="cv-1",
                subject_key="温度", content_text="水在 100 度沸腾。",
                content_json={"unit": "C"},
            )
        )
        claim_id = created.resource_ids["claim_id"]
        v1 = created.resource_ids["claim_version_id"]
        # 无语义变化 → 不产生新版本（幂等返回头版本）
        same = svc.append_claim_version(
            AppendClaimVersionRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="cv-2",
                claim_id=claim_id, content_text="水在 100 度沸腾。", content_json={"unit": "C"},
            )
        )
        assert same.resource_ids["claim_version_id"] == v1
        # 语义正文变化 → 新版本，线性链
        v2 = svc.append_claim_version(
            AppendClaimVersionRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="cv-3",
                claim_id=claim_id, content_text="水在 100 摄氏度沸腾。",
                content_json={"unit": "C"}, change_reason="semantic_revision",
            )
        ).resource_ids["claim_version_id"]
        assert v2 != v1
        with env.session_factory() as session:
            row = session.execute(
                text(
                    "SELECT version_no, based_on_version_id FROM core.claim_versions"
                    " WHERE claim_version_id = :vid"
                ),
                {"vid": v2},
            ).fetchone()
        assert row[0] == 2
        assert str(row[1]) == v1  # 线性链：based_on 指向首版
        # 前置版本头检查失败 → BASELINE_CONFLICT
        with pytest.raises(BaselineConflictError):
            svc.append_claim_version(
                AppendClaimVersionRequest(
                    scope_id=scope_id, actor_id=actor_id, idempotency_key="cv-4",
                    claim_id=claim_id, expected_version_no=99,
                    content_text="任意新内容", content_json={"unit": "C"},
                )
            )


# --------------------------------------------------------------------------- #
# EvidenceLink（8.4）
# --------------------------------------------------------------------------- #
def test_add_evidence_link_validation_and_withdrawal(test_dsn, tmp_path):
    """8.4 校验 + 撤回走断言链追加（不删除历史链接）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        claim = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="ev-0",
                subject_key="s1", content_text="声明正文",
            )
        )
        claim_version_id = claim.resource_ids["claim_version_id"]
        artifact_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="ev-1",
                source_id=source_id, media_type="text/plain", content_base64=b64(b"seg text"),
            )
        ).resource_ids["artifact_id"]
        segment_id = _make_segment(env, artifact_id, scope_id, "seg text")

        base = AddEvidenceLinkRequest(
            scope_id=scope_id, actor_id=actor_id, idempotency_key="ev-2",
            claim_version_id=claim_version_id, segment_id=segment_id,
            polarity="supports", directness="direct",
        )
        link_id = svc.add_evidence_link(base).resource_ids["evidence_link_id"]
        # 不存在的片段 → RESOURCE_NOT_FOUND；跨 Scope 片段 → SCOPE_FORBIDDEN
        with pytest.raises(ResourceNotFoundError):
            svc.add_evidence_link(
                base.model_copy(
                    update={"idempotency_key": "ev-3", "segment_id": str(uuid.uuid4())}
                )
            )
        other_scope = str(uuid.uuid4())
        svc.create_scope(
            CreateScopeRequest(
                scope_id=other_scope, actor_id=actor_id, idempotency_key="ev-sc", name="o",
            )
        )
        with pytest.raises(ScopeForbiddenError):
            svc.add_evidence_link(
                base.model_copy(update={"idempotency_key": "ev-4", "scope_id": other_scope})
            )
        # 来源组未确定 → rationale 标记待复核（8.4 第 4 条）
        with env.session_factory() as session:
            rationale = session.execute(
                text(
                    "SELECT rationale_json FROM core.evidence_links"
                    " WHERE evidence_link_id = :lid"
                ),
                {"lid": link_id},
            ).scalar_one()
        assert rationale["source_group_pending_review"] is True
        # 撤回走断言链追加：同 link_group_id 新断言（withdrawn），历史保留
        withdrawn = svc.add_evidence_link(
            base.model_copy(
                update={
                    "idempotency_key": "ev-5",
                    "previous_link_id": link_id,
                    "rationale_json": {"assertion_status": "withdrawn", "reason": "误录"},
                }
            )
        ).resource_ids["evidence_link_id"]
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT evidence_link_id, link_group_id, assertion_status"
                    " FROM core.evidence_links WHERE claim_version_id = :cvid"
                    " ORDER BY event_seq"
                ),
                {"cvid": claim_version_id},
            ).fetchall()
        assert len(rows) == 2  # 历史链接未删除
        assert rows[0][1] == rows[1][1]  # 同 link_group_id
        assert rows[1][2] == "withdrawn"
        assert str(rows[1][0]) == withdrawn


def test_evidence_link_deleted_segment_returns_content_deleted(test_dsn, tmp_path):
    """已删除片段 → CONTENT_DELETED（410，8.4、6.10）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        claim = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="cd-0",
                subject_key="s2", content_text="内容",
            )
        )
        artifact_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="cd-1",
                source_id=source_id, media_type="text/plain", content_base64=b64(b"gone"),
            )
        ).resource_ids["artifact_id"]
        segment_id = _make_segment(env, artifact_id, scope_id, "gone")
        _simulate_deletion(env, segment_id)
        with pytest.raises(ContentDeletedError):
            svc.add_evidence_link(
                AddEvidenceLinkRequest(
                    scope_id=scope_id, actor_id=actor_id, idempotency_key="cd-2",
                    claim_version_id=claim.resource_ids["claim_version_id"],
                    segment_id=segment_id, polarity="supports", directness="direct",
                )
            )


# --------------------------------------------------------------------------- #
# 来源隔离与固定（15.3、6.9）
# --------------------------------------------------------------------------- #
def test_quarantine_source_appends_assertion_and_enqueues_targets(test_dsn, tmp_path):
    """隔离来源：断言链追加 + 影响分析 Job + 目标重估入队（15.3 简版）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        claim = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="q-0",
                subject_key="s3", content_text="被隔离来源支持的声明",
            )
        )
        artifact_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="q-1",
                source_id=source_id, media_type="text/plain", content_base64=b64(b"evidence"),
            )
        ).resource_ids["artifact_id"]
        segment_id = _make_segment(env, artifact_id, scope_id, "evidence")
        svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="q-2",
                claim_version_id=claim.resource_ids["claim_version_id"],
                segment_id=segment_id, polarity="supports", directness="direct",
            )
        )
        out = svc.quarantine_source(
            QuarantineSourceRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="q-3",
                source_id=source_id, reason="污染信号",
            )
        )
        assert out.resource_ids["source_assertion_id"]
        with env.session_factory() as session:
            assertion = session.execute(
                text(
                    "SELECT trust_zone, previous_assertion_id FROM core.source_assertions"
                    " WHERE source_id = :sid ORDER BY event_seq DESC LIMIT 1"
                ),
                {"sid": source_id},
            ).fetchone()
            jobs = session.execute(
                text(
                    "SELECT job_type, dedupe_key FROM ops.jobs"
                    " WHERE scope_id = :sid ORDER BY job_type"
                ),
                {"sid": scope_id},
            ).fetchall()
        assert assertion[0] == "quarantined"  # 断言链追加（初始断言为 previous）
        assert assertion[1] is not None
        kinds = {j[0] for j in jobs}
        assert "impact_analysis" in kinds
        claim_id = claim.resource_ids["claim_id"]
        assert any(j[0] == "belief_recompute" and claim_id in j[1] for j in jobs)


def test_pin_target_appends_chain(test_dsn, tmp_path):
    """固定断言链追加（6.9）：previous_assertion_id 单链。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="p-0",
                subject_key="s4", content_text="固定目标",
            )
        ).resource_ids["claim_id"]
        p1 = svc.pin_target(
            PinTargetRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="p-1",
                target_type="claim", target_id=claim_id, pin_status="pinned", reason="重要",
            )
        ).resource_ids["pin_assertion_id"]
        p2 = svc.pin_target(
            PinTargetRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="p-2",
                target_type="claim", target_id=claim_id, pin_status="unpinned", reason="解除",
            )
        ).resource_ids["pin_assertion_id"]
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT pin_assertion_id, previous_assertion_id, pin_status"
                    " FROM core.pin_assertions WHERE target_id = :tid ORDER BY event_seq"
                ),
                {"tid": claim_id},
            ).fetchall()
        assert len(rows) == 2
        assert str(rows[0][0]) == p1 and rows[0][1] is None
        assert str(rows[1][0]) == p2 and str(rows[1][1]) == p1


# --------------------------------------------------------------------------- #
# 查询服务（5.2、5.3、6.5、6.6）
# --------------------------------------------------------------------------- #
def test_query_service_watermark_and_claim_views(test_dsn, tmp_path):
    """resolve_knowledge_seq（5.2）：knowledge_as_of → max(event_seq WHERE
    recorded_at <= T)；get_claim / list_claims / get_segment_text。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        q = query_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        claim = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="qy-1",
                subject_key="s5", content_text="查询目标",
            )
        )
        claim_id = claim.resource_ids["claim_id"]
        # knowledge_seq 显式值直通；两者互斥
        assert q.resolve_knowledge_seq(knowledge_seq=7) == 7
        with pytest.raises(ValidationError):
            q.resolve_knowledge_seq(
                knowledge_seq=1, knowledge_as_of=datetime.now(UTC)
            )
        # knowledge_as_of 早于一切记录 → 0；未来 → 当前水位
        early = datetime(2000, 1, 1, tzinfo=UTC)
        assert q.resolve_knowledge_seq(knowledge_as_of=early) == 0
        watermark = q.resolve_knowledge_seq()
        future = datetime.now(UTC) + timedelta(days=1)
        assert q.resolve_knowledge_seq(knowledge_as_of=future) == watermark
        # get_claim / list_claims
        view = q.get_claim(claim_id)
        assert view["subject_key"] == "s5"
        assert len(view["versions"]) == 1
        assert view["versions"][0]["evidence_links"] == []
        listed = q.list_claims(scope_id, subject_key="s5")
        assert [c["claim_id"] for c in listed] == [claim_id]
        # get_segment_text
        artifact_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="qy-2",
                source_id=source_id, media_type="text/plain", content_base64=b64(b"seg"),
            )
        ).resource_ids["artifact_id"]
        segment_id = _make_segment(env, artifact_id, scope_id, "seg")
        assert q.get_segment_text(segment_id)["status"] == "ok"
        _simulate_deletion(env, segment_id)
        with pytest.raises(ContentDeletedError):
            q.get_segment_text(segment_id)
        # get_current_belief 无修订时返回 unknown 基线
        belief = q.get_current_belief(claim_id)
        assert belief["has_revision"] is False
        assert belief["epistemic_status"] == "unknown"


# --------------------------------------------------------------------------- #
# Handler（8.1、8.3、12.1）
# --------------------------------------------------------------------------- #
class _ScriptedGateway:
    """脚本化模型网关：返回可控抽取结果（8.3 校验用）。"""

    model_identity = "scripted-model-v1"

    def __init__(self, data: dict) -> None:
        self.data = data
        self.calls = 0

    def extract_structured(self, *, task, input_text, schema_version, prompt_version,
                           candidates=None):  # noqa: ANN001, ANN003
        self.calls += 1
        return ModelResult(
            data=self.data,
            model_identity=self.model_identity,
            prompt_version=prompt_version,
            input_hash="ab" * 32,
            output_schema_version=schema_version,
            generated_at=datetime.now(UTC),
            raw_response_ref="raw-1",
            parse_ok=True,
        )

    def summarize(self, **kwargs):  # noqa: ANN003
        raise NotImplementedError


def test_handlers_parse_and_extract_pipeline(test_dsn, tmp_path):
    """ARTIFACT_PARSE → Segment + 抽取 Job；OBSERVATION_EXTRACT → Observation/
    Claim 候选 + 谱系；幂等去重（8.1、8.3、12.1）；解析失败保留明确失败状态。"""
    from agent_memory.application.handlers import (
        handle_artifact_parse,
        handle_observation_extract,
        register_handlers,
    )
    from agent_memory.domain.enums import JobType
    from agent_memory.workers.registry import HandlerRegistry

    registry = HandlerRegistry()
    register_handlers(registry)
    assert set(registry.registered_types()) == {
        JobType.ARTIFACT_PARSE,
        JobType.OBSERVATION_EXTRACT,
        JobType.BELIEF_RECOMPUTE,
    }

    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        artifact_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="h-1",
                source_id=source_id, media_type="text/plain",
                content_base64=b64(b"para one.\n\npara two."),
            )
        ).resource_ids["artifact_id"]
        ctx = _job_ctx(env, scope_id, actor_id, JobType.ARTIFACT_PARSE,
                       {"artifact_id": artifact_id, "scope_id": scope_id,
                        "actor_id": actor_id})
        out = handle_artifact_parse(ctx)
        assert out["segments"] == "2"
        # 幂等：重放不产生第二套 Segment（12.1）
        assert handle_artifact_parse(ctx)["skipped"] == "parsed"

        # 解析失败保留明确失败状态（8.1）：非文本媒体 → JobError，不伪造空正文
        binary_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="h-2",
                source_id=source_id, media_type="application/octet-stream",
                content_base64=b64(b"\x00\x01"),
            )
        ).resource_ids["artifact_id"]
        from agent_memory.workers.registry import JobError

        with pytest.raises(JobError):
            handle_artifact_parse(
                _job_ctx(env, scope_id, actor_id, JobType.ARTIFACT_PARSE,
                         {"artifact_id": binary_id, "scope_id": scope_id,
                          "actor_id": actor_id})
            )

        # OBSERVATION_EXTRACT：事务外模型调用 → 应用层校验 → 短事务写候选（8.3）
        with env.session_factory() as session:
            segment_id = str(
                session.execute(
                    text(
                        "SELECT segment_id FROM core.artifact_segments"
                        " WHERE artifact_id = :aid ORDER BY segment_ordinal LIMIT 1"
                    ),
                    {"aid": artifact_id},
                ).scalar_one()
            )
        gateway = _ScriptedGateway(
            {
                "observations": [
                    {
                        "subject": "New York", "predicate": "is_a", "object": "city",
                        "source_segment_ref": segment_id, "confidence": 0.9,
                    }
                ],
                "claim_candidates": [
                    {
                        "subject": "New York", "content_text": "New York is a city.",
                        "source_segment_ref": segment_id, "confidence": 0.8,
                    }
                ],
            }
        )
        extract_payload = {
            "artifact_id": artifact_id, "scope_id": scope_id, "actor_id": actor_id,
            "input_hash": "hash-1", "extract_version": "observation-extract-v1",
        }
        result = handle_observation_extract(
            _job_ctx(env, scope_id, actor_id, JobType.OBSERVATION_EXTRACT,
                     extract_payload, gateway=gateway)
        )
        assert result == {"observations": "1", "claim_candidates": "1", "rejected": "0"}
        # 输入哈希 + 抽取版本去重（8.3 规则 5）
        assert handle_observation_extract(
            _job_ctx(env, scope_id, actor_id, JobType.OBSERVATION_EXTRACT,
                     extract_payload, gateway=gateway)
        )["skipped"] == "already_extracted"
        with env.session_factory() as session:
            obs = session.execute(
                text("SELECT subject_key FROM core.observations WHERE scope_id = :sid"),
                {"sid": scope_id},
            ).scalar_one()
            lineage = session.execute(
                text(
                    "SELECT algorithm_or_model_version FROM core.transformation_lineage"
                    " WHERE scope_id = :sid LIMIT 1"
                ),
                {"sid": scope_id},
            ).scalar_one()
        assert obs == "new_york"
        assert lineage == "scripted-model-v1"  # 谱系记录模型身份（5.5）


def test_observation_extract_rejects_forged_ids(test_dsn, tmp_path):
    """8.3 规则 1/3：编造 ID 整体拒绝（JobError）；无定位输入的候选被丢弃不补全。"""
    from agent_memory.application.handlers import handle_observation_extract
    from agent_memory.domain.enums import JobType
    from agent_memory.workers.registry import JobError

    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        artifact_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key="f-1",
                source_id=source_id, media_type="text/plain", content_base64=b64(b"body"),
            )
        ).resource_ids["artifact_id"]
        _make_segment(env, artifact_id, scope_id, "body")
        payload = {
            "artifact_id": artifact_id, "scope_id": scope_id,
            "actor_id": actor_id, "input_hash": "h-forged",
            "extract_version": "observation-extract-v1",
        }
        # 规则 3：claim_id 不来自系统候选集合 → 整体拒绝
        gateway = _ScriptedGateway(
            {
                "observations": [
                    {
                        "subject": "x", "predicate": "p", "object": "o",
                        "source_segment_ref": str(uuid.uuid4()),
                        "claim_id": str(uuid.uuid4()),  # 编造的 claim_id
                        "confidence": 0.9,
                    }
                ],
                "claim_candidates": [],
            }
        )
        with pytest.raises(JobError):
            handle_observation_extract(
                _job_ctx(env, scope_id, actor_id, JobType.OBSERVATION_EXTRACT,
                         payload, gateway=gateway)
            )
        # 规则 1：无可定位输入片段的候选被拒绝（不自动补齐）
        gateway2 = _ScriptedGateway(
            {
                "observations": [
                    {
                        "subject": "x", "predicate": "p", "object": "o",
                        "source_segment_ref": str(uuid.uuid4()),
                        "confidence": 0.9,
                    }
                ],
                "claim_candidates": [],
            }
        )
        result = handle_observation_extract(
            _job_ctx(env, scope_id, actor_id, JobType.OBSERVATION_EXTRACT,
                     dict(payload, input_hash="h-reject"), gateway=gateway2)
        )
        assert result == {"observations": "0", "claim_candidates": "0", "rejected": "1"}


# --------------------------------------------------------------------------- #
# INV-016：事务内模型调用护栏
# --------------------------------------------------------------------------- #
class _FakeModelGateway:
    """假模型网关：记录调用次数（事务内调用必须被护栏拦截）。"""

    model_identity = "fake-gateway-v1"

    def __init__(self) -> None:
        self.calls = 0

    def extract_structured(self, **kwargs):  # noqa: ANN003 - 鸭子类型端口
        self.calls += 1
        return ModelResult(
            data={},
            model_identity=self.model_identity,
            prompt_version="p1",
            input_hash="0" * 64,
            output_schema_version="v1",
            generated_at=datetime.now(UTC),
            raw_response_ref=None,
            parse_ok=True,
        )

    def summarize(self, **kwargs):  # noqa: ANN003
        self.calls += 1
        return self.extract_structured()


def test_inv016_model_call_inside_transaction_is_blocked(test_dsn, tmp_path):
    """wrap_with_txn_guard：事务内调用模型网关抛错，事务外放行（INV-016、9.1）。"""
    with app_env(test_dsn, tmp_path) as env:
        fake = _FakeModelGateway()
        guarded = wrap_with_txn_guard(fake, env.marker)
        with env.new_uow() as uow:
            assert uow.in_transaction
            with pytest.raises(InvariantViolationError):
                guarded.extract_structured()
        assert fake.calls == 0  # 违规调用数为 0
        guarded.extract_structured()  # 事务外正常
        assert fake.calls == 1


# --------------------------------------------------------------------------- #
# 辅助
# --------------------------------------------------------------------------- #
def _job_ctx(env, scope_id, actor_id, job_type, payload, gateway=None):
    """构造 JobContext（无 worker 运行器时直调 handler 用）。"""
    from agent_memory.domain.enums import JobType  # noqa: F401 - 类型对齐
    from agent_memory.domain.ports import LeaseHandle
    from agent_memory.workers.registry import JobContext

    class _Q:
        def heartbeat(self, handle, *, extend_seconds):  # noqa: ANN001
            return True

    handle = LeaseHandle(
        job_id=str(uuid.uuid4()), attempt_id=str(uuid.uuid4()), fence_token=1, worker_id="w1"
    )
    return JobContext(
        handle=handle,
        job_id=handle.job_id,
        job_type=job_type,
        job_version=1,
        payload=payload,
        scope_id=scope_id,
        correlation_id=None,
        attempt_no=1,
        queue=_Q(),
        model_gateway=gateway,
        services={"app_env": env},
    )


def _make_segment(env: AppEnv, artifact_id: str, scope_id: str, content: str) -> str:
    """手工落一个 Segment（绕过解析 Job，直接构造证据材料）。"""
    from agent_memory.domain.value_objects import content_hash, normalize_text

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


def _simulate_deletion(env: AppEnv, segment_id: str) -> None:
    """模拟授权删除：清正文 + 落 Tombstone（6.10）。"""
    with env.session_factory() as session:
        session.execute(
            text("UPDATE core.artifact_segments SET content_text = NULL WHERE segment_id = :sid"),
            {"sid": segment_id},
        )
        session.execute(
            text(
                "INSERT INTO core.tombstones"
                " (tombstone_id, scope_id, target_type, target_token, deletion_type,"
                "  deleted_at, deletion_request_id, event_seq)"
                " VALUES (:tid, :scid, 'segment', :token, 'artifact', now(), :rid, 1)"
            ),
            {
                "tid": str(uuid.uuid4()),
                "scid": str(uuid.uuid4()),
                "token": segment_id,
                "rid": str(uuid.uuid4()),
            },
        )
        session.commit()


def _event_count(env: AppEnv) -> int:
    with env.session_factory() as session:
        return int(
            session.execute(text("SELECT count(*) FROM core.domain_events")).scalar_one()
        )


def test_observation_extract_dedupe_is_scope_scoped(test_dsn, tmp_path) -> None:
    """同一内容在不同 Scope 捕获：抽取任务去重键必须含 Scope（5.3）。

    跨 Scope 的相同内容（评测数据集大量复用 filler 会话）不得因全局去重键
    互相阻断 —— 否则第二个 Scope 的解析事务会因唯一约束失败。
    """
    from agent_memory.application.handlers import handle_artifact_parse
    from agent_memory.domain.enums import JobType

    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_a, actor_a = seed_scope_actor(svc, env, scope_name="dedupe-a", actor_key="a-1")
        scope_b, actor_b = seed_scope_actor(svc, env, scope_name="dedupe-b", actor_key="b-1")
        shared_text = "同一段共享内容。\n\n第二段内容。"
        for scope_id, actor_id, tag in ((scope_a, actor_a, "a"), (scope_b, actor_b, "b")):
            source_id = seed_source(svc, scope_id, actor_id)
            artifact_id = svc.capture_artifact(
                CaptureArtifactRequest(
                    scope_id=scope_id,
                    actor_id=actor_id,
                    idempotency_key=f"dedupe-{tag}",
                    source_id=source_id,
                    media_type="text/plain",
                    content_base64=b64(shared_text.encode("utf-8")),
                )
            ).resource_ids["artifact_id"]
            out = handle_artifact_parse(
                _job_ctx(
                    env,
                    scope_id,
                    actor_id,
                    JobType.ARTIFACT_PARSE,
                    {"artifact_id": artifact_id, "scope_id": scope_id, "actor_id": actor_id},
                )
            )
            assert out["segments"] == "2"

        with env.session_factory() as session:
            keys = session.execute(
                text(
                    "SELECT dedupe_key FROM ops.jobs WHERE job_type = 'observation_extract'"
                )
            ).scalars().all()
        assert len(keys) == 2
        assert len(set(keys)) == 2  # 跨 Scope 不冲突
        assert any(scope_a in key for key in keys)
        assert any(scope_b in key for key in keys)
