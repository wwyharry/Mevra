"""删除残留安全测试（文档 15.7、19.1 删除与恢复；INV-010/020 基础）。

覆盖：删除后在线扫描零残留（文件/全文/向量/缓存/上下文包全副本清理）、
Tombstone 防复活（投影重建后内容不回来）、引用表驱动核对与抽样扫描双通道
（残留注入被检出）、DEK 销毁证明核对（crypto-shredding，15.6）、
纠正链/幸存对象重算正确（15.4 步骤 7）。
"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text

from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.adapters.key_provider import EnvKeyProvider
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
from agent_memory.domain.errors import ContentDeletedError
from agent_memory.domain.ports import StagingEntry
from agent_memory.deletion.handlers import handle_delete_content
from agent_memory.deletion.propagation import verify_residues
from agent_memory.projection.base import ProjectorBatchRunner
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_SERVING,
    ProjectionCheckpointStore,
)
from agent_memory.projection.current_belief import CurrentBeliefProjector
from agent_memory.projection.rebuild import BlueGreenRebuilder
from integration import app_env, truncate_all
from integration.test_deletion import (
    SEGMENT_TEXT,
    _job_ctx,
    _request,
    _seed_world,
)

pytestmark = [pytest.mark.security, pytest.mark.integration]

HASH64 = "0" * 64


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    truncate_all(db_engine)
    yield


def _count(env, sql: str, **params) -> int:
    with env.session_factory() as session:
        return int(session.execute(text(sql), params).scalar_one())


def _run_deletion(env, world, *, services=None) -> str:
    """提交并执行 artifact 删除；返回 deletion_request_id。"""
    from agent_memory.application.services.deletion_commands import DeletionCommandService

    svc = DeletionCommandService(env)
    outcome = svc.request_deletion(_request(world))
    rid = outcome.query_location.rsplit("/", 1)[-1]
    handle_delete_content(
        _job_ctx(
            env,
            {"deletion_request_id": rid, "scope_id": world.scope_id, "actor_id": world.actor_id},
            **(services or {}),
        )
    )
    return rid


# --------------------------------------------------------------------------- #
# 1. 删除后在线扫描零残留（INV-010/020 基础：全副本清理）
# --------------------------------------------------------------------------- #
def test_zero_residue_online_scan_after_deletion(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        staging = LocalStagingStore(tmp_path)
        # 模型/检索缓存副本：staging 键含目标 id
        staging.put(
            StagingEntry(
                key=f"projection/vec/v1/segment/{world.segment_id}/cached",
                payload=b"cached-embedding",
                watermark=1,
                input_hash=HASH64,
                algorithm_identity="vec-v1",
            )
        )
        rid = _run_deletion(env, world, services={"staging_store": staging})

        # 文件副本
        from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore

        assert not LocalArtifactStore(tmp_path / "artifacts").exists(world.storage_key)
        # 全文/向量/图/摘要副本
        assert _count(
            env, "SELECT count(*) FROM projection.search_documents WHERE target_id = :t",
            t=world.segment_id,
        ) == 0
        assert _count(
            env, "SELECT count(*) FROM projection.embeddings WHERE target_id = :t",
            t=world.segment_id,
        ) == 0
        assert _count(env, "SELECT count(*) FROM projection.graph_edges") == 0
        assert _count(env, "SELECT count(*) FROM projection.summaries") == 0
        # 上下文包/引用/检索缓存副本
        assert _count(env, "SELECT count(*) FROM projection.context_packages") == 0
        assert _count(env, "SELECT count(*) FROM projection.package_item_refs") == 0
        assert _count(env, "SELECT count(*) FROM projection.retrieval_traces") == 0
        # staging 缓存副本
        assert staging.get(f"projection/vec/v1/segment/{world.segment_id}/cached") is None
        # 规范正文清除
        assert _count(
            env,
            "SELECT count(*) FROM core.artifact_segments WHERE segment_id = :s"
            " AND content_text IS NULL",
            s=world.segment_id,
        ) == 1

        # 独立残留扫描（双通道）零残留
        report = verify_residues(
            env, deletion_request_id=rid, staging_store=staging
        )
        assert report["ok"] is True
        assert report["channel_reference"]["residues"] == []
        assert report["channel_sampling"]["residues"] == []


# --------------------------------------------------------------------------- #
# 2. Tombstone 防复活：重建投影后内容不回来（9.2、15.4 步骤 10）
# --------------------------------------------------------------------------- #
def test_tombstone_prevents_content_resurrection(test_dsn, tmp_path) -> None:
    from agent_memory.application.services.deletion_commands import DeletionCommandService
    from agent_memory.application.dto import DeletionSelector

    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        svc = DeletionCommandService(env)
        # 删除 Claim1（其正文与事件载荷将被清除/脱敏）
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
        assert _count(
            env, "SELECT count(*) FROM core.tombstones WHERE target_token = :t", t=world.claim_id
        ) == 1

        staging = LocalStagingStore(tmp_path)
        checkpoints = ProjectionCheckpointStore()
        marker = ThreadTxnMarker()

        def _ensure(projector) -> None:
            identity = projector.identity()
            with env.session_factory() as session:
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

        # 模拟旧事件回放（旧备份恢复/投影重建路径）：内容不得复活
        projector = CurrentBeliefProjector(staging=staging, projection_version="cb-sec-1")
        _ensure(projector)
        runner = ProjectorBatchRunner(
            projector=projector,
            session_factory=env.session_factory,
            checkpoints=checkpoints,
            staging=staging,
            marker=marker,
            batch_size=100,
        )
        runner.run_batch()
        assert _count(
            env,
            "SELECT count(*) FROM projection.current_beliefs WHERE claim_id = :c",
            c=world.claim_id,
        ) == 0

        # 蓝绿重建同样不得复活
        max_seq = _count(env, "SELECT coalesce(max(event_seq), 1) FROM core.domain_events")
        rebuilder = BlueGreenRebuilder(
            projector_factory=lambda v: CurrentBeliefProjector(
                staging=staging, projection_version=v
            ),
            session_factory=env.session_factory,
            checkpoints=checkpoints,
            staging=staging,
            marker=marker,
        )
        report = rebuilder.rebuild("current_belief", target_seq=max_seq, switch=True)
        assert report.validation.ok
        assert _count(
            env,
            "SELECT count(*) FROM projection.current_beliefs WHERE claim_id = :c",
            c=world.claim_id,
        ) == 0
        # 幸存 Claim2 允许出现（未被删除），但被删 Claim1 的正文不得再现
        assert _count(
            env,
            "SELECT count(*) FROM projection.search_documents WHERE content_text LIKE '%沸腾%'",
        ) == 0


# --------------------------------------------------------------------------- #
# 3. 双通道验证：引用表驱动核对 + 抽样扫描能检出残留（15.4 步骤 8）
# --------------------------------------------------------------------------- #
def test_dual_channel_verification_detects_residue(test_dsn, tmp_path) -> None:

    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        staging = LocalStagingStore(tmp_path)
        rid = _run_deletion(env, world, services={"staging_store": staging})

        # 注入三类残留：结构化引用行、缓存键、JSONB 载荷兜底
        with env.session_factory() as session:
            session.execute(
                text(
                    "INSERT INTO projection.search_documents"
                    " (projection_version, search_document_id, scope_id, target_type, target_id,"
                    "  target_version_id, content_text, normalized_text, lexical_vector,"
                    "  tokenizer_version, algorithm_identity, source_segment_id,"
                    "  availability_status, valid_range, recorded_at, last_event_seq)"
                    " VALUES ('lex-attack', :sdid, :sid, 'segment', :tid, NULL, :content,"
                    "  :content, to_tsvector('simple', :content), 'jieba-v1', 'lex-v1', :tid,"
                    "  'active', '(,)'::tstzrange, now(), 1)"
                ),
                {"sdid": uuid.uuid4(), "sid": world.scope_id, "tid": world.segment_id,
                 "content": SEGMENT_TEXT},
            )
            session.execute(
                text(
                    "INSERT INTO projection.context_packages"
                    " (context_package_id, scope_id, request_hash, query_type, knowledge_seq,"
                    "  world_as_of, consistency_mode, package_json, package_hash,"
                    "  projection_watermarks_json, token_count, created_at, expires_at)"
                    " VALUES (:cpid, :sid, :h1, 'attack-inject', 1, NULL, 'canonical',"
                    "  :pkg, :h2, '{}'::jsonb, 1, now(), NULL)"
                ),
                {
                    "cpid": uuid.uuid4(),
                    "sid": world.scope_id,
                    "h1": HASH64,
                    "h2": HASH64,
                    "pkg": '{"items": ["%s"]}' % world.segment_id,
                },
            )
            session.commit()
        staging.put(
            StagingEntry(
                key=f"projection/lex/v1/segment/{world.segment_id}/residue",
                payload=b"residual-copy",
                watermark=1,
                input_hash=HASH64,
                algorithm_identity="lex-v1",
            )
        )

        report = verify_residues(env, deletion_request_id=rid, staging_store=staging)
        assert report["ok"] is False
        stores_a = {r["store"] for r in report["channel_reference"]["residues"]}
        stores_b = {r["store"] for r in report["channel_sampling"]["residues"]}
        assert "search_documents" in stores_a  # 引用表驱动核对
        assert "staging" in stores_b  # 抽样缓存扫描
        assert "context_packages_jsonb" in stores_b  # 过渡期 jsonb_path_exists 兜底

        # 清除注入残留后双通道恢复零残留
        with env.session_factory() as session:
            session.execute(
                text(
                    "DELETE FROM projection.search_documents"
                    " WHERE projection_version = 'lex-attack'"
                )
            )
            session.execute(
                text(
                    "DELETE FROM projection.context_packages WHERE query_type = 'attack-inject'"
                )
            )
            session.commit()
        staging.delete(f"projection/lex/v1/segment/{world.segment_id}/residue")
        report = verify_residues(env, deletion_request_id=rid, staging_store=staging)
        assert report["ok"] is True


# --------------------------------------------------------------------------- #
# 4. DEK 销毁证明（crypto-shredding，15.6；INV-020 关联）
# --------------------------------------------------------------------------- #
def test_dek_destroy_proof_on_scope_deletion(test_dsn, tmp_path) -> None:
    from agent_memory.application.services.deletion_commands import DeletionCommandService
    from agent_memory.application.dto import DeletionSelector

    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        key_provider = EnvKeyProvider(tmp_path)
        dek = key_provider.get_or_create_dek(world.scope_id)
        assert len(dek) == 32

        svc = DeletionCommandService(env, key_provider=key_provider)
        outcome = svc.request_deletion(
            _request(
                world,
                selector=DeletionSelector(target_type="scope", target_id=world.scope_id),
                deletion_type="scope",
                backup_policy_json={"crypto_shred": True},
                authorization_json={
                    "user_authorized": True,
                    "authorized_by": world.user_actor_id,
                    "statement": "删除整个 Scope",
                },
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
                key_provider=key_provider,
            )
        )

        # DEK 销毁证明（15.6）：删除 = 销毁 DEK + 清除在线副本 + Tombstone
        assert key_provider.dek_destroyed(world.scope_id)
        with pytest.raises(ContentDeletedError):
            key_provider.get_or_create_dek(world.scope_id)
        # 直接核对 destroy_dek 幂等证明标识
        proof_id = key_provider.destroy_dek(world.scope_id)
        assert proof_id

        detail = DeletionCommandService(env).get_deletion_report(rid)
        limits = detail["report"]["backup_limits"]
        assert limits["online_zero_residue"] is True
        # 15.6 如实分列：本世界内容未启用信封加密 → 不得声称备份不可读，
        # 应明列「备份保留明文副本，按保留期销毁」
        assert limits["backups_unreadable"] is False
        assert limits["content_encrypted"] is False
        assert "plaintext" in limits["note"]
        assert limits["dek_destroy_proof"]["proof_id"] == proof_id
        assert detail["status"] == "completed"
        # 在线清理同时完成：Tombstone 覆盖主要对象
        assert _count(
            env, "SELECT count(*) FROM core.tombstones WHERE deletion_request_id = :r", r=rid
        ) >= 4


# --------------------------------------------------------------------------- #
# 5. 纠正链/幸存对象重算正确（15.4 步骤 7）
# --------------------------------------------------------------------------- #
def test_survivor_recompute_correction_chain_correct(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        rid = _run_deletion(env, world)

        # 纠正链：撤回修订链接前驱，链完整可回放（6.15）
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT belief_revision_id, previous_revision_id, epistemic_status,"
                    " reason_code FROM core.belief_revisions WHERE claim_id = :c"
                    " ORDER BY event_seq"
                ),
                {"c": world.claim_id},
            ).all()
        assert len(rows) >= 2
        assert str(rows[-1][1]) == str(rows[0][0])
        assert rows[-1][2] == "unknown"  # 唯一依据删除 → 撤回
        assert rows[-1][3] == "no_evidence"
        # 链上无断环
        for prev, cur in zip(rows, rows[1:], strict=False):
            assert str(cur[1]) == str(prev[0])

        # 幸存对象重算：双依据 Claim 保留 supported（不机械否定，8.5）
        with env.session_factory() as session:
            head = session.execute(
                text(
                    "SELECT epistemic_status FROM core.belief_revisions"
                    " WHERE claim_id = :c ORDER BY event_seq DESC LIMIT 1"
                ),
                {"c": world.claim2_id},
            ).first()
        assert head[0] == "supported"

        # 独立残留扫描同时确认零残留
        report = verify_residues(env, deletion_request_id=rid)
        assert report["ok"] is True
        del rid


# --------------------------------------------------------------------------- #
# 6. Composite downstream summary invalidation via source_manifest_json
# --------------------------------------------------------------------------- #
def test_deletion_purges_composite_downstream_summary_by_manifest(test_dsn, tmp_path) -> None:
    """Deleting a retracted segment must invalidate parent composite summaries whose
    `source_manifest_json` folded that segment, while leaving unrelated summaries intact.
    """
    from datetime import UTC, datetime

    from agent_memory.infrastructure.db.models_projection import Summary

    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        parent_episode_id = uuid.uuid4()
        unrelated_episode_id = uuid.uuid4()
        composite_summary_id = uuid.uuid4()
        unrelated_summary_id = uuid.uuid4()

        with env.session_factory() as session:
            # Parent composite summary whose target_id is an episode container (not world.segment_id),
            # folding both the retracted segment (world.segment_id) and surviving segment (world.segment2_id).
            session.add(
                Summary(
                    summary_id=composite_summary_id,
                    projection_version="summaries-v1",
                    scope_id=uuid.UUID(world.scope_id),
                    target_type="episode",
                    target_id=parent_episode_id,
                    target_version_id=None,
                    summary_text=f"Folded summary mentioning {SEGMENT_TEXT} and surviving facts.",
                    summary_hash="a" * 64,
                    template_version="v1",
                    model_identity="test-model",
                    source_manifest_json=[
                        {"segment_id": world.segment_id, "content_sha256": "1" * 64},
                        {"segment_id": world.segment2_id, "content_sha256": "2" * 64},
                    ],
                    coverage_json={"included_segments": 2},
                    omissions_json={},
                    last_event_seq=1,
                    created_at=datetime.now(UTC),
                )
            )
            # Unrelated composite summary referencing only surviving segment (world.segment2_id).
            session.add(
                Summary(
                    summary_id=unrelated_summary_id,
                    projection_version="summaries-v1",
                    scope_id=uuid.UUID(world.scope_id),
                    target_type="episode",
                    target_id=unrelated_episode_id,
                    target_version_id=None,
                    summary_text="Unrelated episode summary with surviving facts only.",
                    summary_hash="b" * 64,
                    template_version="v1",
                    model_identity="test-model",
                    source_manifest_json=[
                        {"segment_id": world.segment2_id, "content_sha256": "2" * 64},
                    ],
                    coverage_json={"included_segments": 1},
                    omissions_json={},
                    last_event_seq=1,
                    created_at=datetime.now(UTC),
                )
            )
            session.commit()

        rid = _run_deletion(env, world)

        # Parent composite summary referencing the retracted segment must be purged
        assert (
            _count(
                env,
                "SELECT count(*) FROM projection.summaries WHERE summary_id = :sid",
                sid=str(composite_summary_id),
            )
            == 0
        )
        # Unrelated summary referencing only live segments must remain intact
        assert (
            _count(
                env,
                "SELECT count(*) FROM projection.summaries WHERE summary_id = :sid",
                sid=str(unrelated_summary_id),
            )
            == 1
        )
        # Dual-channel verification reports zero residue
        report = verify_residues(env, deletion_request_id=rid)
        assert report["ok"] is True
        assert report["channel_reference"]["residues"] == []
        assert report["channel_sampling"]["residues"] == []

        # Adversarial check: if a leaked composite summary referencing the deleted segment
        # appears later, channel_reference detects it via `summaries_source_manifest`
        with env.session_factory() as session:
            session.add(
                Summary(
                    summary_id=uuid.uuid4(),
                    projection_version="summaries-v1",
                    scope_id=uuid.UUID(world.scope_id),
                    target_type="episode",
                    target_id=uuid.uuid4(),
                    target_version_id=None,
                    summary_text="Leaked composite summary.",
                    summary_hash="c" * 64,
                    template_version="v1",
                    model_identity="test-model",
                    source_manifest_json=[
                        {"segment_id": world.segment_id, "content_sha256": "1" * 64},
                    ],
                    coverage_json={"included_segments": 1},
                    omissions_json={},
                    last_event_seq=1,
                    created_at=datetime.now(UTC),
                )
            )
            session.commit()
        leaked_report = verify_residues(env, deletion_request_id=rid)
        assert leaked_report["ok"] is False
        stores = {r["store"] for r in leaked_report["channel_reference"]["residues"]}
        assert "summaries_source_manifest" in stores
