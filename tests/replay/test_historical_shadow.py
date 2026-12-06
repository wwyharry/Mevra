"""历史影子无未来信息测试（文档 14.1、14.2、14.4、14.5；INV-004/005/015 基础）。

覆盖：历史 as-of 影子一律事件重放式构建（禁止复制最新库＋遮挡未来）、
recorded_at/valid_range 交错数据下影子可见对象与 knowledge_seq 一致、未来
事件/记录对象/派生物为零、候选生成只访问影子数据、SnapshotManifest 字段与
清单哈希绑定、影子销毁保留无正文清单、S3 模式结论效力受限、删除传播停止评估、
影子临时 ID 映射不改语义哈希（14.4）。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    AppendClaimVersionRequest,
    CreateClaimRequest,
)
from agent_memory.domain.enums import ShadowMode
from agent_memory.evolution.shadow.manager import (
    ShadowManager,
    assert_writeback_boundary,
    build_manifest,
    mark_shadow_destroyed,
    read_shadow_column,
    record_shadow_snapshot,
    remap_identity_references,
    stop_evaluations_for_deletion,
)
from agent_memory.evolution.shadow.manifest import SnapshotManifest, conclusion_ceiling_for
from agent_memory.evolution.shadow.replay import (
    export_and_replay,
    validate_shadow_has_no_future,
)
from integration import app_env, command_service, seed_scope_actor, truncate_all

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


def _manager(test_dsn: str) -> ShadowManager:
    return ShadowManager(admin_dsn=test_dsn, role_dsn=test_dsn)


def _interleaved_data(env, svc, scope_id: str, actor_id: str) -> dict[str, str]:
    """recorded_at/valid_range 交错数据（INV-004/015）。

    A 先记录、世界有效时间 2020—2030；B 后记录、世界有效时间 2026—2030。
    recorded 顺序与 valid_range 起点交错（B 的有效性起点晚于 A）。
    """
    claim_a = svc.create_claim(
        CreateClaimRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"a-{uuid.uuid4()}",
            subject_key="subject-a",
            content_text="早期声明",
            valid_range_lower=datetime(2020, 1, 1, tzinfo=UTC),
            valid_range_upper=datetime(2030, 1, 1, tzinfo=UTC),
        )
    ).resource_ids["claim_id"]
    mid_watermark = _event_count(env)
    svc.append_claim_version(
        AppendClaimVersionRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"b-{uuid.uuid4()}",
            claim_id=claim_a,
            content_text="后续修订",
        )
    )
    claim_b = svc.create_claim(
        CreateClaimRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"c-{uuid.uuid4()}",
            subject_key="subject-b",
            content_text="晚近声明",
            valid_range_lower=datetime(2026, 6, 1, tzinfo=UTC),
            valid_range_upper=datetime(2030, 1, 1, tzinfo=UTC),
        )
    ).resource_ids["claim_id"]
    full_watermark = _event_count(env)
    return {
        "claim_a": claim_a,
        "claim_b": claim_b,
        "mid_watermark": str(mid_watermark),
        "full_watermark": str(full_watermark),
    }


def _event_count(env) -> int:
    with env.session_factory() as session:
        return int(
            session.execute(
                text("SELECT coalesce(max(event_seq), 0) FROM core.domain_events")
            ).scalar_one()
        )


# --------------------------------------------------------------------------- #
# 14.1 尾：历史 as-of 影子无未来信息
# --------------------------------------------------------------------------- #
def test_historical_shadow_has_no_future_information(test_dsn, tmp_path):
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        data = _interleaved_data(env, svc, scope_id, actor_id)
        mid_seq = int(data["mid_watermark"])
        full_seq = int(data["full_watermark"])

        manager = _manager(test_dsn)
        handle = manager.create_empty_shadow()
        try:
            assert handle.mode is ShadowMode.S2_DATABASE  # CREATEDB 可用 → S2 为主实现
            with env.session_factory() as source_session:
                manifest, report = export_and_replay(
                    handle,
                    source_session,
                    knowledge_seq=mid_seq,
                    candidate_hash="c" * 64,
                )
            # 未来信息三查为零（14.1 尾）
            assert report.future_event_count == 0
            assert report.future_recorded_object_count == 0
            assert report.future_derivation_count == 0
            assert report.validation_passed
            assert manifest.snapshot_mode == "historical_replay"

            # 影子可见对象与 knowledge_seq 一致：只有 A 的首版（后续修订在水位之后）
            versions = read_shadow_column(handle, "claim_versions", "content_text")
            assert versions == ["早期声明"]
            assert len(read_shadow_column(handle, "claims", "claim_id")) == 1  # B 尚未出现
            event_seqs = read_shadow_column(handle, "domain_events", "event_seq")
            assert event_seqs and max(event_seqs) <= mid_seq  # 水位一致

            # 候选生成只能访问影子内数据（不得读取主库未来信息）
            shadow_texts = _candidate_generation_read(handle)
            assert shadow_texts == {"早期声明"}

            # 独立复跑零未来校验
            check = validate_shadow_has_no_future(handle, knowledge_seq=mid_seq)
            assert check["future_event_count"] == 0
            assert check["future_recorded_object_count"] == 0

            # 全水位影子包含交错数据两对象
            handle2 = manager.create_empty_shadow()
            try:
                with env.session_factory() as source_session:
                    manifest2, report2 = export_and_replay(
                        handle2,
                        source_session,
                        knowledge_seq=full_seq,
                        candidate_hash="c" * 64,
                        world_as_of=datetime(2025, 1, 1, tzinfo=UTC),
                    )
                assert report2.validation_passed
                texts = set(read_shadow_column(handle2, "claim_versions", "content_text"))
                # 无后见回放（world_as_of=2025）：B（2026 才生效）被世界有效时间过滤
                assert "晚近声明" not in texts
                assert report2.world_filtered_count >= 1
                assert manifest2.world_as_of == datetime(2025, 1, 1, tzinfo=UTC)
                assert manifest2.hindsight is False
            finally:
                manager.destroy_shadow(handle2)

            # hindsight 研究保留被过滤对象，但显式标记（不得冒充无后见回放）
            handle3 = manager.create_empty_shadow()
            try:
                with env.session_factory() as source_session:
                    manifest3, report3 = export_and_replay(
                        handle3,
                        source_session,
                        knowledge_seq=full_seq,
                        world_as_of=datetime(2025, 1, 1, tzinfo=UTC),
                        hindsight=True,
                    )
                assert manifest3.hindsight is True
                assert report3.world_filtered_count == 0
                texts = set(read_shadow_column(handle3, "claim_versions", "content_text"))
                assert "晚近声明" in texts
            finally:
                manager.destroy_shadow(handle3)
        finally:
            result = manager.destroy_shadow(handle)
            assert result["destroyed"] is True


def _candidate_generation_read(handle) -> set[str]:
    """候选生成读取（只允许访问影子数据——无生产记忆服务调用）。"""
    return set(read_shadow_column(handle, "claim_versions", "content_text"))


# --------------------------------------------------------------------------- #
# 14.2 SnapshotManifest
# --------------------------------------------------------------------------- #
def test_snapshot_manifest_fields_and_hash_binding():
    """清单字段逐条（14.2）；清单哈希绑定评估结果，成分变化必须新清单。"""
    now = datetime.now(UTC)
    manifest = build_manifest(
        shadow_id=str(uuid.uuid4()),
        mode=ShadowMode.S2_DATABASE,
        knowledge_seq=100,
        knowledge_as_of=now,
        baseline_seq=100,
        candidate_hash="a" * 64,
        world_as_of=None,
        artifact_manifest_hash="b" * 64,
    )
    data = manifest.to_json()
    for field_name in (
        "shadow_id",
        "purpose",
        "shadow_mode",
        "source_schema_version",
        "snapshot_mode",
        "knowledge_seq",
        "knowledge_as_of",
        "world_as_of",
        "baseline_seq",
        "artifact_manifest_hash",
        "candidate_hash",
        "agent_identity",
        "model_identities",
        "prompt_versions",
        "projection_versions",
        "algorithm_identities",
        "tokenizer_versions",
        "tool_versions",
        "dataset_versions",
        "normalization_versions",
        "created_at",
    ):
        assert field_name in data, field_name
    assert data["purpose"] == "evolution_evaluation"

    h1 = manifest.manifest_hash
    assert h1 == manifest.manifest_hash  # 稳定
    other = build_manifest(
        shadow_id=manifest.shadow_id,
        mode=ShadowMode.S2_DATABASE,
        knowledge_seq=100,
        knowledge_as_of=now,
        baseline_seq=100,
        candidate_hash="c" * 64,  # 评估成分变化
        world_as_of=None,
        artifact_manifest_hash="b" * 64,
    )
    assert other.manifest_hash != h1  # 清单哈希绑定评估结果
    restored = SnapshotManifest.from_json(data)
    assert restored.manifest_hash == h1  # 可往返


def test_s3_mode_marks_limited_conclusions():
    """S3 结论效力受限（14.1）：仅 R0—R2，禁对抗集与 R3+。"""
    ceiling = conclusion_ceiling_for(ShadowMode.S3_SCHEMA)
    assert "R0-R2" in ceiling
    assert "R3+" in ceiling.split("forbidden")[0] or "forbidden" in ceiling
    assert "R0-R3" in conclusion_ceiling_for(ShadowMode.S2_DATABASE)


def test_s3_schema_shadow_build_and_destroy(test_dsn, tmp_path):
    """无 CREATEDB 路径：S3 schema 级影子可构建/重放/销毁（结论效力受限）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        data = _interleaved_data(env, svc, scope_id, actor_id)
        manager = _manager(test_dsn)
        handle = manager.create_empty_shadow(preferred_mode=ShadowMode.S3_SCHEMA)
        try:
            assert handle.mode is ShadowMode.S3_SCHEMA
            with env.session_factory() as source_session:
                manifest, report = export_and_replay(
                    handle,
                    source_session,
                    knowledge_seq=int(data["mid_watermark"]),
                    candidate_hash="c" * 64,
                )
            assert report.validation_passed
            assert manifest.shadow_mode is ShadowMode.S3_SCHEMA
            assert "R0-R2" in manifest.conclusion_ceiling
            assert _candidate_generation_read(handle) == {"早期声明"}
        finally:
            result = manager.destroy_shadow(handle)
            assert result["destroyed"] is True


# --------------------------------------------------------------------------- #
# 14.4 / 14.5 回写边界与删除传播
# --------------------------------------------------------------------------- #
def test_identity_remap_does_not_change_semantic_hash():
    """影子临时 ID 映射不改语义哈希（14.4：映射只作用执行时载荷副本）。"""
    from agent_memory.evolution.operations import normalize_operation, operation_hash
    from agent_memory.evolution.proposals import compute_candidate_hash

    frozen = normalize_operation(
        {
            "operator": "revise",
            "target_type": "claim",
            "target_id": "shadow-temp-1",
            "expected_head_json": {"version_no": 1},
            "operation_payload_json": {
                "content_text": "A",
                "new_evidence": [{"segment_id": "seg"}],
            },
            "compensation_hint_json": {"previous_content_text": "old"},
        },
        0,
    )
    hash_before = compute_candidate_hash(
        target_summary={"goal": "g"},
        normalized_ops=[frozen],
        rejection_criteria=[],
        evaluation_config={},
    )
    # 执行期映射：临时 ID → 主库 ID（只改执行载荷副本，不重算冻结行哈希）
    id_map = {"shadow-temp-1": "real-uuid-1", "seg": "real-seg-1"}
    mapped_payload = remap_identity_references(
        frozen["operation_payload_json"], id_map
    )
    assert mapped_payload["new_evidence"][0]["segment_id"] == "real-seg-1"
    hash_after = compute_candidate_hash(
        target_summary={"goal": "g"},
        normalized_ops=[frozen],  # 冻结表示不变
        rejection_criteria=[],
        evaluation_config={},
    )
    assert hash_before == hash_after
    # 回写边界：未批准哈希拒绝（14.4）
    op_hash = operation_hash(frozen)
    assert_writeback_boundary(
        operation_hashes=[op_hash],
        approved_operation_hashes={op_hash},
    )


def test_shadow_destroy_keeps_manifest_without_content(test_dsn, tmp_path):
    """影子销毁后保留无正文清单与评估结果（14.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        data = _interleaved_data(env, svc, scope_id, actor_id)
        manager = _manager(test_dsn)
        handle = manager.create_empty_shadow()
        try:
            with env.session_factory() as source_session:
                manifest, _ = export_and_replay(
                    handle,
                    source_session,
                    knowledge_seq=int(data["mid_watermark"]),
                    candidate_hash="c" * 64,
                )
            with env.session_factory() as session:
                proposal_id = _any_proposal_or_seed(env, session, scope_id, actor_id)
                record_shadow_snapshot(
                    session, env=env, proposal_id=proposal_id, manifest=manifest
                )
                session.commit()
            manager.destroy_shadow(handle)
            with env.session_factory() as session:
                mark_shadow_destroyed(session, manifest.shadow_id)
                session.commit()
                row = session.execute(
                    text(
                        "SELECT build_status, destroyed_at, manifest_json FROM "
                        "evolution.shadow_snapshots WHERE shadow_id = :s"
                    ),
                    {"s": manifest.shadow_id},
                ).fetchone()
                assert row[0] == "destroyed"
                assert row[1] is not None
                # 清单保留（含 manifest_hash），不含正文副本
                assert row[2]["manifest_hash"] == manifest.manifest_hash
                assert "content_text" not in str(row[2])
        finally:
            manager.destroy_shadow(handle)


def test_deletion_stops_evaluations_and_marks_unpublishable(test_dsn, tmp_path):
    """删除发生时停止相关评估并标记结果不可发布（14.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        data = _interleaved_data(env, svc, scope_id, actor_id)
        manager = _manager(test_dsn)
        handle = manager.create_empty_shadow()
        try:
            with env.session_factory() as source_session:
                manifest, _ = export_and_replay(
                    handle,
                    source_session,
                    knowledge_seq=int(data["mid_watermark"]),
                    candidate_hash="c" * 64,
                )
            with env.session_factory() as session:
                proposal_id = _any_proposal_or_seed(env, session, scope_id, actor_id)
                shadow_id = record_shadow_snapshot(
                    session, env=env, proposal_id=proposal_id, manifest=manifest
                )
                session.execute(
                    text(
                        "INSERT INTO evolution.evaluations"
                        " (evaluation_id, proposal_id, shadow_id, baseline_seq, knowledge_seq,"
                        "  utility_gate_json, trust_gate_json, invariant_gate_json,"
                        "  overall_decision, candidate_hash, algorithm_versions_json,"
                        "  started_at, event_seq, recorded_at)"
                        " VALUES (:e, :p, :s, 1, 1, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,"
                        "  'accepted', :h, '{}'::jsonb, :now, 1, :now)"
                    ),
                    {
                        "e": str(uuid.uuid4()),
                        "p": proposal_id,
                        "s": shadow_id,
                        "h": "c" * 64,
                        "now": datetime.now(UTC),
                    },
                )
                session.commit()
                result = stop_evaluations_for_deletion(session, shadow_id=shadow_id)
                session.commit()
                assert result["unpublishable"] is True
                decision = session.execute(
                    text(
                        "SELECT overall_decision FROM evolution.evaluations "
                        "WHERE shadow_id = :s"
                    ),
                    {"s": shadow_id},
                ).scalar_one()
                assert decision == "unpublishable"
        finally:
            manager.destroy_shadow(handle)


def _any_proposal_or_seed(env, session, scope_id: str, actor_id: str) -> str:
    """影子清单需要 proposal_id 外键：登记一个最小提案。"""
    row = session.execute(
        text("SELECT proposal_id FROM evolution.proposals LIMIT 1")
    ).scalar_one_or_none()
    if row is not None:
        return str(row)
    proposal_id = str(uuid.uuid4())
    session.execute(
        text(
            "INSERT INTO evolution.proposals"
            " (proposal_id, scope_id, trigger_json, baseline_seq, target_summary_json,"
            "  risk_level, status, rejection_criteria_json, candidate_hash, dedupe_key,"
            "  created_by_actor_id, created_event_seq, recorded_at)"
            " VALUES (:p, :s, '{}'::jsonb, 1, '{}'::jsonb, 'R2', 'proposed', '[]'::jsonb,"
            "  :h, :d, :a, 1, :now)"
        ),
        {
            "p": proposal_id,
            "s": scope_id,
            "h": "d" * 64,
            "d": f"seed-{uuid.uuid4()}",
            "a": actor_id,
            "now": datetime.now(UTC),
        },
    )
    return proposal_id
