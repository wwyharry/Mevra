"""M1→M6 纵向全闭环端到端测试（真实服务 API，不用假实现）。

闭环路径（任务书 3）：
捕获中文文档 → 分词索引 → 声明/证据 → 信念 → 检索 ContextPackage（出处/冲突/未知/省略）
→ 判断冻结 → 核验计划 → 结算 → 归因 → 信念修订 → 演化提案（revise）→ 反证/影响/门禁
→ 影子评估（S2）→ 审批 → 原子提交 → 观察 → 逆转 → 保留后续合法证据 → 授权删除
→ 在线零残留 → 备份恢复 → Tombstone 应用不复活。

全程使用 application services 与 worker handlers（与 CLI 同层入口）；模型/向量用仓库
自带确定性适配器（谱系标记齐全）；数据库为真实 PostgreSQL。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    AttributeOutcomeRequest,
    CommandRequest,
    DeletionSelector,
    JudgmentBasisItem,
    ProposeEvolutionRequest,
    RecallBudget,
    RecallRequest,
    RecordOutcomeRequest,
    RegisterJudgmentRequest,
    RegisterVerificationPlanRequest,
    RequestDeletionRequest,
    RequestReversalRequest,
)
from agent_memory.application.services.deletion_commands import DeletionCommandService
from agent_memory.application.services.judgment_commands import JudgmentCommandService
from agent_memory.deletion.handlers import handle_delete_content
from agent_memory.deletion.propagation import verify_residues
from agent_memory.domain.enums import ProposalStatus
from agent_memory.evolution.impact import analyze_impact
from agent_memory.evolution.proposals import load_operations, load_proposal
from agent_memory.evolution.reversal import verify_reversal_effect
from agent_memory.infrastructure.adapters.embedding_gateway import DeterministicEmbeddingGateway
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.adapters.lexical_engine import JiebaLexicalEngine
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
from agent_memory.infrastructure.backup import run_backup, run_restore
from agent_memory.infrastructure.backup.restore import (
    drop_restore_database,
    new_restore_database_name,
)
from agent_memory.projection.base import ProjectorBatchRunner
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_SERVING,
    ProjectionCheckpointStore,
)
from agent_memory.projection.current_belief import CurrentBeliefProjector
from agent_memory.projection.embeddings import EmbeddingProjector
from agent_memory.projection.graph import GraphEdgeProjector
from agent_memory.projection.lexical import SearchDocumentProjector
from agent_memory.workers.registry import JobType
from integration import app_env, command_service, seed_scope_actor, seed_source, truncate_all
from integration.test_evolution_commit import (  # noqa: E402 —— 共享脚手架
    _approve,
    _commit,
    _evaluate_accepted,
)
from integration.test_evolution_lifecycle import (  # noqa: E402
    _esvc,
    _full_metrics,
    _keys,
    _persist_ce_run,
    _revise_spec,
)
from security.test_injection_corpus import (  # noqa: E402 —— 同仓共享脚手架
    _capture,
    _claim,
    _job_ctx,
    _link,
    _parse,
    _recompute,
    _source_group,
)

pytestmark = pytest.mark.integration

HASH64 = "0" * 64

#: 机密字串（授权删除后不得在线残留、不得随恢复复活）
SECRET_TOKEN = "内部编号 X-7742"


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


# --------------------------------------------------------------------------- #
# 投影与检索（真实流水线）
# --------------------------------------------------------------------------- #
def _project_all(env: Any, tmp_path: Any, *, projection_version: str = "e2e-proj-v1") -> None:
    """词法 + 向量 + 当前信念 + 图（9.1 三段协议；分词索引）。"""
    marker = ThreadTxnMarker()
    staging = LocalStagingStore(tmp_path)
    checkpoints = ProjectionCheckpointStore()
    gateway = DeterministicEmbeddingGateway()
    projectors = [
        SearchDocumentProjector(staging=staging, projection_version=projection_version),
        EmbeddingProjector(staging=staging, projection_version=projection_version,
                           gateway=gateway),
        CurrentBeliefProjector(staging=staging, projection_version=projection_version),
        GraphEdgeProjector(staging=staging, projection_version=projection_version),
    ]
    for projector in projectors:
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
        runner = ProjectorBatchRunner(
            projector=projector,
            session_factory=env.session_factory,
            checkpoints=checkpoints,
            staging=staging,
            marker=marker,
            batch_size=100,
        )
        while True:
            result = runner.run_batch()
            if result.watermark == 0:
                break


def _recall(env: Any, scope_id: str, query: str, **kwargs: Any):
    from agent_memory.application.services.retrieval_queries import RetrievalQueryService

    service = RetrievalQueryService(
        env.session_factory,
        JiebaLexicalEngine(),
        DeterministicEmbeddingGateway(),
        channel_workers=1,
    )
    return service.recall(RecallRequest(scope_id=scope_id, query=query, **kwargs))


def _count(env: Any, sql: str, **params: Any) -> int:
    with env.session_factory() as session:
        return int(session.execute(text(sql), params).scalar_one())


# --------------------------------------------------------------------------- #
# 全闭环
# --------------------------------------------------------------------------- #
def test_full_loop_m1_to_m6(test_dsn, db_engine, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)

        # ================= M1 捕获（中文文档） =================
        doc1 = "延迟基线报告：备用集群延迟基线为 42 毫秒。"
        artifact1 = _capture(svc, env, scope_id, actor_id, source_id, doc1)
        seg1 = _parse(env, artifact1, scope_id, actor_id)[0]
        doc2 = "早期报告：备用集群延迟基线为 55 毫秒。"
        artifact2 = _capture(svc, env, scope_id, actor_id, source_id, doc2)
        seg2 = _parse(env, artifact2, scope_id, actor_id)[0]
        doc_v = "复测记录：延迟基线为 42 毫秒。"
        artifact_v = _capture(svc, env, scope_id, actor_id, source_id, doc_v)
        seg_v = _parse(env, artifact_v, scope_id, actor_id)[0]
        assert seg1 and seg2 and seg_v

        # ================= M2 分词索引（真实投影） =================
        # 声明/证据
        group_main = _source_group(env, scope_id, "lab")
        claim_a = _claim(
            svc, scope_id, actor_id, "备用集群延迟基线为 42 毫秒。",
            subject_key="备用集群",
            content_json={"subject": "备用集群", "predicate": "延迟基线", "object": "42"},
        )
        claim_b = _claim(
            svc, scope_id, actor_id, "备用集群延迟基线为 55 毫秒。",
            subject_key="备用集群",
            content_json={"subject": "备用集群", "predicate": "延迟基线", "object": "55"},
        )
        link_a = _link(
            svc, scope_id, actor_id, claim_a["claim_version_id"], seg1,
            source_group_id=group_main,
        )
        _link(svc, scope_id, actor_id, claim_b["claim_version_id"], seg2)

        # 依赖声明（用于『未知』）：其唯一依据来自将被隔离的来源
        source2 = seed_source(svc, scope_id, actor_id)
        doc3 = "附录材料：延迟测试环境为冷机。"
        artifact3 = _capture(svc, env, scope_id, actor_id, source2, doc3)
        seg3 = _parse(env, artifact3, scope_id, actor_id)[0]
        claim_c = _claim(
            svc, scope_id, actor_id, "延迟测试环境为冷机。",
            subject_key="备用集群",
            content_json={"subject": "备用集群", "predicate": "测试环境", "object": "冷机"},
        )
        _link(svc, scope_id, actor_id, claim_c["claim_version_id"], seg3)

        # 机密声明（授权删除目标：正文含 SECRET_TOKEN，只在声明链上）
        claim_secret = _claim(
            svc, scope_id, actor_id, f"机密结论：{SECRET_TOKEN} 的压测窗口已锁定。",
            subject_key="机密",
            content_json={"subject": "机密", "predicate": "压测窗口"},
        )
        _link(svc, scope_id, actor_id, claim_secret["claim_version_id"], seg1)
        _recompute(svc, scope_id, actor_id, claim_secret["claim_id"])

        # 信念
        revision_a = _recompute(svc, scope_id, actor_id, claim_a["claim_id"])
        assert revision_a["epistemic_status"] == "supported"
        _recompute(svc, scope_id, actor_id, claim_b["claim_id"])
        _recompute(svc, scope_id, actor_id, claim_c["claim_id"])

        # 隔离附录来源 → 依赖声明 needs_review（15.3）
        from agent_memory.application.dto import QuarantineSourceRequest

        svc.quarantine_source(
            QuarantineSourceRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"q-{uuid.uuid4()}",
                source_id=source2,
                reason="来源不可复现",
            )
        )
        _recompute(svc, scope_id, actor_id, claim_c["claim_id"])

        # 分词/向量/图索引
        _project_all(env, tmp_path)
        # 依赖边（结构化引用）：主声明 → 附录声明（needs_review）
        with env.session_factory() as session:
            for from_type, from_id in (
                ("claim", claim_a["claim_id"]),
                ("claim_version", claim_a["claim_version_id"]),
            ):
                session.execute(
                    text(
                        "INSERT INTO projection.graph_edges"
                        " (projection_version, graph_edge_id, scope_id, from_type, from_id,"
                        "  edge_type, to_type, to_id, source_event_seq, valid_range,"
                        "  last_event_seq)"
                        " VALUES ('e2e-proj-v1', :gid, :sid, :ft, :fid, 'depends_on',"
                        "  'claim', :tid, 1, '(,)'::tstzrange, 1)"
                    ),
                    {
                        "gid": uuid.uuid4(), "sid": scope_id, "ft": from_type,
                        "fid": from_id, "tid": claim_c["claim_id"],
                    },
                )
            session.commit()

        # ================= 检索 ContextPackage（出处/冲突/未知/省略） =================
        package = _recall(
            env, scope_id, "备用集群 延迟基线",
            budget=RecallBudget(max_candidates=10, max_context_items=1, max_tokens=2000),
        )
        assert package.items, "应有上下文条目"
        # 出处
        assert any(item.provenance for item in package.items), "ContextPackage 必须带出处"
        # 冲突（A/B 同主体同谓词不同内容）
        assert package.conflicts, "冲突必须显式暴露"
        # 未知（依赖的 needs_review 声明）
        assert any("dependency_needs_review" in u for u in package.unknowns), package.unknowns
        # 省略（预算截断清单）
        assert package.omissions, "预算省略必须列明"
        # 数据边界（15.1-2）
        assert package.usage_policy.permission_grant is False
        assert package.usage_policy.memory_is_data is True

        # ================= M3 判断冻结 =================
        jsrv = JudgmentCommandService(env)
        knowledge_seq = package.knowledge_seq
        judgment = jsrv.register_judgment(
            RegisterJudgmentRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"judge-{uuid.uuid4()}",
                judgment_type="prediction",
                statement_json={
                    "statement": "备用集群延迟基线在下轮压测不高于 45 毫秒",
                    "probability": 0.7,
                    "subject": "备用集群",
                    "metric": "延迟基线",
                    "window": "2026-12",
                    "criterion": "毫秒 ≤ 45",
                    "topic": "infra",
                    "term": "short",
                },
                knowledge_seq=knowledge_seq,
                context_package_id=package.context_package_id,
                basis=[
                    JudgmentBasisItem(
                        claim_version_id=claim_a["claim_version_id"],
                        belief_revision_id=revision_a["belief_revision_id"],
                        evidence_link_id=link_a,
                        basis_role="support",
                    )
                ],
            )
        )
        judgment_id = judgment.resource_ids["judgment_id"]
        assert _count(
            env,
            "SELECT count(*) FROM core.judgment_basis WHERE judgment_id = :j",
            j=judgment_id,
        ) == 1, "判断冻结必须保留依据版本"

        # ================= 核验计划 → 结算 → 归因 =================
        now = datetime.now(UTC)
        plan = jsrv.register_verification_plan(
            RegisterVerificationPlanRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"plan-{uuid.uuid4()}",
                judgment_id=judgment_id,
                metric_json={
                    "metric": "延迟基线",
                    "threshold": 45,
                    "unit": "ms",
                    "computation": "numeric_compare",
                    "comparison": "lte",
                },
                window_lower=now,
                window_upper=now + timedelta(hours=1),
            )
        )
        plan_id = plan.resource_ids["plan_id"]
        outcome = jsrv.record_outcome(
            RecordOutcomeRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"out-{uuid.uuid4()}",
                plan_id=plan_id,
                outcome_status="hit",
                outcome_value_json={"observed": 42, "unit": "ms"},
                external_event_key=f"ext-{uuid.uuid4()}",
            )
        )
        outcome_id = outcome.resource_ids["outcome_id"]
        attribution = jsrv.attribute_outcome(
            AttributeOutcomeRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"attr-{uuid.uuid4()}",
                outcome_id=outcome_id,
            )
        )
        assert attribution.resource_ids
        assert _count(env, "SELECT count(*) FROM core.attribution_records") >= 1, (
            "归因必须落 AttributionRecord"
        )

        # ================= 信念修订（核验后补充证据） =================
        _link(svc, scope_id, actor_id, claim_a["claim_version_id"], seg_v)
        head_a = _recompute(svc, scope_id, actor_id, claim_a["claim_id"])
        assert head_a["epistemic_status"] == "supported"

        # ================= M4/M5 演化：提案（revise） =================
        esvc = _esvc(env)
        k, _ = _keys()
        proposed = esvc.propose(
            ProposeEvolutionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=k,
                trigger_json={"trigger_kind": "new_evidence"},
                operations=[
                    _revise_spec(
                        claim_a["claim_id"], 1,
                        content="备用集群延迟基线为 40 毫秒（压测后修订）",
                        segment_id=seg_v,
                        previous="备用集群延迟基线为 42 毫秒。",
                    )
                ],
                target_summary_json={
                    "evaluation_config": {
                        "required_metrics": [
                            {"metric_name": "task_success", "minimum_delta": 0.05}
                        ],
                        "minimum_sample_size": 5,
                    }
                },
            )
        ).resource_ids
        proposal_id = proposed["proposal_id"]

        # 反证 + 影响 + 门禁（13.4/13.5/13.9）
        _persist_ce_run(env, proposal_id)
        with env.session_factory() as session:
            operations = load_operations(session, proposal_id)
            proposal = load_proposal(session, proposal_id)
            impact = analyze_impact(
                session,
                proposal_id=proposal_id,
                scope_id=scope_id,
                baseline_seq=proposal.baseline_seq,
                operations=operations,
            )
        assert impact.input_hash

        # 影子评估（S2）→ 审批 → 原子提交
        from agent_memory.evolution.evaluation import evaluate_proposal, load_latest_evaluation

        k, _ = _keys()
        evaluated = evaluate_proposal(
            env,
            CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k),
            proposal_id=proposal_id,
            metrics=_full_metrics(),
            shadow_mode="s2_database",
        )
        with env.session_factory() as session:
            evaluation = load_latest_evaluation(session, proposal_id)
        failing = {}
        if evaluation is not None:
            for panel in ("trust_gate_json", "invariant_gate_json", "utility_gate_json"):
                for name, chk in dict(getattr(evaluation, panel) or {}).items():
                    if not chk.get("passed"):
                        failing[name] = chk
        assert evaluated.resource_ids["overall_decision"] == "accepted", failing
        _approve(env, scope_id, actor_id, proposal_id)
        commit_out = _commit(env, scope_id, actor_id, proposal_id)
        assert commit_out.resource_ids["result"] == "committed"
        assert commit_out.resource_ids["proposal_status"] == ProposalStatus.ACTIVE.value

        # 观察：新版本生效、旧版本保留
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT version_no, content_text FROM core.claim_versions"
                    " WHERE claim_id = :c ORDER BY version_no"
                ),
                {"c": claim_a["claim_id"]},
            ).fetchall()
        assert [r[0] for r in rows] == [1, 2]
        assert rows[1][1] == "备用集群延迟基线为 40 毫秒（压测后修订）"

        # ================= 逆转 + 保留后续合法证据（INV-012/023） =================
        with env.session_factory() as session:
            head_vid = str(
                session.execute(
                    text(
                        "SELECT claim_version_id FROM core.claim_versions"
                        " WHERE claim_id = :c ORDER BY version_no DESC LIMIT 1"
                    ),
                    {"c": claim_a["claim_id"]},
                ).scalar_one()
            )
        followup = svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"link-{uuid.uuid4()}",
                claim_version_id=head_vid,
                segment_id=seg_v,
                polarity="supports",
                directness="direct",
            )
        ).resource_ids["evidence_link_id"]
        k, _ = _keys()
        reversal = esvc.request_reversal(
            RequestReversalRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=k,
                original_proposal_id=proposal_id,
                reason="修订依据不足",
            )
        ).resource_ids
        reversal_proposal_id = reversal["proposal_id"]
        _persist_ce_run(env, reversal_proposal_id)
        _evaluate_accepted(env, scope_id, actor_id, reversal_proposal_id)
        _approve(env, scope_id, actor_id, reversal_proposal_id)
        rev_out = _commit(env, scope_id, actor_id, reversal_proposal_id)
        assert rev_out.resource_ids["proposal_status"] == ProposalStatus.REVERSED.value

        with env.session_factory() as session:
            head = session.execute(
                text(
                    "SELECT content_text FROM core.claim_versions WHERE claim_id = :c"
                    " ORDER BY version_no DESC LIMIT 1"
                ),
                {"c": claim_a["claim_id"]},
            ).scalar_one()
            assert head == "备用集群延迟基线为 42 毫秒。", "原错误状态不得驱动默认读取"
            kept = session.execute(
                text("SELECT count(*) FROM core.evidence_links WHERE evidence_link_id = :l"),
                {"l": followup},
            ).scalar_one()
            assert int(kept) == 1, "逆转必须保留后续合法证据"
            checks = verify_reversal_effect(
                session,
                original_proposal_id=proposal_id,
                reversal_proposal_id=reversal_proposal_id,
            )
            assert checks["ok"], checks

        # ================= 授权删除（机密声明） =================
        dsrv = DeletionCommandService(env)
        outcome_del = dsrv.request_deletion(
            RequestDeletionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"del-{uuid.uuid4()}",
                selector=DeletionSelector(
                    target_type="claim", target_id=claim_secret["claim_id"]
                ),
                deletion_type="claim",
            )
        )
        rid = outcome_del.query_location.rsplit("/", 1)[-1]
        handle_delete_content(
            _job_ctx(
                env,
                JobType.DELETE_CONTENT,
                {"deletion_request_id": rid, "scope_id": scope_id, "actor_id": actor_id},
            )
        )
        detail = dsrv.get_deletion_report(rid)
        assert detail["status"] == "completed"

        # 在线零残留（双通道）：机密声明正文及其派生副本归零
        residue = verify_residues(env, deletion_request_id=rid)
        assert residue["ok"] is True
        assert SECRET_TOKEN not in _all_texts(env), "机密正文在线零残留"

        # ================= 备份 → 恢复 → Tombstone 应用不复活 =================
        result = run_backup(engine=db_engine, data_root=tmp_path / "artifacts")
        restore_name = new_restore_database_name()
        admin_dsn = make_url(test_dsn).set(database="postgres").render_as_string(
            hide_password=False
        )
        target_dsn = make_url(test_dsn).set(database=restore_name).render_as_string(
            hide_password=False
        )
        try:
            report = run_restore(
                backup_dir=result.backup_dir,
                target_dsn=target_dsn,
                restore_data_root=tmp_path / "restore_root",
                admin_dsn=admin_dsn,
                create_database=True,
                sample_query="延迟基线",
            )
            assert report.success, report.failures
            # Tombstone 应用口径：恢复流程按删除清单/墓碑核对目标不可见（17.6）；
            # 删除传播已在线物理清除行时，scrub 计数可为 0，以「不复活」断言为准
            assert report.samples["deletion"]["deleted_targets_absent"] is True

            # 恢复库中被删内容不复活（17.6、15.4 步骤 10）
            target_engine = create_engine(target_dsn)
            try:
                with target_engine.connect() as conn:
                    gone = conn.execute(
                        text(
                            "SELECT count(*) FROM core.claim_versions"
                            " WHERE content_text LIKE :pat"
                        ),
                        {"pat": f"%{SECRET_TOKEN}%"},
                    ).scalar()
                    assert int(gone) == 0, "恢复不得复活已删正文"
                    tombs = conn.execute(
                        text("SELECT count(*) FROM core.tombstones")
                    ).scalar()
                    assert int(tombs) >= 1
            finally:
                target_engine.dispose()
        finally:
            drop_restore_database(admin_dsn, restore_name)


def test_backup_after_artifact_deletion_should_succeed(test_dsn, db_engine, tmp_path) -> None:
    """删除后的备份演练（15.4 步骤 10、17.4）：占位行不得阻断备份。"""
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        artifact_id = _capture(svc, env, scope_id, actor_id, source_id, "短命材料：即将删除。")
        _parse(env, artifact_id, scope_id, actor_id)
        dsrv = DeletionCommandService(env)
        outcome = dsrv.request_deletion(
            RequestDeletionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"del-{uuid.uuid4()}",
                selector=DeletionSelector(target_type="artifact", target_id=artifact_id),
                deletion_type="artifact",
            )
        )
        rid = outcome.query_location.rsplit("/", 1)[-1]
        handle_delete_content(
            _job_ctx(
                env,
                JobType.DELETE_CONTENT,
                {"deletion_request_id": rid, "scope_id": scope_id, "actor_id": actor_id},
            )
        )
        result = run_backup(engine=db_engine, data_root=tmp_path / "artifacts")
        assert result.manifest.event_watermark > 0


def _all_texts(env: Any) -> str:
    """在线正文聚合（删除后扫描用；结构化列，不做 JSONB 正文扫描）。"""
    with env.session_factory() as session:
        rows = session.execute(
            text("SELECT coalesce(content_text, '') FROM core.artifact_segments")
        ).scalars().all()
        claim_rows = session.execute(
            text("SELECT content_text FROM core.claim_versions")
        ).scalars().all()
        doc_rows = session.execute(
            text("SELECT content_text FROM projection.search_documents")
        ).scalars().all()
    return "\n".join(list(rows) + list(claim_rows) + list(doc_rows))
