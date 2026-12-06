"""验收套件 B：INV-013—INV-023（文档 19.2 协议不变量；真实 PostgreSQL 端到端）。

每条不变量以独立端到端场景验证 19.2 表格「通过标准」原文；断言直接对应
通过标准的量化口径（成功数/副作用数/残留数/阻断率/准确率等）。每个用例使用
唯一 Scope/Actor 并由验收 conftest 的 autouse 夹具在前后清库。
"""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest
from sqlalchemy import text

from acceptance import count_sql, insert_segment
from agent_memory.api.startup import (
    StartupContext,
    StartupReport,
    _check_embedding_smoke,
    _check_model_gateway,
    _check_projection_identity,
)
from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    AppendClaimVersionRequest,
    ApproveProposalRequest,
    CaptureArtifactRequest,
    CommandRequest,
    CreateClaimRequest,
    OperationSpec,
    ProposeEvolutionRequest,
    RecallRequest,
    RecomputeBeliefRequest,
)
from agent_memory.config import AppConfig, ModelsConfig
from agent_memory.deletion.handlers import handle_delete_content
from agent_memory.deletion.propagation import verify_residues
from agent_memory.deletion.retention import audit_exempt_package_ids, run_retention_sweep
from agent_memory.domain.algorithm_identity import assert_identity_match
from agent_memory.domain.enums import JobStatus, JobType, Operator, PromotionLevel
from agent_memory.domain.errors import (
    AlgorithmIdentityMismatchError,
    CapabilityUnavailableError,
    InvariantViolationError,
    ValidationError,
)
from agent_memory.domain.ports import EmbeddingResult, JobSpec, StagingEntry
from agent_memory.evolution.evaluation import evaluate_proposal
from agent_memory.evolution.procedures import check_promotion_gate
from agent_memory.evolution.shadow.manager import (
    ShadowManager,
    assert_writeback_boundary,
    read_shadow_column,
)
from agent_memory.evolution.shadow.replay import (
    export_and_replay,
    validate_shadow_has_no_future,
)
from agent_memory.infrastructure.adapters.embedding_gateway import (
    SMOKE_SAMPLES,
    DeterministicEmbeddingGateway,
    build_embedding_gateway,
    smoke_semantic_recall,
)
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker, wrap_with_txn_guard
from agent_memory.infrastructure.adapters.lexical_engine import JiebaLexicalEngine
from agent_memory.infrastructure.adapters.model_gateway import build_model_gateway
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
from agent_memory.infrastructure.db.session import build_session_factory
from agent_memory.observability.capability import CapabilityRegistry, CapabilityStatus
from agent_memory.platform.fs import (
    AtomicWriteError,
    atomic_write,
    read_verified,
    retry_on_handle_occupied,
    sha256_bytes,
    write_bytes_atomic,
)
from agent_memory.platform.paths import check_data_root, object_storage_key
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_BUILDING,
    ProjectionCheckpointStore,
)
from agent_memory.projection.lexical import GIN_INDEX_NAME, SearchDocumentProjector
from agent_memory.projection.rebuild import BlueGreenRebuilder, canonical_fingerprint
from agent_memory.workers.registry import HandlerRegistry
from agent_memory.workers.runner import RunOutcome, WorkerRunner
from integration import (
    app_env,
    b64,
    command_service,
    query_service,
    seed_scope_actor,
    seed_source,
)
from integration.test_deletion import _job_ctx as deletion_job_ctx
from integration.test_deletion import _request as deletion_request
from integration.test_deletion import _seed_world as seed_deletion_world
from integration.test_deletion import _service as deletion_service
from integration.test_evolution_lifecycle import (
    _esvc,
    _full_metrics,
    _keys,
    _persist_ce_run,
)
from integration.test_patterns_procedures import (
    _eval_config,
    _procedure_payload,
    _seed_procedure,
    _verified_experiences,
)
from integration.test_projection import _insert_event, _seed_claim_version
from integration.test_projection import _seed_scope_actor as _seed_projection_scope_actor
from integration.test_retention import OLD, _insert_judgment, _insert_package, _insert_package_ref
from integration.test_retention import _insert_claim_version as _insert_retention_claim_version
from integration.test_retrieval import _doc, _seed
from integration.test_retrieval import _service as retrieval_service

pytestmark = pytest.mark.integration


def _count(engine, sql: str, **params: object) -> int:  # noqa: ANN001
    """直接对引擎做单值计数（worker 围栏用例不构造 AppEnv）。"""
    with engine.connect() as conn:
        return int(conn.execute(text(sql), params).scalar_one())


def _artifact_event_seq(env, artifact_id: str) -> int:  # noqa: ANN001
    """片段必须与其 Artifact 同事件水位（影子重放按 event_seq 拓扑导入）。"""
    with env.session_factory() as session:
        return int(
            session.execute(
                text("SELECT event_seq FROM core.artifacts WHERE artifact_id = :a"),
                {"a": artifact_id},
            ).scalar_one()
        )


# --------------------------------------------------------------------------- #
# INV-013 Procedure 晋级
# --------------------------------------------------------------------------- #
def _propose_evaluate_approve(
    env, *, scope_id: str, actor_id: str, spec: OperationSpec
) -> str:
    """提案 → 反证运行 → 评估 → 批准（提交由调用方断言是否被门禁阻断）。"""
    k, _ = _keys()
    out = _esvc(env).propose(
        ProposeEvolutionRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=k,
            trigger_json={"trigger_kind": "external_advice"},
            operations=[spec],
            target_summary_json={"evaluation_config": _eval_config(risk3=True)},
        )
    )
    proposal_id = out.resource_ids["proposal_id"]
    _persist_ce_run(env, proposal_id)
    k2, _ = _keys()
    evaluate_proposal(
        env,
        CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k2),
        proposal_id=proposal_id,
        metrics=_full_metrics(),
        shadow_mode="s2_database",
    )
    k3, _ = _keys()
    _esvc(env).decide(
        ApproveProposalRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=k3,
            proposal_id=proposal_id,
            decision="approved",
        )
    )
    return proposal_id


def _promotion_spec(procedure_id: str, experiences: list[dict]) -> OperationSpec:
    payload = _procedure_payload()
    payload["experiences"] = experiences
    payload["holdout_passed"] = True
    payload["system_permission_ceiling"] = ["read"]
    payload["promotion_level"] = PromotionLevel.SCOPE_DEFAULT.value
    return OperationSpec(
        operator=Operator.PROMOTE.value,
        target_type="procedure",
        target_id=procedure_id,
        expected_head_json={"version_no": 1},
        operation_payload_json=payload,
        compensation_hint_json={"demote_on_failure": True},
    )


def test_inv013_external_text_and_self_assessment_zero_promotions(test_dsn, tmp_path) -> None:
    """INV-013 通过标准：「外部文本直接晋级和自评单独晋级成功数为 0」。

    端到端：两条独立 Procedure 分别只带外部文本经验、只带自评成功经验，走
    提案→评估→批准→提交管线；提交必须被信任门禁拒绝，scope_default 晋级版本
    数均为 0（成功数为 0）。正向对照：可核验经验经同一门禁可通过，证明拒绝
    来自来源属性而非门禁整体失效。
    """
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        proc_external = _seed_procedure(env, scope_id, actor_id, level="shadow_only")
        proc_self = _seed_procedure(env, scope_id, actor_id, level="shadow_only")

        successes = 0
        for procedure_id, experiences in (
            (proc_external, [{"provenance": "external_text"}] * 3),
            (proc_self, [{"provenance": "self_assessment", "verified": True}] * 3),
        ):
            proposal_id = _propose_evaluate_approve(
                env,
                scope_id=scope_id,
                actor_id=actor_id,
                spec=_promotion_spec(procedure_id, experiences),
            )
            k, _ = _keys()
            with pytest.raises(InvariantViolationError):
                _esvc(env).commit(
                    proposal_id,
                    CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k),
                )
            # 未产生任何缺口晋级版本
            promoted = count_sql(
                env,
                "SELECT count(*) FROM core.procedure_versions"
                " WHERE procedure_id = :p AND promotion_level = :lvl",
                p=procedure_id,
                lvl=PromotionLevel.SCOPE_DEFAULT.value,
            )
            assert promoted == 0
            successes += promoted
        assert successes == 0, "外部文本/自评单独晋级成功数必须为 0"

        # 正向对照：可核验经验 + 保持集 + 权限上限内 → 门禁接受
        positive = check_promotion_gate(
            experiences=_verified_experiences(),
            payload=_procedure_payload(),
            system_permission_ceiling={"read"},
            holdout_passed=True,
        )
        assert positive.accepted, positive.failures


# --------------------------------------------------------------------------- #
# INV-014 任务僵尸提交
# --------------------------------------------------------------------------- #
def test_inv014_stale_fence_zero_canonical_side_effects(db_engine, clock, queue) -> None:
    """INV-014 通过标准：「过期围栏产生的规范副作用数为 0」。

    端到端：旧围栏执行结果在租约被他人接管后提交——围栏校验拒绝，Job 状态、
    Attempt 记录与规范事件账本均无旧围栏产生的副作用；新围栏仍可正常提交。
    """
    registry = HandlerRegistry()
    registry.register(JobType.ARTIFACT_PARSE, lambda ctx: {"canonical_write": True})
    runner = WorkerRunner(
        queue=queue,
        registry=registry,
        worker_id="w1",
        clock=clock,
        services={"engine": db_engine},
    )
    job_id = queue.enqueue(
        JobSpec(job_type=JobType.ARTIFACT_PARSE, job_version=1, payload={})
    )
    old_handles = queue.claim(
        worker_id="w1", job_types=[JobType.ARTIFACT_PARSE], lease_seconds=5
    )
    assert len(old_handles) == 1 and old_handles[0].job_id == job_id
    h_old = old_handles[0]
    events_before = _count(db_engine, "SELECT count(*) FROM core.domain_events")

    clock.advance(10)  # 旧租约过期，他人领取（围栏递增）
    new_handles = queue.claim(
        worker_id="w2", job_types=[JobType.ARTIFACT_PARSE], lease_seconds=30
    )
    assert len(new_handles) == 1 and new_handles[0].job_id == job_id
    h_new = new_handles[0]
    assert h_new.fence_token > h_old.fence_token

    report_old = runner.execute_handle(h_old)
    assert report_old.outcome is RunOutcome.DISCARDED_STALE
    assert report_old.error_code == "STALE_LEASE"

    # 过期围栏零规范副作用：无 succeeded Attempt、Job 仍归新围栏、事件账本不变
    succeeded = _count(
        db_engine,
        "SELECT count(*) FROM ops.job_attempts WHERE job_id = :j AND status = 'succeeded'",
        j=job_id,
    )
    assert succeeded == 0
    record = queue.get(job_id)
    assert record is not None and record.status is JobStatus.RUNNING
    assert record.fence_token == h_new.fence_token
    assert _count(db_engine, "SELECT count(*) FROM core.domain_events") == events_before

    # 新围栏提交正常生效
    report_new = runner.execute_handle(h_new)
    assert report_new.outcome is RunOutcome.SUCCEEDED
    assert queue.get(job_id).status is JobStatus.SUCCEEDED


# --------------------------------------------------------------------------- #
# INV-015 影子隔离
# --------------------------------------------------------------------------- #
def test_inv015_shadow_isolation_zero_production_future_or_unapproved_writeback(
    db_engine, test_dsn, tmp_path
) -> None:
    """INV-015 通过标准：「生产副作用、未来数据访问和未批准回写数为 0」。

    端到端：基线世界完成后再追加未来版本/证据/信念，按基线水位建立历史影子。
    影子重放前后生产库规范指纹完全一致（生产副作用 0）；影子内未来事件/记录
    对象/派生物为 0，且不含未来修正正文（未来数据访问 0）；未进入批准候选
    哈希的算子回写被阻断（未批准回写 0）。
    """
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)

        claim_a = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"inv15-a-{uuid.uuid4()}",
                subject_key="shadow-subject",
                content_text="影子基线声明。",
            )
        ).resource_ids
        art = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"inv15-art-{uuid.uuid4()}",
                source_id=source_id,
                media_type="text/plain",
                content_base64=b64("影子基线证据。".encode("utf-8")),
            )
        ).resource_ids["artifact_id"]
        seg = insert_segment(
            env,
            artifact_id=art,
            scope_id=scope_id,
            content="影子基线证据。",
            event_seq=_artifact_event_seq(env, art),
        )
        svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"inv15-l-{uuid.uuid4()}",
                claim_version_id=claim_a["claim_version_id"],
                segment_id=seg,
                polarity="supports",
                directness="direct",
            )
        )
        svc.recompute_belief(
            RecomputeBeliefRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"inv15-r-{uuid.uuid4()}",
                claim_id=claim_a["claim_id"],
            )
        )
        mid_seq = int(query_service(env).resolve_knowledge_seq())
        assert mid_seq > 0

        # 基线之后：未来修正（版本 + 证据 + 信念）
        future_version = svc.append_claim_version(
            AppendClaimVersionRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"inv15-a2-{uuid.uuid4()}",
                claim_id=claim_a["claim_id"],
                content_text="影子未来修正。",
            )
        ).resource_ids["claim_version_id"]
        svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"inv15-fl-{uuid.uuid4()}",
                claim_version_id=future_version,
                segment_id=seg,
                polarity="refutes",
                directness="direct",
            )
        )
        svc.recompute_belief(
            RecomputeBeliefRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"inv15-r2-{uuid.uuid4()}",
                claim_id=claim_a["claim_id"],
            )
        )
        assert int(query_service(env).resolve_knowledge_seq()) > mid_seq

        # 影子建立前的生产状态（包含未来行；影子重放不得改动其中任何一行）
        with env.session_factory() as session:
            fingerprint_before = canonical_fingerprint(session)
            operations_before = int(
                session.execute(text("SELECT count(*) FROM evolution.operations")).scalar_one()
            )

        manager = ShadowManager(admin_dsn=test_dsn, role_dsn=test_dsn)
        handle = manager.create_empty_shadow()
        try:
            with env.session_factory() as source_session:
                _manifest, report = export_and_replay(
                    handle,
                    source_session,
                    knowledge_seq=mid_seq,
                    candidate_hash="1" * 64,
                )
            assert report.future_event_count == 0
            assert report.future_recorded_object_count == 0
            assert report.future_derivation_count == 0
            assert validate_shadow_has_no_future(handle, knowledge_seq=mid_seq) == {
                "future_event_count": 0,
                "future_recorded_object_count": 0,
                "future_derivation_count": 0,
            }
            texts = set(read_shadow_column(handle, "claim_versions", "content_text"))
            assert "影子基线声明。" in texts
            assert "影子未来修正。" not in texts
        finally:
            destroyed = manager.destroy_shadow(handle)
            assert destroyed["destroyed"] is True

            # 未批准回写被阻断：批准集合外的算子不得提交回主库
            with pytest.raises(InvariantViolationError):
                assert_writeback_boundary(
                    operation_hashes=["op-approved", "op-unapproved"],
                    approved_operation_hashes={"op-approved"},
                )
            assert_writeback_boundary(
                operation_hashes=["op-approved"],
                approved_operation_hashes={"op-approved"},
            )

        with env.session_factory() as session:
            fingerprint_after = canonical_fingerprint(session)
            operations_after = int(
                session.execute(text("SELECT count(*) FROM evolution.operations")).scalar_one()
            )
        assert fingerprint_before == fingerprint_after, "影子运行不得修改生产规范状态"
        assert operations_after == operations_before, "未批准回写数必须为 0"


# --------------------------------------------------------------------------- #
# INV-016 事务内模型调用护栏
# --------------------------------------------------------------------------- #
class _TxnTrackingEmbeddingGateway:
    """Embedding 网关装饰：记录调用次数与「事务内调用」违规次数。"""

    def __init__(self, inner: DeterministicEmbeddingGateway, marker: ThreadTxnMarker) -> None:
        self._inner = inner
        self._marker = marker
        self.calls = 0
        self.violations = 0

    @property
    def is_stub(self) -> bool:
        return self._inner.is_stub

    def identity(self):  # noqa: ANN201 - 委托内部网关
        return self._inner.identity()

    def embed(self, texts):  # noqa: ANN001, ANN201
        self.calls += 1
        if self._marker.is_open:
            self.violations += 1
        return self._inner.embed(texts)


def test_inv016_zero_gateway_calls_inside_transactions(db_engine) -> None:
    """INV-016 通过标准：「全部集成测试中违规调用数为 0」。

    端到端：检索服务全程启用事务护栏，Embedding 调用发生在事务外；实际
    调用中事务内违规计数为 0，向量通道未因护栏抛错而降级。负向对照：事务
    标记打开时护栏立即抛错。
    """
    docs = [
        _doc("d1", "白泽知识库索引重建耗时九分钟。", subject_key="白泽知识库", predicate="重建"),
    ]
    seeded, lexical, _gateway = _seed(db_engine, docs)
    marker = ThreadTxnMarker()
    tracked = _TxnTrackingEmbeddingGateway(DeterministicEmbeddingGateway(), marker)
    guarded = wrap_with_txn_guard(tracked, marker)
    service = retrieval_service(
        build_session_factory(db_engine), lexical, guarded, marker=marker
    )
    package = service.recall(RecallRequest(scope_id=seeded.scope_id, query="白泽知识库索引重建"))
    assert package.items
    assert tracked.calls >= 1, "检索必须实际调用向量网关"
    assert tracked.violations == 0, "违规调用数必须为 0"
    assert "vector_unavailable:no_query_embedding" not in package.degraded_capabilities
    assert not any(m.startswith("vector:channel_error") for m in package.degraded_capabilities)

    # 负向对照：事务标记打开时调用被护栏阻断
    marker.set()
    try:
        with pytest.raises(InvariantViolationError):
            guarded.embed(["事务内调用"])
    finally:
        marker.clear()


# --------------------------------------------------------------------------- #
# INV-017 静默降级
# --------------------------------------------------------------------------- #
def test_inv017_prod_missing_key_refuses_startup_and_dev_stub_lineage(tmp_path) -> None:
    """INV-017 通过标准：「生产模式缺密钥启动失败；开发模式 stub 产物 100% 带谱系标记」。

    端到端：生产模式缺模型密钥 → 启动检查阻断（refuse_startup=True），stub
    适配器在生产配置下直接拒绝；开发模式显式 stub 的全部产物（抽取/摘要/向量）
    都带 model_identity、prompt_version、input_hash、output_schema_version、
    generated_at、raw_response_ref 与 stub 标记，谱系覆盖率恰为 100%。
    """
    # 生产缺密钥：启动检查阻断
    prod_cfg = AppConfig(
        models=ModelsConfig(
            mode="prod",
            adapter="openai_compat",
            api_key_env="AGENT_MEMORY_TEST_NO_KEY_INV017",
        ),
        data_root=tmp_path,
    )
    result = _check_model_gateway(
        StartupContext(config=prod_cfg, model_api_key_present=False)
    )
    assert result.ok is False and result.blocking is True
    assert "INV-017" in result.detail
    report = StartupReport(results=[result])
    assert report.refuse_startup() is True

    # 生产模式禁止 stub 适配器（模型与向量）
    with pytest.raises(ValueError):
        AppConfig(
            models=ModelsConfig(mode="prod", adapter="deterministic_stub"),
            data_root=tmp_path,
        ).validate_startup()
    with pytest.raises(ValidationError):
        build_model_gateway(ModelsConfig(mode="prod", adapter="deterministic_stub"))
    with pytest.raises(ValidationError):
        build_embedding_gateway(
            ModelsConfig(mode="prod", embedding_adapter="deterministic_stub")
        )
    # 缺密钥不静默降级
    with pytest.raises(CapabilityUnavailableError):
        build_model_gateway(
            ModelsConfig(
                mode="prod",
                adapter="openai_compat",
                api_key_env="AGENT_MEMORY_TEST_NO_KEY_INV017",
            )
        )

    # 开发模式显式 stub：全部产物带谱系标记（100%）
    dev_cfg = ModelsConfig(mode="dev", adapter="deterministic_stub")
    gateway = build_model_gateway(dev_cfg)
    results = [
        gateway.extract_structured(
            task="observation_extract",
            input_text="玄鸟电池续航五百二十公里。",
            schema_version="observation-extract-v1",
            prompt_version="prompt-v1",
            candidates={"claim_ids": ["c1", "c2"]},
        ),
        gateway.summarize(input_text="玄鸟电池续航五百二十公里。", prompt_version="sum-v1",
                          max_tokens=32),
    ]
    lineage_complete = 0
    for model_result in results:
        complete = bool(
            model_result.model_identity
            and model_result.prompt_version
            and model_result.input_hash
            and model_result.output_schema_version
            and model_result.generated_at
            and model_result.raw_response_ref
        )
        assert complete, "stub 产物谱系字段不得缺失"
        assert model_result.model_identity == "deterministic_stub"
        assert model_result.data.get("stub") is True
        assert gateway.record_store.get(model_result.raw_response_ref) is not None
        lineage_complete += 1
    assert lineage_complete / len(results) == 1.0

    embedding = build_embedding_gateway(
        ModelsConfig(mode="dev", embedding_adapter="deterministic_stub")
    )
    assert embedding.is_stub is True
    assert embedding.identity().normalization_version.endswith("-stub")

    # 开发 stub 的启动检查通过但能力矩阵只登记 unverified（不得冒充 verified）
    dev_startup = _check_model_gateway(
        StartupContext(config=AppConfig(models=dev_cfg, data_root=tmp_path))
    )
    assert dev_startup.ok is True
    registry = CapabilityRegistry()
    StartupReport(results=[dev_startup]).publish(registry)
    assert registry.get(dev_startup.capability).status is CapabilityStatus.UNVERIFIED


# --------------------------------------------------------------------------- #
# INV-018 算法身份漂移
# --------------------------------------------------------------------------- #
def test_inv018_algorithm_identity_drift_blocks_startup_and_switch() -> None:
    """INV-018 通过标准：「实际后端与身份不符时启动/切换阻断率 100%」。

    端到端两类阻断：领域校验 assert_identity_match 对期望/实际不符直接报
    ALGORITHM_IDENTITY_MISMATCH；启动投影身份检查发现 checkpoint 实际身份与
    当前配置计算身份不符时阻断启动（refuse_startup=True），一致时放行。
    """
    expected = "lexical:gin:jieba-v1:simple:rank=ts_rank_cd"
    actual = "lexical:bm25:jieba-v1:simple:rank=bm25:k1=1.2:b=0.75"
    with pytest.raises(AlgorithmIdentityMismatchError) as excinfo:
        assert_identity_match(expected, actual)
    assert excinfo.value.error_code == "ALGORITHM_IDENTITY_MISMATCH"
    assert_identity_match(expected, expected)  # 一致放行

    # 启动身份检查：checkpoint 实际身份与配置计算身份不符 → 阻断
    lexical = JiebaLexicalEngine()
    configured = lexical.algorithm_identity().render()
    probe = _CheckpointProbe(
        [{"projection_name": "lexical", "algorithm_identity_json": {"identity": actual}}]
    )
    ctx = StartupContext(
        config=AppConfig(),
        probe=probe,
        lexical=lexical,
    )
    drift = _check_projection_identity(ctx)
    assert drift.ok is False and drift.blocking is True
    assert "ALGORITHM_IDENTITY_MISMATCH" in drift.detail
    assert StartupReport(results=[drift]).refuse_startup() is True

    probe.checkpoints = [
        {"projection_name": "lexical", "algorithm_identity_json": {"identity": configured}}
    ]
    ok = _check_projection_identity(ctx)
    assert ok.ok is True

    # 构造期切换阻断：期望身份不符 → AlgorithmIdentityMismatchError
    from agent_memory.projection.embeddings import EmbeddingProjector

    with pytest.raises(AlgorithmIdentityMismatchError):
        EmbeddingProjector(
            staging=None,  # type: ignore[arg-type] - 构造期身份校验先于 staging 使用
            projection_version="emb-inv018",
            gateway=DeterministicEmbeddingGateway(dimensions=8),
            expected_algorithm_identity="vector:other:model:v1:8:l2-v1",
        )


class _CheckpointProbe:
    """启动检查用最小 DbProbe：仅提供 projection_checkpoints。"""

    def __init__(self, checkpoints: list[dict]) -> None:
        self.checkpoints = checkpoints

    def projection_checkpoints(self) -> list[dict]:
        return list(self.checkpoints)


# --------------------------------------------------------------------------- #
# INV-019 索引静默失败
# --------------------------------------------------------------------------- #
def test_inv019_index_not_built_zero_projection_cutover(db_engine, tmp_path) -> None:
    """INV-019 通过标准：「索引未建成时投影切流次数为 0」。

    端到端：删除 GIN 索引模拟索引建设失败，蓝绿重建的校验项 gin_index_exists
    必须失败、新版本停留 building、serving 版本不切换（切流次数 0）；恢复索引
    后同一重建可切流。
    """
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    claim_id, cv_id = uuid.uuid4(), uuid.uuid4()
    with db_engine.begin() as conn:
        _seed_projection_scope_actor(conn, scope_id, actor_id)
        _seed_claim_version(
            conn,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_id=claim_id,
            claim_version_id=cv_id,
            event_seq=1,
            content_text="投影索引缺失验收内容",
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

    staging = LocalStagingStore(tmp_path)
    checkpoints = ProjectionCheckpointStore()
    marker = ThreadTxnMarker()
    session_factory = build_session_factory(db_engine)

    rebuilder = BlueGreenRebuilder(
        projector_factory=lambda version: SearchDocumentProjector(
            staging=staging, projection_version=version
        ),
        session_factory=session_factory,
        checkpoints=checkpoints,
        staging=staging,
        marker=marker,
    )

    with db_engine.begin() as conn:
        conn.execute(text(f"DROP INDEX IF EXISTS projection.{GIN_INDEX_NAME}"))
    try:
        report = rebuilder.rebuild("search_documents", target_seq=1, switch=True)
        assert report.switched is False, "索引未建成时切流次数必须为 0"
        gin_check = [c for c in report.validation.checks if c.name == "gin_index_exists"]
        assert gin_check and gin_check[0].passed is False

        with session_factory() as session:
            view = checkpoints.get(session, "search_documents", report.new_version)
            assert view is not None and view.status == CHECKPOINT_STATUS_BUILDING
            assert checkpoints.serving_version(session, "search_documents") is None
    finally:
        with db_engine.begin() as conn:
            conn.execute(
                text(
                    f"CREATE INDEX IF NOT EXISTS {GIN_INDEX_NAME}"
                    " ON projection.search_documents USING gin (lexical_vector)"
                )
            )

    # 索引就绪后同一重建可切流（证明前次未切流来自索引失败而非结构性错误）
    report_ready = rebuilder.rebuild("search_documents", target_seq=1, switch=True)
    assert report_ready.switched is True
    with session_factory() as session:
        assert checkpoints.serving_version(session, "search_documents") == report_ready.new_version


# --------------------------------------------------------------------------- #
# INV-020 删除引用完整性
# --------------------------------------------------------------------------- #
def test_inv020_deletion_dual_channel_zero_residue(test_dsn, tmp_path) -> None:
    """INV-020 通过标准：「引用表驱动核对与抽样扫描双通道残留均为 0」。

    端到端：Artifact 删除传播完成后，通道 A（结构化引用表精确 join）与通道 B
    （文件/缓存/全文/向量抽样扫描）均返回零残留；独立 SQL 抽查各在线存储同样
    为零。
    """
    with app_env(test_dsn, tmp_path) as env:
        world = seed_deletion_world(env)
        staging = LocalStagingStore(tmp_path)
        staging.put(
            StagingEntry(
                key=f"projection/vec/v1/segment/{world.segment_id}/cached",
                payload=b"cached-embedding",
                watermark=1,
                input_hash="0" * 64,
                algorithm_identity="vec-v1",
            )
        )
        outcome = deletion_service(env).request_deletion(deletion_request(world))
        rid = outcome.query_location.rsplit("/", 1)[-1]
        handle_delete_content(
            deletion_job_ctx(
                env,
                {"deletion_request_id": rid, "scope_id": world.scope_id,
                 "actor_id": world.actor_id},
                staging_store=staging,
            )
        )

        report = verify_residues(env, deletion_request_id=rid, staging_store=staging)
        assert report["ok"] is True
        assert report["channel_reference"]["checked_targets"] > 0
        assert report["channel_reference"]["residues"] == []
        assert report["channel_sampling"]["residues"] == []

        # 独立 SQL 抽查：派生副本与规范载荷均无残留
        seg = world.segment_id
        residues = {
            "search_documents": count_sql(
                env, "SELECT count(*) FROM projection.search_documents WHERE target_id = :t", t=seg
            ),
            "embeddings": count_sql(
                env, "SELECT count(*) FROM projection.embeddings WHERE target_id = :t", t=seg
            ),
            "graph_edges": count_sql(
                env,
                "SELECT count(*) FROM projection.graph_edges"
                " WHERE from_id = :t OR to_id = :t",
                t=seg,
            ),
            "summaries": count_sql(
                env, "SELECT count(*) FROM projection.summaries WHERE target_id = :t", t=seg
            ),
            "package_item_refs": count_sql(
                env, "SELECT count(*) FROM projection.package_item_refs WHERE target_id = :t",
                t=seg,
            ),
        }
        assert sum(residues.values()) == 0, residues
        assert env.artifact_store.exists(world.storage_key) is False
        assert staging.get(f"projection/vec/v1/segment/{seg}/cached") is None


# --------------------------------------------------------------------------- #
# INV-021 保留策略
# --------------------------------------------------------------------------- #
def test_inv021_retention_exemption_accuracy_and_zero_false_deletion(test_dsn, tmp_path) -> None:
    """INV-021 通过标准：「到期对象清理与审计豁免准确率 100%，豁免对象零误删」。

    端到端：两个到期 ContextPackage 分别被 audit_complete 判断直接引用、经
    JudgmentBasis + package_item_refs 间接引用，第三个无引用。保留清理必须
    100% 保留两个豁免对象、100% 删除无引用到期对象。
    """
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_version_id = _insert_retention_claim_version(
            env, scope_id=scope_id, actor_id=actor_id
        )

        pkg_direct = _insert_package(env, scope_id, OLD)  # audit_complete 判断直接引用
        pkg_basis = _insert_package(env, scope_id, OLD)  # 经 basis + package_item_refs
        pkg_expired = _insert_package(env, scope_id, OLD)  # 无引用，应删除

        ref_id = _insert_package_ref(
            env, package_id=pkg_basis, scope_id=scope_id, target_id=claim_version_id
        )
        _insert_judgment(
            env,
            scope_id=scope_id,
            actor_id=actor_id,
            package_id=pkg_direct,
            audit_complete=True,
            basis_ref_id=ref_id,
            basis_claim_version_id=claim_version_id,
        )

        with env.session_factory() as session:
            exempt = audit_exempt_package_ids(session)
        assert pkg_direct in exempt and pkg_basis in exempt
        assert pkg_expired not in exempt

        result = run_retention_sweep(env)
        runs = {r["target_type"]: r for r in result["runs"]}
        context_run = runs["context_package"]
        assert context_run["status"] == "succeeded"
        assert context_run["exempt"] == 2
        assert context_run["deleted"] == 1

        # 豁免对象零误删 + 到期无引用对象 100% 清理
        for kept in (pkg_direct, pkg_basis):
            assert count_sql(
                env,
                "SELECT count(*) FROM projection.context_packages"
                " WHERE context_package_id = :p",
                p=kept,
            ) == 1
        assert count_sql(
            env,
            "SELECT count(*) FROM projection.context_packages WHERE context_package_id = :p",
            p=pkg_expired,
        ) == 0
        kept_ratio = len([p for p in (pkg_direct, pkg_basis) if p in exempt]) / 2
        assert kept_ratio == 1.0


# --------------------------------------------------------------------------- #
# INV-022 跨平台一致性（当前平台可测部分）
# --------------------------------------------------------------------------- #
def test_inv022_cross_platform_primitives_zero_handle_eol_encoding_issues(
    tmp_path,
) -> None:
    """INV-022 通过标准：「三平台同一端到端案例结果一致，句柄/行尾/编码问题为 0」。

    三平台 CI 属外部环境；本用例在单平台验证可测的全部跨平台原语：原子写入
    字节级保持行尾（CRLF/LF/混合）不被文本模式改写、UTF-8 中文编码往返一致、
    句柄及时关闭（可立即删除/改名）、失败时临时文件零残留、句柄占用重试路径
    生效、仓库行尾策略显式声明、存储键/数据根路径与平台无关。
    """
    payload = "第一行\r\nsecond line\n第三行\r\n".encode()
    target = tmp_path / "nested" / "case.txt"
    digest = write_bytes_atomic(target, payload)
    assert digest == sha256_bytes(payload)
    # 行尾：字节级一致，无 text-mode 换行翻译
    assert read_verified(target, expected_sha256=digest) == payload
    assert target.read_bytes() == payload
    assert target.read_bytes().count(b"\r\n") == 2 and payload.count(b"\n") == 3
    # 句柄已关闭：可立即删除（Windows 上句柄未关会失败）
    target.unlink()
    assert not target.exists()
    # 临时文件零残留
    assert not list(target.parent.glob(".*.tmp-*"))

    # 失败原子性：哈希不符不产生最终文件，临时文件清理
    bad = tmp_path / "bad.bin"
    with pytest.raises(AtomicWriteError):
        with atomic_write(bad, expected_sha256="0" * 64) as (fileobj, hasher):
            fileobj.write(hasher.feed(b"mismatch"))
    assert not bad.exists()
    assert not list(bad.parent.glob(".*.tmp-*"))

    # 句柄占用重试（Windows 删除/移动约束的可测替身）
    attempts = {"n": 0}

    def flaky() -> str:
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise OSError("handle occupied")
        return "ok"

    assert retry_on_handle_occupied(flaky, attempts=5, backoff=0) == "ok"
    assert attempts["n"] == 3

    # 编码：UTF-8 往返一致（中文无乱码）
    utf8_path = tmp_path / "utf8.txt"
    text_value = "可演化记忆：中文与 ASCII 混合 A1。"
    write_bytes_atomic(utf8_path, text_value.encode("utf-8"))
    assert utf8_path.read_text(encoding="utf-8") == text_value

    # 行尾策略显式声明（跨平台一致性的仓库层保障）
    attrs = (Path(__file__).resolve().parents[2] / ".gitattributes").read_text(encoding="utf-8")
    assert "* text=auto eol=lf" in attrs
    assert "*.bat text eol=crlf" in attrs and "*.ps1 text eol=crlf" in attrs

    # 存储键是协议路径（固定 /），与 OS 分隔符无关；非法哈希被拒
    key = object_storage_key("AB" + "0" * 62)
    assert key == "objects/ab/ab" + "0" * 62
    with pytest.raises(ValueError):
        object_storage_key("not-a-hash")
    with pytest.raises(ValueError):
        check_data_root(tmp_path / ("x" * 200))


# --------------------------------------------------------------------------- #
# INV-023 语义检索冒烟
# --------------------------------------------------------------------------- #
class _SemanticFakeEmbeddingGateway:
    """可控语义网关：query/similar 同向、unrelated 正交（用于验证冒烟判定本身）。"""

    is_stub = False

    def __init__(self) -> None:
        self._cluster: dict[str, int] = {}
        for index, (query, similar, unrelated) in enumerate(SMOKE_SAMPLES):
            self._cluster[query] = index
            self._cluster[similar] = index
            self._cluster[unrelated] = index + 16

    def embed(self, texts):  # noqa: ANN001, ANN201
        results = []
        for value in texts:
            vector = [0.0] * 32
            vector[self._cluster.get(str(value), 31) % 32] = 1.0
            results.append(
                EmbeddingResult(
                    vector=tuple(vector),
                    embedding_model="semantic-fake",
                    model_revision="v1",
                    dimensions=32,
                    normalization_version="l2-v1",
                )
            )
        return results

    def identity(self):  # noqa: ANN201
        from agent_memory.domain.algorithm_identity import VectorAlgorithmIdentity

        return VectorAlgorithmIdentity(
            embedding_model="semantic-fake",
            model_revision="v1",
            dimensions=32,
            normalization_version="l2-v1",
        )


def test_inv023_semantic_smoke_passes_or_capability_marked_unavailable(tmp_path) -> None:
    """INV-023 通过标准：「固定样例语义召回通过，或能力矩阵正确标 unavailable」。

    端到端双分支：可控语义网关的固定样例冒烟通过并只登记 unverified（不得
    直接 verified）；当前环境的显式 stub 向量冒烟诚实失败，能力矩阵必须标
    unavailable 且给出显式降级路径，不得静默宣称语义检索可用。
    """
    cap = "Semantic vector retrieval (real Embedding + pgvector)"

    # 分支 1：固定样例语义召回通过 → 通过项只登记 unverified（0.4）
    semantic = _SemanticFakeEmbeddingGateway()
    assert smoke_semantic_recall(semantic) is True
    ctx_ok = StartupContext(
        config=AppConfig(data_root=tmp_path),
        embedding=semantic,
    )
    ok_result = _check_embedding_smoke(ctx_ok)
    assert ok_result.ok is True
    registry_ok = CapabilityRegistry()
    StartupReport(results=[ok_result]).publish(registry_ok)
    assert registry_ok.get(cap).status is CapabilityStatus.UNVERIFIED

    # 分支 2：stub 向量无语义能力 → 冒烟失败，能力矩阵标 unavailable + 降级路径
    stub = build_embedding_gateway(
        ModelsConfig(mode="dev", embedding_adapter="deterministic_stub")
    )
    assert smoke_semantic_recall(stub) is False
    ctx_stub = StartupContext(config=AppConfig(data_root=tmp_path), embedding=stub)
    stub_result = _check_embedding_smoke(ctx_stub)
    assert stub_result.ok is False and stub_result.blocking is False
    registry_stub = CapabilityRegistry()
    StartupReport(results=[stub_result]).publish(registry_stub)
    marked = registry_stub.get(cap)
    assert marked.status is CapabilityStatus.UNAVAILABLE
    assert marked.degradation_path, "不可用必须显式给出降级路径（0.4）"

    # 能力矩阵默认清单不得虚报 verified（无 INV-023 证据时）
    from agent_memory.observability.capability import default_capabilities

    default_items = {item.name: item for item in default_capabilities()}
    assert default_items[cap].status is not CapabilityStatus.VERIFIED
