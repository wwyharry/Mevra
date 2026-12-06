"""判断、核验与结果集成测试（文档 11.1—11.3、11.7、6.8、8.5 尾注、19.6）。

覆盖：判断快照冻结（JudgmentBasis 版本+角色、audit_complete 门控）、
可核验判断登记比例、计划先于结果与补录标记、计划状态机、重复结算为零
（INV-005 基础）、纠正链可回放（INV-006 基础）、expired ≠ miss 且
unverifiable 不排除出覆盖率、确定性/模型辅助适配器工件、到期扫描持久入队
与幂等结算、audit_complete 门控校准、confidence 默认 NULL 且仅校准上下文内
启用、recorded_at 与知识水位一致。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import bindparam, text

from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    CaptureArtifactRequest,
    CreateClaimRequest,
    JudgmentBasisItem,
    RecordOutcomeRequest,
    RecomputeBeliefRequest,
    RegisterJudgmentRequest,
    RegisterVerificationPlanRequest,
)
from agent_memory.application.services.judgment_commands import (
    JudgmentCommandService,
    build_judgment_command_service,
)
from agent_memory.domain.errors import (
    InvalidStateTransitionError,
    ResourceNotFoundError,
    ValidationError,
)
from agent_memory.domain.ports import ModelResult
from agent_memory.domain.value_objects import content_hash, normalize_text
from agent_memory.infrastructure.adapters.outcome_adapters import MODEL_RUBRIC_VERSION
from agent_memory.judgment import calibration as cal
from agent_memory.judgment.handlers import handle_verification_due, run_due_scan
from agent_memory.judgment.outcomes import correction_chain, effective_outcome_id
from agent_memory.judgment.snapshot import verifiable_judgment_ratio
from agent_memory.judgment.verification import transition_plan
from agent_memory.workers.registry import JobContext, JobType
from integration import (
    app_env,
    b64,
    command_service,
    seed_scope_actor,
    seed_source,
    truncate_all,
)

pytestmark = pytest.mark.integration

HASH64 = "0" * 64


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    truncate_all(db_engine)
    yield


class _FakeModelGateway:
    """脚本化模型网关（模型辅助适配器测试用；谱系字段齐备）。"""

    def __init__(self, data: dict) -> None:
        self._data = data
        self.calls = 0

    @property
    def model_identity(self) -> str:
        return "fake-model-v1"

    def extract_structured(
        self, *, task, input_text, schema_version, prompt_version, candidates=None
    ) -> ModelResult:
        self.calls += 1
        return ModelResult(
            data=dict(self._data),
            model_identity="fake-model-v1",
            prompt_version=prompt_version,
            input_hash=HASH64,
            output_schema_version=schema_version,
            generated_at=datetime.now(UTC),
            raw_response_ref="fake:response",
            parse_ok=True,
            usage={},
        )

    def summarize(self, *, input_text, prompt_version, max_tokens) -> ModelResult:
        raise NotImplementedError


@dataclass
class _Ctx:
    env: object
    scope_id: str
    actor_id: str
    source_id: str
    claim_id: str
    claim_version_id: str
    evidence_link_id: str
    belief_revision_id: str
    package_id: str
    knowledge_seq: int


def _seed_judgment_world(env) -> _Ctx:
    """预置判断域测试世界：Scope/Actor/Source + Claim + Segment + Evidence + Belief + 包。"""
    svc = command_service(env)
    scope_id, actor_id = seed_scope_actor(svc, env)
    source_id = seed_source(svc, scope_id, actor_id)
    claim = svc.create_claim(
        CreateClaimRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"claim-{uuid.uuid4()}",
            subject_key="水",
            content_text="水在 100 摄氏度沸腾。",
            content_json={"subject": "水", "predicate": "沸点", "object": "100", "unit": "C"},
        )
    ).resource_ids
    artifact_id = svc.capture_artifact(
        CaptureArtifactRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"art-{uuid.uuid4()}",
            source_id=source_id,
            media_type="text/plain",
            content_base64=b64("实测水沸点 100 摄氏度。".encode("utf-8")),
        )
    ).resource_ids["artifact_id"]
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
                "content": "实测水沸点 100 摄氏度。",
                "hash": content_hash(normalize_text("实测水沸点 100 摄氏度。")),
            },
        )
        session.commit()
    link_id = svc.add_evidence_link(
        AddEvidenceLinkRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"link-{uuid.uuid4()}",
            claim_version_id=claim["claim_version_id"],
            segment_id=segment_id,
            polarity="supports",
            directness="direct",
        )
    ).resource_ids["evidence_link_id"]
    revision_id = svc.recompute_belief(
        RecomputeBeliefRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"recompute-{uuid.uuid4()}",
            claim_id=claim["claim_id"],
        )
    ).resource_ids["belief_revision_id"]
    knowledge_seq = env.ledger.last_committed_event_seq
    package_id = _insert_context_package(env, scope_id, knowledge_seq)
    return _Ctx(
        env=env,
        scope_id=scope_id,
        actor_id=actor_id,
        source_id=source_id,
        claim_id=claim["claim_id"],
        claim_version_id=claim["claim_version_id"],
        evidence_link_id=link_id,
        belief_revision_id=revision_id,
        package_id=package_id,
        knowledge_seq=knowledge_seq,
    )


def _insert_context_package(env, scope_id: str, knowledge_seq: int) -> str:
    package_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO projection.context_packages"
                " (context_package_id, scope_id, request_hash, query_type, knowledge_seq,"
                "  world_as_of, consistency_mode, package_json, package_hash,"
                "  projection_watermarks_json, token_count, created_at, expires_at)"
                " VALUES (:cpid, :sid, :h1, 'research', :kseq, NULL, 'consistent_snapshot',"
                "  '{}'::jsonb, :h2, '{}'::jsonb, 0, now(), NULL)"
            ),
            {
                "cpid": package_id,
                "sid": scope_id,
                "kseq": knowledge_seq,
                "h1": HASH64,
                "h2": HASH64,
            },
        )
        session.commit()
    return package_id


def _service(env, **kwargs) -> JudgmentCommandService:
    return JudgmentCommandService(env, **kwargs)


_VERIFIABLE_STATEMENT = {
    "statement": "水在标准大气压下 100 摄氏度沸腾",
    "probability": 0.8,
    "subject": "水",
    "metric": "沸点",
    "window": "2026-12",
    "criterion": "摄氏度 100±1",
    "topic": "physics",
    "term": "short",
}

_NON_VERIFIABLE_STATEMENT = {"statement": "明天大概会更好", "probability": 0.6, "topic": "life"}


def _register(svc, ctx: _Ctx, *, statement=None, basis="default", **overrides):
    if basis == "default":
        basis_items = [
            JudgmentBasisItem(
                claim_version_id=ctx.claim_version_id,
                belief_revision_id=ctx.belief_revision_id,
                evidence_link_id=ctx.evidence_link_id,
                basis_role="support",
            )
        ]
    else:
        basis_items = basis
    req = RegisterJudgmentRequest(
        scope_id=ctx.scope_id,
        actor_id=ctx.actor_id,
        idempotency_key=f"judge-{uuid.uuid4()}",
        judgment_type=overrides.pop("judgment_type", "prediction"),
        statement_json=dict(statement or _VERIFIABLE_STATEMENT),
        knowledge_seq=overrides.pop("knowledge_seq", ctx.knowledge_seq),
        context_package_id=overrides.pop("context_package_id", ctx.package_id),
        basis=basis_items,
        **overrides,
    )
    return svc.register_judgment(req)


def _register_plan(
    svc,
    ctx: _Ctx,
    judgment_id: str,
    *,
    window_lower: datetime | None = None,
    window_upper: datetime | None = None,
    adapter_key: str = "deterministic",
    source_policy_json: dict | None = None,
    dedupe_key: str | None = None,
):
    now = datetime.now(UTC)
    return svc.register_verification_plan(
        RegisterVerificationPlanRequest(
            scope_id=ctx.scope_id,
            actor_id=ctx.actor_id,
            idempotency_key=f"plan-{uuid.uuid4()}",
            judgment_id=judgment_id,
            metric_json={
                "metric": "沸点",
                "threshold": 100,
                "unit": "C",
                "computation": "numeric_compare",
                "comparison": "gte",
            },
            window_lower=window_lower or now,
            window_upper=window_upper or (now + timedelta(hours=1)),
            source_policy_json=source_policy_json or {},
            adapter_key=adapter_key,
            dedupe_key=dedupe_key,
        )
    )


def _record(svc, ctx: _Ctx, plan_id: str, *, status: str, key: str | None = None, **overrides):
    return svc.record_outcome(
        RecordOutcomeRequest(
            scope_id=ctx.scope_id,
            actor_id=ctx.actor_id,
            idempotency_key=f"out-{uuid.uuid4()}",
            plan_id=plan_id,
            outcome_status=status,
            adapter_key=overrides.pop("adapter_key", "deterministic"),
            external_event_key=overrides.pop("external_event_key", key or f"ext-{uuid.uuid4()}"),
            **overrides,
        )
    )


def _job_ctx(env, ctx: _Ctx, payload: dict, *, job_id: str | None = None) -> JobContext:
    class _Q:
        def heartbeat(self, handle, *, extend_seconds):  # noqa: ANN001
            return True

    from agent_memory.domain.ports import LeaseHandle

    handle = LeaseHandle(
        job_id=job_id or str(uuid.uuid4()),
        attempt_id=str(uuid.uuid4()),
        fence_token=1,
        worker_id="w1",
    )
    return JobContext(
        handle=handle,
        job_id=handle.job_id,
        job_type=JobType.VERIFICATION_DUE,
        job_version=1,
        payload=payload,
        scope_id=ctx.scope_id,
        correlation_id=None,
        attempt_no=1,
        queue=_Q(),
        model_gateway=None,
        services={"app_env": env},
    )


# --------------------------------------------------------------------------- #
# 11.1 登记判断
# --------------------------------------------------------------------------- #
def test_register_judgment_freezes_basis_and_event(test_dsn, tmp_path):
    """JudgmentBasis 冻结版本+角色；同事务 JudgmentRegistered（11.1、6.8）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        out = _register(svc, ctx)
        judgment_id = out.resource_ids["judgment_id"]
        with env.session_factory() as session:
            snapshot = session.execute(
                text("SELECT * FROM core.judgment_snapshots WHERE judgment_id = :jid"),
                {"jid": judgment_id},
            ).mappings().one()
            assert snapshot["judgment_type"] == "prediction"
            assert snapshot["knowledge_seq"] == ctx.knowledge_seq
            assert snapshot["audit_complete"] is True
            basis_rows = session.execute(
                text(
                    "SELECT claim_version_id, belief_revision_id, evidence_link_id, basis_role"
                    " FROM core.judgment_basis WHERE judgment_id = :jid"
                ),
                {"jid": judgment_id},
            ).mappings().all()
            assert len(basis_rows) == 1
            row = basis_rows[0]
            assert str(row["claim_version_id"]) == ctx.claim_version_id
            assert str(row["belief_revision_id"]) == ctx.belief_revision_id
            assert str(row["evidence_link_id"]) == ctx.evidence_link_id
            assert row["basis_role"] == "support"
            events = session.execute(
                text(
                    "SELECT count(*) FROM core.domain_events"
                    " WHERE event_type = 'JudgmentRegistered'"
                )
            ).scalar_one()
            assert events == 1


def test_register_judgment_validation(test_dsn, tmp_path):
    """校验判断语句/类型/概率/时间口径（11.1）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        with pytest.raises(ValidationError):
            _register(svc, ctx, statement={"probability": 1.5})
        with pytest.raises(ValidationError):
            _register(svc, ctx, statement={"statement": "", "probability": 0.5})
        with pytest.raises(ValidationError):
            _register(svc, ctx, statement={"statement": "x", "probability": "high"})
        with pytest.raises(ValidationError):
            _register(svc, ctx, judgment_type="outcome_call")
        with pytest.raises(ValidationError):
            _register(
                svc,
                ctx,
                judged_at=datetime.now(UTC) + timedelta(hours=2),
            )
        with pytest.raises(ValidationError):
            _register(svc, ctx, world_as_of=datetime.now(UTC) + timedelta(hours=2))


def test_register_judgment_context_package_and_watermark(test_dsn, tmp_path):
    """引用实际 ContextPackage 且 knowledge_seq 与水位一致（11.1）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        with pytest.raises(ResourceNotFoundError):
            _register(svc, ctx, context_package_id=str(uuid.uuid4()))
        # knowledge_seq 超出登记时知识水位 → 拒绝（recorded_at 与知识水位一致）
        with pytest.raises(ValidationError):
            _register(svc, ctx, knowledge_seq=ctx.knowledge_seq + 1000)
        # 与包水位不一致 → 拒绝（固定 knowledge_seq；引用实际 ContextPackage）
        with pytest.raises(ValidationError):
            _register(svc, ctx, knowledge_seq=max(ctx.knowledge_seq - 1, 1))


def test_audit_complete_false_when_basis_incomplete(test_dsn, tmp_path):
    """冻结不完整依据 → audit_complete=false（6.8 不完整样本不得进完整校准报告）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        # 空依据：不完整
        out_empty = _register(svc, ctx, basis=[])
        # 只有裸 claim_version（无直接角色 + 无锚定）：不完整
        out_bare = _register(
            svc,
            ctx,
            basis=[
                JudgmentBasisItem(
                    claim_version_id=ctx.claim_version_id,
                    basis_role="background",
                )
            ],
        )
        with env.session_factory() as session:
            flags = session.execute(
                text(
                    "SELECT judgment_id, audit_complete FROM core.judgment_snapshots"
                    " WHERE judgment_id IN :ids"
                ).bindparams(
                    bindparam(
                        "ids",
                        expanding=True,
                    )
                ),
                {
                    "ids": [
                        out_empty.resource_ids["judgment_id"],
                        out_bare.resource_ids["judgment_id"],
                    ]
                },
            ).mappings().all()
        assert all(row["audit_complete"] is False for row in flags)


def test_verifiable_form_hint_and_ratio_metric(test_dsn, tmp_path):
    """可核验形式提示与「可核验判断登记比例」（11.1）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        _register(svc, ctx)  # 可核验
        _register(svc, ctx, statement=dict(_NON_VERIFIABLE_STATEMENT))  # 不可核验
        with env.session_factory() as session:
            ratio = verifiable_judgment_ratio(session)
            assert ratio["judgments"] == 2
            assert ratio["verifiable"] == 1
            assert ratio["ratio"] == pytest.approx(0.5)
            hint = session.execute(
                text(
                    "SELECT statement_json->'verifiability' AS v FROM core.judgment_snapshots"
                    " WHERE statement_json->'verifiability'->>'verifiable_form' = 'false'"
                )
            ).scalar_one()
        assert hint["missing"] == ["subject", "metric", "window", "criterion"]
        assert hint["hints"]


# --------------------------------------------------------------------------- #
# 11.2 核验计划
# --------------------------------------------------------------------------- #
def test_plan_before_outcome_and_retrospective_flag(test_dsn, tmp_path):
    """计划先于结果；补录计划标记 is_retrospective（11.2、6.8）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        judgment_id = _register(svc, ctx).resource_ids["judgment_id"]
        # 无计划直接记结果 → 计划必须先于结果登记
        with pytest.raises(ResourceNotFoundError):
            _record(svc, ctx, str(uuid.uuid4()), status="hit")
        # 先登记计划（窗口未关）→ 不是补录
        plan_out = _register_plan(svc, ctx, judgment_id)
        plan_id = plan_out.resource_ids["plan_id"]
        # 窗口已关闭时才补录的计划 → is_retrospective=true
        closed = _register_plan(
            svc,
            ctx,
            judgment_id,
            window_lower=datetime.now(UTC) - timedelta(hours=2),
            window_upper=datetime.now(UTC) - timedelta(minutes=1),
        )
        with env.session_factory() as session:
            flags = session.execute(
                text(
                    "SELECT plan_id, is_retrospective FROM core.verification_plans"
                    " WHERE plan_id IN :ids"
                ).bindparams(bindparam("ids", expanding=True)),
                {"ids": [plan_id, closed.resource_ids["plan_id"]]},
            ).mappings().all()
        by_id = {str(row["plan_id"]): row["is_retrospective"] for row in flags}
        assert by_id[plan_id] is False
        assert by_id[closed.resource_ids["plan_id"]] is True


def test_plan_state_machine_enforced(test_dsn, tmp_path):
    """状态机用 domain.verification_states（11.2）：非法迁移拒绝。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        judgment_id = _register(svc, ctx).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]
        from agent_memory.domain.enums import PlanStatus
        from agent_memory.infrastructure.db.models_core import VerificationPlan

        with pytest.raises(InvalidStateTransitionError):
            with env.session_factory() as session:
                plan = session.get(VerificationPlan, uuid.UUID(plan_id))
                transition_plan(session, plan, [PlanStatus.SETTLED], emit=lambda t, p: 1)
        # cancelled 计划拒绝新结果
        with env.session_factory() as session:
            session.execute(
                text(
                    "UPDATE core.verification_plans SET plan_status = 'cancelled'"
                    " WHERE plan_id = :p"
                ),
                {"p": plan_id},
            )
            session.commit()
        with pytest.raises(ValidationError):
            _record(svc, ctx, plan_id, status="hit")


# --------------------------------------------------------------------------- #
# 11.3 / INV-005：结果与去重
# --------------------------------------------------------------------------- #
def test_duplicate_settlement_returns_first_INV_005(test_dsn, tmp_path):
    """同 (plan, adapter, external_key) 重复结算返回首次结果、零新增（INV-005 基础）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        judgment_id = _register(svc, ctx).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]
        first = _record(svc, ctx, plan_id, status="hit", key="ext-1")
        second = _record(svc, ctx, plan_id, status="hit", key="ext-1")
        assert second.resource_ids["outcome_id"] == first.resource_ids["outcome_id"]
        with env.session_factory() as session:
            count = session.execute(
                text("SELECT count(*) FROM core.outcome_events WHERE plan_id = :p"),
                {"p": plan_id},
            ).scalar_one()
            events = session.execute(
                text("SELECT count(*) FROM core.domain_events WHERE event_type = 'OutcomeRecorded'")
            ).scalar_one()
            samples = session.execute(
                text("SELECT count(*) FROM core.calibration_samples")
            ).scalar_one()
        assert count == 1  # 重复结算为零新增
        assert events == 1
        assert samples == 1


def test_correction_chain_replayable_INV_006(test_dsn, tmp_path):
    """纠正结果新增行指向 corrects_outcome_id，旧结果可回放（INV-006 基础、11.7）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        judgment_id = _register(svc, ctx).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]
        o1 = _record(svc, ctx, plan_id, status="miss", key="ext-o1").resource_ids["outcome_id"]
        o2 = _record(
            svc,
            ctx,
            plan_id,
            status="hit",
            key="ext-o2",
            corrects_outcome_id=o1,
        ).resource_ids["outcome_id"]
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT outcome_id, outcome_status, corrects_outcome_id"
                    " FROM core.outcome_events WHERE plan_id = :p ORDER BY recorded_at"
                ),
                {"p": plan_id},
            ).mappings().all()
            assert len(rows) == 2
            assert rows[0]["outcome_status"] == "miss"  # 旧结果不覆盖
            assert str(rows[1]["corrects_outcome_id"]) == o1
            assert rows[1]["outcome_status"] == "hit"
            # 「当前有效结果」与「当时实际使用结果」两种视图
            assert effective_outcome_id(session, o1) == o2
            assert correction_chain(session, o1) == [o1, o2]
            # 纠正事件
            corrected = session.execute(
                text(
                    "SELECT count(*) FROM core.domain_events"
                    " WHERE event_type = 'OutcomeCorrected'"
                )
            ).scalar_one()
            assert corrected == 1
        # 只能纠正当前有效结果（线性纠正链）
        with pytest.raises(ValidationError):
            _record(svc, ctx, plan_id, status="partial", key="ext-o3", corrects_outcome_id=o1)


def test_deterministic_adapter_verdict_consistency(test_dsn, tmp_path):
    """确定性适配器（数值比较）：声明与适配器判定一致才可入库（11.3）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        judgment_id = _register(svc, ctx).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]
        # 观测 90 < 阈值 100 → 适配器判 miss；声明 hit 冲突 → 拒绝
        with pytest.raises(ValidationError):
            _record(
                svc, ctx, plan_id, status="hit", key="ext-m",
                outcome_value_json={"adapter_input": {"observed": 90}},
            )
        out = _record(
            svc, ctx, plan_id, status="miss", key="ext-m",
            outcome_value_json={"adapter_input": {"observed": 90}},
        )
        with env.session_factory() as session:
            value = session.execute(
                text("SELECT outcome_value_json FROM core.outcome_events WHERE outcome_id = :o"),
                {"o": out.resource_ids["outcome_id"]},
            ).scalar_one()
        assert value["adapter_verdict"]["verdict_status"] == "miss"
        assert value["result_value"]["observed"] == 90
        # 人工标注适配器：必须带引用片段
        with pytest.raises(ValidationError):
            _record(
                svc, ctx, plan_id, status="hit", key="ext-h",
                adapter_key="human_annotation",
                outcome_value_json={"adapter_input": {"label": "hit"}},
            )


def test_model_assisted_adapter_saves_artifacts_and_undecidable(test_dsn, tmp_path):
    """模型辅助适配器：保存引用片段、评分细则版本、不可判定选项（11.3）。"""
    gateway = _FakeModelGateway({"outcome_status": "hit", "quote": "引文-1"})
    with app_env(test_dsn, tmp_path, model_gateway=gateway) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        judgment_id = _register(svc, ctx).resource_ids["judgment_id"]
        plan_id = _register_plan(
            svc, ctx, judgment_id, adapter_key="model_assisted"
        ).resource_ids["plan_id"]
        # 无引用片段材料 → 拒绝（必须保存引用片段）
        with pytest.raises(ValidationError):
            _record(
                svc, ctx, plan_id, status="hit", key="ext-x1",
                adapter_key="model_assisted",
                outcome_value_json={"adapter_input": {"result_text": "模糊材料"}},
            )
        out = _record(
            svc, ctx, plan_id, status="hit", key="ext-x2",
            adapter_key="model_assisted",
            outcome_value_json={
                "adapter_input": {"quotes": ["引文-1"], "result_text": "模糊材料"}
            },
        )
        with env.session_factory() as session:
            value = session.execute(
                text("SELECT outcome_value_json FROM core.outcome_events WHERE outcome_id = :o"),
                {"o": out.resource_ids["outcome_id"]},
            ).scalar_one()
        verdict = value["adapter_verdict"]
        assert verdict["evidence_snippets"]  # 引用片段
        assert verdict["rubric_version"] == MODEL_RUBRIC_VERSION  # 评分细则版本
        assert verdict["undecidable_option"] is True  # 不可判定选项
        assert gateway.calls >= 1
        # 不可判定 → 只能记 inconclusive/unverifiable（不得静默猜 hit/miss）
        gateway._data = {"undecidable": True}
        with pytest.raises(ValidationError):
            _record(
                svc, ctx, plan_id, status="hit", key="ext-x3",
                adapter_key="model_assisted",
                outcome_value_json={
                    "adapter_input": {"quotes": ["引文-2"], "result_text": "更模糊"}
                },
            )
        out2 = _record(
            svc, ctx, plan_id, status="inconclusive", key="ext-x3",
            adapter_key="model_assisted",
            outcome_value_json={
                "adapter_input": {"quotes": ["引文-2"], "result_text": "更模糊"}
            },
        )
        with env.session_factory() as session:
            value2 = session.execute(
                text("SELECT outcome_value_json FROM core.outcome_events WHERE outcome_id = :o"),
                {"o": out2.resource_ids["outcome_id"]},
            ).scalar_one()
        assert value2["adapter_verdict"]["undecidable_used"] is True


# --------------------------------------------------------------------------- #
# 到期扫描与 VERIFICATION_DUE（11.2、12.1）
# --------------------------------------------------------------------------- #
def test_due_scan_enqueues_persistently_and_expires_without_miss(test_dsn, tmp_path):
    """到期计划持久入队；窗口关闭无结果 → expired ≠ miss（11.2）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        judgment_id = _register(svc, ctx).resource_ids["judgment_id"]
        plan_id = _register_plan(
            svc, ctx, judgment_id,
            window_lower=datetime.now(UTC) - timedelta(hours=1),
            window_upper=datetime.now(UTC) + timedelta(hours=1),
        ).resource_ids["plan_id"]
        # 模拟窗口流逝：把窗口关上
        with env.session_factory() as session:
            session.execute(
                text(
                    "UPDATE core.verification_plans SET window_range = tstzrange("
                    " now() - interval '2 hours', now() - interval '1 hour', '[)')"
                    " WHERE plan_id = :p"
                ),
                {"p": plan_id},
            )
            session.commit()
        job_ids = run_due_scan(env)  # 扫描只负责持久入队（不依赖 Scheduler 内存状态）
        assert job_ids
        with env.session_factory() as session:
            jobs = session.execute(
                text("SELECT dedupe_key, status FROM ops.jobs WHERE job_type = 'verification_due'")
            ).mappings().all()
            assert jobs and jobs[0]["status"] == "queued"
            assert jobs[0]["dedupe_key"].startswith(f"verification_due:{plan_id}:")
        # handler 推进状态机：expired；不产生 miss 结果
        result = handle_verification_due(
            _job_ctx(
                env,
                ctx,
                {"plan_id": plan_id, "scope_id": ctx.scope_id, "actor_id": ctx.actor_id},
            )
        )
        assert result["status"] == "expired"
        with env.session_factory() as session:
            outcomes = session.execute(
                text("SELECT count(*) FROM core.outcome_events WHERE plan_id = :p"),
                {"p": plan_id},
            ).scalar_one()
            status = session.execute(
                text("SELECT plan_status FROM core.verification_plans WHERE plan_id = :p"),
                {"p": plan_id},
            ).scalar_one()
        assert outcomes == 0  # expired ≠ miss
        assert status == "expired"


def test_verification_due_settlement_idempotent(test_dsn, tmp_path):
    """VERIFICATION_DUE 结算幂等：plan_id+adapter+external_event_key 重复为零（12.1）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        judgment_id = _register(svc, ctx).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]
        payload = {
            "plan_id": plan_id,
            "scope_id": ctx.scope_id,
            "actor_id": ctx.actor_id,
            "external_result": {"observed": 105},
            "external_event_key": "ext-auto-1",
        }
        handle_verification_due(_job_ctx(env, ctx, dict(payload), job_id="job-a"))
        handle_verification_due(_job_ctx(env, ctx, dict(payload), job_id="job-b"))
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT outcome_status FROM core.outcome_events"
                    " WHERE plan_id = :p AND external_event_key = 'ext-auto-1'"
                ),
                {"p": plan_id},
            ).scalars().all()
        assert rows == ["hit"]  # 适配器 105 >= 100 判 hit；重复结算为零


# --------------------------------------------------------------------------- #
# 8.5 尾注：校准与 confidence
# --------------------------------------------------------------------------- #
def test_calibration_audit_complete_gates_samples(test_dsn, tmp_path):
    """audit_complete=false / 补录计划样本不得进入完整校准报告（6.8、11.2）。"""
    policy = cal.CalibrationPolicy(min_samples=2)
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env, calibration_policy=policy)
        good_id = _register(svc, ctx).resource_ids["judgment_id"]
        bad_id = _register(svc, ctx, basis=[]).resource_ids["judgment_id"]
        retro_plan = _register_plan(
            svc,
            ctx,
            good_id,
            window_lower=datetime.now(UTC) - timedelta(hours=2),
            window_upper=datetime.now(UTC) - timedelta(minutes=1),
        ).resource_ids["plan_id"]
        plan_good = _register_plan(svc, ctx, good_id).resource_ids["plan_id"]
        plan_bad = _register_plan(svc, ctx, bad_id).resource_ids["plan_id"]
        _record(svc, ctx, plan_good, status="hit", key="g1")
        _record(svc, ctx, plan_bad, status="hit", key="b1")
        _record(svc, ctx, retro_plan, status="hit", key="r1")
        with env.session_factory() as session:
            row = session.execute(text("SELECT * FROM core.calibration_contexts")).mappings().one()
            assert row["hit_count"] == 1  # 仅 audit_complete 判断的合格样本
            assert row["excluded_count"] == 2  # 不完整诊断 + 补录计划
            samples = session.execute(
                text("SELECT is_eligible, is_retrospective FROM core.calibration_samples")
            ).mappings().all()
        assert sum(1 for s in samples if s["is_eligible"]) == 1
        assert sum(1 for s in samples if s["is_retrospective"]) == 1


def test_confidence_default_null_and_only_in_calibration_context(test_dsn, tmp_path):
    """confidence 默认 NULL；仅校准上下文内启用（8.5 尾注）。"""
    policy = cal.CalibrationPolicy(min_samples=2, max_brier=0.9, curve_tolerance=0.9)
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env, calibration_policy=policy)
        j1 = _register(
            svc, ctx, statement={**_VERIFIABLE_STATEMENT, "probability": 0.9, "topic": "cal"}
        ).resource_ids["judgment_id"]
        j2 = _register(
            svc, ctx, statement={**_VERIFIABLE_STATEMENT, "probability": 0.1, "topic": "cal"}
        ).resource_ids["judgment_id"]
        p1 = _register_plan(svc, ctx, j1).resource_ids["plan_id"]
        p2 = _register_plan(svc, ctx, j2).resource_ids["plan_id"]
        _record(svc, ctx, p1, status="hit", key="c1")
        with env.session_factory() as session:
            row = session.execute(text("SELECT * FROM core.calibration_contexts")).mappings().one()
            assert row["calibration_state"] == "insufficient_samples"
            assert row["mapping_version"] is None  # 样本不足：不输出校准概率
        _record(svc, ctx, p2, status="miss", key="c2")
        with env.session_factory() as session:
            row = session.execute(text("SELECT * FROM core.calibration_contexts")).mappings().one()
            assert row["sample_count"] == 2
            assert row["calibration_state"] == "active"
            assert row["mapping_version"] == cal.MAPPING_VERSION_V1
            assert float(row["brier_score"]) == pytest.approx(0.01)
            context = session.get(
                cal.CalibrationContext, row["calibration_context_id"]
            )
            now = datetime.now(UTC)
            # 仅校准上下文内启用：active → 输出；raw 0.9 恒等映射
            enabled = cal.resolve_confidence(context, 0.9, now=now)
            assert enabled is not None
            assert float(enabled) == pytest.approx(0.9)
            # 未校准上下文（新分组）默认 NULL
            fresh = cal.get_or_create_context(
                session,
                scope_id=ctx.scope_id,
                judgment_type="prediction",
                topic_key="never-sampled",
                term_class="unspecified",
                policy=policy,
                new_id=lambda: str(uuid.uuid4()),
                now=now,
            )
            assert cal.resolve_confidence(fresh, 0.9, now=now) is None
        # 覆盖率报告（19.6）：unverifiable 不静默从覆盖率分母删除
        _record(svc, ctx, p1, status="unverifiable", key="c3")
        with env.session_factory() as session:
            report = cal.coverage_report(session)
        assert report["outcomes"]["distribution"]["unverifiable"] == 1
        assert report["outcomes"]["total"] == 3  # 分母包含不可判定结果
        assert report["calibration"]["eligible_samples"] == 2


# --------------------------------------------------------------------------- #
# recorded_at 与知识水位一致
# --------------------------------------------------------------------------- #
def test_recorded_at_consistent_with_knowledge_watermark(test_dsn, tmp_path):
    """登记时 knowledge_seq 不得超过当时水位；recorded_at 落在同一水位之后（11.1）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = _service(env)
        watermark_before = env.ledger.last_committed_event_seq
        assert ctx.knowledge_seq <= watermark_before
        out = _register(svc, ctx, knowledge_seq=watermark_before)
        # 水位再次前进后，旧水位仍可复用，超前水位仍被拒绝
        assert env.ledger.last_committed_event_seq > watermark_before
        with pytest.raises(ValidationError):
            _register(svc, ctx, knowledge_seq=env.ledger.last_committed_event_seq + 1000)
        with env.session_factory() as session:
            row = session.execute(
                text(
                    "SELECT knowledge_seq, recorded_at FROM core.judgment_snapshots"
                    " WHERE judgment_id = :j"
                ),
                {"j": out.resource_ids["judgment_id"]},
            ).mappings().one()
            event = session.execute(
                text(
                    "SELECT event_seq FROM core.domain_events"
                    " WHERE event_type = 'JudgmentRegistered' ORDER BY event_seq DESC LIMIT 1"
                )
            ).scalar_one()
        assert row["knowledge_seq"] == watermark_before
        assert event > row["knowledge_seq"]  # 记录发生在水位之后


# --------------------------------------------------------------------------- #
# 服务协议与容器工厂（api.container 服务解析契约）
# --------------------------------------------------------------------------- #
def test_judgment_service_matches_protocol_and_container_factory(test_dsn, tmp_path):
    """JudgmentCommandService 对齐 dto 协议；build_judgment_command_service(container)。"""
    from agent_memory.api.container import ServiceContainer
    from agent_memory.application.dto import JudgmentCommandServiceProto
    from agent_memory.config import AppConfig, DatabaseConfig, ModelsConfig

    with app_env(test_dsn, tmp_path) as env:
        svc = _service(env)
        assert isinstance(svc, JudgmentCommandServiceProto)

    config = AppConfig(
        database=DatabaseConfig(dsn=test_dsn),
        models=ModelsConfig(mode="dev", adapter="deterministic_stub"),
        data_root=tmp_path / "container-root",
    )
    container = ServiceContainer(config)
    try:
        built = build_judgment_command_service(container)
        assert isinstance(built, JudgmentCommandService)
        assert isinstance(built, JudgmentCommandServiceProto)
        # 真实执行一条命令（工厂装配可用）
        env = built._env  # noqa: SLF001 测试直达装配环境
        ctx = _seed_judgment_world(env)
        out = _register(built, ctx)
        assert out.resource_ids["judgment_id"]
    finally:
        ledger = getattr(container, "_judgment_own_ledger", None)
        if ledger is not None:
            ledger.close()
        container.close()
