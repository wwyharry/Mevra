"""信念汇总流水线集成测试（文档 8.5、11.6、6.6；真实 PostgreSQL + 确定性算法）。

覆盖：确定性汇总四集合与状态规则、来源组独立性去重、自评不作独立核验、
来源隔离传播、知识水位过滤、修订链（previous_revision_id 线性）、
confidence 一律 NULL、无差异不追加修订、pinned 弱化防护（8.5-7）。
"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text

from agent_memory.application.commands import AppEnv
from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    CaptureArtifactRequest,
    CreateClaimRequest,
    PinTargetRequest,
    QuarantineSourceRequest,
    RecomputeBeliefRequest,
)
from agent_memory.application.handlers import handle_belief_recompute
from agent_memory.domain.enums import JobType
from agent_memory.domain.ports import LeaseHandle
from agent_memory.domain.value_objects import content_hash, normalize_text
from agent_memory.workers.registry import JobContext
from integration import app_env, b64, command_service, query_service, seed_scope_actor, seed_source

pytestmark = pytest.mark.integration

@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    from integration import truncate_all

    truncate_all(db_engine)
    yield



# --------------------------------------------------------------------------- #
# 状态规则（8.5 表）
# --------------------------------------------------------------------------- #
def test_direct_support_from_independent_group_is_supported(test_dsn, tmp_path):
    """≥1 独立来源组直接支持且无未解决反驳 → supported（8.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _setup(env)
        seg = ctx.segment(env, "supporting evidence")
        ctx.link(env, seg, polarity="supports", directness="direct")
        out = ctx.recompute(env)
        assert out.resource_ids["changed"] == "true"
        belief = query_service(env).get_current_belief(ctx.claim_id)
        assert belief["epistemic_status"] == "supported"
        assert belief["confidence"] is None  # M3 前一律 NULL（8.5）
        assert belief["reason_code"] == "independent_direct_support_no_unresolved_refute"


def test_support_and_refute_is_contested(test_dsn, tmp_path):
    """直接反驳与直接支持同时存在且未解决 → contested（按证据不按数量，8.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _setup(env)
        seg1 = ctx.segment(env, "supporting evidence")
        seg2 = ctx.segment(env, "refuting evidence")
        ctx.link(env, seg1, polarity="supports", directness="direct")
        # 同组重复支持不增加独立性：反驳来自另一独立组即 contested
        ctx.link(env, seg1, polarity="supports", directness="direct")
        ctx.link(env, seg2, polarity="refutes", directness="direct")
        ctx.recompute(env)
        belief = query_service(env).get_current_belief(ctx.claim_id)
        assert belief["epistemic_status"] == "contested"
        rationale = belief["rationale_json"]
        assert rationale["same_group_duplicates"] >= 1  # 独立性去重计数


def test_direct_refute_only_is_refuted(test_dsn, tmp_path):
    """直接、可信反驳成立且支持集合被解释或撤回 → refuted；无法核验不算。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _setup(env)
        seg = ctx.segment(env, "refuting evidence")
        ctx.link(env, seg, polarity="refutes", directness="direct")
        ctx.recompute(env)
        belief = query_service(env).get_current_belief(ctx.claim_id)
        assert belief["epistemic_status"] == "refuted"
        # 自评/未决不算 refuted（8.5）：仅 unresolved 证据 → unknown
        ctx2 = _setup(env)
        seg2 = ctx2.segment(env, "unresolved")
        ctx2.link(env, seg2, polarity="refutes", directness="unresolved")
        ctx2.recompute(env)
        belief2 = query_service(env).get_current_belief(ctx2.claim_id)
        assert belief2["epistemic_status"] == "unknown"


def test_self_assessment_is_not_independent_verification(test_dsn, tmp_path):
    """self_assessment 不作独立外部核验：只进语境集合（8.4、8.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _setup(env)
        seg = ctx.segment(env, "self report")
        ctx.link(env, seg, polarity="supports", directness="self_assessment")
        ctx.recompute(env)
        belief = query_service(env).get_current_belief(ctx.claim_id)
        assert belief["epistemic_status"] == "unknown"  # 不因自评进入 supported
        assert belief["rationale_json"]["contextual_groups"]


def test_source_quarantine_isolates_sole_support(test_dsn, tmp_path):
    """唯一依据来源被隔离 → needs_review，不静默采信（8.5、15.3）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _setup(env)
        seg = ctx.segment(env, "isolated evidence")
        ctx.link(env, seg, polarity="supports", directness="direct")
        ctx.recompute(env)
        belief = query_service(env).get_current_belief(ctx.claim_id)
        assert belief["epistemic_status"] == "supported"
        # 隔离来源后重估：唯一支持被隔离 → unknown + needs_review
        ctx.quarantine(env)
        out = ctx.recompute(env, key="recompute-after-quarantine")
        assert out.resource_ids["changed"] == "true"
        belief = query_service(env).get_current_belief(ctx.claim_id)
        assert belief["epistemic_status"] == "unknown"
        assert belief["availability_status"] == "needs_review"
        assert "sole_support_isolated" in belief["rationale_json"]["unknowns"]


# --------------------------------------------------------------------------- #
# 水位、修订链与差异（5.2、6.6、11.6）
# --------------------------------------------------------------------------- #
def test_knowledge_seq_filters_evidence_visibility(test_dsn, tmp_path):
    """知识水位过滤：knowledge_seq 之前的证据才可见（5.2、8.5 步骤 1-2）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _setup(env)
        low_watermark = query_service(env).resolve_knowledge_seq()
        seg = ctx.segment(env, "later evidence")
        ctx.link(env, seg, polarity="supports", directness="direct")
        # 旧水位：证据不可见 → unknown
        out_old = ctx.recompute(env, key="recompute-old", knowledge_seq=low_watermark)
        assert out_old.resource_ids["changed"] == "true"
        assert query_service(env).get_current_belief(ctx.claim_id)["epistemic_status"] == "unknown"
        # 新水位：证据可见 → supported
        ctx.recompute(env, key="recompute-new")
        belief = query_service(env).get_current_belief(ctx.claim_id)
        assert belief["epistemic_status"] == "supported"


def test_revision_chain_linear_and_no_change_no_revision(test_dsn, tmp_path):
    """修订链 previous_revision_id 线性；无差异不追加修订（6.6、11.6）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _setup(env)
        seg = ctx.segment(env, "e v1")
        ctx.link(env, seg, polarity="supports", directness="direct")
        first = ctx.recompute(env, key="chain-1")
        second = ctx.recompute(env, key="chain-2")
        assert second.resource_ids["changed"] == "false"  # 无差异
        assert second.resource_ids["belief_revision_id"] == first.resource_ids["belief_revision_id"]
        # 追加反驳 → 产生新修订，previous 指向旧头
        seg2 = ctx.segment(env, "e v2 refutes")
        ctx.link(env, seg2, polarity="refutes", directness="direct")
        third = ctx.recompute(env, key="chain-3")
        assert third.resource_ids["changed"] == "true"
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT belief_revision_id, previous_revision_id, confidence,"
                    " epistemic_status FROM core.belief_revisions"
                    " WHERE claim_id = :cid ORDER BY event_seq"
                ),
                {"cid": ctx.claim_id},
            ).fetchall()
        assert len(rows) == 2
        assert str(rows[1][1]) == first.resource_ids["belief_revision_id"]
        assert rows[0][1] is None
        assert rows[0][2] is None and rows[1][2] is None  # confidence 一律 NULL
        assert rows[1][3] == "contested"


def test_pinned_content_is_not_weakened_by_automation(test_dsn, tmp_path):
    """普通自动流程不得弱化 pinned 内容（8.5-7）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _setup(env)
        seg = ctx.segment(env, "support v1")
        ctx.link(env, seg, polarity="supports", directness="direct")
        ctx.recompute(env, key="pin-0")
        ctx.pin(env)
        # 反驳证据到达 → contested 属弱化 → 自动修订被拦截
        seg2 = ctx.segment(env, "refute later")
        ctx.link(env, seg2, polarity="refutes", directness="direct")
        out = ctx.recompute(env, key="pin-1")
        assert out.resource_ids.get("pinned_guard") == "true"
        belief = query_service(env).get_current_belief(ctx.claim_id)
        assert belief["epistemic_status"] == "supported"  # 未被弱化
        with env.session_factory() as session:
            revisions = session.execute(
                text("SELECT count(*) FROM core.belief_revisions WHERE claim_id = :cid"),
                {"cid": ctx.claim_id},
            ).scalar_one()
        assert revisions == 1


def test_evidence_does_not_create_claim_version(test_dsn, tmp_path):
    """新证据不产生 ClaimVersion（8.3）；BELIEF_RECOMPUTE Handler 同逻辑。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _setup(env)
        seg = ctx.segment(env, "handler evidence")
        ctx.link(env, seg, polarity="supports", directness="direct")
        # Handler 任务版（8.5：同 recompute_belief 逻辑）
        outcome = handle_belief_recompute(_job_ctx(env, ctx))
        assert outcome["outcome"]["status"] == "committed"
        with env.session_factory() as session:
            versions = session.execute(
                text("SELECT count(*) FROM core.claim_versions WHERE claim_id = :cid"),
                {"cid": ctx.claim_id},
            ).scalar_one()
            assert versions == 1
            status = session.execute(
                text("SELECT epistemic_status FROM core.belief_revisions WHERE claim_id = :cid"),
                {"cid": ctx.claim_id},
            ).scalar_one()
        assert status == "supported"


# --------------------------------------------------------------------------- #
# 辅助
# --------------------------------------------------------------------------- #
class _Ctx:
    def __init__(self, env: AppEnv, scope_id: str, actor_id: str, source_id: str, claim: dict):
        self.env = env
        self.scope_id = scope_id
        self.actor_id = actor_id
        self.source_id = source_id
        self.claim_id = claim["claim_id"]
        self.claim_version_id = claim["claim_version_id"]
        self._counter = 0

    def segment(self, env: AppEnv, content: str) -> str:
        """落证据材料片段（捕获 + 手工 Segment，绕过解析 Job）。"""
        svc = command_service(env)
        artifact_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=self.scope_id,
                actor_id=self.actor_id,
                idempotency_key=f"seg-{uuid.uuid4()}",
                source_id=self.source_id,
                media_type="text/plain",
                content_base64=b64(content.encode("utf-8")),
            )
        ).resource_ids["artifact_id"]
        self._counter += 1
        segment_id = str(uuid.uuid4())
        with env.session_factory() as session:
            session.execute(
                text(
                    "INSERT INTO core.artifact_segments"
                    " (segment_id, artifact_id, scope_id, segment_ordinal, locator_json,"
                    "  content_text, content_sha256, normalization_version, event_seq, recorded_at)"
                    " VALUES (:sid, :aid, :scid, :ord, '{}'::jsonb, :content, :hash,"
                    "  'segment-norm-v1', 1, now())"
                ),
                {
                    "sid": segment_id,
                    "aid": artifact_id,
                    "scid": self.scope_id,
                    "ord": self._counter,
                    "content": content,
                    "hash": content_hash(normalize_text(content)),
                },
            )
            session.commit()
        return segment_id

    def link(self, env: AppEnv, segment_id: str, *, polarity: str, directness: str) -> None:
        command_service(env).add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=self.scope_id,
                actor_id=self.actor_id,
                idempotency_key=f"link-{uuid.uuid4()}",
                claim_version_id=self.claim_version_id,
                segment_id=segment_id,
                polarity=polarity,
                directness=directness,
            )
        )

    def recompute(self, env: AppEnv, *, key: str = "recompute", knowledge_seq=None):
        return command_service(env).recompute_belief(
            RecomputeBeliefRequest(
                scope_id=self.scope_id,
                actor_id=self.actor_id,
                idempotency_key=key,
                claim_id=self.claim_id,
                knowledge_seq=knowledge_seq,
            )
        )

    def quarantine(self, env: AppEnv) -> None:
        command_service(env).quarantine_source(
            QuarantineSourceRequest(
                scope_id=self.scope_id,
                actor_id=self.actor_id,
                idempotency_key=f"quar-{uuid.uuid4()}",
                source_id=self.source_id,
                reason="污染",
            )
        )

    def pin(self, env: AppEnv) -> None:
        command_service(env).pin_target(
            PinTargetRequest(
                scope_id=self.scope_id,
                actor_id=self.actor_id,
                idempotency_key=f"pin-{uuid.uuid4()}",
                target_type="claim",
                target_id=self.claim_id,
                pin_status="pinned",
                reason="用户固定",
            )
        )


def _setup(env: AppEnv) -> _Ctx:
    svc = command_service(env)
    scope_id, actor_id = seed_scope_actor(svc, env)
    source_id = seed_source(svc, scope_id, actor_id)
    claim = svc.create_claim(
        CreateClaimRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"claim-{uuid.uuid4()}",
            subject_key="温度",
            content_text="水在 100 度沸腾。",
        )
    ).resource_ids
    return _Ctx(env, scope_id, actor_id, source_id, claim)


def _job_ctx(env: AppEnv, ctx: _Ctx) -> JobContext:
    class _Q:
        def heartbeat(self, handle, *, extend_seconds):  # noqa: ANN001
            return True

    handle = LeaseHandle(
        job_id=str(uuid.uuid4()), attempt_id=str(uuid.uuid4()), fence_token=1, worker_id="w1"
    )
    return JobContext(
        handle=handle,
        job_id=handle.job_id,
        job_type=JobType.BELIEF_RECOMPUTE,
        job_version=1,
        payload={
            "claim_id": ctx.claim_id,
            "scope_id": ctx.scope_id,
            "actor_id": ctx.actor_id,
            "trigger": "test",
        },
        scope_id=ctx.scope_id,
        correlation_id=None,
        attempt_no=1,
        queue=_Q(),
        model_gateway=None,
        services={"app_env": env},
    )
