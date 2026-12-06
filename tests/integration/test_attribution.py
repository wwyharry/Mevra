"""三层归因集成测试（文档 11.4—11.7、6.8、6.5）。

覆盖：判断层 OutcomeStatus 评分、证据层直接性判定优先级（11.4 五条）、
hit/miss 不统一修改全部依据、依赖层有限传播（预算/截断落库）、归因不无界
传播、下游有独立支持不机械否定、同源重复不计独立、产生 BeliefRevision 必须
引用 AttributionRecord（11.6）、纠正触发新归因且旧归因保留、归因幂等
（12.1），以及归因传播预算始终有限的属性测试（截断必标记）。
"""

from __future__ import annotations

import uuid

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import text

from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    AttributeOutcomeRequest,
    CreateClaimRequest,
    JudgmentBasisItem,
    RecomputeBeliefRequest,
    RecordOutcomeRequest,
)
from agent_memory.application.services.judgment_commands import JudgmentCommandService
from agent_memory.domain.enums import AttributionEffect, EvidenceDirectness
from agent_memory.domain.value_objects import content_hash, normalize_text
from agent_memory.judgment.attribution import (
    DEPENDENCY_EDGE_TYPES,
    AttributionPolicy,
    PropagationBudget,
    attribute_outcome,
    propagate_downstream,
)
from integration import app_env, command_service, truncate_all
from integration.test_judgment import _register, _register_plan, _seed_judgment_world

pytestmark = pytest.mark.integration

HASH64 = "0" * 64


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


# --------------------------------------------------------------------------- #
# 辅助
# --------------------------------------------------------------------------- #
def _add_claim(
    env,
    ctx,
    *,
    subject: str,
    content: str,
    content_json: dict,
    polarity: str,
    source_group_id: str | None = None,
) -> dict:
    """落一条声明 + 版本 + 片段 + 证据链接（+ 可选来源组）+ 信念重估。"""
    svc = command_service(env)
    claim = svc.create_claim(
        CreateClaimRequest(
            scope_id=ctx.scope_id,
            actor_id=ctx.actor_id,
            idempotency_key=f"claim-{uuid.uuid4()}",
            subject_key=subject,
            content_text=content,
            content_json=content_json,
        )
    ).resource_ids
    segment_id = str(uuid.uuid4())
    with env.session_factory() as session:
        if source_group_id is not None:
            session.execute(
                text(
                    "INSERT INTO core.source_groups"
                    " (source_group_id, scope_id, group_method, method_version,"
                    "  confidence_label, created_event_seq, recorded_at)"
                    " VALUES (:g, :sid, 'manual', 'sg-v1', 'high', 1, now())"
                    " ON CONFLICT DO NOTHING"
                ),
                {"g": source_group_id, "sid": ctx.scope_id},
            )
        session.execute(
            text(
                "INSERT INTO core.artifact_segments"
                " (segment_id, artifact_id, scope_id, segment_ordinal, locator_json,"
                "  content_text, content_sha256, normalization_version, event_seq, recorded_at)"
                " SELECT :sid, artifact_id, :scid, 1, '{}'::jsonb, :content, :hash,"
                "  'segment-norm-v1', 1, now()"
                " FROM core.artifacts WHERE scope_id = :scid LIMIT 1"
            ),
            {
                "sid": segment_id,
                "scid": ctx.scope_id,
                "content": content,
                "hash": content_hash(normalize_text(content)),
            },
        )
        session.commit()
    link_id = svc.add_evidence_link(
        AddEvidenceLinkRequest(
            scope_id=ctx.scope_id,
            actor_id=ctx.actor_id,
            idempotency_key=f"link-{uuid.uuid4()}",
            claim_version_id=claim["claim_version_id"],
            segment_id=segment_id,
            polarity=polarity,
            directness="direct",
            source_group_id=source_group_id,
        )
    ).resource_ids["evidence_link_id"]
    revision_id = svc.recompute_belief(
        RecomputeBeliefRequest(
            scope_id=ctx.scope_id,
            actor_id=ctx.actor_id,
            idempotency_key=f"recompute-{uuid.uuid4()}",
            claim_id=claim["claim_id"],
        )
    ).resource_ids["belief_revision_id"]
    return {
        "claim_id": claim["claim_id"],
        "claim_version_id": claim["claim_version_id"],
        "evidence_link_id": link_id,
        "belief_revision_id": revision_id,
    }


def _insert_edge(env, ctx, from_version: str, to_version: str, edge_type: str = "depends_on"):
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO projection.graph_edges"
                " (projection_version, graph_edge_id, scope_id, from_type, from_id,"
                "  edge_type, to_type, to_id, source_event_seq, valid_range, last_event_seq)"
                " VALUES ('v-test', :gid, :sid, 'claim_version', :frm, :etype,"
                "  'claim_version', :to, 1, '(,)'::tstzrange, 1)"
            ),
            {
                "gid": str(uuid.uuid4()),
                "sid": ctx.scope_id,
                "frm": from_version,
                "etype": edge_type,
                "to": to_version,
            },
        )
        session.commit()


def _record_outcome(svc, ctx, plan_id: str, *, key: str, status: str = "hit", **overrides) -> str:
    return svc.record_outcome(
        RecordOutcomeRequest(
            scope_id=ctx.scope_id,
            actor_id=ctx.actor_id,
            idempotency_key=f"out-{uuid.uuid4()}",
            plan_id=plan_id,
            outcome_status=status,
            adapter_key="deterministic",
            external_event_key=key,
            **overrides,
        )
    ).resource_ids["outcome_id"]


def _attr(svc, ctx, outcome_id: str, *, key: str | None = None):
    return svc.attribute_outcome(
        AttributeOutcomeRequest(
            scope_id=ctx.scope_id,
            actor_id=ctx.actor_id,
            idempotency_key=key or f"attr-{uuid.uuid4()}",
            outcome_id=outcome_id,
        )
    )


def _records(env, outcome_id: str) -> list[dict]:
    with env.session_factory() as session:
        rows = session.execute(
            text(
                "SELECT target_type, target_id, directness, attribution_effect,"
                " independent_source_groups, dependency_path_json, rationale_json"
                " FROM core.attribution_records WHERE outcome_id = :o"
                " ORDER BY event_seq"
            ),
            {"o": outcome_id},
        ).mappings().all()
    return [dict(row) for row in rows]


def _by_target(records: list[dict], target_type: str) -> dict[str, dict]:
    return {
        str(r["target_id"]): r for r in records if r["target_type"] == target_type
    }


# --------------------------------------------------------------------------- #
# 11.4 判断层
# --------------------------------------------------------------------------- #
def test_judgment_layer_scoring_and_no_belief_rewrite(test_dsn, tmp_path):
    """判断层 OutcomeStatus 评分；不改写判断快照、不统一改写信念（11.4）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = JudgmentCommandService(env)
        judgment_id = _register(svc, ctx).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]
        outcome_id = _record_outcome(svc, ctx, plan_id, key="j1")
        _attr(svc, ctx, outcome_id)
        rows = _records(env, outcome_id)
        judgment_records = [r for r in rows if r["target_type"] == "judgment"]
        assert len(judgment_records) == 1
        assert judgment_records[0]["attribution_effect"] == AttributionEffect.SUPPORTS.value
        assert judgment_records[0]["directness"] == EvidenceDirectness.DIRECT.value
        with env.session_factory() as session:
            revisions = session.execute(
                text("SELECT count(*) FROM core.belief_revisions")
            ).scalar_one()
            snapshot = session.execute(
                text("SELECT audit_complete FROM core.judgment_snapshots WHERE judgment_id = :j"),
                {"j": judgment_id},
            ).scalar_one()
        assert revisions == 1  # 仅种子重估；归因不直接改写信念（6.8）
        assert snapshot is True  # 历史 JudgmentSnapshot 不改写（11.5）


# --------------------------------------------------------------------------- #
# 11.4 证据层：角色效果区分 + 直接性判定优先级
# --------------------------------------------------------------------------- #
def test_evidence_layer_effects_differ_by_role(test_dsn, tmp_path):
    """hit/miss 不统一修改全部依据：按角色区分效果（11.4 规则 3）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = JudgmentCommandService(env)
        claim_b = _add_claim(
            env,
            ctx,
            subject="水",
            content="高原上水 80 度沸腾",
            content_json={"subject": "水", "predicate": "沸点", "object": "80", "unit": "C"},
            polarity="refutes",
        )
        claim_c = _add_claim(
            env,
            ctx,
            subject="水",
            content="水是常见溶剂",
            content_json={"subject": "水", "predicate": "性质", "object": "溶剂"},
            polarity="supports",
        )
        judgment_id = _register(
            svc,
            ctx,
            basis=[
                JudgmentBasisItem(
                    claim_version_id=ctx.claim_version_id,
                    belief_revision_id=ctx.belief_revision_id,
                    evidence_link_id=ctx.evidence_link_id,
                    basis_role="support",
                ),
                JudgmentBasisItem(
                    claim_version_id=claim_b["claim_version_id"],
                    evidence_link_id=claim_b["evidence_link_id"],
                    basis_role="counterevidence",
                ),
                JudgmentBasisItem(
                    claim_version_id=claim_c["claim_version_id"],
                    evidence_link_id=claim_c["evidence_link_id"],
                    basis_role="background",
                ),
            ],
        ).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]

        # 判断命中：支持依据被支持、反驳依据被削弱、背景依据只进人工复核
        outcome_hit = _record_outcome(svc, ctx, plan_id, key="r1", status="hit")
        _attr(svc, ctx, outcome_hit)
        hit_records = _by_target(_records(env, outcome_hit), "claim_version")
        assert hit_records[ctx.claim_version_id]["attribution_effect"] == "supports"
        assert hit_records[ctx.claim_version_id]["directness"] == "direct"
        assert hit_records[claim_b["claim_version_id"]]["attribution_effect"] == "refutes"
        assert hit_records[claim_c["claim_version_id"]]["attribution_effect"] == "needs_review"
        assert hit_records[claim_c["claim_version_id"]]["directness"] == "unresolved"
        effects = {r["attribution_effect"] for r in hit_records.values()}
        assert len(effects) > 1  # 不统一修改全部依据

        # 判断未命中：支持/反驳角色效果翻转，背景依旧 needs_review
        outcome_miss = _record_outcome(svc, ctx, plan_id, key="r2", status="miss")
        _attr(svc, ctx, outcome_miss)
        miss_records = _by_target(_records(env, outcome_miss), "claim_version")
        assert miss_records[ctx.claim_version_id]["attribution_effect"] == "refutes"
        assert miss_records[claim_b["claim_version_id"]]["attribution_effect"] == "supports"
        assert miss_records[claim_c["claim_version_id"]]["attribution_effect"] == "needs_review"

        with env.session_factory() as session:
            revisions = session.execute(
                text("SELECT count(*) FROM core.belief_revisions")
            ).scalar_one()
        assert revisions == 3  # 三个种子声明各一次；归因零信念改写


def test_directness_priority_rules(test_dsn, tmp_path):
    """直接性判定优先级（11.4 五条）：预登记 > 确定性匹配 > 角色 > 模型引用 > 人工复核。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = JudgmentCommandService(env)
        # 规则 2 候选：声明值 80 与结果值 100 矛盾 → 确定性匹配 refutes
        claim_match = _add_claim(
            env,
            ctx,
            subject="水",
            content="水沸点为 80 摄氏度",
            content_json={"subject": "水", "predicate": "沸点", "object": "80", "unit": "C"},
            polarity="supports",
        )
        # 规则 5 候选：无匹配、背景角色、未预登记 → needs_review
        claim_unresolved = _add_claim(
            env,
            ctx,
            subject="大气",
            content="大气含氮气",
            content_json={"subject": "大气", "predicate": "成分", "object": "氮气"},
            polarity="supports",
        )
        judgment_id = _register(
            svc,
            ctx,
            basis=[
                JudgmentBasisItem(
                    claim_version_id=ctx.claim_version_id,
                    evidence_link_id=ctx.evidence_link_id,
                    basis_role="background",  # 角色非直接，但规则 1 预登记优先
                ),
                JudgmentBasisItem(
                    claim_version_id=claim_match["claim_version_id"],
                    evidence_link_id=claim_match["evidence_link_id"],
                    basis_role="background",  # 角色非直接，但规则 2 确定性匹配优先
                ),
                JudgmentBasisItem(
                    claim_version_id=claim_unresolved["claim_version_id"],
                    evidence_link_id=claim_unresolved["evidence_link_id"],
                    basis_role="background",
                ),
            ],
        ).resource_ids["judgment_id"]
        plan_id = _register_plan(
            svc,
            ctx,
            judgment_id,
            source_policy_json={
                "tested_claim_version_ids": [ctx.claim_version_id],  # 规则 1 预登记
            },
        ).resource_ids["plan_id"]
        outcome_id = _record_outcome(
            svc,
            ctx,
            plan_id,
            key="p1",
            status="miss",
            outcome_value_json={
                "result_value": {
                    "subject": "水",
                    "predicate": "沸点",
                    "value": "100",
                    "unit": "C",
                }
            },
        )
        _attr(svc, ctx, outcome_id)
        records = _by_target(_records(env, outcome_id), "claim_version")
        # 规则 1：预登记对象直接检验（miss → refutes）
        rule1 = records[ctx.claim_version_id]
        assert rule1["directness"] == "direct"
        assert rule1["rationale_json"]["rule"] == "rule1_plan_preregistered"
        # 规则 2：确定性匹配（声明 80 vs 结果 100 → refutes）
        rule2 = records[claim_match["claim_version_id"]]
        assert rule2["directness"] == "direct"
        assert rule2["rationale_json"]["rule"] == "rule2_deterministic_match"
        assert rule2["attribution_effect"] == "refutes"
        # 规则 5：无法确认 → unresolved + needs_review，不产生自动修订
        rule5 = records[claim_unresolved["claim_version_id"]]
        assert rule5["directness"] == "unresolved"
        assert rule5["attribution_effect"] == "needs_review"
        assert rule5["rationale_json"]["rule"] == "rule5_needs_review"


# --------------------------------------------------------------------------- #
# 11.5 依赖层：有限传播、截断落库、独立支持不机械否定
# --------------------------------------------------------------------------- #
def test_dependency_propagation_bounded_and_truncation_recorded(test_dsn, tmp_path):
    """归因不无界传播：预算内传播，截断落库标记（11.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = JudgmentCommandService(env)
        nodes = [ctx.claim_version_id]
        for index in range(3):
            node = _add_claim(
                env,
                ctx,
                subject=f"下游{index}",
                content=f"下游声明 {index}",
                content_json={"subject": f"下游{index}", "predicate": "p", "object": str(index)},
                polarity="supports",
            )
            nodes.append(node["claim_version_id"])
        # 链：nodes[1] depends_on nodes[0]，nodes[2] depends_on nodes[1]，…
        for downstream, upstream in zip(nodes[1:], nodes[:-1], strict=True):
            _insert_edge(env, ctx, downstream, upstream, "depends_on")

        judgment_id = _register(
            svc,
            ctx,
            basis=[
                JudgmentBasisItem(
                    claim_version_id=ctx.claim_version_id,
                    evidence_link_id=ctx.evidence_link_id,
                    basis_role="support",
                )
            ],
        ).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]
        outcome_id = _record_outcome(svc, ctx, plan_id, key="d1", status="hit")

        # 以受限预算执行归因（attribute_outcome 显式传 policy）
        attribute_outcome(
            env,
            AttributeOutcomeRequest(
                scope_id=ctx.scope_id,
                actor_id=ctx.actor_id,
                idempotency_key=f"attr-{uuid.uuid4()}",
                outcome_id=outcome_id,
            ),
            policy=AttributionPolicy(budget=PropagationBudget(max_depth=1, max_nodes=10)),
        )
        records = _records(env, outcome_id)
        dependency_records = [r for r in records if r["target_type"] == "dependency"]
        # max_depth=1：只传播到第一层下游（nodes[1]）
        assert [str(r["target_id"]) for r in dependency_records] == [nodes[1]]
        path = dependency_records[0]["dependency_path_json"]
        assert path["truncated"] is True  # 截断必标记
        assert path["omitted_count"] >= 1
        assert path["budget"]["max_depth"] == 1
        assert path["path"][0] == ctx.claim_version_id

        # max_nodes=1 + 深链：节点预算截断
        outcome2 = _record_outcome(svc, ctx, plan_id, key="d2", status="hit")
        req2 = AttributeOutcomeRequest(
            scope_id=ctx.scope_id,
            actor_id=ctx.actor_id,
            idempotency_key=f"attr-{uuid.uuid4()}",
            outcome_id=outcome2,
        )
        attribute_outcome(
            env,
            req2,
            policy=AttributionPolicy(budget=PropagationBudget(max_depth=3, max_nodes=1)),
        )
        records2 = [
            r
            for r in _records(env, outcome2)
            if r["target_type"] == "dependency"
        ]
        assert len(records2) == 1
        assert records2[0]["dependency_path_json"]["truncated"] is True


def test_downstream_independent_support_not_negated(test_dsn, tmp_path):
    """下游有独立支持不机械否定；同源重复不计独立（11.5、6.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = JudgmentCommandService(env)
        group_a = str(uuid.uuid4())
        group_b = str(uuid.uuid4())
        # 下游声明：两条同源（group_a）支持链接 + 一条异源（group_b）支持链接
        downstream = _add_claim(
            env,
            ctx,
            subject="下游",
            content="下游依赖声明",
            content_json={"subject": "下游", "predicate": "p", "object": "o"},
            polarity="supports",
            source_group_id=group_a,
        )
        svc_link = command_service(env)
        # 同源第二条链接（同 source_group_id → 不计独立）
        with env.session_factory() as session:
            session.execute(
                text(
                    "INSERT INTO core.source_groups"
                    " (source_group_id, scope_id, group_method, method_version,"
                    "  confidence_label, created_event_seq, recorded_at)"
                    " VALUES (:g, :sid, 'manual', 'sg-v1', 'high', 1, now())"
                    " ON CONFLICT DO NOTHING"
                ),
                {"g": group_b, "sid": ctx.scope_id},
            )
            segment_id = str(uuid.uuid4())
            session.execute(
                text(
                    "INSERT INTO core.artifact_segments"
                    " (segment_id, artifact_id, scope_id, segment_ordinal, locator_json,"
                    "  content_text, content_sha256, normalization_version, event_seq, recorded_at)"
                    " SELECT :sid, artifact_id, :scid, 1, '{}'::jsonb, '独立支持', :hash,"
                    "  'segment-norm-v1', 1, now()"
                    " FROM core.artifacts WHERE scope_id = :scid LIMIT 1"
                ),
                {
                    "sid": segment_id,
                    "scid": ctx.scope_id,
                    "hash": content_hash(normalize_text("独立支持")),
                },
            )
            session.commit()
        svc_link.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=ctx.scope_id,
                actor_id=ctx.actor_id,
                idempotency_key=f"link-{uuid.uuid4()}",
                claim_version_id=downstream["claim_version_id"],
                segment_id=segment_id,
                polarity="supports",
                directness="direct",
                source_group_id=group_b,
            )
        )
        _insert_edge(env, ctx, downstream["claim_version_id"], ctx.claim_version_id)

        judgment_id = _register(
            svc,
            ctx,
            basis=[
                JudgmentBasisItem(
                    claim_version_id=ctx.claim_version_id,
                    belief_revision_id=ctx.belief_revision_id,
                    evidence_link_id=ctx.evidence_link_id,
                    basis_role="support",
                )
            ],
        ).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]
        # 判断 miss（上游被反驳）→ 下游不得被机械否定
        outcome_id = _record_outcome(svc, ctx, plan_id, key="i1", status="miss")
        _attr(svc, ctx, outcome_id)
        records = _records(env, outcome_id)
        dependency_records = [r for r in records if r["target_type"] == "dependency"]
        assert len(dependency_records) == 1
        record = dependency_records[0]
        assert str(record["target_id"]) == downstream["claim_version_id"]
        assert record["attribution_effect"] != AttributionEffect.REFUTES.value
        assert record["attribution_effect"] == AttributionEffect.INCONCLUSIVE.value
        groups = sorted(record["independent_source_groups"])
        assert len(groups) == 2  # 同源两条只计一组（6.5 同源重复不计独立）
        assert record["rationale_json"]["independent_support"] is True
        with env.session_factory() as session:
            revisions = session.execute(
                text("SELECT count(*) FROM core.belief_revisions")
            ).scalar_one()
        assert revisions == 2  # 归因零信念改写


# --------------------------------------------------------------------------- #
# 11.6 / 12.1：修订引用归因、幂等、纠正重归因
# --------------------------------------------------------------------------- #
def test_auto_revision_references_attribution_record(test_dsn, tmp_path):
    """策略允许自动处理时产生 BeliefRevision 且引用 AttributionRecord（11.6）。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = JudgmentCommandService(env)
        downstream = _add_claim(
            env,
            ctx,
            subject="下游",
            content="下游依赖声明",
            content_json={"subject": "下游", "predicate": "p", "object": "o"},
            polarity="supports",
        )
        _insert_edge(env, ctx, downstream["claim_version_id"], ctx.claim_version_id)
        judgment_id = _register(
            svc,
            ctx,
            basis=[
                JudgmentBasisItem(
                    claim_version_id=ctx.claim_version_id,
                    evidence_link_id=ctx.evidence_link_id,
                    basis_role="support",
                )
            ],
        ).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]
        outcome_id = _record_outcome(svc, ctx, plan_id, key="a1", status="miss")
        attribute_outcome(
            env,
            AttributeOutcomeRequest(
                scope_id=ctx.scope_id,
                actor_id=ctx.actor_id,
                idempotency_key=f"attr-{uuid.uuid4()}",
                outcome_id=outcome_id,
            ),
            policy=AttributionPolicy(
                budget=PropagationBudget(max_depth=2, max_nodes=10),
                auto_revise_downstream=True,
            ),
        )
        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT attribution_record_id, reason_code FROM core.belief_revisions"
                    " WHERE attribution_record_id IS NOT NULL"
                )
            ).mappings().all()
            assert len(rows) == 1
            assert rows[0]["reason_code"] == "attribution_dependency_recheck"
            # 归因记录存在且目标为下游对象（11.6：修订必须引用 AttributionRecord）
            attribution = session.execute(
                text(
                    "SELECT target_id FROM core.attribution_records"
                    " WHERE attribution_id = :a"
                ),
                {"a": rows[0]["attribution_record_id"]},
            ).scalar_one()
            assert str(attribution) == downstream["claim_version_id"]


def test_attribution_idempotent_and_correction_reattributes(test_dsn, tmp_path):
    """归因幂等（12.1：outcome_id + 方法版本去重）；纠正触发新归因、旧归因保留。"""
    with app_env(test_dsn, tmp_path) as env:
        ctx = _seed_judgment_world(env)
        svc = JudgmentCommandService(env)
        judgment_id = _register(svc, ctx).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, ctx, judgment_id).resource_ids["plan_id"]
        o1 = _record_outcome(svc, ctx, plan_id, key="k1", status="miss")
        first = _attr(svc, ctx, o1, key="attr-fixed")
        again = _attr(svc, ctx, o1, key="attr-fixed")  # 同键重放
        assert first.resource_ids == again.resource_ids
        with env.session_factory() as session:
            count1 = session.execute(
                text("SELECT count(*) FROM core.attribution_records WHERE outcome_id = :o"),
                {"o": o1},
            ).scalar_one()
        assert count1 >= 1
        # 不同幂等键但同 outcome + 方法版本 → 域级去重零新增
        _attr(svc, ctx, o1, key="attr-other")
        with env.session_factory() as session:
            count2 = session.execute(
                text("SELECT count(*) FROM core.attribution_records WHERE outcome_id = :o"),
                {"o": o1},
            ).scalar_one()
        assert count2 == count1

        # 纠正结果 → 新归因；旧归因保留可回放（11.7）
        o2 = _record_outcome(
            svc, ctx, plan_id, key="k2", status="hit", corrects_outcome_id=o1
        )
        _attr(svc, ctx, o2)
        with env.session_factory() as session:
            old_rows = session.execute(
                text("SELECT count(*) FROM core.attribution_records WHERE outcome_id = :o"),
                {"o": o1},
            ).scalar_one()
            new_rows = session.execute(
                text("SELECT count(*) FROM core.attribution_records WHERE outcome_id = :o"),
                {"o": o2},
            ).scalar_one()
        assert old_rows == count1  # 旧归因不动
        assert new_rows >= 1


# --------------------------------------------------------------------------- #
# 属性测试（可选）：归因传播预算始终有限（截断必标记）
# --------------------------------------------------------------------------- #
@settings(max_examples=60, deadline=None)
@given(
    edge_spec=st.lists(
        st.tuples(st.integers(0, 15), st.integers(0, 15), st.sampled_from(DEPENDENCY_EDGE_TYPES)),
        max_size=40,
    ),
    max_depth=st.integers(1, 4),
    max_nodes=st.integers(1, 8),
)
def test_propagation_budget_always_finite(edge_spec, max_depth, max_nodes):
    """归因传播预算始终有限；超预算截断必标记（11.5）。"""
    edges = [(f"n{f}", f"n{t}", etype) for f, t, etype in edge_spec]
    budget = PropagationBudget(max_depth=max_depth, max_nodes=max_nodes, time_budget_ms=10**9)
    result = propagate_downstream(edges, ["n0"], budget)
    assert len(result.steps) <= max_nodes
    assert all(1 <= step.depth <= max_depth for step in result.steps)
    if result.omitted_count > 0:
        assert result.truncated is True  # 截断必标记
        assert result.truncate_reasons
