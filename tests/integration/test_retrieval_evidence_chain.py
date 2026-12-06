"""检索侧断言链回归测试（文档 6.5、8.4、8.5、10.7、10.8）。

P1-A：撤回证据以同 link_group_id 追加 withdrawn 链头，历史 active 行仍留在库。
检索侧若只按行级 assertion_status=active 过滤，会把已撤回证据当作出处/支持项
复活，与信念视图（refuted/unknown）自相矛盾。修复后检索两处均按链头判定有效
断言，与 belief.collect_evidence_items 复用同一链头工具。
"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    CaptureArtifactRequest,
    CreateClaimRequest,
)
from agent_memory.domain.value_objects import content_hash, normalize_text
from agent_memory.retrieval.canonical_check import CheckedCandidate, load_claim_facts
from agent_memory.retrieval.channels import ChannelCandidate
from agent_memory.retrieval.expansion import CATEGORY_COUNTER, CATEGORY_SUPPORT, expand
from agent_memory.retrieval.fusion import FusedEntry, FusedSet, FusionParams
from integration import app_env, b64, command_service, seed_scope_actor, seed_source, truncate_all

pytestmark = pytest.mark.integration

_LARGE_SEQ = 10**9


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


def _setup_claim(env):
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
    return svc, scope_id, actor_id, source_id, claim


def _segment(env, svc, scope_id: str, actor_id: str, source_id: str, content: str) -> str:
    """落证据材料片段（捕获 + 手工 Segment，绕过解析 Job）。"""
    artifact_id = svc.capture_artifact(
        CaptureArtifactRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"seg-{uuid.uuid4()}",
            source_id=source_id,
            media_type="text/plain",
            content_base64=b64(content.encode("utf-8")),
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
                "content": content,
                "hash": content_hash(normalize_text(content)),
            },
        )
        session.commit()
    return segment_id


def _link(
    svc,
    *,
    scope_id: str,
    actor_id: str,
    claim_version_id: str,
    segment_id: str,
    polarity: str,
    previous_link_id: str | None = None,
    assertion_status: str = "active",
) -> str:
    rationale = (
        {} if assertion_status == "active" else {"assertion_status": assertion_status}
    )
    return svc.add_evidence_link(
        AddEvidenceLinkRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"link-{uuid.uuid4()}",
            claim_version_id=claim_version_id,
            segment_id=segment_id,
            polarity=polarity,
            directness="direct",
            rationale_json=rationale,
            previous_link_id=previous_link_id,
        )
    ).resource_ids["evidence_link_id"]


def _load_facts(env, *, scope_id: str, claim: dict):
    with env.session_factory() as session:
        return load_claim_facts(
            session,
            claim_id=uuid.UUID(claim["claim_id"]),
            claim_version_id=uuid.UUID(claim["claim_version_id"]),
            scope_id=scope_id,
            target_seq=_LARGE_SEQ,
        )


def _fused_set(facts, scope_id: str) -> FusedSet:
    cand = ChannelCandidate(
        channel="lexical",
        target_type=facts.target_type,
        target_id=facts.target_id,
        target_version_id=facts.target_version_id,
        scope_id=scope_id,
        score=1.0,
        rank=1,
        algorithm_version="test",
    )
    entry = FusedEntry(
        candidate=CheckedCandidate(channels=(cand,), facts=facts),
        fusion_score=1.0,
        contributions={"lexical": 1.0},
    )
    return FusedSet(
        entries=(entry,), conflict_versions=(), dedupe_relations=(), params=FusionParams()
    )


def _expand(env, facts, scope_id: str):
    return expand(
        env.session_factory,
        _fused_set(facts, scope_id),
        scope_id=scope_id,
        target_seq=_LARGE_SEQ,
        world_as_of=None,
        include_counterevidence=True,
        max_graph_depth=0,
        max_graph_nodes=0,
        graph_projection_version=None,
    )


def test_withdrawn_support_not_in_provenance_or_expansion(test_dsn, tmp_path):
    """撤回支持链接后：出处不含该片段，扩展不再生成支持项（6.5、8.4、10.7）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc, scope_id, actor_id, source_id, claim = _setup_claim(env)
        segment_id = _segment(env, svc, scope_id, actor_id, source_id, "支持证据")
        link_id = _link(
            svc,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_version_id=claim["claim_version_id"],
            segment_id=segment_id,
            polarity="supports",
        )

        # 撤回前：出处包含该片段（保证测试基线有效）
        facts_before, _ = _load_facts(env, scope_id=scope_id, claim=claim)
        assert facts_before is not None
        assert [p.segment_id for p in facts_before.provenance] == [segment_id]

        # 撤回：追加同 link_group_id 的 withdrawn 链头（不删除历史 active 行）
        _link(
            svc,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_version_id=claim["claim_version_id"],
            segment_id=segment_id,
            polarity="supports",
            previous_link_id=link_id,
            assertion_status="withdrawn",
        )

        facts_after, _ = _load_facts(env, scope_id=scope_id, claim=claim)
        assert facts_after is not None
        assert facts_after.provenance == ()  # 链头已撤回 → 不构成出处

        expanded = _expand(env, facts_after, scope_id)
        assert not any(item.category == CATEGORY_SUPPORT for item in expanded.items)
        # 包内任一出处都不得引用已撤回片段
        assert all(
            p.segment_id != segment_id
            for item in expanded.items
            for p in item.facts.provenance
        )


def test_withdrawn_refute_not_in_counterevidence_expansion(test_dsn, tmp_path):
    """撤回反驳链接后：冲突扩展不再生成反证项（6.5、8.4、10.7）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc, scope_id, actor_id, source_id, claim = _setup_claim(env)
        segment_id = _segment(env, svc, scope_id, actor_id, source_id, "反驳证据")
        link_id = _link(
            svc,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_version_id=claim["claim_version_id"],
            segment_id=segment_id,
            polarity="refutes",
        )
        facts_before, _ = _load_facts(env, scope_id=scope_id, claim=claim)
        assert facts_before is not None
        assert _expand(env, facts_before, scope_id).items  # 基线：存在扩展条目

        _link(
            svc,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_version_id=claim["claim_version_id"],
            segment_id=segment_id,
            polarity="refutes",
            previous_link_id=link_id,
            assertion_status="withdrawn",
        )
        facts_after, _ = _load_facts(env, scope_id=scope_id, claim=claim)
        assert facts_after is not None
        expanded = _expand(env, facts_after, scope_id)
        assert not any(item.category == CATEGORY_COUNTER for item in expanded.items)
