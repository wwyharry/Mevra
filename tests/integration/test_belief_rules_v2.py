"""belief-rules-v2 端到端回归测试（文档 8.5、15.2、6.10）。

通过规范命令收集证据，验证：

- P2-C：证据片段被授权删除（Tombstone target_type=segment）后，唯一依据被删除
  → availability_status=needs_review、requires_review、unknown=sole_support_deleted；
- P2-E：external_untrusted 来源的直接反驳 → unverifiable（而非 refuted）；
  private_material 来源的直接反驳仍 → refuted；外部非可信反驳相对支持 → contested。
"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    CreateClaimRequest,
    RecomputeBeliefRequest,
    RegisterSourceRequest,
)
from integration import (
    app_env,
    command_service,
    query_service,
    seed_scope_actor,
    truncate_all,
)
from integration.test_retrieval_evidence_chain import _link, _segment

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


def _setup(env, *, trust_zone: str):
    svc = command_service(env)
    scope_id, actor_id = seed_scope_actor(svc, env)
    source_id = svc.register_source(
        RegisterSourceRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"src-{uuid.uuid4()}",
            source_type="document",
            canonical_locator="file:///tmp/trust-doc.md",
            initial_trust_zone=trust_zone,
        )
    ).resource_ids["source_id"]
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


def _recompute(env, *, scope_id: str, actor_id: str, claim_id: str, key: str) -> None:
    command_service(env).recompute_belief(
        RecomputeBeliefRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"{key}-{uuid.uuid4()}",
            claim_id=claim_id,
        )
    )


def _head(env, claim_id: str) -> dict:
    return query_service(env).get_current_belief(claim_id)


def _tombstone_segment(env, *, scope_id: str, segment_id: str) -> None:
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.tombstones"
                " (tombstone_id, scope_id, target_type, target_token, deletion_type,"
                "  deleted_at, deletion_request_id, event_seq)"
                " VALUES (:tid, :sid, 'segment', :tok, 'artifact', now(), :dr, 1)"
            ),
            {"tid": str(uuid.uuid4()), "sid": scope_id, "tok": segment_id, "dr": str(uuid.uuid4())},
        )
        session.commit()


def test_deleted_sole_support_needs_review(test_dsn, tmp_path):
    """唯一依据片段被删除 → needs_review + sole_support_deleted（P2-C、8.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc, scope_id, actor_id, source_id, claim = _setup(env, trust_zone="private_material")
        segment_id = _segment(env, svc, scope_id, actor_id, source_id, "支持证据")
        _link(
            svc,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_version_id=claim["claim_version_id"],
            segment_id=segment_id,
            polarity="supports",
        )
        _recompute(env, scope_id=scope_id, actor_id=actor_id, claim_id=claim["claim_id"], key="r1")
        assert _head(env, claim["claim_id"])["epistemic_status"] == "supported"

        _tombstone_segment(env, scope_id=scope_id, segment_id=segment_id)
        _recompute(env, scope_id=scope_id, actor_id=actor_id, claim_id=claim["claim_id"], key="r2")
        head = _head(env, claim["claim_id"])
        assert head["epistemic_status"] == "unknown"
        assert head["availability_status"] == "needs_review"
        assert "sole_support_deleted" in head["rationale_json"]["unknowns"]


def test_external_untrusted_refute_is_unverifiable(test_dsn, tmp_path):
    """external_untrusted 的直接反驳不足以判 refuted → unverifiable（P2-E、15.2）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc, scope_id, actor_id, source_id, claim = _setup(env, trust_zone="external_untrusted")
        segment_id = _segment(env, svc, scope_id, actor_id, source_id, "外电：结论不成立")
        _link(
            svc,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_version_id=claim["claim_version_id"],
            segment_id=segment_id,
            polarity="refutes",
        )
        _recompute(env, scope_id=scope_id, actor_id=actor_id, claim_id=claim["claim_id"], key="r1")
        head = _head(env, claim["claim_id"])
        assert head["epistemic_status"] == "unverifiable"
        assert head["reason_code"] == "direct_refute_untrusted_unverifiable"
        assert "refute_source_untrusted" in head["rationale_json"]["unknowns"]


def test_trusted_refute_stays_refuted(test_dsn, tmp_path):
    """private_material（可信区）的直接反驳仍判 refuted（P2-E、8.5）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc, scope_id, actor_id, source_id, claim = _setup(env, trust_zone="private_material")
        segment_id = _segment(env, svc, scope_id, actor_id, source_id, "本地复现：结论不成立")
        _link(
            svc,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_version_id=claim["claim_version_id"],
            segment_id=segment_id,
            polarity="refutes",
        )
        _recompute(env, scope_id=scope_id, actor_id=actor_id, claim_id=claim["claim_id"], key="r1")
        assert _head(env, claim["claim_id"])["epistemic_status"] == "refuted"


def test_untrusted_refute_with_support_is_contested(test_dsn, tmp_path):
    """外部非可信区可作反证线索：相对可信支持构成 contested（15.2）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc, scope_id, actor_id, source_id, claim = _setup(env, trust_zone="private_material")
        support_seg = _segment(env, svc, scope_id, actor_id, source_id, "本地支持证据")
        _link(
            svc,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_version_id=claim["claim_version_id"],
            segment_id=support_seg,
            polarity="supports",
        )
        # 另一个外部非可信来源提供直接反驳
        ext_source = svc.register_source(
            RegisterSourceRequest(
                scope_id=scope_id,
                actor_id=actor_id,
                idempotency_key=f"src-{uuid.uuid4()}",
                source_type="web",
                canonical_locator="https://example.invalid/report",
                initial_trust_zone="external_untrusted",
            )
        ).resource_ids["source_id"]
        refute_seg = _segment(env, svc, scope_id, actor_id, ext_source, "外电：结论不成立")
        _link(
            svc,
            scope_id=scope_id,
            actor_id=actor_id,
            claim_version_id=claim["claim_version_id"],
            segment_id=refute_seg,
            polarity="refutes",
        )
        _recompute(env, scope_id=scope_id, actor_id=actor_id, claim_id=claim["claim_id"], key="r1")
        assert _head(env, claim["claim_id"])["epistemic_status"] == "contested"
