"""Schema 物理约束集成测试（文档 6.15 关键数据库约束与索引清单）。

逐项验证迁移落库的关键不变量真实生效：
- 事件序号与事件一一对应（6.15-3）、版本号与前驱唯一（6.15-1）；
- 证据极性等核心枚举 CHECK（5.4、6.5）；
- 活跃 Job 的 dedupe_key 部分唯一、围栏与状态约束（6.15-8）；
- stability_policies 同 (scope_id, operator) 生效期 EXCLUDE 不重叠（6.11）；
- pgvector 列可写入/查询、tsvector GIN 查询可执行（6.12、6.15-14）；
- ledger_checkpoints 单行（6.13）。
"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

pytestmark = pytest.mark.integration

#: 通用 64 位十六进制哈希占位（CHAR(64)）
HASH = "0" * 64


def _insert_scope(conn, scope_id: uuid.UUID) -> None:
    conn.execute(
        text(
            "INSERT INTO core.scopes "
            "(scope_id, scope_type, name, policy_json, created_event_seq, recorded_at) "
            "VALUES (:sid, 'user', 'test-scope', '{}'::jsonb, 1, now())"
        ),
        {"sid": scope_id},
    )


def _insert_actor(conn, actor_id: uuid.UUID, scope_id: uuid.UUID) -> None:
    conn.execute(
        text(
            "INSERT INTO core.actors "
            "(actor_id, scope_id, actor_type, display_name, external_key, "
            " created_event_seq, recorded_at) "
            "VALUES (:aid, :sid, 'agent', 'tester', 'tester-1', 2, now())"
        ),
        {"aid": actor_id, "sid": scope_id},
    )


def _insert_claim(conn, claim_id: uuid.UUID, scope_id: uuid.UUID, actor_id: uuid.UUID) -> None:
    conn.execute(
        text(
            "INSERT INTO core.claims "
            "(claim_id, scope_id, subject_key, claim_type, created_by_actor_id, "
            " created_event_seq, recorded_at) "
            "VALUES (:cid, :sid, 'subject_a', 'fact', :aid, 3, now())"
        ),
        {"cid": claim_id, "sid": scope_id, "aid": actor_id},
    )


def _insert_claim_version(
    conn,
    claim_version_id: uuid.UUID,
    claim_id: uuid.UUID,
    scope_id: uuid.UUID,
    version_no: int,
    event_seq: int,
) -> None:
    conn.execute(
        text(
            "INSERT INTO core.claim_versions "
            "(claim_version_id, claim_id, scope_id, version_no, content_text, content_json, "
            " valid_range, language, content_hash, change_reason, based_on_version_id, "
            " event_seq, recorded_at) "
            "VALUES (:cvid, :cid, :sid, :vno, '正文', '{}'::jsonb, '(,)'::tstzrange, 'zh', "
            " :hash, 'init', NULL, :eseq, now())"
        ),
        {
            "cvid": claim_version_id,
            "cid": claim_id,
            "sid": scope_id,
            "vno": version_no,
            "hash": HASH,
            "eseq": event_seq,
        },
    )


def _insert_artifact(conn, artifact_id: uuid.UUID, scope_id: uuid.UUID) -> None:
    conn.execute(
        text(
            "INSERT INTO core.artifacts "
            "(artifact_id, scope_id, artifact_type, media_type, sha256, size_bytes, "
            " storage_key, event_seq, recorded_at) "
            "VALUES (:art, :sid, 'file', 'text/plain', :hash, 10, 'store-key', 4, now())"
        ),
        {"art": artifact_id, "sid": scope_id, "hash": HASH},
    )


def _insert_segment(conn, segment_id: uuid.UUID, artifact_id: uuid.UUID, scope_id: uuid.UUID) -> None:
    conn.execute(
        text(
            "INSERT INTO core.artifact_segments "
            "(segment_id, artifact_id, scope_id, segment_ordinal, locator_json, content_text, "
            " content_sha256, normalization_version, event_seq, recorded_at) "
            "VALUES (:seg, :art, :sid, 1, '{}'::jsonb, '片段', :hash, 'norm-v1', 5, now())"
        ),
        {"seg": segment_id, "art": artifact_id, "sid": scope_id, "hash": HASH},
    )


def _insert_evidence_link(
    conn,
    link_id: uuid.UUID,
    claim_version_id: uuid.UUID,
    segment_id: uuid.UUID,
    scope_id: uuid.UUID,
    polarity: str,
    event_seq: int,
) -> None:
    conn.execute(
        text(
            "INSERT INTO core.evidence_links "
            "(evidence_link_id, link_group_id, previous_link_id, claim_version_id, segment_id, "
            " scope_id, polarity, directness, evidence_role, assertion_status, source_group_id, "
            " rationale_json, observed_at, event_seq, recorded_at) "
            "VALUES (:lid, :grp, NULL, :cvid, :seg, :sid, :pol, 'direct', 'observation', "
            " 'active', NULL, '{}'::jsonb, NULL, :eseq, now())"
        ),
        {
            "lid": link_id,
            "grp": uuid.uuid4(),
            "cvid": claim_version_id,
            "seg": segment_id,
            "sid": scope_id,
            "pol": polarity,
            "eseq": event_seq,
        },
    )


def _insert_job(conn, job_id: uuid.UUID, status: str, dedupe_key: str | None) -> None:
    conn.execute(
        text(
            "INSERT INTO ops.jobs "
            "(job_id, scope_id, job_type, job_version, payload_json, status, priority, "
            " dedupe_key, available_at, fence_token, max_attempts, attempt_count, "
            " created_event_seq, created_at, updated_at) "
            "VALUES (:jid, NULL, 'backup', 1, '{}'::jsonb, :st, 0, :dk, now(), 0, 5, 0, "
            " 1, now(), now())"
        ),
        {"jid": job_id, "st": status, "dk": dedupe_key},
    )


def _insert_stability_policy(
    conn, policy_id: uuid.UUID, scope_id: uuid.UUID, operator: str, eff_range: str, event_seq: int
) -> None:
    conn.execute(
        text(
            "INSERT INTO evolution.stability_policies "
            "(policy_id, scope_id, policy_version, operator, enter_thresholds_json, "
            " exit_thresholds_json, cooldown_seconds, max_revisions_per_window, "
            " oscillation_window_json, pin_policy_json, approval_policy_json, "
            " effective_range, event_seq, recorded_at) "
            "VALUES (:pid, :sid, 1, :op, '{}'::jsonb, '{}'::jsonb, 60, 3, '{}'::jsonb, "
            " '{}'::jsonb, '{}'::jsonb, :eff, :eseq, now())"
        ),
        {"pid": policy_id, "sid": scope_id, "op": operator, "eff": eff_range, "eseq": event_seq},
    )


def test_claim_versions_event_seq_unique(conn) -> None:
    """claim_versions.event_seq 与事件一一对应：重复 event_seq 违反唯一（6.15-3）。"""
    scope_id, actor_id, claim_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    _insert_scope(conn, scope_id)
    _insert_actor(conn, actor_id, scope_id)
    _insert_claim(conn, claim_id, scope_id, actor_id)
    _insert_claim_version(conn, uuid.uuid4(), claim_id, scope_id, 1, 100)
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            _insert_claim_version(conn, uuid.uuid4(), claim_id, scope_id, 2, 100)


def test_claim_versions_version_no_unique_and_positive(conn) -> None:
    """(claim_id, version_no) 唯一且 version_no >= 1（6.5、6.15-1）。"""
    scope_id, actor_id, claim_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    _insert_scope(conn, scope_id)
    _insert_actor(conn, actor_id, scope_id)
    _insert_claim(conn, claim_id, scope_id, actor_id)
    _insert_claim_version(conn, uuid.uuid4(), claim_id, scope_id, 1, 101)
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            _insert_claim_version(conn, uuid.uuid4(), claim_id, scope_id, 1, 102)
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            _insert_claim_version(conn, uuid.uuid4(), claim_id, scope_id, 0, 103)


def test_evidence_links_polarity_check_rejects_invalid(conn) -> None:
    """evidence_links.polarity CHECK 拒绝非法值（5.4、6.5）。"""
    scope_id, actor_id, claim_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    _insert_scope(conn, scope_id)
    _insert_actor(conn, actor_id, scope_id)
    _insert_claim(conn, claim_id, scope_id, actor_id)
    claim_version_id = uuid.uuid4()
    _insert_claim_version(conn, claim_version_id, claim_id, scope_id, 1, 104)
    artifact_id, segment_id = uuid.uuid4(), uuid.uuid4()
    _insert_artifact(conn, artifact_id, scope_id)
    _insert_segment(conn, segment_id, artifact_id, scope_id)
    _insert_evidence_link(conn, uuid.uuid4(), claim_version_id, segment_id, scope_id, "supports", 105)
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            _insert_evidence_link(
                conn, uuid.uuid4(), claim_version_id, segment_id, scope_id, "bogus", 106
            )


def test_jobs_active_dedupe_key_partial_unique(conn) -> None:
    """活跃任务（queued/leased/running/retry_wait）dedupe_key 部分唯一（6.15-8）。"""
    _insert_job(conn, uuid.uuid4(), "queued", "job-key-1")
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            _insert_job(conn, uuid.uuid4(), "running", "job-key-1")
    # 非活跃状态不参与去重
    _insert_job(conn, uuid.uuid4(), "succeeded", "job-key-1")
    # NULL dedupe_key 不去重
    _insert_job(conn, uuid.uuid4(), "queued", None)
    _insert_job(conn, uuid.uuid4(), "queued", None)


def test_jobs_status_check_rejects_invalid(conn) -> None:
    """jobs.status CHECK 限定 JobStatus 枚举值（6.13、5.4）。"""
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            _insert_job(conn, uuid.uuid4(), "not_a_status", "job-key-2")


def test_stability_policies_overlapping_ranges_rejected(conn) -> None:
    """同 (scope_id, operator) 的 effective_range 重叠被 EXCLUDE 拒绝（6.11、6.15）。"""
    scope_id, other_scope_id = uuid.uuid4(), uuid.uuid4()
    _insert_scope(conn, scope_id)
    _insert_scope(conn, other_scope_id)
    _insert_stability_policy(
        conn, uuid.uuid4(), scope_id, "revise", "[2024-01-01, 2024-06-01)", 107
    )
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            _insert_stability_policy(
                conn, uuid.uuid4(), scope_id, "revise", "[2024-03-01, 2024-09-01)", 108
            )
    # 不同算子可重叠
    _insert_stability_policy(
        conn, uuid.uuid4(), scope_id, "link", "[2024-03-01, 2024-09-01)", 109
    )
    # 不同 Scope 可重叠
    _insert_stability_policy(
        conn, uuid.uuid4(), other_scope_id, "revise", "[2024-03-01, 2024-09-01)", 110
    )


def test_embeddings_vector_write_and_query(conn) -> None:
    """projection.embeddings 的 pgvector 列可写入并按向量相似度查询（6.12）。"""
    conn.execute(
        text(
            "INSERT INTO projection.embeddings "
            "(projection_version, embedding_id, scope_id, target_type, target_id, "
            " embedding_model, model_revision, dimensions, normalization_version, vector, "
            " content_hash, last_event_seq, created_at) "
            "VALUES ('pv1', :eid, :sid, 'claim_version', :tid, 'stub-model', 'r1', 3, 'l2-v1', "
            " CAST(:vec AS vector), :hash, 1, now())"
        ),
        {"eid": uuid.uuid4(), "sid": uuid.uuid4(), "tid": uuid.uuid4(), "vec": "[0.1,0.2,0.3]", "hash": HASH},
    )
    row = conn.execute(
        text(
            "SELECT dimensions FROM projection.embeddings "
            "ORDER BY vector <=> '[0.1,0.2,0.3]'::vector LIMIT 1"
        )
    ).one()
    assert row.dimensions == 3


def test_search_documents_tsvector_gin_query(conn) -> None:
    """search_documents 的 tsvector 列可写入，GIN 索引存在且 @@ 查询可执行（6.12、6.15-14）。"""
    conn.execute(
        text(
            "INSERT INTO projection.search_documents "
            "(projection_version, search_document_id, scope_id, target_type, target_id, "
            " content_text, normalized_text, lexical_vector, tokenizer_version, "
            " algorithm_identity, availability_status, valid_range, recorded_at, last_event_seq) "
            "VALUES ('pv1', :docid, :sid, 'claim_version', :tid, "
            " 'Agent memory系统 hello', 'agent memory系统 hello', "
            " to_tsvector('simple', 'agent memory系统 hello'), 'tok-v1', "
            " 'lexical:gin:simple:rank=ts_rank_cd', 'active', '(,)'::tstzrange, now(), 1)"
        ),
        {"docid": uuid.uuid4(), "sid": uuid.uuid4(), "tid": uuid.uuid4()},
    )
    rows = conn.execute(
        text(
            "SELECT count(*) AS n FROM projection.search_documents "
            "WHERE lexical_vector @@ to_tsquery('simple', 'hello')"
        )
    ).one()
    assert rows.n == 1
    # GIN 索引必须已建成（6.15-14：未建成不得切流）
    idx = conn.execute(
        text(
            "SELECT count(*) AS n FROM pg_indexes "
            "WHERE schemaname = 'projection' AND tablename = 'search_documents' "
            "AND indexname = 'ix_search_documents_lexical_vector' AND indexdef LIKE '%gin%'"
        )
    ).one()
    assert idx.n == 1


def test_ledger_checkpoints_single_row(conn) -> None:
    """ledger_checkpoints 单行：checkpoint_name 固定 canonical（6.13）。"""
    conn.execute(
        text(
            "INSERT INTO ops.ledger_checkpoints "
            "(checkpoint_name, last_committed_event_seq, updated_at) "
            "VALUES ('canonical', 1, now())"
        )
    )
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            conn.execute(
                text(
                    "INSERT INTO ops.ledger_checkpoints "
                    "(checkpoint_name, last_committed_event_seq, updated_at) "
                    "VALUES ('canonical', 2, now())"
                )
            )
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            conn.execute(
                text(
                    "INSERT INTO ops.ledger_checkpoints "
                    "(checkpoint_name, last_committed_event_seq, updated_at) "
                    "VALUES ('other', 3, now())"
                )
            )


def test_domain_events_seq_default_and_pk_unique(conn) -> None:
    """domain_events.event_seq 由 ops.ledger_event_seq 分配，重复 event_seq 违反主键（6.7）。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    _insert_scope(conn, scope_id)
    _insert_actor(conn, actor_id, scope_id)

    def _insert_event(event_seq: int | None) -> int:
        params = {
            "eid": uuid.uuid4(),
            "sid": scope_id,
            "aid": actor_id,
            "agg": uuid.uuid4(),
        }
        cols = (
            "(event_id, event_type, event_version, aggregate_type, aggregate_id, scope_id, "
            " actor_id, recorded_at, idempotency_key, payload_json, commit_kind"
        )
        if event_seq is None:
            sql = (
                "INSERT INTO core.domain_events "
                + cols
                + ") VALUES (:eid, 'test.event', 1, 'test', :agg, :sid, :aid, now(), "
                " 'key', '{}'::jsonb, 'normal') RETURNING event_seq"
            )
            return int(conn.execute(text(sql), params).one().event_seq)
        params["eseq"] = event_seq
        sql = (
            "INSERT INTO core.domain_events (event_seq, event_id, event_type, event_version, "
            " aggregate_type, aggregate_id, scope_id, actor_id, recorded_at, idempotency_key, "
            " payload_json, commit_kind) "
            "VALUES (:eseq, :eid, 'test.event', 1, 'test', :agg, :sid, :aid, now(), "
            " 'key', '{}'::jsonb, 'normal')"
        )
        conn.execute(text(sql), params)
        return event_seq

    seq1 = _insert_event(None)
    assert seq1 > 0
    seq2 = _insert_event(None)
    assert seq2 > seq1
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            _insert_event(seq1)


def test_belief_revisions_confidence_checks(conn) -> None:
    """confidence 限 0—1 或 NULL，且有 confidence 必须带校准上下文（5.1、6.6）。"""
    scope_id, actor_id, claim_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    _insert_scope(conn, scope_id)
    _insert_actor(conn, actor_id, scope_id)
    _insert_claim(conn, claim_id, scope_id, actor_id)
    claim_version_id = uuid.uuid4()
    _insert_claim_version(conn, claim_version_id, claim_id, scope_id, 1, 111)

    def _insert_revision(event_seq: int, conf_sql: str, calib_sql: str) -> None:
        # confidence / calibration_context_id 以 SQL 字面量注入（NULL 与数值语义不同）
        conn.execute(
            text(
                "INSERT INTO core.belief_revisions "
                "(belief_revision_id, claim_id, claim_version_id, scope_id, previous_revision_id, "
                " epistemic_status, verification_status, availability_status, confidence, "
                " calibration_context_id, reason_code, rationale_json, attribution_record_id, "
                " event_seq, recorded_at) "
                "VALUES (:brid, :cid, :cvid, :sid, NULL, 'supported', 'unverified', 'active', "
                f" {conf_sql}, {calib_sql}, 'evidence', '{{}}'::jsonb, NULL, :eseq, now())"
            ),
            {
                "brid": uuid.uuid4(),
                "cid": claim_id,
                "cvid": claim_version_id,
                "sid": scope_id,
                "eseq": event_seq,
            },
        )

    _insert_revision(112, "0.5", f"'{uuid.uuid4()}'::uuid")
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            _insert_revision(113, "1.5", f"'{uuid.uuid4()}'::uuid")
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            _insert_revision(114, "0.5", "NULL")
    # 无 confidence 时允许无校准上下文
    _insert_revision(115, "NULL", "NULL")


def test_judgment_snapshots_audit_complete_not_null(conn) -> None:
    """judgment_snapshots.audit_complete 为 NOT NULL（6.8）。"""
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    _insert_scope(conn, scope_id)
    _insert_actor(conn, actor_id, scope_id)
    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            conn.execute(
                text(
                    "INSERT INTO core.judgment_snapshots "
                    "(judgment_id, scope_id, episode_id, judgment_type, statement_json, "
                    " knowledge_seq, world_as_of, context_package_id, actor_id, judged_at, "
                    " event_seq, recorded_at) "
                    "VALUES (:jid, :sid, NULL, 'prediction', '{}'::jsonb, 1, NULL, NULL, "
                    " :aid, now(), 116, now())"
                ),
                {"jid": uuid.uuid4(), "sid": scope_id, "aid": actor_id},
            )
