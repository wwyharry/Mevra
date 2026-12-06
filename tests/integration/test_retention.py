"""保留策略执行集成测试（文档 12.5、6.13、19.2 INV-021 基础）。

覆盖：到期清理（retrieval_traces/context_packages/idempotency_records/
job_attempts/staging）、审计豁免准确（audit_complete 判断引用的 ContextPackage
经 package_item_refs 与 JudgmentBasis 精确判定保留）、豁免对象零误删、
分批删除可恢复（LIMIT + 循环短事务）、ops.retention_runs 落库（范围/数量/
豁免/失败项）、RETENTION_SWEEP 幂等键（12.1）。
"""

from __future__ import annotations

import hashlib
import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from agent_memory.deletion.retention import (
    RUN_STATUS_FAILED,
    RUN_STATUS_SUCCEEDED,
    audit_exempt_package_ids,
    retention_dedupe_key,
    run_retention_sweep,
    sweep_statistics,
)
from integration import app_env, command_service, seed_scope_actor, truncate_all

pytestmark = pytest.mark.integration

HASH64 = "0" * 64
OLD = datetime.now(UTC) - timedelta(days=40)
FRESH = datetime.now(UTC)


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    truncate_all(db_engine)
    yield


# --------------------------------------------------------------------------- #
# 播种辅助
# --------------------------------------------------------------------------- #
def _insert_package(env, scope_id: str, created_at: datetime) -> str:
    package_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO projection.context_packages"
                " (context_package_id, scope_id, request_hash, query_type, knowledge_seq,"
                "  world_as_of, consistency_mode, package_json, package_hash,"
                "  projection_watermarks_json, token_count, created_at, expires_at)"
                " VALUES (:cpid, :sid, :h1, 'research', 1, NULL, 'canonical',"
                "  '{}'::jsonb, :h2, '{}'::jsonb, 0, :created, NULL)"
            ),
            {
                "cpid": package_id,
                "sid": scope_id,
                "h1": HASH64,
                "h2": HASH64,
                "created": created_at,
            },
        )
        session.commit()
    return package_id


def _insert_trace(env, scope_id: str, package_id: str, created_at: datetime) -> str:
    trace_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO projection.retrieval_traces"
                " (trace_id, context_package_id, scope_id, query_hash, recall_plan_json,"
                "  candidates_json, fusion_json, filter_results_json, expansion_json,"
                "  budget_json, omissions_json, timings_json, algorithm_versions_json,"
                "  created_at)"
                " VALUES (:tid, :cpid, :sid, :qh, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,"
                "  '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,"
                "  '{}'::jsonb, :created)"
            ),
            {
                "tid": trace_id,
                "cpid": package_id,
                "sid": scope_id,
                "qh": HASH64,
                "created": created_at,
            },
        )
        session.commit()
    return trace_id


def _insert_idempotency(
    env, scope_id: str, actor_id: str, *, created_at: datetime, expires_at
) -> None:
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO ops.idempotency_records"
                " (scope_id, actor_id, operation, idempotency_key, request_hash, state,"
                "  resource_ids_json, result_json, event_seq, job_id, created_at, completed_at,"
                "  expires_at)"
                " VALUES (:sid, :aid, 'test.op', :key, :hash, 'completed', '{}'::jsonb,"
                "  '{}'::jsonb, 1, NULL, :created, :created, :expires)"
            ),
            {
                "sid": scope_id,
                "aid": actor_id,
                "key": f"key-{uuid.uuid4()}",
                "hash": HASH64,
                "created": created_at,
                "expires": expires_at,
            },
        )
        session.commit()


def _insert_job_attempt(env, scope_id: str, *, started_at: datetime, job_status: str) -> str:
    from agent_memory.infrastructure.db.models_ops import Job, JobAttempt

    job_id = uuid.uuid4()
    attempt_id = uuid.uuid4()
    with env.session_factory() as session:
        session.add(
            Job(
                job_id=job_id,
                scope_id=uuid.UUID(scope_id),
                job_type="artifact_parse",
                job_version=1,
                payload_json={},
                status=job_status,
                priority=100,
                dedupe_key=None,
                available_at=started_at,
                lease_owner=None,
                lease_expires_at=None,
                heartbeat_at=None,
                fence_token=1,
                max_attempts=5,
                attempt_count=1,
                last_error_code=None,
                correlation_id=None,
                created_event_seq=1,
                created_at=started_at,
                updated_at=started_at,
            )
        )
        session.add(
            JobAttempt(
                attempt_id=attempt_id,
                job_id=job_id,
                attempt_no=1,
                fence_token=1,
                worker_id="w1",
                started_at=started_at,
                heartbeat_at=None,
                finished_at=started_at,
                status="succeeded",
                error_code=None,
                error_detail_json=None,
                metrics_json={},
            )
        )
        session.commit()
    return str(attempt_id)


def _insert_judgment(
    env,
    *,
    scope_id: str,
    actor_id: str,
    package_id: str,
    audit_complete: bool,
    basis_ref_id: str | None = None,
    basis_claim_version_id: str | None = None,
    event_seq: int = 1,
) -> str:
    judgment_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.judgment_snapshots"
                " (judgment_id, scope_id, episode_id, judgment_type, statement_json,"
                "  knowledge_seq, world_as_of, context_package_id, audit_complete, actor_id,"
                "  judged_at, event_seq, recorded_at)"
                " VALUES (:jid, :sid, NULL, 'prediction', '{}'::jsonb, 1, NULL, :cpid,"
                "  :audit, :aid, now(), :eseq, now())"
            ),
            {
                "jid": judgment_id,
                "sid": scope_id,
                "cpid": package_id,
                "audit": audit_complete,
                "aid": actor_id,
                "eseq": event_seq,
            },
        )
        if basis_ref_id or basis_claim_version_id:
            session.execute(
                text(
                    "INSERT INTO core.judgment_basis"
                    " (judgment_basis_id, judgment_id, claim_version_id, belief_revision_id,"
                    "  evidence_link_id, basis_role, context_item_id, event_seq, recorded_at)"
                    " VALUES (:jbid, :jid, :cvid, NULL, NULL, 'support', :ref, :eseq, now())"
                ),
                {
                    "jbid": str(uuid.uuid4()),
                    "jid": judgment_id,
                    "cvid": basis_claim_version_id,
                    "ref": basis_ref_id,
                    "eseq": event_seq,
                },
            )
        session.commit()
    return judgment_id


def _insert_claim_version(env, *, scope_id: str, actor_id: str) -> str:
    """SQL 直接落 Claim + ClaimVersion（判断依据外键用）。"""
    from agent_memory.domain.value_objects import content_hash, normalize_text

    claim_id = str(uuid.uuid4())
    version_id = str(uuid.uuid4())
    content = "保留策略测试声明。"
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.claims"
                " (claim_id, scope_id, subject_key, claim_type, created_by_actor_id,"
                "  created_event_seq, recorded_at)"
                " VALUES (:cid, :sid, 'retention-subject', 'fact', :aid, 1, now())"
            ),
            {"cid": claim_id, "sid": scope_id, "aid": actor_id},
        )
        session.execute(
            text(
                "INSERT INTO core.claim_versions"
                " (claim_version_id, claim_id, scope_id, version_no, content_text, content_json,"
                "  valid_range, language, content_hash, change_reason, based_on_version_id,"
                "  event_seq, recorded_at)"
                " VALUES (:vid, :cid, :sid, 1, :content, '{}'::jsonb, '(,)'::tstzrange, 'zh',"
                "  :hash, 'init', NULL, 1, now())"
            ),
            {
                "vid": version_id,
                "cid": claim_id,
                "sid": scope_id,
                "content": content,
                "hash": content_hash(normalize_text(content)),
            },
        )
        session.commit()
    return version_id


def _insert_package_ref(env, *, package_id: str, scope_id: str, target_id: str) -> str:
    ref_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO projection.package_item_refs"
                " (ref_id, context_package_id, scope_id, target_type, target_id,"
                "  target_version_id, item_role, created_at)"
                " VALUES (:rid, :cpid, :sid, 'claim_version', :tid, NULL, 'evidence', now())"
            ),
            {"rid": ref_id, "cpid": package_id, "sid": scope_id, "tid": target_id},
        )
        session.commit()
    return ref_id


def _count(env, sql: str, **params) -> int:
    with env.session_factory() as session:
        return int(session.execute(text(sql), params).scalar_one())


# --------------------------------------------------------------------------- #
# 1. 到期清理：旧删新留（12.5）
# --------------------------------------------------------------------------- #
def test_retention_sweep_deletes_expired_keeps_fresh(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        pkg_old = _insert_package(env, scope_id, OLD)
        pkg_new = _insert_package(env, scope_id, FRESH)
        # 到期 Trace 挂在未到期包上（包级联删除不覆盖 trace 清理路径）
        _insert_trace(env, scope_id, pkg_new, OLD)
        _insert_trace(env, scope_id, pkg_new, FRESH)
        _insert_idempotency(env, scope_id, actor_id, created_at=OLD, expires_at=OLD)
        _insert_idempotency(env, scope_id, actor_id, created_at=FRESH, expires_at=None)
        old_attempt = _insert_job_attempt(env, scope_id, started_at=OLD, job_status="succeeded")
        fresh_attempt = _insert_job_attempt(env, scope_id, started_at=FRESH, job_status="succeeded")
        active_attempt = _insert_job_attempt(env, scope_id, started_at=OLD, job_status="running")
        events_before = _count(env, "SELECT count(*) FROM core.domain_events")

        result = run_retention_sweep(env)

        # traces：旧删新留
        assert _count(env, "SELECT count(*) FROM projection.retrieval_traces") == 1
        # context_packages：旧删新留
        assert _count(
            env, "SELECT count(*) FROM projection.context_packages WHERE context_package_id = :p",
            p=pkg_old,
        ) == 0
        assert _count(
            env, "SELECT count(*) FROM projection.context_packages WHERE context_package_id = :p",
            p=pkg_new,
        ) == 1
        # idempotency_records：到期删，未到期留；清理不得影响领域事件去重（6.13）
        assert _count(
            env, "SELECT count(*) FROM ops.idempotency_records WHERE operation = 'test.op'"
        ) == 1
        assert _count(env, "SELECT count(*) FROM core.domain_events") == events_before
        # job_attempts：终态旧尝试删；新鲜与活跃任务尝试留
        with env.session_factory() as session:
            rows = {
                str(r)
                for r in session.execute(text("SELECT attempt_id FROM ops.job_attempts")).scalars()
            }
        assert old_attempt not in rows
        assert fresh_attempt in rows
        assert active_attempt in rows  # 活跃 Job 的尝试记录不清理

        # retention_runs 落库（范围/数量/豁免/失败项，12.5）
        runs = {r["target_type"]: r for r in result["runs"]}
        assert runs["trace"]["deleted"] == 1
        assert runs["trace"]["status"] == RUN_STATUS_SUCCEEDED
        assert runs["idempotency"]["deleted"] == 1
        assert runs["job_attempt"]["deleted"] == 1
        assert _count(
            env,
            "SELECT count(*) FROM ops.retention_runs rr"
            " JOIN ops.retention_policies rp ON rp.policy_id = rr.policy_id"
            " WHERE rp.target_type = 'trace' AND rr.deleted_count = 1",
        ) == 1


# --------------------------------------------------------------------------- #
# 2. 审计豁免准确 + 豁免对象零误删（12.5、INV-021 基础）
# --------------------------------------------------------------------------- #
def test_audit_exempt_packages_survive_zero_false_deletion(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_version_id = _insert_claim_version(env, scope_id=scope_id, actor_id=actor_id)

        pkg_direct = _insert_package(env, scope_id, OLD)  # 直接被 audit_complete 判断引用
        pkg_basis = _insert_package(env, scope_id, OLD)  # 经 JudgmentBasis + package_item_refs
        pkg_plain = _insert_package(env, scope_id, OLD)  # 无引用
        pkg_nonaudit = _insert_package(env, scope_id, OLD)  # 仅被 audit_complete=false 引用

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
        _insert_judgment(
            env,
            scope_id=scope_id,
            actor_id=actor_id,
            package_id=pkg_nonaudit,
            audit_complete=False,
            event_seq=2,
        )

        with env.session_factory() as session:
            exempt = audit_exempt_package_ids(session)
        assert pkg_direct in exempt
        assert pkg_basis in exempt
        assert pkg_plain not in exempt

        result = run_retention_sweep(env)

        # 豁免对象零误删（INV-021）
        for kept in (pkg_direct, pkg_basis):
            assert _count(
                env,
                "SELECT count(*) FROM projection.context_packages"
                " WHERE context_package_id = :p",
                p=kept,
            ) == 1
        # 非豁免到期对象删除
        for gone in (pkg_plain, pkg_nonaudit):
            assert _count(
                env,
                "SELECT count(*) FROM projection.context_packages"
                " WHERE context_package_id = :p",
                p=gone,
            ) == 0

        runs = {r["target_type"]: r for r in result["runs"]}
        assert runs["context_package"]["exempt"] == 2
        assert runs["context_package"]["deleted"] == 2
        assert runs["context_package"]["status"] == RUN_STATUS_SUCCEEDED

        # retention_runs 记录豁免数量
        run_row = _count(
            env,
            "SELECT rr.exempt_count FROM ops.retention_runs rr"
            " JOIN ops.retention_policies rp ON rp.policy_id = rr.policy_id"
            " WHERE rp.target_type = 'context_package'",
        )
        assert run_row == 2


# --------------------------------------------------------------------------- #
# 3. 分批删除可恢复 + retention_runs 失败项（12.5）
# --------------------------------------------------------------------------- #
def test_batch_deletion_and_retention_runs_failures(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        # 到期 Trace 挂在未到期包上：验证 trace 清理路径本身（包级联不介入）
        pkg = _insert_package(env, scope_id, FRESH)
        for _ in range(3):
            _insert_trace(env, scope_id, pkg, OLD)

        # batch_size=1：LIMIT + 循环短事务，每批独立提交可恢复（12.5）
        result = run_retention_sweep(env, batch_size=1)
        runs = {r["target_type"]: r for r in result["runs"]}
        assert runs["trace"]["deleted"] == 3
        assert _count(env, "SELECT count(*) FROM projection.retrieval_traces") == 0

        # 失败项落 retention_runs（staging 未注入存储 → 如实失败，不静默）
        result2 = run_retention_sweep(env, staging_store=None)
        runs2 = {r["target_type"]: r for r in result2["runs"]}
        assert runs2["staging"]["status"] == RUN_STATUS_FAILED
        assert runs2["staging"]["failed_items"]
        assert result2["failed_items"]

        # run 统计查询（12.5 ops.retention_runs）
        run_id = runs2["staging"]["run_id"]
        with env.session_factory() as session:
            stats = sweep_statistics(session, run_id=run_id)
        assert stats is not None
        assert stats["status"] == RUN_STATUS_FAILED
        assert stats["failed_items_json"]

        # RETENTION_SWEEP 幂等键（12.1：policy_id + 执行窗口）
        key = retention_dedupe_key("policy-1", "2026010100")
        assert key == "retention_sweep:policy-1:2026010100"


# --------------------------------------------------------------------------- #
# 4. staging 到期清理（12.5 对象：staging）
# --------------------------------------------------------------------------- #
def test_staging_expiry_cleanup(test_dsn, tmp_path) -> None:
    from agent_memory.domain.ports import StagingEntry
    from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore

    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, _ = seed_scope_actor(svc, env)
        staging = LocalStagingStore(tmp_path)
        old_key = "projection/lex/v1/segment/old/x"
        fresh_key = "projection/lex/v1/segment/new/y"
        for key in (old_key, fresh_key):
            staging.put(
                StagingEntry(
                    key=key,
                    payload=b"x",
                    watermark=1,
                    input_hash=HASH64,
                    algorithm_identity="lex-v1",
                )
            )
        # 物理文件名约定 sha256(key)（3.4/17.1）：按 mtime 制造到期条目
        staging_dir = tmp_path / "staging"
        old_path = staging_dir / f"{hashlib.sha256(old_key.encode('utf-8')).hexdigest()}.json"
        past = (datetime.now(UTC) - timedelta(days=30)).timestamp()
        os.utime(old_path, (past, past))

        result = run_retention_sweep(env, staging_store=staging)
        runs = {r["target_type"]: r for r in result["runs"]}
        assert runs["staging"]["deleted"] == 1
        assert staging.get(old_key) is None
        assert staging.get(fresh_key) is not None
        del scope_id


# --------------------------------------------------------------------------- #
# 5. Handler 注册与 RETENTION_SWEEP 执行（12.1 幂等键）
# --------------------------------------------------------------------------- #
def test_retention_and_delete_handlers_registered_and_run(test_dsn, tmp_path) -> None:
    from agent_memory.deletion.handlers import handle_retention_sweep, register_handlers
    from agent_memory.domain.enums import JobType
    from agent_memory.workers.registry import HandlerRegistry, JobContext

    registry = HandlerRegistry()
    register_handlers(registry)
    assert registry.get(JobType.DELETE_CONTENT) is not None
    assert registry.get(JobType.RETENTION_SWEEP) is not None

    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        pkg = _insert_package(env, scope_id, OLD)
        _insert_trace(env, scope_id, pkg, OLD)

        class _Q:
            def heartbeat(self, handle, *, extend_seconds):  # noqa: ANN001
                return True

        from agent_memory.domain.ports import LeaseHandle

        handle = LeaseHandle(
            job_id=str(uuid.uuid4()),
            attempt_id=str(uuid.uuid4()),
            fence_token=1,
            worker_id="w1",
        )
        from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore

        ctx = JobContext(
            handle=handle,
            job_id=handle.job_id,
            job_type=JobType.RETENTION_SWEEP,
            job_version=1,
            payload={
                "batch_size": 10,
                "actor_id": actor_id,
                "scope_id": scope_id,
            },
            scope_id=scope_id,
            correlation_id=None,
            attempt_no=1,
            queue=_Q(),
            model_gateway=None,
            services={
                "app_env": env,
                "data_root": tmp_path,
                "staging_store": LocalStagingStore(tmp_path),
            },
        )
        result = handle_retention_sweep(ctx)
        assert result is not None
        assert _count(env, "SELECT count(*) FROM projection.retrieval_traces") == 0
        # RETENTION_SWEEP_COMPLETED 事件（有业务上下文时，12.5 审计）
        assert _count(
            env,
            "SELECT count(*) FROM core.domain_events"
            " WHERE event_type = 'RetentionSweepCompleted'",
        ) == 1
